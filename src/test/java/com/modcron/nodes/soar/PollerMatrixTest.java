package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeReport;
import com.modcron.node.Context;
import com.modcron.node.NodeStatus;
import com.modcron.nodes.soar.FakeSoar.Reply;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The error matrix of SOAR Datatable In in a real engine (NodeHarness), after the Google and
 * Microsoft ones: an error on the records call, seven polls, then the fake
 * heals and a new record is waiting. Time is the harness's clock.
 */
class PollerMatrixTest {

  /** SoarDatatableIn whose ticks are counted while they run, so a test can wait for them. */
  @com.modcron.node.NodeType(id = "t-soar-datatable-in", name = "t", category = "triggers")
  public static class TSoarDatatableIn extends SoarDatatableIn {
    @Override
    public void start(com.modcron.node.TriggerHost<SoarDatatableIn.Config> host) {
      super.start(PollTicks.counted(host));
    }
  }

  static final String ROWS = "/api/public/datatables/tasks/records";
  static final Instant T0 = Instant.parse("2026-12-03T00:00:00Z");
  static final Duration ADVANCE = Duration.ofSeconds(60);

  enum Expect {
    /** Cannot reach SOAR: enabled, no crash, the alarm raised; on recovery it ends, item sent. */
    OUTAGE,
    /** Key refused: the alarm at once, tries for the released span, then none while it stays. */
    SIGN_IN,
    /** Disabled: nothing happens; after enabling, the item is sent. */
    DISABLED
  }

  record Case(String label, Expect expect, Function<FakeSoar.Seen, Reply> error, boolean disable) {}

  record Outcome(
      Case c,
      NodeReport during,
      boolean alarmDuring,
      String pluginAlarmDuring,
      int emittedDuring,
      NodeReport after,
      boolean alarmAfter,
      List<String> emitted,
      List<String> lines) {
    String row() {
      return String.format(
          "RESULT soar-datatable-in %-28s | during: %s crashes=%d alarm=%s emitted=%d | after"
              + " heal: %s alarm=%s emitted=%s | %s",
          c.label(),
          during.status(),
          during.crashes(),
          alarmDuring,
          emittedDuring,
          after.status(),
          alarmAfter,
          emitted,
          String.join(" | ", lines));
    }
  }

  @BeforeEach
  void quick() {
    SoarClients.sleeper = ms -> {};
  }

  @AfterEach
  void restore() {
    SoarClients.sleeper = null;
  }

  static Function<FakeSoar.Seen, Reply> status(int code) {
    return s -> Reply.error(code, "status " + code + " (request " + System.nanoTime() + ")");
  }

  static String row(int n) {
    return "{\"#\":" + n + ",\"title\":\"r" + n + "\",\"_version\":1}";
  }

  Outcome run(Case c) throws Exception {
    AtomicReference<Function<FakeSoar.Seen, Reply>> error = new AtomicReference<>();
    String[] rows = {"[" + row(1) + "]"};
    try (FakeSoar soar = new FakeSoar()) {
      soar.on(
          "GET",
          ROWS,
          s -> {
            var f = error.get();
            if (f != null) return f.apply(s);
            var all = FakeSoar.J.readTree(rows[0]);
            return Reply.ok(
                "{\"table\":\"tasks\",\"total\":" + all.size() + ",\"rows\":" + rows[0] + "}");
          });
      try (NodeHarness h =
          NodeHarness.of(TSoarDatatableIn.class)
              .config(
                  Map.of(
                      "service", "soar",
                      "table", "tasks",
                      "secret", "key",
                      "events", "all",
                      "intervalSeconds", 60,
                      "firstRun", "from-now"))
              .service("soar", new SoarService(soar.base()))
              .secret("key", "KEY-123")
              .startingAt(T0)
              .start()) {
        h.advance(Duration.ZERO); // the poll at start: a tick due at once
        awaitPlace(h);
        PollTicks.awaitFirstPollOver(h); // or the first tick below is skipped, a poll still running
        rows[0] = "[" + row(1) + "," + row(2) + "]"; // a new record is waiting
        error.set(c.error());
        if (c.disable()) {
          h.disable();
        }
        boolean alarmDuring = false;
        String pluginAlarmDuring = null;
        // At 60 s a refused key is given up on after 16 intervals and 331 s.
        for (int i = 0; i < (c.expect() == Expect.SIGN_IN ? 30 : 7); i++) {
          h.advance(ADVANCE);
          settle(h);
          alarmDuring |= h.alarm() != null;
          // At each poll: the engine's alarm at a crash would hide one the plugin raised before.
          String raised = CrashAlarm.raisedByPlugin(h);
          if (raised != null) {
            pluginAlarmDuring = raised;
          }
        }
        NodeReport during = h.report();
        int emittedDuring = h.received("out").size();
        error.set(null);
        if (c.disable()) {
          h.enable();
        }
        if (c.expect() == Expect.SIGN_IN) {
          h.advance(Duration.ofMinutes(15));
          settle(h);
          assertThat(h.received("out")).as("no sign-in by itself").isEmpty();
          assertThat(h.alarm()).as("the alarm stands").isNotNull();
          h.restart();
        }
        for (int i = 0; i < 3; i++) {
          h.advance(Duration.ofMinutes(15));
          settle(h);
        }
        List<String> out =
            h.received("out").stream().map(m -> String.valueOf(m.payload().path("#"))).toList();
        List<String> lines =
            h.logLines().stream()
                .filter(l -> l.level().ordinal() >= 2)
                .map(l -> l.level() + " " + l.text())
                .distinct()
                .limit(3)
                .map(t -> t.length() > 160 ? t.substring(0, 160) : t)
                .toList();
        return new Outcome(
            c,
            during,
            alarmDuring,
            pluginAlarmDuring,
            emittedDuring,
            h.report(),
            h.alarm() != null,
            out,
            lines);
      }
    }
  }

  static void awaitPlace(NodeHarness h) throws InterruptedException {
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (h.context(Context.Level.NODE).isEmpty() && System.nanoTime() < end) {
      Thread.sleep(20);
    }
    assertThat(h.context(Context.Level.NODE)).isNotEmpty();
  }

  /** Lets a crash restart happen (1 s, then 2 s, on real time) before time moves on. */
  static void settle(NodeHarness h) throws InterruptedException {
    long crashes = h.report().crashes();
    Thread.sleep(50);
    PollTicks.awaitNoTickRunning(); // the next tick is skipped if this one still polls
    if (h.report().crashes() > crashes || h.report().status() == NodeStatus.SOFT_FAILED) {
      long end = System.nanoTime() + Duration.ofSeconds(6).toNanos();
      while (h.report().status() == NodeStatus.SOFT_FAILED && System.nanoTime() < end) {
        Thread.sleep(50);
      }
      Thread.sleep(200);
    }
  }

  static List<Case> cases() {
    List<Case> cases = new ArrayList<>();
    cases.add(new Case("records -> 400", Expect.OUTAGE, status(400), false));
    cases.add(new Case("records -> 401", Expect.SIGN_IN, status(401), false));
    cases.add(new Case("records -> 403", Expect.OUTAGE, status(403), false));
    cases.add(new Case("records -> 404", Expect.OUTAGE, status(404), false));
    cases.add(new Case("records -> 429", Expect.OUTAGE, status(429), false));
    for (int code : new int[] {500, 502, 503, 504}) {
      cases.add(new Case("records -> " + code, Expect.OUTAGE, status(code), false));
    }
    cases.add(new Case("records -> connection dropped", Expect.OUTAGE, s -> Reply.drop(), false));
    cases.add(
        new Case(
            "records -> 200 not JSON",
            Expect.OUTAGE,
            s -> new Reply(200, "<html>".getBytes(), Map.of("Content-Type", "text/html")),
            false));
    for (int code : new int[] {200, 204, 302}) {
      cases.add(
          new Case(
              "records -> " + code + " empty",
              Expect.OUTAGE,
              s -> new Reply(code, new byte[0], Map.of()),
              false));
    }
    cases.add(new Case("records -> no rows", Expect.OUTAGE, s -> Reply.ok("{\"ok\":true}"), false));
    cases.add(new Case("disabled while a record arrives", Expect.DISABLED, null, true));
    return cases;
  }

  /**
   * The poll at start is a tick of the engine's schedule (inside the engine's call into the node),
   * not a thread of its own: the harness runs a tick due at once only at an advance. After an
   * enable the first poll comes one interval later, never at once; a server start polls at once.
   * Nothing is lost or sent twice across them.
   */
  @Test
  void thePollAtStartIsATickAndAfterAnEnableTheFirstPollComesOneIntervalLater() throws Exception {
    String[] rows = {"[" + row(1) + "]"};
    try (FakeSoar soar = new FakeSoar()) {
      soar.on(
          "GET",
          ROWS,
          s -> {
            var all = FakeSoar.J.readTree(rows[0]);
            return Reply.ok(
                "{\"table\":\"tasks\",\"total\":" + all.size() + ",\"rows\":" + rows[0] + "}");
          });
      try (NodeHarness h =
          NodeHarness.of(TSoarDatatableIn.class)
              .config(
                  Map.of(
                      "service", "soar",
                      "table", "tasks",
                      "secret", "key",
                      "events", "all",
                      "intervalSeconds", 60,
                      "firstRun", "from-now"))
              .service("soar", new SoarService(soar.base()))
              .secret("key", "KEY-123")
              .startingAt(T0)
              .start()) {
        Thread.sleep(300);
        assertThat(soar.requests("GET", ROWS)).as("no poll outside the engine's ticks").isEmpty();
        h.advance(Duration.ZERO);
        settle(h);
        assertThat(soar.requests("GET", ROWS)).as("the first run, in the tick").hasSize(1);
        h.disable();
        rows[0] = "[" + row(1) + "," + row(2) + "]"; // a new record is waiting
        h.enable();
        h.advance(Duration.ZERO);
        h.advance(Duration.ofSeconds(59));
        settle(h);
        assertThat(soar.requests("GET", ROWS)).as("no poll before an interval").hasSize(1);
        h.advance(Duration.ofSeconds(1));
        settle(h);
        assertThat(soar.requests("GET", ROWS)).hasSize(2);
        h.restart(); // a server start: at once
        h.advance(Duration.ZERO);
        settle(h);
        assertThat(soar.requests("GET", ROWS)).hasSize(3);
        assertThat(h.received("out").stream().map(m -> String.valueOf(m.payload().path("#"))))
            .containsExactly("2");
      }
    }
  }

  @Test
  void everyErrorShowsAndEveryClearedErrorRecovers() throws Exception {
    List<Case> cases = cases();
    var pool = Executors.newFixedThreadPool(cases.size());
    List<Future<Outcome>> fs = new ArrayList<>();
    for (Case c : cases) {
      fs.add(pool.submit(() -> run(c)));
    }
    List<Outcome> outcomes = new ArrayList<>();
    for (var f : fs) {
      outcomes.add(f.get());
    }
    pool.shutdown();
    String table = outcomes.stream().map(Outcome::row).collect(Collectors.joining("\n"));
    System.out.println(table);
    java.nio.file.Files.writeString(
        java.nio.file.Path.of("target", "poller-matrix-soar.txt"), table + "\n");
    for (Outcome o : outcomes) {
      check(o);
    }
  }

  static void check(Outcome o) {
    String what = o.row();
    NodeReport d = o.during();
    NodeReport a = o.after();
    switch (o.c().expect()) {
      case OUTAGE -> {
        assertThat(d.status()).as(what).isEqualTo(NodeStatus.ENABLED);
        assertThat(d.crashes()).as(what).isZero();
        assertThat(o.alarmDuring()).as(what).isTrue();
        assertThat(o.emittedDuring()).as(what).isZero();
        assertThat(a.status()).as(what).isEqualTo(NodeStatus.ENABLED);
        assertThat(o.alarmAfter()).as(what).isFalse();
        assertThat(o.emitted()).as(what).containsExactly("2");
      }
      case SIGN_IN -> {
        assertThat(o.pluginAlarmDuring()).as(what).isNotNull();
        assertThat(d.status()).as(what).isEqualTo(NodeStatus.ENABLED);
        assertThat(d.crashes()).as(what).isZero();
        assertThat(o.emittedDuring()).as(what).isZero();
        assertThat(a.status()).as(what).isEqualTo(NodeStatus.ENABLED);
        assertThat(o.alarmAfter()).as(what).isFalse();
        assertThat(o.emitted()).as(what).containsExactly("2");
      }
      case DISABLED -> {
        assertThat(d.status()).as(what).isEqualTo(NodeStatus.DISABLED);
        assertThat(o.emittedDuring()).as(what).isZero();
        assertThat(a.status()).as(what).isEqualTo(NodeStatus.ENABLED);
        assertThat(o.emitted()).as(what).containsExactly("2");
      }
    }
  }
}
