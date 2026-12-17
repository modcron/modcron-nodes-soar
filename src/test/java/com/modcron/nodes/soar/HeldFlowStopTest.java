// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Message;
import com.modcron.nodes.soar.FakeSoar.Reply;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A poll after a held node with an inbox limit: the server does not refuse, it makes the poll wait
 * for room inside its emit. A stop then ends that wait at once (the poll's thread is interrupted),
 * leaves no alarm, and once the flow takes messages again every item arrives.
 */
class HeldFlowStopTest {
  static final String COLLECTOR = "harness-output-out";
  static final int LIMIT = 2;
  static final int ITEMS = 6;

  @BeforeEach
  void quick() {
    SoarClients.sleeper = ms -> {};
  }

  @AfterEach
  void restore() {
    SoarClients.sleeper = null;
  }

  /** Datatable In whose ticks run on threads of their own, as on a server ({@link ServerTicks}). */
  @com.modcron.node.NodeType(id = "t-held-soar-datatable-in", name = "t", category = "triggers")
  public static class THeldDatatableIn extends PollerMatrixTest.TSoarDatatableIn {
    @Override
    public void start(com.modcron.node.TriggerHost<SoarDatatableIn.Config> host) {
      super.start(ServerTicks.of(host));
    }
  }

  @Test
  void aStopEndsAPollAtStartThatWaitsForRoomAfterAHeldNode() throws Exception {
    String[] rows = {"[]"};
    try (FakeSoar soar = new FakeSoar()) {
      soar.on(
          "GET",
          PollerMatrixTest.ROWS,
          s -> {
            var all = FakeSoar.J.readTree(rows[0]);
            return Reply.ok(
                "{\"table\":\"tasks\",\"total\":" + all.size() + ",\"rows\":" + rows[0] + "}");
          });
      try (NodeHarness h =
          NodeHarness.of(THeldDatatableIn.class)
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
              .startingAt(Instant.parse("2026-12-05T00:00:00Z"))
              .start()) {
        h.advance(Duration.ZERO); // the poll at start: from now, nothing yet
        PollerMatrixTest.awaitPlace(h);
        StringBuilder all = new StringBuilder("[");
        List<String> want = new ArrayList<>();
        for (int i = 1; i <= ITEMS; i++) {
          all.append(i > 1 ? "," : "").append(ContextFullTest.row(i));
          want.add(String.valueOf(i));
        }
        rows[0] = all.append("]").toString(); // six records enter
        stopEndsTheWaitAndEveryItemArrives(h, m -> m.payload().path("#").asString(), want);
      }
    }
  }

  /** Gives the output collector an inbox limit of {@link #LIMIT} and pauses it. */
  static void hold(NodeHarness h) throws Exception {
    var e = h.engine();
    Flow flow = null;
    for (var ns : e.configure().draft().configuration().namespaces()) {
      for (Flow f : ns.flows()) {
        if (f.id().equals("harness")) {
          flow = f;
        }
      }
    }
    List<Node> nodes = new ArrayList<>();
    for (Node n : flow.nodes()) {
      nodes.add(
          n.id().equals(COLLECTOR)
              ? new Node(
                  n.id(), n.inboxId(), n.name(), n.type(), n.config(),
                  new EngineSettings(null, null, null, LIMIT, null, null, null),
                  n.position(), n.primaryId(), n.createdAt(), n.dismissedHints())
              : n);
    }
    e.configure()
        .putFlow(
            new Flow(
                flow.id(), flow.namespaceId(), flow.name(), flow.description(), nodes,
                flow.connections(), flow.inboxPieces()));
    e.configure().deploy("test");
    e.operate().perform("harness", COLLECTOR, "pause", null);
  }

  /**
   * A stop while the poll (here the poll at start, a tick of the
   * engine's schedule) waits for room after the held node ends within the drain window (1 s),
   * ends the poll's wait, raises no alarm; resumed, every item arrives.
   */
  static void stopEndsTheWaitAndEveryItemArrives(
      NodeHarness h, java.util.function.Function<Message, String> id, List<String> want)
      throws Exception {
    hold(h);
    h.restart(); // a server start: the poll at start is a tick due at once
    h.advance(Duration.ZERO);
    Thread inEmit = ServerTicks.awaitWaiting();
    assertThat(inEmit).as("a poll at start waiting for room").isNotNull();
    assertThat(h.alarm()).as("a wait for room is no refusal").isNull();

    Thread restart = Thread.ofPlatform().daemon().start(h::restart);
    long t0 = System.nanoTime();
    restart.join(Duration.ofSeconds(30));
    long ms = restart.isAlive() ? -1 : (System.nanoTime() - t0) / 1_000_000;
    System.out.println("stop and start ms: " + ms);
    assertThat(ms).as("stop and start, ms (-1: hung)").isBetween(0L, 1_000L);
    inEmit.join(Duration.ofSeconds(1));
    assertThat(inEmit.isAlive()).as("the stop ended the poll's wait").isFalse();
    assertThat(h.alarm()).isNull();

    h.engine().operate().perform("harness", COLLECTOR, "resume", null);
    h.advance(Duration.ZERO); // the new listener's poll at start
    List<String> got = new ArrayList<>();
    long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (System.nanoTime() < end && !got.containsAll(want)) {
      Message m = h.poll("out", Duration.ofMillis(200));
      if (m != null) {
        got.add(id.apply(m));
      }
    }
    assertThat(got).as("every item arrives").containsAll(want);
    assertThat(h.alarm()).isNull();
  }
}
