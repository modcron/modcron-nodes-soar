package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.nodes.soar.FakeSoar.Reply;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * A refused context write in the SOAR triggers: Datatable In keeps its
 * place, raises the node's alarm and sends nothing twice; Bot In sends a post on although its
 * replay memory is refused, and says so. The harness's engine has a tiny share (contextBytes); a
 * ballast key fills it.
 */
class ContextFullTest {
  static final Instant T0 = Instant.parse("2026-12-05T00:00:00Z");

  @BeforeEach
  void quick() {
    SoarClients.sleeper = ms -> {};
  }

  @AfterEach
  void restore() {
    SoarClients.sleeper = null;
  }

  static JsonNode text(int chars) {
    return tools.jackson.databind.node.JsonNodeFactory.instance.stringNode("x".repeat(chars));
  }

  /** Fills the node's context to the brim: after this, any growth is refused. */
  static void fill(NodeHarness h) {
    var ops = h.engine().operate();
    int lo = 0;
    int hi = 1 << 20;
    while (lo < hi) {
      int mid = (lo + hi + 1) / 2;
      try {
        ops.setContext("test", Context.Level.NODE, NodeHarness.NODE_ID, "ballast", text(mid));
        lo = mid;
      } catch (ContextFull e) {
        hi = mid - 1;
      }
    }
  }

  static void unfill(NodeHarness h) {
    h.engine().operate().deleteContext("test", Context.Level.NODE, NodeHarness.NODE_ID, "ballast");
  }

  static String row(int n) {
    return "{\"#\":" + n + ",\"title\":\"r" + n + "\",\"_version\":1}";
  }

  @Test
  void datatableInKeepsItsPlaceRaisesTheAlarmAndSendsEachRecordOnce() throws Exception {
    String[] rows = {"[" + row(1) + "]"};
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
          NodeHarness.of(PollerMatrixTest.TSoarDatatableIn.class)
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
              .contextBytes(64 * 1024)
              .start()) {
        h.advance(Duration.ZERO); // the poll at start: a tick due at once
        PollerMatrixTest.awaitPlace(h);
        PollTicks.awaitFirstPollOver(h);
        JsonNode placeBefore = h.context(Context.Level.NODE).get(SoarDatatableIn.STATE_KEY);
        fill(h);
        rows[0] = "[" + row(1) + "," + row(2) + "]"; // record 2 enters

        // Six polls (the rule fails a stuck trigger after 5 in a row): the place cannot be saved.
        for (int i = 0; i < 6; i++) {
          h.advance(Duration.ofSeconds(60));
          PollerMatrixTest.settle(h);
          assertThat(h.alarm()).as("poll " + i).isNotNull();
          assertThat(h.alarm().text()).containsIgnoringCase("context is full");
          assertThat(h.alarm().text()).contains("the trigger's place could not be saved");
          assertThat(h.context(Context.Level.NODE).get(SoarDatatableIn.STATE_KEY))
              .as("the place has not moved")
              .isEqualTo(placeBefore);
          h.expectNothing(Duration.ofMillis(100)); // nothing is sent while it cannot be noted
          assertThat(h.report().crashes()).as("never counted as stuck").isZero();
        }

        unfill(h);
        h.advance(Duration.ofSeconds(60));
        PollerMatrixTest.settle(h);
        assertThat(h.alarm()).isNull();
        var entered = h.next("out");
        assertThat(entered.payload().path("#").asInt()).isEqualTo(2);
        assertThat(entered.tags()).containsExactly("entered");
        assertThat(h.context(Context.Level.NODE).get(SoarDatatableIn.STATE_KEY))
            .isNotEqualTo(placeBefore);
        h.advance(Duration.ofSeconds(60));
        PollerMatrixTest.settle(h);
        h.expectNothing(Duration.ofMillis(200)); // nothing twice
        assertThat(h.report().crashes()).isZero();
      }
    }
  }

  // --------------------------------------------------------------- Bot In

  static String signedBody(long seq) {
    return SoarBotInTest.body(seq);
  }

  com.modcron.node.HttpReply post(NodeHarness h, long seq) throws Exception {
    String body = signedBody(seq);
    long ts = SoarBotInTest.NOW.getEpochSecond();
    return h.http(
        "POST",
        SoarBotInTest.PATH,
        Map.of(
            "Content-Type",
            "application/json",
            "X-SOAR-Timestamp",
            Long.toString(ts),
            "X-SOAR-Signature",
            SoarBotInTest.sign(
                SoarBotInTest.SECRET, Long.toString(ts), body.getBytes(StandardCharsets.UTF_8))),
        body.getBytes(StandardCharsets.UTF_8),
        Duration.ofSeconds(10));
  }

  @Test
  void botInSendsAPostOnWhenItsReplayMemoryIsRefusedAndSaysSo() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(SoarBotIn.class)
            .config(Map.of("path", SoarBotInTest.PATH, "signingSecret", "support-signing"))
            .secret("support-signing", SoarBotInTest.SECRET)
            .startingAt(SoarBotInTest.NOW)
            .contextBytes(64 * 1024)
            .start()) {
      fill(h);
      assertThat(post(h, 1).status()).isEqualTo(200);
      assertThat(h.next("out").payload().path("seq").asLong())
          .as("sent on, not blocked")
          .isEqualTo(1);
      assertThat(h.alarm()).isNotNull();
      assertThat(h.alarm().text()).containsIgnoringCase("replay memory not stored");
      assertThat(h.alarm().text()).containsIgnoringCase("context is full");

      // SOAR sends the same post again: still dropped, from memory.
      assertThat(post(h, 1).status()).isEqualTo(200);
      h.expectNothing(Duration.ofMillis(200));

      // Room again: the next post is remembered, and the alarm ends.
      unfill(h);
      assertThat(post(h, 2).status()).isEqualTo(200);
      assertThat(h.next("out").payload().path("seq").asLong()).isEqualTo(2);
      assertThat(h.alarm()).isNull();
      assertThat(post(h, 2).status()).isEqualTo(200);
      h.expectNothing(Duration.ofMillis(200)); // remembered now: a retry is dropped
      // The seq sent on while it was refused is written on recovery: its retry is dropped too.
      assertThat(post(h, 1).status()).isEqualTo(200);
      h.expectNothing(Duration.ofMillis(200));
    }
  }
}
