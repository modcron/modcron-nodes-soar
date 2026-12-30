package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import com.modcron.nodes.soar.FakeSoar.Reply;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SoarClientTest extends SoarTestBase {
  SoarClient client(List<Long> waits) {
    return new SoarClient(TestHttp.plain(), soar.base(), java.time.Duration.ofSeconds(5), 4, waits::add);
  }

  void freshSoar() {
    soar.close();
    try {
      soar = new FakeSoar();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void sendsTheBearerKeyOnlyWhenGiven() throws Exception {
    soar.on("GET", "/api/changelog", ok("[]"));
    var c = client(new ArrayList<>());
    c.call("GET", "/api/changelog", null, null, "KEY-123");
    c.call("GET", "/api/changelog", null, null, null);
    assertThat(soar.seen.get(0).headers().get("authorization")).isEqualTo("Bearer KEY-123");
    assertThat(soar.seen.get(1).headers()).doesNotContainKey("authorization");
  }

  @Test
  void throttlingIsRepeatedAfterTheTimeSoarAsksFor() throws Exception {
    AtomicInteger n = new AtomicInteger();
    soar.on(
        "GET",
        "/x",
        s ->
            n.incrementAndGet() < 3
                ? new Reply(
                    429,
                    "{\"error\":\"slow down\"}".getBytes(),
                    java.util.Map.of("Retry-After", "7"))
                : ok("{\"a\":1}"));
    List<Long> waits = new ArrayList<>();
    assertThat(client(waits).call("GET", "/x", null, null, null).path("a").asInt()).isEqualTo(1);
    assertThat(waits).containsExactly(7000L, 7000L);
  }

  @Test
  void backsOffWithoutRetryAfterAndGivesUp() {
    soar.on("GET", "/x", Reply.error(503, "busy"));
    List<Long> waits = new ArrayList<>();
    assertThatThrownBy(() -> client(waits).call("GET", "/x", null, null, null))
        .isInstanceOf(SoarException.class)
        .hasMessage("busy");
    assertThat(waits).containsExactly(1000L, 2000L, 4000L);
  }

  @Test
  void errorsCarryTheStatusAndSoarsMessageAndAreNotRepeated() {
    soar.on("GET", "/x", Reply.error(403, "this REST key is read-only"));
    assertThatThrownBy(() -> client(new ArrayList<>()).call("GET", "/x", null, null, null))
        .isInstanceOfSatisfying(
            SoarException.class,
            e -> {
              assertThat(e.status()).isEqualTo(403);
              assertThat(e.describe()).isEqualTo("SOAR answered 403: this REST key is read-only");
            });
    assertThat(soar.seen).hasSize(1);
  }

  @Test
  void webhookErrorShapeAndPlainTextAreUnderstood() {
    assertThat(
            SoarClient.error(404, "{\"ok\":false,\"error\":\"not found\"}".getBytes()).getMessage())
        .isEqualTo("not found");
    assertThat(SoarClient.error(502, "<html> Bad   gateway </html>".getBytes()).getMessage())
        .isEqualTo("<html> Bad gateway </html>");
    assertThat(SoarClient.error(500, new byte[0]).getMessage()).isEqualTo("no message");
  }

  @Test
  void aSecretInThePathNeverReachesAnErrorMessage() throws Exception {
    var c = new SoarClient(TestHttp.plain(), "http://127.0.0.1:1", java.time.Duration.ofSeconds(2), 1, ms -> {});
    assertThatThrownBy(() -> c.call("POST", "/api/hooks/g/SECRETINPATH", null, null, null))
        .isInstanceOf(com.modcron.node.NodeError.class)
        .satisfies(e -> assertThat(e.getMessage() + e.getCause()).doesNotContain("SECRETINPATH"));
    assertThatThrownBy(() -> c.call("GET", "/a b\\c", null, null, "KEY"))
        .hasMessageContaining("not valid")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("a b"));
  }

  @Test
  void waitIsCappedAtAMinute() {
    assertThat(SoarClient.waitMillis("500", 1)).isEqualTo(60_000);
    assertThat(SoarClient.waitMillis(null, 3)).isEqualTo(4000);
  }

  @Test
  void anAnswerOverTheLimitIsRefused() {
    soar.on("GET", "/big", s -> new Reply(200, new byte[2048], java.util.Map.of()));
    assertThatThrownBy(
            () -> client(new ArrayList<>()).raw("GET", "/big", null, null, null, null, 1000))
        .hasMessageContaining("larger than");
    assertThat(
            org.assertj.core.api.Assertions.catchThrowable(() ->
                SoarClient.read(
                    new java.io.ByteArrayInputStream(new byte[(int) SoarClient.ERROR_BYTES + 1]),
                    SoarClient.ERROR_BYTES)))
        .hasMessage("The answer is larger than 65,536 bytes");
  }

  @Test
  void nothingButAPathOnTheSoarServerIsEverCalled() {
    var c = client(new ArrayList<>());
    for (String bad : List.of("http://evil.example/x", "//evil.example/x", "evil/../x://y")) {
      assertThatThrownBy(() -> c.raw("GET", bad, null, null, null, "KEY"))
          .hasMessageContaining("single /");
    }
    assertThat(soar.seen).isEmpty();
  }

  @Test
  void pathOfAcceptsOnlyAddressesUnderTheService() throws Exception {
    var c =
        new SoarClient(TestHttp.plain(), "https://soar.example/base", java.time.Duration.ofSeconds(5), 4, w -> {});
    assertThat(c.pathOf("https://soar.example/base/api/remote/v1/files/f812"))
        .isEqualTo("/api/remote/v1/files/f812");
    assertThat(c.pathOf("https://SOAR.example:443/base/api/remote/v1/files/f1?x=1"))
        .isEqualTo("/api/remote/v1/files/f1?x=1");
    for (String bad :
        List.of(
            "https://evil.example/base/api/remote/v1/files/f1",
            "http://soar.example/base/api/remote/v1/files/f1",
            "https://soar.example:8443/base/api/remote/v1/files/f1",
            "https://soar.example/other/files/f1",
            "https://user@soar.example/base/files/f1",
            "https://soar.example/base/api/%2e%2e/files/f1",
            "https://soar.example/base/api%2Ffiles/f1",
            // a segment with ;parameters is still a dot segment
            "https://soar.example/base/..;/admin",
            "https://soar.example/base/api/.;x=1/files/f1",
            "https://soar.example/base/api/%2e%2E;/admin")) {
      assertThatThrownBy(() -> c.pathOf(bad))
          .as(bad)
          .isInstanceOf(com.modcron.node.NodeError.class);
    }
  }

  @Test
  void aConflictNamesTheBotState() {
    var e =
        SoarClient.error(
            409,
            "{\"ok\":false,\"error\":\"the bot is terminated\",\"botState\":\"terminated\"}"
                .getBytes());
    assertThat(e.describe())
        .isEqualTo("SOAR answered 409: the bot is terminated (botState: terminated)");
  }

  @Test
  void aRefusedConnectionIsToldApartFromALostAnswer() {
    assertThat(SoarClient.refused(new java.io.IOException("x", new java.net.ConnectException())))
        .isTrue();
    assertThat(SoarClient.refused(new java.io.IOException("header parser received no bytes")))
        .isFalse();
  }

  @Test
  void aDroppedAnswerIsLostNotUnsent() {
    soar.on("POST", "/y", Reply.drop());
    var c = client(new ArrayList<>());
    assertThatThrownBy(
            () -> c.once("POST", "/y", null, new byte[] {1}, "application/json", null, 100))
        .isInstanceOf(SoarClient.Lost.class);
  }

  @Test
  void aPostAnswered5xxIsNotSentAgain() {
    for (int status : new int[] {500, 502, 503, 504}) {
      freshSoar();
      soar.on("POST", "/y", Reply.error(status, "upstream timed out"));
      var waits = new ArrayList<Long>();
      assertThatThrownBy(
              () -> client(waits).call("POST", "/y", null, FakeSoar.J.createObjectNode(), null))
          .isInstanceOf(SoarException.class)
          .hasMessageEndingWith("(not repeated, as it is not safe to repeat)");
      assertThat(soar.requests("POST", "/y")).as("POSTs after a " + status).hasSize(1);
      assertThat(waits).isEmpty();
    }
  }

  @Test
  void aPostThatWasThrottledIsSentAgain() throws Exception {
    AtomicInteger n = new AtomicInteger();
    soar.on(
        "POST",
        "/y",
        s -> n.incrementAndGet() == 1 ? Reply.error(429, "slow down") : ok("{\"ok\":true}"));
    assertThat(
            client(new ArrayList<>())
                .call("POST", "/y", null, FakeSoar.J.createObjectNode(), null)
                .path("ok"))
        .isNotNull();
    assertThat(soar.requests("POST", "/y")).hasSize(2);
  }

  @Test
  void aPostWhoseAnswerWasLostIsNotSentAgain() {
    soar.on("POST", "/y", Reply.drop());
    var waits = new ArrayList<Long>();
    assertThatThrownBy(
            () -> client(waits).call("POST", "/y", null, FakeSoar.J.createObjectNode(), null))
        .isInstanceOf(NodeError.class)
        .hasMessageEndingWith("(not repeated, as it is not safe to repeat)");
    assertThat(soar.requests("POST", "/y")).hasSize(1);
    assertThat(waits).isEmpty();
  }

  @Test
  void aCallThatIsSafeToRepeatIsSentAgainAfter5xxAndAfterALostAnswer() throws Exception {
    for (String method : new String[] {"GET", "HEAD", "OPTIONS"}) {
      freshSoar();
      AtomicInteger n = new AtomicInteger();
      soar.on(
          method,
          "/z",
          s -> n.incrementAndGet() == 1 ? Reply.error(502, "bad gateway") : ok("{\"a\":1}"));
      client(new ArrayList<>()).call(method, "/z", null, null, null);
      assertThat(soar.requests(method, "/z")).as(method).hasSize(2);
    }
    freshSoar();
    AtomicInteger n = new AtomicInteger();
    soar.on("GET", "/z", s -> n.incrementAndGet() == 1 ? Reply.drop() : ok("{\"a\":1}"));
    client(new ArrayList<>()).call("GET", "/z", null, null, null);
    assertThat(soar.requests("GET", "/z")).hasSize(2);
  }

  @Test
  void aPutDeletePatchOrPostThatMayHaveBeenCarriedOutIsNeverSentAgain() throws Exception {
    for (String method : new String[] {"PUT", "DELETE", "PATCH", "POST"}) {
      for (boolean lost : new boolean[] {true, false}) {
        freshSoar();
        soar.on(method, "/z", s -> lost ? Reply.drop() : Reply.error(503, "busy"));
        var waits = new ArrayList<Long>();
        assertThatThrownBy(() -> client(waits).call(method, "/z", null, null, null))
            .as(method + (lost ? " lost" : " 503"))
            .hasMessageContaining("may or may not have been carried out");
        assertThat(soar.requests(method, "/z")).as(method).hasSize(1);
        assertThat(waits).isEmpty();
      }
    }
  }

  @Test
  void aThrottledPutIsStillSentAgainForNothingWasDone() throws Exception {
    AtomicInteger n = new AtomicInteger();
    soar.on("PUT", "/z", s -> n.incrementAndGet() == 1 ? Reply.error(429, "slow") : ok("{\"a\":1}"));
    client(new ArrayList<>()).call("PUT", "/z", null, null, null);
    assertThat(soar.requests("PUT", "/z")).hasSize(2);
  }

  @Test
  void aDeleteMarkedRepeatableIsSentAgainAfterA5xx() throws Exception {
    AtomicInteger n = new AtomicInteger();
    soar.on("DELETE", "/z", s -> n.incrementAndGet() == 1 ? Reply.error(502, "bad") : ok("{}"));
    client(new ArrayList<>()).call("DELETE", "/z", null, null, null, true);
    assertThat(soar.requests("DELETE", "/z")).hasSize(2);
  }

  /**
   * A GET whose answer never comes used to be tried 5 times, each up to the time limit: 5 times the
   * limit inside a handler. All tries of one call now end within twice the limit.
   */
  @Test
  void allTriesOfOneCallEndWithinTwiceTheTimeLimit() throws Exception {
    try (var server = new java.net.ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress())) {
      var accepted = new java.util.concurrent.atomic.AtomicInteger();
      var held = new java.util.concurrent.CopyOnWriteArrayList<java.net.Socket>();
      Thread.ofVirtual()
          .start(() -> {
            while (!server.isClosed()) {
              try {
                held.add(server.accept()); // read nothing, answer nothing: a stalled call
                accepted.incrementAndGet();
              } catch (java.io.IOException e) {
                return;
              }
            }
          });
      var client =
          new SoarClient(
              TestHttp.plain(),
              "http://127.0.0.1:" + server.getLocalPort(),
              java.time.Duration.ofSeconds(1),
              5,
              ms -> {});
      // No real elapsed time is asserted (a loaded machine stretches it): the deadline shows in
      // the words, which the refused retry decides, and in the tries made (five without it).
      assertThatThrownBy(() -> client.raw("GET", "/x", java.util.Map.of(), null, null, null))
          .isInstanceOf(com.modcron.node.NodeError.class)
          .hasMessageContaining("given up after 2 s");
      assertThat(accepted.get()).isLessThanOrEqualTo(2);
      for (var s : held) {
        s.close();
      }
    }
  }

  /**
   * a DELETE repeated after a 5xx whose first try went through gets a 404;
   * that is the delete done, not an error. A 404 on a first try stays an error.
   */
  @Test
  void a404OnARepeatedDeleteIsTheDeleteDone() throws Exception {
    var calls = new AtomicInteger();
    soar.on(
        "DELETE",
        "/d",
        s -> calls.incrementAndGet() == 1 ? Reply.error(503, "busy") : Reply.error(404, "no such"));
    assertThat(
            client(new ArrayList<>())
                .raw("DELETE", "/d", java.util.Map.of(), null, null, null, 1000000, true)
                .status())
        .isEqualTo(204);
    assertThat(calls).hasValue(2);
    soar.on("DELETE", "/gone", Reply.error(404, "no such"));
    assertThatThrownBy(() ->
            client(new ArrayList<>())
                .raw("DELETE", "/gone", java.util.Map.of(), null, null, null, 1000000, true))
        .isInstanceOf(SoarException.class)
        .hasMessageContaining("no such");
    // A user's DELETE is not repeated, so a 404 is never "done".
    assertThatThrownBy(() ->
            client(new ArrayList<>()).raw("DELETE", "/gone", java.util.Map.of(), null, null, null))
        .isInstanceOf(SoarException.class);
  }

  /** SOAR under a base path behind a proxy, /soar/..;/admin. */
  @Test
  void aDotSegmentWithASemicolonCannotLeaveTheBasePath() {
    var c =
        new SoarClient(TestHttp.plain(), "https://soar.example/soar", java.time.Duration.ofSeconds(5), 1, w -> {});
    for (String path : List.of("/..;/admin", "/api/..;jsessionid=1/..;/admin", "/./;/x")) {
      assertThatThrownBy(() -> c.raw("GET", path, java.util.Map.of(), null, null, null))
          .as(path)
          .isInstanceOf(NodeError.class)
          .hasMessageContaining("segment");
    }
  }

  /**
   * A dot segment followed by an encoded ; or by a : (also encoded) is still a dot segment: a proxy
   * may decode %3b before the server cuts the parameters, and some servers cut at a : as well.
   */
  @Test
  void aDotSegmentWithAnEncodedSemicolonOrAColonCannotLeaveTheBasePath() {
    var c =
        new SoarClient(TestHttp.plain(), "https://soar.example/soar", java.time.Duration.ofSeconds(5), 1, w -> {});
    for (String path :
        List.of("/..%3b/admin", "/..%3B/admin", "/%2e%2e%3bx/admin", "/..:/admin", "/..%3a/admin", "/.%3A/x")) {
      assertThatThrownBy(() -> c.raw("GET", path, java.util.Map.of(), null, null, null))
          .as(path)
          .isInstanceOf(NodeError.class)
          .hasMessageContaining("segment");
    }
    // A : inside an ordinary segment is left alone.
    assertThat(c.pathOf("https://soar.example/soar/api/files/a:b")).isEqualTo("/api/files/a:b");
  }

  /** Working memory that counts what is held, keeps the most held at once, and may refuse. */
  static final class Counted implements com.modcron.node.NodeMemory {
    final java.util.concurrent.atomic.AtomicLong held = new java.util.concurrent.atomic.AtomicLong();
    final java.util.concurrent.atomic.AtomicLong most = new java.util.concurrent.atomic.AtomicLong();
    volatile boolean refuse;

    @Override
    public com.modcron.node.MemoryLease reserve(long bytes) {
      if (refuse) {
        throw new com.modcron.node.Overloaded("No working memory now (the test's)");
      }
      take(bytes);
      long[] mine = {bytes};
      return new com.modcron.node.MemoryLease() {
        @Override
        public long bytes() {
          return mine[0];
        }

        @Override
        public void grow(long more) {
          take(more);
          mine[0] += more;
        }

        @Override
        public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
          held.addAndGet(-mine[0]);
          mine[0] = 0;
        }
      };
    }

    @Override
    public com.modcron.node.MemoryLease reserve(long bytes, java.time.Duration wait) {
      return reserve(bytes);
    }

    private void take(long bytes) {
      most.accumulateAndGet(held.addAndGet(bytes), Math::max);
    }
  }

  SoarClient counted(Counted memory) {
    return new SoarClient(TestHttp.plain(), soar.base(), java.time.Duration.ofSeconds(5), 1, w -> {}, memory);
  }

  /**
   * A JSON answer larger than the 10 MB this client once read at most is read and parsed in room
   * reserved for both first, and the room is given back once it is parsed.
   */
  @Test
  void aJsonAnswerOfElevenMegabytesIsReadAndParsedInRoomReservedForIt() throws Exception {
    byte[] big = ("{\"pad\":\"" + "x".repeat(11 << 20) + "\"}").getBytes(java.nio.charset.StandardCharsets.UTF_8);
    soar.on("GET", "/big", s -> new Reply(200, big, java.util.Map.of("Content-Type", "application/json")));
    var memory = new Counted();
    var j = counted(memory).call("GET", "/big", null, null, null);
    assertThat(j.path("pad").asString()).hasSize(11 << 20);
    assertThat(memory.most.get())
        .isGreaterThanOrEqualTo(
            com.modcron.node.MemoryEstimate.bytes(big.length)
                + com.modcron.node.MemoryEstimate.jsonText(big.length));
    assertThat(memory.held.get()).as("given back").isZero();
  }

  /** No room for an answer: a read is refused in the server's words; a write says it may have been done. */
  @Test
  void noRoomForAnAnswerIsRefusedAndAWriteSaysItMayHaveBeenCarriedOut() {
    soar.on("GET", "/x", ok("{\"a\":1}"));
    soar.on("POST", "/x", ok("{\"a\":1}"));
    var memory = new Counted();
    memory.refuse = true;
    assertThatThrownBy(() -> counted(memory).call("GET", "/x", null, null, null))
        .isInstanceOf(com.modcron.node.Overloaded.class)
        .hasMessageContaining("the test's");
    assertThatThrownBy(() -> counted(memory).call("POST", "/x", null, null, null))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("No working memory to read SOAR's answer now")
        .hasMessageEndingWith(SoarClient.NOT_REPEATED);
    assertThat(soar.requests("POST", "/x")).as("sent once, not again").hasSize(1);
  }
}
