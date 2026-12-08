package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.SmallServer;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A deploy of many SOAR nodes on one service asks SOAR's capabilities once: the nodes start at once
 * and share one answer ({@code Integration.Shared}); another service asks for itself.
 */
class CapabilitiesOnceTest {

  static void awaitCalls(FakeSoar soar, int n) throws InterruptedException {
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (soar.requests("GET", Recorded.API + "/capabilities").size() < n
        && System.nanoTime() < end) {
      Thread.sleep(20);
    }
  }

  @Test
  void sixNodesOnOneServiceAskOnceAndAnotherServiceAsksForItself() throws Exception {
    try (FakeSoar soar = Recorded.standIn();
        FakeSoar other = Recorded.standIn();
        SmallServer server =
            SmallServer.start(
                SoarIntegrationBot.class,
                SoarIntegrationGroup.class,
                SoarIntegrationAction.class,
                SoarIntegrationService.class)) {
      server.service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY));
      server.service("other", new SoarIntegrationService(other.base(), Recorded.KEY));
      for (int i = 0; i < 2; i++) {
        server.node("bot" + i, "soar-integration-bot",
            Map.of("service", "soar", "bot", "nigel", "sender", "tim", "text", "hi"));
        server.node("group" + i, "soar-integration-group",
            Map.of("service", "soar", "group", "log-builds", "sender", "ci", "text", "hi"));
        server.node("action" + i, "soar-integration-action",
            Map.of("service", "soar", "action", "bot.restart", "bot", "nigel"));
      }
      server.node("elsewhere", "soar-integration-bot",
          Map.of("service", "other", "bot", "nigel", "sender", "tim", "text", "hi"));
      server.deploy();
      awaitCalls(soar, 1);
      awaitCalls(other, 1);
      Thread.sleep(500); // any late asker would have asked by now
      assertThat(soar.requests("GET", Recorded.API + "/capabilities")).hasSize(1);
      assertThat(other.requests("GET", Recorded.API + "/capabilities")).hasSize(1);
    }
  }

  @Test
  void anotherKeyForTheSameSoarAsksForItself() throws Exception {
    try (FakeSoar soar = Recorded.standIn()) {
      var a = new SoarIntegrationService(soar.base(), Recorded.KEY);
      var b = new SoarIntegrationService(soar.base() + "/", "mck_" + "1".repeat(64));
      assertThat(Integration.Shared.keyOf(a)).isNotEqualTo(Integration.Shared.keyOf(b));
      assertThat(Integration.Shared.keyOf(a)).doesNotContain(Recorded.KEY);
      // Not a plain hash a key could be guessed back from.
      String plain =
          java.util.HexFormat.of()
              .formatHex(
                  java.security.MessageDigest.getInstance("SHA-256")
                      .digest(Recorded.KEY.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
      assertThat(Integration.Shared.keyOf(a)).doesNotContain(plain);
      assertThat(Integration.Shared.keyOf(new SoarIntegrationService(soar.base() + "/", Recorded.KEY)))
          .isEqualTo(Integration.Shared.keyOf(a));
    }
  }
}
