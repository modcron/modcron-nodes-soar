package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** The plugin's list of capabilities is SOAR's recorded {@code GET /capabilities}, entry by entry. */
class CapabilitiesTest {

  @Test
  void theKnownCapabilitiesAreTheRecordedOnes() {
    JsonNode recorded = Recorded.json("capabilities.json").path("capabilities");
    assertThat(recorded).hasSize(15);
    List<Capabilities.Capability> fromSoar = new ArrayList<>();
    for (JsonNode c : recorded) {
      fromSoar.add(
          new Capabilities.Capability(
              c.path("id").asString(),
              c.path("target").asString(),
              c.path("title").asString(),
              c.path("description").asString(),
              c.path("method").asString(),
              c.path("path").asString()));
    }
    assertThat(Capabilities.KNOWN).containsExactlyElementsOf(fromSoar);
  }

  @Test
  void theRecordedCapabilitiesFixtureIsTheSameList() {
    assertThat(Recorded.body("capabilities").path("capabilities"))
        .isEqualTo(Recorded.json("capabilities.json").path("capabilities"));
  }

  @Test
  void botAndGroupArePlainTextWithoutSuggestions() {
    // No suggestions until the live lists: a recorded SOAR's demo names would mislead.
    assertThat(Recorded.body("list-groups").path("groups").findValuesAsString("name"))
        .contains("log-demo-deploys");
    com.modcron.engine.Engine engine =
        com.modcron.engine.Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(SoarIntegrationBot.class, SoarIntegrationGroup.class, SoarIntegrationAction.class)
            .build();
    engine.start();
    try {
      for (var t : engine.monitor().nodeTypes()) {
        for (var f : t.fields()) {
          if (f.name().equals("bot") || f.name().equals("group")) {
            assertThat(f.kind()).as(t.id() + "." + f.name()).isEqualTo("text");
            assertThat(f.options()).as(t.id() + "." + f.name()).isEmpty();
            assertThat(f.help()).as(t.id() + "." + f.name()).contains("as SOAR shows it");
          }
        }
      }
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
  }

  @Test
  void anUnknownCapabilityIsNamedByItsId() {
    assertThat(Capabilities.title("bot.message")).isEqualTo("Send a message to a bot");
    assertThat(Capabilities.title("bot.dance")).isEqualTo("bot.dance");
    assertThat(Integration.switchedOff("bot.dance"))
        .isEqualTo(
            "SOAR has switched off 'bot.dance' for this integration: turn it on in SOAR →"
                + " Settings → Modcron");
  }

  @Test
  void soarsRecordedRefusalsInWords() {
    for (String f : List.of("401-missing-key", "401-wrong-key")) {
      assertThat(Integration.words(401, Recorded.body(f).toString())).isEqualTo(Integration.KEY_REFUSED);
    }
    assertThat(Integration.words(403, Recorded.body("403-capability-disabled").toString()))
        .isEqualTo(Integration.switchedOff("bot.compact"));
    assertThat(Integration.words(404, Recorded.body("bot-message-unknown-bot").toString()))
        .startsWith("SOAR answered 404: ");
    assertThat(Integration.words(409, Recorded.body("action-compact-bot-not-online").toString()))
        .startsWith("SOAR answered 409: ");
    assertThat(Integration.words(502, "<html>bad gateway</html>"))
        .isEqualTo(Integration.webPage(502, "about 24 bytes"));
    assertThat(Integration.words(502, "Bad Gateway")).isNull();
  }
}
