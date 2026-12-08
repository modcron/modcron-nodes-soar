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
  void botGroupActionAndParametersComeLiveFromTheService() {
    com.modcron.engine.Engine engine =
        com.modcron.engine.Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(SoarIntegrationBot.class, SoarIntegrationGroup.class, SoarIntegrationAction.class)
            .build();
    engine.start();
    try {
      for (var t : engine.monitor().nodeTypes()) {
        for (var f : t.fields()) {
          String where = t.id() + "." + f.name();
          switch (f.name()) {
            case "bot", "group" -> {
              assertThat(f.kind()).as(where).isEqualTo("select");
              assertThat(f.optionsFrom()).as(where).isEqualTo(f.name() + "s");
              assertThat(f.optionsDependOn()).as(where).containsExactly("service");
              // No demo names to fall back on: a typed name when SOAR cannot be asked.
              assertThat(f.options()).as(where).isEmpty();
              assertThat(f.templates()).as(where).isTrue();
            }
            case "action" -> {
              assertThat(f.kind()).as(where).isEqualTo("select");
              assertThat(f.optionsFrom()).as(where).isEqualTo("actions");
              assertThat(f.optionsDependOn()).as(where).containsExactly("service");
            }
            case "params" -> {
              assertThat(f.kind()).as(where).isEqualTo("params");
              assertThat(f.paramsFrom()).as(where).isEqualTo("action");
              assertThat(f.optionsDependOn()).as(where).containsExactly("service", "action");
            }
            default -> {}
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
