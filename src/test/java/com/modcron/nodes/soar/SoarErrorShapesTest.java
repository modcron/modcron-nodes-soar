package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/**
 * SOAR's integration API answers every error as {@code {ok: false, error}}, also those its web
 * framework raises before a handler is chosen: an unknown path (404 "no such endpoint"), a wrong
 * method (405), a wrong content type (415), a missing query parameter and a query value of the
 * wrong type (400). Each is said in SOAR's own words, never as an answer the node cannot read.
 */
class SoarErrorShapesTest {

  static String body(String error) {
    return "{\"ok\":false,\"error\":\"" + error + "\"}";
  }

  @Test
  void theIntegrationNodesSaySoarsWordsForEachShape() {
    assertThat(Integration.words(404, body("no such endpoint")))
        .isEqualTo("SOAR answered 404: no such endpoint");
    assertThat(Integration.words(405, body("Method 'PUT' is not supported.")))
        .isEqualTo("SOAR answered 405: Method 'PUT' is not supported.");
    assertThat(Integration.words(415, body("Content-Type 'text/plain' is not supported.")))
        .isEqualTo("SOAR answered 415: Content-Type 'text/plain' is not supported.");
    assertThat(Integration.words(400, body("Required parameter 'types' is not present.")))
        .isEqualTo("SOAR answered 400: Required parameter 'types' is not present.");
    assertThat(Integration.words(400, body("invalid value for 'wait': 'soon' (expected int)")))
        .isEqualTo("SOAR answered 400: invalid value for 'wait': 'soon' (expected int)");
  }

  @Test
  void theOlderNodesSaySoarsWordsForEachShape() {
    assertThat(error(405, body("Method 'PUT' is not supported.")))
        .isEqualTo("Method 'PUT' is not supported.");
    assertThat(error(415, body("Content-Type 'text/plain' is not supported.")))
        .isEqualTo("Content-Type 'text/plain' is not supported.");
    assertThat(error(400, body("invalid value for 'after': 'x' (expected long)")))
        .isEqualTo("invalid value for 'after': 'x' (expected long)");
    // An error that names the bot's state says it.
    assertThat(
            error(409, "{\"ok\":false,\"error\":\"the bot is terminated\",\"botState\":\"terminated\"}"))
        .isEqualTo("the bot is terminated (botState: terminated)");
  }

  static String error(int status, String body) {
    return SoarClient.error(status, body.getBytes(StandardCharsets.UTF_8)).getMessage();
  }
}
