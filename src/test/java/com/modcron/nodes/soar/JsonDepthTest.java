package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.nodes.soar.FakeSoar.Reply;
import org.junit.jupiter.api.Test;

/** JSON from SOAR nested deeper than 200 levels is refused. */
class JsonDepthTest extends SoarTestBase {
  static String nested(int levels) {
    return "[".repeat(levels) + "]".repeat(levels);
  }

  @Test
  void aRequestAnswerNestedTwoHundredLevelsIsKeptAndOneMoreGoesToTheErrorOutput() throws Exception {
    soar.on("GET", "/api/deep", Reply.json(200, nested(200)));
    var node = new SoarRequest();
    var r = result(node, SoarRequestTest.config("GET", "/api/deep", null, null), "{\"v\":\"1\"}");
    assertThat(r.path("body").isArray()).isTrue();
    soar.on("GET", "/api/deeper", Reply.json(200, nested(201)));
    assertThatThrownBy(() ->
            result(node, SoarRequestTest.config("GET", "/api/deeper", null, null), "{\"v\":\"1\"}"))
        .hasMessage("SOAR's answer is nested deeper than 200 levels");
  }

  @Test
  void theMapperIsTheOneSharedByTheNodes() {
    assertThat(SoarClient.JSON.tokenStreamFactory().streamReadConstraints().getMaxNestingDepth())
        .isEqualTo(200);
  }
}
