package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.nodes.soar.FakeSoar.Reply;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

class SoarRequestTest extends SoarTestBase {
  static SoarRequest.Config config(String method, String path, String secret, String body) {
    return new SoarRequest.Config(
        "soar", method, path, secret, Map.of("since", "{{payload.v}}", "x", ""), body, null);
  }

  @Test
  void anyMethodAndPathWithQueryBodyAndBearer() throws Exception {
    soar.on("POST", "/api/hooks/bot/b/h", ok("{\"ok\":true,\"seq\":2}"));
    JsonNode r =
        result(
            new SoarRequest(),
            config(
                "POST", "/api/hooks/bot/{{payload.bot}}/h", "key", "{\"text\":\"{{payload.t}}\"}"),
            "{\"bot\":\"b\",\"t\":\"hi\",\"v\":\"1.2\"}");
    assertThat(r.path("status").asInt()).isEqualTo(200);
    assertThat(r.path("body").path("seq").asInt()).isEqualTo(2);
    var seen = soar.seen.getFirst();
    assertThat(seen.params()).containsExactly(Map.entry("since", "1.2"));
    assertThat(seen.headers().get("authorization")).isEqualTo("Bearer KEY-123");
    assertThat(seen.body().path("text").asString()).isEqualTo("hi");
  }

  @Test
  void noSecretMeansNoAuthorizationAndAnEmptyAnswerIsAnEmptyObject() throws Exception {
    soar.on("GET", "/api/changelog", Reply.empty(204));
    JsonNode r =
        result(new SoarRequest(), config("GET", "/api/changelog", null, null), "{\"v\":\"1\"}");
    assertThat(r.path("status").asInt()).isEqualTo(204);
    assertThat(r.path("body").isObject()).isTrue();
    assertThat(soar.seen.getFirst().headers()).doesNotContainKey("authorization");
  }

  @Test
  void errorsAndBadPathsGoToTheErrorOutput() {
    soar.on("GET", "/api/bot/me", Reply.error(401, "login required"));
    var node = new SoarRequest();
    assertThatThrownBy(() -> result(node, config("GET", "/api/bot/me", null, null), "{}"))
        .hasMessage("SOAR answered 401: login required");
    assertThatThrownBy(
            () -> result(node, config("GET", "https://evil.example/x", null, null), "{}"))
        .hasMessageContaining("single /");
    assertThatThrownBy(() -> result(node, config("GET", "//evil.example/x", null, null), "{}"))
        .hasMessageContaining("single /");
    assertThatThrownBy(() -> result(node, config("POST", "/x", null, "{bad"), "{}"))
        .hasMessageContaining("not valid JSON");
    assertThat(soar.seen).hasSize(1);
  }

  @Test
  void validates() {
    var node = new SoarRequest();
    var d = TestHost.draft(false, false, Set.of());
    assertThat(node.validate(config("GET", "/api/changelog", null, null), d)).isEmpty();
    assertThat(node.validate(config("GET", "http://x/y", null, null), d))
        .extracting("field")
        .containsExactly("path");
    assertThat(node.validate(config("GET", "/x", "nokey", null), d))
        .extracting("field")
        .containsExactly("secret");
  }

  // ------------------------------------------------ templates in the path

  static SoarRequest.Config get(String path) {
    return new SoarRequest.Config("soar", "GET", path, null, null, null, null);
  }

  static String pj(String key, String value) {
    return SoarClient.JSON.createObjectNode().put(key, value).toString();
  }

  @Test
  void aValueInThePathIsEncodedAsOnePiece() throws Exception {
    soar.on("GET", "/api/hooks/bot/.*", ok("{}"));
    result(new SoarRequest(), get("/api/hooks/bot/{{payload.id}}/h"), pj("id", "AA+c=d e"));
    assertThat(soar.seen.getLast().path()).isEqualTo("/api/hooks/bot/AA%2Bc%3Dd%20e/h");
    // A value holding / becomes %2F, which the address check refuses (a proxy could decode it).
    assertThatThrownBy(
            () -> result(new SoarRequest(), get("/api/hooks/bot/{{payload.id}}/h"), pj("id", "a/b")))
        .hasMessageContaining("%2f");
    assertThat(soar.seen).hasSize(1);
  }

  @Test
  void aPathFromTheMessageNeedsTripleBraces() throws Exception {
    soar.on("GET", "/api/changelog", ok("{}"));
    String in = "{\"path\":\"/api/changelog\",\"q\":\"a&b\"}";
    result(new SoarRequest(), get("{{{payload.path}}}?x={{payload.q}}"), in);
    assertThat(soar.seen.getLast().path()).isEqualTo("/api/changelog");
    assertThat(soar.seen.getLast().query()).isEqualTo("x=a%26b");
    assertThatThrownBy(() -> result(new SoarRequest(), get("{{payload.path}}?x={{payload.q}}"), in))
        .hasMessage("The path must start with a single / and be on the SOAR server");
    result(new SoarRequest(), get("{{payload.path}}"), in); // the only placeholder: as it is
    assertThat(soar.seen).hasSize(2);
  }

  @Test
  void theAddressCheckRefusesEveryWayOut() throws Exception {
    try (var other = new FakeSoar()) {
      other.on("GET", ".*", ok("{}"));
      String evil = other.base().substring("http://".length());
      for (String v :
          new String[] {
            "@" + evil + "/x",
            "//" + evil + "/x",
            "." + evil + "/x",
            other.base() + "/x",
            "/../x",
            "/api/%2e%2e/x",
            "/api/%2E/x"
          }) {
        assertThatThrownBy(() -> result(new SoarRequest(), get("{{{payload.p}}}"), pj("p", v)))
            .as(v)
            .isInstanceOf(com.modcron.node.NodeError.class)
            .hasMessageNotContaining("KEY-123");
      }
      assertThat(other.seen).isEmpty();
      assertThat(soar.seen).isEmpty();
    }
    // {{ }} encodes ../../x to ..%2F..%2Fx, which is refused too (a proxy could decode it).
    assertThatThrownBy(
            () -> result(new SoarRequest(), get("/api/{{payload.p}}"), pj("p", "../../x")))
        .hasMessageContaining("%2f");
  }

  @Test
  void theClientChecksEveryAddress() throws Exception {
    var c = new SoarClient(TestHttp.plain(), soar.base() + "/soar", java.time.Duration.ofSeconds(5), 1, m -> {});
    String hostPort = soar.base().substring("http://".length());
    for (String bad :
        new String[] {
          "http://" + hostPort + "@evil.example/soar/x",
          "http://" + hostPort + ".evil.example/soar/x",
          "https://evil.example/soar/x",
          "http://u@" + hostPort + "/soar/x",
          "https://" + hostPort + "/soar/x",
          soar.base() + "/other/x",
          soar.base() + "/soarx",
          soar.base() + "/soar/../x",
          soar.base() + "/soar/%2e%2e/x",
          soar.base() + "/soar/a%2fb",
          soar.base() + "/soar/a%2Fb",
          soar.base() + "/soar/a%5cb",
          soar.base() + "/soar/a%5C..",
          soar.base() + "/soar/%2e%2e%2fx",
          soar.base() + "/soar/a\\b",
          "/soar/x"
        }) {
      assertThatThrownBy(() -> c.checkAddress(bad))
          .as(bad)
          .isInstanceOf(com.modcron.node.NodeError.class);
    }
    c.checkAddress(soar.base() + "/soar/api/x?y=1");
    c.checkAddress(soar.base() + "/soar/api/x?y=a%2Fb%5c"); // after the query is fine
    c.checkAddress(soar.base() + "/soar");
  }

  @Test
  void validateUsesTheUrlPathRules() {
    var node = new SoarRequest();
    var d = TestHost.draft(false, false, Set.of());
    assertThat(node.validate(get("/api/hooks/bot/{{payload.b}}/h"), d)).isEmpty();
    assertThat(node.validate(get("{{{payload.path}}}?x={{payload.q}}"), d)).isEmpty();
    assertThat(node.validate(get("{{payload.path}}"), d)).isEmpty();
    assertThat(node.validate(get("{{payload.path}}?x={{payload.q}}"), d))
        .singleElement()
        .satisfies(p -> assertThat(p.message()).contains("{{{payload.path}}}"));
    assertThat(node.validate(get("//{{payload.h}}/x"), d)).hasSize(1);
    assertThat(node.validate(get("/x/{{payload.q"), d)).hasSize(1);
    assertThat(node.validate(get("/x/{{bad}}"), d)).hasSize(1);
  }
}
