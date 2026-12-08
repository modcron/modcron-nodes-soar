package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.soar.FakeSoar.Reply;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * SOAR's address answering with a web page (a proxy's error page, a wrong address) is said in
 * words with its status and size, never with its text: not in the alarm, the log or the error.
 */
class WebPageAnswerTest {
  /** A proxy's error page, as nginx serves one, with a marker that must never be repeated. */
  static final String PAGE =
      "<html>\r\n<head><title>502 Bad Gateway</title></head>\r\n<body>\r\n<center><h1>502 Bad"
          + " Gateway</h1></center>\r\n<hr><center>nginx MARKER-IN-THE-PAGE</center>\r\n</body>\r\n"
          + "</html>\r\n";

  /** The words for this page, about its size or exact. */
  static final String PAGE_WORDS =
      "SOAR's address answered with a web page, not SOAR \\(HTTP 502, (about )?[0-9,]+ bytes\\):"
          + " check the address";

  static Reply page(int status, String body) {
    return new Reply(
        status, body.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "text/html"));
  }

  static String words(int status, long bytes, boolean about) {
    return "SOAR's address answered with a web page, not SOAR (HTTP "
        + status
        + ", "
        + (about ? "about " : "")
        + String.format(java.util.Locale.ROOT, "%,d bytes", bytes)
        + "): check the address";
  }

  @Test
  void anHtml502AtStartAndOnASendIsSaidInWordsWithoutThePage() throws Exception {
    try (FakeSoar soar = new FakeSoar()) {
      Integration.Shared.forget();
      soar.on("GET", Recorded.API + "/capabilities", page(502, PAGE));
      soar.on("POST", Recorded.API + "/bots/demo-bot/messages", page(502, PAGE));
      try (NodeHarness h =
          NodeHarness.of(SoarIntegrationBot.class)
              .config(Map.of("service", "soar", "bot", "demo-bot", "sender", "demo-user", "text", "hi"))
              .service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY))
              .start()) {
        String alarm = h.awaitAlarm().text();
        // The size is about N from this plugin's words; exact from a kit version that words error
        // pages itself (then the kit's words are used: the same, once).
        assertThat(alarm).matches(PAGE_WORDS).doesNotContain("MARKER").doesNotContain("<");
        h.send("{}");
        String what = h.nextError().error().what();
        assertThat(what)
            .startsWith(alarm)
            .contains("may or may not have been carried out")
            .doesNotContain("MARKER")
            .doesNotContain("<");
        assertThat(String.join("\n", h.log())).doesNotContain("MARKER").doesNotContain("<html");
        assertThat(h.alarm().text()).doesNotContain("MARKER");
        assertThat(soar.requests("POST", Recorded.API + "/bots/demo-bot/messages")).hasSize(1);
      }
    }
  }

  @Test
  void aWebPageWithStatus200IsSaidWithItsExactSize() throws Exception {
    try (FakeSoar soar = new FakeSoar()) {
      Integration.Shared.forget();
      String body = "<!doctype html><p>Welcome to our home page MARKER-IN-THE-PAGE</p>";
      soar.on("GET", Recorded.API + "/capabilities", page(200, body));
      try (NodeHarness h =
          NodeHarness.of(SoarIntegrationGroup.class)
              .config(Map.of("service", "soar", "group", "log-demo-deploys", "sender", "ci", "text", "hi"))
              .service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY))
              .start()) {
        assertThat(h.awaitAlarm().text())
            .isEqualTo(words(200, body.getBytes(StandardCharsets.UTF_8).length, false));
        assertThat(String.join("\n", h.log())).doesNotContain("MARKER");
      }
    }
  }

  @Test
  void theWordsOfAPage() {
    String big = "<html>" + "x".repeat(5000) + "</html>";
    assertThat(Integration.words(504, "<html><body>gone</body></html>"))
        .isEqualTo(words(504, 30, true));
    assertThat(Integration.pageSize(big.substring(0, 2000) + "…")).isEqualTo("more than 2,000 bytes");
    assertThat(Integration.words(502, "  <!DOCTYPE html>")).startsWith("SOAR's address answered");
    // As the kit tells them: XML's own start, and a type saying JSON or XML, are not web pages.
    assertThat(Integration.words(502, "<?xml version=\"1.0\"?><error/>")).isNull();
    assertThat(Integration.isPage("application/json", "<b>")).isFalse();
    assertThat(Integration.isPage("text/html; charset=utf-8", "{}")).isTrue();
    // SOAR's own JSON errors keep SOAR's words.
    assertThat(Integration.words(404, "{\"ok\":false,\"error\":\"no such bot\"}"))
        .isEqualTo("SOAR answered 404: no such bot");
  }
}
