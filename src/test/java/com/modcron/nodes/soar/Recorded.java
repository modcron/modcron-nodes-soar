package com.modcron.nodes.soar;

import com.modcron.nodes.soar.FakeSoar.Reply;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/**
 * SOAR's recorded answers of its integration API, recorded from a real SOAR 1.1.0 test server, with the names changed to made-up ones, kept in {@code
 * src/test/resources/soar-integrations/}:
 *
 * <ul>
 *   <li>{@code capabilities.json} (the 15 capabilities), {@code wait-answer.json} (a send that
 *       waited for the end of the bot's turn, with replies) and {@code timeout-answer.json} (a send
 *       whose wait ran out);
 *   <li>{@code fixtures/*.json}: real answers of a SOAR v1.1.0 test server, each {@code {request,
 *       response: {status, body}}} (see its README): 401, 403, the capabilities, the bot and group
 *       lists, sends with and without a wait, a follow-up read, a stopped and an unknown bot, group
 *       sends, actions and a 409.
 * </ul>
 *
 * A stand-in SOAR answers with these, and only to the right integration key; any other key gets
 * the recorded 401. The tests match SOAR's answers by status, never by SOAR's error text.
 */
final class Recorded {
  private Recorded() {}

  static final String KEY = "mck_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
  static final String API = "/api/integrations/v1";

  static byte[] bytes(String name) {
    try (InputStream in = Recorded.class.getResourceAsStream("/soar-integrations/" + name)) {
      if (in == null) {
        throw new IllegalStateException("No recorded answer " + name);
      }
      return in.readAllBytes();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static JsonNode json(String name) {
    return FakeSoar.J.readTree(bytes(name));
  }

  /** A top-level recorded answer as it is, 200, JSON. */
  static Reply answer(String name) {
    return new Reply(200, bytes(name), Map.of("Content-Type", "application/json"));
  }

  /** A recorded fixture ({@code fixtures/<name>.json}): the whole file. */
  static JsonNode fixture(String name) {
    return json("fixtures/" + name + ".json");
  }

  /** The body SOAR answered in a fixture. */
  static JsonNode body(String name) {
    return fixture(name).path("response").path("body");
  }

  /** SOAR's answer in a fixture: its status and body. */
  static Reply reply(String name) {
    JsonNode r = fixture(name).path("response");
    return new Reply(
        r.path("status").asInt(),
        FakeSoar.J.writeValueAsBytes(r.path("body")),
        Map.of("Content-Type", "application/json"));
  }

  /** SOAR's 401 for a wrong, rotated or revoked key, as recorded. */
  static final Reply REFUSED_KEY = reply("401-wrong-key");

  /** Whether the call carried the right key. */
  static boolean keyed(FakeSoar.Seen s) {
    return ("Bearer " + KEY).equals(s.headers().get("authorization"));
  }

  /** The recorded answer to the right key, the recorded 401 to any other. */
  static java.util.function.Function<FakeSoar.Seen, Reply> keyedReply(String fixture) {
    return s -> keyed(s) ? reply(fixture) : REFUSED_KEY;
  }

  /** A stand-in SOAR: {@code GET /capabilities} answers the recorded fixture (SOAR 1.1.0). */
  static FakeSoar standIn() throws IOException {
    return standIn("capabilities");
  }

  /** A stand-in SOAR whose {@code GET /capabilities} answers this fixture. */
  static FakeSoar standIn(String capabilities) throws IOException {
    Integration.Shared.forget(); // a new stand-in may reuse a port an earlier test's had
    FakeSoar soar = new FakeSoar();
    soar.on("GET", API + "/capabilities", keyedReply(capabilities));
    return soar;
  }
}
