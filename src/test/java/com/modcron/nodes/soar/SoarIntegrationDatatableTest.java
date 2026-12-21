package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * SOAR Datatable (integration) in a real engine against a stand-in SOAR answering SOAR's recorded
 * datatable calls ({@code datatables/}); the node's request is checked against the recorded one,
 * and after every test each call made is one SOAR listed.
 */
class SoarIntegrationDatatableTest {
  static final String D = "datatables/";
  static final String API = Recorded.API;

  FakeSoar soar;
  NodeHarness h;

  static JsonNode rec(String name) {
    return Recorded.json(D + name + ".json");
  }

  static FakeSoar.Reply reply(String name) {
    JsonNode r = rec(name).path("response");
    return new FakeSoar.Reply(
        r.path("status").asInt(),
        FakeSoar.J.writeValueAsBytes(r.path("body")),
        Map.of("Content-Type", "application/json"));
  }

  /** The recorded request's path without its query. */
  static String pathOf(String name) {
    String p = rec(name).path("request").path("path").asString();
    int q = p.indexOf('?');
    return q < 0 ? p : p.substring(0, q);
  }

  static Map<String, String> queryOf(String name) {
    String p = rec(name).path("request").path("path").asString();
    int q = p.indexOf('?');
    return FakeEvents.query(q < 0 ? null : p.substring(q + 1));
  }

  /** Answers the recording's method and path with its answer (to the right key). */
  void route(String name) {
    String method = rec(name).path("request").path("method").asString();
    soar.on(
        method,
        java.util.regex.Pattern.quote(pathOf(name)),
        s -> Recorded.keyed(s) ? reply(name) : Recorded.REFUSED_KEY);
  }

  @BeforeEach
  void up() throws Exception {
    Integration.Shared.forget();
    soar = new FakeSoar();
    caps("capabilities");
  }

  void caps(String name) {
    soar.on("GET", API + "/capabilities", s -> reply(name));
  }

  @AfterEach
  void down() {
    if (h != null) {
      assertThat(String.join("\n", h.log())).doesNotContain(Recorded.KEY);
      h.close();
    }
    soar.close();
    // every call is one SOAR lists: /capabilities or a datatable path of SOAR's
    for (FakeSoar.Seen s : soar.seen) {
      assertThat(s.path())
          .matches(API + "(/capabilities|/datatables(/[^/]+(/records(/\\d+(/restore)?)?)?)?)");
    }
  }

  NodeHarness start(Map<String, Object> config) {
    return start(config, false);
  }

  NodeHarness start(Map<String, Object> config, boolean simulating) {
    Map<String, Object> c = new HashMap<>(config);
    c.put("service", "soar");
    h =
        NodeHarness.of(SoarIntegrationDatatable.class)
            .config(c)
            .service("soar", new SoarIntegrationService(soar.base(), Recorded.KEY))
            .simulating(simulating)
            .start();
    return h;
  }

  List<FakeSoar.Seen> calls(String method) {
    List<FakeSoar.Seen> out = new ArrayList<>();
    for (FakeSoar.Seen s : soar.seen) {
      if (s.method().equals(method) && !s.path().endsWith("/capabilities")) {
        out.add(s);
      }
    }
    return out;
  }

  @Test
  void listTablesGivesSoarsList() {
    route("datatables-list");
    start(Map.of("operation", "list-tables"));
    h.send("{}");
    JsonNode out = h.next("out").payload();
    assertThat(out.path("tables").get(0).path("id").asString()).isEqualTo("orders");
  }

  @Test
  void tableGivesItsFieldsAndViews() {
    route("datatables-table");
    start(Map.of("operation", "table", "table", "orders"));
    h.send("{}");
    JsonNode t = h.next("out").payload().path("table");
    assertThat(t.path("fields").get(3).path("type").asString()).isEqualTo("password");
    assertThat(t.path("views").size()).isEqualTo(3);
  }

  @Test
  void aQueryByFilterAndSortAsksWhatWasRecorded() {
    route("datatables-records-filter");
    start(
        Map.of(
            "operation", "query",
            "table", "orders",
            "filter", "{\"amount\": {\"$gt\": {{payload.over}}}}",
            "sort", "-amount"));
    h.send("{\"over\": 1000}");
    JsonNode out = h.next("out").payload();
    assertThat(out.path("total").asLong()).isEqualTo(1);
    Map<String, String> asked = calls("GET").getFirst().params();
    Map<String, String> recorded = queryOf("datatables-records-filter");
    assertThat(FakeSoar.J.readTree(asked.get("filter")))
        .isEqualTo(FakeSoar.J.readTree(recorded.get("filter")));
    assertThat(asked.get("sort")).isEqualTo(recorded.get("sort"));
  }

  @Test
  void aQueryByViewAndANamedPasswordField() {
    route("datatables-records-view");
    start(Map.of("operation", "query", "table", "orders", "view", "Open"));
    h.send("{}");
    assertThat(h.next("out").payload().path("view").asString()).isEqualTo("Open");
    assertThat(calls("GET").getFirst().params()).isEqualTo(queryOf("datatables-records-view"));
  }

  @Test
  void passwordFieldsNamedInFieldsComeUnmasked() {
    route("datatables-records-fields-unmasked");
    start(
        Map.of(
            "operation", "query", "table", "orders", "fields", List.of("title", "pin"),
            "limit", 1));
    h.send("{}");
    assertThat(h.next("out").payload().path("rows").get(0).path("pin").asString()).isEqualTo("4711");
    assertThat(calls("GET").getFirst().params())
        .isEqualTo(queryOf("datatables-records-fields-unmasked"));
  }

  @Test
  void aRecordWithItsVersion() {
    route("datatables-record");
    start(Map.of("operation", "read", "table", "orders", "record", "{{payload.record}}"));
    h.send("{\"record\": 1}");
    JsonNode out = h.next("out").payload();
    assertThat(out.path("version").asLong()).isEqualTo(1);
    assertThat(out.path("record").path("pin").asString()).isEqualTo("••••••");
    assertThat(calls("GET").getFirst().path()).isEqualTo(pathOf("datatables-record"));
  }

  @Test
  void anInsertOfTwoRecordsSendsWhatWasRecorded() {
    route("datatables-insert");
    start(Map.of("operation", "insert", "table", "orders", "recordsPath", "payload.records", "sender", "anna"));
    JsonNode body = rec("datatables-insert").path("request").path("body");
    h.send("{\"records\": " + body.path("records") + "}");
    JsonNode out = h.next("out").payload();
    assertThat(out.path("numbers").toString()).isEqualTo("[1,2]");
    assertThat(calls("POST").getFirst().body()).isEqualTo(body);
  }

  @Test
  void moreThanFiveHundredRecordsAreRefusedBeforeAnythingIsSent() {
    route("datatables-insert");
    start(Map.of("operation", "insert", "table", "orders"));
    StringBuilder b = new StringBuilder("[");
    for (int i = 0; i < 501; i++) {
      b.append(i == 0 ? "" : ",").append("{\"title\":\"r").append(i).append("\"}");
    }
    h.send(b.append("]").toString());
    Message err = h.nextError();
    assertThat(err.error().what())
        .isEqualTo(
            "501 records to insert: SOAR takes at most 500 at once. Nothing was sent: split them"
                + " first (for example with Split).");
    assertThat(calls("POST")).isEmpty();
  }

  @Test
  void anUpdateWithOperatorsAndAnExpectedVersionSendsWhatWasRecorded() {
    route("datatables-update-operators");
    start(
        Map.of(
            "operation", "update",
            "table", "orders",
            "record", "1",
            "updatePath", "payload.update",
            "expectedVersion", "{{payload.version}}",
            "sender", "helper-bot"));
    JsonNode body = rec("datatables-update-operators").path("request").path("body");
    h.send("{\"update\": " + body.path("update") + ", \"version\": 1}");
    JsonNode out = h.next("out").payload();
    assertThat(out.path("version").asLong()).isEqualTo(2);
    assertThat(calls("PATCH").getFirst().body()).isEqualTo(body);
  }

  @Test
  void aVersionConflictGoesToTheErrorOutputWithTheCurrentRecord() {
    route("datatables-update-409-conflict");
    start(
        Map.of(
            "operation", "update", "table", "orders", "record", "1",
            "expectedVersion", "1"));
    h.send("{\"status\": \"done\"}");
    Message err = h.nextError();
    assertThat(err.payload().path("conflict").asBoolean()).isTrue();
    assertThat(err.payload().path("current").path("version").asLong()).isEqualTo(2);
    assertThat(err.payload().path("current").path("record").path("amount").asLong()).isEqualTo(1300);
    assertThat(err.error().what())
        .startsWith("SOAR did not change the record: record #1 is at version 2, you expected 1");
    assertThat(calls("PATCH").getFirst().body())
        .isEqualTo(rec("datatables-update-409-conflict").path("request").path("body"));
    assertThat(calls("PATCH")).hasSize(1);
  }

  @Test
  void aDeleteNamesItsSenderAndIsSentOnce() {
    route("datatables-delete");
    start(Map.of("operation", "delete", "table", "orders", "record", "#2", "sender", "carla"));
    h.send("{}");
    assertThat(h.next("out").payload().path("deleted").asBoolean()).isTrue();
    assertThat(calls("DELETE")).hasSize(1);
    assertThat(calls("DELETE").getFirst().params()).isEqualTo(queryOf("datatables-delete"));
  }

  @Test
  void aRestoreSendsAnEmptyBody() {
    route("datatables-restore");
    start(Map.of("operation", "restore", "table", "orders", "record", "2"));
    h.send("{}");
    assertThat(h.next("out").payload().path("deleted").asBoolean()).isFalse();
    assertThat(calls("POST").getFirst().body())
        .isEqualTo(rec("datatables-restore").path("request").path("body"));
  }

  @Test
  void noSuchTableOrRecordIsSaidInSoarsWords() {
    route("datatables-404-table");
    start(Map.of("operation", "query", "table", "nope"));
    h.send("{}");
    assertThat(h.nextError().error().what()).contains("no table 'nope'");
  }

  @Test
  void noSuchRecordIsSaidInSoarsWords() {
    route("datatables-404-record");
    start(Map.of("operation", "read", "table", "orders", "record", "9999"));
    h.send("{}");
    assertThat(h.nextError().error().what()).contains("no record #9999 in 'orders'");
  }

  @Test
  void aFilterThatIsNotJsonIsRefusedBeforeAnythingIsSent() {
    route("datatables-400-bad-filter");
    start(Map.of("operation", "query", "table", "orders", "filter", "{bad"));
    h.send("{}");
    assertThat(h.nextError().error().what()).containsIgnoringCase("filter");
    assertThat(calls("GET")).isEmpty();
  }

  @Test
  void anOperationSoarDoesNotListIsRefusedByNameWithNothingSent() {
    soar.close();
    try {
      soar = new FakeSoar();
    } catch (java.io.IOException e) {
      throw new AssertionError(e);
    }
    Integration.Shared.forget();
    caps("capabilities-with-disabled"); // datatable.delete switched off
    route("datatables-delete");
    start(Map.of("operation", "delete", "table", "orders", "record", "2"));
    h.send("{}");
    assertThat(h.nextError().error().what())
        .startsWith("SOAR does not offer delete to this integration: Delete datatable records");
    assertThat(h.alarm().text())
        .isEqualTo(
            "SOAR has switched off 'Delete datatable records' for this integration: turn it on in"
                + " SOAR → Settings → Modcron");
    assertThat(calls("DELETE")).isEmpty();
  }

  @Test
  void aCapabilitySwitchedOffAfterTheStartIsNamed() {
    route("datatables-403-delete-off");
    start(Map.of("operation", "delete", "table", "orders", "record", "1"));
    h.send("{}");
    assertThat(h.nextError().error().what())
        .contains("SOAR has switched off 'Delete datatable records' for this integration");
  }

  @Test
  void aWriteWhoseAnswerWasLostIsNotSentAgain() {
    soar.on("POST", java.util.regex.Pattern.quote(pathOf("datatables-insert")), FakeSoar.Reply.drop());
    start(Map.of("operation", "insert", "table", "orders"));
    h.send("{\"title\": \"x\"}");
    assertThat(h.nextError().error().what()).contains("may or may not have been carried out");
    assertThat(calls("POST")).hasSize(1);
  }

  @Test
  void aReadWhoseAnswerWasLostIsAskedAgain() {
    java.util.concurrent.atomic.AtomicInteger n = new java.util.concurrent.atomic.AtomicInteger();
    soar.on(
        "GET",
        java.util.regex.Pattern.quote(pathOf("datatables-record")),
        s -> n.getAndIncrement() == 0 ? FakeSoar.Reply.drop() : reply("datatables-record"));
    start(Map.of("operation", "read", "table", "orders", "record", "1"));
    h.send("{}");
    assertThat(h.next("out").payload().path("version").asLong()).isEqualTo(1);
    assertThat(calls("GET")).hasSize(2);
  }

  @Test
  void simulatedItSendsNothing() {
    route("datatables-update-operators");
    start(Map.of("operation", "update", "table", "orders", "record", "1"), true);
    h.send("{\"status\": \"done\"}");
    JsonNode out = h.next("out").payload();
    assertThat(out.path("simulated").asBoolean()).isTrue();
    assertThat(out.path("request").path("method").asString()).isEqualTo("PATCH");
    assertThat(calls("PATCH")).isEmpty();
  }
}
