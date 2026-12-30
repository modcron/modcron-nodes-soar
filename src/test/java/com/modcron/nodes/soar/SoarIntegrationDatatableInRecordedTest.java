package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.Message;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.JsonNode;

/**
 * SOAR Datatable In (integration) against SOAR's recorded answers ({@code datatables/}): each
 * test seeds the node's place where the recording's request starts and checks what the node does
 * with SOAR's real answer.
 */
class SoarIntegrationDatatableInRecordedTest {
  static final String D = "datatables/";
  RecordedEvents soar;
  final List<Running> running = new ArrayList<>();

  record Running(Object node, TestHost<?> host, Runnable stop) {}

  @BeforeEach
  void up() throws Exception {
    soar = new RecordedEvents();
    soar.capabilities = D + "capabilities";
    EventStream.waitSeconds = 1;
    EventStream.testWait = Duration.ofMillis(50);
    EventReader.testWait = Duration.ofMillis(50);
    Integration.Shared.forget();
  }

  @AfterEach
  void down() {
    for (Running r : running) {
      r.stop().run();
    }
    soar.close();
    EventStream.waitSeconds = 30;
    EventStream.testWait = null;
    EventReader.testWait = null;
    EventStream.wildcardForTests = null;
    SoarGroupInTest.await(() -> EventStream.running() == 0, "every stream ended");
    for (Running r : running) {
      assertThat(String.join("\n", r.host().logLines)).doesNotContain(FakeEvents.KEY);
    }
  }

  static SoarIntegrationDatatableIn.Config config(
      String table, String view, List<String> changes, boolean integrationChanges) {
    return new SoarIntegrationDatatableIn.Config("soar", table, view, changes, integrationChanges);
  }

  <C extends Record> TestHost<C> host(C c, long after) {
    TestHost<C> h = new TestHost<>(c);
    h.services.put("soar", soar.service());
    if (after >= 0) {
      h.context(Context.Level.NODE)
          .set(
              EventReader.PLACE_KEY,
              Json.MAPPER.readTree(
                  "{\"v\":1,\"soar\":\"" + soar.base() + FakeEvents.API + "\",\"after\":" + after
                      + ",\"lastId\":" + after + "}"));
    }
    return h;
  }

  Running start(TestHost<SoarIntegrationDatatableIn.Config> h) {
    var n = new SoarIntegrationDatatableIn();
    n.start(h);
    Running r = new Running(n, h, () -> n.stop(h));
    running.add(r);
    return r;
  }

  Running startGroupIn(TestHost<SoarGroupIn.Config> h) {
    var n = new SoarGroupIn();
    n.start(h);
    Running r = new Running(n, h, () -> n.stop(h));
    running.add(r);
    return r;
  }

  void awaitScript() {
    SoarGroupInTest.await(soar::scriptUsedUp, "every recorded answer asked for");
    SoarGroupInTest.quiet();
  }

  static JsonNode payload(Running r, int i) {
    return ((Message) r.host().emitted.get(i)[1]).payload();
  }

  static List<String> changes(Running r) {
    List<String> out = new ArrayList<>();
    for (Object[] e : r.host().emitted) {
      JsonNode p = ((Message) e[1]).payload();
      out.add(p.path("record").asLong() + ":" + p.path("change").asString());
    }
    return out;
  }

  static JsonNode place(Running r) {
    return r.host().context(Context.Level.NODE).get(EventReader.PLACE_KEY);
  }

  @Test
  void insertsByThisIntegrationAreLeftOutByDefaultAndThePlaceMovesPastThem() {
    soar.then(D + "events-dt-inserted");
    var r = start(host(config("orders", null, List.of(), false), 0));
    awaitScript();
    assertThat(soar.polls.getFirst()).containsEntry("types", "datatable.record").containsEntry("tables", "orders");
    assertThat(r.host().emitted).isEmpty();
    assertThat(place(r).path("lastId").asLong()).isEqualTo(2);
    assertThat(r.host().alarm).isNull();
  }

  @Test
  void withTheIntegrationsChangesEachInsertIsOneMessageWithTheWholeRecord() {
    soar.then(D + "events-dt-inserted");
    var r = start(host(config("orders", null, List.of(), true), 0));
    awaitScript();
    assertThat(changes(r)).containsExactly("1:inserted", "2:inserted");
    JsonNode p = payload(r, 0);
    assertThat(p.properties().stream().map(java.util.Map.Entry::getKey).toList())
        .containsExactly(
            "table", "view", "change", "rawChange", "record", "version", "by", "byDisplayName",
            "after", "before",
            "changedAt", "eventId", "viaIntegration");
    assertThat(p.path("table").asString()).isEqualTo("orders");
    assertThat(p.path("view").isNull()).isTrue();
    assertThat(p.path("rawChange").asString()).isEqualTo("inserted");
    assertThat(p.path("by").asString()).isEqualTo("anna");
    assertThat(p.path("after").path("title").asString()).isEqualTo("Invoice 2026-118");
    assertThat(p.path("after").path("pin").asString()).isEqualTo("••••••");
    assertThat(p.path("before").isNull()).isTrue();
    assertThat(p.path("eventId").asLong()).isEqualTo(1);
    assertThat(((Message) r.host().emitted.getFirst()[1]).tags()).containsExactly("datatable");
  }

  @Test
  void anUpdateCarriesTheRecordBeforeAndAfter() {
    soar.then(D + "events-dt-updated");
    var r = start(host(config("orders", null, List.of(), true), 2));
    awaitScript();
    JsonNode p = payload(r, 0);
    assertThat(p.path("change").asString()).isEqualTo("updated");
    assertThat(p.path("version").asLong()).isEqualTo(2);
    assertThat(p.path("by").asString()).isEqualTo("helper-bot");
    assertThat(p.path("before").path("amount").asLong()).isEqualTo(1240);
    assertThat(p.path("after").path("amount").asLong()).isEqualTo(1300);
  }

  static final String BY_HUMAN = "display-names/events-datatable-record-human-by";
  static final String BY_INTEGRATION = "display-names/events-datatable-record-integration-by";

  /** The node on the SOAR that lists {@code display-names}, at the place the recording starts. */
  private JsonNode namedPayload(String answer, long after) {
    soar.capabilities = "display-names/capabilities";
    soar.then(answer);
    var r = start(host(config("orders", null, List.of(), true), after));
    awaitScript();
    return payload(r, 0);
  }

  @Test
  void aPersonsDisplayNameIsPassedOnBesideWhoChangedTheRecord() {
    JsonNode p = namedPayload(BY_HUMAN, 1);
    assertThat(p.path("byDisplayName").asString()).isEqualTo("Anna Berg");
    assertThat(p.path("by").asString()).isEqualTo("anna");
  }

  @Test
  void aChangeByAnIntegrationHasNoDisplayName() {
    JsonNode p = namedPayload(BY_INTEGRATION, 2);
    assertThat(p.get("byDisplayName")).isEqualTo(Json.MAPPER.nullNode());
    assertThat(p.path("by").asString()).isEqualTo("integration:flow-runner");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          a bot's name is passed on             | helper-bot   | "helper-bot" | "helper-bot"
          null for a change through a REST key  | rest:reports | null         | null
          null for a name SOAR does not know    | gone         | null         | null
          an empty string gives null            | anna         | ""           | null
          something that is not a text does     | anna         | 7            | null
          """)
  void theDisplayNameOfOtherChanges(String row, String by, String inEvent, String inPayload) {
    JsonNode p =
        namedPayload(
            RecordedEvents.changed(
                BY_HUMAN,
                e -> {
                  e.put("by", by);
                  e.set("byDisplayName", Json.MAPPER.readTree(inEvent));
                }),
            1);
    assertThat(p.get("byDisplayName")).isEqualTo(Json.MAPPER.readTree(inPayload));
    assertThat(p.path("by").asString()).isEqualTo(by);
  }

  /**
   * Guards an upgrade on a SOAR whose events carry no display name: the field is null and no other
   * field of the payload holds anything else than it did.
   */
  @Test
  void aRecordChangeWithoutADisplayNameGivesNullAndLeavesEveryOtherFieldAsItWas() {
    soar.then(D + "events-dt-updated");
    var r = start(host(config("orders", null, List.of(), true), 2));
    awaitScript();
    // compared as JSON text: the values and their order, not the number classes that hold them
    assertThat(Json.MAPPER.writeValueAsString(payload(r, 0)))
        .isEqualTo(
            Json.MAPPER.writeValueAsString(
                Json.MAPPER.readTree(
                    """
                    {"table": "orders", "view": null, "change": "updated", "rawChange": "updated",
                     "record": 1, "version": 2, "by": "helper-bot", "byDisplayName": null,
                     "after": {"title": "Invoice 2026-118", "status": "open", "amount": 1300,
                       "pin": "••••••", "note": "late fee", "#": 1,
                       "createdAt": "2026-12-20T23:01:53.802Z", "createdBy": "anna",
                       "updatedAt": "2026-12-20T23:01:53.839Z", "updatedBy": "helper-bot"},
                     "before": {"title": "Invoice 2026-118", "status": "open", "amount": 1240,
                       "pin": "••••••", "#": 1, "createdAt": "2026-12-20T23:01:53.802Z",
                       "createdBy": "anna"},
                     "changedAt": "2026-12-20T23:01:53.839Z", "eventId": 3,
                     "viaIntegration": true}
                    """)));
  }

  @Test
  void aDeletionHasNoAfterAndTheLastStateBefore() {
    soar.then(D + "events-dt-deleted");
    var r = start(host(config("orders", null, List.of("deleted"), true), 3));
    awaitScript();
    JsonNode p = payload(r, 0);
    assertThat(p.path("change").asString()).isEqualTo("deleted");
    assertThat(p.path("after").isNull()).isTrue();
    assertThat(p.path("before").path("title").asString()).isEqualTo("Invoice 2026-119");
    assertThat(p.path("by").asString()).isEqualTo("carla");
  }

  @Test
  void onlyTheChosenChangesAreSent() {
    soar.then(D + "events-dt-restored");
    var r = start(host(config("orders", null, List.of("inserted", "deleted"), true), 4));
    awaitScript();
    assertThat(r.host().emitted).isEmpty();
    assertThat(place(r).path("lastId").asLong()).isEqualTo(5);
  }

  @Test
  void twoNodesOnTwoViewsShareOnePollAndEachGetsItsOwnMeaningOfTheSameChange() {
    soar.then(D + "events-dt-two-views");
    soar.when = q -> "orders:Done,orders:Open".equals(q.get("tables"));
    var open = start(host(config("orders", "Open", List.of(), false), 5));
    var done = start(host(config("orders", "Done", List.of(), false), 5));
    awaitScript();
    // the poll answered with the recording asked for both views (when, above)
    assertThat(changes(open)).containsExactly("1:left", "3:entered");
    assertThat(changes(done)).containsExactly("1:entered", "1:updated");
    assertThat(payload(open, 0).path("rawChange").asString()).isEqualTo("updated");
    assertThat(payload(open, 0).path("view").asString()).isEqualTo("Open");
    assertThat(place(open).path("lastId").asLong()).isEqualTo(8);
    assertThat(place(done).path("lastId").asLong()).isEqualTo(8);
  }

  @Test
  void aNodeOnTheTableBesideANodeOnAViewGetsTheChangesThemselves() {
    soar.then(D + "events-dt-view-and-table");
    soar.when = q -> "orders,orders:Open".equals(q.get("tables"));
    var view = start(host(config("orders", "Open", List.of(), false), 5));
    var table = start(host(config("orders", null, List.of(), false), 5));
    awaitScript();
    // the poll answered with the recording asked for the view and the table (when, above)
    assertThat(changes(table)).containsExactly("1:updated", "1:updated", "3:inserted");
    assertThat(changes(view)).containsExactly("1:left", "3:entered");
  }

  @Test
  void aViewOrTableSoarDoesNotKnowIsNamedAndOnlyThatNodeStops() {
    soar.then(D + "events-dt-404-unknown-view-and-table");
    soar.when = q -> "nope,orders:Closed,orders:Open".equals(q.get("tables"));
    var closed = start(host(config("orders", "Closed", List.of(), false), 8));
    var nope = start(host(config("nope", null, List.of(), false), 8));
    var fine = start(host(config("orders", "Open", List.of(), false), 8));
    awaitScript();
    SoarGroupInTest.await(
        () -> soar.polls.getLast().getOrDefault("tables", "").equals("orders:Open"), "the next poll");
    assertThat(closed.host().alarm).startsWith("SOAR has no view 'Closed' of table 'orders'");
    assertThat(nope.host().alarm).startsWith("SOAR has no table 'nope'");
    assertThat(fine.host().alarm).isNull();
  }

  @Test
  void aNodeJoiningLaterWithAViewSoarStillDoesNotKnowIsToldAndItIsLeftOutAgain() {
    soar.then(D + "events-dt-404-unknown-view-and-table");
    soar.when = q -> "nope,orders:Closed,orders:Open".equals(q.get("tables"));
    start(host(config("orders", "Closed", List.of(), false), 8));
    start(host(config("nope", null, List.of(), false), 8));
    var fine = start(host(config("orders", "Open", List.of(), false), 8));
    awaitScript();
    soar.then(D + "events-dt-404-unknown-view-and-table");
    soar.when = q -> "orders:Closed,orders:Open".equals(q.get("tables"));
    var late = start(host(config("orders", "Closed", List.of(), false), 8));
    awaitScript();
    SoarGroupInTest.await(() -> late.host().alarm != null, "its alarm");
    assertThat(late.host().alarm).startsWith("SOAR has no view 'Closed' of table 'orders'");
    int from = soar.polls.size();
    SoarGroupInTest.quiet();
    for (var q : soar.polls.subList(from, soar.polls.size())) {
      assertThat(q.getOrDefault("tables", "")).isEqualTo("orders:Open");
    }
    assertThat(fine.host().alarm).isNull();
  }

  @Test
  void aPlaceTooOldGoesOnFromNowWithAnAlarmThatSaysChangesWereMissed() {
    soar.then(D + "events-dt-409-cursor-too-old");
    var r = start(host(config("orders", null, List.of(), false), 11));
    awaitScript();
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).startsWith("Changes were missed");
    assertThat(place(r).path("lastId").asLong()).isEqualTo(13);
  }

  @Test
  void theCapabilitySwitchedOffIsNamedBySoarsTitle() {
    soar.then(D + "events-dt-403-capability-off");
    var r = start(host(config("orders", null, List.of(), false), 0));
    awaitScript();
    assertThat(r.host().alarms)
        .contains(
            "SOAR has switched off 'Datatable changes (events)' for this integration: turn it on"
                + " in Settings › Modcron in SOAR");
  }

  @Test
  void groupMessagesAndRecordsComeInOneOrderToTheirOwnNodes() {
    soar.then(D + "events-mixed-messages-and-records");
    soar.when = q -> "datatable.record,group.message".equals(q.get("types"));
    var table = start(host(config("orders", null, List.of(), true), 8));
    var group =
        startGroupIn(host(new SoarGroupIn.Config("soar", List.of(), false, false), 8));
    awaitScript();
    assertThat(soar.polls)
        .anyMatch(
            q -> "datatable.record,group.message".equals(q.get("types"))
                && "orders".equals(q.get("tables"))
                && !q.containsKey("groups"));
    assertThat(changes(table)).containsExactly("4:inserted");
    assertThat(group.host().emitted).hasSize(2);
    assertThat(place(table).path("lastId").asLong()).isEqualTo(11);
    assertThat(place(group).path("lastId").asLong()).isEqualTo(11);
  }

  @Test
  void aNodeOnEveryTablePollsOnItsOwnBesideTheOthers() {
    EventStream.wildcardForTests = false;
    var every = start(host(config(null, null, List.of(), false), -1));
    var group = startGroupIn(host(new SoarGroupIn.Config("soar", List.of(), false, false), -1));
    SoarGroupInTest.await(() -> place(every) != null && place(group) != null, "both from now");
    assertThat(EventStream.running()).isEqualTo(2);
    assertThat(every.host().logLines).contains("info: Listening to every table from now");
  }

  @Test
  void onASoarThatTakesEveryTableANodeOnEveryTableSharesThePollWithAViewNode() {
    EventStream.wildcardForTests = true;
    soar.then(D + "events-dt-star-and-view");
    soar.when = q -> "*,orders:Open".equals(q.get("tables"));
    var every = start(host(config(null, null, List.of(), true), 0));
    var open = start(host(config("orders", "Open", List.of(), true), 0));
    awaitScript();
    assertThat(EventStream.running()).isEqualTo(1);
    assertThat(changes(every)).containsExactly("1:inserted", "1:inserted", "1:updated");
    assertThat(payload(every, 0).path("table").asString()).isEqualTo("tickets");
    assertThat(payload(every, 1).path("table").asString()).isEqualTo("orders");
    assertThat(changes(open)).containsExactly("1:entered", "1:left");
    assertThat(every.host().logLines).noneMatch(l -> l.contains("poll of its own"));
  }

  @Test
  void everyTableBesideAPlainTableGivesEachNodeItsChangesOnce() {
    EventStream.wildcardForTests = true;
    soar.then(D + "events-dt-star-and-plain-table");
    soar.when = q -> "*,orders".equals(q.get("tables"));
    var every = start(host(config(null, null, List.of(), true), 0));
    var orders = start(host(config("orders", null, List.of(), true), 0));
    awaitScript();
    assertThat(every.host().emitted).hasSize(3);
    assertThat(changes(orders)).containsExactly("1:inserted", "1:updated");
  }

  @Test
  void anUnknownTableBesideEveryTableIsLeftOutAndEveryTableGoesOn() {
    EventStream.wildcardForTests = true;
    soar.then(D + "events-dt-star-404-unknown-table");
    soar.when = q -> "*,invoices".equals(q.get("tables"));
    var every = start(host(config(null, null, List.of(), false), 0));
    var invoices = start(host(config("invoices", null, List.of(), false), 0));
    awaitScript();
    SoarGroupInTest.await(() -> invoices.host().alarm != null, "its alarm");
    assertThat(invoices.host().alarm).startsWith("SOAR has no table 'invoices'");
    assertThat(every.host().alarm).isNull();
    SoarGroupInTest.await(() -> !soar.polls.getLast().containsKey("tables"), "every table alone");
  }

  @Test
  void onAnOlderSoarTheNodeOnEveryTablePollsOnItsOwnSaidInOneDebugLine() {
    // SOAR's recorded capabilities, as they are: version 1.4.13-SNAPSHOT
    var every = start(host(config(null, null, List.of(), false), -1));
    var open = start(host(config("orders", "Open", List.of(), false), -1));
    SoarGroupInTest.await(() -> place(every) != null && place(open) != null, "both from now");
    assertThat(EventStream.running()).isEqualTo(2);
    assertThat(every.host().logLines)
        .filteredOn(l -> l.contains("poll of its own"))
        .singleElement()
        .satisfies(l -> assertThat(l).startsWith("debug: "));
    assertThat(every.host().alarm).isNull();
  }

  @Test
  void onASoarWithTheTablesWildcardFeatureTheNodeOnEveryTableSharesThePoll() {
    // Made up from the recording (until SOAR's 1.4.14 one comes): the same capabilities with
    // events.datatables listing the feature tables-wildcard.
    soar.changeCapabilities =
        b -> {
          for (JsonNode c : b.path("capabilities")) {
            if (c.path("id").asString("").equals("events.datatables")) {
              ((tools.jackson.databind.node.ObjectNode) c).putArray("features").add("tables-wildcard");
            }
          }
          return b;
        };
    var every = start(host(config(null, null, List.of(), false), -1));
    var open = start(host(config("orders", "Open", List.of(), false), -1));
    SoarGroupInTest.await(() -> place(every) != null && place(open) != null, "both from now");
    SoarGroupInTest.await(() -> soar.polls.getLast().getOrDefault("tables", "").equals("*,orders:Open"), "one poll for both");
    assertThat(EventStream.running()).isEqualTo(1);
    assertThat(every.host().logLines).noneMatch(l -> l.contains("poll of its own"));
  }

  @Test
  void aListOfFeaturesWithoutTheTablesWildcardGivesTheNodeOnEveryTableItsOwnPoll() {
    // Made up from the recording: events.datatables lists a feature, but not tables-wildcard.
    soar.changeCapabilities =
        b -> {
          for (JsonNode c : b.path("capabilities")) {
            if (c.path("id").asString("").equals("events.datatables")) {
              ((tools.jackson.databind.node.ObjectNode) c).putArray("features").add("another-feature");
            }
          }
          return b;
        };
    var every = start(host(config(null, null, List.of(), false), -1));
    var open = start(host(config("orders", "Open", List.of(), false), -1));
    SoarGroupInTest.await(() -> place(every) != null && place(open) != null, "both from now");
    assertThat(EventStream.running()).isEqualTo(2);
    assertThat(every.host().logLines).filteredOn(l -> l.contains("poll of its own")).hasSize(1);
    assertThat(soar.polls).noneMatch(q -> q.getOrDefault("tables", "").contains("*"));
    var f = Json.MAPPER;
    assertThat(
            EventStream.tablesWildcard(
                f.readTree(
                    "{\"capabilities\":[{\"id\":\"events.datatables\",\"features\":[\"another-feature\"]}]}")))
        .isFalse();
  }

  @Test
  void whetherASoarTakesEveryTableGoesBySoarsFeatureOnDatatableEvents() {
    var f = Json.MAPPER;
    String with =
        "{\"serverVersion\":\"1.4.14\",\"capabilities\":[{\"id\":\"events.group-messages\","
            + "\"features\":[]},{\"id\":\"events.datatables\",\"features\":[\"tables-wildcard\"]}]}";
    String empty = "{\"capabilities\":[{\"id\":\"events.datatables\",\"features\":[]}]}";
    String none = "{\"serverVersion\":\"9.9.9\",\"capabilities\":[{\"id\":\"events.datatables\"}]}";
    String elsewhere =
        "{\"capabilities\":[{\"id\":\"events.group-messages\",\"features\":[\"tables-wildcard\"]},"
            + "{\"id\":\"events.datatables\",\"features\":[]}]}";
    assertThat(EventStream.tablesWildcard(f.readTree(with))).isTrue();
    assertThat(EventStream.tablesWildcard(f.readTree(empty))).isFalse();
    assertThat(EventStream.tablesWildcard(f.readTree(none))).isFalse(); // a version says nothing
    assertThat(EventStream.tablesWildcard(f.readTree(elsewhere))).isFalse();
    assertThat(EventStream.tablesWildcard(null)).isFalse();
  }

  @Test
  void thePayloadSaysWhenTheChangeWasMadeAndThatItWasThisIntegrations() {
    soar.then(D + "events-dt-inserted");
    var r = start(host(config("orders", null, List.of(), true), 0));
    awaitScript();
    JsonNode p = payload(r, 0);
    assertThat(p.path("changedAt").asString()).isEqualTo("2026-12-20T23:01:53.802Z");
    assertThat(p.path("viaIntegration").asBoolean()).isTrue();
    assertThat(p.path("record").asLong()).isEqualTo(1);
    assertThat(p.path("version").asLong()).isEqualTo(1);
  }

  @Test
  void theStartCheckNamesDatatableChangesWhenSoarHasThemOff() {
    soar.capabilities = D + "capabilities-datatables-off";
    var r = start(host(config("orders", null, List.of(), false), 0));
    SoarGroupInTest.await(() -> r.host().alarm != null, "the alarm");
    assertThat(r.host().alarm).contains("'Datatable changes (events)'");
  }

  @Test
  void aGroupNodeAndATableNodeOnOneStreamEachGetOnlyTheirOwn() {
    soar.then(D + "events-mixed-messages-and-records");
    soar.when = q -> q.containsKey("groups") && q.containsKey("tables");
    var table = start(host(config("orders", null, List.of(), true), 8));
    var group = startGroupIn(host(new SoarGroupIn.Config("soar", List.of("g-1"), false, false), 8));
    awaitScript();
    var asked = soar.answered.isEmpty() ? null : soar.polls.stream()
        .filter(q -> q.containsKey("groups") && q.containsKey("tables")).findFirst().orElseThrow();
    assertThat(asked).containsEntry("types", "datatable.record,group.message")
        .containsEntry("groups", "g-1").containsEntry("tables", "orders");
    assertThat(changes(table)).containsExactly("4:inserted");
    assertThat(group.host().emitted).hasSize(2);
    for (Object[] e : group.host().emitted) {
      assertThat(((Message) e[1]).payload().path("groupId").asString()).isEqualTo("g-1");
    }
  }

  @Test
  void aTableNodeJoiningWhileAGroupNodesPollIsOpenIsNotKeptWaiting() {
    soar.holdMillis = 10_000; // a long-poll with nothing new, held at SOAR
    var group = startGroupIn(host(new SoarGroupIn.Config("soar", List.of(), false, false), 8));
    SoarGroupInTest.await(() -> !soar.polls.isEmpty(), "the group node's poll");
    SoarGroupInTest.quiet();
    long t0 = System.nanoTime();
    start(host(config("orders", null, List.of(), false), 8));
    SoarGroupInTest.await(
        () -> soar.polls.stream().anyMatch(q -> "orders".equals(q.get("tables"))), "a poll for the table too");
    assertThat(System.nanoTime() - t0).isLessThan(java.time.Duration.ofSeconds(5).toNanos());
    assertThat(group.host().alarm).isNull();
  }

  @Test
  void anAskCoversOnlyWhatItAskedForOfEachType() {
    String g = EventStream.TYPE;
    String t = EventStream.RECORD;
    var both = new EventStream.Ask(java.util.Set.of(g, t), java.util.Set.of("g-1"), java.util.Set.of("orders"));
    assertThat(both.covers(g, java.util.Set.of("g-1"))).isTrue();
    assertThat(both.covers(g, null)).isFalse();
    assertThat(both.covers(t, java.util.Set.of("orders"))).isTrue();
    assertThat(both.covers(t, java.util.Set.of("orders:Open"))).isFalse();
    assertThat(both.covers(t, null)).isFalse();
    var groupsOnly = new EventStream.Ask(java.util.Set.of(g), null, null);
    assertThat(groupsOnly.covers(t, null)).isFalse();
    var star = new EventStream.Ask(java.util.Set.of(t), null, java.util.Set.of("*", "orders:Open"));
    assertThat(star.covers(t, null)).isTrue();
    assertThat(star.covers(t, java.util.Set.of("tickets"))).isTrue();
  }

  @Test
  void aNotFoundNamingAGroupAndATableDropsEachFromItsOwnType() {
    // Made up: SOAR has no recording of one 404 naming a group and a table.
    soar.then("raw:404:{\"ok\":false,\"error\":\"no group 'g-9', no table 'nope'\",\"unknown\":[\"g-9\",\"nope\"]}");
    soar.when = q -> q.getOrDefault("groups", "").contains("g-9") && q.getOrDefault("tables", "").contains("nope");
    TestHost<SoarGroupIn.Config> gh = host(new SoarGroupIn.Config("soar", List.of("g-1", "g-9"), false, false), 8);
    gh.context(Context.Level.NODE).set(SoarGroupIn.GROUPS_KEY, Json.MAPPER.readTree("{\"g-1\":\"g-1\",\"g-9\":\"g-9\"}"));
    var group = startGroupIn(gh);
    var nope = start(host(config("nope", null, List.of(), false), 8));
    var orders = start(host(config("orders", null, List.of(), false), 8));
    awaitScript();
    soar.when = null;
    SoarGroupInTest.await(() -> group.host().alarm != null && nope.host().alarm != null, "both alarms");
    assertThat(group.host().alarm).contains("g-9");
    assertThat(nope.host().alarm).startsWith("SOAR has no table 'nope'");
    assertThat(orders.host().alarm).isNull();
    int from = soar.polls.size();
    SoarGroupInTest.await(() -> soar.polls.size() > from, "the next poll");
    var q = soar.polls.getLast();
    assertThat(q.get("groups")).isEqualTo("g-1");
    assertThat(q.get("tables")).isEqualTo("orders");
  }

  @Test
  void aNewNodeOnATableSoarDoesNotKnowIsToldAtTheFirstPoll() {
    soar.then(D + "events-dt-404-unknown-table");
    soar.when = q -> !q.containsKey("after") && "nope".equals(q.get("tables"));
    var r = start(host(config("nope", null, List.of(), false), -1));
    awaitScript();
    SoarGroupInTest.await(() -> r.host().alarm != null, "its alarm");
    assertThat(r.host().alarm).startsWith("SOAR has no table 'nope'");
  }

  @Test
  void besideEveryTableAnUnknownTableIsLeftOutAgainWhenAnotherNodeJoinedWithIt() {
    EventStream.wildcardForTests = true;
    soar.then(D + "events-dt-star-404-unknown-table");
    soar.when = q -> "*,invoices".equals(q.get("tables"));
    start(host(config(null, null, List.of(), false), 0));
    start(host(config("invoices", null, List.of(), false), 0));
    awaitScript();
    soar.then(D + "events-dt-star-404-unknown-table");
    var late = start(host(config("invoices", null, List.of(), false), 0));
    awaitScript();
    SoarGroupInTest.await(() -> late.host().alarm != null, "its alarm");
    int from = soar.polls.size();
    SoarGroupInTest.quiet();
    for (var q : soar.polls.subList(from, soar.polls.size())) {
      assertThat(q.getOrDefault("tables", "")).doesNotContain("invoices");
    }
  }

  @Test
  void theDraftCheckRefusesAChangeThatDoesNotHappenThere() {
    var n = new SoarIntegrationDatatableIn();
    var d = TestHost.draft(true, true, java.util.Set.of());
    assertThat(n.validate(config("orders", "Open", List.of("inserted"), false), d))
        .anyMatch(p -> p.field().equals("changes") && p.message().contains("entered, left, updated"));
    assertThat(n.validate(config("orders", null, List.of("left"), false), d))
        .anyMatch(p -> p.field().equals("changes"));
    assertThat(n.validate(config(null, "Open", List.of(), false), d))
        .anyMatch(p -> p.field().equals("view"));
    assertThat(n.validate(config("orders", "Open", List.of("entered", "updated"), false), d))
        .noneMatch(p -> p.field().equals("changes") || p.field().equals("view"));
  }
}
