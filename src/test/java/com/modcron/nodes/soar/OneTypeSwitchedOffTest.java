package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * One event type's capability switched off (403 naming it) on a poll shared with other types:
 * only that type's nodes get the alarm, and the others' events keep coming. Before, the 403 held
 * every event node of the service. Against SOAR's recorded answers: the 403 for
 * {@code events.bot-outbound}, then the recorded page of a group message, a datatable record and
 * a group message.
 */
class OneTypeSwitchedOffTest {
  RecordedEvents soar;
  final List<Runnable> stops = new ArrayList<>();
  final List<TestHost<?>> hosts = new ArrayList<>();

  @BeforeEach
  void up() throws Exception {
    soar = new RecordedEvents();
    soar.capabilities = "addresses/capabilities";
    EventStream.waitSeconds = 1;
    EventStream.testWait = Duration.ofMillis(50);
    EventReader.testWait = Duration.ofMillis(50);
    Integration.Shared.forget();
    Addresses.forget();
  }

  @AfterEach
  void down() {
    stops.forEach(Runnable::run);
    soar.close();
    EventStream.waitSeconds = 30;
    EventStream.testWait = null;
    EventReader.testWait = null;
    SoarGroupInTest.await(() -> EventStream.running() == 0, "every stream ended");
    for (TestHost<?> h : hosts) {
      assertThat(String.join("\n", h.logLines)).doesNotContain(FakeEvents.KEY);
    }
  }

  <C extends Record> TestHost<C> host(C c) {
    TestHost<C> h = new TestHost<>(c);
    h.services.put("soar", soar.service());
    h.context(Context.Level.NODE)
        .set(
            EventReader.PLACE_KEY,
            Json.MAPPER.readTree(
                "{\"v\":1,\"soar\":\"" + soar.base() + FakeEvents.API
                    + "\",\"after\":8,\"lastId\":8}"));
    hosts.add(h);
    return h;
  }

  @Test
  void messagesToAddressesSwitchedOffLeaveGroupAndDatatableEventsComing() {
    soar.onAddresses("GET /addresses", "addresses/addresses-list");
    soar.then("addresses/events-403-bot-outbound-off", "datatables/events-mixed-messages-and-records");
    // The 403 answers the first poll of all three nodes; the mixed page only the poll without
    // bot.outbound; every other poll is answered empty.
    soar.when =
        q -> {
          String types = q.getOrDefault("types", "");
          if (types.equals("bot.outbound,datatable.record,group.message")) {
            return soar.answered.isEmpty();
          }
          return types.equals("datatable.record,group.message") && !soar.answered.isEmpty();
        };
    var table =
        host(new SoarIntegrationDatatableIn.Config("soar", "orders", null, List.of(), true));
    var tableNode = new SoarIntegrationDatatableIn();
    tableNode.start(table);
    stops.add(() -> tableNode.stop(table));
    var group = host(new SoarGroupIn.Config("soar", List.of(), false, false));
    var groupNode = new SoarGroupIn();
    groupNode.start(group);
    stops.add(() -> groupNode.stop(group));
    var bot = host(new SoarIntegrationBotIn.Config("soar", "ticket-intake", null));
    var botNode = new SoarIntegrationBotIn();
    botNode.start(bot);
    stops.add(() -> botNode.stop(bot));

    SoarGroupInTest.await(soar::scriptUsedUp, "both recorded answers asked for");
    SoarGroupInTest.await(
        () -> group.emitted.size() == 2 && table.emitted.size() == 1, "the group's and table's events");
    assertThat(bot.alarms)
        .contains(
            "SOAR has switched off 'Messages to its addresses (events)' for this integration:"
                + " turn it on in SOAR → Settings → Modcron");
    assertThat(group.alarm).isNull();
    assertThat(table.alarm).isNull();
    assertThat(bot.emitted).isEmpty();
    assertThat(group.alarms).isEmpty();
    assertThat(table.alarms).isEmpty();
  }
}
