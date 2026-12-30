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
    EventStream.switchedOffWait = EventStream.REFUSED_WAIT;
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
                + " turn it on in Settings › Modcron in SOAR");
    assertThat(group.alarm).isNull();
    assertThat(table.alarm).isNull();
    assertThat(bot.emitted).isEmpty();
    assertThat(group.alarms).isEmpty();
    assertThat(table.alarms).isEmpty();
  }

  @Test
  void theTypeSwitchedOffIsLeftOutForTheWaitAndAskedForAgainAfterIt() {
    EventStream.switchedOffWait = Duration.ofMillis(1500);
    soar.onAddresses("GET /addresses", "addresses/addresses-list");
    soar.then("addresses/events-403-bot-outbound-off");
    soar.when = q -> q.getOrDefault("types", "").equals("bot.outbound,group.message");
    var group = host(new SoarGroupIn.Config("soar", List.of(), false, false));
    var groupNode = new SoarGroupIn();
    groupNode.start(group);
    stops.add(() -> groupNode.stop(group));
    var bot = host(new SoarIntegrationBotIn.Config("soar", "ticket-intake", null));
    var botNode = new SoarIntegrationBotIn();
    botNode.start(bot);
    stops.add(() -> botNode.stop(bot));

    SoarGroupInTest.await(soar::scriptUsedUp, "the 403 asked for");
    long refused = System.nanoTime();
    int from = soar.polls.size();
    SoarGroupInTest.await(() -> bot.alarm != null, "the bot node's alarm");
    // The group node's polls succeed meanwhile: the bot node's alarm stands.
    SoarGroupInTest.await(() -> soar.polls.size() >= from + 3, "the group node's polls");
    assertThat(soar.polls.subList(from, from + 3)).noneMatch(OneTypeSwitchedOffTest::asksOutbound);
    assertThat(bot.alarm).startsWith("SOAR has switched off 'Messages to its addresses (events)'");
    SoarGroupInTest.await(
        () -> soar.polls.subList(from, soar.polls.size()).stream().anyMatch(OneTypeSwitchedOffTest::asksOutbound),
        "bot.outbound asked for again");
    long back = System.nanoTime();
    var between = soar.polls.subList(from, soar.polls.size());
    int again = 0;
    while (!asksOutbound(between.get(again))) {
      again++;
    }
    // Inside the wait: polled on for the group node, without bot.outbound.
    assertThat(again).isPositive();
    assertThat(between.subList(0, again))
        .allMatch(q -> q.getOrDefault("types", "").equals("group.message"));
    assertThat(Duration.ofNanos(back - refused)).isGreaterThan(Duration.ofMillis(1200));
    assertThat(between.get(again)).containsEntry("names", "ticket-intake");
    // Asked again with nothing refused: the alarm goes.
    SoarGroupInTest.await(() -> bot.alarm == null, "the bot node's alarm cleared");
    assertThat(group.alarms).isEmpty();
  }

  static boolean asksOutbound(java.util.Map<String, String> q) {
    return q.getOrDefault("types", "").contains("bot.outbound");
  }
}
