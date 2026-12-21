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

/**
 * SOAR Bot In (integration) against the made-up stand-in ({@link FakeEvents}), for what a
 * recording cannot show: messages sent while the node runs, a flow with no room beside a SOAR
 * Group In on the same key.
 */
class SoarIntegrationBotInStandInTest {
  FakeEvents soar;
  final List<TestHost<?>> hosts = new ArrayList<>();
  final List<Runnable> stops = new ArrayList<>();

  @BeforeEach
  void up() throws Exception {
    soar = new FakeEvents();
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
    hosts.add(h);
    return h;
  }

  static void awaitPlace(TestHost<?> h) {
    SoarGroupInTest.await(
        () -> h.context(Context.Level.NODE).get(EventReader.PLACE_KEY) != null, "a saved place");
  }

  static List<String> texts(TestHost<?> h) {
    List<String> out = new ArrayList<>();
    for (Object[] e : h.emitted) {
      out.add(((Message) e[1]).payload().path("text").asString());
    }
    return out;
  }

  @Test
  void aFlowWithNoRoomHoldsOnlyThisNodeAndItsMessagesComeAgainWithoutLossOrDuplicate() {
    var bot = host(new SoarIntegrationBotIn.Config("soar", "ticket-intake", null));
    var botNode = new SoarIntegrationBotIn();
    botNode.start(bot);
    stops.add(() -> botNode.stop(bot));
    var group = host(new SoarGroupIn.Config("soar", List.of(), false, false));
    var groupNode = new SoarGroupIn();
    groupNode.start(group);
    stops.add(() -> groupNode.stop(group));
    awaitPlace(bot);
    awaitPlace(group);

    bot.backedUp = "the inbox of tickets is closed for want of memory";
    bot.beforeRefusal = SoarGroupInTest::quiet;
    soar.botSend("ticket-intake", "helper-bot", "a");
    soar.post("g-1", "anna", "group 1");
    soar.botSend("ticket-intake", "helper-bot", "b");
    soar.post("g-1", "anna", "group 2");
    SoarGroupInTest.await(() -> group.emitted.size() == 2, "the group node goes on");
    SoarGroupInTest.await(
        () -> bot.logLines.stream().anyMatch(l -> l.contains("the flow is backed up")),
        "the held node's refusal in its log");
    assertThat(bot.emitted).isEmpty();

    bot.beforeRefusal = null;
    bot.backedUp = null;
    soar.botSend("ticket-intake", "helper-bot", "c");
    SoarGroupInTest.await(() -> bot.emitted.size() == 3, "the held node catches up");
    SoarGroupInTest.quiet();
    assertThat(texts(bot)).containsExactly("a", "b", "c");
    assertThat(texts(group)).containsExactly("group 1", "group 2");
    assertThat(soar.polls).allMatch(
        q -> !q.getOrDefault("types", "").contains("bot.outbound")
            || "ticket-intake".equals(q.get("names")));
  }
}
