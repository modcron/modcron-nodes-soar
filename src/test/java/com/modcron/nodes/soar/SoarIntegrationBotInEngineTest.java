package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * SOAR Bot In (integration) in a real engine (the test harness) against the stand-in: a deploy
 * that changes only another node of the flow, a restart and a disable and enable each go on from
 * the saved place: nothing lost, nothing twice. And the address is never deactivated.
 */
class SoarIntegrationBotInEngineTest {
  static final String COLLECTOR = "harness-output-out";
  FakeEvents soar;
  NodeHarness h;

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
    if (h != null) {
      h.close();
    }
    soar.close();
    EventStream.waitSeconds = 30;
    EventStream.testWait = null;
    EventReader.testWait = null;
    SoarGroupInTest.await(() -> EventStream.running() == 0, "the shared poll ended");
    assertThat(String.join("\n", h.log())).doesNotContain(FakeEvents.KEY);
    assertThat(soar.addressCalls)
        .noneMatch(c -> c.startsWith("DELETE") || c.contains("\"active\""));
    assertThat(soar.addresses.get("ticket-intake").path("active").asBoolean()).isTrue();
  }

  void start() {
    h =
        NodeHarness.of(SoarIntegrationBotIn.class)
            .config(Map.of("service", "soar", "address", "ticket-intake"))
            .service("soar", soar.service())
            .start();
    SoarGroupInTest.await(
        () -> h.context(Context.Level.NODE).get(EventReader.PLACE_KEY) != null, "a saved place");
  }

  String next() {
    Message m = h.next("out", Duration.ofSeconds(15));
    return m.payload().path("text").asString();
  }

  /** Deploys the harness flow again with only the collector node changed (its name). */
  void deployChangingOnlyTheCollector(String name) {
    var e = h.engine();
    Flow flow = null;
    for (var ns : e.configure().draft().configuration().namespaces()) {
      for (Flow f : ns.flows()) {
        if (f.id().equals("harness")) {
          flow = f;
        }
      }
    }
    List<Node> nodes = new ArrayList<>();
    for (Node n : flow.nodes()) {
      nodes.add(
          n.id().equals(COLLECTOR)
              ? new Node(
                  n.id(), n.inboxId(), name, n.type(), n.config(), n.engineSettings(), n.position(),
                  n.primaryId(), n.createdAt(), n.dismissedHints())
              : n);
    }
    e.configure()
        .putFlow(
            new Flow(
                flow.id(), flow.namespaceId(), flow.name(), flow.description(), nodes,
                flow.connections(), flow.inboxPieces()));
    e.configure().deploy("test");
  }

  @Test
  void theAddressIsRegisteredOnceAndADeployOfAnotherNodeKeepsThePlace() {
    start();
    assertThat(soar.addressCalls).contains("POST /addresses {\"name\":\"ticket-intake\"}");
    soar.botSend("ticket-intake", "helper-bot", "one");
    assertThat(next()).isEqualTo("one");

    soar.botSend("ticket-intake", "helper-bot", "just before the deploy");
    deployChangingOnlyTheCollector("collector, renamed");
    soar.botSend("ticket-intake", "helper-bot", "after the deploy");
    List<String> got = new ArrayList<>();
    got.add(next());
    got.add(next());
    assertThat(got).containsExactly("just before the deploy", "after the deploy");
    h.expectNothing(Duration.ofMillis(800));
    assertThat(soar.polls).allMatch(q -> "ticket-intake".equals(q.get("names")) || q.containsKey("types") && !q.get("types").contains("bot.outbound"));
  }

  @Test
  void aRestartAndADisableAndEnableGoOnFromTheSavedPlaceAndLeaveTheAddressActive() {
    start();
    soar.botSend("ticket-intake", "helper-bot", "one");
    assertThat(next()).isEqualTo("one");

    h.restart();
    soar.botSend("ticket-intake", "helper-bot", "two");
    assertThat(next()).isEqualTo("two");

    h.disable();
    SoarGroupInTest.await(() -> EventStream.running() == 0, "the poll ends while disabled");
    soar.botSend("ticket-intake", "helper-bot", "while disabled");
    h.enable();
    assertThat(next()).isEqualTo("while disabled");
    h.expectNothing(Duration.ofMillis(500));
    assertThat(soar.addresses.get("ticket-intake").path("active").asBoolean()).isTrue();
  }
}
