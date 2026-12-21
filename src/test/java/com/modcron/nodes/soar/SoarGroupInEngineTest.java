package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * SOAR Group In in a real engine (the test harness): a restart, a disable and an enable each go
 * on from the saved place, and the shared poll ends when the node stops.
 */
class SoarGroupInEngineTest {
  FakeEvents soar;
  NodeHarness h;

  @BeforeEach
  void up() throws Exception {
    soar = new FakeEvents();
    EventStream.waitSeconds = 1;
    EventStream.testWait = Duration.ofMillis(50);
    EventReader.testWait = Duration.ofMillis(50);
    Integration.Shared.forget();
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
  }

  void placeSaved() {
    SoarGroupInTest.await(
        () -> h.context(Context.Level.NODE).get(SoarGroupIn.PLACE_KEY) != null, "a saved place");
  }

  String next() {
    Message m = h.next("out", Duration.ofSeconds(15));
    return m.payload().path("text").asString();
  }

  @Test
  void aRestartAndADisableAndEnableGoOnFromTheSavedPlace() {
    h =
        NodeHarness.of(SoarGroupIn.class)
            .config(Map.of("service", "soar"))
            .service("soar", soar.service())
            .start();
    placeSaved();
    soar.post("g-1", "anna", "one");
    assertThat(next()).isEqualTo("one");

    h.restart();
    soar.post("g-1", "anna", "two");
    assertThat(next()).isEqualTo("two");

    h.disable();
    SoarGroupInTest.await(() -> EventStream.running() == 0, "the poll ends while disabled");
    soar.post("g-1", "anna", "while disabled");
    h.enable();
    assertThat(next()).isEqualTo("while disabled");
    h.expectNothing(Duration.ofMillis(500));
  }
}
