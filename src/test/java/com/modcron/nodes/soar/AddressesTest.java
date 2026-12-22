package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.NodeInfo;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** SOAR's rule for an address's name, and which node of this server uses an address. */
class AddressesTest {
  /** Names SOAR takes: lowercase words of letters and digits, single hyphens, at most 40. */
  static final List<String> GOOD = List.of("a", "ticket-intake", "a".repeat(40), "a1-2");

  /** Names SOAR refuses (null and empty are "Name the address." in the draft check). */
  static final List<String> BAD =
      List.of("a".repeat(41), "Ticket", "ticket-", "-ticket", "a--b", "a_b");

  final SoarIntegrationService soar =
      new SoarIntegrationService("http://127.0.0.1:9", FakeEvents.KEY);

  @BeforeEach
  void up() {
    Addresses.forget();
    Addresses.settle = Duration.ofHours(1); // no look at SOAR's list in these tests
  }

  @AfterEach
  void down() {
    Addresses.forget();
    Addresses.settle = Duration.ofSeconds(10);
  }

  @Test
  void anAddressFollowsSoarsRuleForNames() {
    for (String a : GOOD) {
      assertThat(Addresses.valid(a)).as(a).isTrue();
    }
    for (String a : BAD) {
      assertThat(Addresses.valid(a)).as(a).isFalse();
    }
    assertThat(Addresses.valid("")).isFalse();
    assertThat(Addresses.valid(null)).isFalse();
  }

  static Addresses.User user(String flow, String node, Object instance) {
    return Addresses.User.of(
        new NodeInfo(node, "Node " + node, "soar-integration-bot-in", flow, "Flow " + flow, "ns1",
            "Namespace"),
        instance);
  }

  @Test
  void onceItsNodeHasLeftAnotherNodeCanTakeTheAddress() {
    Object first = new Object();
    Object second = new Object();
    assertThat(Addresses.take(soar, "ticket-intake", user("f1", "n1", first), null)).isNull();
    Addresses.User refused = Addresses.take(soar, "ticket-intake", user("f2", "n7", second), null);
    assertThat(refused).isNotNull();
    assertThat(refused.shown()).isEqualTo("node 'Node n1' in flow 'Flow f1'");

    Addresses.release(soar, "ticket-intake", first);
    assertThat(Addresses.used(soar)).isEmpty();
    assertThat(Addresses.take(soar, "ticket-intake", user("f2", "n7", second), null)).isNull();
    assertThat(Addresses.used(soar)).containsExactly("ticket-intake");
  }

  @Test
  void aReleaseByAnOlderInstanceLeavesTheNewInstancesAddress() {
    // A deploy: the new instance takes over before the old one stops.
    Object old = new Object();
    Object fresh = new Object();
    assertThat(Addresses.take(soar, "ticket-intake", user("f1", "n1", old), null)).isNull();
    assertThat(Addresses.take(soar, "ticket-intake", user("f1", "n1", fresh), null)).isNull();
    Addresses.release(soar, "ticket-intake", old);
    assertThat(Addresses.take(soar, "ticket-intake", user("f2", "n7", new Object()), null))
        .isNotNull();
  }
}
