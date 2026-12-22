package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** How the shared stream tells the event types apart: SOAR's 404s and which capability is whose. */
class EventStreamTypesTest {
  static final EventStream.Ask ALL =
      new EventStream.Ask(
          Set.of(EventStream.TYPE, EventStream.RECORD, EventStream.OUTBOUND),
          Set.of("g-1"),
          Set.of("orders"),
          Set.of("orders", "ticket-intake"));

  @Test
  void anUnknownEntryGoesToTheTypeThatAskedForIt() {
    assertThat(EventStream.unknownPerType(ALL, Set.of("ticket-intake"), "no address 'ticket-intake'"))
        .isEqualTo(Map.of(EventStream.OUTBOUND, Set.of("ticket-intake")));
    assertThat(EventStream.unknownPerType(ALL, Set.of("g-1"), "no group 'g-1'"))
        .isEqualTo(Map.of(EventStream.TYPE, Set.of("g-1")));
  }

  @Test
  void aTableAndAnAddressOfTheSameNameAreToldApartBySoarsWords() {
    assertThat(EventStream.unknownPerType(ALL, Set.of("orders"), "no address 'orders'"))
        .isEqualTo(Map.of(EventStream.OUTBOUND, Set.of("orders")));
    assertThat(EventStream.unknownPerType(ALL, Set.of("orders"), "no table 'orders'"))
        .isEqualTo(Map.of(EventStream.RECORD, Set.of("orders")));
    // Words that name neither: both are left out (as before there were addresses).
    assertThat(EventStream.unknownPerType(ALL, Set.of("orders"), "gone"))
        .isEqualTo(
            Map.of(EventStream.RECORD, Set.of("orders"), EventStream.OUTBOUND, Set.of("orders")));
  }

  @Test
  void aGroupAndATableOfTheSameNameAreToldApartBySoarsWords() {
    var both =
        new EventStream.Ask(
            Set.of(EventStream.TYPE, EventStream.RECORD), Set.of("orders"), Set.of("orders"), null);
    assertThat(EventStream.unknownPerType(both, Set.of("orders"), "no group 'orders'"))
        .isEqualTo(Map.of(EventStream.TYPE, Set.of("orders")));
    assertThat(EventStream.unknownPerType(both, Set.of("orders"), "No group 'orders'"))
        .isEqualTo(Map.of(EventStream.TYPE, Set.of("orders")));
    assertThat(EventStream.unknownPerType(both, Set.of("orders"), "no table 'orders'"))
        .isEqualTo(Map.of(EventStream.RECORD, Set.of("orders")));
    assertThat(EventStream.unknownPerType(both, Set.of("orders"), "no view 'orders:Open'"))
        .isEqualTo(Map.of(EventStream.RECORD, Set.of("orders")));
  }

  @Test
  void eachEventCapabilityNamesItsType() {
    assertThat(EventStream.typeOf("events.group-messages")).isEqualTo(EventStream.TYPE);
    assertThat(EventStream.typeOf("events.datatables")).isEqualTo(EventStream.RECORD);
    assertThat(EventStream.typeOf("events.bot-outbound")).isEqualTo(EventStream.OUTBOUND);
    assertThat(EventStream.typeOf("bot.message")).isNull();
    assertThat(EventStream.typeOf(null)).isNull();
  }

  @Test
  void anAskForAddressesCoversOnlyTheAddressesItNames() {
    assertThat(ALL.covers(EventStream.OUTBOUND, Set.of("ticket-intake"))).isTrue();
    assertThat(ALL.covers(EventStream.OUTBOUND, Set.of("other"))).isFalse();
    assertThat(ALL.covers(EventStream.OUTBOUND, null)).isFalse();
    assertThat(new EventStream.Ask(Set.of(EventStream.TYPE), null, null).covers(EventStream.OUTBOUND, Set.of("a")))
        .isFalse();
  }
}
