package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.NodeType;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A trigger whose messages carry content that someone outside the server wrote says so ({@code
 * takesOutsideInput}), so a node that is unsafe when a stranger chooses its input can warn; a
 * trigger that reads only the operator's own data does not.
 */
class OutsideInputMarksTest {
  @Test
  void triggersCarryingOutsideContentSayIt() {
    for (Class<?> c : List.<Class<?>>of(SoarBotIn.class, SoarMessageIn.class))
      assertThat(c.getAnnotation(NodeType.class).takesOutsideInput())
          .as(c.getSimpleName())
          .isTrue();
  }

  @Test
  void triggersOfTheOperatorsOwnDataDoNot() {
    for (Class<?> c : List.<Class<?>>of(SoarDatatableIn.class))
      assertThat(c.getAnnotation(NodeType.class).takesOutsideInput())
          .as(c.getSimpleName())
          .isFalse();
  }
}
