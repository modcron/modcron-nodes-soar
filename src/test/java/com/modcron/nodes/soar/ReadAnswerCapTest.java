package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * A read's answer cap is one the smallest server can deliver. A JSON answer is charged as its bytes
 * and the tree parsed from them: 12 times the text (the Node API's estimate since 0.8, what every
 * server charges, whatever this build compiles against). On a 128 MB heap under the Serial
 * collector, one node is given at most about 34 MB alone (measured), so an answer at the cap must be
 * charged less, with room. This holds whichever collector runs the tests; {@link LimitTest} shows
 * the same at run time.
 */
class ReadAnswerCapTest {

  /** What a 128 MB server gives one node alone, with a margin under the 34 MB measured. */
  static final long SMALLEST_SERVER_ALONE = 32_000_000;

  /** The Node API's charge for parsed JSON, per byte of its text (since Node API 0.8). */
  static final long JSON_TREE_FACTOR = 12;

  @Test
  void aReadAnswerAtItsCapIsChargedLessThanTheSmallestServerGivesOneNodeAlone() {
    long cap = SoarIntegrationAction.READ_ANSWER_CAP;
    long charged = cap + 16 + JSON_TREE_FACTOR * cap + 64;
    assertThat(charged).isLessThan(SMALLEST_SERVER_ALONE);
  }
}
