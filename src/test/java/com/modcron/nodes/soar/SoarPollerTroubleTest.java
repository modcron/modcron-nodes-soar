package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.NodeError;
import com.modcron.nodes.soar.SoarPoller.Trouble;
import org.junit.jupiter.api.Test;

/** The kind of a failed poll is read from the kind of failure, not from how its words begin. */
class SoarPollerTroubleTest {

  @Test
  void aCallThatCouldNotBeMadeOrLostItsAnswerIsAnOutageWhateverItsWords() {
    assertThat(SoarPoller.trouble(new NodeError("any words", new SoarClient.Unsent("x"))))
        .isEqualTo(Trouble.UNREACHABLE);
    assertThat(SoarPoller.trouble(new NodeError("any words", new SoarClient.Lost("x"))))
        .isEqualTo(Trouble.UNREACHABLE);
    assertThat(
            SoarPoller.trouble(
                new NodeError("outer", new NodeError("inner", new SoarClient.Lost("x")))))
        .isEqualTo(Trouble.UNREACHABLE);
  }

  @Test
  void wordsThatLookLikeAnOutageDoNotMakeOne() {
    assertThat(SoarPoller.trouble(new NodeError("The call to SOAR failed: something else")))
        .isEqualTo(Trouble.STUCK);
    assertThat(SoarPoller.trouble(new NodeError("Could not connect to SOAR within 10 seconds")))
        .isEqualTo(Trouble.STUCK);
  }

  @Test
  void aStatusIsReadAsBefore() {
    assertThat(SoarPoller.trouble(new SoarException(401, "no"))).isEqualTo(Trouble.SIGN_IN);
    assertThat(SoarPoller.trouble(new SoarException(403, "no"))).isEqualTo(Trouble.SIGN_IN);
    assertThat(SoarPoller.trouble(new SoarException(429, "slow"))).isEqualTo(Trouble.UNREACHABLE);
    assertThat(SoarPoller.trouble(new SoarException(503, "down"))).isEqualTo(Trouble.UNREACHABLE);
    assertThat(SoarPoller.trouble(new SoarException(400, "bad"))).isEqualTo(Trouble.STUCK);
  }
}
