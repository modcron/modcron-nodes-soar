package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.CallFailed;
import com.modcron.node.NodeError;
import org.junit.jupiter.api.Test;

/** The kind of a failed poll is read from the kind of failure, not from how its words begin. */
class SoarPollerTroubleTest {

  @Test
  void aCallThatCouldNotBeMadeOrLostItsAnswerIsAnOutageWhateverItsWords() {
    assertThat(Trouble.of(new NodeError("any words", new SoarClient.Unsent("x"))))
        .isEqualTo(Trouble.UNREACHABLE);
    assertThat(Trouble.of(new NodeError("any words", new SoarClient.Lost("x"))))
        .isEqualTo(Trouble.UNREACHABLE);
    assertThat(
            Trouble.of(
                new NodeError("outer", new NodeError("inner", new SoarClient.Lost("x")))))
        .isEqualTo(Trouble.UNREACHABLE);
  }

  @Test
  void wordsThatLookLikeAnOutageDoNotMakeOne() {
    assertThat(Trouble.of(new NodeError("The call to SOAR failed: something else")))
        .isEqualTo(Trouble.OPERATOR);
    assertThat(Trouble.of(new NodeError("Could not connect to SOAR within 10 seconds")))
        .isEqualTo(Trouble.OPERATOR);
  }

  @Test
  void aStatusSaysWhatKindItIs() {
    assertThat(Trouble.of(new SoarException(401, "no"))).isEqualTo(Trouble.SIGN_IN);
    assertThat(Trouble.of(new SoarException(403, "no"))).isEqualTo(Trouble.OPERATOR);
    assertThat(Trouble.of(new SoarException(429, "slow"))).isEqualTo(Trouble.NOT_NOW);
    assertThat(Trouble.of(new SoarException(503, "down"))).isEqualTo(Trouble.NOT_NOW);
    assertThat(Trouble.of(new SoarException(302, "moved"))).isEqualTo(Trouble.NOT_NOW);
    assertThat(Trouble.of(new SoarException(408, "late"))).isEqualTo(Trouble.NOT_NOW);
    assertThat(Trouble.of(new SoarException(409, "busy"))).isEqualTo(Trouble.NOT_NOW);
    assertThat(Trouble.of(new SoarException(423, "locked"))).isEqualTo(Trouble.NOT_NOW);
    assertThat(Trouble.of(new SoarException(425, "too early"))).isEqualTo(Trouble.NOT_NOW);
    assertThat(Trouble.of(new SoarException(404, "no table"))).isEqualTo(Trouble.OPERATOR);
    assertThat(Trouble.of(new SoarException(400, "bad"))).isEqualTo(Trouble.OPERATOR);
  }

  @Test
  void theWaitsGrowToTheLongestOfTheirKindAndObeyALongerRetryAfterUpToFifteenMinutes() {
    assertThat(Trouble.UNREACHABLE.wait(1, null)).hasSeconds(2);
    assertThat(Trouble.UNREACHABLE.wait(5, null)).hasSeconds(32);
    assertThat(Trouble.UNREACHABLE.wait(6, null)).hasSeconds(60);
    assertThat(Trouble.UNREACHABLE.wait(1000, null)).hasSeconds(60);
    assertThat(Trouble.OPERATOR.wait(1000, null)).hasSeconds(300);
    assertThat(Trouble.NOT_NOW.wait(9, null)).hasSeconds(512);
    assertThat(Trouble.NOT_NOW.wait(1000, null)).hasSeconds(900);
    assertThat(Trouble.NOT_NOW.wait(1, java.time.Duration.ofSeconds(40))).hasSeconds(40);
    assertThat(Trouble.NOT_NOW.wait(5, java.time.Duration.ofSeconds(1))).hasSeconds(32);
    assertThat(Trouble.NOT_NOW.wait(1, java.time.Duration.ofHours(9))).hasSeconds(900);
  }

  @Test
  void aFailedCallOfTheEventNodesIsReadByItsKind() {
    assertThat(kindOf(CallFailed.Kind.UNREACHABLE)).isEqualTo(Trouble.UNREACHABLE);
    assertThat(kindOf(CallFailed.Kind.NO_ANSWER)).isEqualTo(Trouble.UNREACHABLE);
    assertThat(kindOf(CallFailed.Kind.CERTIFICATE)).isEqualTo(Trouble.UNREACHABLE);
    assertThat(kindOf(CallFailed.Kind.NOT_JSON)).isEqualTo(Trouble.NOT_NOW);
    assertThat(kindOf(CallFailed.Kind.THROTTLED)).isEqualTo(Trouble.NOT_NOW);
    assertThat(kindOf(CallFailed.Kind.UNAVAILABLE)).isEqualTo(Trouble.NOT_NOW);
    assertThat(kindOf(CallFailed.Kind.TOO_LARGE)).isEqualTo(Trouble.OPERATOR);
    assertThat(kindOf(CallFailed.Kind.NOT_ON_SERVICE)).isEqualTo(Trouble.OPERATOR);
  }

  private static Trouble kindOf(CallFailed.Kind kind) {
    return Trouble.of(CallFailed.sentButUnread(kind, "The request", "a reason", 200, null));
  }
}
