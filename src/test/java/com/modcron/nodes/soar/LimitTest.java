package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.SmallHeap;
import org.junit.jupiter.api.Test;

/**
 * The limit test: on the smallest server (a 128 MB heap, working memory as a server sizes it), two
 * SOAR Bot (integration) nodes wait at once, each for 1 MiB of replies, and each ends in a result or
 * a refusal in words, never an exit; and SOAR Bot (integration) sending attachments at the limit:
 * one 19 MiB file (just under SOAR's 20 MB), delivered as a result (the files sent leave the
 * result) and kept on the result, two of 19 MiB at once and two of 8 MiB at once, each a result or a refusal
 * in words, never an exit, and one 8 MiB file delivered as a result; and SOAR Action's reads: a
 * bot list just under the read's 2 MB cap and a file just under SOAR's 20 MB, one alone delivered as a result, two
 * at once each a result or a refusal in words, never an exit.
 */
class LimitTest {

  @Test
  void twoBotsWaitingAtOnceForAMebibyteOfRepliesEachOnA128MbHeap() throws Exception {
    SmallHeap.Result r = SmallHeap.run(TwoBotsAtTheLimit.class);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
  }

  @Test
  void oneBotSendingA19MibAttachmentOnA128MbHeapIsDeliveredAsAResult() throws Exception {
    run("19", "a", "true");
  }

  @Test
  void keepingA19MibSentFileOnTheResultIsAResultOrWordsNeverAnExit() throws Exception {
    run("19", "a", "false", "true");
  }

  @Test
  void twoBotsSending19MibAttachmentsAtOnceOnA128MbHeapAreResultsOrWordsNeverAnExit()
      throws Exception {
    run("19", "a,b", "false");
  }

  @Test
  void oneBotSendingAn8MibAttachmentOnA128MbHeapIsDeliveredAsAResult() throws Exception {
    run("8", "a", "true");
  }

  @Test
  void twoBotsSending8MibAttachmentsAtOnceOnA128MbHeapAreResultsOrWords() throws Exception {
    run("8", "a,b", "false");
  }

  @Test
  void oneListReadJustUnderItsCapOnA128MbHeapIsDeliveredAsAResult() throws Exception {
    reads("list", "a", "true");
  }

  @Test
  void twoListReadsJustUnderTheirCapAtOnceOnA128MbHeapAreResultsOrWords() throws Exception {
    reads("list", "a,b", "false");
  }

  @Test
  void oneFileReadOf19MibOnA128MbHeapIsDeliveredAsAnAttachment() throws Exception {
    reads("file", "a", "true");
  }

  @Test
  void twoFileReadsOf19MibAtOnceOnA128MbHeapAreResultsOrWordsNeverAnExit() throws Exception {
    reads("file", "a,b", "false");
  }

  @Test
  void aFileReadOverSoarsLimitOnA128MbHeapIsRefusedInWords() throws Exception {
    reads("file-over", "a", "false");
  }

  static void reads(String... args) throws Exception {
    SmallHeap.Result r = SmallHeap.run(ReadsAtTheLimit.class, args);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
  }

  static void run(String... args) throws Exception {
    SmallHeap.Result r = SmallHeap.run(AttachmentsAtTheLimit.class, args);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
  }
}
