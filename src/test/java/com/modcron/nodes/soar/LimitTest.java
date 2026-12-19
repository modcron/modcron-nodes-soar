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
 * at once each a result or a refusal in words, never an exit. And the downloads that become
 * attachments (SOAR Messages' download-file, SOAR Bot's reply files): a file of the 50 MB a download
 * may be, alone and two at once, ends in the file or in words, never an exit; the reply files of one
 * message are bounded by working memory: three of 40 MB are the message on a 1 GB heap and a
 * refusal in words at 128 MB.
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

  // Downloads put on the message as attachments: the file is read into working memory reserved
  // before it is read, and attached from there without a copy.

  @Test
  void oneMessagesDownloadOfFiftyMegabytesOnA128MbHeapIsTheFile() throws Exception {
    downloads("messages", "a", "either");
  }

  @Test
  void twoMessagesDownloadsOfFiftyMegabytesAtOnceOnA128MbHeapEndInTheFileOrWords()
      throws Exception {
    downloads("messages", "a,b", "either");
  }

  @Test
  void aMessagesDownloadOfThirtyMegabytesOnA128MbHeapIsTheFile() throws Exception {
    downloads("messages", "a", "file", "30");
  }

  @Test
  void twoMessagesDownloadsOfThirtyMegabytesAtOnceOnA128MbHeapEndInTheFileOrWords()
      throws Exception {
    downloads("messages", "a,b", "either", "30");
  }

  @Test
  void aMessagesDownloadOfEightMegabytesOnA128MbHeapIsTheFile() throws Exception {
    downloads("messages", "a", "file", "8");
  }

  @Test
  void twoBotsDownloadingAFiftyMegabyteReplyFileAtOnceOnA128MbHeapEndInTheFileOrWords()
      throws Exception {
    downloads("bot", "a,b", "either");
  }

  @Test
  void aBotDownloadingReplyFilesOfEightMegabytesOnA128MbHeapGetsThemAll() throws Exception {
    downloads("bot", "a", "file", "8,8");
  }

  // The reply files of one message are bounded by working memory alone: three of 40 MB are the
  // message on a large heap; at 128 MB a later one is refused in words, never an exit.

  @Test
  void aBotsThreeReplyFilesOfFortyMegabytesOnA1GbHeapAreAllAttached() throws Exception {
    onAHeapOf("-Xmx1g", DownloadsAtTheLimit.class, "bot", "a", "file", "40,40,40");
  }

  @Test
  void aBotsThreeReplyFilesOfFortyMegabytesOnA128MbHeapAreRefusedInWords() throws Exception {
    downloads("bot", "a", "words:No working memory for another file now", "40,40,40");
  }

  static void downloads(String... args) throws Exception {
    SmallHeap.Result r = SmallHeap.run(DownloadsAtTheLimit.class, args);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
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

  /**
   * The same in a JVM of a large heap ({@code heap}, such as {@code -Xmx1g}), with the collector
   * the image runs at that heap ({@code ServerJvm.collectorFor}).
   */
  static void onAHeapOf(String heap, Class<?> main, String... args) throws Exception {
    java.util.List<String> command = new java.util.ArrayList<>();
    command.add(java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add(heap);
    command.addAll(
        com.modcron.testing.ServerJvm.collectorFor(com.modcron.testing.ServerJvm.heapOf(heap)));
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(main.getName());
    command.addAll(java.util.List.of(args));
    Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
    String out;
    try (java.io.InputStream in = p.getInputStream()) {
      out = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
    } finally {
      if (!p.waitFor(300, java.util.concurrent.TimeUnit.SECONDS)) {
        p.destroyForcibly();
      }
    }
    System.out.println(out);
    assertThat(out).doesNotContain("OutOfMemoryError");
    assertThat(p.exitValue()).as(out).isZero();
  }
}
