package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.SmallHeap;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
  void twoBotsWaitingAtOnceForAMegabyteOfRepliesEachOn512Mb() throws Exception {
    SmallHeap.Result r = Heap512.run(900, TwoBotsAtTheLimit.class);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoBotsWaitingAtOnceForAMebibyteOfRepliesEachOnA128MbHeap() throws Exception {
    SmallHeap.Result r = SmallHeap.run(TwoBotsAtTheLimit.class);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
  }

  @Test
  void oneBotSendingA19MbAttachmentOn512MbIsDeliveredAsAResult() throws Exception {
    run512("19", "a", "true");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void oneBotSendingA19MibAttachmentOnA128MbHeapIsDeliveredAsAResult() throws Exception {
    run("19", "a", "true");
  }

  @Test
  void keepingA19MbSentFileOnTheResultIsAResultOrWordsNeverAnExit() throws Exception {
    run512("19", "a", "false", "true");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void keepingA19MibSentFileOnTheResultIsAResultOrWordsNeverAnExit() throws Exception {
    run("19", "a", "false", "true");
  }

  @Test
  void twoBotsSending19MbAttachmentsAtOnceOn512MbAreResultsOrWordsNeverAnExit()
      throws Exception {
    run512("19", "a,b", "false");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoBotsSending19MibAttachmentsAtOnceOnA128MbHeapAreResultsOrWordsNeverAnExit()
      throws Exception {
    run("19", "a,b", "false");
  }

  @Test
  void oneBotSendingAn8MbAttachmentOn512MbIsDeliveredAsAResult() throws Exception {
    run512("8", "a", "true");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void oneBotSendingAn8MibAttachmentOnA128MbHeapIsDeliveredAsAResult() throws Exception {
    run("8", "a", "true");
  }

  @Test
  void twoBotsSending8MbAttachmentsAtOnceOn512MbAreResultsOrWords() throws Exception {
    run512("8", "a,b", "false");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoBotsSending8MibAttachmentsAtOnceOnA128MbHeapAreResultsOrWords() throws Exception {
    run("8", "a,b", "false");
  }

  @Test
  void oneListReadJustUnderItsCapOn512MbIsDeliveredAsAResult() throws Exception {
    reads512("list", "a", "true");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void oneListReadJustUnderItsCapOnA128MbHeapIsDeliveredAsAResult() throws Exception {
    reads("list", "a", "true");
  }

  @Test
  void twoListReadsJustUnderTheirCapAtOnceOn512MbAreResultsOrWords() throws Exception {
    reads512("list", "a,b", "false");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoListReadsJustUnderTheirCapAtOnceOnA128MbHeapAreResultsOrWords() throws Exception {
    reads("list", "a,b", "false");
  }

  /** A read's answer over its 2 MB is refused in words that say how to ask for less. */
  @Test
  void oneListReadOfThreeMegabytesOn512MbIsRefusedInWords() throws Exception {
    reads512("list-big", "a", "words");
  }

  /**
   * 150, 300 and 600 MB sent without a Content-Length, through each read: SOAR Action's file read
   * and JSON read (the kit's reading), SOAR Messages' download-file, SOAR Bot's reply file and SOAR
   * Request's JSON read (this plugin's reading). Each is over its size and refused in words, and
   * the server stays up. Each runs in a JVM of its own, so an exit in one does not hide the others.
   */
  @ParameterizedTest(name = "{0} MB")
  @ValueSource(ints = {150, 300, 600})
  void aFileWithNoLengthReadBySoarActionOn512MbIsRefusedInWordsNeverAnExit(int mb) throws Exception {
    reads512("file-unknown", "a", "words", Integer.toString(mb));
  }

  @ParameterizedTest(name = "{0} MB")
  @ValueSource(ints = {150, 300, 600})
  void aJsonAnswerWithNoLengthReadBySoarActionOn512MbIsRefusedInWordsNeverAnExit(int mb) throws Exception {
    reads512("list-unknown", "a", "words", Integer.toString(mb));
  }

  @ParameterizedTest(name = "{0} MB")
  @ValueSource(ints = {150, 300, 600})
  void aDownloadWithNoLengthBySoarMessagesOn512MbIsRefusedInWordsNeverAnExit(int mb) throws Exception {
    downloads512("messages", "a", "words", Integer.toString(mb), "unknown-length");
  }

  @ParameterizedTest(name = "{0} MB")
  @ValueSource(ints = {150, 300, 600})
  void aJsonAnswerWithNoLengthForSoarRequestOn512MbIsRefusedInWordsNeverAnExit(int mb) throws Exception {
    downloads512("request", "a", "words", Integer.toString(mb), "unknown-length");
  }

  @ParameterizedTest(name = "{0} MB")
  @ValueSource(ints = {150, 300, 600})
  void aReplyFileWithNoLengthForSoarBotOn512MbIsRefusedInWordsNeverAnExit(int mb) throws Exception {
    downloads512("bot", "a", "words", Integer.toString(mb), "unknown-length");
  }

  /**
   * No worse than the released plugin, with no Content-Length: two JSON answers of 5 MB at once
   * for SOAR Request, and two bot lists just under 2 MB at once for SOAR Action, are both
   * delivered, as the released plugin delivers them.
   */
  @Test
  void twoJsonAnswersOf5MbWithNoLengthAtOnceForSoarRequestOn512MbAreBothDelivered() throws Exception {
    downloads512("request", "a,b", "file", "5", "unknown-length");
  }

  /** Near the stop: two JSON answers of 9 MB at once, under the 10 MB, as the released plugin delivers them. */
  @Test
  void twoJsonAnswersOf9MbAtOnceForSoarRequestOn512MbAreBothDelivered() throws Exception {
    downloads512("request", "a,b", "file", "9");
  }

  @Test
  void twoJsonAnswersOf9MbWithNoLengthAtOnceForSoarRequestOn512MbAreBothDelivered() throws Exception {
    downloads512("request", "a,b", "file", "9", "unknown-length");
  }

  @Test
  void twoListReadsAtOnceForSoarActionOn512MbAreBothDelivered() throws Exception {
    reads512("list", "a,b", "true");
  }

  @Test
  void twoListReadsWithNoLengthAtOnceForSoarActionOn512MbAreBothDelivered() throws Exception {
    reads512("list", "a,b", "true", "unknown-length");
  }

  /** An answer longer than the whole heap: refused in words, never an exit. */
  @Test
  void oneReadThatCanNeverFitOn512MbIsRefusedInWordsNeverAnExit() throws Exception {
    reads512("list-never", "a", "words");
  }

  @Test
  void oneFileReadOf19MbOn512MbIsDeliveredAsAnAttachment() throws Exception {
    reads512("file", "a", "true");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void oneFileReadOf19MibOnA128MbHeapIsDeliveredAsAnAttachment() throws Exception {
    reads("file", "a", "true");
  }

  @Test
  void twoFileReadsOf19MbAtOnceOn512MbAreResultsOrWordsNeverAnExit() throws Exception {
    reads512("file", "a,b", "false");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoFileReadsOf19MibAtOnceOnA128MbHeapAreResultsOrWordsNeverAnExit() throws Exception {
    reads("file", "a,b", "false");
  }

  @Test
  void aFileReadOverSoarsLimitOn512MbIsRefusedInWords() throws Exception {
    reads512("file-over", "a", "words");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void aFileReadOverSoarsLimitOnA128MbHeapIsRefusedInWords() throws Exception {
    reads("file-over", "a", "words");
  }

  // Downloads put on the message as attachments: the file is read into working memory reserved
  // before it is read, and attached from there without a copy.

  @Test
  void oneMessagesDownloadOfFiftyMegabytesOn512MbIsTheFile() throws Exception {
    downloads512("messages", "a", "either");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void oneMessagesDownloadOfFiftyMegabytesOnA128MbHeapIsTheFile() throws Exception {
    downloads("messages", "a", "either");
  }

  @Test
  void twoMessagesDownloadsOfFiftyMegabytesAtOnceOn512MbEndInTheFileOrWords()
      throws Exception {
    downloads512("messages", "a,b", "either");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoMessagesDownloadsOfFiftyMegabytesAtOnceOnA128MbHeapEndInTheFileOrWords()
      throws Exception {
    downloads("messages", "a,b", "either");
  }

  @Test
  void aMessagesDownloadOfThirtyMegabytesOn512MbIsTheFile() throws Exception {
    downloads512("messages", "a", "file", "30");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void aMessagesDownloadOfThirtyMegabytesOnA128MbHeapIsTheFile() throws Exception {
    downloads("messages", "a", "file", "30");
  }

  @Test
  void twoMessagesDownloadsOfThirtyMegabytesAtOnceOn512MbEndInTheFileOrWords()
      throws Exception {
    downloads512("messages", "a,b", "either", "30");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoMessagesDownloadsOfThirtyMegabytesAtOnceOnA128MbHeapEndInTheFileOrWords()
      throws Exception {
    downloads("messages", "a,b", "either", "30");
  }

  @Test
  void aMessagesDownloadOfEightMegabytesOn512MbIsTheFile() throws Exception {
    downloads512("messages", "a", "file", "8");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void aMessagesDownloadOfEightMegabytesOnA128MbHeapIsTheFile() throws Exception {
    downloads("messages", "a", "file", "8");
  }

  @Test
  void twoBotsDownloadingAFiftyMegabyteReplyFileAtOnceOn512MbEndInTheFileOrWords()
      throws Exception {
    downloads512("bot", "a,b", "either");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoBotsDownloadingAFiftyMegabyteReplyFileAtOnceOnA128MbHeapEndInTheFileOrWords()
      throws Exception {
    downloads("bot", "a,b", "either");
  }

  @Test
  void aBotDownloadingReplyFilesOfEightMegabytesOn512MbGetsThemAll() throws Exception {
    downloads512("bot", "a", "file", "8,8");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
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
  void aBotsThreeReplyFilesOfFortyMegabytesOn512MbAreAllAttached() throws Exception {
    downloads512("bot", "a", "file", "40,40,40");
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void aBotsThreeReplyFilesOfFortyMegabytesOnA128MbHeapAreRefusedInWords() throws Exception {
    downloads("bot", "a", "words:No working memory for another file now", "40,40,40");
  }

  static void downloads512(String... args) throws Exception {
    check(Heap512.run(900, DownloadsAtTheLimit.class, args));
  }

  static void reads512(String... args) throws Exception {
    check(Heap512.run(900, ReadsAtTheLimit.class, args));
  }

  static void run512(String... args) throws Exception {
    check(Heap512.run(900, AttachmentsAtTheLimit.class, args));
  }

  private static void check(SmallHeap.Result r) {
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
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
