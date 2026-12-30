// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.ShutdownMode;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.InMemoryConfigurationRepository;
import com.modcron.engine.spi.InMemoryContextRepository;
import com.modcron.engine.spi.InMemoryInboxRepository;
import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.Triggerable;
import com.modcron.nodes.soar.FakeSoar.Reply;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.TestServices;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Guards against a bot that gets the same message twice: a stop or a deploy that falls in a pause of
 * the wait for its reply puts the Modcron message back into the inbox, and the node, handling it
 * again from the start, once sent the bot its message a second time.
 */
class StoppedWhileWaitingTest {
  private static final Map<String, BlockingQueue<Message>> SEEN = new ConcurrentHashMap<>();

  /** What happens as the node is about to wait, before the engine's own wait begins; null: nothing. */
  private static volatile Consumer<NodeHost<?>> beforeTheWait;

  /** The threads of the handlers that are about to wait; their next park is the engine's wait. */
  private static final Set<Thread> WAITING = ConcurrentHashMap.newKeySet();

  private static BlockingQueue<Message> seen(String node) {
    return SEEN.computeIfAbsent(node, k -> new LinkedBlockingQueue<>());
  }

  /** SOAR Bot as it is, on a host whose waits a test sees coming. */
  @NodeType(id = "soar-bot-cut", name = "SOAR Bot", category = "soar")
  public static class CutBot extends SoarBot {
    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
      return super.onMessage(in, watched(host));
    }
  }

  /** SOAR Integration Bot, the same. */
  @NodeType(id = "soar-integration-bot-cut", name = "SOAR Integration Bot", category = "soar")
  public static class CutIntegrationBot extends SoarIntegrationBot {
    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
      return super.onMessage(in, watched(host));
    }
  }

  @SuppressWarnings("unchecked")
  private static <C extends Record> NodeHost<C> watched(NodeHost<C> host) {
    return (NodeHost<C>)
          Proxy.newProxyInstance(
              StoppedWhileWaitingTest.class.getClassLoader(),
              new Class<?>[] {NodeHost.class},
              (proxy, method, args) -> {
                if (method.getName().equals("sleep")) {
                  Consumer<NodeHost<?>> first = beforeTheWait;
                  if (first != null) {
                    beforeTheWait = null;
                    first.accept(host);
                  }
                  WAITING.add(Thread.currentThread());
                }
                try {
                  return method.invoke(host, args);
                } catch (InvocationTargetException e) {
                  throw e.getCause();
                }
              });
  }

  @NodeType(id = "t-manual", name = "Manual")
  public static class Manual implements TriggerNode<Manual.Config>, Triggerable<Manual.Config> {
    public record Config(String note) {}

    @Override
    public void start(TriggerHost<Config> host) {}

    @Override
    public void trigger(TriggerHost<Config> host, JsonNode payload) {
      host.emit("out", host.newMessage(payload));
    }
  }

  @NodeType(id = "t-collect", name = "Collect", outputs = {})
  public static class Collect implements ProcessNode<Collect.Config> {
    public record Config(String note) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      seen(host.node().id()).add(in);
      return Outputs.none();
    }
  }

  /** A clock a test moves by hand. */
  private static final class HandClock extends Clock {
    private volatile Instant now = Instant.parse("2026-01-05T10:00:00Z");

    void pass(Duration d) {
      now = now.plus(d);
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }

  private final InMemoryConfigurationRepository configurations = new InMemoryConfigurationRepository();
  private final InMemoryInboxRepository inboxes = new InMemoryInboxRepository();
  private final InMemoryContextRepository contexts = new InMemoryContextRepository();
  private final HandClock clock = new HandClock();
  private FakeSoar soar;

  /** The conversation SOAR keeps: what was sent to the bot and what it said, by seq from 1. */
  private final List<ObjectNode> conversation = new CopyOnWriteArrayList<>();

  /** How the next send is answered instead of being stored and answered; null: as usual. */
  private volatile Supplier<Reply> nextSend;

  /** How the next read is answered; null: as usual. */
  private volatile Supplier<Reply> nextRead;
  private TestServices services;
  private Engine engine;

  @BeforeEach
  void up() throws Exception {
    SEEN.clear();
    WAITING.clear();
    beforeTheWait = null;
    nextSend = null;
    nextRead = null;
    soar = new FakeSoar();
    soar.on("POST", ".*/messages", s -> {
      Supplier<Reply> other = nextSend;
      nextSend = null;
      if (other != null) {
        return other.get();
      }
      ObjectNode sent = say("to-bot", s.body().path("text").asString());
      return Reply.ok("{\"seq\":" + sent.path("seq") + ",\"messageId\":\"m-1\",\"botState\":\"starting\",\"note\":\"The bot is being started\",\"timedOut\":true,\"replies\":[]}");
    });
    soar.on("GET", ".*/messages", this::read);
    usable = true;
    services = services();
    engine = server();
    services.putInto(engine);
  }

  @AfterEach
  void down() {
    // not close(): it would drain, and a message a test leaves waiting holds that up for a minute
    engine.shutdown(ShutdownMode.SOFT, Duration.ZERO);
    soar.close();
  }

  /** Says something in the conversation. */
  private ObjectNode say(String direction, String text) {
    ObjectNode m = FakeSoar.J.createObjectNode();
    m.put("seq", conversation.size() + 1).put("messageId", "m-" + conversation.size()).put("direction", direction);
    m.put("from", direction.equals("to-bot") ? "modcron" : "demo-bot").put("text", text);
    m.putArray("attachments");
    conversation.add(m);
    return m;
  }

  /** SOAR's read: it comes back at once, so the node pauses; the turn has ended once the bot spoke last. */
  private Reply read(FakeSoar.Seen s) {
    Supplier<Reply> other = nextRead;
    if (other != null) {
      nextRead = null;
      return other.get();
    }
    long after = Long.parseLong(s.params().getOrDefault("after", "0"));
    int limit = Integer.parseInt(s.params().getOrDefault("limit", "100"));
    ObjectNode a = FakeSoar.J.createObjectNode();
    ArrayNode list = a.putArray("messages");
    conversation.stream().filter(m -> m.path("seq").asLong() > after).limit(limit).forEach(list::add);
    a.put("lastSeq", list.isEmpty() ? after : list.get(list.size() - 1).path("seq").asLong());
    a.put("botState", "running").put("botBusy", false);
    a.put("turnEnded", !conversation.isEmpty() && conversation.getLast().path("direction").asString().equals("from-bot"));
    return Reply.ok(a.toString());
  }

  /** Whether the keys are there. */
  private volatile boolean usable;

  private TestServices services() {
    String base = soar.base();
    return new TestServices()
        .service("soar", new SoarService(base))
        .service("other", new SoarService(soar.base()))
        .service("integration", new SoarIntegrationService(base, usable ? "KEY-1" : null))
        .service("integration2", new SoarIntegrationService(base, "KEY-2"));
  }

  private Engine server() {
    Engine e =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(CutBot.class, CutIntegrationBot.class, Manual.class, Collect.class, SoarService.class, SoarIntegrationService.class)
            .configurationRepository(configurations)
            .inboxRepository(inboxes)
            .contextRepository(contexts)
            .serviceCredentials(services.credentials())
            .clock(clock)
            .secrets((namespace, name) -> usable && name.startsWith("key") ? "KEY-" + name : null)
            .build();
    e.start();
    return e;
  }

  private static Node node(String id, String type, String config) {
    return new Node(id, null, id, type, FakeSoar.J.readTree(config.replace('\'', '"')), null, null);
  }

  private static Connection wire(String from, String output, String to) {
    return new Connection(from + "-" + output, new Connection.From(from, output), new Connection.To(to));
  }

  private void deploy(String config) {
    deploy(config, 1, "err");
  }

  /** @param errorsTo the node the error output goes to: "err", or "p" for a loop that tries again */
  private void deploy(String config, int workers, String errorsTo) {
    EngineSettings settings =
        new EngineSettings(null, 1, null, null, null, workers, null, null, null, null);
    String namespace = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine
        .configure()
        .putFlow(
            new Flow(
                "f", namespace, "f", "",
                List.of(
                    node("m", "t-manual", "{}"),
                    new Node("p", null, "p", type, node("p", type, config).config(), settings, null),
                    node("got", "t-collect", "{}"),
                    node("err", "t-collect", "{}")),
                List.of(wire("m", "out", "p"), wire("p", "out", "got"), wire("p", "error", errorsTo)),
                List.of()));
    engine.configure().deploy("test");
  }

  private void send() {
    send("{\"text\":\"Where is order 17?\"}");
  }

  private void send(String payload) {
    String namespace = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.operate().trigger(namespace, "m", FakeSoar.J.readTree(payload), null, null);
  }

  /** Until a handler is in the engine's wait: a cut before it is another case. */
  private void awaitTheWait() throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < end) {
      if (WAITING.stream()
          .map(Thread::getState)
          .anyMatch(s -> s == Thread.State.WAITING || s == Thread.State.TIMED_WAITING)) {
        return;
      }
      Thread.sleep(5);
    }
    throw new AssertionError("The node never waited; error output: " + seen("err"));
  }

  private void stopAndStart() {
    engine.shutdown(ShutdownMode.SOFT, Duration.ZERO);
    engine = server();
  }

  private Map<String, JsonNode> kept() {
    return engine.operate().context(Context.Level.NODE, "p");
  }

  private static final String BOT = "{'service':'soar','callerKey':'key','operation':'ask','text':'{{payload.text}}','timeLimit':600}";

  private static final String INTEGRATION =
      "{'service':'integration','bot':'demo-bot','sender':'ada','text':'{{payload.text}}','waitSeconds':600}";

  /** The node type under test, and its settings. */
  private String type;

  private String config;

  private void use(String node) {
    boolean bot = node.equals("bot");
    type = bot ? "soar-bot-cut" : "soar-integration-bot-cut";
    config = bot ? BOT : INTEGRATION;
  }

  /** The number of messages the bot got. */
  private long got() {
    return conversation.stream().filter(m -> m.path("direction").asString().equals("to-bot")).count();
  }

  private int sends() {
    return soar.requests("POST", ".*/messages").size();
  }

  private static JsonNode firstReply(Message out) {
    return out.payload().path("replies").path(0).path("text");
  }

  private boolean nothingKept() {
    return kept().keySet().stream().noneMatch(k -> k.startsWith(SentMessage.KEY));
  }

  @ParameterizedTest
  @CsvSource({"bot,deploy", "bot,stop", "integration,deploy", "integration,stop"})
  void aCutWaitGoesOnAndTheBotGetsTheMessageOnce(String node, String cut) throws Exception {
    use(node);
    deploy(config);
    send();
    awaitTheWait();
    WAITING.clear();
    if (cut.equals("deploy")) {
      deploy(config.replace("600}", "599}"));
    } else {
      stopAndStart();
    }
    awaitTheWait(); // it waits again, now for the reply to the same message
    say("from-bot", "Order 17 left today");
    Message out = seen("got").poll(30, TimeUnit.SECONDS);
    assertThat(out).as("error output: " + seen("err")).isNotNull();
    assertThat(firstReply(out).asString()).isEqualTo("Order 17 left today");
    assertThat(out.payload().path("seq").asLong()).isEqualTo(1);
    assertThat(out.payload().path("messageId").asString()).isEqualTo("m-1");
    assertThat(out.payload().path("note").asString()).as("of SOAR's first answer").isEqualTo("The bot is being started");
    if (node.equals("bot")) {
      assertThat(out.payload().path("botState").asString()).isEqualTo("starting"); // the other node reads it anew
    }
    assertThat(sends()).as("sent once").isEqualTo(1);
    assertThat(nothingKept()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"bot", "integration"})
  void aReplyThatCameWhileTheServerWasDownIsReadAlsoAfterTheTimeLimit(String node) throws Exception {
    use(node);
    deploy(config);
    send();
    awaitTheWait();
    engine.shutdown(ShutdownMode.SOFT, Duration.ZERO);
    say("from-bot", "Order 17 left today");
    clock.pass(Duration.ofHours(1));
    engine = server();
    Message out = seen("got").poll(30, TimeUnit.SECONDS);
    assertThat(out).as("error output: " + seen("err")).isNotNull();
    assertThat(firstReply(out).asString()).isEqualTo("Order 17 left today");
    assertThat(out.payload().path("timedOut").asBoolean(true)).isFalse();
    assertThat(sends()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"bot", "integration"})
  void theTimeLimitCountsFromTheSend(String node) throws Exception {
    use(node);
    deploy(config);
    send();
    awaitTheWait();
    engine.shutdown(ShutdownMode.SOFT, Duration.ZERO);
    clock.pass(Duration.ofHours(1));
    engine = server();
    Message out = seen("got").poll(30, TimeUnit.SECONDS);
    assertThat(out).as("error output: " + seen("err")).isNotNull();
    assertThat(out.payload().path("timedOut").asBoolean()).isTrue();
    assertThat(sends()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"bot", "integration"})
  void aServiceThatCannotBeUsedAfterAStopDoesNotHideThatTheMessageWasSent(String node) throws Exception {
    use(node);
    deploy(config);
    send();
    awaitTheWait();
    usable = false;
    services = services();
    stopAndStart();
    Message err = seen("err").poll(30, TimeUnit.SECONDS);
    assertThat(err).as("sent on: " + seen("got")).isNotNull();
    assertThat(err.error().what()).startsWith("The message was sent to ").contains("(seq 1), but waiting for its reply failed: ");
    assertThat(sends()).isEqualTo(1);
    assertThat(nothingKept()).isTrue();
  }

  @Test
  void anotherKeyOrServiceIsNotReadForTheReplyAndNothingIsSentAgain() throws Exception {
    use("bot");
    for (String changed : List.of(BOT.replace("'key'", "'key2'"), BOT.replace("'service':'soar'", "'service':'other'"))) {
      deploy(BOT);
      int before = sends();
      send();
      awaitTheWait();
      WAITING.clear();
      deploy(changed);
      Message err = seen("err").poll(30, TimeUnit.SECONDS);
      assertThat(err).as("sent on: " + seen("got")).isNotNull();
      assertThat(err.error().what())
          .isEqualTo(
              "The message was sent to the bot (seq " + conversation.size() + ") before this node was stopped, and the"
                  + " node has another service or key now: the reply was not waited for, and the message was not sent"
                  + " again");
      assertThat(sends()).isEqualTo(before + 1);
    }
  }

  @Test
  void anotherIntegrationServiceIsNotReadForTheReplyAndNothingIsSentAgain() throws Exception {
    use("integration");
    deploy(INTEGRATION);
    send();
    awaitTheWait();
    deploy(INTEGRATION.replace("'integration'", "'integration2'"));
    Message err = seen("err").poll(30, TimeUnit.SECONDS);
    assertThat(err).as("sent on: " + seen("got")).isNotNull();
    assertThat(err.error().what()).startsWith("The message was sent to the bot (seq 1) before this node was stopped");
    assertThat(sends()).isEqualTo(1);
  }

  @Test
  void anotherBotOrSenderAfterTheStopStillReadsTheConversationTheMessageWasSentIn() throws Exception {
    use("integration");
    deploy(INTEGRATION);
    send();
    awaitTheWait();
    WAITING.clear();
    int before = soar.seen.size();
    deploy(INTEGRATION.replace("demo-bot", "another-bot").replace("'ada'", "'grace'"));
    awaitTheWait();
    say("from-bot", "yes");
    assertThat(firstReply(seen("got").poll(30, TimeUnit.SECONDS)).asString()).isEqualTo("yes");
    assertThat(soar.seen.subList(before, soar.seen.size()))
        .isNotEmpty()
        .allMatch(q -> q.path().contains("/bots/demo-bot/") && "ada".equals(q.params().get("sender")));
    assertThat(sends()).isEqualTo(1);
  }

  @Test
  void aWaitThatRunsIntoItsLimitWithoutAStopMakesNoFurtherRead() throws Exception {
    use("integration");
    deploy(INTEGRATION);
    send();
    awaitTheWait();
    int reads = soar.requests("GET", ".*/messages").size();
    clock.pass(Duration.ofHours(1));
    Message out = seen("got").poll(30, TimeUnit.SECONDS);
    assertThat(out).as("error output: " + seen("err")).isNotNull();
    assertThat(out.payload().path("timedOut").asBoolean()).isTrue();
    assertThat(soar.requests("GET", ".*/messages")).hasSize(reads);
  }

  @Test
  void aPreviewKeepsNothing() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(SoarIntegrationBot.class)
            .config(Map.of("service", "integration", "bot", "demo-bot", "sender", "ada", "text", "hello", "waitSeconds", 600))
            .service("integration", new SoarIntegrationService(soar.base(), "KEY-1"))
            .simulating(true)
            .start()) {
      h.send("{}");
      assertThat(h.next("out").payload().path("simulated").asBoolean()).isTrue();
      assertThat(h.context(Context.Level.NODE)).isEmpty();
    }
    nextRead = null;
    try (NodeHarness h =
        NodeHarness.of(SoarBot.class)
            .config(Map.of("service", "soar", "callerKey", "key", "operation", "ask", "text", "hello", "timeLimit", 4))
            .service("soar", new SoarService(soar.base()))
            .secret("key", "KEY-1")
            .simulating(true)
            .start()) {
      h.send("{}");
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (conversation.isEmpty() && System.nanoTime() < end) {
        Thread.sleep(5);
      }
      say("from-bot", "yes");
      h.next("out");
      assertThat(h.context(Context.Level.NODE).keySet()).noneMatch(k -> k.startsWith(SentMessage.KEY));
    }
  }

  @Test
  void whatAPreviewSaysItSentIsNotWrittenToTheContext() {
    TestHost<SoarService> host = new TestHost<>(new SoarService(soar.base()));
    NodeHost<?> preview =
        (NodeHost<?>)
            Proxy.newProxyInstance(
                StoppedWhileWaitingTest.class.getClassLoader(),
                new Class<?>[] {NodeHost.class},
                (proxy, method, args) ->
                    method.getName().equals("simulating") ? (Object) true : method.invoke(host, args));
    Message in = TestMessage.of("{}");
    SentMessage sent = new SentMessage("soar:key", 1, 0, FakeSoar.J.createObjectNode(), host.now());
    sent.keep(preview, in);
    assertThat(SentMessage.of(host, in)).isNull();
    sent.keep(host, in);
    assertThat(SentMessage.of(host, in)).as("outside a preview it is").isNotNull();
  }

  @Test
  void anotherOperationAfterTheStopStillEndsTheWait() throws Exception {
    use("bot");
    deploy(BOT);
    send();
    awaitTheWait();
    WAITING.clear();
    deploy(BOT.replace("'ask'", "'send'"));
    awaitTheWait();
    say("from-bot", "yes");
    assertThat(firstReply(seen("got").poll(30, TimeUnit.SECONDS)).asString()).isEqualTo("yes");
    assertThat(sends()).isEqualTo(1);
  }

  @ParameterizedTest
  @CsvSource({"ask,502", "send,502", "ask,dropped", "send,dropped"})
  void aStopInTheLookForAMessageWhoseAnswerWasLostDoesNotSendItAgain(String operation, String lost) throws Exception {
    use("bot");
    say("to-bot", "Where is order 17?"); // the same words from before: not to be taken for ours
    nextSend = () -> {
      say("to-bot", "Where is order 17?"); // stored, but the answer is a gateway's
      nextRead = () -> new Reply(429, new byte[0], Map.of("Retry-After", "50"));
      return lost.equals("502") ? Reply.empty(502) : Reply.drop();
    };
    deploy(BOT.replace("'ask'", "'" + operation + "'"));
    send();
    awaitTheWait();
    WAITING.clear();
    stopAndStart();
    if (operation.equals("ask")) {
      awaitTheWait();
      say("from-bot", "yes");
    }
    Message out = seen("got").poll(30, TimeUnit.SECONDS);
    assertThat(out).as("error output: " + seen("err")).isNotNull();
    assertThat(out.payload().path("seq").asLong()).isEqualTo(2);
    assertThat(sends()).isEqualTo(1);
    assertThat(got()).as("the one from before, and ours").isEqualTo(2);
    assertThat(nothingKept()).isTrue();
  }

  @Test
  void aMessageSoarDidNotStoreIsSentAfterAStopInTheLook() throws Exception {
    use("bot");
    nextSend = () -> {
      nextRead = () -> new Reply(429, new byte[0], Map.of("Retry-After", "50"));
      return Reply.empty(502);
    };
    deploy(BOT.replace("'ask'", "'send'"));
    send();
    awaitTheWait();
    stopAndStart();
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).as("error output: " + seen("err")).isNotNull();
    assertThat(got()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"bot", "integration"})
  void aCrashInTheWaitThatTheEngineRetriesSendsNothingAgain(String node) throws Exception {
    use(node);
    beforeTheWait =
        host -> {
          throw new IllegalStateException("a crash in the wait");
        };
    deploy(config);
    send();
    awaitTheWait();
    assertThat(beforeTheWait).as("the crash happened").isNull();
    say("from-bot", "yes");
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).as("error output: " + seen("err")).isNotNull();
    assertThat(sends()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"bot", "integration"})
  void aMessageALoopSendsBackAfterAResetIsSentAgain(String node) throws Exception {
    // a reset leaves what was sent kept; the loop's delivery has a new id, so it is not taken for the cut one
    use(node);
    deploy(config, 1, "p");
    send();
    awaitTheWait();
    WAITING.clear();
    engine.operate().perform("test", "p", "reset", null);
    awaitTheWait();
    say("from-bot", "yes");
    Message out = seen("got").poll(30, TimeUnit.SECONDS);
    assertThat(out).isNotNull();
    assertThat(out.payload().path("seq").asLong()).as("the wait is for the second message").isEqualTo(2);
    assertThat(sends()).as("one more, as the loop asked").isEqualTo(2);
  }

  @ParameterizedTest
  @ValueSource(strings = {"bot", "integration"})
  void aWaitThatFailsSaysThatTheMessageWasSentAndLeavesNothingKept(String node) throws Exception {
    use(node);
    deploy(config);
    send();
    awaitTheWait();
    nextRead = () -> Reply.error(403, "not allowed any more");
    Message err = seen("err").poll(30, TimeUnit.SECONDS);
    assertThat(err).as("sent on: " + seen("got")).isNotNull();
    assertThat(err.error().what()).startsWith("The message was sent to ").contains("(seq 1), but waiting for its reply failed: ");
    assertThat(nothingKept()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"bot", "integration"})
  void whatWasSentIsStillKnownAfterALongStopAndLetGoOnceItsMessageCannotComeBack(String node) throws Exception {
    use(node);
    deploy(config);
    send();
    awaitTheWait();
    WAITING.clear();
    clock.pass(SentMessage.KEPT.plusDays(1));
    stopAndStart();
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).as("error output: " + seen("err")).isNotNull();
    assertThat(sends()).isEqualTo(1);
    send();
    awaitTheWait();
    WAITING.clear();
    engine.operate().perform("test", "p", "reset", null); // this one leaves by the error output, kept
    assertThat(seen("err").poll(30, TimeUnit.SECONDS)).isNotNull();
    assertThat(nothingKept()).isFalse();
    clock.pass(SentMessage.KEPT.plusDays(1));
    send();
    awaitTheWait();
    say("from-bot", "yes");
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).isNotNull();
    assertThat(nothingKept()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"bot", "integration"})
  void whatWasSentIsStillKeptAfterSixDaysWhenAnotherMessageIsSent(String node) throws Exception {
    use(node);
    deploy(config);
    send();
    awaitTheWait();
    WAITING.clear();
    engine.operate().perform("test", "p", "reset", null); // it leaves by the error output; what was sent stays kept
    assertThat(seen("err").poll(30, TimeUnit.SECONDS)).isNotNull();
    clock.pass(Duration.ofDays(6)); // a time of its own, not counted from the constant
    send();
    awaitTheWait();
    assertThat(kept().keySet().stream().filter(k -> k.startsWith(SentMessage.KEY))).hasSize(2);
  }

  @Test
  void aTimeLimitThatIsOverWhenTheSendAnswersIsNotFollowedByARead() throws Exception {
    use("integration");
    nextSend = () -> {
      long seq = say("to-bot", "Where is order 17?").path("seq").asLong();
      clock.pass(Duration.ofHours(1));
      return Reply.ok("{\"seq\":" + seq + ",\"messageId\":\"m-1\",\"botState\":\"running\",\"timedOut\":true,\"replies\":[]}");
    };
    deploy(config);
    send();
    Message out = seen("got").poll(30, TimeUnit.SECONDS);
    assertThat(out).as("error output: " + seen("err")).isNotNull();
    assertThat(out.payload().path("timedOut").asBoolean()).isTrue();
    assertThat(soar.requests("GET", ".*/messages")).isEmpty();
  }

  @Test
  void aFullContextIsSaidAndTheReplyIsWaitedForAllTheSame() {
    AtomicInteger reads = new AtomicInteger();
    Supplier<Reply> answers = () -> {
      if (reads.incrementAndGet() == 1) {
        say("from-bot", "yes");
      }
      return Reply.ok("{\"messages\":[" + conversation.getLast() + "],\"lastSeq\":2,\"turnEnded\":true,\"botState\":\"running\"}");
    };
    nextRead = answers;
    try (NodeHarness h =
        NodeHarness.of(SoarIntegrationBot.class)
            .config(Map.of("service", "integration", "bot", "demo-bot", "sender", "ada", "text", "{{payload.text}}", "waitSeconds", 600))
            .service("integration", new SoarIntegrationService(soar.base(), "KEY-1"))
            .contextBytes(1)
            .start()) {
      h.send("{\"text\":\"Where is order 17?\"}");
      assertThat(firstReply(h.next("out")).asString()).isEqualTo("yes");
      assertThat(h.log()).anyMatch(l -> l.contains("could not be remembered") && l.contains("(seq 1)"));
    }
  }
}
