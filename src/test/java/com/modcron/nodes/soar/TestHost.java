package com.modcron.nodes.soar;

import com.modcron.node.Context;
import com.modcron.node.HttpHandler;
import com.modcron.node.HttpReply;
import com.modcron.node.HttpSource;
import com.modcron.node.Logger;
import com.modcron.node.Message;
import com.modcron.node.NodeControl;
import com.modcron.node.NodeError;
import com.modcron.node.NodeInfo;
import com.modcron.node.OutputInfo;
import com.modcron.node.PendingReply;
import com.modcron.node.Registration;
import com.modcron.node.ScheduleSource;
import com.modcron.node.ScheduledRun;
import com.modcron.node.TriggerHost;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;

/** A fake engine handle for tests: records what the node did. */
class TestHost<C extends Record> implements TriggerHost<C> {
  final C config;
  final List<String> logLines = new java.util.concurrent.CopyOnWriteArrayList<>();
  final List<Object[]> emitted = new java.util.concurrent.CopyOnWriteArrayList<>();
  final List<HttpReply> replies = new ArrayList<>();
  final Map<String, String> secrets = new LinkedHashMap<>();
  final Map<Context.Level, Map<String, JsonNode>> contexts =
      new java.util.EnumMap<>(Context.Level.class);
  boolean disabled;

  /** What the server's outbound proxy and trusted certificates would be, as the engine sets them. */
  java.net.ProxySelector proxy;

  javax.net.ssl.SSLContext trusted;

  @Override
  public java.net.http.HttpClient.Builder httpClient() {
    var b = java.net.http.HttpClient.newBuilder();
    if (proxy != null) b.proxy(proxy);
    if (trusted != null) b.sslContext(trusted);
    return b;
  }

  /** When set, every emit throws it (e.g. an Overloaded: the flow has no room). */
  RuntimeException emitRefusal;

  /**
   * What {@code now()} reads, as the engine's clock would: real time unless a test sets it (for
   * example {@code Clock.fixed}) or moves it with {@link #advance}.
   */
  java.time.Clock clock = java.time.Clock.systemUTC();

  // Captured registrations.
  String listenMethod;
  String listenPath;
  HttpHandler httpHandler;
  boolean registrationClosed;
  Duration every;
  String cronExpression;
  ZoneId cronZone;
  Consumer<ScheduledRun> tick;
  java.time.Instant lastRun;

  TestHost(C config) {
    this.config = config;
  }

  public C config() {
    return config;
  }

  @Override
  public java.time.Instant now() {
    return clock.instant();
  }

  /** Fixes the clock at {@code now() + by}. */
  void advance(Duration by) {
    clock = java.time.Clock.fixed(clock.instant().plus(by), java.time.ZoneOffset.UTC);
  }

  /** The node and flow this host runs. */
  volatile NodeInfo info = new NodeInfo("n1", "Test node", "test", "f1", "Flow", "ns1", "Namespace");

  public NodeInfo node() {
    return info;
  }

  /** Every status line the node set (null clears it). */
  final List<String> statusTexts = new java.util.concurrent.CopyOnWriteArrayList<>();

  // No @Override: the declared Node API has no statusText, and the tests compile against it too.
  public void statusText(String words) {
    statusTexts.add(words == null ? "(cleared)" : words);
  }

  public Logger log() {
    return new Logger() {
      public void debug(String m) {
        logLines.add("debug: " + m);
      }

      public void info(String m) {
        logLines.add("info: " + m);
      }

      public void warn(String m) {
        logLines.add("warn: " + m);
      }

      public void error(String m, Throwable t) {
        logLines.add("error: " + m);
      }
    };
  }

  public Context context(Context.Level level) {
    Map<String, JsonNode> map;
    synchronized (contexts) {
      map =
          contexts.computeIfAbsent(
              level, l -> java.util.Collections.synchronizedMap(new LinkedHashMap<>()));
    }
    return new Context() {
      public JsonNode get(String key) {
        return map.get(key);
      }

      public void set(String key, JsonNode value) {
        Thread only = changesOnlyFrom;
        if (only != null && Thread.currentThread() != only) {
          // as the engine refuses a change from a stopped listener, except from its own stop
          throw new com.modcron.node.TriggerDisabled("this listener was stopped");
        }
        map.put(key, value);
      }

      public void delete(String key) {
        map.remove(key);
      }

      public JsonNode update(String key, UnaryOperator<JsonNode> change) {
        JsonNode n = change.apply(map.get(key));
        map.put(key, n);
        return n;
      }

      public Set<String> keys() {
        return new LinkedHashSet<>(map.keySet());
      }
    };
  }

  final Map<String, String> variables = new LinkedHashMap<>();
  final Map<String, Record> services = java.util.Collections.synchronizedMap(new LinkedHashMap<>());

  /**
   * Tests only: a reservation of working memory larger than this is refused, waited for or not,
   * as by a server with no room for it; smaller ones, and growing a lease, are given (uncounted).
   */
  static volatile long refuseReservationsOver = Long.MAX_VALUE;

  @Override
  public com.modcron.node.NodeMemory memory() {
    return new com.modcron.node.NodeMemory() {
      @Override
      public com.modcron.node.MemoryLease reserve(long bytes) {
        if (bytes > refuseReservationsOver) {
          throw new com.modcron.node.Overloaded(
              "No working memory for " + bytes + " bytes now (the test's limit)");
        }
        return com.modcron.node.NodeMemory.UNCOUNTED.reserve(bytes);
      }

      @Override
      public com.modcron.node.MemoryLease reserve(long bytes, Duration wait) {
        return reserve(bytes);
      }
    };
  }

  @SuppressWarnings("unchecked")
  public <S extends Record> S service(String name, Class<S> type) throws NodeError {
    Record r = services.get(name);
    if (r == null) {
      throw new NodeError("There is no service named " + name);
    }
    if (!type.isInstance(r)) {
      throw new NodeError("The service " + name + " is of another type");
    }
    return (S) r;
  }

  public String variable(String name) {
    return variables.get(name);
  }

  public String secret(String name) {
    return secrets.get(name);
  }

  public List<OutputInfo> outputs() {
    return List.of();
  }

  public void reply(Message message, HttpReply reply) throws NodeError {
    PendingReply handle = ((TestMessage) message).replyHandle();
    if (handle == null) {
      throw new NodeError("This message has no HTTP request to answer");
    }
    if (!handle.send(reply)) {
      throw new NodeError("Already answered");
    }
  }

  public NodeControl control() {
    throw new IllegalStateException();
  }

  public JsonNodeFactory json() {
    return JsonNodeFactory.instance;
  }

  public Message newMessage(JsonNode payload) {
    return new TestMessage(payload, Set.of(), 5, List.of(), null);
  }

  /** Not null: every emit is refused with these words, as the engine does when the flow has no room. */
  volatile String noRoom;

  /** Not null: runs just before an emit is refused (e.g. a stop, as when the stop ended the wait). */
  volatile Runnable beforeRefusal;

  /** Not null: the next emit throws it, once (an Error the node did not expect). */
  final java.util.concurrent.atomic.AtomicReference<Error> nextEmitError =
      new java.util.concurrent.atomic.AtomicReference<>();

  public void emit(String output, Message message) {
    Error once = nextEmitError.getAndSet(null);
    if (once != null) {
      throw once;
    }
    if (disabled) {
      throw new com.modcron.node.TriggerDisabled("disabled");
    }
    if (noRoom != null) {
      Runnable before = beforeRefusal;
      if (before != null) {
        before.run();
      }
      throw new com.modcron.node.Overloaded(noRoom);
    }
    if (emitRefusal != null) {
      throw emitRefusal;
    }
    emitted.add(new Object[] {output, message});
    Runnable after = afterEmit;
    if (after != null) {
      after.run();
    }
  }

  /** When set, context changes from any other thread are refused (a listener being stopped). */
  volatile Thread changesOnlyFrom;

  /** Run after each emit that was taken, on the emitting thread. */
  volatile Runnable afterEmit;

  /** The listener name {@code http(name)} was asked for, null for the default. */
  String listenerName;

  public HttpSource http(String name) {
    listenerName = name;
    return http();
  }

  public HttpSource http() {
    return (method, path, handler) -> {
      listenMethod = method;
      listenPath = path;
      httpHandler = handler;
      return () -> registrationClosed = true;
    };
  }

  public ScheduleSource schedule() {
    return new ScheduleSource() {
      public Registration every(Duration interval, Consumer<ScheduledRun> t) {
        TestHost.this.every = interval;
        tick = t;
        return () -> registrationClosed = true;
      }

      /**
       * As the engine at a server start: a tick due at once (the last run one interval ago or
       * more) runs once at once, on a thread of its own as a server runs each tick.
       */
      public Registration every(
          Duration interval, java.time.Instant lastRun, Consumer<ScheduledRun> t) {
        Registration r = every(interval, t);
        TestHost.this.lastRun = lastRun;
        java.time.Instant now = now();
        if (lastRun != null && !lastRun.plus(interval).isAfter(now)) {
          ScheduledRun run = new ScheduledRun(lastRun.plus(interval), now);
          Thread.ofVirtual().name("test-tick").start(() -> t.accept(run));
        }
        return r;
      }

      public Registration cron(String expression, ZoneId zone, Consumer<ScheduledRun> t) {
        cronExpression = expression;
        cronZone = zone;
        tick = t;
        return () -> registrationClosed = true;
      }
    };
  }

  /** Messages waiting in the inbox, for {@code awaitNext}. */
  final java.util.ArrayDeque<Message> inbox = new java.util.ArrayDeque<>();

  /** The limits {@code awaitNext} was called with ({@code null} = no limit). */
  final List<Duration> awaits = new java.util.concurrent.CopyOnWriteArrayList<>();

  /** The times {@code sleep} was asked to wait. */
  final List<Duration> sleeps = new java.util.concurrent.CopyOnWriteArrayList<>();

  @Override
  public Message awaitNext(Duration limit) {
    awaits.add(limit);
    return inbox.pollFirst();
  }

  @Override
  public Message awaitNext() {
    awaits.add(null);
    return inbox.pollFirst();
  }

  @Override
  public void sleep(Duration time) {
    sleeps.add(time);
  }

  /** When true, {@code fail} records the cause instead of throwing. */
  boolean recordFailures;

  final List<Throwable> failures = new java.util.concurrent.CopyOnWriteArrayList<>();

  public void fail(Throwable cause) {
    if (recordFailures) {
      failures.add(cause);
      return;
    }
    throw new AssertionError(cause);
  }

  /** A pending reply that records its first answer. */
  static class Reply implements PendingReply {
    HttpReply answer;

    public boolean send(HttpReply r) {
      if (answer != null) return false;
      answer = r;
      return true;
    }

    public boolean isOpen() {
      return answer == null;
    }
  }

  /** A draft view with fixed answers. */
  static com.modcron.node.DraftView draft(boolean up, boolean down, Set<String> secrets) {
    return draft(up, down, secrets, List.of());
  }

  static com.modcron.node.DraftView draft(
      boolean up, boolean down, Set<String> secrets, List<JsonNode> others) {
    return new com.modcron.node.DraftView() {
      public List<JsonNode> otherConfigs(String t) {
        return others;
      }

      public boolean reachableDownstream(String t) {
        return down;
      }

      public boolean reachableUpstream(String t) {
        return up;
      }

      public boolean secretExists(String n) {
        return secrets.contains(n);
      }

      public boolean variableExists(String n) {
        return false;
      }

      public boolean outputWired(String o) {
        return true;
      }
    };
  }

  /** Every alarm text raised, in order. */
  final List<String> alarms = new java.util.concurrent.CopyOnWriteArrayList<>();

  /** How often the alarm was cleared. */
  final java.util.concurrent.atomic.AtomicInteger alarmsCleared =
      new java.util.concurrent.atomic.AtomicInteger();

  /** The alarm now raised, or null. */
  volatile String alarm;

  @Override
  public void alarm(String text) {
    if (text == null || text.isBlank()) {
      throw new IllegalArgumentException("An alarm needs a text");
    }
    alarms.add(text);
    alarm = text;
  }

  @Override
  public void clearAlarm() {
    alarmsCleared.incrementAndGet();
    alarm = null;
  }
}
