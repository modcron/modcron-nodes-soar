package com.modcron.nodes.soar;

import com.modcron.engine.Engine;
import com.modcron.engine.EngineBuilder;
import com.modcron.engine.HeapShares;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Attachment;
import com.modcron.node.Field;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.testing.TestServices;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The kit's {@code SmallServer} (a real engine with working memory sized as a server sizes it for
 * this JVM's heap), with the server's secrets as well: the SOAR nodes name their webhook secret and
 * caller key as secrets, which the kit's small server does not have. Run it in a JVM of its own with
 * {@code SmallHeap}. Everything the nodes send to the sink is noted (payload and attachment sizes)
 * and let go.
 */
final class SmallServerWithSecrets implements AutoCloseable {
  /** What reached the sink: the payload and the size of each attachment, by name. */
  record Arrived(JsonNode payload, Map<String, Long> attachments) {}

  /** Notes what it gets and keeps nothing else. */
  @NodeType(id = "soar-small-server-sink", name = "Sink", category = "general")
  public static final class Sink implements ProcessNode<Sink.Config> {
    public record Config(@Field String note) {}

    static final List<Arrived> ARRIVED = new CopyOnWriteArrayList<>();

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      Map<String, Long> sizes = new LinkedHashMap<>();
      for (Map.Entry<String, Attachment> a : in.attachments().entrySet()) {
        sizes.put(a.getKey(), a.getValue().size());
      }
      ARRIVED.add(new Arrived(in.payload(), Map.copyOf(sizes)));
      return Outputs.none();
    }
  }

  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final String SINK = "sink";
  private final Engine engine;
  private final long workBytes;
  private final Map<String, String> secrets = new ConcurrentHashMap<>();
  private final List<Node> nodes = new ArrayList<>();
  private final List<Connection> wires = new ArrayList<>();
  private final TestServices services = new TestServices();

  SmallServerWithSecrets(Class<?>... nodeTypes) {
    HeapShares shares =
        HeapShares.of(
            Runtime.getRuntime().maxMemory(),
            HeapShares.askedHeap(),
            nodeTypes.length + 1,
            0,
            0,
            false,
            Map.of());
    workBytes = shares.workBytes(null);
    EngineBuilder builder = shares.applyTo(Engine.builder(), null);
    List<Class<?>> types = new ArrayList<>(List.of(nodeTypes));
    types.add(Sink.class);
    Sink.ARRIVED.clear();
    engine =
        builder
            .classPathNodeTypes(false)
            .nodeTypes(types.toArray(Class<?>[]::new))
            .serviceCredentials(services.credentials())
            .secrets((namespace, name) -> secrets.get(name))
            .build();
    engine.start();
    nodes.add(flowNode(SINK, "soar-small-server-sink", Map.of()));
  }

  long workBytes() {
    return workBytes;
  }

  SmallServerWithSecrets secret(String name, String value) {
    secrets.put(name, value);
    return this;
  }

  SmallServerWithSecrets service(String name, Record service) {
    services.service(name, service);
    return this;
  }

  SmallServerWithSecrets node(String id, String type, Map<String, ?> config) {
    nodes.add(flowNode(id, type, config));
    return this;
  }

  SmallServerWithSecrets wire(String from, String output, String to) {
    wires.add(
        new Connection(
            from + "-" + output + "-" + to,
            new Connection.From(from, output),
            new Connection.To(to)));
    return this;
  }

  SmallServerWithSecrets toSink(String from, String output) {
    return wire(from, output, SINK);
  }

  void deploy() {
    services.putInto(engine);
    engine
        .configure()
        .putFlow(new Flow("soar-small", "default", "soar-small", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
  }

  List<Arrived> arrived() {
    return List.copyOf(Sink.ARRIVED);
  }

  boolean awaitArrived(int count, Duration limit) throws InterruptedException {
    long end = System.nanoTime() + limit.toNanos();
    while (Sink.ARRIVED.size() < count) {
      if (System.nanoTime() > end) {
        return false;
      }
      Thread.sleep(50);
    }
    return true;
  }

  private static Node flowNode(String id, String type, Map<String, ?> config) {
    return new Node(id, null, id, type, JSON.valueToTree(config), null, null);
  }

  @Override
  public void close() {
    engine.close();
  }
}
