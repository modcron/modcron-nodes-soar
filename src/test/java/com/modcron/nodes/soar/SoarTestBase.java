package com.modcron.nodes.soar;

import com.modcron.node.Message;
import com.modcron.node.ProcessNode;
import com.modcron.nodes.soar.FakeSoar.Reply;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import tools.jackson.databind.JsonNode;

/** A fake SOAR server on a local port for each test, and helpers to run a node against it. */
abstract class SoarTestBase {
  FakeSoar soar;

  @BeforeEach
  void startFake() throws Exception {
    soar = new FakeSoar();
    SoarClients.sleeper = millis -> {};
    SoarPoller.immediate = false;
  }

  @AfterEach
  void stopFake() {
    soar.close();
    SoarClients.sleeper = null;
    SoarPoller.immediate = true;
  }

  <C extends Record> TestHost<C> host(C c) {
    var h = new TestHost<>(c);
    h.secrets.put("key", "KEY-123");
    h.services.put("soar", new SoarService(soar.base()));
    h.recordFailures = true;

    return h;
  }

  /** Runs a processing node on a message and returns the first emitted message. */
  <C extends Record> Message run(ProcessNode<C> node, C config, Message in) throws Exception {
    return node.onMessage(in, host(config)).emissions().getFirst().message();
  }

  <C extends Record> JsonNode result(ProcessNode<C> node, C config, String payload)
      throws Exception {
    return run(node, config, TestMessage.of(payload)).payload();
  }

  static Reply ok(String json) {
    return Reply.ok(json);
  }
}
