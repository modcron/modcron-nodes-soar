package com.modcron.nodes.soar;

import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import java.time.Duration;

/**
 * Makes the {@link SoarClient} of a node from its service field, and reads the secrets a node
 * names. The service (type {@code soar}) holds the address of the SOAR server only.
 */
final class SoarClients {
  private SoarClients() {}

  /**
   * Tests only: when set, every client waits between tries with this instead (so tests need not
   * wait). Null in production.
   */
  static volatile SoarClient.Sleeper sleeper;

  /**
   * The client of a processing node, for use inside {@code onMessage}: it waits between tries with
   * {@code host.sleep}, which does not count towards the time limit per message and which the
   * engine ends on a reset, deploy or stop.
   */
  static SoarClient of(NodeHost<?> host, String service) throws NodeError {
    return of(host, service, Duration.ofSeconds(60));
  }

  /**
   * The client of a trigger, which has no {@code host.sleep}: it waits between tries with {@code
   * wait}, which the trigger's stop ends, never a plain sleep a stop cannot end.
   */
  static SoarClient of(NodeHost<?> host, String service, SoarClient.Sleeper wait) throws NodeError {
    return of(host, service, Duration.ofSeconds(60), wait);
  }

  /** As above, with the time one call may take (SOAR Bot's waiting POST needs more than 60 s). */
  static SoarClient of(NodeHost<?> host, String service, Duration timeout) throws NodeError {
    return of(host, service, timeout, millis -> host.sleep(Duration.ofMillis(millis)));
  }

  private static SoarClient of(
      NodeHost<?> host, String service, Duration timeout, SoarClient.Sleeper wait)
      throws NodeError {
    if (service == null || service.isBlank()) {
      throw new NodeError("No service is chosen");
    }
    SoarService svc = host.service(service.strip(), SoarService.class);
    if (svc == null || svc.url() == null || svc.url().isBlank()) {
      throw new NodeError("The service " + service.strip() + " has no server address");
    }
    String url = svc.url();
    return new SoarClient(Http.of(host.httpClient()), url.strip(), timeout, 5, sleeper != null ? sleeper : wait);
  }

  /** The SOAR address and the secret a node signs in with, to tell whether either changed. */
  static String credentials(NodeHost<?> host, String service, String name, String what)
      throws NodeError {
    if (service == null || service.isBlank()) {
      throw new NodeError("No service is chosen");
    }
    SoarService svc = host.service(service.strip(), SoarService.class);
    if (svc == null || svc.url() == null) {
      throw new NodeError("The service " + service.strip() + " has no server address");
    }
    return svc.url().strip() + "\n" + secret(host, name, what);
  }

  /** The value of the secret a field names. Its value is never put in a message. */
  static String secret(NodeHost<?> host, String name, String what) throws NodeError {
    if (name == null || name.isBlank()) {
      throw new NodeError("No secret is chosen for the " + what);
    }
    String value = host.secret(name.strip());
    if (value == null || value.isBlank()) {
      throw new NodeError("There is no secret named " + name.strip() + " (the " + what + ")");
    }
    return value.strip();
  }
}
