package com.modcron.nodes.soar;

import java.net.http.HttpClient;

/** The client the tests use: the JDK's defaults, no host (the plugin's own code always gets the host's). */
final class TestHttp {

  private TestHttp() {}

  static HttpClient plain() {
    return Http.of(HttpClient.newBuilder());
  }
}
