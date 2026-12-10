// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The plugin's calls leave by the server's outbound path: through its proxy and trusting the
 * certificates it is given, as the host's HTTP client builder sets them.
 */
class OutboundPathTest {
  @BeforeEach
  void fresh() {
    Http.reset(); // the client is made from the first host's builder: start afresh for this one
  }

  @AfterEach
  void restore() {
    Http.reset();
  }

  private static String get(String base, java.util.function.Consumer<TestHost<?>> setup) throws Exception {
    var host = new TestHost<>(SoarBotReadingTest.config("read", null, null));
    host.services.put("svc", new SoarService(base));
    setup.accept(host);
    var client = SoarClients.of(host, "svc");
    return new String(
        client.raw("GET", "/api/ping", java.util.Map.of(), null, null, null).body(),
        StandardCharsets.UTF_8);
  }

  @Test
  void aCallGoesThroughTheServersProxy() throws Exception {
    List<String> seen = new CopyOnWriteArrayList<>();
    HttpServer proxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    proxy.createContext(
        "/",
        ex -> {
          seen.add(ex.getRequestMethod() + " " + ex.getRequestURI());
          ex.getRequestBody().readAllBytes();
          byte[] body = "{\"id\":\"via-proxy\"}".getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, body.length);
          ex.getResponseBody().write(body);
          ex.close();
        });
    proxy.start();
    try {
      var viaProxy = ProxySelector.of(new InetSocketAddress("127.0.0.1", proxy.getAddress().getPort()));
      // a name nothing resolves: only the proxy can answer
      assertThat(get("http://graph.invalid", h -> h.proxy = viaProxy)).contains("via-proxy");
      assertThat(seen).singleElement().asString().contains("graph.invalid").contains("/api/ping");
    } finally {
      proxy.stop(0);
    }
  }

  @Test
  void aServerWithACertificateTheServerWasGivenIsTrusted() throws Exception {
    Path dir = Files.createTempDirectory("outbound");
    Path p12 = dir.resolve("k.p12");
    Process keytool =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                "-genkeypair", "-alias", "s", "-keyalg", "RSA", "-keysize", "2048",
                "-dname", "CN=localhost", "-ext", "san=dns:localhost,ip:127.0.0.1", "-validity", "2",
                "-storetype", "PKCS12", "-keystore", p12.toString(),
                "-storepass", "changeit", "-keypass", "changeit")
            .redirectErrorStream(true)
            .start();
    keytool.getInputStream().readAllBytes();
    assertThat(keytool.waitFor()).isZero();
    KeyStore store = KeyStore.getInstance("PKCS12");
    try (InputStream in = Files.newInputStream(p12)) {
      store.load(in, "changeit".toCharArray());
    }
    KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keys.init(store, "changeit".toCharArray());
    SSLContext serverSide = SSLContext.getInstance("TLS");
    serverSide.init(keys.getKeyManagers(), null, null);
    TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trust.init(store); // the extra certificate: this one authority only
    SSLContext clientSide = SSLContext.getInstance("TLS");
    clientSide.init(null, trust.getTrustManagers(), null);

    HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setHttpsConfigurator(new HttpsConfigurator(serverSide));
    server.createContext(
        "/",
        ex -> {
          ex.getRequestBody().readAllBytes();
          byte[] body = "{\"id\":\"tls-ok\"}".getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(200, body.length);
          ex.getResponseBody().write(body);
          ex.close();
        });
    server.start();
    try {
      assertThat(get("https://localhost:" + server.getAddress().getPort(), h -> h.trusted = clientSide)).contains("tls-ok");
    } finally {
      server.stop(0);
    }
  }
}
