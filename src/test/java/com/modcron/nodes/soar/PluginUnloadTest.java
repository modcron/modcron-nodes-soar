package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.lang.ref.WeakReference;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Replacing the plugin on a running server must free the old plugin's class loader
 *. The loader is built as the
 * server builds one: the plugin's own classes and libraries first, the Node API, Jackson and the
 * JDK from the host. Each round uses the client (with its shared HttpClient on virtual threads) and
 * runs SOAR Datatable In as a trigger: start (its poll at once on its own virtual thread), a
 * scheduled tick, stop. After five rounds and a few collections no old loader may be reachable.
 */
class PluginUnloadTest {

  static final class PluginLoader extends URLClassLoader {
    private static final List<String> HOST =
        List.of(
            "java.",
            "javax.",
            "jdk.",
            "sun.",
            "com.sun.",
            "com.modcron.node.",
            "com.modcron.testing.",
            "com.modcron.engine.",
            "tools.jackson.",
            "com.fasterxml.",
            "org.slf4j.",
            "org.junit.",
            "org.assertj.",
            "org.opentest4j.");

    PluginLoader(URL[] urls) {
      super(urls, PluginUnloadTest.class.getClassLoader());
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      if (HOST.stream().anyMatch(name::startsWith)) {
        return super.loadClass(name, resolve);
      }
      synchronized (getClassLoadingLock(name)) {
        Class<?> c = findLoadedClass(name);
        if (c == null) {
          try {
            c = findClass(name);
          } catch (ClassNotFoundException e) {
            return super.loadClass(name, resolve);
          }
        }
        if (resolve) {
          resolveClass(c);
        }
        return c;
      }
    }
  }

  static URL[] pluginClasspath() throws Exception {
    List<URL> urls = new ArrayList<>();
    for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
      if (entry.endsWith("test-classes") || entry.endsWith("test-classes/")) {
        continue;
      }
      urls.add(new File(entry).toURI().toURL());
    }
    return urls.toArray(new URL[0]);
  }

  static void useTheClient(ClassLoader cl, String base) throws Exception {
    Class<?> client = cl.loadClass("com.modcron.nodes.soar.SoarClient");
    Class<?> sleeper = cl.loadClass("com.modcron.nodes.soar.SoarClient$Sleeper");
    Object noSleep = Proxy.newProxyInstance(cl, new Class<?>[] {sleeper}, (p, m, a) -> null);
    // a client without a host, made through the plugin loader's own Http (the tests' TestHttp is not
    // in this loader)
    var of = cl.loadClass("com.modcron.nodes.soar.Http").getDeclaredMethod("of", java.net.http.HttpClient.Builder.class);
    of.setAccessible(true);
    Object http = of.invoke(null, java.net.http.HttpClient.newBuilder());
    var constructor =
        client.getDeclaredConstructor(
            java.net.http.HttpClient.class, String.class, java.time.Duration.class, int.class, sleeper);
    constructor.setAccessible(true);
    Object c = constructor.newInstance(http, base, java.time.Duration.ofSeconds(5), 1, noSleep);
    var raw =
        client.getDeclaredMethod(
            "raw",
            String.class,
            String.class,
            java.util.Map.class,
            byte[].class,
            String.class,
            String.class);
    raw.setAccessible(true);
    raw.invoke(
        c, "GET", "/api/public/datatables/tasks/records", java.util.Map.of(), null, null, null);
  }

  /** SOAR Datatable In of the plugin loader: start (a poll at once), one tick, stop. */
  static void runATrigger(ClassLoader cl, String base) throws Exception {
    Class<?> type = cl.loadClass("com.modcron.nodes.soar.SoarDatatableIn");
    Class<?> config = cl.loadClass("com.modcron.nodes.soar.SoarDatatableIn$Config");
    Class<?> service = cl.loadClass("com.modcron.nodes.soar.SoarService");
    Object node = type.getDeclaredConstructor().newInstance();
    Object c =
        config.getDeclaredConstructors()[0].newInstance(
            "soar", "tasks", "key", "all", 60, "from-now");
    var host = new TestHost<>((Record) c);
    host.recordFailures = true;
    host.secrets.put("key", "KEY-123");
    host.services.put("soar", (Record) service.getDeclaredConstructors()[0].newInstance(base));
    var start = type.getMethod("start", com.modcron.node.TriggerHost.class);
    var stop = type.getMethod("stop", com.modcron.node.TriggerHost.class);
    start.invoke(node, host);
    long end = System.nanoTime() + 10_000_000_000L;
    while (host.contexts.isEmpty() && System.nanoTime() < end) {
      Thread.sleep(10); // the poll at once, on its own virtual thread
    }
    assertThat(host.contexts).isNotEmpty();
    host.tick.accept(new com.modcron.node.ScheduledRun(host.now(), host.now()));
    stop.invoke(node, host);
    assertThat(host.failures).isEmpty();
  }

  /** One plugin load, in its own frame so that no local variable keeps the loader alive. */
  static WeakReference<ClassLoader> round(URL[] urls, String base) throws Exception {
    PluginLoader cl = new PluginLoader(urls);
    Throwable[] failure = new Throwable[1];
    Thread worker =
        new Thread(() -> {
          try {
            useTheClient(cl, base);
            runATrigger(cl, base);
          } catch (Throwable e) {
            failure[0] = e;
          }
        });
    worker.start();
    worker.join();
    if (failure[0] != null) {
      throw new AssertionError("a round failed", failure[0]);
    }
    cl.close();
    return new WeakReference<>(cl);
  }

  @Test
  void replacingThePluginFiveTimesFreesEveryOldClassLoader() throws Exception {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        ex -> {
          byte[] b =
              "{\"table\":\"tasks\",\"total\":1,\"rows\":[{\"#\":1,\"_version\":1}]}"
                  .getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().set("Content-Type", "application/json");
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.start();
    List<WeakReference<ClassLoader>> loaders = new ArrayList<>();
    try {
      URL[] urls = pluginClasspath();
      String base = "http://127.0.0.1:" + server.getAddress().getPort();
      for (int i = 0; i < 5; i++) {
        loaders.add(round(urls, base));
      }
    } finally {
      server.stop(0);
    }
    // up to 60 s, ending as soon as all are gone: under a heavy load (55-60 on 20 cores) the HTTP
    // clients' and the script engine's threads that hold a loader until they wind down got a third
    // of the time and two were still there after 30 s (modcron-nodes, 4 Dec)
    String hooksBefore = shutdownHooks();
    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
    long alive;
    do {
      System.gc();
      Thread.sleep(200);
      alive = loaders.stream().filter(r -> r.get() != null).count();
    } while (alive > 0 && System.nanoTime() < deadline);
    String held =
        alive == 0
            ? ""
            : whatHolds(loaders)
                + "\nshutdown hooks: before "
                + hooksBefore
                + "; now "
                + shutdownHooks();
    assertThat(alive).as("old plugin class loaders still reachable after 60 s; %s", held).isZero();
  }

  /**
   * On failure: the live threads tied to a loader still reachable (their context class loader, or
   * their own class, from it), with their top frames, and a heap dump in target/ to read the rest.
   */
  static String whatHolds(List<WeakReference<ClassLoader>> loaders) {
    java.util.Set<ClassLoader> alive =
        java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
    for (WeakReference<ClassLoader> r : loaders) {
      ClassLoader l = r.get();
      if (l != null) alive.add(l);
    }
    StringBuilder out = new StringBuilder("threads tied to them:");
    int n = 0;
    for (var e : Thread.getAllStackTraces().entrySet()) {
      Thread t = e.getKey();
      ClassLoader ctx = t.getContextClassLoader();
      boolean tied =
          (ctx != null && alive.contains(ctx)) || alive.contains(t.getClass().getClassLoader());
      if (!tied) continue;
      n++;
      out.append("\n  ")
          .append(t.getName())
          .append(" (")
          .append(t.getState())
          .append(", context ")
          .append(ctx)
          .append(")");
      StackTraceElement[] frames = e.getValue();
      for (int k = 0; k < Math.min(8, frames.length); k++)
        out.append("\n      at ").append(frames[k]);
    }
    if (n == 0) out.append(" none (something else holds them: see the heap dump)");
    alive.clear();
    try {
      java.nio.file.Files.createDirectories(java.nio.file.Path.of("target"));
      String dump = "target/plugin-unload-" + System.currentTimeMillis() + ".hprof";
      java.lang.management.ManagementFactory.getPlatformMXBean(
              com.sun.management.HotSpotDiagnosticMXBean.class)
          .dumpHeap(dump, true);
      out.append("\nheap dump: ").append(dump);
    } catch (Exception | Error x) {
      out.append("\nno heap dump: ").append(x);
    }
    return out.toString();
  }

  /**
   * The JVM's shutdown hooks: how many, and their threads' names (a library's hook holds its class
   * loader, and a hook thread is never started, so no thread listing shows it: dnsjava).
   */
  @SuppressWarnings("unchecked")
  static String shutdownHooks() {
    try {
      var f = Class.forName("java.lang.ApplicationShutdownHooks").getDeclaredField("hooks");
      f.setAccessible(true);
      java.util.Map<Thread, Thread> hooks = (java.util.Map<Thread, Thread>) f.get(null);
      synchronized (Class.forName("java.lang.ApplicationShutdownHooks")) {
        return hooks.size() + " " + hooks.keySet().stream().map(Thread::getName).sorted().toList();
      }
    } catch (ReflectiveOperationException | RuntimeException e) {
      return "unknown (" + e + ")";
    }
  }
}
