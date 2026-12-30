package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.nodes.soar.FakeSoar.Reply;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/**
 * Waits between the tries of a throttled call: a processing node waits with {@code
 * host.sleep}, a trigger with a wait its stop ends; never a plain sleep.
 */
class ClientWaitTest extends SoarTestBase {

  static Reply throttled(String seconds) {
    return new Reply(
        429,
        "{\"error\":\"slow down\"}".getBytes(),
        Map.of("Content-Type", "application/json", "Retry-After", seconds));
  }

  @Test
  void aProcessingNodesClientWaitsWithHostSleep() {
    SoarClients.sleeper = null; // as in production
    soar.on("GET", "/x", throttled("7"));
    List<Duration> slept = new CopyOnWriteArrayList<>();
    var h =
        new TestHost<>(new com.modcron.node.NoConfig()) {
          @Override
          public void sleep(Duration time) {
            slept.add(time);
          }
        };
    h.services.put("soar", new SoarService(soar.base()));
    assertThatThrownBy(() -> SoarClients.of(h, "soar").raw("GET", "/x", Map.of(), null, null, null))
        .isInstanceOf(SoarException.class);
    assertThat(slept).isNotEmpty().allMatch(d -> d.equals(Duration.ofSeconds(7)));
  }

  /** A trigger stopped during a long throttled wait ends at once, with no failure or warning. */
  @Test
  void aTriggerStoppedDuringAWaitBetweenTriesEndsAtOnce() throws Exception {
    SoarClients.sleeper = null; // as in production: the trigger's own wait
    soar.on("GET", "/api/public/datatables/tasks/records", throttled("60"));
    var node = new SoarDatatableIn();
    var h = host(new SoarDatatableIn.Config("soar", "tasks", "key", "all", 30, "from-now"));
    node.start(h);
    Thread poll =
        Thread.ofVirtual()
            .start(() -> h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now())));
    Thread.sleep(300); // in its 60 s wait
    long t = System.nanoTime();
    node.stop(h);
    poll.join(30_000);
    assertThat(poll.isAlive()).isFalse();
    // Ends at all, well before the 60 s wait would have.
    assertThat((System.nanoTime() - t) / 1_000_000).isLessThan(30_000);
    assertThat(h.failures).isEmpty();
    assertThat(h.logLines).noneMatch(l -> l.startsWith("warn:") || l.startsWith("error:"));
  }

  /**
   * A disabled trigger is stopped, also while a poll waits on SOAR: the stop interrupts it,
   * so no thread of the old listener waits on for the call's own time limit (the next listener, at
   * a deploy, polls at once beside it). Fails without the interrupt.
   */
  @Test
  void aTriggerStoppedWhileASoarCallIsUnansweredEndsItsPollAtOnce() throws Exception {
    SoarClients.sleeper = null;
    var release = new java.util.concurrent.CountDownLatch(1);
    soar.on(
        "GET",
        "/api/public/datatables/tasks/records",
        seen -> {
          try {
            release.await(30, java.util.concurrent.TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return ok("[]");
        });
    var node = new SoarDatatableIn();
    var h = host(new SoarDatatableIn.Config("soar", "tasks", "key", "all", 30, "from-now"));
    try {
      node.start(h);
      Thread poll =
          Thread.ofVirtual()
              .start(() -> h.tick.accept(new com.modcron.node.ScheduledRun(h.now(), h.now())));
      long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (soar.seen.isEmpty() && System.nanoTime() < end) {
        Thread.sleep(10);
      }
      assertThat(soar.seen).as("the call is under way").isNotEmpty();
      long t = System.nanoTime();
      node.stop(h);
      poll.join(20_000);
      assertThat(poll.isAlive()).as("the poll ended with the stop").isFalse();
      // Ends at all, well before the stand-in answers (30 s).
      assertThat((System.nanoTime() - t) / 1_000_000).isLessThan(20_000);
      assertThat(h.failures).isEmpty();
      assertThat(h.logLines).noneMatch(l -> l.startsWith("warn:") || l.startsWith("error:"));
    } finally {
      release.countDown();
    }
  }
}
