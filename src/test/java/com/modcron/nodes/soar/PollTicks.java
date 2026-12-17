package com.modcron.nodes.soar;

import com.modcron.node.ScheduledRun;
import com.modcron.node.TriggerHost;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * Waiting for the polls of a {@link SoarPoller} to be over, for tests that move the engine's clock.
 * A tick that finds a poll running is skipped (one worker, no parallel polls: the product is
 * right), so a test must not move the clock while the poll at start, or the tick before, is still
 * finishing. A tick is over when its consumer returns: its poll has then released its lock. The
 * poll at start is a tick too (due at once); a poll by hand takes the same lock and is refused
 * while it is held ({@link #awaitFirstPollOver}).
 */
final class PollTicks {
  private PollTicks() {}

  private static final Duration LIMIT = Duration.ofSeconds(10);
  private static final AtomicInteger IN_FLIGHT = new AtomicInteger();

  /** The host with its schedule's ticks counted while they run, see {@link #awaitNoTickRunning}. */
  @SuppressWarnings("unchecked")
  static <C extends Record> TriggerHost<C> counted(TriggerHost<C> host) {
    return (TriggerHost<C>)
        Proxy.newProxyInstance(
            PollTicks.class.getClassLoader(),
            new Class<?>[] {TriggerHost.class},
            (proxy, m, args) -> {
              Object r = call(host, m, args);
              return m.getName().equals("schedule") && args == null ? scheduleOf(r) : r;
            });
  }

  @SuppressWarnings("unchecked")
  private static Object scheduleOf(Object source) {
    return Proxy.newProxyInstance(
        PollTicks.class.getClassLoader(),
        new Class<?>[] {com.modcron.node.ScheduleSource.class},
        (proxy, m, args) -> {
          if (args != null && args.length > 0 && args[args.length - 1] instanceof Consumer<?> c) {
            Consumer<ScheduledRun> tick = (Consumer<ScheduledRun>) c;
            args = args.clone();
            args[args.length - 1] =
                (Consumer<ScheduledRun>)
                    run -> {
                      IN_FLIGHT.incrementAndGet();
                      try {
                        tick.accept(run);
                      } finally {
                        IN_FLIGHT.decrementAndGet();
                      }
                    };
          }
          return call(source, m, args);
        });
  }

  private static Object call(Object target, Method m, Object[] args) throws Throwable {
    try {
      return m.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  /** Waits until no tick of a counted host is running. */
  static void awaitNoTickRunning() throws InterruptedException {
    long end = System.nanoTime() + LIMIT.toNanos();
    while (IN_FLIGHT.get() > 0 && System.nanoTime() < end) {
      Thread.sleep(5);
    }
  }

  /**
   * Waits until the poll at start is over, by polling by hand until the lock is free: that poll is
   * one more that works, with nothing new to send, so call this while the place is still the one
   * the first run saved and the node is enabled.
   */
  static void awaitFirstPollOver(com.modcron.testing.NodeHarness h) throws InterruptedException {
    long end = System.nanoTime() + LIMIT.toNanos();
    while (true) {
      try {
        h.trigger();
        return;
      } catch (com.modcron.engine.Conflict e) {
        if (System.nanoTime() > end) {
          throw e;
        }
        Thread.sleep(5);
      }
    }
  }
}
