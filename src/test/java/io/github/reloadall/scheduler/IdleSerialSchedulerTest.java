package io.github.reloadall.scheduler;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.fail;

class IdleSerialSchedulerTest {

    private ExecutorService backendToShutdown;
    private ExecutorService kickPoolToShutdown;

    @AfterEach
    void tearDown() throws Exception {
        shutdown(kickPoolToShutdown);
        shutdown(backendToShutdown);
        kickPoolToShutdown = null;
        backendToShutdown = null;
    }

    @Test
    void beforeStartOfTick_onlyOneImmediateTickIsQueued() {
        ManualExecutor backend = new ManualExecutor();
        AtomicBoolean work = new AtomicBoolean(true);
        AtomicInteger runs = new AtomicInteger(0);

        IdleSerialScheduler scheduler = new IdleSerialScheduler(
                backend,
                10,
                TimeUnit.MILLISECONDS,
                runs::incrementAndGet,
                work::get
        );

        for (int i = 0; i < 100; i++) {
            scheduler.kick();
        }

        assertEquals(1, backend.size(), "Exactly one runnable should be submitted to backend");

        backend.runNext();

        assertEquals(1, runs.get(), "Exactly one tick should run");
    }

    @Test
    void ticksAreNotExecutedInParallel_evenWithMultipleConcurrentKicks() throws Exception {
        backendToShutdown = Executors.newFixedThreadPool(8);
        AtomicBoolean hasWork = new AtomicBoolean(true);
        AtomicInteger inTick = new AtomicInteger(0);
        AtomicInteger maxConcurrent = new AtomicInteger(0);

        IdleSerialScheduler scheduler = new IdleSerialScheduler(
                backendToShutdown,
                5,
                TimeUnit.MILLISECONDS,
                () -> {
                    int cur = inTick.incrementAndGet();
                    maxConcurrent.updateAndGet(prev -> Math.max(prev, cur));
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    } finally {
                        inTick.decrementAndGet();
                    }
                },
                hasWork::get
        );

        kickPoolToShutdown = Executors.newFixedThreadPool(16);
        for (int i = 0; i < 50; i++) {
            kickPoolToShutdown.submit(() -> {
                try {
                    Thread.sleep((long) (Math.random() * 10));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                scheduler.kick();
            });
        }

        kickPoolToShutdown.shutdown();
        kickPoolToShutdown.awaitTermination(2, TimeUnit.SECONDS);

        Thread.sleep(300);

        assertEquals(1, maxConcurrent.get(), "Ticks must never execute concurrently");
    }

    @Test
    void ifWorkRemainsAfterTick_nextTickIsScheduledViaDelayWithoutAdditionalKick() {
        backendToShutdown = Executors.newFixedThreadPool(2);
        AtomicInteger remaining = new AtomicInteger(2);
        AtomicInteger runs = new AtomicInteger(0);

        IdleSerialScheduler scheduler = new IdleSerialScheduler(
                backendToShutdown,
                30,
                TimeUnit.MILLISECONDS,
                () -> {
                    runs.incrementAndGet();
                    remaining.decrementAndGet();
                },
                () -> remaining.get() > 0
        );

        scheduler.kick();

        assertEventually(Duration.ofSeconds(1), Duration.ofMillis(20), () -> {
            assertEquals(2, runs.get());
            assertEquals(0, remaining.get());
        });
    }

    @Test
    void ifThereIsNoWorkAfterTick_nextTickIsNotPlanned() throws Exception {
        backendToShutdown = Executors.newFixedThreadPool(2);
        AtomicInteger remaining = new AtomicInteger(1);
        AtomicInteger runs = new AtomicInteger(0);

        IdleSerialScheduler scheduler = new IdleSerialScheduler(
                backendToShutdown,
                30,
                TimeUnit.MILLISECONDS,
                () -> {
                    runs.incrementAndGet();
                    remaining.decrementAndGet();
                },
                () -> remaining.get() > 0
        );

        scheduler.kick();

        assertEventually(Duration.ofSeconds(1), Duration.ofMillis(20), () -> {
            assertEquals(1, runs.get());
            assertEquals(0, remaining.get());
        });

        Thread.sleep(120);

        assertEquals(1, runs.get(), "No self-rescheduling should happen after work is exhausted");
    }

    @Test
    void exceptionInRunOnce_doesNotKillLoop_ifHasWorkTrue_nextTickStillGetsScheduled() {
        backendToShutdown = Executors.newFixedThreadPool(2);
        AtomicBoolean work = new AtomicBoolean(true);
        AtomicInteger runs = new AtomicInteger(0);

        IdleSerialScheduler scheduler = new IdleSerialScheduler(
                backendToShutdown,
                30,
                TimeUnit.MILLISECONDS,
                () -> {
                    int n = runs.incrementAndGet();
                    if (n == 1) {
                        throw new RuntimeException("boom");
                    }
                    work.set(false);
                },
                work::get
        );

        scheduler.kick();

        assertEventually(Duration.ofSeconds(1), Duration.ofMillis(20), () -> {
            assertEquals(2, runs.get());
            assertFalse(work.get());
        });
    }

    @Test
    void kickDuringRunningTick_doesNotRunInParallel_butSchedulesNextTick() throws Exception {
        backendToShutdown = Executors.newFixedThreadPool(4);

        AtomicInteger remaining = new AtomicInteger(2);
        AtomicInteger runs = new AtomicInteger(0);
        AtomicInteger inTick = new AtomicInteger(0);
        AtomicInteger maxConcurrent = new AtomicInteger(0);

        CountDownLatch firstTickEntered = new CountDownLatch(1);
        CountDownLatch allowFirstTickToFinish = new CountDownLatch(1);

        IdleSerialScheduler scheduler = new IdleSerialScheduler(
                backendToShutdown,
                200,
                TimeUnit.MILLISECONDS,
                () -> {
                    int cur = inTick.incrementAndGet();
                    maxConcurrent.updateAndGet(prev -> Math.max(prev, cur));
                    try {
                        int run = runs.incrementAndGet();

                        if (run == 1) {
                            firstTickEntered.countDown();
                            if (!allowFirstTickToFinish.await(1, TimeUnit.SECONDS)) {
                                fail("Timed out waiting to release first tick");
                            }
                        }

                        remaining.decrementAndGet();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    } finally {
                        inTick.decrementAndGet();
                    }
                },
                () -> remaining.get() > 0
        );

        scheduler.kick();

        if (!firstTickEntered.await(1, TimeUnit.SECONDS)) {
            fail("First tick did not start in time");
        }

        scheduler.kick();

        allowFirstTickToFinish.countDown();

        assertEventually(Duration.ofSeconds(1), Duration.ofMillis(20), () -> {
            assertEquals(2, runs.get());
            assertEquals(0, remaining.get());
            assertEquals(1, maxConcurrent.get());
        });
    }

    @Test
    void repeatedKicksWhileDelayedTickIsPending_doNotCauseExtraRuns() throws Exception {
        backendToShutdown = Executors.newFixedThreadPool(4);

        AtomicInteger remaining = new AtomicInteger(2);
        AtomicInteger runs = new AtomicInteger(0);

        CountDownLatch firstTickFinished = new CountDownLatch(1);

        IdleSerialScheduler scheduler = new IdleSerialScheduler(
                backendToShutdown,
                200,
                TimeUnit.MILLISECONDS,
                () -> {
                    int run = runs.incrementAndGet();
                    remaining.decrementAndGet();
                    if (run == 1) {
                        firstTickFinished.countDown();
                    }
                },
                () -> remaining.get() > 0
        );

        scheduler.kick();

        if (!firstTickFinished.await(1, TimeUnit.SECONDS)) {
            fail("First tick did not finish in time");
        }

        for (int i = 0; i < 50; i++) {
            scheduler.kick();
        }

        assertEventually(Duration.ofSeconds(2), Duration.ofMillis(20), () -> {
            assertEquals(2, runs.get(), "There should be exactly two runs for two work units");
            assertEquals(0, remaining.get());
        });

        Thread.sleep(350);

        assertEquals(2, runs.get(), "No extra runs should appear after work is exhausted");
    }

    @Test
    void errorHandlerIsCalledWhenRunOnceFails() {
        backendToShutdown = Executors.newFixedThreadPool(2);

        AtomicBoolean work = new AtomicBoolean(true);
        AtomicInteger runs = new AtomicInteger(0);
        AtomicReference<Throwable> handledError = new AtomicReference<>();

        Consumer<Throwable> errorHandler = handledError::set;

        RuntimeException failure = new RuntimeException("boom");

        IdleSerialScheduler scheduler = new IdleSerialScheduler(
                backendToShutdown,
                30,
                TimeUnit.MILLISECONDS,
                () -> {
                    int n = runs.incrementAndGet();
                    if (n == 1) {
                        throw failure;
                    }
                    work.set(false);
                },
                work::get,
                errorHandler
        );

        scheduler.kick();

        assertEventually(Duration.ofSeconds(1), Duration.ofMillis(20), () -> {
            assertEquals(2, runs.get());
            assertFalse(work.get());
            assertNotNull(handledError.get());
            assertSame(failure, handledError.get());
        });
    }

    @Test
    void loopSurvivesEvenIfErrorHandlerThrows() {
        backendToShutdown = Executors.newFixedThreadPool(2);

        AtomicBoolean work = new AtomicBoolean(true);
        AtomicInteger runs = new AtomicInteger(0);
        AtomicInteger errorHandlerCalls = new AtomicInteger(0);

        IdleSerialScheduler scheduler = new IdleSerialScheduler(
                backendToShutdown,
                30,
                TimeUnit.MILLISECONDS,
                () -> {
                    int n = runs.incrementAndGet();
                    if (n == 1) {
                        throw new RuntimeException("boom");
                    }
                    work.set(false);
                },
                work::get,
                error -> {
                    errorHandlerCalls.incrementAndGet();
                    throw new RuntimeException("handler failed");
                }
        );

        scheduler.kick();

        assertEventually(Duration.ofSeconds(1), Duration.ofMillis(20), () -> {
            assertEquals(2, runs.get());
            assertEquals(1, errorHandlerCalls.get());
            assertFalse(work.get());
        });
    }

    private static void shutdown(ExecutorService executor) throws Exception {
        if (executor == null) {
            return;
        }
        executor.shutdown();
        executor.awaitTermination(2, TimeUnit.SECONDS);
    }

    private static void assertEventually(Duration timeout,
                                         Duration pollInterval,
                                         ThrowingRunnable assertion) {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        AssertionError lastAssertionError = null;

        while (System.nanoTime() < deadlineNanos) {
            try {
                assertion.run();
                return;
            } catch (AssertionError e) {
                lastAssertionError = e;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }

            try {
                Thread.sleep(pollInterval.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }

        if (lastAssertionError != null) {
            throw lastAssertionError;
        }
        fail("Condition was not satisfied within " + timeout);
    }

    @FunctionalInterface
    interface ThrowingRunnable {
        void run() throws Exception;
    }

    static final class ManualExecutor implements Executor {
        private final Deque<Runnable> queue = new ArrayDeque<>();

        @Override
        public synchronized void execute(Runnable command) {
            queue.addLast(Objects.requireNonNull(command));
        }

        synchronized int size() {
            return queue.size();
        }

        synchronized void runNext() {
            Runnable runnable = queue.pollFirst();
            if (runnable != null) {
                runnable.run();
            }
        }
    }
}