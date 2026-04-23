package io.github.reloadall.scheduler;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.fail;

class SerialExecutorTest {

    private ExecutorService backendToShutdown;

    @AfterEach
    void tearDown() throws Exception {
        if (backendToShutdown != null) {
            backendToShutdown.shutdown();
            backendToShutdown.awaitTermination(2, TimeUnit.SECONDS);
            backendToShutdown = null;
        }
    }

    @Test
    void tasksExecuteStrictlySequentiallyInSubmissionOrder() {
        ManualExecutor backend = new ManualExecutor();
        SerialExecutor serialExecutor = new SerialExecutor(backend);

        List<Integer> result = new ArrayList<>();

        serialExecutor.execute(() -> result.add(1));
        serialExecutor.execute(() -> result.add(2));
        serialExecutor.execute(() -> result.add(3));

        assertEquals(1, backend.size(), "Only the first task should be submitted immediately");

        backend.runNext();
        assertEquals(List.of(1), result);
        assertEquals(1, backend.size(), "Second task should be submitted only after first completes");

        backend.runNext();
        assertEquals(List.of(1, 2), result);
        assertEquals(1, backend.size(), "Third task should be submitted only after second completes");

        backend.runNext();
        assertEquals(List.of(1, 2, 3), result);
        assertEquals(0, backend.size(), "No more backend tasks should remain");
    }

    @Test
    void tasksNeverRunInParallelEvenWithMultiThreadedBackend() throws Exception {
        backendToShutdown = Executors.newFixedThreadPool(8);
        SerialExecutor serialExecutor = new SerialExecutor(backendToShutdown);

        AtomicInteger inTask = new AtomicInteger(0);
        AtomicInteger maxConcurrent = new AtomicInteger(0);
        AtomicInteger completed = new AtomicInteger(0);

        int taskCount = 20;
        CountDownLatch allDone = new CountDownLatch(taskCount);

        for (int i = 0; i < taskCount; i++) {
            serialExecutor.execute(() -> {
                int cur = inTask.incrementAndGet();
                maxConcurrent.updateAndGet(prev -> Math.max(prev, cur));
                try {
                    Thread.sleep(20);
                    completed.incrementAndGet();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                } finally {
                    inTask.decrementAndGet();
                    allDone.countDown();
                }
            });
        }

        if (!allDone.await(2, TimeUnit.SECONDS)) {
            fail("Timed out waiting for tasks to finish");
        }

        assertEquals(taskCount, completed.get());
        assertEquals(1, maxConcurrent.get(), "SerialExecutor must never run tasks concurrently");
    }

    @Test
    void nextTaskContinuesAfterPreviousTaskThrows() {
        ManualExecutor backend = new ManualExecutor();
        AtomicReference<Throwable> handledError = new AtomicReference<>();

        SerialExecutor serialExecutor = new SerialExecutor(backend, handledError::set);

        List<Integer> result = new ArrayList<>();
        RuntimeException failure = new RuntimeException("boom");

        serialExecutor.execute(() -> {
            result.add(1);
            throw failure;
        });
        serialExecutor.execute(() -> result.add(2));

        assertEquals(1, backend.size());

        backend.runNext();
        assertSame(failure, handledError.get(), "Error handler should receive the task failure");
        assertEquals(List.of(1), result);

        assertEquals(1, backend.size(), "Second task should still be scheduled after failure");

        backend.runNext();
        assertEquals(List.of(1, 2), result);
        assertEquals(0, backend.size());
    }

    @Test
    void errorHandlerFailureDoesNotBreakProgress() {
        ManualExecutor backend = new ManualExecutor();
        AtomicInteger handlerCalls = new AtomicInteger(0);

        SerialExecutor serialExecutor = new SerialExecutor(
                backend,
                error -> {
                    handlerCalls.incrementAndGet();
                    throw new RuntimeException("handler failed");
                }
        );

        List<Integer> result = new ArrayList<>();

        serialExecutor.execute(() -> {
            result.add(1);
            throw new RuntimeException("boom");
        });
        serialExecutor.execute(() -> result.add(2));

        backend.runNext();
        assertEquals(1, handlerCalls.get());
        assertEquals(List.of(1), result);

        backend.runNext();
        assertEquals(List.of(1, 2), result);
    }

    @Test
    void backendRejectionDoesNotDropHeadTaskAndAllowsRetry() {
        ToggleRejectingExecutor backend = new ToggleRejectingExecutor();
        List<Integer> result = new ArrayList<>();

        SerialExecutor serialExecutor = new SerialExecutor(backend);

        backend.setReject(true);

        assertThrows(RejectedExecutionException.class,
                () -> serialExecutor.execute(() -> result.add(1)));

        assertEquals(0, backend.queueSize());

        backend.setReject(false);

        serialExecutor.execute(() -> result.add(2));

        assertEquals(1, backend.queueSize());

        backend.runNext();
        assertEquals(List.of(1), result);
        assertEquals(1, backend.queueSize());

        backend.runNext();
        assertEquals(List.of(1, 2), result);
        assertEquals(0, backend.queueSize());
    }

    @Test
    void executorBecomesIdleAfterQueueIsDrainedAndCanBeUsedAgain() {
        ManualExecutor backend = new ManualExecutor();
        SerialExecutor serialExecutor = new SerialExecutor(backend);

        List<Integer> result = new ArrayList<>();

        serialExecutor.execute(() -> result.add(1));
        backend.runNext();

        assertEquals(List.of(1), result);
        assertEquals(0, backend.size());

        serialExecutor.execute(() -> result.add(2));
        assertEquals(1, backend.size(), "Executor should accept new work after becoming idle");

        backend.runNext();
        assertEquals(List.of(1, 2), result);
        assertEquals(0, backend.size());
    }

    @Test
    void inlineBackendDoesNotReexecuteSameTaskOrLoopRecursively() {
        SerialExecutor serialExecutor = new SerialExecutor(Runnable::run);

        List<Integer> result = new ArrayList<>();

        assertTimeoutPreemptively(java.time.Duration.ofSeconds(1), () -> {
            serialExecutor.execute(() -> result.add(1));
            serialExecutor.execute(() -> result.add(2));
        });

        assertEquals(List.of(1, 2), result);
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

    static final class ToggleRejectingExecutor implements Executor {
        private final Deque<Runnable> queue = new ArrayDeque<>();
        private volatile boolean reject;

        void setReject(boolean reject) {
            this.reject = reject;
        }

        @Override
        public synchronized void execute(Runnable command) {
            if (reject) {
                throw new RejectedExecutionException("Rejected on purpose");
            }
            queue.addLast(Objects.requireNonNull(command));
        }

        synchronized int queueSize() {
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
