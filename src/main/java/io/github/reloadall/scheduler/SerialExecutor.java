package io.github.reloadall.scheduler;

import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.function.Consumer;

/**
 * SerialExecutor runs submitted tasks strictly one at a time on top of a backend executor.
 *
 * <p>Guarantees:
 * <ul>
 *     <li>No two submitted tasks execute concurrently.</li>
 *     <li>The next task starts only after the previous one finishes.</li>
 * </ul>
 *
 * <p>Task failures are reported to {@code errorHandler} and do not break queue progress.
 * Backend submission failures are still propagated to the caller.
 */
public final class SerialExecutor implements Executor {

    private final Executor backend;
    private final Consumer<Throwable> errorHandler;
    private final ArrayDeque<Runnable> queue = new ArrayDeque<>();

    /**
     * True when a task is currently running or has already been handed off to backend.
     */
    private boolean running;

    public SerialExecutor(Executor backend) {
        this(backend, error -> { });
    }

    public SerialExecutor(Executor backend, Consumer<Throwable> errorHandler) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.errorHandler = Objects.requireNonNull(errorHandler, "errorHandler");
    }

    @Override
    public synchronized void execute(Runnable command) {
        Objects.requireNonNull(command, "command");
        queue.addLast(command);

        if (!running) {
            running = true;
            scheduleHeadOrStop();
        }
    }

    /**
     * Schedules the current head task if present, otherwise switches executor to idle state.
     *
     * <p>The head task is removed from the queue only after successful backend submission,
     * so backend rejection does not drop queued work.
     */
    private synchronized void scheduleHeadOrStop() {
        Runnable next = queue.peekFirst();
        if (next == null) {
            running = false;
            return;
        }

        queue.pollFirst();

        try {
            backend.execute(() -> {
                try {
                    next.run();
                } catch (Throwable taskError) {
                    safeHandle(taskError);
                } finally {
                    afterTaskFinished();
                }
            });

        } catch (Throwable submitError) {
            queue.addFirst(next);
            running = false;
            safeHandle(submitError);
            throw submitError;
        }
    }

    private synchronized void afterTaskFinished() {
        scheduleHeadOrStop();
    }

    private void safeHandle(Throwable error) {
        try {
            errorHandler.accept(error);
        } catch (Throwable ignored) {
            // Executor must continue even if error handler fails.
        }
    }
}