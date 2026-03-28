package io.github.reloadall.scheduler;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * IdleSerialScheduler is a coalescing, self-rescheduling worker that runs ticks sequentially
 * on top of a shared backend executor and does not occupy a thread while idle.
 */
public final class IdleSerialScheduler {

    private final SerialExecutor serial;
    private final Executor delayed;
    private final Runnable runOnce;
    private final BooleanSupplier hasWork;
    private final Consumer<Throwable> errorHandler;

    /**
     * Prevents multiple immediate ticks from being queued at the same time.
     */
    private final AtomicBoolean tickQueued = new AtomicBoolean(false);

    /**
     * Prevents multiple delayed continuation ticks from being scheduled at the same time.
     */
    private final AtomicBoolean nextPlanned = new AtomicBoolean(false);

    public IdleSerialScheduler(Executor backendPool,
                               long delay,
                               TimeUnit unit,
                               Runnable runOnce,
                               BooleanSupplier hasWork) {
        this(backendPool, delay, unit, runOnce, hasWork, t -> {
        });
    }

    public IdleSerialScheduler(Executor backendPool,
                               long delay,
                               TimeUnit unit,
                               Runnable runOnce,
                               BooleanSupplier hasWork,
                               Consumer<Throwable> errorHandler) {
        Objects.requireNonNull(backendPool, "backendPool");
        Objects.requireNonNull(unit, "unit");
        Objects.requireNonNull(runOnce, "runOnce");
        Objects.requireNonNull(hasWork, "hasWork");
        Objects.requireNonNull(errorHandler, "errorHandler");

        this.runOnce = runOnce;
        this.hasWork = hasWork;
        this.errorHandler = errorHandler;
        this.serial = new SerialExecutor(backendPool, errorHandler);
        this.delayed = CompletableFuture.delayedExecutor(delay, unit, backendPool);
    }

    /**
     * Signals that work is available.
     */
    public void kick() {
        if (!hasWork.getAsBoolean()) {
            return;
        }

        if (!tickQueued.compareAndSet(false, true)) {
            return;
        }

        try {
            serial.execute(this::tickOnce);
        } catch (RuntimeException e) {
            tickQueued.set(false);
            throw e;
        }
    }

    private void tickOnce() {
        tickQueued.set(false);

        try {
            runOnce.run();
        } catch (Throwable e) {
            safeHandle(e);
        }

        if (!hasWork.getAsBoolean()) {
            return;
        }

        if (nextPlanned.compareAndSet(false, true)) {
            try {
                delayed.execute(() -> {
                    nextPlanned.set(false);
                    kick();
                });
            } catch (RuntimeException e) {
                nextPlanned.set(false);
                throw e;
            }
        }
    }

    private void safeHandle(Throwable error) {
        try {
            errorHandler.accept(error);
        } catch (Throwable ignored) {
            // library code must not fail because error handler failed
        }
    }
}
