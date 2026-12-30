package com.timetravel.replay.engine;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * WBS 5.1 skeleton of the single-writer engine.
 *
 * <p>All work is submitted to one dedicated writer thread obtained from
 * {@link Executors#newSingleThreadExecutor()}, so tasks run strictly in submission order and never
 * concurrently; no {@code synchronized} is needed. Every operation returns a
 * {@link CompletableFuture}. The transactional write path, undo/redo and leases (5.2-5.8) are not
 * implemented here; they will be built on {@link #submit(Callable)}.
 */
public final class CommandManager implements AutoCloseable {

    private static final Duration DEFAULT_CLOSE_TIMEOUT = Duration.ofSeconds(30);

    private final ExecutorService writer;
    private final AtomicReference<Thread> writerThread = new AtomicReference<>();
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);

    public CommandManager() {
        this.writer = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "command-manager-writer");
            thread.setDaemon(true);
            writerThread.set(thread);
            return thread;
        });
    }

    /**
     * Queues {@code task} on the writer thread. The returned future completes with the task's
     * result, or exceptionally with the exact exception thrown by the task. After shutdown the
     * returned future is already failed with {@link RejectedExecutionException}.
     */
    public <T> CompletableFuture<T> submit(Callable<? extends T> task) {
        Objects.requireNonNull(task, "task");
        CompletableFuture<T> future = new CompletableFuture<>();
        if (shutdownRequested.get()) {
            future.completeExceptionally(new RejectedExecutionException("CommandManager is shut down"));
            return future;
        }
        try {
            writer.execute(new Task<>(task, future));
        } catch (RejectedExecutionException e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    /** True when the caller is the writer thread. */
    public boolean onWriterThread() {
        return Thread.currentThread() == writerThread.get();
    }

    /** True once {@link #shutdown()}, {@link #shutdownNow()} or {@link #close()} was called. */
    public boolean shutdownRequested() {
        return shutdownRequested.get();
    }

    /** Stops accepting work; already queued tasks still run. Idempotent. */
    public void shutdown() {
        shutdownRequested.set(true);
        writer.shutdown();
    }

    /** Stops accepting work and cancels queued, not yet started tasks. Idempotent. */
    public void shutdownNow() {
        shutdownRequested.set(true);
        List<Runnable> pending = writer.shutdownNow();
        for (Runnable runnable : pending) {
            if (runnable instanceof Task<?> task) {
                task.cancel();
            }
        }
    }

    /** Waits for the writer to terminate; returns false on timeout. */
    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        return writer.awaitTermination(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    /** Graceful shutdown, then forced shutdown after the default timeout. Idempotent. */
    @Override
    public void close() {
        close(DEFAULT_CLOSE_TIMEOUT);
    }

    public void close(Duration timeout) {
        shutdown();
        try {
            if (!awaitTermination(timeout)) {
                shutdownNow();
            }
        } catch (InterruptedException e) {
            shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static final class Task<T> implements Runnable {
        private final Callable<? extends T> callable;
        private final CompletableFuture<T> future;

        Task(Callable<? extends T> callable, CompletableFuture<T> future) {
            this.callable = callable;
            this.future = future;
        }

        @Override
        public void run() {
            if (future.isCancelled()) {
                return;
            }
            try {
                future.complete(callable.call());
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        }

        void cancel() {
            future.cancel(false);
        }
    }
}
