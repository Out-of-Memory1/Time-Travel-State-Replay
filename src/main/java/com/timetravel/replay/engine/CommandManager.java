package com.timetravel.replay.engine;

import com.timetravel.replay.command.Command;
import com.timetravel.replay.command.IdempotencyResult;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.persistence.audit.EntryKind;

import java.sql.SQLException;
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
 * Single-writer execution engine (WBS 5.1–5.2).
 *
 * <p>All work is submitted to one dedicated writer thread obtained from
 * {@link Executors#newSingleThreadExecutor()}, so tasks run strictly in submission order and never
 * concurrently; no {@code synchronized} is needed. Every operation returns a
 * {@link CompletableFuture}.
 *
 * <p>When configured with a {@link TransactionalWritePath}, {@link #execute(Command)} runs the
 * transactional write path on the writer thread and updates in-memory {@link EngineState},
 * {@code lastCommittedLogId}, {@link StackHook}, and {@link SnapshotPolicy} strictly
 * <strong>after</strong> {@code conn.commit()} succeeds. Unknown-commit dirty-state handling,
 * undo/redo operations, bounded stacks, and snapshot triggers (5.3–5.8) are not implemented here.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class CommandManager implements AutoCloseable {

    private static final Duration DEFAULT_CLOSE_TIMEOUT = Duration.ofSeconds(30);

    private record CommittedPosition(EngineState state, long lastLogId) {
    }

    private final ExecutorService writer;
    private final AtomicReference<Thread> writerThread = new AtomicReference<>();
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    private final TransactionalWritePath writePath;
    private final StackHook stackHook;
    private final SnapshotPolicy snapshotPolicy;
    private volatile CommittedPosition position;

    /**
     * Creates a WBS 5.1 skeleton {@link CommandManager} with no configured
     * {@link TransactionalWritePath}.
     */
    public CommandManager() {
        this(null, EngineState.empty(), StackHook.NO_OP, SnapshotPolicy.NO_OP, false);
    }

    /**
     * Creates a {@link CommandManager} wired to {@code writePath} starting from
     * {@link EngineState#empty()} with no-op post-commit hooks.
     *
     * @throws NullPointerException if {@code writePath} is {@code null}
     */
    public CommandManager(TransactionalWritePath writePath) {
        this(writePath, EngineState.empty(), StackHook.NO_OP, SnapshotPolicy.NO_OP);
    }

    /**
     * Creates a {@link CommandManager} wired to {@code writePath}, starting state,
     * and post-commit hooks.
     *
     * @throws NullPointerException if any argument is {@code null}
     */
    public CommandManager(
            TransactionalWritePath writePath,
            EngineState initialState,
            StackHook stackHook,
            SnapshotPolicy snapshotPolicy
    ) {
        this(writePath, initialState, stackHook, snapshotPolicy, true);
    }

    private CommandManager(
            TransactionalWritePath writePath,
            EngineState initialState,
            StackHook stackHook,
            SnapshotPolicy snapshotPolicy,
            boolean requireWritePath
    ) {
        if (requireWritePath) {
            Objects.requireNonNull(writePath, "writePath must not be null");
        }
        Objects.requireNonNull(initialState, "initialState must not be null");
        Objects.requireNonNull(stackHook, "stackHook must not be null");
        Objects.requireNonNull(snapshotPolicy, "snapshotPolicy must not be null");

        this.writePath = writePath;
        this.stackHook = stackHook;
        this.snapshotPolicy = snapshotPolicy;
        this.position = new CommittedPosition(initialState, 0L);
        this.writer = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "command-manager-writer");
            thread.setDaemon(true);
            writerThread.set(thread);
            return thread;
        });
    }

    /**
     * Submits {@code command} to execute through the transactional write path on the single
     * writer thread. In-memory state, last committed {@code log_id}, {@link StackHook}, and
     * {@link SnapshotPolicy} are updated strictly after {@code conn.commit()} succeeds.
     *
     * @throws NullPointerException  if {@code command} is {@code null}
     * @throws IllegalStateException if no {@link TransactionalWritePath} was configured
     */
    public CompletableFuture<IdempotencyResult> execute(Command command) {
        Objects.requireNonNull(command, "command must not be null");
        if (writePath == null) {
            throw new IllegalStateException("CommandManager has no TransactionalWritePath configured");
        }
        return submit(() -> executeOnWriter(command));
    }

    /** Returns the latest committed in-memory {@link EngineState}. */
    public EngineState state() {
        return position.state();
    }

    /** Returns the latest committed {@code audit_log.log_id}, or {@code 0} before any commit. */
    public long lastCommittedLogId() {
        return position.lastLogId();
    }

    private IdempotencyResult executeOnWriter(Command command) throws SQLException {
        return writePath.execute(position.state(), command, appended -> {
            EngineState nextState = StateReducer.apply(position.state(), appended.event());
            position = new CommittedPosition(nextState, appended.logId());
            stackHook.onCommitted(EntryKind.DO, appended.logId());
            snapshotPolicy.afterCommit(appended.logId());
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
