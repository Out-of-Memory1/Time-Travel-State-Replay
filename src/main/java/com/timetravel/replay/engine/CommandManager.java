package com.timetravel.replay.engine;

import com.timetravel.replay.command.Command;
import com.timetravel.replay.command.IdempotencyResult;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.persistence.audit.AuditLogEntry;
import com.timetravel.replay.persistence.audit.EntryKind;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.timetravel.replay.serialization.CanonicalObjectMapper;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * Single-writer execution engine (WBS 5.1â€“5.5).
 *
 * <p>All work is submitted to one dedicated writer thread obtained from
 * {@link Executors#newSingleThreadExecutor()}, so tasks run strictly in submission order and never
 * concurrently; no {@code synchronized} is needed. Every operation returns a
 * {@link CompletableFuture}.
 *
 * <p>When configured with a {@link TransactionalWritePath}, {@link #execute(Command)},
 * {@link #undo(UndoRequest)}, and {@link #redo(RedoRequest)} run the transactional write path on
 * the writer thread and update in-memory {@link EngineState}, {@code lastCommittedLogId},
 * {@link StackHook}, and {@link SnapshotPolicy} strictly <strong>after</strong>
 * {@code conn.commit()} succeeds. If a commit fails with an ambiguous outcome
 * ({@link UnknownCommitOutcomeException}) or post-commit in-memory/hook application fails, the
 * engine marks itself dirty, rejects all subsequent writes with {@link EngineDirtyException}
 * without touching the database, and requires explicit {@link #rehydrate()} (or
 * {@link #rehydrate(RehydrationSource)}) before resuming.
 *
 * <p>Pass a {@link BoundedUndoRedoStacks} (WBS 5.6) as the {@link StackHook}: it is peeked and
 * mutated only on the writer thread, with mutation strictly after commit. Snapshot triggers (5.8) plug in via
 * {@link ThresholdSnapshotPolicy}, invoked after state/stacks are updated; the policy contains
 * trigger failures so they never dirty the engine.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class CommandManager implements AutoCloseable {

    private static final Duration DEFAULT_CLOSE_TIMEOUT = Duration.ofSeconds(30);

    private record CommittedPosition(EngineState state, long lastLogId) {
    }

    private record DirtyMarker(String reason, UUID failedCommandId, Long attemptedLogId, Throwable cause) {
    }

    private final ExecutorService writer;
    private final AtomicReference<Thread> writerThread = new AtomicReference<>();
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    private final TransactionalWritePath writePath;
    private final StackHook stackHook;
    private final SnapshotPolicy snapshotPolicy;
    private volatile CommittedPosition position;
    private volatile DirtyMarker dirtyMarker;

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

    /**
     * Submits {@code request} to undo the top entry peeked from {@link StackHook#peekUndo()}
     * as a compensating {@code UNDO} row through the transactional write path on the single
     * writer thread (WBS 5.4). In-memory state, last committed {@code log_id}, {@link StackHook},
     * and {@link SnapshotPolicy} are updated strictly after {@code conn.commit()} succeeds.
     *
     * @throws NullPointerException  if {@code request} is {@code null}
     * @throws IllegalStateException if no {@link TransactionalWritePath} was configured
     */
    public CompletableFuture<IdempotencyResult> undo(UndoRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        if (writePath == null) {
            throw new IllegalStateException("CommandManager has no TransactionalWritePath configured");
        }
        return submit(() -> undoOnWriter(request));
    }

    /**
     * Submits {@code request} to redo the top entry peeked from {@link StackHook#peekRedo()}
     * as a re-applied {@code REDO} row through the transactional write path on the single
     * writer thread (WBS 5.5). In-memory state, last committed {@code log_id}, {@link StackHook},
     * and {@link SnapshotPolicy} are updated strictly after {@code conn.commit()} succeeds.
     *
     * @throws NullPointerException  if {@code request} is {@code null}
     * @throws IllegalStateException if no {@link TransactionalWritePath} was configured
     */
    public CompletableFuture<IdempotencyResult> redo(RedoRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        if (writePath == null) {
            throw new IllegalStateException("CommandManager has no TransactionalWritePath configured");
        }
        return submit(() -> redoOnWriter(request));
    }

    /** Returns the latest committed in-memory {@link EngineState}. */
    public EngineState state() {
        return position.state();
    }

    /** Returns the latest committed {@code audit_log.log_id}, or {@code 0} before any commit. */
    public long lastCommittedLogId() {
        return position.lastLogId();
    }

    /** Returns {@code true} when the engine is dirty and rejecting writes until rehydrated. */
    public boolean dirty() {
        return dirtyMarker != null;
    }

    /** Returns the failure that marked the engine dirty, when dirty and a cause was recorded. */
    public Optional<Throwable> dirtyCause() {
        DirtyMarker marker = dirtyMarker;
        return marker == null ? Optional.empty() : Optional.ofNullable(marker.cause());
    }

    /**
     * Explicitly rehydrates in-memory state by replaying the entire {@code audit_log} from
     * genesis ({@code log_id > 0}) on the single writer thread, clearing the dirty marker only
     * after replay completes successfully.
     *
     * @throws IllegalStateException if no {@link TransactionalWritePath} was configured
     */
    public CompletableFuture<RehydratedState> rehydrate() {
        if (writePath == null) {
            throw new IllegalStateException("CommandManager has no TransactionalWritePath configured");
        }
        return rehydrate(this::replayFromAuditLog);
    }

    /**
     * Explicitly rehydrates in-memory state using the supplied {@link RehydrationSource} on the
     * single writer thread, clearing the dirty marker only after {@code source.load()} completes
     * successfully and returns a non-null {@link RehydratedState}.
     *
     * @throws NullPointerException if {@code source} is {@code null}
     */
    public CompletableFuture<RehydratedState> rehydrate(RehydrationSource source) {
        Objects.requireNonNull(source, "source must not be null");
        return submit(() -> rehydrateOnWriter(source));
    }

    private IdempotencyResult executeOnWriter(Command command) throws SQLException {
        requireClean("execute command " + command.commandId());
        try {
            return writePath.execute(
                    position.state(),
                    command,
                    appended -> applyPostCommitOnWriter(EntryKind.DO, appended)
            );
        } catch (UnknownCommitOutcomeException e) {
            markDirtyOnWriter(e.getMessage(), e.commandId(), e.attemptedLogId(), e);
            throw e;
        }
    }

    private IdempotencyResult undoOnWriter(UndoRequest request) throws SQLException {
        requireClean("undo command " + request.commandId());
        OptionalLong targetLogId = stackHook.peekUndo();
        try {
            return writePath.executeUndo(
                    position.state(),
                    targetLogId,
                    request,
                    appended -> applyPostCommitOnWriter(EntryKind.UNDO, appended)
            );
        } catch (UnknownCommitOutcomeException e) {
            markDirtyOnWriter(e.getMessage(), e.commandId(), e.attemptedLogId(), e);
            throw e;
        }
    }

    private IdempotencyResult redoOnWriter(RedoRequest request) throws SQLException {
        requireClean("redo command " + request.commandId());
        OptionalLong targetLogId = stackHook.peekRedo();
        try {
            return writePath.executeRedo(
                    position.state(),
                    targetLogId,
                    request,
                    appended -> applyPostCommitOnWriter(EntryKind.REDO, appended)
            );
        } catch (UnknownCommitOutcomeException e) {
            markDirtyOnWriter(e.getMessage(), e.commandId(), e.attemptedLogId(), e);
            throw e;
        }
    }

    private void applyPostCommitOnWriter(EntryKind kind, IdempotencyResult.Appended appended) {
        try {
            EngineState nextState = StateReducer.apply(position.state(), appended.event());
            position = new CommittedPosition(nextState, appended.logId());
            stackHook.onCommitted(kind, appended.logId());
            if (snapshotPolicy != SnapshotPolicy.NO_OP) {
                snapshotPolicy.afterCommit(new CommittedEntry(
                        appended.logId(),
                        payloadBytes(appended.event()),
                        nextState,
                        stackHook.capturedUndoStack(),
                        stackHook.capturedRedoStack()
                ));
            }
        } catch (Throwable postCommitError) {
            markDirtyOnWriter(
                    "Post-commit in-memory update failed after committing log_id=" + appended.logId(),
                    appended.commandId(),
                    appended.logId(),
                    postCommitError
            );
            throw postCommitError;
        }
    }

    private static long payloadBytes(com.timetravel.replay.domain.events.Event event) {
        try {
            return CanonicalObjectMapper.get().writeValueAsString(event).getBytes(StandardCharsets.UTF_8).length;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot size committed event payload", e);
        }
    }

    private void requireClean(String action) {
        DirtyMarker marker = dirtyMarker;
        if (marker != null) {
            throw new EngineDirtyException(
                    "Engine is dirty and cannot " + action + " until rehydrated: " + marker.reason(),
                    marker.reason(),
                    marker.failedCommandId(),
                    marker.attemptedLogId(),
                    marker.cause()
            );
        }
    }

    private void markDirtyOnWriter(
            String reason,
            UUID failedCommandId,
            Long attemptedLogId,
            Throwable cause
    ) {
        dirtyMarker = new DirtyMarker(reason, failedCommandId, attemptedLogId, cause);
    }

    private RehydratedState rehydrateOnWriter(RehydrationSource source) throws Exception {
        RehydratedState loaded = Objects.requireNonNull(
                source.load(),
                "RehydrationSource.load() must not return null"
        );
        position = new CommittedPosition(loaded.state(), loaded.lastCommittedLogId());
        dirtyMarker = null;
        return loaded;
    }

    private RehydratedState replayFromAuditLog() throws SQLException {
        EngineState replayedState = EngineState.empty();
        long lastLogId = 0L;
        long replayedEntries = 0L;
        try (Stream<AuditLogEntry> stream = writePath.auditLogDao().readAfter(0L)) {
            var iterator = stream.iterator();
            while (iterator.hasNext()) {
                AuditLogEntry entry = iterator.next();
                replayedState = StateReducer.apply(replayedState, entry.event());
                lastLogId = entry.logId();
                replayedEntries++;
            }
        }
        return new RehydratedState(replayedState, lastLogId, replayedEntries);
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
