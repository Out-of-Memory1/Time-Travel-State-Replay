package com.timetravel.replay.engine;

import com.timetravel.replay.command.Command;
import com.timetravel.replay.command.DuplicateCommandException;
import com.timetravel.replay.command.IdempotencyGuard;
import com.timetravel.replay.command.IdempotencyResult;
import com.timetravel.replay.command.TxContext;
import com.timetravel.replay.command.UndoNotPossibleException;
import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.audit.AuditLogEntry;
import com.timetravel.replay.persistence.audit.EntryKind;
import com.timetravel.replay.persistence.audit.NewAuditLogEntry;
import com.timetravel.replay.persistence.projection.ProjectionDao;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;

/**
 * Transactional write path for executing commands and compensating undo operations
 * atomically against MySQL (WBS 5.2–5.4).
 *
 * <p>Owns the JDBC connection and transaction boundary for each write operation:
 * <ol>
 *     <li>Acquires a connection from {@link #dataSource()} and ensures auto-commit is disabled.</li>
 *     <li>Builds a lifecycle-guarded {@link TxContext} carrying the connection and current
 *         committed {@link EngineState}.</li>
 *     <li>For commands ({@link #execute}), delegates execution, optional projection application,
 *         and {@code audit_log} append to
 *         {@code IdempotencyGuard.execute(tx, command, (t, ev) -> projectionDao.apply(t.connection(), ev))}
 *         (or without the projection step when no {@link ProjectionDao} is configured).</li>
 *     <li>For undo ({@link #executeUndo}), performs an idempotency check first, loads the
 *         referenced {@code DO}/{@code REDO} row, builds its concrete compensating inverse
 *         {@link Event} stamped with {@link UndoRequest}'s frozen metadata, validates it
 *         against {@link StateReducer#apply(EngineState, Event)} and optional
 *         {@link ProjectionDao#apply(Connection, Event)}, and appends an {@code UNDO} row
 *         carrying {@code ref_log_id} and the concrete {@code event_type},
 *         {@code payload_version}, and canonical {@code payload}.</li>
 *     <li>Commits strictly when a new row was appended; rolls back on duplicates or any failure
 *         so uncommitted writes and locks are released without altering caller memory.</li>
 *     <li>If {@code conn.commit()} throws after {@code audit_log} append, performs a best-effort
 *         rollback (attaching any rollback failure as suppressed on the underlying error) and
 *         throws {@link UnknownCommitOutcomeException} so the engine enters the dirty state and
 *         never guesses whether the commit landed.</li>
 *     <li>Invokes {@code afterCommit} strictly <strong>after</strong> {@code conn.commit()}
 *         succeeds, never on duplicates or rollbacks.</li>
 * </ol>
 *
 * <p>Scope note: redo operations (WBS 5.5), bounded stacks (WBS 5.6), and snapshot triggers
 * (WBS 5.8) are intentionally outside this class.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class TransactionalWritePath {

    @FunctionalInterface
    private interface TxOperation {
        IdempotencyResult apply(TxContext tx) throws SQLException;
    }

    private final DataSource dataSource;
    private final AuditLogDao auditLogDao;
    private final IdempotencyGuard idempotencyGuard;
    private final ProjectionDao projectionDao;

    /**
     * Creates a write path without an optional {@link ProjectionDao}.
     *
     * @throws NullPointerException if {@code dataSource} or {@code auditLogDao} is {@code null}
     */
    public TransactionalWritePath(DataSource dataSource, AuditLogDao auditLogDao) {
        this(dataSource, auditLogDao, null);
    }

    /**
     * Creates a write path wrapping {@code auditLogDao} in an {@link IdempotencyGuard},
     * with an optional {@link ProjectionDao} read model.
     *
     * @param dataSource    pooled JDBC data source for command transactions
     * @param auditLogDao   append-only audit log DAO
     * @param projectionDao optional projection DAO; {@code null} skips projection writes
     * @throws NullPointerException if {@code dataSource} or {@code auditLogDao} is {@code null}
     */
    public TransactionalWritePath(
            DataSource dataSource,
            AuditLogDao auditLogDao,
            ProjectionDao projectionDao
    ) {
        this(
                dataSource,
                new IdempotencyGuard(Objects.requireNonNull(auditLogDao, "auditLogDao must not be null")),
                projectionDao
        );
    }

    /**
     * Creates a write path using the supplied {@link IdempotencyGuard} and optional
     * {@link ProjectionDao}.
     *
     * @param dataSource       pooled JDBC data source for command transactions
     * @param idempotencyGuard idempotency guard owning the {@link AuditLogDao}
     * @param projectionDao    optional projection DAO; {@code null} skips projection writes
     * @throws NullPointerException if {@code dataSource} or {@code idempotencyGuard} is {@code null}
     */
    public TransactionalWritePath(
            DataSource dataSource,
            IdempotencyGuard idempotencyGuard,
            ProjectionDao projectionDao
    ) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.idempotencyGuard = Objects.requireNonNull(idempotencyGuard, "idempotencyGuard must not be null");
        this.auditLogDao = idempotencyGuard.auditLogDao();
        this.projectionDao = projectionDao;
    }

    /** Returns the JDBC {@link DataSource} used to open command transactions. */
    public DataSource dataSource() {
        return dataSource;
    }

    /** Returns the backing {@link AuditLogDao}. */
    public AuditLogDao auditLogDao() {
        return auditLogDao;
    }

    /** Returns the {@link IdempotencyGuard} coordinating command execution and append. */
    public IdempotencyGuard idempotencyGuard() {
        return idempotencyGuard;
    }

    /** Returns the optional {@link ProjectionDao}, if configured. */
    public Optional<ProjectionDao> projectionDao() {
        return Optional.ofNullable(projectionDao);
    }

    /**
     * Executes {@code command} in a single JDBC transaction with a no-op post-commit callback.
     *
     * @see #execute(EngineState, Command, Consumer)
     */
    public IdempotencyResult execute(EngineState currentState, Command command) throws SQLException {
        return execute(currentState, command, ignored -> {
        });
    }

    /**
     * Executes {@code command} in a single JDBC transaction, invoking {@code afterCommit}
     * strictly after {@code conn.commit()} succeeds for a newly appended entry.
     *
     * @param currentState current committed immutable {@link EngineState}
     * @param command      deterministic command to execute
     * @param afterCommit  callback invoked only after a successful commit of an {@link IdempotencyResult.Appended}
     * @return {@link IdempotencyResult.Appended} when committed, or {@link IdempotencyResult.Duplicate}
     *         when {@code command.commandId()} was already logged
     * @throws NullPointerException if any argument is {@code null}
     * @throws SQLException         if opening, executing, committing, or cleaning up the transaction fails
     */
    public IdempotencyResult execute(
            EngineState currentState,
            Command command,
            Consumer<IdempotencyResult.Appended> afterCommit
    ) throws SQLException {
        Objects.requireNonNull(currentState, "currentState must not be null");
        Objects.requireNonNull(command, "command must not be null");
        Objects.requireNonNull(afterCommit, "afterCommit must not be null");

        return runInTransaction(
                currentState,
                tx -> projectionDao != null
                        ? idempotencyGuard.execute(tx, command, (t, ev) -> projectionDao.apply(t.connection(), ev))
                        : idempotencyGuard.execute(tx, command),
                afterCommit
        );
    }

    /**
     * Executes a compensating undo operation in a single JDBC transaction with a no-op
     * post-commit callback (WBS 5.4).
     *
     * @see #executeUndo(EngineState, OptionalLong, UndoRequest, Consumer)
     */
    public IdempotencyResult executeUndo(
            EngineState currentState,
            OptionalLong targetLogId,
            UndoRequest request
    ) throws SQLException {
        return executeUndo(currentState, targetLogId, request, ignored -> {
        });
    }

    /**
     * Executes a compensating undo operation in a single JDBC transaction (WBS 5.4),
     * invoking {@code afterCommit} strictly after {@code conn.commit()} succeeds for a
     * newly appended {@code UNDO} entry.
     *
     * <p>The {@code idempotencyGuard} lookup runs <em>before</em> checking
     * {@code targetLogId.isEmpty()} so retrying an already-committed undo {@code commandId}
     * after the stack became empty still resolves to {@link IdempotencyResult.Duplicate}.
     *
     * @param currentState current committed immutable {@link EngineState}
     * @param targetLogId  peeked top {@code audit_log.log_id} on the undo stack
     * @param request      deterministically frozen undo request carrying {@code commandId},
     *                     {@code actorId}, {@code eventId}, and {@code occurredAt}
     * @param afterCommit  callback invoked only after a successful commit of an {@link IdempotencyResult.Appended}
     * @return {@link IdempotencyResult.Appended} carrying the concrete compensating event when committed,
     *         or {@link IdempotencyResult.Duplicate} when {@code request.commandId()} was already logged
     * @throws NullPointerException      if any argument is {@code null}
     * @throws UndoNotPossibleException  if the stack is empty, {@code targetLogId <= 0}, the referenced
     *                                   row is missing or is itself an {@code UNDO}, the event cannot be
     *                                   inverted as a single event, or applying the inverse conflicts with
     *                                   {@code currentState}
     * @throws DuplicateCommandException if a concurrent transaction logged {@code request.commandId()}
     *                                   after the projection update ran (transaction is rolled back)
     * @throws UnknownCommitOutcomeException if {@code conn.commit()} fails after {@code audit_log} append
     * @throws SQLException              if opening, executing, committing, or cleaning up the transaction fails
     */
    public IdempotencyResult executeUndo(
            EngineState currentState,
            OptionalLong targetLogId,
            UndoRequest request,
            Consumer<IdempotencyResult.Appended> afterCommit
    ) throws SQLException {
        Objects.requireNonNull(currentState, "currentState must not be null");
        Objects.requireNonNull(targetLogId, "targetLogId must not be null");
        Objects.requireNonNull(request, "request must not be null");
        Objects.requireNonNull(afterCommit, "afterCommit must not be null");

        return runInTransaction(currentState, tx -> {
            // 1. Idempotency pre-check first (handles retries even after the stack is empty).
            Optional<AuditLogEntry> existing = idempotencyGuard.findOriginal(tx, request.commandId());
            if (existing.isPresent()) {
                return IdempotencyResult.Duplicate.of(existing.get());
            }

            // 2. Validate peeked target log_id.
            if (targetLogId.isEmpty()) {
                throw new UndoNotPossibleException("Undo stack is empty");
            }
            long refLogId = targetLogId.getAsLong();
            if (refLogId <= 0) {
                throw new UndoNotPossibleException(
                        refLogId,
                        "Undo target log_id must be > 0, got: " + refLogId
                );
            }

            // 3. Load referenced audit_log row on the active transaction connection.
            AuditLogEntry referenced = auditLogDao.findById(tx.connection(), refLogId).orElseThrow(
                    () -> new UndoNotPossibleException(
                            refLogId,
                            "Cannot undo: audit_log entry not found for log_id=" + refLogId
                    )
            );

            // 4. Reject re-inverting an UNDO entry (DO and REDO entries are valid undo targets).
            if (referenced.entryKind() == EntryKind.UNDO) {
                throw new UndoNotPossibleException(
                        refLogId,
                        "Cannot undo an UNDO audit_log entry at log_id=" + refLogId
                );
            }

            // 5. Build concrete compensating inverse event stamped with request metadata.
            Event inverse;
            try {
                inverse = referenced.event().inverse();
            } catch (UnsupportedOperationException | IllegalArgumentException e) {
                throw new UndoNotPossibleException(
                        refLogId,
                        "Cannot construct compensating inverse event for log_id=" + refLogId
                                + ": " + e.getMessage(),
                        e
                );
            }
            Event compensating = stampUndoMetadata(inverse, request);

            // 6. Pure state precondition check before any DB write.
            try {
                StateReducer.apply(currentState, compensating);
            } catch (IllegalStateException e) {
                throw new UndoNotPossibleException(
                        refLogId,
                        "Undo conflict for log_id=" + refLogId + ": " + e.getMessage(),
                        e
                );
            }

            // 7. Optional projection update (optimistic concurrency conflict rolls back).
            if (projectionDao != null) {
                projectionDao.apply(tx.connection(), compensating);
            }

            // 8. Append compensating UNDO entry storing concrete event_type, payload_version, and payload.
            NewAuditLogEntry undoEntry = NewAuditLogEntry.ofUndo(
                    request.commandId(),
                    refLogId,
                    compensating,
                    request.occurredAt()
            );
            IdempotencyResult result = idempotencyGuard.append(tx, undoEntry);

            // 9. Lost concurrent race guard when projection work already ran.
            if (projectionDao != null && result instanceof IdempotencyResult.Duplicate duplicate) {
                throw new DuplicateCommandException(
                        request.commandId(),
                        duplicate.logId(),
                        "command_id " + request.commandId() + " was logged concurrently at log_id "
                                + duplicate.logId() + " after projection update ran; the caller must roll back"
                );
            }

            return result;
        }, afterCommit);
    }

    private static Event stampUndoMetadata(Event inverse, UndoRequest request) {
        return switch (inverse) {
            case ItemCreated created -> new ItemCreated(
                    request.eventId(),
                    created.targetId(),
                    request.actorId(),
                    request.occurredAt(),
                    created.payloadVersion(),
                    created.item()
            );
            case ItemUpdated updated -> new ItemUpdated(
                    request.eventId(),
                    updated.targetId(),
                    request.actorId(),
                    request.occurredAt(),
                    updated.payloadVersion(),
                    updated.before(),
                    updated.after()
            );
            case ItemDeleted deleted -> new ItemDeleted(
                    request.eventId(),
                    deleted.targetId(),
                    request.actorId(),
                    request.occurredAt(),
                    deleted.payloadVersion(),
                    deleted.deletedSubtree()
            );
        };
    }

    private IdempotencyResult runInTransaction(
            EngineState currentState,
            TxOperation operation,
            Consumer<IdempotencyResult.Appended> afterCommit
    ) throws SQLException {
        Connection conn = dataSource.getConnection();
        boolean commitAttempted = false;
        boolean committed = false;
        boolean autoCommitRead = false;
        boolean originalAutoCommit = false;
        Throwable primaryError = null;
        SQLException cleanupError = null;
        IdempotencyResult result = null;

        try {
            originalAutoCommit = conn.getAutoCommit();
            autoCommitRead = true;
            if (originalAutoCommit) {
                conn.setAutoCommit(false);
            }

            TxContext tx = TxContext.of(conn, currentState);
            result = operation.apply(tx);

            if (result instanceof IdempotencyResult.Appended) {
                commitAttempted = true;
                conn.commit();
                committed = true;
            } else {
                conn.rollback();
            }
        } catch (Throwable t) {
            if (commitAttempted && !committed && result instanceof IdempotencyResult.Appended appended) {
                try {
                    conn.rollback();
                } catch (SQLException rollbackEx) {
                    t.addSuppressed(rollbackEx);
                }
                UnknownCommitOutcomeException unknown = new UnknownCommitOutcomeException(
                        appended.commandId(),
                        appended.logId(),
                        "Commit outcome is unknown for command " + appended.commandId()
                                + " (attempted log_id=" + appended.logId()
                                + "); engine must be rehydrated",
                        t
                );
                primaryError = unknown;
                throw unknown;
            }
            primaryError = t;
            if (!committed) {
                try {
                    conn.rollback();
                } catch (SQLException rollbackEx) {
                    t.addSuppressed(rollbackEx);
                }
            }
            throw t;
        } finally {
            if (autoCommitRead && originalAutoCommit) {
                try {
                    conn.setAutoCommit(true);
                } catch (SQLException restoreEx) {
                    if (primaryError != null) {
                        primaryError.addSuppressed(restoreEx);
                    } else {
                        cleanupError = restoreEx;
                    }
                }
            }
            try {
                conn.close();
            } catch (SQLException closeEx) {
                if (primaryError != null) {
                    primaryError.addSuppressed(closeEx);
                } else if (cleanupError != null) {
                    cleanupError.addSuppressed(closeEx);
                } else {
                    cleanupError = closeEx;
                }
            }
        }

        if (committed && result instanceof IdempotencyResult.Appended appended) {
            afterCommit.accept(appended);
        }
        if (cleanupError != null) {
            throw cleanupError;
        }
        return result;
    }
}
