package com.timetravel.replay.engine;

import com.timetravel.replay.command.Command;
import com.timetravel.replay.command.IdempotencyGuard;
import com.timetravel.replay.command.IdempotencyResult;
import com.timetravel.replay.command.TxContext;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.projection.ProjectionDao;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Transactional write path for executing commands atomically against MySQL (WBS 5.2–5.3).
 *
 * <p>Owns the JDBC connection and transaction boundary for each command execution:
 * <ol>
 *     <li>Acquires a connection from {@link #dataSource()} and ensures auto-commit is disabled.</li>
 *     <li>Builds a lifecycle-guarded {@link TxContext} carrying the connection and current
 *         committed {@link EngineState}.</li>
 *     <li>Delegates execution, optional projection application, and {@code audit_log} append to
 *         {@code IdempotencyGuard.execute(tx, command, (t, ev) -> projectionDao.apply(t.connection(), ev))}
 *         (or without the projection step when no {@link ProjectionDao} is configured).</li>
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
 * <p>Scope note: undo/redo operations (WBS 5.4–5.5), bounded stacks (WBS 5.6), and snapshot
 * triggers (WBS 5.8) are intentionally outside this class.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class TransactionalWritePath {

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
            result = projectionDao != null
                    ? idempotencyGuard.execute(tx, command, (t, ev) -> projectionDao.apply(t.connection(), ev))
                    : idempotencyGuard.execute(tx, command);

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
