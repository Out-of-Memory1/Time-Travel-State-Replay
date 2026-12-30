package com.timetravel.replay.command;

import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.audit.AuditLogEntry;
import com.timetravel.replay.persistence.audit.NewAuditLogEntry;

import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Wires {@code command_id} idempotency (WBS 4.5) to {@link AuditLogDao} so that resubmitting
 * the same {@code commandId} returns the original {@code log_id} and writes nothing new.
 *
 * <p>Invariants enforced:
 * <ul>
 *     <li><strong>Duplicate check before any work:</strong> {@link #execute(TxContext, Command)}
 *         looks up {@code commandId} via {@link AuditLogDao#findByCommandId(java.sql.Connection, UUID)}
 *         on {@link TxContext#connection()} <em>before</em> calling {@link Command#execute(TxContext)}
 *         or any {@link PreAppendStep}. A hit returns {@link IdempotencyResult.Duplicate}
 *         without locking reads, projection writes, or an {@code INSERT}.</li>
 *     <li><strong>{@code UNIQUE} constraint is the final arbiter:</strong> when the pre-check
 *         misses, {@link AuditLogDao#append} relies on {@code audit_log.command_id UNIQUE}
 *         ({@code ER_DUP_ENTRY 1062}) and resolves an existing {@code log_id} with
 *         {@code SELECT}-only privileges. The returned row is re-read via
 *         {@link AuditLogDao#findById(java.sql.Connection, long)} and compared with the entry
 *         just submitted; a mismatch means a concurrent transaction won the race.</li>
 *     <li><strong>Lost race handling:</strong> if no caller work ran in the transaction, the
 *         race resolves to {@link IdempotencyResult.Duplicate}. If a {@link PreAppendStep}
 *         already ran, {@link DuplicateCommandException} is thrown so the caller rolls back.</li>
 *     <li><strong>Caller-owned transaction:</strong> only {@link TxContext#connection()} (the
 *         lifecycle-guarded view) is used. This class never commits, rolls back, closes, or
 *         reconfigures the connection, and never mutates in-memory state or stacks.</li>
 *     <li><strong>Canonical accessor convention:</strong> declares no {@code get*} or
 *         {@code is*} helper methods.</li>
 * </ul>
 *
 * <p><strong>Note:</strong> the {@code command_id} is the sole idempotency key. A resubmission
 * whose payload differs from the original still resolves to the original row (exposed through
 * {@link IdempotencyResult.Duplicate#original()} for callers that want to compare).
 */
public final class IdempotencyGuard {

    /**
     * In-transaction work to run after {@link Command#execute(TxContext)} succeeds and before
     * the {@code audit_log} append (for example applying the event to the {@code items}
     * projection). Implementations receive the same guarded {@link TxContext} and must not
     * commit, roll back, or close its connection.
     */
    @FunctionalInterface
    public interface PreAppendStep {

        /**
         * @param tx    active guarded transaction context
         * @param event immutable event emitted by the command
         * @throws SQLException if a database operation fails
         */
        void apply(TxContext tx, Event event) throws SQLException;
    }

    private final AuditLogDao auditLogDao;

    /**
     * @throws NullPointerException if {@code auditLogDao} is {@code null}
     */
    public IdempotencyGuard(AuditLogDao auditLogDao) {
        this.auditLogDao = Objects.requireNonNull(auditLogDao, "auditLogDao must not be null");
    }

    /** Returns the backing {@link AuditLogDao}. */
    public AuditLogDao auditLogDao() {
        return auditLogDao;
    }

    /**
     * Looks up the original {@code audit_log} row for {@code commandId} on
     * {@code tx.connection()}.
     *
     * @throws NullPointerException if {@code tx} or {@code commandId} is {@code null}
     * @throws SQLException         if the lookup fails
     */
    public Optional<AuditLogEntry> findOriginal(TxContext tx, UUID commandId) throws SQLException {
        Objects.requireNonNull(tx, "tx must not be null");
        Objects.requireNonNull(commandId, "commandId must not be null");
        return auditLogDao.findByCommandId(tx.connection(), commandId);
    }

    /**
     * Appends {@code entry} idempotently: returns {@link IdempotencyResult.Duplicate} without
     * writing when {@code entry.commandId()} is already logged, otherwise inserts and returns
     * {@link IdempotencyResult.Appended}. Usable for {@code DO}, {@code UNDO}, and {@code REDO}
     * entries.
     *
     * @throws NullPointerException if {@code tx} or {@code entry} is {@code null}
     * @throws SQLException         if a database operation fails
     */
    public IdempotencyResult append(TxContext tx, NewAuditLogEntry entry) throws SQLException {
        Objects.requireNonNull(tx, "tx must not be null");
        Objects.requireNonNull(entry, "entry must not be null");
        Optional<AuditLogEntry> original = findOriginal(tx, entry.commandId());
        if (original.isPresent()) {
            return IdempotencyResult.Duplicate.of(original.get());
        }
        return appendAndVerify(tx, entry);
    }

    /**
     * Executes {@code command} idempotently as a {@code DO} entry with no extra
     * in-transaction work.
     *
     * @see #execute(TxContext, Command, PreAppendStep)
     */
    public IdempotencyResult execute(TxContext tx, Command command) throws SQLException {
        return executeInternal(tx, command, null);
    }

    /**
     * Executes {@code command} idempotently as a {@code DO} entry:
     * <ol>
     *     <li>if {@code command.commandId()} is already logged, returns
     *         {@link IdempotencyResult.Duplicate} without calling {@code command.execute},
     *         {@code step}, or {@code INSERT};</li>
     *     <li>otherwise calls {@code command.execute(tx)}, then {@code step.apply(tx, event)},
     *         then appends {@link NewAuditLogEntry#ofDo(UUID, Event)}.</li>
     * </ol>
     *
     * @throws NullPointerException       if any argument is {@code null} or the command emits {@code null}
     * @throws DuplicateCommandException  if a concurrent transaction logged the same
     *                                    {@code commandId} after {@code step} ran (caller must roll back)
     * @throws SQLException               if a database operation fails
     */
    public IdempotencyResult execute(TxContext tx, Command command, PreAppendStep step) throws SQLException {
        Objects.requireNonNull(step, "step must not be null");
        return executeInternal(tx, command, step);
    }

    private IdempotencyResult executeInternal(TxContext tx, Command command, PreAppendStep step)
            throws SQLException {
        Objects.requireNonNull(tx, "tx must not be null");
        Objects.requireNonNull(command, "command must not be null");
        UUID commandId = Objects.requireNonNull(command.commandId(), "command.commandId() must not be null");

        Optional<AuditLogEntry> original = findOriginal(tx, commandId);
        if (original.isPresent()) {
            return IdempotencyResult.Duplicate.of(original.get());
        }

        Event event = Objects.requireNonNull(command.execute(tx), "command.execute(tx) must not return null");
        if (step != null) {
            step.apply(tx, event);
        }

        IdempotencyResult result = appendAndVerify(tx, NewAuditLogEntry.ofDo(commandId, event));
        if (step != null && result instanceof IdempotencyResult.Duplicate duplicate) {
            throw new DuplicateCommandException(
                    commandId,
                    duplicate.logId(),
                    "command_id " + commandId + " was logged concurrently at log_id " + duplicate.logId()
                            + " after in-transaction work ran; the caller must roll back"
            );
        }
        return result;
    }

    private IdempotencyResult appendAndVerify(TxContext tx, NewAuditLogEntry entry) throws SQLException {
        long logId = auditLogDao.append(tx.connection(), entry);
        AuditLogEntry stored = auditLogDao.findById(tx.connection(), logId).orElseThrow(
                () -> new IllegalStateException(
                        "audit_log row log_id " + logId + " returned by append is not visible on the same connection"
                )
        );
        if (!entry.commandId().equals(stored.commandId())) {
            throw new IllegalStateException(
                    "audit_log row log_id " + logId + " has command_id " + stored.commandId()
                            + " but append was for command_id " + entry.commandId()
            );
        }
        if (sameSubmission(stored, entry)) {
            return new IdempotencyResult.Appended(entry.commandId(), logId, entry.event());
        }
        return IdempotencyResult.Duplicate.of(stored);
    }

    private static boolean sameSubmission(AuditLogEntry stored, NewAuditLogEntry entry) {
        return stored.entryKind() == entry.entryKind()
                && Objects.equals(stored.refLogId(), entry.refLogId())
                && stored.createdAt().equals(entry.createdAt())
                && stored.event().eventId().equals(entry.event().eventId());
    }
}
