package com.timetravel.replay.command;

import com.timetravel.replay.domain.events.Event;

import java.sql.SQLException;
import java.util.UUID;

/**
 * Contract for deterministic domain write commands executed within a caller-managed
 * transaction context (WBS 4.1).
 *
 * <p>Execution semantics and invariants:
 * <ul>
 *     <li><strong>Idempotency &amp; actor metadata:</strong> every command carries a
 *         non-null application-supplied {@link #commandId()} mapped to
 *         {@code audit_log.command_id} ({@code BINARY(16) NOT NULL UNIQUE},
 *         WBS 3.1, 4.5) and a non-blank {@link #actorId()} mapped to
 *         {@code audit_log.actor_id} ({@code VARCHAR(64) NOT NULL}).</li>
 *     <li><strong>Caller-owned transaction boundaries:</strong> implementations of
 *         {@link #execute(TxContext)} may read or lock rows (for example,
 *         {@code SELECT ... FOR UPDATE}) on {@link TxContext#connection()} and inspect
 *         the pre-command {@link TxContext#state()}, but must never commit, roll back,
 *         close, or reconfigure the JDBC {@link java.sql.Connection}.</li>
 *     <li><strong>Side-effect-free event emission:</strong> {@link #execute(TxContext)}
 *         validates preconditions and returns the single immutable domain {@link Event}
 *         describing the transition without appending to {@code audit_log}, writing to
 *         projections/snapshots, or mutating in-memory state; persistence, commit, and
 *         post-commit memory updates remain owned by the single-writer engine (WBS 5.2).</li>
 * </ul>
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so concrete command
 * records remain aligned with project conventions.
 */
public interface Command {

    /**
     * Returns the unique application-supplied idempotency key for this command,
     * mapped to {@code audit_log.command_id} ({@code BINARY(16) NOT NULL UNIQUE}).
     */
    UUID commandId();

    /**
     * Returns the non-blank identifier of the actor initiating this command,
     * mapped to {@code audit_log.actor_id} ({@code VARCHAR(64) NOT NULL}).
     */
    String actorId();

    /**
     * Validates command preconditions against {@code tx} (including any locking reads
     * on {@link TxContext#connection()}) and returns the resulting immutable domain
     * {@link Event} without committing, rolling back, closing the connection, or
     * mutating in-memory state.
     *
     * @param tx active transaction context carrying the guarded JDBC connection
     *           and current committed {@link com.timetravel.replay.domain.state.EngineState}
     * @return non-null immutable domain {@link Event} emitted by this command
     * @throws NullPointerException if {@code tx} is {@code null}
     * @throws SQLException         if a database query or locking read on {@code tx.connection()} fails
     */
    Event execute(TxContext tx) throws SQLException;
}
