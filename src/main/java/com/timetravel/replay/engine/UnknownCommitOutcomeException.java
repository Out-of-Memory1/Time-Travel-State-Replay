package com.timetravel.replay.engine;

import java.util.Objects;
import java.util.UUID;

/**
 * Thrown by {@link TransactionalWritePath} when a database commit attempt fails and
 * the engine cannot determine whether the transaction committed on the server (WBS 5.3).
 *
 * <p>Because the connection may have dropped after the server committed but before the
 * client received the acknowledgement, callers must never guess whether the write landed.
 * {@link CommandManager} marks itself dirty upon receiving this exception, rejects new
 * writes with {@link EngineDirtyException}, and requires explicit rehydration from the
 * audit log before resuming.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class UnknownCommitOutcomeException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    private final UUID commandId;
    private final long attemptedLogId;

    /**
     * Creates a new unknown-commit-outcome exception carrying the affected command and log ids.
     *
     * @param commandId      non-null idempotency key of the command whose commit outcome is ambiguous
     * @param attemptedLogId positive {@code audit_log.log_id} returned by append before {@code commit()}
     * @param message        non-null failure description
     * @param cause          underlying commit failure (may be {@code null})
     * @throws NullPointerException     if {@code commandId} or {@code message} is {@code null}
     * @throws IllegalArgumentException if {@code attemptedLogId <= 0}
     */
    public UnknownCommitOutcomeException(
            UUID commandId,
            long attemptedLogId,
            String message,
            Throwable cause
    ) {
        super(Objects.requireNonNull(message, "message must not be null"), cause);
        this.commandId = Objects.requireNonNull(commandId, "commandId must not be null");
        if (attemptedLogId <= 0) {
            throw new IllegalArgumentException("attemptedLogId must be > 0, got: " + attemptedLogId);
        }
        this.attemptedLogId = attemptedLogId;
    }

    /** Returns the idempotency key of the command whose commit outcome is unknown. */
    public UUID commandId() {
        return commandId;
    }

    /** Returns the {@code audit_log.log_id} assigned before the ambiguous {@code commit()}. */
    public long attemptedLogId() {
        return attemptedLogId;
    }
}
