package com.timetravel.replay.command;

import java.util.Objects;
import java.util.UUID;

/**
 * Thrown by {@link IdempotencyGuard} when a concurrent transaction committed the same
 * {@code command_id} after the duplicate pre-check, but only after caller-supplied
 * in-transaction work (for example a projection update) already ran (WBS 4.5).
 *
 * <p>The {@code audit_log} {@code UNIQUE} constraint guaranteed that no second row was
 * written, but other statements in the caller's transaction may have been. The caller owns
 * the transaction and <strong>must roll it back</strong>; resubmitting the command afterwards
 * resolves to {@link IdempotencyResult.Duplicate} carrying {@link #originalLogId()}.
 *
 * <p>Extends {@link IllegalStateException}. Carries only immutable diagnostics and never
 * references engine state, stacks, or the {@link java.sql.Connection}.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class DuplicateCommandException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    private final UUID commandId;
    private final long originalLogId;

    /**
     * @throws NullPointerException     if {@code commandId} or {@code message} is {@code null}
     * @throws IllegalArgumentException if {@code originalLogId <= 0}
     */
    public DuplicateCommandException(UUID commandId, long originalLogId, String message) {
        super(Objects.requireNonNull(message, "message must not be null"));
        this.commandId = Objects.requireNonNull(commandId, "commandId must not be null");
        if (originalLogId <= 0) {
            throw new IllegalArgumentException("originalLogId must be > 0, got: " + originalLogId);
        }
        this.originalLogId = originalLogId;
    }

    /** Returns the duplicated idempotency key. */
    public UUID commandId() {
        return commandId;
    }

    /** Returns the {@code log_id} of the row that already owns {@link #commandId()}. */
    public long originalLogId() {
        return originalLogId;
    }
}
