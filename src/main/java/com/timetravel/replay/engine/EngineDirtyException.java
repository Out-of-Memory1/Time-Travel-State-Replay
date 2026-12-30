package com.timetravel.replay.engine;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Thrown by {@link CommandManager} when a write is rejected because the engine is marked
 * dirty following an ambiguous commit outcome or post-commit failure (WBS 5.3).
 *
 * <p>No new writes are accepted until explicit rehydration succeeds and clears the dirty
 * marker.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class EngineDirtyException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    private final String reason;
    private final UUID failedCommandId;
    private final Long attemptedLogId;

    /**
     * Creates a dirty-engine exception using {@code message} as both the exception message
     * and the dirty reason, with no command or log id context.
     *
     * @throws NullPointerException     if {@code message} is {@code null}
     * @throws IllegalArgumentException if {@code message} is blank
     */
    public EngineDirtyException(String message) {
        this(message, message, null, null, null);
    }

    /**
     * Creates a dirty-engine exception carrying immutable diagnostic context about what
     * originally marked the engine dirty.
     *
     * @param message         non-null exception message
     * @param reason          non-null, non-blank explanation of why the engine is dirty
     * @param failedCommandId optional command id associated with the dirtying failure
     * @param attemptedLogId  optional positive {@code audit_log.log_id} associated with the failure
     * @param cause           optional underlying failure cause
     * @throws NullPointerException     if {@code message} or {@code reason} is {@code null}
     * @throws IllegalArgumentException if {@code reason} is blank or {@code attemptedLogId <= 0}
     */
    public EngineDirtyException(
            String message,
            String reason,
            UUID failedCommandId,
            Long attemptedLogId,
            Throwable cause
    ) {
        super(Objects.requireNonNull(message, "message must not be null"), cause);
        Objects.requireNonNull(reason, "reason must not be null");
        if (reason.isBlank()) {
            throw new IllegalArgumentException("reason must not be blank");
        }
        if (attemptedLogId != null && attemptedLogId <= 0) {
            throw new IllegalArgumentException("attemptedLogId must be > 0, got: " + attemptedLogId);
        }
        this.reason = reason;
        this.failedCommandId = failedCommandId;
        this.attemptedLogId = attemptedLogId;
    }

    /** Returns the reason the engine entered the dirty state. */
    public String reason() {
        return reason;
    }

    /** Returns the command id that caused the dirty state, when known. */
    public Optional<UUID> failedCommandId() {
        return Optional.ofNullable(failedCommandId);
    }

    /** Returns the attempted {@code audit_log.log_id} that caused the dirty state, when known. */
    public OptionalLong attemptedLogId() {
        return attemptedLogId == null ? OptionalLong.empty() : OptionalLong.of(attemptedLogId);
    }
}
