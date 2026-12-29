package com.timetravel.replay.command;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * Thrown when an undo (or redo) cannot be performed, for example because the undo
 * stack is empty or the inverse of a logged event no longer applies to the current
 * state (WBS 4.4).
 *
 * <p>Extends {@link IllegalStateException}: the request is valid but the current state
 * cannot honour it.
 *
 * <p><strong>Failure invariant:</strong> carries only an immutable optional
 * {@code audit_log.log_id}. It never references engine state or stacks; raising it
 * leaves memory and the undo/redo stacks untouched.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class UndoNotPossibleException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    private final Long logId;

    /** Creates an exception without log-entry context. */
    public UndoNotPossibleException(String message) {
        this(null, message, null);
    }

    /** Creates an exception without log-entry context and with a cause. */
    public UndoNotPossibleException(String message, Throwable cause) {
        this(null, message, cause);
    }

    /** Creates an exception for the log entry {@code logId} that could not be undone. */
    public UndoNotPossibleException(long logId, String message) {
        this(Long.valueOf(logId), message, null);
    }

    /**
     * Creates an exception with optional {@code logId} and cause.
     *
     * @throws NullPointerException if {@code message} is {@code null}
     */
    public UndoNotPossibleException(Long logId, String message, Throwable cause) {
        super(Objects.requireNonNull(message, "message must not be null"), cause);
        this.logId = logId;
    }

    /** Returns the {@code audit_log.log_id} that could not be undone, when known. */
    public OptionalLong logId() {
        return logId == null ? OptionalLong.empty() : OptionalLong.of(logId);
    }
}
