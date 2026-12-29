package com.timetravel.replay.command;

import java.util.Objects;
import java.util.Optional;

/**
 * Thrown when a command's input or the current state violates a business or
 * structural precondition (for example a blank name, an unknown parent, or a
 * duplicate item id) (WBS 4.4).
 *
 * <p>Extends {@link IllegalArgumentException} so it stays compatible with callers that
 * already handle the validation failures raised by the concrete commands.
 *
 * <p><strong>Failure invariant:</strong> this exception carries only immutable
 * diagnostics (a {@link String} field name). It never references engine state, stacks,
 * or the transaction {@link java.sql.Connection}; raising it never mutates in-memory
 * state or the undo/redo stacks.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class ValidationException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    private final String field;

    /** Creates a validation failure without field context. */
    public ValidationException(String message) {
        this(null, message, null);
    }

    /** Creates a validation failure without field context and with a cause. */
    public ValidationException(String message, Throwable cause) {
        this(null, message, cause);
    }

    /** Creates a validation failure for the named {@code field} (may be {@code null}). */
    public ValidationException(String field, String message) {
        this(field, message, null);
    }

    /**
     * Creates a validation failure for the named {@code field} (may be {@code null}) with a cause.
     *
     * @throws NullPointerException if {@code message} is {@code null}
     */
    public ValidationException(String field, String message, Throwable cause) {
        super(Objects.requireNonNull(message, "message must not be null"), cause);
        this.field = field;
    }

    /** Returns the name of the offending field, when known. */
    public Optional<String> field() {
        return Optional.ofNullable(field);
    }
}
