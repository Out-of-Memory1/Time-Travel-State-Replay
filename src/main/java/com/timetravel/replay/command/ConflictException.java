package com.timetravel.replay.command;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Thrown when an optimistic-concurrency check fails because the {@code expectedVersion}
 * supplied by a command does not match the live item version (version mismatch) (WBS 4.4).
 *
 * <p>Extends {@link IllegalStateException} so it stays compatible with callers that
 * already handle the version-mismatch failures raised by the concrete commands.
 *
 * <p><strong>Failure invariant:</strong> carries only immutable diagnostics
 * ({@link UUID}, {@code long} versions). It never references engine state, stacks, or the
 * {@link java.sql.Connection}; raising it never mutates in-memory state or the undo/redo
 * stacks.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
public final class ConflictException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    private final UUID itemId;
    private final Long expectedVersion;
    private final Long actualVersion;

    /** Creates a conflict without diagnostic context. */
    public ConflictException(String message) {
        this(null, null, null, message, null);
    }

    /** Creates a conflict without diagnostic context and with a cause. */
    public ConflictException(String message, Throwable cause) {
        this(null, null, null, message, cause);
    }

    /** Creates a version-mismatch conflict for {@code itemId}. */
    public ConflictException(UUID itemId, long expectedVersion, long actualVersion, String message) {
        this(itemId, expectedVersion, actualVersion, message, null);
    }

    /**
     * Creates a version-mismatch conflict with optional diagnostics and cause.
     *
     * @throws NullPointerException if {@code message} is {@code null}
     */
    public ConflictException(
            UUID itemId,
            Long expectedVersion,
            Long actualVersion,
            String message,
            Throwable cause
    ) {
        super(Objects.requireNonNull(message, "message must not be null"), cause);
        this.itemId = itemId;
        this.expectedVersion = expectedVersion;
        this.actualVersion = actualVersion;
    }

    /** Returns the conflicting item id, when known. */
    public Optional<UUID> itemId() {
        return Optional.ofNullable(itemId);
    }

    /** Returns the version the command expected, when known. */
    public OptionalLong expectedVersion() {
        return expectedVersion == null ? OptionalLong.empty() : OptionalLong.of(expectedVersion);
    }

    /** Returns the live version found under lock, when known. */
    public OptionalLong actualVersion() {
        return actualVersion == null ? OptionalLong.empty() : OptionalLong.of(actualVersion);
    }
}
