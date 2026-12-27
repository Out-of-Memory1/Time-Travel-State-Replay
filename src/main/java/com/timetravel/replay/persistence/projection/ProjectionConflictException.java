package com.timetravel.replay.persistence.projection;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Thrown when applying a domain {@link com.timetravel.replay.domain.events.Event}
 * to the {@code items} read-model projection fails an optimistic concurrency check
 * ({@code WHERE id = ? AND version = ?} affects 0 rows) or encounters a duplicate
 * primary-key conflict on creation (WBS 3.7, 5.2, 5.4).
 *
 * <p>Extends {@link IllegalStateException} so callers can distinguish a logical
 * projection state/version conflict from a JDBC transport or connectivity
 * {@link java.sql.SQLException}.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains aligned with project conventions.
 */
public final class ProjectionConflictException extends IllegalStateException {

    private final UUID itemId;
    private final Long expectedVersion;

    /**
     * Creates a {@link ProjectionConflictException} without item or version context.
     */
    public ProjectionConflictException(String message) {
        this(null, null, message, null);
    }

    /**
     * Creates a {@link ProjectionConflictException} without item or version context and with a cause.
     */
    public ProjectionConflictException(String message, Throwable cause) {
        this(null, null, message, cause);
    }

    /**
     * Creates a {@link ProjectionConflictException} carrying optional {@code itemId}
     * and {@code expectedVersion} diagnostic context.
     */
    public ProjectionConflictException(UUID itemId, Long expectedVersion, String message) {
        this(itemId, expectedVersion, message, null);
    }

    /**
     * Creates a {@link ProjectionConflictException} carrying optional {@code itemId},
     * {@code expectedVersion}, and underlying cause context.
     */
    public ProjectionConflictException(
            UUID itemId,
            Long expectedVersion,
            String message,
            Throwable cause
    ) {
        super(Objects.requireNonNull(message, "message must not be null"), cause);
        this.itemId = itemId;
        this.expectedVersion = expectedVersion;
    }

    /**
     * Returns the identifier of the item involved in the projection conflict, when known.
     */
    public Optional<UUID> itemId() {
        return Optional.ofNullable(itemId);
    }

    /**
     * Returns the expected optimistic concurrency {@code version} that failed to match
     * (or the conflicting item version on duplicate creation), when known.
     */
    public OptionalLong expectedVersion() {
        return expectedVersion == null ? OptionalLong.empty() : OptionalLong.of(expectedVersion);
    }
}
