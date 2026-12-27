package com.timetravel.replay.persistence.snapshot;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * Thrown when a persisted row in {@code snapshots} fails integrity, bounds,
 * decompression, schema format, JSON structure, or SHA-256 {@code state_hash}
 * verification on load (WBS 3.6, 6.1).
 *
 * <p>Extends {@link IllegalStateException} so callers (such as the WBS 6.1 boot
 * sequence or WBS 7.2 drift-check job) can distinguish a corrupted snapshot row
 * from a transport/connectivity {@link java.sql.SQLException}.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains aligned with project conventions.
 */
public final class CorruptSnapshotException extends IllegalStateException {

    private final Long snapshotId;
    private final Long lastLogId;

    /**
     * Creates a {@link CorruptSnapshotException} without row identifiers.
     */
    public CorruptSnapshotException(String message) {
        this(null, null, message, null);
    }

    /**
     * Creates a {@link CorruptSnapshotException} without row identifiers and with a cause.
     */
    public CorruptSnapshotException(String message, Throwable cause) {
        this(null, null, message, cause);
    }

    /**
     * Creates a {@link CorruptSnapshotException} carrying optional {@code snapshot_id}
     * and {@code last_log_id} diagnostic context.
     */
    public CorruptSnapshotException(Long snapshotId, Long lastLogId, String message, Throwable cause) {
        super(Objects.requireNonNull(message, "message must not be null"), cause);
        this.snapshotId = snapshotId;
        this.lastLogId = lastLogId;
    }

    /**
     * Returns the {@code snapshots.snapshot_id} of the corrupted row, when known.
     */
    public OptionalLong snapshotId() {
        return snapshotId == null ? OptionalLong.empty() : OptionalLong.of(snapshotId);
    }

    /**
     * Returns the {@code snapshots.last_log_id} of the corrupted row, when known.
     */
    public OptionalLong lastLogId() {
        return lastLogId == null ? OptionalLong.empty() : OptionalLong.of(lastLogId);
    }
}
