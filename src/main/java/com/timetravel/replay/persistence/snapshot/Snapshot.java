package com.timetravel.replay.persistence.snapshot;

import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.serialization.StateHasher;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Immutable persisted snapshot row loaded and hash-verified from {@code snapshots}
 * (WBS 3.2, 3.6).
 *
 * <p>{@code lastLogId == 0} represents the reserved genesis/empty-state sentinel
 * before {@code audit_log.log_id = 1}, indicating no prior events precede this
 * baseline.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains safe alongside canonical Jackson serialization conventions.
 *
 * @param snapshotId    strictly positive {@code AUTO_INCREMENT} primary key ({@code BIGINT UNSIGNED})
 * @param lastLogId     audit log high-water mark ({@code >= 0}; {@code 0} = genesis sentinel)
 * @param formatVersion stored snapshot format version ({@code SMALLINT NOT NULL})
 * @param state         decompressed, deserialized, and SHA-256-verified {@link EngineState}
 * @param stateHash     verified 32-byte SHA-256 digest ({@code BINARY(32) NOT NULL})
 * @param undoStack     immutable ordered list of positive {@code log_id}s ({@code <= lastLogId})
 * @param redoStack     immutable ordered list of positive {@code log_id}s ({@code <= lastLogId})
 * @param createdAt     UTC timestamp truncated to microsecond precision ({@code DATETIME(6) NOT NULL})
 */
public record Snapshot(
        long snapshotId,
        long lastLogId,
        int formatVersion,
        EngineState state,
        byte[] stateHash,
        List<Long> undoStack,
        List<Long> redoStack,
        Instant createdAt
) {

    public Snapshot {
        if (snapshotId <= 0) {
            throw new IllegalArgumentException("snapshotId must be > 0, got: " + snapshotId);
        }
        NewSnapshot.validateLastLogId(lastLogId);
        NewSnapshot.validateFormatVersion(formatVersion);
        NewSnapshot.validateEngineState(state);
        stateHash = NewSnapshot.validateAndCloneStateHash(stateHash, state);
        undoStack = NewSnapshot.validateAndCopyStack(undoStack, "undoStack", lastLogId);
        redoStack = NewSnapshot.validateAndCopyStack(redoStack, "redoStack", lastLogId);
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        createdAt = createdAt.truncatedTo(ChronoUnit.MICROS);
    }

    /**
     * Converts this persisted snapshot into an immutable write-side {@link NewSnapshot}
     * preserving all logical snapshot fields.
     */
    public NewSnapshot toNewSnapshot() {
        return new NewSnapshot(
                lastLogId,
                formatVersion,
                state,
                stateHash,
                undoStack,
                redoStack,
                createdAt
        );
    }

    @Override
    public byte[] stateHash() {
        return stateHash.clone();
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Snapshot other)) {
            return false;
        }
        return snapshotId == other.snapshotId
                && lastLogId == other.lastLogId
                && formatVersion == other.formatVersion
                && Objects.equals(state, other.state)
                && Arrays.equals(stateHash, other.stateHash)
                && Objects.equals(undoStack, other.undoStack)
                && Objects.equals(redoStack, other.redoStack)
                && Objects.equals(createdAt, other.createdAt);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(
                snapshotId,
                lastLogId,
                formatVersion,
                state,
                undoStack,
                redoStack,
                createdAt
        );
        result = 31 * result + Arrays.hashCode(stateHash);
        return result;
    }

    @Override
    public String toString() {
        return "Snapshot["
                + "snapshotId=" + snapshotId
                + ", lastLogId=" + lastLogId
                + ", formatVersion=" + formatVersion
                + ", state=" + state
                + ", stateHash=" + StateHasher.toHex(stateHash)
                + ", undoStack=" + undoStack
                + ", redoStack=" + redoStack
                + ", createdAt=" + createdAt
                + ']';
    }
}
