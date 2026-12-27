package com.timetravel.replay.persistence.snapshot;

import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.StateHasher;

import java.security.MessageDigest;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable write-side specification for persisting a state snapshot to
 * {@code snapshots} via {@link SnapshotStore#save(java.sql.Connection, NewSnapshot)}
 * (WBS 3.2, 3.6).
 *
 * <p>{@code lastLogId == 0} is supported as the reserved genesis/empty-state
 * sentinel before {@code audit_log.log_id = 1} (with no foreign key to
 * {@code audit_log}). Every entry in {@code undoStack} and {@code redoStack}
 * must reference a committed positive {@code log_id} in {@code [1, lastLogId]},
 * and {@code stateHash} must match {@link StateHasher#sha256Bytes(EngineState)}.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains safe alongside canonical Jackson serialization conventions.
 *
 * @param lastLogId     audit log position ({@code >= 0}; {@code 0} = genesis/empty-state sentinel)
 * @param formatVersion snapshot format version mapped to {@code snapshots.format_version} ({@code SMALLINT})
 * @param state         immutable aggregate state to serialize and gzip-compress into {@code state_blob}
 * @param stateHash     32-byte canonical SHA-256 digest of {@code state} ({@code BINARY(32)})
 * @param undoStack     immutable ordered list of positive {@code log_id}s ({@code <= lastLogId})
 * @param redoStack     immutable ordered list of positive {@code log_id}s ({@code <= lastLogId})
 * @param createdAt     app-frozen UTC timestamp truncated to microsecond precision for {@code DATETIME(6)}
 */
public record NewSnapshot(
        long lastLogId,
        int formatVersion,
        EngineState state,
        byte[] stateHash,
        List<Long> undoStack,
        List<Long> redoStack,
        Instant createdAt
) {

    public NewSnapshot {
        validateLastLogId(lastLogId);
        validateFormatVersion(formatVersion);
        validateEngineState(state);
        stateHash = validateAndCloneStateHash(stateHash, state);
        undoStack = validateAndCopyStack(undoStack, "undoStack", lastLogId);
        redoStack = validateAndCopyStack(redoStack, "redoStack", lastLogId);
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        createdAt = createdAt.truncatedTo(ChronoUnit.MICROS);
    }

    /**
     * Creates a genesis/empty-state snapshot specification using sentinel
     * {@code lastLogId = 0}, {@link SnapshotStore#CURRENT_FORMAT_VERSION},
     * {@link EngineState#empty()}, empty undo/redo stacks, and {@code createdAt}.
     */
    public static NewSnapshot genesis(Instant createdAt) {
        return of(
                SnapshotStore.GENESIS_LAST_LOG_ID,
                SnapshotStore.CURRENT_FORMAT_VERSION,
                EngineState.empty(),
                List.of(),
                List.of(),
                createdAt
        );
    }

    /**
     * Creates a snapshot specification at {@link SnapshotStore#CURRENT_FORMAT_VERSION},
     * computing {@code stateHash} deterministically via {@link StateHasher#sha256Bytes(EngineState)}.
     */
    public static NewSnapshot of(
            long lastLogId,
            EngineState state,
            List<Long> undoStack,
            List<Long> redoStack,
            Instant createdAt
    ) {
        return of(
                lastLogId,
                SnapshotStore.CURRENT_FORMAT_VERSION,
                state,
                undoStack,
                redoStack,
                createdAt
        );
    }

    /**
     * Creates a snapshot specification with an explicit {@code formatVersion},
     * computing {@code stateHash} deterministically via {@link StateHasher#sha256Bytes(EngineState)}.
     */
    public static NewSnapshot of(
            long lastLogId,
            int formatVersion,
            EngineState state,
            List<Long> undoStack,
            List<Long> redoStack,
            Instant createdAt
    ) {
        Objects.requireNonNull(state, "state must not be null");
        return new NewSnapshot(
                lastLogId,
                formatVersion,
                state,
                StateHasher.sha256Bytes(state),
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
        if (!(obj instanceof NewSnapshot other)) {
            return false;
        }
        return lastLogId == other.lastLogId
                && formatVersion == other.formatVersion
                && Objects.equals(state, other.state)
                && Arrays.equals(stateHash, other.stateHash)
                && Objects.equals(undoStack, other.undoStack)
                && Objects.equals(redoStack, other.redoStack)
                && Objects.equals(createdAt, other.createdAt);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(lastLogId, formatVersion, state, undoStack, redoStack, createdAt);
        result = 31 * result + Arrays.hashCode(stateHash);
        return result;
    }

    @Override
    public String toString() {
        return "NewSnapshot["
                + "lastLogId=" + lastLogId
                + ", formatVersion=" + formatVersion
                + ", state=" + state
                + ", stateHash=" + StateHasher.toHex(stateHash)
                + ", undoStack=" + undoStack
                + ", redoStack=" + redoStack
                + ", createdAt=" + createdAt
                + ']';
    }

    static void validateLastLogId(long lastLogId) {
        if (lastLogId < 0) {
            throw new IllegalArgumentException("lastLogId must be >= 0, got: " + lastLogId);
        }
    }

    static void validateFormatVersion(int formatVersion) {
        if (formatVersion < 1 || formatVersion > Short.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "formatVersion must fit MySQL SMALLINT [1, " + Short.MAX_VALUE
                            + "], got: " + formatVersion
            );
        }
    }

    static void validateEngineState(EngineState state) {
        Objects.requireNonNull(state, "state must not be null");
        for (Map.Entry<UUID, ItemState> entry : state.items().entrySet()) {
            UUID key = entry.getKey();
            ItemState item = entry.getValue();
            if (!key.equals(item.id())) {
                throw new IllegalArgumentException(
                        "EngineState item map key (" + key + ") does not match ItemState.id() ("
                                + item.id() + ")"
                );
            }
        }
    }

    static byte[] validateAndCloneStateHash(byte[] stateHash, EngineState state) {
        Objects.requireNonNull(stateHash, "stateHash must not be null");
        if (stateHash.length != SnapshotStore.SHA256_BINARY_LENGTH) {
            throw new IllegalArgumentException(
                    "stateHash must be " + SnapshotStore.SHA256_BINARY_LENGTH
                            + " bytes (BINARY(32)), got: " + stateHash.length
            );
        }
        byte[] expectedHash = StateHasher.sha256Bytes(state);
        if (!MessageDigest.isEqual(stateHash, expectedHash)) {
            throw new IllegalArgumentException(
                    "stateHash does not match canonical SHA-256 of state: expected "
                            + StateHasher.toHex(expectedHash)
                            + ", got " + StateHasher.toHex(stateHash)
            );
        }
        return stateHash.clone();
    }

    static List<Long> validateAndCopyStack(List<Long> stack, String fieldName, long lastLogId) {
        Objects.requireNonNull(stack, fieldName + " must not be null");
        List<Long> copied = List.copyOf(stack);
        for (Long entryLogId : copied) {
            if (entryLogId <= 0) {
                throw new IllegalArgumentException(
                        fieldName + " entries must be positive log_ids (> 0), got: " + entryLogId
                );
            }
            if (entryLogId > lastLogId) {
                throw new IllegalArgumentException(
                        fieldName + " entry (" + entryLogId
                                + ") must not exceed snapshot lastLogId (" + lastLogId + ")"
                );
            }
        }
        return copied;
    }
}
