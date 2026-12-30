package com.timetravel.replay.engine;

import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.persistence.snapshot.NewSnapshot;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Immutable snapshot request produced by {@link ThresholdSnapshotPolicy} (WBS 5.8). Because the
 * state and stacks are immutable copies, a {@link SnapshotTrigger} may persist it asynchronously.
 *
 * @param lastLogId        the {@code log_id} just committed when the threshold was reached
 * @param state            immutable state as of {@code lastLogId}
 * @param undoStack        undo {@code log_id}s, top (newest) first
 * @param redoStack        redo {@code log_id}s, top (newest) first
 * @param entriesSinceLast committed entries since the previous successful request (inclusive)
 * @param bytesSinceLast   payload bytes since the previous successful request (inclusive)
 */
public record SnapshotRequest(
        long lastLogId,
        EngineState state,
        List<Long> undoStack,
        List<Long> redoStack,
        long entriesSinceLast,
        long bytesSinceLast
) {

    public SnapshotRequest {
        if (lastLogId <= 0L) {
            throw new IllegalArgumentException("lastLogId must be > 0, got: " + lastLogId);
        }
        Objects.requireNonNull(state, "state must not be null");
        undoStack = List.copyOf(Objects.requireNonNull(undoStack, "undoStack must not be null"));
        redoStack = List.copyOf(Objects.requireNonNull(redoStack, "redoStack must not be null"));
        if (entriesSinceLast < 1L || bytesSinceLast < 0L) {
            throw new IllegalArgumentException("invalid counters: " + entriesSinceLast + "/" + bytesSinceLast);
        }
    }

    /** Builds the persistence specification (computes the canonical state hash). */
    public NewSnapshot toNewSnapshot(Instant createdAt) {
        return NewSnapshot.of(lastLogId, state, undoStack, redoStack, createdAt);
    }
}
