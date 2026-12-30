package com.timetravel.replay.engine;

import com.timetravel.replay.domain.state.EngineState;

import java.util.List;
import java.util.Objects;

/**
 * Immutable description of one entry that was just committed, handed to
 * {@link SnapshotPolicy#afterCommit(CommittedEntry)} on the writer thread (WBS 5.8).
 *
 * <p>The state and stacks are the post-commit values, already applied by
 * {@link CommandManager}.
 *
 * @param logId        positive committed {@code audit_log.log_id}
 * @param payloadBytes size in bytes of the canonical UTF-8 event payload that was persisted
 * @param state        immutable in-memory state after applying this entry
 * @param undoStack    undo {@code log_id}s after this entry, top (newest) first
 * @param redoStack    redo {@code log_id}s after this entry, top (newest) first
 */
public record CommittedEntry(
        long logId,
        long payloadBytes,
        EngineState state,
        List<Long> undoStack,
        List<Long> redoStack
) {

    public CommittedEntry {
        if (logId <= 0L) {
            throw new IllegalArgumentException("logId must be > 0, got: " + logId);
        }
        if (payloadBytes < 0L) {
            throw new IllegalArgumentException("payloadBytes must be >= 0, got: " + payloadBytes);
        }
        Objects.requireNonNull(state, "state must not be null");
        undoStack = List.copyOf(Objects.requireNonNull(undoStack, "undoStack must not be null"));
        redoStack = List.copyOf(Objects.requireNonNull(redoStack, "redoStack must not be null"));
    }
}
