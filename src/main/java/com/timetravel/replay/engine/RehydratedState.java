package com.timetravel.replay.engine;

import com.timetravel.replay.domain.state.EngineState;

import java.util.Objects;

/**
 * Immutable result returned when {@link CommandManager} rehydrates its in-memory state
 * from authoritative durable history (WBS 5.3; reused by Module 6.1 boot sequence).
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 *
 * @param state              reconstructed immutable {@link EngineState}
 * @param lastCommittedLogId highest committed {@code audit_log.log_id} reflected in {@code state}
 *                           ({@code 0} when the log is empty)
 * @param replayedEntries    number of audit log entries replayed to produce {@code state}
 */
public record RehydratedState(
        EngineState state,
        long lastCommittedLogId,
        long replayedEntries
) {
    /**
     * Validates non-null state and non-negative monotonic log bounds.
     *
     * @throws NullPointerException     if {@code state} is {@code null}
     * @throws IllegalArgumentException if {@code lastCommittedLogId < 0},
     *                                  {@code replayedEntries < 0}, or
     *                                  {@code lastCommittedLogId == 0 && replayedEntries > 0}
     */
    public RehydratedState {
        Objects.requireNonNull(state, "state must not be null");
        if (lastCommittedLogId < 0) {
            throw new IllegalArgumentException(
                    "lastCommittedLogId must be >= 0, got: " + lastCommittedLogId);
        }
        if (replayedEntries < 0) {
            throw new IllegalArgumentException(
                    "replayedEntries must be >= 0, got: " + replayedEntries);
        }
        if (lastCommittedLogId == 0 && replayedEntries > 0) {
            throw new IllegalArgumentException(
                    "lastCommittedLogId must be > 0 when replayedEntries > 0, got replayedEntries="
                            + replayedEntries);
        }
    }

    /** Returns the empty genesis rehydrated state ({@code lastCommittedLogId = 0, replayedEntries = 0}). */
    public static RehydratedState empty() {
        return new RehydratedState(EngineState.empty(), 0L, 0L);
    }

    /**
     * Creates a rehydrated state with {@code replayedEntries = 0} (e.g., loaded directly
     * from a verified snapshot with no tail replay).
     */
    public static RehydratedState of(EngineState state, long lastCommittedLogId) {
        return new RehydratedState(state, lastCommittedLogId, 0L);
    }
}
