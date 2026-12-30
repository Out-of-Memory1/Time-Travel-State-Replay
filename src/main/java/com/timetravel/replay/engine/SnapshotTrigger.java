package com.timetravel.replay.engine;

/**
 * Sink for snapshot requests raised by {@link ThresholdSnapshotPolicy} on the writer thread
 * (WBS 5.8). Implementations should hand the immutable request off (e.g. to an executor) and
 * return quickly. A thrown {@link Exception} is contained by the policy and never affects
 * committed state, stacks, or the engine's dirty flag.
 */
@FunctionalInterface
public interface SnapshotTrigger {

    /** Requests that {@code request} be persisted as a snapshot. */
    void request(SnapshotRequest request) throws Exception;
}
