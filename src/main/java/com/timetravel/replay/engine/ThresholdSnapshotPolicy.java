package com.timetravel.replay.engine;

import java.util.Objects;
import java.util.Optional;

/**
 * {@link SnapshotPolicy} that raises a {@link SnapshotRequest} when committed entries since the
 * last successful request reach {@code countThreshold} (N) or their payload bytes reach
 * {@code bytesThreshold} (B) (WBS 5.8).
 *
 * <p>Invoked by {@link CommandManager} only on the single writer thread, strictly after commit
 * and after state/stacks were updated; it is therefore not synchronized. Counters reset only when
 * the trigger accepts the request. If the trigger throws an {@link Exception}, it is recorded
 * ({@link #failureCount()}, {@link #lastFailure()}), counters keep accumulating so the next commit
 * retries, and nothing propagates, so state, stacks and the dirty flag are untouched. {@link Error}s
 * propagate. Use {@link #reset(long, long)} after rehydration to rebuild the counters.
 *
 * <p>No {@code get*} or {@code is*} methods are declared.
 */
public final class ThresholdSnapshotPolicy implements SnapshotPolicy {

    private final long countThreshold;
    private final long bytesThreshold;
    private final SnapshotTrigger trigger;

    private volatile long entries;
    private volatile long bytes;
    private volatile long triggers;
    private volatile long failures;
    private volatile Exception lastFailure;

    /**
     * @param countThreshold N, positive ({@link Long#MAX_VALUE} effectively disables)
     * @param bytesThreshold B, positive ({@link Long#MAX_VALUE} effectively disables)
     * @param trigger        request sink
     */
    public ThresholdSnapshotPolicy(long countThreshold, long bytesThreshold, SnapshotTrigger trigger) {
        if (countThreshold <= 0L) {
            throw new IllegalArgumentException("countThreshold must be positive: " + countThreshold);
        }
        if (bytesThreshold <= 0L) {
            throw new IllegalArgumentException("bytesThreshold must be positive: " + bytesThreshold);
        }
        this.countThreshold = countThreshold;
        this.bytesThreshold = bytesThreshold;
        this.trigger = Objects.requireNonNull(trigger, "trigger must not be null");
    }

    @Override
    public void afterCommit(long logId) {
        throw new UnsupportedOperationException(
                "ThresholdSnapshotPolicy needs state and payload size; use afterCommit(CommittedEntry)");
    }

    @Override
    public void afterCommit(CommittedEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        entries = saturatingAdd(entries, 1L);
        bytes = saturatingAdd(bytes, entry.payloadBytes());
        if (entries < countThreshold && bytes < bytesThreshold) {
            return;
        }
        SnapshotRequest request = new SnapshotRequest(
                entry.logId(), entry.state(), entry.undoStack(), entry.redoStack(), entries, bytes);
        try {
            trigger.request(request);
        } catch (Exception e) {
            failures++;
            lastFailure = e;
            return;
        }
        triggers++;
        entries = 0L;
        bytes = 0L;
    }

    /** Sets the counters, e.g. after rehydration from the entries since the latest snapshot. */
    public void reset(long entriesSinceSnapshot, long bytesSinceSnapshot) {
        if (entriesSinceSnapshot < 0L || bytesSinceSnapshot < 0L) {
            throw new IllegalArgumentException("counters must be >= 0");
        }
        entries = entriesSinceSnapshot;
        bytes = bytesSinceSnapshot;
    }

    public long countThreshold() {
        return countThreshold;
    }

    public long bytesThreshold() {
        return bytesThreshold;
    }

    public long entriesSinceSnapshot() {
        return entries;
    }

    public long bytesSinceSnapshot() {
        return bytes;
    }

    /** Number of requests accepted by the trigger. */
    public long triggerCount() {
        return triggers;
    }

    /** Number of requests the trigger rejected with an exception. */
    public long failureCount() {
        return failures;
    }

    public Optional<Exception> lastFailure() {
        return Optional.ofNullable(lastFailure);
    }

    private static long saturatingAdd(long a, long b) {
        long r = a + b;
        return r < 0L ? Long.MAX_VALUE : r;
    }
}
