package com.timetravel.replay.engine;

/**
 * Post-commit snapshot counter/trigger hook invoked after a database transaction
 * commits on the single writer thread (WBS 5.2).
 *
 * <p>Allows the threshold-based snapshot policy (WBS 5.8) to plug in without
 * modifying the transactional write path.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
@FunctionalInterface
public interface SnapshotPolicy {

    /**
     * Default no-op policy used when no snapshot counter or trigger is attached.
     */
    SnapshotPolicy NO_OP = logId -> {
    };

    /**
     * Called strictly after the database transaction for {@code logId} commits.
     *
     * @param logId positive committed {@code audit_log.log_id}
     */
    void afterCommit(long logId);

    /**
     * Richer post-commit callback (WBS 5.8) carrying payload size, post-commit state, and stacks.
     * {@link CommandManager} invokes this overload; the default delegates to
     * {@link #afterCommit(long)} so existing lambda policies keep working.
     */
    default void afterCommit(CommittedEntry entry) {
        afterCommit(entry.logId());
    }
}
