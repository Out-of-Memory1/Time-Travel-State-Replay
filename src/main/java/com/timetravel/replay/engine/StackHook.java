package com.timetravel.replay.engine;

import com.timetravel.replay.persistence.audit.EntryKind;

/**
 * Post-commit notification hook invoked after a database transaction commits
 * on the single writer thread (WBS 5.2).
 *
 * <p>Allows the bounded undo/redo stack implementation (WBS 5.6) to plug in
 * without modifying the transactional write path.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 */
@FunctionalInterface
public interface StackHook {

    /**
     * Default no-op hook used when no undo/redo stack listener is attached.
     */
    StackHook NO_OP = (kind, logId) -> {
    };

    /**
     * Called strictly after the database transaction for {@code logId} commits.
     *
     * @param kind  entry kind that was committed ({@code DO}, {@code UNDO}, or {@code REDO})
     * @param logId positive committed {@code audit_log.log_id}
     */
    void onCommitted(EntryKind kind, long logId);
}
