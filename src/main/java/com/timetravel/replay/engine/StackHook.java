package com.timetravel.replay.engine;

import com.timetravel.replay.persistence.audit.EntryKind;

import java.util.OptionalLong;

/**
 * Post-commit notification and undo/redo-stack peek hook used on the single writer
 * thread (WBS 5.2, 5.4, 5.5).
 *
 * <p>{@link #peekUndo()} and {@link #peekRedo()} let undo/redo execution inspect the
 * top {@code log_id} without popping it before commit. The bounded undo/redo stack
 * implementation (WBS 5.6) plugs in by implementing {@link #onCommitted(EntryKind, long)},
 * {@link #peekUndo()}, and {@link #peekRedo()} without modifying the transactional write path.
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

    /**
     * Peeks the top {@code audit_log.log_id} eligible to be undone without removing
     * it from the stack (WBS 5.4). Implementations must only pop on
     * {@link #onCommitted(EntryKind, long)} after the compensating {@code UNDO}
     * transaction commits.
     *
     * @return top undo target {@code log_id}, or {@link OptionalLong#empty()} if empty or unsupported
     */
    default OptionalLong peekUndo() {
        return OptionalLong.empty();
    }

    /**
     * Peeks the top {@code audit_log.log_id} eligible to be redone without removing
     * it from the stack (WBS 5.5). Implementations must only pop redo and push the
     * newly committed {@code REDO} {@code log_id} onto undo inside
     * {@link #onCommitted(EntryKind, long)} after the transaction commits.
     *
     * @return top redo target {@code log_id}, or {@link OptionalLong#empty()} if empty or unsupported
     */
    default OptionalLong peekRedo() {
        return OptionalLong.empty();
    }

    /** Defensive copy of undo {@code log_id}s, top first, for snapshot capture (WBS 5.8). */
    default java.util.List<Long> capturedUndoStack() {
        return java.util.List.of();
    }

    /** Defensive copy of redo {@code log_id}s, top first, for snapshot capture (WBS 5.8). */
    default java.util.List<Long> capturedRedoStack() {
        return java.util.List.of();
    }
}
