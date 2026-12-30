package com.timetravel.replay.engine;

import com.timetravel.replay.persistence.audit.EntryKind;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Bounded {@link ArrayDeque}-backed undo/redo stacks implementing the shared stack rule
 * (WBS 5.6). Stacks hold {@code audit_log.log_id} values only, never command objects.
 *
 * <ul>
 *   <li>{@code DO}: push the new {@code log_id} on undo and clear redo (timeline branching).</li>
 *   <li>{@code UNDO}: pop undo, push the popped (target) {@code log_id} on redo.</li>
 *   <li>{@code REDO}: pop redo, push the newly committed {@code REDO} {@code log_id} on undo.</li>
 * </ul>
 *
 * <p>Each stack is capped at {@code maxDepth} (see {@link #MAX_UNDO_DEPTH}); pushing beyond the
 * bound evicts the oldest (bottom) entry. {@link #restore(int, Collection, Collection)} applies
 * the same rule when rehydrating, trimming excess entries from the oldest end.
 *
 * <p>Mutations are applied only from {@link #onCommitted(EntryKind, long)}, i.e. strictly after
 * commit on the writer thread; {@link #peekUndo()}/{@link #peekRedo()} never mutate. Not
 * thread-safe: confined to the {@link CommandManager} writer thread (no {@code synchronized}).
 * If a rule violation is detected (pop from an empty stack, non-positive id), an exception is
 * thrown <em>before</em> any mutation so the stacks remain unchanged.
 *
 * <p>No {@code get*} or {@code is*} methods are declared.
 */
public final class BoundedUndoRedoStacks implements StackHook {

    /** Default maximum depth of each stack. */
    public static final int MAX_UNDO_DEPTH = 200;

    private final int maxDepth;
    /** Head of the deque is the top of the stack; tail is the oldest entry. */
    private final Deque<Long> undo = new ArrayDeque<>();
    private final Deque<Long> redo = new ArrayDeque<>();

    /** Creates empty stacks bounded by {@link #MAX_UNDO_DEPTH}. */
    public BoundedUndoRedoStacks() {
        this(MAX_UNDO_DEPTH);
    }

    /**
     * Creates empty stacks bounded by {@code maxDepth}.
     *
     * @throws IllegalArgumentException if {@code maxDepth <= 0}
     */
    public BoundedUndoRedoStacks(int maxDepth) {
        if (maxDepth <= 0) {
            throw new IllegalArgumentException("maxDepth must be positive: " + maxDepth);
        }
        this.maxDepth = maxDepth;
    }

    /**
     * Builds stacks from persisted/replayed contents, trimming excess entries from the
     * oldest (bottom) end so each stack fits {@code maxDepth}.
     *
     * @param undoOldestFirst undo log_ids ordered oldest to newest (top is last)
     * @param redoOldestFirst redo log_ids ordered oldest to newest (top is last)
     * @throws NullPointerException     if a collection or element is {@code null}
     * @throws IllegalArgumentException if {@code maxDepth <= 0} or any id is not positive
     */
    public static BoundedUndoRedoStacks restore(
            int maxDepth,
            Collection<Long> undoOldestFirst,
            Collection<Long> redoOldestFirst
    ) {
        Objects.requireNonNull(undoOldestFirst, "undoOldestFirst must not be null");
        Objects.requireNonNull(redoOldestFirst, "redoOldestFirst must not be null");
        BoundedUndoRedoStacks stacks = new BoundedUndoRedoStacks(maxDepth);
        List<Long> undoCopy = List.copyOf(undoOldestFirst);
        List<Long> redoCopy = List.copyOf(redoOldestFirst);
        undoCopy.forEach(BoundedUndoRedoStacks::requirePositive);
        redoCopy.forEach(BoundedUndoRedoStacks::requirePositive);
        undoCopy.forEach(id -> stacks.pushBounded(stacks.undo, id));
        redoCopy.forEach(id -> stacks.pushBounded(stacks.redo, id));
        return stacks;
    }

    @Override
    public void onCommitted(EntryKind kind, long logId) {
        Objects.requireNonNull(kind, "kind must not be null");
        requirePositive(logId);
        switch (kind) {
            case DO -> {
                pushBounded(undo, logId);
                redo.clear();
            }
            case UNDO -> {
                if (undo.isEmpty()) {
                    throw new IllegalStateException("UNDO committed as log_id=" + logId + " but undo stack is empty");
                }
                redo.addFirst(undo.peekFirst());
                undo.removeFirst();
                trim(redo);
            }
            case REDO -> {
                if (redo.isEmpty()) {
                    throw new IllegalStateException("REDO committed as log_id=" + logId + " but redo stack is empty");
                }
                redo.removeFirst();
                pushBounded(undo, logId);
            }
        }
    }

    @Override
    public OptionalLong peekUndo() {
        Long top = undo.peekFirst();
        return top == null ? OptionalLong.empty() : OptionalLong.of(top);
    }

    @Override
    public OptionalLong peekRedo() {
        Long top = redo.peekFirst();
        return top == null ? OptionalLong.empty() : OptionalLong.of(top);
    }

    /** Maximum depth of each stack. */
    public int maxDepth() {
        return maxDepth;
    }

    /** Current undo depth. */
    public int undoDepth() {
        return undo.size();
    }

    /** Current redo depth. */
    public int redoDepth() {
        return redo.size();
    }

    /** Defensive copy of undo log_ids ordered top (newest) first. */
    public List<Long> undoSnapshot() {
        return new ArrayList<>(undo);
    }

    /** Defensive copy of redo log_ids ordered top (newest) first. */
    public List<Long> redoSnapshot() {
        return new ArrayList<>(redo);
    }

    @Override
    public List<Long> capturedUndoStack() {
        return undoSnapshot();
    }

    @Override
    public List<Long> capturedRedoStack() {
        return redoSnapshot();
    }

    private void pushBounded(Deque<Long> stack, long logId) {
        stack.addFirst(logId);
        trim(stack);
    }

    private void trim(Deque<Long> stack) {
        while (stack.size() > maxDepth) {
            stack.removeLast();
        }
    }

    private static void requirePositive(long logId) {
        if (logId <= 0L) {
            throw new IllegalArgumentException("log_id must be positive: " + logId);
        }
    }
}
