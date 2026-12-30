package com.timetravel.replay.engine;

import com.timetravel.replay.persistence.audit.EntryKind;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** WBS 5.6 — bounded undo/redo stacks (offline; no database). */
class BoundedUndoRedoStacksTest {

    @Test
    void sharedStackRuleDoUndoRedoHoldsLogIdsAndPeeksWithoutPopping() {
        BoundedUndoRedoStacks s = new BoundedUndoRedoStacks();
        assertEquals(OptionalLong.empty(), s.peekUndo());
        assertEquals(OptionalLong.empty(), s.peekRedo());

        s.onCommitted(EntryKind.DO, 1);
        s.onCommitted(EntryKind.DO, 2);
        assertEquals(OptionalLong.of(2), s.peekUndo());
        assertEquals(OptionalLong.of(2), s.peekUndo()); // peek does not pop

        s.onCommitted(EntryKind.UNDO, 3); // pops 2, pushes target 2 to redo
        assertEquals(List.of(1L), s.undoSnapshot());
        assertEquals(List.of(2L), s.redoSnapshot());
        assertEquals(OptionalLong.of(2), s.peekRedo());

        s.onCommitted(EntryKind.REDO, 4); // pops redo, pushes new REDO id on undo
        assertEquals(List.of(4L, 1L), s.undoSnapshot());
        assertTrue(s.redoSnapshot().isEmpty());

        s.onCommitted(EntryKind.UNDO, 5);
        s.onCommitted(EntryKind.DO, 6); // branch: clears redo
        assertEquals(List.of(6L, 1L), s.undoSnapshot());
        assertTrue(s.redoSnapshot().isEmpty());
    }

    @Test
    void depthIsCappedAndOldestEntriesAreEvicted() {
        BoundedUndoRedoStacks s = new BoundedUndoRedoStacks(3);
        for (long id = 1; id <= 5; id++) {
            s.onCommitted(EntryKind.DO, id);
        }
        assertEquals(List.of(5L, 4L, 3L), s.undoSnapshot());
        assertEquals(3, s.undoDepth());
        for (int i = 0; i < 3; i++) {
            s.onCommitted(EntryKind.UNDO, 10 + i);
        }
        assertEquals(List.of(3L, 4L, 5L), s.redoSnapshot());
        assertEquals(0, s.undoDepth());
        assertEquals(200, BoundedUndoRedoStacks.MAX_UNDO_DEPTH);
        assertEquals(200, new BoundedUndoRedoStacks().maxDepth());
    }

    @Test
    void bootTrimmingRestoreDropsOldestEntriesFromBottom() {
        List<Long> undo = new ArrayList<>();
        for (long i = 1; i <= 10; i++) {
            undo.add(i); // oldest first
        }
        BoundedUndoRedoStacks s = BoundedUndoRedoStacks.restore(4, undo, List.of(20L, 21L, 22L, 23L, 24L, 25L));
        assertEquals(List.of(10L, 9L, 8L, 7L), s.undoSnapshot());
        assertEquals(List.of(25L, 24L, 23L, 22L), s.redoSnapshot());
        assertEquals(OptionalLong.of(10), s.peekUndo());
        assertEquals(OptionalLong.of(25), s.peekRedo());

        undo.clear(); // defensive copy on capture
        assertEquals(4, s.undoDepth());
        s.undoSnapshot().clear(); // defensive copy on read
        assertEquals(4, s.undoDepth());
    }

    @Test
    void failureInjectionRuleViolationsThrowBeforeMutatingStacks() {
        BoundedUndoRedoStacks s = new BoundedUndoRedoStacks(5);
        assertThrows(IllegalStateException.class, () -> s.onCommitted(EntryKind.UNDO, 1));
        assertThrows(IllegalStateException.class, () -> s.onCommitted(EntryKind.REDO, 1));
        assertThrows(IllegalArgumentException.class, () -> s.onCommitted(EntryKind.DO, 0));
        assertThrows(IllegalArgumentException.class, () -> s.onCommitted(EntryKind.DO, -4));
        assertThrows(NullPointerException.class, () -> s.onCommitted(null, 1));
        assertEquals(0, s.undoDepth());
        assertEquals(0, s.redoDepth());

        s.onCommitted(EntryKind.DO, 1);
        s.onCommitted(EntryKind.UNDO, 2);
        // REDO with empty undo is fine; UNDO now violates (undo empty) and leaves redo intact
        assertThrows(IllegalStateException.class, () -> s.onCommitted(EntryKind.UNDO, 3));
        assertEquals(List.of(1L), s.redoSnapshot());
        assertEquals(0, s.undoDepth());

        assertThrows(IllegalArgumentException.class, () -> new BoundedUndoRedoStacks(0));
        assertThrows(IllegalArgumentException.class,
                () -> BoundedUndoRedoStacks.restore(3, List.of(1L, 0L), List.of()));
        assertThrows(NullPointerException.class, () -> BoundedUndoRedoStacks.restore(3, null, List.of()));
    }

    @Test
    void hookFailureAfterCommitIsObservableByWrapperAndStacksStayConsistent() {
        BoundedUndoRedoStacks real = new BoundedUndoRedoStacks(4);
        AtomicBoolean failNext = new AtomicBoolean();
        StackHook flaky = new StackHook() {
            @Override
            public void onCommitted(EntryKind kind, long logId) {
                if (failNext.getAndSet(false)) {
                    throw new IllegalStateException("injected");
                }
                real.onCommitted(kind, logId);
            }

            @Override
            public OptionalLong peekUndo() {
                return real.peekUndo();
            }

            @Override
            public OptionalLong peekRedo() {
                return real.peekRedo();
            }
        };
        flaky.onCommitted(EntryKind.DO, 1);
        failNext.set(true);
        assertThrows(IllegalStateException.class, () -> flaky.onCommitted(EntryKind.DO, 2));
        assertEquals(OptionalLong.of(1), flaky.peekUndo());
        flaky.onCommitted(EntryKind.DO, 3);
        assertEquals(List.of(3L, 1L), real.undoSnapshot());
    }

    @Test
    void noGetOrIsMethodsAndWritesStayOnWriterThreadWhenWiredToCommandManager() throws Exception {
        for (Method m : BoundedUndoRedoStacks.class.getDeclaredMethods()) {
            assertFalse(m.getName().startsWith("get") || m.getName().startsWith("is"), m.getName());
        }
        BoundedUndoRedoStacks s = new BoundedUndoRedoStacks(2);
        assertThrows(NullPointerException.class, () -> new CommandManager(null, null, s, SnapshotPolicy.NO_OP));
        try (CommandManager skeleton = new CommandManager()) {
            skeleton.submit(() -> {
                assertTrue(skeleton.onWriterThread());
                s.onCommitted(EntryKind.DO, 7);
                return null;
            }).get();
            assertEquals(OptionalLong.of(7), skeleton.submit(s::peekUndo).get());
        }
    }

    @Property(tries = 1000)
    void randomSequencesMatchReferenceModelAndNeverExceedBound(
            @ForAll @Size(max = 80) List<Integer> ops
    ) {
        int max = 5;
        BoundedUndoRedoStacks s = new BoundedUndoRedoStacks(max);
        List<Long> undo = new ArrayList<>(); // index 0 = top
        List<Long> redo = new ArrayList<>();
        long next = 1;
        for (int raw : ops) {
            int op = Math.floorMod(raw, 3);
            long id = next++;
            if (op == 0) {
                s.onCommitted(EntryKind.DO, id);
                undo.add(0, id);
                redo.clear();
            } else if (op == 1) {
                if (undo.isEmpty()) {
                    assertThrows(IllegalStateException.class, () -> s.onCommitted(EntryKind.UNDO, id));
                } else {
                    s.onCommitted(EntryKind.UNDO, id);
                    redo.add(0, undo.remove(0));
                }
            } else {
                if (redo.isEmpty()) {
                    assertThrows(IllegalStateException.class, () -> s.onCommitted(EntryKind.REDO, id));
                } else {
                    s.onCommitted(EntryKind.REDO, id);
                    redo.remove(0);
                    undo.add(0, id);
                }
            }
            while (undo.size() > max) {
                undo.remove(undo.size() - 1);
            }
            while (redo.size() > max) {
                redo.remove(redo.size() - 1);
            }
            assertEquals(undo, s.undoSnapshot());
            assertEquals(redo, s.redoSnapshot());
            assertTrue(s.undoDepth() <= max && s.redoDepth() <= max);
        }
    }
}
