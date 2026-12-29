package com.timetravel.replay.command;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class CommandErrorTypesTest {

    private static final List<Class<?>> TYPES = List.of(
            ValidationException.class, ConflictException.class, UndoNotPossibleException.class);

    @Test
    void validationExceptionCarriesMessageFieldAndCause() {
        Throwable cause = new RuntimeException("root");
        ValidationException e = new ValidationException("name", "bad name", cause);
        assertEquals("bad name", e.getMessage());
        assertSame(cause, e.getCause());
        assertEquals("name", e.field().orElseThrow());
        assertInstanceOf(IllegalArgumentException.class, e);

        ValidationException plain = new ValidationException("oops");
        assertEquals("oops", plain.getMessage());
        assertTrue(plain.field().isEmpty());
        assertNull(plain.getCause());
        assertSame(cause, new ValidationException("m", cause).getCause());
        assertEquals("f", new ValidationException("f", "m").field().orElseThrow());
    }

    @Test
    void conflictExceptionCarriesVersionDiagnostics() {
        UUID id = UUID.randomUUID();
        ConflictException e = new ConflictException(id, 3L, 5L, "version mismatch");
        assertEquals("version mismatch", e.getMessage());
        assertEquals(id, e.itemId().orElseThrow());
        assertEquals(3L, e.expectedVersion().getAsLong());
        assertEquals(5L, e.actualVersion().getAsLong());
        assertNull(e.getCause());
        assertInstanceOf(IllegalStateException.class, e);

        Throwable cause = new RuntimeException();
        ConflictException bare = new ConflictException("c", cause);
        assertSame(cause, bare.getCause());
        assertTrue(bare.itemId().isEmpty());
        assertTrue(bare.expectedVersion().isEmpty());
        assertTrue(bare.actualVersion().isEmpty());
        assertEquals("c", new ConflictException("c").getMessage());
    }

    @Test
    void undoNotPossibleExceptionCarriesLogId() {
        UndoNotPossibleException e = new UndoNotPossibleException(42L, "cannot undo");
        assertEquals("cannot undo", e.getMessage());
        assertEquals(42L, e.logId().getAsLong());
        assertInstanceOf(IllegalStateException.class, e);

        Throwable cause = new RuntimeException();
        UndoNotPossibleException bare = new UndoNotPossibleException("empty", cause);
        assertSame(cause, bare.getCause());
        assertTrue(bare.logId().isEmpty());
        assertTrue(new UndoNotPossibleException("x").logId().isEmpty());
    }

    @Test
    void messageIsRequired() {
        assertThrows(NullPointerException.class, () -> new ValidationException(null));
        assertThrows(NullPointerException.class, () -> new ConflictException((String) null));
        assertThrows(NullPointerException.class, () -> new UndoNotPossibleException((String) null));
    }

    @Test
    void declaresNoGetOrIsMethodsAndHoldsOnlyImmutableDiagnostics() {
        for (Class<?> type : TYPES) {
            assertTrue(Modifier.isFinal(type.getModifiers()), type + " must be final");
            for (Method m : type.getDeclaredMethods()) {
                assertFalse(m.getName().startsWith("get") || m.getName().startsWith("is"),
                        type.getSimpleName() + "." + m.getName());
            }
            for (var f : type.getDeclaredFields()) {
                if (Modifier.isStatic(f.getModifiers())) continue;
                assertTrue(Modifier.isFinal(f.getModifiers()) && Modifier.isPrivate(f.getModifiers()), f.toString());
                Class<?> ft = f.getType();
                assertTrue(ft == String.class || ft == UUID.class || ft == Long.class, f.toString());
            }
        }
    }
}
