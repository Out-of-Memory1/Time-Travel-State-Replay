package com.timetravel.replay.domain.events;

import com.timetravel.replay.domain.state.ItemState;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Assume;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused JUnit 5 unit tests and jqwik property tests for WBS 2.5
 * ({@link EventTypeRegistry}).
 */
class EventTypeRegistryTest {

    private static final EventTypeRegistry REGISTRY = EventTypeRegistry.defaultRegistry();

    @Test
    void defaultRegistryCoversEveryPermittedEventSubclass() {
        Class<?>[] permitted = Event.class.getPermittedSubclasses();
        Set<Class<?>> permittedSet = Set.copyOf(Arrays.asList(permitted));

        assertEquals(permittedSet, REGISTRY.registeredTypes());
        assertEquals(permittedSet.size(), REGISTRY.size());
        assertEquals(
                Set.of(
                        EventTypeRegistry.ITEM_CREATED,
                        EventTypeRegistry.ITEM_UPDATED,
                        EventTypeRegistry.ITEM_DELETED
                ),
                REGISTRY.registeredNames()
        );

        for (Class<?> subclass : permitted) {
            @SuppressWarnings("unchecked")
            Class<? extends Event> eventType = (Class<? extends Event>) subclass;
            assertTrue(REGISTRY.containsType(eventType));
            String logicalName = REGISTRY.logicalNameOf(eventType);
            assertFalse(logicalName.isBlank());
            assertTrue(REGISTRY.containsName(logicalName));
            assertEquals(eventType, REGISTRY.resolve(logicalName));
            assertFalse(logicalName.equals(eventType.getName()));
            assertFalse(logicalName.equals(eventType.getCanonicalName()));
        }
    }

    @Test
    void defaultMappingsResolveBidirectionallyAndForInstances() {
        assertEquals(ItemCreated.class, REGISTRY.resolve("item.created"));
        assertEquals(ItemUpdated.class, REGISTRY.resolve("item.updated"));
        assertEquals(ItemDeleted.class, REGISTRY.resolve("item.deleted"));

        assertEquals("item.created", REGISTRY.logicalNameOf(ItemCreated.class));
        assertEquals("item.updated", REGISTRY.logicalNameOf(ItemUpdated.class));
        assertEquals("item.deleted", REGISTRY.logicalNameOf(ItemDeleted.class));

        UUID eventId = UUID.fromString("01937f5e-1000-7000-8000-000000000001");
        UUID itemId = UUID.fromString("01937f5e-2000-7000-8000-000000000001");
        Instant now = Instant.parse("2026-12-27T07:15:30.123456Z");
        ItemState item = new ItemState(itemId, null, "Item", new BigDecimal("1.00"), List.of(), Map.of(), 0L, now);

        assertEquals("item.created", REGISTRY.logicalNameOf(new ItemCreated(eventId, itemId, "alice", now, 1, item)));
        assertEquals("item.updated", REGISTRY.logicalNameOf(new ItemUpdated(eventId, itemId, "alice", now, 1, item, item)));
        assertEquals("item.deleted", REGISTRY.logicalNameOf(new ItemDeleted(eventId, itemId, "alice", now, 1, List.of(item))));
    }

    @Test
    void rejectsNullBlankUnknownAndFqcnLookups() {
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve(null));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve(""));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve("   \t\n"));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve("item.unknown"));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve("ItemCreated"));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve(ItemCreated.class.getName()));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve(ItemUpdated.class.getName()));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve(ItemDeleted.class.getName()));

        assertThrows(IllegalArgumentException.class, () -> REGISTRY.logicalNameOf((Class<? extends Event>) null));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.logicalNameOf(Event.class));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.logicalNameOf((Event) null));

        EventTypeRegistry partial = EventTypeRegistry.builder()
                .register("item.created", ItemCreated.class)
                .build();
        assertThrows(IllegalArgumentException.class, () -> partial.logicalNameOf(ItemUpdated.class));
        assertFalse(partial.containsType(ItemUpdated.class));
        assertFalse(partial.containsName("item.updated"));
    }

    @Test
    void builderRejectsInvalidAndDuplicateRegistrations() {
        assertThrows(IllegalArgumentException.class, () -> EventTypeRegistry.builder().register(null, ItemCreated.class));
        assertThrows(IllegalArgumentException.class, () -> EventTypeRegistry.builder().register("", ItemCreated.class));
        assertThrows(IllegalArgumentException.class, () -> EventTypeRegistry.builder().register("  ", ItemCreated.class));
        assertThrows(IllegalArgumentException.class, () -> EventTypeRegistry.builder().register(" item.created", ItemCreated.class));
        assertThrows(IllegalArgumentException.class, () -> EventTypeRegistry.builder().register("item.created ", ItemCreated.class));
        assertThrows(IllegalArgumentException.class, () -> EventTypeRegistry.builder().register("item.created", null));
        assertThrows(
                IllegalArgumentException.class,
                () -> EventTypeRegistry.builder().register(ItemCreated.class.getName(), ItemCreated.class)
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> EventTypeRegistry.builder().register(ItemCreated.class.getCanonicalName(), ItemCreated.class)
        );

        EventTypeRegistry.Builder duplicateName = EventTypeRegistry.builder()
                .register("item.created", ItemCreated.class);
        assertThrows(IllegalArgumentException.class, () -> duplicateName.register("item.created", ItemUpdated.class));

        EventTypeRegistry.Builder duplicateType = EventTypeRegistry.builder()
                .register("item.created", ItemCreated.class);
        assertThrows(IllegalArgumentException.class, () -> duplicateType.register("item.created.v2", ItemCreated.class));
    }

    @Test
    void exposesUnmodifiableViewsAndNoGetterOrIsMethods() {
        assertThrows(UnsupportedOperationException.class, () -> REGISTRY.registeredNames().add("item.extra"));
        assertThrows(UnsupportedOperationException.class, () -> REGISTRY.registeredTypes().add(ItemCreated.class));

        List<String> offending = Arrays.stream(EventTypeRegistry.class.getDeclaredMethods())
                .filter(m -> Modifier.isPublic(m.getModifiers()))
                .map(Method::getName)
                .filter(name -> name.startsWith("get") || name.startsWith("is"))
                .collect(Collectors.toList());
        assertEquals(List.of(), offending, "EventTypeRegistry must not declare public get*/is* methods");
    }

    @Property(tries = 1000)
    void bidirectionalRoundTripHoldsForAllRegisteredLogicalNames(
            @ForAll("registeredLogicalNames") String logicalName
    ) {
        Class<? extends Event> eventType = REGISTRY.resolve(logicalName);
        assertEquals(logicalName, REGISTRY.logicalNameOf(eventType));
        assertEquals(eventType, REGISTRY.resolve(REGISTRY.logicalNameOf(eventType)));
        assertFalse(logicalName.equals(eventType.getName()));
        assertFalse(logicalName.equals(eventType.getCanonicalName()));
    }

    @Property(tries = 1000)
    void bidirectionalRoundTripHoldsForAllPermittedEventSubclasses(
            @ForAll("permittedEventTypes") Class<? extends Event> eventType
    ) {
        String logicalName = REGISTRY.logicalNameOf(eventType);
        assertEquals(eventType, REGISTRY.resolve(logicalName));
        assertTrue(REGISTRY.containsName(logicalName));
        assertTrue(REGISTRY.containsType(eventType));
    }

    @Property(tries = 1000)
    void unknownLogicalNamesAreAlwaysRejected(@ForAll String candidate) {
        Assume.that(!REGISTRY.containsName(candidate));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve(candidate));
    }

    @Property(tries = 1000)
    void fullyQualifiedClassNamesAndVariantsAreAlwaysRejected(
            @ForAll("fqcnCandidates") String fqcnCandidate
    ) {
        assertFalse(REGISTRY.containsName(fqcnCandidate));
        assertThrows(IllegalArgumentException.class, () -> REGISTRY.resolve(fqcnCandidate));
    }

    @Provide
    Arbitrary<String> registeredLogicalNames() {
        return Arbitraries.of(REGISTRY.registeredNames());
    }

    @Provide
    @SuppressWarnings("unchecked")
    Arbitrary<Class<? extends Event>> permittedEventTypes() {
        List<Class<? extends Event>> types = Arrays.stream(Event.class.getPermittedSubclasses())
                .<Class<? extends Event>>map(c -> (Class<? extends Event>) c)
                .toList();
        return Arbitraries.of(types);
    }

    @Provide
    Arbitrary<String> fqcnCandidates() {
        List<String> baseNames = Arrays.stream(Event.class.getPermittedSubclasses())
                .flatMap(c -> List.of(c.getName(), c.getCanonicalName(), c.getSimpleName()).stream())
                .toList();
        Arbitrary<String> realFqcns = Arbitraries.of(baseNames);
        Arbitrary<String> syntheticFqcns = Arbitraries.strings()
                .alpha().ofMinLength(1).ofMaxLength(12)
                .list().ofMinSize(2).ofMaxSize(5)
                .map(parts -> String.join(".", parts));
        return Arbitraries.oneOf(realFqcns, syntheticFqcns)
                .filter(name -> !REGISTRY.containsName(name));
    }
}
