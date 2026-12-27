package com.timetravel.replay.domain.reducer;

import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused JUnit 5 unit tests and jqwik property tests for WBS 2.3 pure reducer
 * ({@link StateReducer}).
 */
class StateReducerTest {

    private static final UUID EVENT_ID = UUID.fromString("01937f5e-1000-7000-8000-000000000001");
    private static final UUID PARENT_ID = UUID.fromString("01937f5e-2000-7000-8000-000000000001");
    private static final UUID ROOT_ID = UUID.fromString("01937f5e-2000-7000-8000-000000000002");
    private static final UUID CHILD_ID = UUID.fromString("01937f5e-2000-7000-8000-000000000003");
    private static final UUID GRANDCHILD_ID = UUID.fromString("01937f5e-2000-7000-8000-000000000004");
    private static final UUID SIBLING_ID = UUID.fromString("01937f5e-2000-7000-8000-000000000005");
    private static final Instant TIMESTAMP = Instant.parse("2026-12-27T07:15:30.123456Z");

    @Test
    void applyRejectsNullArguments() {
        ItemState item = sampleItem(ROOT_ID, null, "Root", "1.00", 0L);
        ItemCreated event = new ItemCreated(EVENT_ID, ROOT_ID, "alice", TIMESTAMP, 1, item);

        assertThrows(NullPointerException.class, () -> StateReducer.apply(null, event));
        assertThrows(NullPointerException.class, () -> StateReducer.apply(EngineState.empty(), null));
    }

    @Test
    void applyItemCreatedInsertsItemWithoutMutatingInput() {
        EngineState initial = EngineState.empty();
        ItemState first = sampleItem(ROOT_ID, null, "First", "10.00", 0L);
        ItemCreated createFirst = new ItemCreated(EVENT_ID, ROOT_ID, "alice", TIMESTAMP, 1, first);

        EngineState afterFirst = StateReducer.apply(initial, createFirst);

        assertEquals(0, initial.size());
        assertEquals(1, afterFirst.size());
        assertEquals(first, afterFirst.findItem(ROOT_ID).orElseThrow());
        assertNotSame(initial, afterFirst);

        ItemState second = sampleItem(SIBLING_ID, null, "Second", "20.00", 0L);
        ItemCreated createSecond = new ItemCreated(UUID.randomUUID(), SIBLING_ID, "bob", TIMESTAMP, 1, second);

        EngineState afterSecond = StateReducer.apply(afterFirst, createSecond);

        assertEquals(1, afterFirst.size());
        assertEquals(2, afterSecond.size());
        assertEquals(first, afterSecond.findItem(ROOT_ID).orElseThrow());
        assertEquals(second, afterSecond.findItem(SIBLING_ID).orElseThrow());
    }

    @Test
    void applyItemCreatedRejectsDuplicateId() {
        ItemState existing = sampleItem(ROOT_ID, null, "Existing", "5.00", 0L);
        EngineState state = new EngineState(Map.of(ROOT_ID, existing));
        ItemState duplicate = sampleItem(ROOT_ID, null, "Duplicate", "9.99", 0L);
        ItemCreated event = new ItemCreated(EVENT_ID, ROOT_ID, "alice", TIMESTAMP, 1, duplicate);

        IllegalStateException ex = assertThrows(
                IllegalStateException.class,
                () -> StateReducer.apply(state, event)
        );
        assertTrue(ex.getMessage().contains(ROOT_ID.toString()));
        assertEquals(existing, state.findItem(ROOT_ID).orElseThrow());
    }

    @Test
    void applyItemUpdatedReplacesMatchingItemWithoutMutatingInput() {
        ItemState before = sampleItem(ROOT_ID, PARENT_ID, "Before", "10.00", 1L);
        ItemState sibling = sampleItem(SIBLING_ID, PARENT_ID, "Sibling", "2.00", 0L);
        EngineState initial = new EngineState(Map.of(ROOT_ID, before, SIBLING_ID, sibling));

        ItemState after = sampleItem(ROOT_ID, PARENT_ID, "After", "25.50", 2L);
        ItemUpdated event = new ItemUpdated(EVENT_ID, ROOT_ID, "bob", TIMESTAMP, 1, before, after);

        EngineState updated = StateReducer.apply(initial, event);

        assertEquals(before, initial.findItem(ROOT_ID).orElseThrow());
        assertEquals(after, updated.findItem(ROOT_ID).orElseThrow());
        assertEquals(sibling, updated.findItem(SIBLING_ID).orElseThrow());
        assertNotSame(initial, updated);
    }

    @Test
    void applyItemUpdatedRejectsMissingItemAndMismatchedBeforeState() {
        ItemState current = sampleItem(ROOT_ID, null, "Current", "10.00", 2L);
        ItemState stale = sampleItem(ROOT_ID, null, "Stale", "10.00", 1L);
        ItemState after = sampleItem(ROOT_ID, null, "After", "15.00", 3L);

        ItemUpdated updateExisting = new ItemUpdated(EVENT_ID, ROOT_ID, "bob", TIMESTAMP, 1, stale, after);
        assertThrows(IllegalStateException.class, () -> StateReducer.apply(EngineState.empty(), updateExisting));

        EngineState state = new EngineState(Map.of(ROOT_ID, current));
        IllegalStateException mismatch = assertThrows(
                IllegalStateException.class,
                () -> StateReducer.apply(state, updateExisting)
        );
        assertTrue(mismatch.getMessage().contains("before"));
        assertEquals(current, state.findItem(ROOT_ID).orElseThrow());
    }

    @Test
    void applyItemDeletedRemovesFullSubtreeWithoutMutatingInput() {
        ItemState externalParent = sampleItem(PARENT_ID, null, "Parent", "100.00", 0L);
        ItemState root = sampleItem(ROOT_ID, PARENT_ID, "Root", "50.00", 1L);
        ItemState child = sampleItem(CHILD_ID, ROOT_ID, "Child", "20.00", 0L);
        ItemState grandChild = sampleItem(GRANDCHILD_ID, CHILD_ID, "GrandChild", "5.00", 0L);
        ItemState sibling = sampleItem(SIBLING_ID, PARENT_ID, "Sibling", "10.00", 0L);

        EngineState initial = new EngineState(Map.of(
                PARENT_ID, externalParent,
                ROOT_ID, root,
                CHILD_ID, child,
                GRANDCHILD_ID, grandChild,
                SIBLING_ID, sibling
        ));

        ItemDeleted deleted = new ItemDeleted(
                EVENT_ID,
                ROOT_ID,
                "carol",
                TIMESTAMP,
                1,
                List.of(root, child, grandChild)
        );

        EngineState next = StateReducer.apply(initial, deleted);

        assertEquals(5, initial.size());
        assertEquals(2, next.size());
        assertEquals(externalParent, next.findItem(PARENT_ID).orElseThrow());
        assertEquals(sibling, next.findItem(SIBLING_ID).orElseThrow());
        assertTrue(next.findItem(ROOT_ID).isEmpty());
        assertTrue(next.findItem(CHILD_ID).isEmpty());
        assertTrue(next.findItem(GRANDCHILD_ID).isEmpty());
    }

    @Test
    void applyItemDeletedRejectsMissingItemMismatchedSnapshotAndIncompleteSubtree() {
        ItemState root = sampleItem(ROOT_ID, null, "Root", "50.00", 1L);
        ItemState child = sampleItem(CHILD_ID, ROOT_ID, "Child", "20.00", 0L);
        ItemState grandChild = sampleItem(GRANDCHILD_ID, CHILD_ID, "GrandChild", "5.00", 0L);

        EngineState full = new EngineState(Map.of(
                ROOT_ID, root,
                CHILD_ID, child,
                GRANDCHILD_ID, grandChild
        ));

        // Missing item in current state
        ItemDeleted deleteFull = new ItemDeleted(EVENT_ID, ROOT_ID, "carol", TIMESTAMP, 1, List.of(root, child, grandChild));
        EngineState missingChild = new EngineState(Map.of(ROOT_ID, root, GRANDCHILD_ID, grandChild));
        assertThrows(IllegalStateException.class, () -> StateReducer.apply(missingChild, deleteFull));

        // Mismatched snapshot in deletedSubtree
        ItemState alteredChild = sampleItem(CHILD_ID, ROOT_ID, "ChildChanged", "20.00", 1L);
        ItemDeleted deleteWithMismatch = new ItemDeleted(
                EVENT_ID,
                ROOT_ID,
                "carol",
                TIMESTAMP,
                1,
                List.of(root, alteredChild, grandChild)
        );
        assertThrows(IllegalStateException.class, () -> StateReducer.apply(full, deleteWithMismatch));

        // Incomplete subtree would leave grandChild orphaned
        ItemDeleted incomplete = new ItemDeleted(EVENT_ID, ROOT_ID, "carol", TIMESTAMP, 1, List.of(root, child));
        IllegalStateException orphanEx = assertThrows(
                IllegalStateException.class,
                () -> StateReducer.apply(full, incomplete)
        );
        assertTrue(orphanEx.getMessage().contains(GRANDCHILD_ID.toString()));
        assertEquals(3, full.size());
    }

    @Test
    void applyHandlesAllPermittedEventSubtypesExhaustively() {
        assertEquals(
                Set.of(ItemCreated.class, ItemUpdated.class, ItemDeleted.class),
                Set.of(Event.class.getPermittedSubclasses())
        );

        ItemState v0 = sampleItem(ROOT_ID, null, "Item", "1.00", 0L);
        ItemState v1 = sampleItem(ROOT_ID, null, "ItemUpdated", "2.00", 1L);

        List<Event> lifecycle = List.of(
                new ItemCreated(EVENT_ID, ROOT_ID, "alice", TIMESTAMP, 1, v0),
                new ItemUpdated(UUID.randomUUID(), ROOT_ID, "alice", TIMESTAMP, 1, v0, v1),
                new ItemDeleted(UUID.randomUUID(), ROOT_ID, "alice", TIMESTAMP, 1, List.of(v1))
        );

        EngineState state = EngineState.empty();
        for (Event event : lifecycle) {
            state = StateReducer.apply(state, event);
        }
        assertEquals(EngineState.empty(), state);
    }

    @Property
    void applyIsDeterministicAndDoesNotMutateInput(@ForAll("validTransitions") Transition transition) {
        EngineState beforeCopy = new EngineState(new HashMap<>(transition.initial().items()));

        EngineState first = StateReducer.apply(transition.initial(), transition.event());
        EngineState second = StateReducer.apply(transition.initial(), transition.event());

        assertEquals(first, second);
        assertEquals(beforeCopy, transition.initial());
    }

    @Property
    void replayingSameEventSequenceAlwaysProducesEqualState(@ForAll("validSequences") List<Event> sequence) {
        EngineState run1 = EngineState.empty();
        List<EngineState> snapshots = new ArrayList<>();
        List<EngineState> snapshotCopies = new ArrayList<>();

        for (Event event : sequence) {
            run1 = StateReducer.apply(run1, event);
            snapshots.add(run1);
            snapshotCopies.add(new EngineState(new HashMap<>(run1.items())));
        }

        EngineState run2 = EngineState.empty();
        for (Event event : sequence) {
            run2 = StateReducer.apply(run2, event);
        }

        assertEquals(run1, run2);
        assertEquals(snapshotCopies, snapshots);
    }

    @Property
    void creatingThenDeletingSubtreeRestoresPriorState(
            @ForAll("itemStates") ItemState existing,
            @ForAll("subtrees") List<ItemState> subtree
    ) {
        // Ensure the pre-existing item neither collides with nor references an item in the new subtree.
        boolean collides = subtree.stream().anyMatch(item ->
                item.id().equals(existing.id()) || item.id().equals(existing.parentId()));
        if (collides) {
            return;
        }

        EngineState prior = new EngineState(Map.of(existing.id(), existing));
        EngineState afterCreates = prior;
        for (ItemState item : subtree) {
            afterCreates = StateReducer.apply(
                    afterCreates,
                    new ItemCreated(UUID.randomUUID(), item.id(), "alice", TIMESTAMP, 1, item)
            );
        }

        UUID rootId = subtree.getFirst().id();
        EngineState afterDelete = StateReducer.apply(
                afterCreates,
                new ItemDeleted(UUID.randomUUID(), rootId, "alice", TIMESTAMP, 1, subtree)
        );

        assertEquals(prior, afterDelete);
    }

    @Property
    void applyItemUpdatedWithMismatchedBeforeAlwaysFails(@ForAll("itemStates") ItemState current) {
        EngineState state = new EngineState(Map.of(current.id(), current));
        ItemState mismatchedBefore = new ItemState(
                current.id(),
                current.parentId(),
                current.name() + "_diff",
                current.amount(),
                current.tags(),
                current.attributes(),
                current.version(),
                current.updatedAt()
        );
        ItemState after = new ItemState(
                current.id(),
                current.parentId(),
                current.name() + "_after",
                current.amount().add(BigDecimal.ONE),
                current.tags(),
                current.attributes(),
                current.version() + 1,
                current.updatedAt()
        );

        ItemUpdated event = new ItemUpdated(
                UUID.randomUUID(),
                current.id(),
                "bob",
                TIMESTAMP,
                1,
                mismatchedBefore,
                after
        );

        assertThrows(IllegalStateException.class, () -> StateReducer.apply(state, event));
        assertEquals(current, state.findItem(current.id()).orElseThrow());
    }

    @Provide
    Arbitrary<Transition> validTransitions() {
        Arbitrary<Transition> creates = itemStates().map(item -> new Transition(
                EngineState.empty(),
                new ItemCreated(UUID.randomUUID(), item.id(), "alice", TIMESTAMP, 1, item)
        ));

        Arbitrary<Transition> updates = Combinators.combine(itemStates(), itemStates())
                .as((before, afterTemplate) -> {
                    ItemState after = new ItemState(
                            before.id(),
                            afterTemplate.parentId(),
                            afterTemplate.name(),
                            afterTemplate.amount(),
                            afterTemplate.tags(),
                            afterTemplate.attributes(),
                            before.version() + 1,
                            afterTemplate.updatedAt()
                    );
                    return new Transition(
                            new EngineState(Map.of(before.id(), before)),
                            new ItemUpdated(UUID.randomUUID(), before.id(), "bob", TIMESTAMP, 1, before, after)
                    );
                });

        Arbitrary<Transition> deletes = subtrees().map(subtree -> {
            Map<UUID, ItemState> items = new HashMap<>();
            for (ItemState item : subtree) {
                items.put(item.id(), item);
            }
            return new Transition(
                    new EngineState(items),
                    new ItemDeleted(UUID.randomUUID(), subtree.getFirst().id(), "carol", TIMESTAMP, 1, subtree)
            );
        });

        return Arbitraries.oneOf(creates, updates, deletes);
    }

    @Provide
    Arbitrary<List<Event>> validSequences() {
        return Arbitraries.integers().between(1, 5).flatMap(count ->
                itemStates().list().ofSize(count).map(items -> {
                    List<Event> events = new ArrayList<>();
                    Map<UUID, ItemState> seen = new HashMap<>();
                    for (int i = 0; i < items.size(); i++) {
                        ItemState raw = items.get(i);
                        UUID id = new UUID(0x01937f5e00007000L, i + 1L);
                        ItemState created = new ItemState(
                                id,
                                null,
                                raw.name(),
                                raw.amount(),
                                raw.tags(),
                                raw.attributes(),
                                0L,
                                raw.updatedAt()
                        );
                        events.add(new ItemCreated(UUID.randomUUID(), id, "alice", TIMESTAMP, 1, created));
                        seen.put(id, created);

                        if (i % 2 == 0) {
                            ItemState updated = new ItemState(
                                    id,
                                    null,
                                    raw.name() + "_v1",
                                    raw.amount().add(BigDecimal.ONE),
                                    raw.tags(),
                                    raw.attributes(),
                                    1L,
                                    raw.updatedAt()
                            );
                            events.add(new ItemUpdated(UUID.randomUUID(), id, "bob", TIMESTAMP, 1, created, updated));
                            seen.put(id, updated);
                        }
                    }

                    // Delete the first item cleanly (root with no children).
                    ItemState first = seen.get(new UUID(0x01937f5e00007000L, 1L));
                    events.add(new ItemDeleted(UUID.randomUUID(), first.id(), "carol", TIMESTAMP, 1, List.of(first)));
                    return events;
                })
        );
    }

    @Provide
    Arbitrary<List<ItemState>> subtrees() {
        return itemStates().list().ofMinSize(1).ofMaxSize(5).map(templates -> {
            List<ItemState> subtree = new ArrayList<>(templates.size());
            List<UUID> ids = new ArrayList<>(templates.size());

            for (int i = 0; i < templates.size(); i++) {
                ItemState t = templates.get(i);
                UUID id = t.id();
                while (ids.contains(id)) {
                    id = UUID.randomUUID();
                }
                UUID parentId = i == 0 ? null : ids.get(i % ids.size());
                subtree.add(new ItemState(
                        id,
                        parentId,
                        t.name(),
                        t.amount(),
                        t.tags(),
                        t.attributes(),
                        t.version(),
                        t.updatedAt()
                ));
                ids.add(id);
            }
            return subtree;
        });
    }

    @Provide
    Arbitrary<ItemState> itemStates() {
        Arbitrary<UUID> uuids = Arbitraries.longs().tuple2().map(t -> new UUID(t.get1(), t.get2()));
        Arbitrary<UUID> parentIds = Arbitraries.oneOf(Arbitraries.just(null), uuids);
        Arbitrary<String> names = Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(20);
        Arbitrary<BigDecimal> amounts = Arbitraries.bigDecimals()
                .between(new BigDecimal("-10000.00"), new BigDecimal("10000.00"))
                .ofScale(2);
        Arbitrary<List<String>> tags = Arbitraries.strings().alpha().numeric().ofMaxLength(10)
                .list().ofMaxSize(4);
        Arbitrary<Map<String, String>> attributes = Arbitraries.maps(
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(8),
                Arbitraries.strings().alpha().numeric().ofMaxLength(12)
        ).ofMaxSize(4);
        Arbitrary<Long> versions = Arbitraries.longs().between(0L, 10_000L);
        Arbitrary<Instant> instants = Arbitraries.longs()
                .between(
                        Instant.parse("2020-01-01T00:00:00Z").getEpochSecond(),
                        Instant.parse("2035-01-01T00:00:00Z").getEpochSecond()
                )
                .map(Instant::ofEpochSecond);

        return Combinators.combine(uuids, parentIds, names, amounts, tags, attributes, versions, instants)
                .as(ItemState::new);
    }

    private static ItemState sampleItem(UUID id, UUID parentId, String name, String amount, long version) {
        return new ItemState(
                id,
                parentId,
                name,
                new BigDecimal(amount),
                List.of("tag1"),
                new HashMap<>(Map.of("k", "v")),
                version,
                TIMESTAMP
        );
    }

    private record Transition(EngineState initial, Event event) {
    }
}
