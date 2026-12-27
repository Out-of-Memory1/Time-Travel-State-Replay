package com.timetravel.replay.domain.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused JUnit 5 unit tests and jqwik property tests for WBS 2.4 inverse
 * events ({@link Event#inverse()}).
 */
class EventInverseTest {

    private static final ObjectMapper MAPPER = CanonicalObjectMapper.get();
    private static final UUID EVENT_ID = UUID.fromString("01937f5e-1000-7000-8000-000000000001");
    private static final UUID EXTERNAL_PARENT_ID = UUID.fromString("01937f5e-2000-7000-8000-000000000001");
    private static final UUID ROOT_ID = UUID.fromString("01937f5e-2000-7000-8000-000000000002");
    private static final UUID CHILD_ID = UUID.fromString("01937f5e-2000-7000-8000-000000000003");
    private static final UUID SIBLING_ID = UUID.fromString("01937f5e-2000-7000-8000-000000000004");
    private static final Instant WITH_NANOS = Instant.parse("2026-12-27T07:15:30.123456789Z");
    private static final Instant TRUNCATED = Instant.parse("2026-12-27T07:15:30.123456Z");

    @Test
    void itemCreatedInverseReturnsSingleNodeItemDeletedAndPreservesMetadata() {
        ItemState item = sampleItem(ROOT_ID, EXTERNAL_PARENT_ID, "Widget", "12.50", 0L);
        ItemCreated created = new ItemCreated(EVENT_ID, ROOT_ID, "alice", WITH_NANOS, 2, item);

        ItemDeleted inverse = created.inverse();

        assertEquals(EVENT_ID, inverse.eventId());
        assertEquals(ROOT_ID, inverse.targetId());
        assertEquals("alice", inverse.actorId());
        assertEquals(TRUNCATED, inverse.occurredAt());
        assertEquals(2, inverse.payloadVersion());
        assertEquals(List.of(item), inverse.deletedSubtree());
        assertEquals(created, inverse.inverse());

        EngineState initial = new EngineState(Map.of(SIBLING_ID, sampleItem(SIBLING_ID, null, "Sibling", "1.00", 0L)));
        EngineState afterCreate = StateReducer.apply(initial, created);
        assertEquals(initial, StateReducer.apply(afterCreate, inverse));
    }

    @Test
    void itemCreatedInverseRejectsSelfReferencingItemConsistentlyWithItemDeleted() {
        ItemState selfRef = sampleItem(ROOT_ID, ROOT_ID, "SelfRef", "1.00", 0L);
        ItemCreated created = new ItemCreated(EVENT_ID, ROOT_ID, "alice", WITH_NANOS, 1, selfRef);

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, created::inverse);
        assertTrue(ex.getMessage().contains(ROOT_ID.toString()));
    }

    @Test
    void itemUpdatedInverseSwapsBeforeAndAfterAndIsInvolutive() {
        ItemState before = sampleItem(ROOT_ID, EXTERNAL_PARENT_ID, "Old", "10.00", 1L);
        ItemState after = sampleItem(ROOT_ID, EXTERNAL_PARENT_ID, "New", "25.75", 2L);
        ItemUpdated updated = new ItemUpdated(EVENT_ID, ROOT_ID, "bob", WITH_NANOS, 3, before, after);

        ItemUpdated inverse = updated.inverse();

        assertEquals(EVENT_ID, inverse.eventId());
        assertEquals(ROOT_ID, inverse.targetId());
        assertEquals("bob", inverse.actorId());
        assertEquals(TRUNCATED, inverse.occurredAt());
        assertEquals(3, inverse.payloadVersion());
        assertEquals(after, inverse.before());
        assertEquals(before, inverse.after());
        assertEquals(updated, inverse.inverse());

        EngineState s0 = new EngineState(Map.of(ROOT_ID, before));
        EngineState s1 = new EngineState(Map.of(ROOT_ID, after));
        assertEquals(s0, StateReducer.apply(StateReducer.apply(s0, updated), inverse));
        assertEquals(s1, StateReducer.apply(StateReducer.apply(s1, inverse), updated));
    }

    @Test
    void itemDeletedInverseRestoresSingleNodeAndRejectsMultiNodeSubtree() {
        ItemState root = sampleItem(ROOT_ID, EXTERNAL_PARENT_ID, "Root", "50.00", 1L);
        ItemDeleted singleDelete = new ItemDeleted(EVENT_ID, ROOT_ID, "carol", WITH_NANOS, 2, List.of(root));

        ItemCreated restored = singleDelete.inverse();

        assertEquals(EVENT_ID, restored.eventId());
        assertEquals(ROOT_ID, restored.targetId());
        assertEquals("carol", restored.actorId());
        assertEquals(TRUNCATED, restored.occurredAt());
        assertEquals(2, restored.payloadVersion());
        assertEquals(root, restored.item());
        assertEquals(singleDelete, restored.inverse());

        EngineState s0 = new EngineState(Map.of(ROOT_ID, root));
        assertEquals(s0, StateReducer.apply(StateReducer.apply(s0, singleDelete), restored));

        ItemState child = sampleItem(CHILD_ID, ROOT_ID, "Child", "10.00", 0L);
        ItemDeleted multiDelete = new ItemDeleted(EVENT_ID, ROOT_ID, "carol", WITH_NANOS, 2, List.of(root, child));

        UnsupportedOperationException ex = assertThrows(UnsupportedOperationException.class, multiDelete::inverse);
        assertTrue(ex.getMessage().contains("2"));
        assertTrue(ex.getMessage().contains("parent-first"));
    }

    @Test
    void inverseDoesNotAlterCanonicalJsonOrEmitExtraProperty() throws JsonProcessingException {
        ItemState before = sampleItem(ROOT_ID, null, "Old", "1.00", 0L);
        ItemState after = sampleItem(ROOT_ID, null, "New", "2.00", 1L);

        ItemCreated created = new ItemCreated(EVENT_ID, ROOT_ID, "alice", WITH_NANOS, 1, before);
        ItemUpdated updated = new ItemUpdated(EVENT_ID, ROOT_ID, "bob", WITH_NANOS, 1, before, after);
        ItemDeleted deleted = new ItemDeleted(EVENT_ID, ROOT_ID, "carol", WITH_NANOS, 1, List.of(before));

        for (Event event : List.of(created, updated, deleted)) {
            String json = MAPPER.writeValueAsString(event);
            assertFalse(json.contains("\"inverse\""), "canonical JSON must not include inverse()");

            Event inverse = event.inverse();
            String inverseJson = MAPPER.writeValueAsString(inverse);
            assertFalse(inverseJson.contains("\"inverse\""), "inverse canonical JSON must not include inverse()");

            Event decoded = MAPPER.readValue(inverseJson, inverse.getClass());
            assertEquals(inverse, decoded);
            assertEquals(inverseJson, MAPPER.writeValueAsString(decoded));
        }
    }

    @Property(tries = 1000)
    void applyThenInverseRestoresInitialState(@ForAll("invertibleTransitions") Transition transition) {
        EngineState initial = transition.initial();
        Event event = transition.event();
        Event inverse = event.inverse();

        EngineState afterApply = StateReducer.apply(initial, event);
        EngineState afterUndo = StateReducer.apply(afterApply, inverse);

        assertEquals(initial, afterUndo);
        assertEquals(event, inverse.inverse());
    }

    @Property(tries = 1000)
    void applyInverseThenOriginalRestoresPostState(@ForAll("invertibleTransitions") Transition transition) {
        EngineState postState = StateReducer.apply(transition.initial(), transition.event());
        Event event = transition.event();
        Event inverse = event.inverse();

        EngineState afterInverse = StateReducer.apply(postState, inverse);
        EngineState afterRedo = StateReducer.apply(afterInverse, event);

        assertEquals(postState, afterRedo);
    }

    @Property(tries = 1000)
    void inversePreservesMetadataMicrosecondTimestampAndIsDeterministic(
            @ForAll("invertibleTransitions") Transition transition
    ) {
        Event event = transition.event();
        Event firstInverse = event.inverse();
        Event secondInverse = event.inverse();

        assertEquals(firstInverse, secondInverse);
        assertEquals(event.eventId(), firstInverse.eventId());
        assertEquals(event.targetId(), firstInverse.targetId());
        assertEquals(event.actorId(), firstInverse.actorId());
        assertEquals(event.payloadVersion(), firstInverse.payloadVersion());
        assertEquals(event.occurredAt().truncatedTo(ChronoUnit.MICROS), firstInverse.occurredAt());
    }

    @Property(tries = 1000)
    void inverseRoundTripsThroughCanonicalJson(@ForAll("invertibleTransitions") Transition transition)
            throws JsonProcessingException {
        Event inverse = transition.event().inverse();
        String json = MAPPER.writeValueAsString(inverse);
        Event decoded = MAPPER.readValue(json, inverse.getClass());

        assertFalse(json.contains("\"inverse\""));
        assertEquals(inverse, decoded);
        assertEquals(json, MAPPER.writeValueAsString(decoded));
    }

    @Provide
    Arbitrary<Transition> invertibleTransitions() {
        Arbitrary<Transition> creates = Combinators.combine(
                uuids(), actorIds(), instantsWithNanos(), payloadVersions(), nonSelfReferencingItems()
        ).as((eventId, actorId, occurredAt, version, item) -> new Transition(
                EngineState.empty(),
                new ItemCreated(eventId, item.id(), actorId, occurredAt, version, item)
        ));

        Arbitrary<Transition> updates = Combinators.combine(
                uuids(), actorIds(), instantsWithNanos(), payloadVersions(), nonSelfReferencingItems(), nonSelfReferencingItems()
        ).as((eventId, actorId, occurredAt, version, before, afterTemplate) -> {
            UUID safeParent = before.id().equals(afterTemplate.parentId()) ? null : afterTemplate.parentId();
            ItemState after = new ItemState(
                    before.id(),
                    safeParent,
                    afterTemplate.name(),
                    afterTemplate.amount(),
                    afterTemplate.tags(),
                    afterTemplate.attributes(),
                    before.version() + 1,
                    afterTemplate.updatedAt()
            );
            return new Transition(
                    new EngineState(Map.of(before.id(), before)),
                    new ItemUpdated(eventId, before.id(), actorId, occurredAt, version, before, after)
            );
        });

        Arbitrary<Transition> singleDeletes = Combinators.combine(
                uuids(), actorIds(), instantsWithNanos(), payloadVersions(), nonSelfReferencingItems()
        ).as((eventId, actorId, occurredAt, version, item) -> new Transition(
                new EngineState(Map.of(item.id(), item)),
                new ItemDeleted(eventId, item.id(), actorId, occurredAt, version, List.of(item))
        ));

        return Arbitraries.oneOf(creates, updates, singleDeletes);
    }

    @Provide
    Arbitrary<UUID> uuids() {
        return Arbitraries.longs().tuple2().map(t -> new UUID(t.get1(), t.get2()));
    }

    @Provide
    Arbitrary<String> actorIds() {
        return Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(20);
    }

    @Provide
    Arbitrary<Integer> payloadVersions() {
        return Arbitraries.integers().between(1, 100);
    }

    @Provide
    Arbitrary<Instant> instantsWithNanos() {
        return Combinators.combine(
                Arbitraries.longs().between(
                        Instant.parse("2020-01-01T00:00:00Z").getEpochSecond(),
                        Instant.parse("2035-01-01T00:00:00Z").getEpochSecond()
                ),
                Arbitraries.integers().between(0, 999_999_999)
        ).as(Instant::ofEpochSecond);
    }

    @Provide
    Arbitrary<ItemState> nonSelfReferencingItems() {
        Arbitrary<UUID> parentIds = Arbitraries.oneOf(Arbitraries.just(null), uuids());
        Arbitrary<String> names = Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(24);
        Arbitrary<BigDecimal> amounts = Arbitraries.bigDecimals()
                .between(new BigDecimal("-100000.00"), new BigDecimal("100000.00"))
                .ofScale(2);
        Arbitrary<List<String>> tags = Arbitraries.strings().alpha().numeric().ofMaxLength(12)
                .list().ofMaxSize(4);
        Arbitrary<Map<String, String>> attributes = Arbitraries.maps(
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(8),
                Arbitraries.strings().alpha().numeric().ofMaxLength(12)
        ).ofMaxSize(4);
        Arbitrary<Long> versions = Arbitraries.longs().between(0L, 10_000L);

        return Combinators.combine(uuids(), parentIds, names, amounts, tags, attributes, versions, instantsWithNanos())
                .as((id, parentId, name, amount, tagList, attrMap, version, updatedAt) -> {
                    UUID safeParent = id.equals(parentId) ? null : parentId;
                    return new ItemState(id, safeParent, name, amount, tagList, attrMap, version, updatedAt);
                });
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
                TRUNCATED
        );
    }

    private record Transition(EngineState initial, Event event) {
    }
}
