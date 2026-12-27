package com.timetravel.replay.domain.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused JUnit 5 unit tests and jqwik property tests for WBS 2.2 immutable
 * event records ({@link Event}, {@link ItemCreated}, {@link ItemUpdated}, and
 * {@link ItemDeleted}) and their compatibility with
 * {@link CanonicalObjectMapper#get()}.
 */
class EventImmutabilityAndSerializationTest {

    private static final ObjectMapper MAPPER = CanonicalObjectMapper.get();
    private static final UUID EVENT_ID = UUID.fromString("01937f5e-aaaa-7000-8000-000000000001");
    private static final UUID TARGET_ID = UUID.fromString("01937f5e-bbbb-7000-8000-000000000002");
    private static final UUID EXTERNAL_PARENT_ID = UUID.fromString("01937f5e-0000-7000-8000-000000000000");
    private static final Instant WITH_NANOS = Instant.parse("2026-12-27T07:15:30.123456789Z");
    private static final Instant TRUNCATED = Instant.parse("2026-12-27T07:15:30.123456Z");

    @Test
    void eventIsSealedWithExpectedPermittedSubtypes() {
        assertTrue(Event.class.isSealed());
        assertEquals(
                Set.of(ItemCreated.class, ItemUpdated.class, ItemDeleted.class),
                Set.of(Event.class.getPermittedSubclasses())
        );
    }

    @Test
    void itemCreatedTruncatesTimestampDefensivelyCopiesAndValidates() {
        ItemState item = sampleItem(TARGET_ID, null, "Alpha", "12.34", 0L);

        ItemCreated event = new ItemCreated(EVENT_ID, TARGET_ID, "alice", WITH_NANOS, 1, item);

        assertEquals(TRUNCATED, event.occurredAt());
        assertNotSame(item, event.item());
        assertEquals(item, event.item());

        UUID otherId = UUID.randomUUID();
        assertThrows(NullPointerException.class, () ->
                new ItemCreated(null, TARGET_ID, "alice", WITH_NANOS, 1, item));
        assertThrows(NullPointerException.class, () ->
                new ItemCreated(EVENT_ID, null, "alice", WITH_NANOS, 1, item));
        assertThrows(IllegalArgumentException.class, () ->
                new ItemCreated(EVENT_ID, TARGET_ID, "   ", WITH_NANOS, 1, item));
        assertThrows(NullPointerException.class, () ->
                new ItemCreated(EVENT_ID, TARGET_ID, "alice", null, 1, item));
        assertThrows(IllegalArgumentException.class, () ->
                new ItemCreated(EVENT_ID, TARGET_ID, "alice", WITH_NANOS, 0, item));
        assertThrows(NullPointerException.class, () ->
                new ItemCreated(EVENT_ID, TARGET_ID, "alice", WITH_NANOS, 1, null));
        assertThrows(IllegalArgumentException.class, () ->
                new ItemCreated(EVENT_ID, otherId, "alice", WITH_NANOS, 1, item));
    }

    @Test
    void itemUpdatedCapturesPreAndPostImagesAndValidatesIds() {
        ItemState before = sampleItem(TARGET_ID, EXTERNAL_PARENT_ID, "Old", "10.00", 1L);
        ItemState after = sampleItem(TARGET_ID, EXTERNAL_PARENT_ID, "New", "15.50", 2L);

        ItemUpdated event = new ItemUpdated(EVENT_ID, TARGET_ID, "bob", WITH_NANOS, 2, before, after);

        assertEquals(TRUNCATED, event.occurredAt());
        assertNotSame(before, event.before());
        assertNotSame(after, event.after());
        assertEquals(before, event.before());
        assertEquals(after, event.after());

        ItemState wrongId = sampleItem(UUID.randomUUID(), null, "Wrong", "1.00", 0L);
        assertThrows(IllegalArgumentException.class, () ->
                new ItemUpdated(EVENT_ID, TARGET_ID, "bob", WITH_NANOS, 1, wrongId, after));
        assertThrows(IllegalArgumentException.class, () ->
                new ItemUpdated(EVENT_ID, TARGET_ID, "bob", WITH_NANOS, 1, before, wrongId));
        assertThrows(NullPointerException.class, () ->
                new ItemUpdated(EVENT_ID, TARGET_ID, "bob", WITH_NANOS, 1, null, after));
        assertThrows(NullPointerException.class, () ->
                new ItemUpdated(EVENT_ID, TARGET_ID, "bob", WITH_NANOS, 1, before, null));
        assertThrows(IllegalArgumentException.class, () ->
                new ItemUpdated(EVENT_ID, TARGET_ID, "", WITH_NANOS, 1, before, after));
        assertThrows(IllegalArgumentException.class, () ->
                new ItemUpdated(EVENT_ID, TARGET_ID, "bob", WITH_NANOS, -1, before, after));
    }

    @Test
    void itemDeletedDefensivelyCopiesSubtreeAndValidatesHierarchy() {
        UUID childId = UUID.fromString("01937f5e-cccc-7000-8000-000000000003");
        UUID grandChildId = UUID.fromString("01937f5e-dddd-7000-8000-000000000004");

        ItemState rootWithExternalParent = sampleItem(TARGET_ID, EXTERNAL_PARENT_ID, "Branch", "5.00", 2L);
        ItemState child = sampleItem(childId, TARGET_ID, "Child", "3.00", 1L);
        ItemState grandChild = sampleItem(grandChildId, childId, "GrandChild", "1.00", 0L);

        List<ItemState> mutable = new ArrayList<>(List.of(rootWithExternalParent, child, grandChild));
        ItemDeleted event = new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, mutable);

        // Mutating caller list must not affect event.
        mutable.clear();

        assertEquals(TRUNCATED, event.occurredAt());
        assertEquals(3, event.deletedSubtree().size());
        assertNotSame(rootWithExternalParent, event.deletedSubtree().getFirst());
        assertThrows(UnsupportedOperationException.class, () -> event.deletedSubtree().add(child));

        // Top-level root with null parentId is valid.
        ItemState topRoot = sampleItem(TARGET_ID, null, "Top", "1.00", 0L);
        ItemDeleted topDeleted = new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, List.of(topRoot));
        assertEquals(1, topDeleted.deletedSubtree().size());

        // Reject invalid subtree captures.
        assertThrows(NullPointerException.class, () ->
                new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, null));
        assertThrows(IllegalArgumentException.class, () ->
                new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, List.of()));

        List<ItemState> withNull = new ArrayList<>();
        withNull.add(topRoot);
        withNull.add(null);
        assertThrows(NullPointerException.class, () ->
                new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, withNull));

        // Duplicate item ID.
        assertThrows(IllegalArgumentException.class, () ->
                new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, List.of(topRoot, topRoot)));

        // Missing target root item.
        assertThrows(IllegalArgumentException.class, () ->
                new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, List.of(child)));

        // Root parentId pointing inside deletedSubtree.
        ItemState cyclicRoot = sampleItem(TARGET_ID, childId, "Cyclic", "1.00", 0L);
        assertThrows(IllegalArgumentException.class, () ->
                new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, List.of(cyclicRoot, child)));

        // Descendant with null parentId.
        ItemState orphanNull = sampleItem(childId, null, "Orphan", "1.00", 0L);
        assertThrows(IllegalArgumentException.class, () ->
                new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, List.of(topRoot, orphanNull)));

        // Descendant with parentId outside deletedSubtree.
        ItemState orphanExternal = sampleItem(childId, EXTERNAL_PARENT_ID, "OrphanExt", "1.00", 0L);
        assertThrows(IllegalArgumentException.class, () ->
                new ItemDeleted(EVENT_ID, TARGET_ID, "carol", WITH_NANOS, 1, List.of(topRoot, orphanExternal)));
    }

    @Test
    void canonicalJsonForEventsUsesAlphabeticalOrderNoDefaultTypingAndIgnoresUnknownFields()
            throws JsonProcessingException {
        Map<String, String> attrs = new LinkedHashMap<>();
        attrs.put("zeta", "last");
        attrs.put("alpha", "first");

        ItemState item = new ItemState(
                TARGET_ID,
                null,
                "Widget",
                new BigDecimal("42.50"),
                List.of("b", "a"),
                attrs,
                0L,
                TRUNCATED
        );
        ItemCreated created = new ItemCreated(EVENT_ID, TARGET_ID, "alice", WITH_NANOS, 1, item);

        String json = MAPPER.writeValueAsString(created);
        assertEquals(
                "{\"actorId\":\"alice\","
                        + "\"eventId\":\"01937f5e-aaaa-7000-8000-000000000001\","
                        + "\"item\":{\"amount\":42.50,"
                        + "\"attributes\":{\"alpha\":\"first\",\"zeta\":\"last\"},"
                        + "\"id\":\"01937f5e-bbbb-7000-8000-000000000002\","
                        + "\"name\":\"Widget\","
                        + "\"parentId\":null,"
                        + "\"tags\":[\"b\",\"a\"],"
                        + "\"updatedAt\":\"2026-12-27T07:15:30.123456Z\","
                        + "\"version\":0},"
                        + "\"occurredAt\":\"2026-12-27T07:15:30.123456Z\","
                        + "\"payloadVersion\":1,"
                        + "\"targetId\":\"01937f5e-bbbb-7000-8000-000000000002\"}",
                json
        );

        String withUnknownField = json.substring(0, json.length() - 1) + ",\"futureField\":\"ignored\"}";
        assertEquals(created, MAPPER.readValue(withUnknownField, ItemCreated.class));
    }

    @Property
    void itemCreatedRoundTripIsLosslessAndDeterministic(@ForAll("itemCreatedEvents") ItemCreated original)
            throws JsonProcessingException {
        String firstJson = MAPPER.writeValueAsString(original);
        ItemCreated decoded = MAPPER.readValue(firstJson, ItemCreated.class);
        String secondJson = MAPPER.writeValueAsString(decoded);

        assertEquals(original, decoded);
        assertEquals(firstJson, secondJson);
    }

    @Property
    void itemUpdatedRoundTripIsLosslessAndDeterministic(@ForAll("itemUpdatedEvents") ItemUpdated original)
            throws JsonProcessingException {
        String firstJson = MAPPER.writeValueAsString(original);
        ItemUpdated decoded = MAPPER.readValue(firstJson, ItemUpdated.class);
        String secondJson = MAPPER.writeValueAsString(decoded);

        assertEquals(original, decoded);
        assertEquals(firstJson, secondJson);
    }

    @Property
    void itemDeletedRoundTripIsLosslessAndDeterministic(@ForAll("itemDeletedEvents") ItemDeleted original)
            throws JsonProcessingException {
        String firstJson = MAPPER.writeValueAsString(original);
        ItemDeleted decoded = MAPPER.readValue(firstJson, ItemDeleted.class);
        String secondJson = MAPPER.writeValueAsString(decoded);

        assertEquals(original, decoded);
        assertEquals(firstJson, secondJson);
    }

    @Property
    void occurredAtIsAlwaysTruncatedToMicros(@ForAll("instantsWithNanos") Instant raw) {
        Instant expected = raw.truncatedTo(ChronoUnit.MICROS);
        ItemState item = sampleItem(TARGET_ID, null, "Item", "1.00", 0L);

        ItemCreated created = new ItemCreated(EVENT_ID, TARGET_ID, "alice", raw, 1, item);
        ItemUpdated updated = new ItemUpdated(EVENT_ID, TARGET_ID, "alice", raw, 1, item, item);
        ItemDeleted deleted = new ItemDeleted(EVENT_ID, TARGET_ID, "alice", raw, 1, List.of(item));

        assertEquals(expected, created.occurredAt());
        assertEquals(expected, updated.occurredAt());
        assertEquals(expected, deleted.occurredAt());
    }

    @Provide
    Arbitrary<ItemCreated> itemCreatedEvents() {
        return Combinators.combine(uuids(), actorIds(), instantsWithNanos(), payloadVersions(), itemStates())
                .as((eventId, actorId, occurredAt, version, item) ->
                        new ItemCreated(eventId, item.id(), actorId, occurredAt, version, item));
    }

    @Provide
    Arbitrary<ItemUpdated> itemUpdatedEvents() {
        return Combinators.combine(uuids(), actorIds(), instantsWithNanos(), payloadVersions(), itemStates(), itemStates())
                .as((eventId, actorId, occurredAt, version, before, afterTemplate) -> {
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
                    return new ItemUpdated(eventId, before.id(), actorId, occurredAt, version, before, after);
                });
    }

    @Provide
    Arbitrary<ItemDeleted> itemDeletedEvents() {
        return Combinators.combine(
                uuids(),
                actorIds(),
                instantsWithNanos(),
                payloadVersions(),
                itemStates().list().ofMinSize(1).ofMaxSize(5)
        ).as((eventId, actorId, occurredAt, version, templates) -> {
            List<ItemState> subtree = new ArrayList<>(templates.size());
            ItemState root = templates.getFirst();
            // Ensure root parentId is either null or does not collide with generated descendants.
            UUID rootId = root.id();
            subtree.add(new ItemState(
                    rootId,
                    null,
                    root.name(),
                    root.amount(),
                    root.tags(),
                    root.attributes(),
                    root.version(),
                    root.updatedAt()
            ));

            List<UUID> seenIds = new ArrayList<>();
            seenIds.add(rootId);
            for (int i = 1; i < templates.size(); i++) {
                ItemState t = templates.get(i);
                UUID id = seenIds.contains(t.id()) ? new UUID(t.id().getMostSignificantBits(), i) : t.id();
                if (seenIds.contains(id)) {
                    id = UUID.randomUUID();
                }
                UUID parentId = seenIds.get(i % seenIds.size());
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
                seenIds.add(id);
            }
            return new ItemDeleted(eventId, rootId, actorId, occurredAt, version, subtree);
        });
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
    Arbitrary<ItemState> itemStates() {
        Arbitrary<UUID> parentIds = Arbitraries.oneOf(Arbitraries.just(null), uuids());
        Arbitrary<String> names = Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(24);
        Arbitrary<BigDecimal> amounts = Arbitraries.bigDecimals()
                .between(new BigDecimal("-1000000.0000"), new BigDecimal("1000000.0000"))
                .ofScale(4);
        Arbitrary<List<String>> tags = Arbitraries.strings().alpha().numeric().ofMaxLength(12)
                .list().ofMaxSize(5);
        Arbitrary<Map<String, String>> attributes = Arbitraries.maps(
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(10),
                Arbitraries.strings().alpha().numeric().ofMaxLength(16)
        ).ofMaxSize(5);
        Arbitrary<Long> versions = Arbitraries.longs().between(0L, 1_000_000L);

        return Combinators.combine(uuids(), parentIds, names, amounts, tags, attributes, versions, instantsWithNanos())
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
                TRUNCATED
        );
    }
}
