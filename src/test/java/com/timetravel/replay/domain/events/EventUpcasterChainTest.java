package com.timetravel.replay.domain.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused JUnit 5 unit tests and jqwik property tests for WBS 2.6
 * ({@link EventUpcaster} and {@link EventUpcasterChain}).
 */
class EventUpcasterChainTest {

    private static final ObjectMapper MAPPER = CanonicalObjectMapper.get();
    private static final EventUpcasterChain ITEM_CREATED_V3_CHAIN = buildItemCreatedV3Chain();

    private static EventUpcasterChain buildItemCreatedV3Chain() {
        EventUpcaster v1ToV2 = new EventUpcaster() {
            @Override
            public String logicalEventType() {
                return EventTypeRegistry.ITEM_CREATED;
            }

            @Override
            public int fromVersion() {
                return 1;
            }

            @Override
            public ObjectNode upcast(ObjectNode payload) {
                // Remove obsolete top-level metadata field.
                payload.remove("deprecatedMeta");

                ObjectNode item = (ObjectNode) payload.get("item");
                if (item != null) {
                    // Rename v1 "title" -> v2 "name".
                    if (item.has("title")) {
                        item.set("name", item.remove("title"));
                    }
                    // Remove obsolete v1 "legacyNotes" field.
                    item.remove("legacyNotes");
                    // Default missing attributes map.
                    if (!item.has("attributes")) {
                        item.set("attributes", MAPPER.createObjectNode());
                    }
                }
                return payload;
            }
        };

        EventUpcaster v2ToV3 = new EventUpcaster() {
            @Override
            public String logicalEventType() {
                return EventTypeRegistry.ITEM_CREATED;
            }

            @Override
            public int fromVersion() {
                return 2;
            }

            @Override
            public ObjectNode upcast(ObjectNode payload) {
                ObjectNode item = (ObjectNode) payload.get("item");
                if (item != null) {
                    // Rename v2 "price" -> v3 "amount" (preserving BigDecimal JSON node).
                    if (item.has("price")) {
                        item.set("amount", item.remove("price"));
                    }
                    // Default missing tags array.
                    if (!item.has("tags")) {
                        item.set("tags", MAPPER.createArrayNode());
                    }
                }
                return payload;
            }
        };

        return EventUpcasterChain.builder()
                .currentVersion(EventTypeRegistry.ITEM_CREATED, 3)
                .register(v1ToV2)
                .register(v2ToV3)
                .build();
    }

    @Test
    void handWrittenV1PayloadWithRenamedAndRemovedFieldsUpcastsToCurrentVersion() throws JsonProcessingException {
        String handWrittenV1Json = """
                {
                  "actorId": "alice",
                  "deprecatedMeta": "obsolete-v1-flag",
                  "eventId": "01937f5e-1000-7000-8000-000000000001",
                  "item": {
                    "id": "01937f5e-2000-7000-8000-000000000001",
                    "legacyNotes": "remove-me",
                    "parentId": null,
                    "price": 199.90,
                    "title": "Legacy Widget",
                    "updatedAt": "2026-12-27T07:15:30.123456Z",
                    "version": 0
                  },
                  "occurredAt": "2026-12-27T07:15:30.123456Z",
                  "payloadVersion": 1,
                  "targetId": "01937f5e-2000-7000-8000-000000000001"
                }
                """;

        ObjectNode upgraded = ITEM_CREATED_V3_CHAIN.upcastPayload(
                EventTypeRegistry.ITEM_CREATED, 1, handWrittenV1Json
        );
        assertEquals(3, upgraded.get("payloadVersion").intValue());
        assertFalse(upgraded.has("deprecatedMeta"));
        ObjectNode upgradedItem = (ObjectNode) upgraded.get("item");
        assertFalse(upgradedItem.has("title"));
        assertFalse(upgradedItem.has("price"));
        assertFalse(upgradedItem.has("legacyNotes"));
        assertEquals("Legacy Widget", upgradedItem.get("name").asText());
        assertTrue(upgradedItem.get("amount").isBigDecimal());
        assertEquals(new BigDecimal("199.90"), upgradedItem.get("amount").decimalValue());
        assertTrue(upgradedItem.get("attributes").isObject());
        assertTrue(upgradedItem.get("tags").isArray());

        Event event = ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, handWrittenV1Json);
        ItemCreated created = assertInstanceOf(ItemCreated.class, event);

        assertEquals(3, created.payloadVersion());
        assertEquals("alice", created.actorId());
        assertEquals(UUID.fromString("01937f5e-1000-7000-8000-000000000001"), created.eventId());
        assertEquals(UUID.fromString("01937f5e-2000-7000-8000-000000000001"), created.targetId());
        assertEquals(Instant.parse("2026-12-27T07:15:30.123456Z"), created.occurredAt());
        assertEquals("Legacy Widget", created.item().name());
        assertEquals(new BigDecimal("199.90"), created.item().amount());
        assertEquals(List.of(), created.item().tags());
        assertEquals(Map.of(), created.item().attributes());

        String canonical = MAPPER.writeValueAsString(created);
        assertFalse(canonical.contains("@class"));
        assertTrue(canonical.contains("\"occurredAt\":\"2026-12-27T07:15:30.123456Z\""));
        assertTrue(canonical.contains("\"amount\":199.90"));
        assertFalse(canonical.contains("legacyNotes"));
        assertFalse(canonical.contains("deprecatedMeta"));
    }

    @Test
    void defaultChainPassesThroughCurrentV1PayloadsLosslessly() throws JsonProcessingException {
        EventUpcasterChain defaultChain = EventUpcasterChain.defaultChain();
        assertEquals(
                EventTypeRegistry.defaultRegistry().registeredNames(),
                defaultChain.registeredTypes()
        );
        for (String logicalName : defaultChain.registeredTypes()) {
            assertEquals(1, defaultChain.currentVersionOf(logicalName));
            assertFalse(defaultChain.hasUpcaster(logicalName, 1));
        }

        UUID eventId = UUID.fromString("01937f5e-1000-7000-8000-000000000010");
        UUID itemId = UUID.fromString("01937f5e-2000-7000-8000-000000000010");
        Instant now = Instant.parse("2026-12-27T08:00:00.654321Z");
        ItemState item = new ItemState(
                itemId, null, "Item", new BigDecimal("42.500"), List.of("a"), Map.of("k", "v"), 1L, now
        );
        ItemState updatedItem = new ItemState(
                itemId, null, "Item2", new BigDecimal("43.000"), List.of("a", "b"), Map.of("k", "v2"), 2L, now
        );

        List<Event> events = List.of(
                new ItemCreated(eventId, itemId, "alice", now, 1, item),
                new ItemUpdated(eventId, itemId, "alice", now, 1, item, updatedItem),
                new ItemDeleted(eventId, itemId, "alice", now, 1, List.of(updatedItem))
        );

        for (Event expected : events) {
            String logicalName = EventTypeRegistry.defaultRegistry().logicalNameOf(expected);
            String json = MAPPER.writeValueAsString(expected);
            assertEquals(expected, defaultChain.deserialize(logicalName, 1, json));
            assertEquals(expected, defaultChain.deserialize(logicalName, json));
        }
    }

    @Test
    void rejectsUnsupportedFutureDowngradeAndMismatchedVersions() {
        String validV1 = """
                {
                  "actorId": "alice",
                  "eventId": "01937f5e-1000-7000-8000-000000000001",
                  "item": {
                    "id": "01937f5e-2000-7000-8000-000000000001",
                    "name": "Widget",
                    "amount": 10.00,
                    "tags": [],
                    "attributes": {},
                    "updatedAt": "2026-12-27T07:15:30.123456Z",
                    "version": 0
                  },
                  "occurredAt": "2026-12-27T07:15:30.123456Z",
                  "payloadVersion": 1,
                  "targetId": "01937f5e-2000-7000-8000-000000000001"
                }
                """;

        // Null/blank/unregistered logical event types.
        assertThrows(IllegalArgumentException.class, () -> ITEM_CREATED_V3_CHAIN.deserialize(null, 1, validV1));
        assertThrows(IllegalArgumentException.class, () -> ITEM_CREATED_V3_CHAIN.deserialize("", 1, validV1));
        assertThrows(IllegalArgumentException.class, () -> ITEM_CREATED_V3_CHAIN.deserialize("   ", 1, validV1));
        assertThrows(IllegalArgumentException.class, () -> ITEM_CREATED_V3_CHAIN.deserialize("item.unknown", 1, validV1));
        assertThrows(IllegalArgumentException.class, () -> ITEM_CREATED_V3_CHAIN.currentVersionOf(null));
        assertThrows(IllegalArgumentException.class, () -> ITEM_CREATED_V3_CHAIN.currentVersionOf("item.unknown"));

        // Non-positive and future versions.
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, 0, validV1));
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, -2, validV1));
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, 4, validV1));

        // Header vs embedded payloadVersion mismatch.
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, 2, validV1));

        // Missing or non-integer payloadVersion when reading from JSON directly.
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, "{}"));
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, "{\"payloadVersion\":\"1\"}"));
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, "{\"payloadVersion\":0}"));

        // Blank, malformed, and non-object JSON.
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, 1, null));
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, 1, "  "));
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, 1, "{not-json"));
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, 1, "[]"));
    }

    @Test
    void builderRejectsGapsDuplicatesDowngradesJumpsAndInvalidRegistrations() {
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder(null));
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder().register(null));
        assertThrows(IllegalArgumentException.class,
                () -> EventUpcasterChain.builder().currentVersion("item.unknown", 2));
        assertThrows(IllegalArgumentException.class,
                () -> EventUpcasterChain.builder().currentVersion(EventTypeRegistry.ITEM_CREATED, 0));

        // Downgrade (v2 -> v1).
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder()
                .register(stubUpcaster(EventTypeRegistry.ITEM_CREATED, 2, 1)));

        // Jump/skip (v1 -> v3).
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder()
                .register(stubUpcaster(EventTypeRegistry.ITEM_CREATED, 1, 3)));

        // No-op (v1 -> v1).
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder()
                .register(stubUpcaster(EventTypeRegistry.ITEM_CREATED, 1, 1)));

        // Non-positive fromVersion.
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder()
                .register(stubUpcaster(EventTypeRegistry.ITEM_CREATED, 0, 1)));

        // Unregistered logical type.
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder()
                .register(stubUpcaster("item.unknown", 1, 2)));

        // Duplicate (logicalEventType, fromVersion).
        EventUpcasterChain.Builder dupBuilder = EventUpcasterChain.builder()
                .register(stubUpcaster(EventTypeRegistry.ITEM_CREATED, 1, 2));
        assertThrows(IllegalArgumentException.class,
                () -> dupBuilder.register(stubUpcaster(EventTypeRegistry.ITEM_CREATED, 1, 2)));

        // Missing v1 -> v2 when currentVersion is 2.
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder()
                .currentVersion(EventTypeRegistry.ITEM_CREATED, 2)
                .build());

        // Gap at v2 -> v3 when currentVersion is 3.
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder()
                .currentVersion(EventTypeRegistry.ITEM_CREATED, 3)
                .register(stubUpcaster(EventTypeRegistry.ITEM_CREATED, 1, 2))
                .build());

        // Gap at v1 -> v2 when only v2 -> v3 is registered.
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder()
                .register(stubUpcaster(EventTypeRegistry.ITEM_CREATED, 2, 3))
                .build());

        // Upcaster exceeds explicit currentVersion.
        assertThrows(IllegalArgumentException.class, () -> EventUpcasterChain.builder()
                .currentVersion(EventTypeRegistry.ITEM_CREATED, 1)
                .register(stubUpcaster(EventTypeRegistry.ITEM_CREATED, 1, 2))
                .build());

        // Upcaster returning null fails loudly.
        EventUpcasterChain nullReturningChain = EventUpcasterChain.builder()
                .register(new EventUpcaster() {
                    @Override
                    public String logicalEventType() {
                        return EventTypeRegistry.ITEM_CREATED;
                    }

                    @Override
                    public int fromVersion() {
                        return 1;
                    }

                    @Override
                    public ObjectNode upcast(ObjectNode payload) {
                        return null;
                    }
                })
                .build();
        assertThrows(IllegalStateException.class,
                () -> nullReturningChain.upcastPayload(EventTypeRegistry.ITEM_CREATED, 1, "{\"payloadVersion\":1}"));
    }

    @Test
    void upcastDoesNotMutateCallerObjectNodeAndExposesNoGetterOrIsMethods() {
        ObjectNode original = MAPPER.createObjectNode();
        original.put("payloadVersion", 1);
        original.put("deprecatedMeta", "drop");
        ObjectNode item = original.putObject("item");
        item.put("title", "Original");
        item.put("legacyNotes", "notes");
        item.put("price", new BigDecimal("12.34"));

        String snapshotBefore = original.toString();
        ObjectNode upgraded = ITEM_CREATED_V3_CHAIN.upcastPayload(EventTypeRegistry.ITEM_CREATED, 1, original);

        assertEquals(snapshotBefore, original.toString());
        assertEquals(3, upgraded.get("payloadVersion").intValue());
        assertTrue(original.has("deprecatedMeta"));
        assertTrue(original.get("item").has("title"));
        assertFalse(upgraded.has("deprecatedMeta"));
        assertFalse(upgraded.get("item").has("title"));

        assertThrows(UnsupportedOperationException.class,
                () -> ITEM_CREATED_V3_CHAIN.registeredTypes().add("item.extra"));

        for (Class<?> apiType : List.of(EventUpcaster.class, EventUpcasterChain.class)) {
            List<String> offending = Arrays.stream(apiType.getDeclaredMethods())
                    .filter(m -> Modifier.isPublic(m.getModifiers()))
                    .map(Method::getName)
                    .filter(name -> name.startsWith("get") || name.startsWith("is"))
                    .collect(Collectors.toList());
            assertEquals(List.of(), offending, apiType.getSimpleName() + " must not declare public get*/is* methods");
        }
    }

    @Property(tries = 1000)
    void multiStepUpcastProducesDeterministicCanonicalJsonAndExactBigDecimal(
            @ForAll("uuids") UUID eventId,
            @ForAll("uuids") UUID itemId,
            @ForAll("actors") String actorId,
            @ForAll("names") String name,
            @ForAll("amounts") BigDecimal amount,
            @ForAll("microInstants") Instant occurredAt,
            @ForAll("legacyNotes") String legacyNote
    ) throws JsonProcessingException {
        ObjectNode v1 = JsonNodeFactory.withExactBigDecimals(true).objectNode();
        v1.put("eventId", eventId.toString());
        v1.put("targetId", itemId.toString());
        v1.put("actorId", actorId);
        v1.put("occurredAt", occurredAt.toString());
        v1.put("payloadVersion", 1);
        v1.put("deprecatedMeta", legacyNote);

        ObjectNode v1Item = v1.putObject("item");
        v1Item.put("id", itemId.toString());
        v1Item.putNull("parentId");
        v1Item.put("title", name);
        v1Item.put("price", amount);
        v1Item.put("legacyNotes", legacyNote);
        v1Item.put("version", 0L);
        v1Item.put("updatedAt", occurredAt.toString());

        String rawV1Json = MAPPER.writeValueAsString(v1);
        Event result = ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, rawV1Json);
        ItemCreated created = assertInstanceOf(ItemCreated.class, result);

        ItemState expectedItem = new ItemState(itemId, null, name, amount, List.of(), Map.of(), 0L, occurredAt);
        ItemCreated expected = new ItemCreated(eventId, itemId, actorId, occurredAt, 3, expectedItem);

        assertEquals(expected, created);
        assertEquals(amount, created.item().amount());
        assertEquals(3, created.payloadVersion());

        String canonical = MAPPER.writeValueAsString(created);
        assertFalse(canonical.contains("@class"));
        assertFalse(canonical.contains("legacyNotes"));
        assertFalse(canonical.contains("deprecatedMeta"));
        assertTrue(canonical.contains(occurredAt.toString()));
    }

    @Property(tries = 1000)
    void upcastChainIsIdempotentAcrossRepeatedRuns(
            @ForAll("uuids") UUID eventId,
            @ForAll("uuids") UUID itemId,
            @ForAll("actors") String actorId,
            @ForAll("names") String name,
            @ForAll("amounts") BigDecimal amount,
            @ForAll("microInstants") Instant occurredAt
    ) throws JsonProcessingException {
        ObjectNode v1 = JsonNodeFactory.withExactBigDecimals(true).objectNode();
        v1.put("eventId", eventId.toString());
        v1.put("targetId", itemId.toString());
        v1.put("actorId", actorId);
        v1.put("occurredAt", occurredAt.toString());
        v1.put("payloadVersion", 1);
        v1.put("deprecatedMeta", "temp");

        ObjectNode v1Item = v1.putObject("item");
        v1Item.put("id", itemId.toString());
        v1Item.putNull("parentId");
        v1Item.put("title", name);
        v1Item.put("price", amount);
        v1Item.put("legacyNotes", "temp");
        v1Item.put("version", 0L);
        v1Item.put("updatedAt", occurredAt.toString());

        String rawV1Json = MAPPER.writeValueAsString(v1);
        Event first = ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, 1, rawV1Json);
        Event second = ITEM_CREATED_V3_CHAIN.deserialize(EventTypeRegistry.ITEM_CREATED, 1, rawV1Json);

        assertEquals(first, second);
        assertEquals(MAPPER.writeValueAsString(first), MAPPER.writeValueAsString(second));
    }

    @Property(tries = 1000)
    void futureVersionsAreAlwaysRejected(
            @ForAll("registeredTypes") String logicalType,
            @ForAll("positiveOffsets") int offset
    ) {
        int futureVersion = ITEM_CREATED_V3_CHAIN.currentVersionOf(logicalType) + offset;
        String json = "{\"payloadVersion\":" + futureVersion + "}";
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.upcastPayload(logicalType, futureVersion, json));
    }

    @Property(tries = 1000)
    void nonPositiveVersionsAreAlwaysRejected(
            @ForAll("registeredTypes") String logicalType,
            @ForAll("nonPositiveVersions") int invalidVersion
    ) {
        String json = "{\"payloadVersion\":" + invalidVersion + "}";
        assertThrows(IllegalArgumentException.class,
                () -> ITEM_CREATED_V3_CHAIN.upcastPayload(logicalType, invalidVersion, json));
    }

    private static EventUpcaster stubUpcaster(String logicalType, int from, int to) {
        return new EventUpcaster() {
            @Override
            public String logicalEventType() {
                return logicalType;
            }

            @Override
            public int fromVersion() {
                return from;
            }

            @Override
            public int toVersion() {
                return to;
            }

            @Override
            public ObjectNode upcast(ObjectNode payload) {
                return payload;
            }
        };
    }

    @Provide
    Arbitrary<String> registeredTypes() {
        return Arbitraries.of(ITEM_CREATED_V3_CHAIN.registeredTypes());
    }

    @Provide
    Arbitrary<Integer> positiveOffsets() {
        return Arbitraries.integers().between(1, 1000);
    }

    @Provide
    Arbitrary<Integer> nonPositiveVersions() {
        return Arbitraries.integers().between(-1000, 0);
    }

    @Provide
    Arbitrary<UUID> uuids() {
        return Combinators.combine(Arbitraries.longs(), Arbitraries.longs()).as(UUID::new);
    }

    @Provide
    Arbitrary<String> actors() {
        return Arbitraries.strings().alpha().numeric().withChars('-', '_').ofMinLength(1).ofMaxLength(24);
    }

    @Provide
    Arbitrary<String> names() {
        return Arbitraries.strings().alpha().numeric().withChars(' ', '-', '_').ofMinLength(1).ofMaxLength(32)
                .filter(s -> !s.isBlank());
    }

    @Provide
    Arbitrary<String> legacyNotes() {
        return Arbitraries.strings().ascii().ofMinLength(0).ofMaxLength(40);
    }

    @Provide
    Arbitrary<BigDecimal> amounts() {
        return Arbitraries.bigDecimals()
                .between(new BigDecimal("-999999.9999"), new BigDecimal("999999.9999"))
                .ofScale(4);
    }

    @Provide
    Arbitrary<Instant> microInstants() {
        long minEpochMicros = Instant.parse("2000-01-01T00:00:00Z").toEpochMilli() * 1000L;
        long maxEpochMicros = Instant.parse("2050-12-31T23:59:59Z").toEpochMilli() * 1000L;
        return Arbitraries.longs()
                .between(minEpochMicros, maxEpochMicros)
                .map(micros -> Instant.EPOCH.plus(micros, ChronoUnit.MICROS));
    }
}
