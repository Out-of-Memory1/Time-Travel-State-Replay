package com.timetravel.replay.domain.state;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused unit and jqwik property tests for WBS 2.1 immutable state records
 * ({@link ItemState} and {@link EngineState}) and their compatibility with
 * {@link CanonicalObjectMapper#get()}.
 */
class StateImmutabilityAndSerializationTest {

    private static final ObjectMapper MAPPER = CanonicalObjectMapper.get();

    @Test
    void itemStateDefensivelyCopiesCollectionsAndTruncatesInstantToMicros() {
        UUID id = UUID.fromString("01937f5e-1111-7000-8000-000000000001");
        UUID parentId = UUID.fromString("01937f5e-0000-7000-8000-000000000000");
        List<String> mutableTags = new ArrayList<>(List.of("alpha", "beta"));
        Map<String, String> mutableAttrs = new HashMap<>();
        mutableAttrs.put("color", "blue");
        Instant withNanos = Instant.parse("2026-12-27T06:18:45.123456789Z");

        ItemState item = new ItemState(
                id,
                parentId,
                "Widget",
                new BigDecimal("19.95"),
                mutableTags,
                mutableAttrs,
                3L,
                withNanos
        );

        // Mutating caller collections must not affect ItemState.
        mutableTags.add("gamma");
        mutableAttrs.put("size", "large");

        assertEquals(List.of("alpha", "beta"), item.tags());
        assertEquals(Map.of("color", "blue"), item.attributes());
        assertEquals(Instant.parse("2026-12-27T06:18:45.123456Z"), item.updatedAt());

        // Returned collections must be unmodifiable.
        assertThrows(UnsupportedOperationException.class, () -> item.tags().add("delta"));
        assertThrows(UnsupportedOperationException.class, () -> item.attributes().put("k", "v"));
    }

    @Test
    void itemStateRejectsInvalidInputsAndNullCollectionElements() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-12-27T06:18:45.000000Z");

        assertThrows(NullPointerException.class, () ->
                new ItemState(null, null, "x", BigDecimal.ONE, List.of(), Map.of(), 0L, now));
        assertThrows(IllegalArgumentException.class, () ->
                new ItemState(id, null, "   ", BigDecimal.ONE, List.of(), Map.of(), 0L, now));
        assertThrows(NullPointerException.class, () ->
                new ItemState(id, null, "x", null, List.of(), Map.of(), 0L, now));
        assertThrows(NullPointerException.class, () ->
                new ItemState(id, null, "x", BigDecimal.ONE, null, Map.of(), 0L, now));
        assertThrows(NullPointerException.class, () ->
                new ItemState(id, null, "x", BigDecimal.ONE, List.of(), null, 0L, now));
        assertThrows(IllegalArgumentException.class, () ->
                new ItemState(id, null, "x", BigDecimal.ONE, List.of(), Map.of(), -1L, now));
        assertThrows(NullPointerException.class, () ->
                new ItemState(id, null, "x", BigDecimal.ONE, List.of(), Map.of(), 0L, null));

        List<String> tagsWithNull = new ArrayList<>();
        tagsWithNull.add("ok");
        tagsWithNull.add(null);
        assertThrows(NullPointerException.class, () ->
                new ItemState(id, null, "x", BigDecimal.ONE, tagsWithNull, Map.of(), 0L, now));

        Map<String, String> attrsWithNull = new HashMap<>();
        attrsWithNull.put("k", null);
        assertThrows(NullPointerException.class, () ->
                new ItemState(id, null, "x", BigDecimal.ONE, List.of(), attrsWithNull, 0L, now));
    }

    @Test
    void engineStateDefensivelyCopiesItemsAndExposesEmptyGenesis() {
        assertSame(EngineState.empty(), EngineState.empty());
        assertEquals(0, EngineState.empty().size());
        assertTrue(EngineState.empty().findItem(UUID.randomUUID()).isEmpty());

        UUID id = UUID.fromString("01937f5e-1111-7000-8000-000000000002");
        ItemState item = new ItemState(
                id,
                null,
                "Root",
                new BigDecimal("10.00"),
                List.of("root"),
                Map.of("env", "test"),
                0L,
                Instant.parse("2026-12-27T06:18:45.123456Z")
        );

        Map<UUID, ItemState> mutableMap = new HashMap<>();
        mutableMap.put(id, item);

        EngineState state = new EngineState(mutableMap);
        mutableMap.clear();

        assertEquals(1, state.size());
        assertEquals(Optional.of(item), state.findItem(id));
        assertThrows(UnsupportedOperationException.class, () -> state.items().put(UUID.randomUUID(), item));
    }

    @Test
    void canonicalJsonUsesAlphabeticalPropertiesIsoInstantAndNoDefaultTyping() throws JsonProcessingException {
        UUID id = UUID.fromString("01937f5e-1111-7000-8000-000000000003");
        Map<String, String> attrs = new LinkedHashMap<>();
        attrs.put("zeta", "last");
        attrs.put("alpha", "first");

        ItemState item = new ItemState(
                id,
                null,
                "Gadget",
                new BigDecimal("42.50"),
                List.of("b", "a"),
                attrs,
                7L,
                Instant.parse("2026-12-27T06:18:45.123456Z").truncatedTo(ChronoUnit.MICROS)
        );

        String json = MAPPER.writeValueAsString(item);
        assertEquals(
                "{\"amount\":42.50,"
                        + "\"attributes\":{\"alpha\":\"first\",\"zeta\":\"last\"},"
                        + "\"id\":\"01937f5e-1111-7000-8000-000000000003\","
                        + "\"name\":\"Gadget\","
                        + "\"parentId\":null,"
                        + "\"tags\":[\"b\",\"a\"],"
                        + "\"updatedAt\":\"2026-12-27T06:18:45.123456Z\","
                        + "\"version\":7}",
                json
        );

        String withUnknownField = json.substring(0, json.length() - 1) + ",\"futureField\":true}";
        assertEquals(item, MAPPER.readValue(withUnknownField, ItemState.class));
    }

    @Property
    void engineStateRoundTripIsLosslessAndDeterministic(@ForAll("engineStates") EngineState original)
            throws JsonProcessingException {
        String firstJson = MAPPER.writeValueAsString(original);
        EngineState decoded = MAPPER.readValue(firstJson, EngineState.class);
        String secondJson = MAPPER.writeValueAsString(decoded);

        assertEquals(original, decoded);
        assertEquals(firstJson, secondJson);
    }

    @Property
    void mapInsertionOrderDoesNotAffectEngineStateCanonicalJson(@ForAll("engineStates") EngineState source)
            throws JsonProcessingException {
        List<Map.Entry<UUID, ItemState>> entries = new ArrayList<>(source.items().entrySet());
        Map<UUID, ItemState> forward = new LinkedHashMap<>();
        for (Map.Entry<UUID, ItemState> entry : entries) {
            forward.put(entry.getKey(), entry.getValue());
        }

        Collections.reverse(entries);
        Map<UUID, ItemState> reversed = new LinkedHashMap<>();
        for (Map.Entry<UUID, ItemState> entry : entries) {
            reversed.put(entry.getKey(), entry.getValue());
        }

        assertEquals(
                MAPPER.writeValueAsString(new EngineState(forward)),
                MAPPER.writeValueAsString(new EngineState(reversed))
        );
    }

    @Provide
    Arbitrary<EngineState> engineStates() {
        return itemLists().map(items -> {
            Map<UUID, ItemState> map = new LinkedHashMap<>();
            for (ItemState item : items) {
                map.put(item.id(), item);
            }
            return new EngineState(map);
        });
    }

    @Provide
    Arbitrary<List<ItemState>> itemLists() {
        return itemStates().list().ofMaxSize(8);
    }

    @Provide
    Arbitrary<ItemState> itemStates() {
        Arbitrary<UUID> ids = Arbitraries.longs().tuple2().map(t -> new UUID(t.get1(), t.get2()));
        Arbitrary<UUID> parentIds = Arbitraries.oneOf(
                Arbitraries.just(null),
                Arbitraries.longs().tuple2().map(t -> new UUID(t.get1(), t.get2()))
        );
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
        Arbitrary<Instant> updatedAts = Arbitraries.longs()
                .between(
                        Instant.parse("2020-01-01T00:00:00Z").getEpochSecond(),
                        Instant.parse("2035-01-01T00:00:00Z").getEpochSecond()
                )
                .map(sec -> Instant.ofEpochSecond(sec, 123_456_789L));

        return Combinators.combine(ids, parentIds, names, amounts, tags, attributes, versions, updatedAts)
                .as(ItemState::new);
    }
}
