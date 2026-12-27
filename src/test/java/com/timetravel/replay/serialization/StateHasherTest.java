package com.timetravel.replay.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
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
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused JUnit 5 unit tests and jqwik property tests for WBS 2.7
 * ({@link StateHasher}).
 */
class StateHasherTest {

    private static final UUID ID_1 = UUID.fromString("01937f5e-1111-7000-8000-000000000001");
    private static final UUID ID_2 = UUID.fromString("01937f5e-2222-7000-8000-000000000002");
    private static final UUID PARENT_ID = UUID.fromString("01937f5e-0000-7000-8000-000000000000");
    private static final Instant T1 = Instant.parse("2026-12-27T10:15:30.123456Z");
    private static final Instant T2 = Instant.parse("2026-12-27T10:15:30.123457Z");

    @Test
    void emptyGenesisStateMatchesKnownSha256OfCanonicalJson() throws NoSuchAlgorithmException {
        EngineState empty = EngineState.empty();
        String expectedJson = "{\"items\":{}}";
        byte[] expectedBytes = MessageDigest.getInstance("SHA-256")
                .digest(expectedJson.getBytes(StandardCharsets.UTF_8));
        String expectedHex = HexFormat.of().formatHex(expectedBytes);

        assertEquals(expectedJson, StateHasher.canonicalJson(empty));
        assertArrayEquals(expectedBytes, StateHasher.sha256Bytes(empty));
        assertEquals(expectedHex, StateHasher.sha256Hex(empty));
        assertEquals(32, StateHasher.sha256Bytes(empty).length);
        assertEquals(64, StateHasher.sha256Hex(empty).length());
        assertEquals(expectedHex, expectedHex.toLowerCase(Locale.ROOT));
    }

    @Test
    void canonicalJsonMatchesSharedCanonicalObjectMapperWithoutDefaultTyping() throws JsonProcessingException {
        Map<String, String> attrs = new LinkedHashMap<>();
        attrs.put("zeta", "2");
        attrs.put("alpha", "1");

        ItemState item = new ItemState(
                ID_1,
                PARENT_ID,
                "Widget",
                new BigDecimal("42.50"),
                List.of("b", "a"),
                attrs,
                7L,
                T1
        );
        EngineState state = new EngineState(Map.of(ID_1, item));

        String mapperJson = CanonicalObjectMapper.get().writeValueAsString(state);
        String hasherJson = StateHasher.canonicalJson(state);

        assertEquals(mapperJson, hasherJson);
        assertTrue(hasherJson.contains("\"amount\":42.50"));
        assertTrue(hasherJson.contains("\"attributes\":{\"alpha\":\"1\",\"zeta\":\"2\"}"));
        assertTrue(hasherJson.contains("\"updatedAt\":\"2026-12-27T10:15:30.123456Z\""));
        assertTrue(!hasherJson.contains("@class"));
        assertEquals(CanonicalObjectMapper.get().writeValueAsString(item), StateHasher.canonicalJson(item));
    }

    @Test
    void sha256BytesReturnsFreshArrayAndHexMatchesBytes() {
        ItemState item = sampleItem(ID_1, new BigDecimal("10.00"), 1L, T1);
        EngineState state = new EngineState(Map.of(ID_1, item));

        byte[] first = StateHasher.sha256Bytes(state);
        byte[] second = StateHasher.sha256Bytes(state);
        assertNotSame(first, second);
        assertArrayEquals(first, second);

        String hex = StateHasher.sha256Hex(state);
        assertEquals(hex, StateHasher.toHex(first));
        assertArrayEquals(first, HexFormat.of().parseHex(hex));

        // Mutating the returned array must not corrupt subsequent hashes.
        first[0] = (byte) ~first[0];
        assertEquals(hex, StateHasher.sha256Hex(state));
    }

    @Test
    void mapInsertionOrderDoesNotAffectEngineStateOrItemStateHash() {
        Map<String, String> attrsForward = new LinkedHashMap<>();
        attrsForward.put("a", "1");
        attrsForward.put("b", "2");
        attrsForward.put("c", "3");

        Map<String, String> attrsReverse = new LinkedHashMap<>();
        attrsReverse.put("c", "3");
        attrsReverse.put("b", "2");
        attrsReverse.put("a", "1");

        ItemState item1Forward = new ItemState(ID_1, null, "First", new BigDecimal("1.20"), List.of("x", "y"), attrsForward, 0L, T1);
        ItemState item1Reverse = new ItemState(ID_1, null, "First", new BigDecimal("1.20"), List.of("x", "y"), attrsReverse, 0L, T1);
        ItemState item2 = sampleItem(ID_2, new BigDecimal("2.50"), 3L, T2);

        assertEquals(StateHasher.sha256Hex(item1Forward), StateHasher.sha256Hex(item1Reverse));

        Map<UUID, ItemState> mapForward = new LinkedHashMap<>();
        mapForward.put(ID_1, item1Forward);
        mapForward.put(ID_2, item2);

        Map<UUID, ItemState> mapReverse = new LinkedHashMap<>();
        mapReverse.put(ID_2, item2);
        mapReverse.put(ID_1, item1Reverse);

        assertEquals(
                StateHasher.sha256Hex(new EngineState(mapForward)),
                StateHasher.sha256Hex(new EngineState(mapReverse))
        );
        assertArrayEquals(
                StateHasher.sha256Bytes(new EngineState(mapForward)),
                StateHasher.sha256Bytes(new EngineState(mapReverse))
        );
    }

    @Test
    void anyFieldValueOrBigDecimalScaleMutationChangesHash() {
        ItemState base = new ItemState(
                ID_1,
                PARENT_ID,
                "Widget",
                new BigDecimal("10.0"),
                List.of("alpha", "beta"),
                Map.of("k1", "v1"),
                5L,
                T1
        );
        String baseHash = StateHasher.sha256Hex(base);

        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_2, PARENT_ID, "Widget", new BigDecimal("10.0"), List.of("alpha", "beta"), Map.of("k1", "v1"), 5L, T1)));
        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_1, null, "Widget", new BigDecimal("10.0"), List.of("alpha", "beta"), Map.of("k1", "v1"), 5L, T1)));
        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_1, PARENT_ID, "widget", new BigDecimal("10.0"), List.of("alpha", "beta"), Map.of("k1", "v1"), 5L, T1)));
        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_1, PARENT_ID, "Widget", new BigDecimal("10.1"), List.of("alpha", "beta"), Map.of("k1", "v1"), 5L, T1)));
        // BigDecimal scale change (10.0 vs 10.00) must change canonical JSON and hash.
        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_1, PARENT_ID, "Widget", new BigDecimal("10.00"), List.of("alpha", "beta"), Map.of("k1", "v1"), 5L, T1)));
        // Ordered tags list change.
        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_1, PARENT_ID, "Widget", new BigDecimal("10.0"), List.of("beta", "alpha"), Map.of("k1", "v1"), 5L, T1)));
        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_1, PARENT_ID, "Widget", new BigDecimal("10.0"), List.of("alpha", "beta", "gamma"), Map.of("k1", "v1"), 5L, T1)));
        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_1, PARENT_ID, "Widget", new BigDecimal("10.0"), List.of("alpha", "beta"), Map.of("k1", "v2"), 5L, T1)));
        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_1, PARENT_ID, "Widget", new BigDecimal("10.0"), List.of("alpha", "beta"), Map.of("k1", "v1"), 6L, T1)));
        assertNotEquals(baseHash, StateHasher.sha256Hex(new ItemState(ID_1, PARENT_ID, "Widget", new BigDecimal("10.0"), List.of("alpha", "beta"), Map.of("k1", "v1"), 5L, T2)));

        EngineState baseState = new EngineState(Map.of(ID_1, base));
        EngineState withSecondItem = new EngineState(Map.of(ID_1, base, ID_2, sampleItem(ID_2, BigDecimal.ONE, 0L, T1)));
        assertNotEquals(StateHasher.sha256Hex(baseState), StateHasher.sha256Hex(withSecondItem));
    }

    @Test
    void rejectsNullInputsAndInvalidDigestLengths() {
        assertThrows(NullPointerException.class, () -> StateHasher.canonicalJson((EngineState) null));
        assertThrows(NullPointerException.class, () -> StateHasher.canonicalJson((ItemState) null));
        assertThrows(NullPointerException.class, () -> StateHasher.sha256Bytes((EngineState) null));
        assertThrows(NullPointerException.class, () -> StateHasher.sha256Bytes((ItemState) null));
        assertThrows(NullPointerException.class, () -> StateHasher.sha256Hex((EngineState) null));
        assertThrows(NullPointerException.class, () -> StateHasher.sha256Hex((ItemState) null));
        assertThrows(NullPointerException.class, () -> StateHasher.toHex(null));
        assertThrows(IllegalArgumentException.class, () -> StateHasher.toHex(new byte[31]));
        assertThrows(IllegalArgumentException.class, () -> StateHasher.toHex(new byte[33]));
    }

    @Test
    void declaresNoGetOrIsHelperMethods() {
        for (Class<?> type : List.of(StateHasher.class, EngineState.class, ItemState.class)) {
            List<String> forbidden = Arrays.stream(type.getDeclaredMethods())
                    .filter(m -> !Modifier.isPrivate(m.getModifiers()))
                    .map(Method::getName)
                    .filter(name -> name.startsWith("get") || name.startsWith("is"))
                    .toList();
            assertEquals(List.of(), forbidden, type.getSimpleName() + " must not declare get*/is* methods");
        }
    }

    @Property(tries = 1_000)
    void engineStateHashIsDeterministicAndByteHexConsistent(@ForAll("engineStates") EngineState state) {
        byte[] bytes1 = StateHasher.sha256Bytes(state);
        byte[] bytes2 = StateHasher.sha256Bytes(state);
        String hex1 = StateHasher.sha256Hex(state);
        String hex2 = StateHasher.sha256Hex(state);

        assertEquals(32, bytes1.length);
        assertArrayEquals(bytes1, bytes2);
        assertEquals(64, hex1.length());
        assertEquals(hex1, hex2);
        assertEquals(hex1, hex1.toLowerCase(Locale.ROOT));
        assertEquals(hex1, StateHasher.toHex(bytes1));
    }

    @Property(tries = 1_000)
    void itemStateHashIsDeterministicAndByteHexConsistent(@ForAll("itemStates") ItemState item) {
        byte[] bytes1 = StateHasher.sha256Bytes(item);
        byte[] bytes2 = StateHasher.sha256Bytes(item);
        String hex1 = StateHasher.sha256Hex(item);

        assertEquals(32, bytes1.length);
        assertArrayEquals(bytes1, bytes2);
        assertEquals(64, hex1.length());
        assertEquals(hex1, hex1.toLowerCase(Locale.ROOT));
        assertEquals(hex1, StateHasher.toHex(bytes1));
    }

    @Property(tries = 1_000)
    void mapInsertionOrderDoesNotAffectEngineStateHash(@ForAll("engineStates") EngineState source) {
        List<Map.Entry<UUID, ItemState>> entries = new ArrayList<>(source.items().entrySet());
        Map<UUID, ItemState> forward = new LinkedHashMap<>();
        for (Map.Entry<UUID, ItemState> entry : entries) {
            forward.put(entry.getKey(), reorderAttributes(entry.getValue(), false));
        }

        Collections.reverse(entries);
        Map<UUID, ItemState> reversed = new LinkedHashMap<>();
        for (Map.Entry<UUID, ItemState> entry : entries) {
            reversed.put(entry.getKey(), reorderAttributes(entry.getValue(), true));
        }

        EngineState stateA = new EngineState(forward);
        EngineState stateB = new EngineState(reversed);
        assertEquals(StateHasher.canonicalJson(stateA), StateHasher.canonicalJson(stateB));
        assertEquals(StateHasher.sha256Hex(stateA), StateHasher.sha256Hex(stateB));
        assertArrayEquals(StateHasher.sha256Bytes(stateA), StateHasher.sha256Bytes(stateB));
    }

    @Property(tries = 1_000)
    void mutationsAlwaysChangeItemStateAndEngineStateHashes(@ForAll("itemStates") ItemState item) {
        String originalHash = StateHasher.sha256Hex(item);

        ItemState versionBumped = new ItemState(
                item.id(), item.parentId(), item.name(), item.amount(),
                item.tags(), item.attributes(), item.version() + 1, item.updatedAt()
        );
        ItemState scaleChanged = new ItemState(
                item.id(), item.parentId(), item.name(),
                item.amount().setScale(item.amount().scale() + 1),
                item.tags(), item.attributes(), item.version(), item.updatedAt()
        );
        ItemState nameChanged = new ItemState(
                item.id(), item.parentId(), item.name() + "x", item.amount(),
                item.tags(), item.attributes(), item.version(), item.updatedAt()
        );

        assertNotEquals(originalHash, StateHasher.sha256Hex(versionBumped));
        assertNotEquals(originalHash, StateHasher.sha256Hex(scaleChanged));
        assertNotEquals(originalHash, StateHasher.sha256Hex(nameChanged));

        EngineState originalState = new EngineState(Map.of(item.id(), item));
        EngineState updatedState = new EngineState(Map.of(item.id(), versionBumped));
        assertNotEquals(StateHasher.sha256Hex(originalState), StateHasher.sha256Hex(updatedState));
    }

    private static ItemState sampleItem(UUID id, BigDecimal amount, long version, Instant updatedAt) {
        return new ItemState(
                id,
                null,
                "Item-" + id.toString().substring(0, 8),
                amount,
                List.of("tag1", "tag2"),
                Map.of("env", "test"),
                version,
                updatedAt
        );
    }

    private static ItemState reorderAttributes(ItemState item, boolean reverse) {
        List<Map.Entry<String, String>> attrEntries = new ArrayList<>(item.attributes().entrySet());
        if (reverse) {
            Collections.reverse(attrEntries);
        }
        Map<String, String> reordered = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : attrEntries) {
            reordered.put(entry.getKey(), entry.getValue());
        }
        return new ItemState(
                item.id(),
                item.parentId(),
                item.name(),
                item.amount(),
                item.tags(),
                reordered,
                item.version(),
                item.updatedAt()
        );
    }

    @Provide
    Arbitrary<EngineState> engineStates() {
        return itemStates().list().ofMaxSize(8).map(items -> {
            Map<UUID, ItemState> map = new LinkedHashMap<>();
            for (ItemState item : items) {
                map.put(item.id(), item);
            }
            return new EngineState(map);
        });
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
