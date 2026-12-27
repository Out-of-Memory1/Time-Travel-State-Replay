package com.timetravel.replay.command;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.audit.EntryKind;
import com.timetravel.replay.persistence.audit.NewAuditLogEntry;
import com.timetravel.replay.persistence.projection.ProjectionDao;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
import com.timetravel.replay.serialization.StateHasher;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.random.RandomGenerator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused offline JUnit 5 unit tests and jqwik property tests (1,000 tries each)
 * for WBS 4.2 deterministic freezing ({@link UuidV7Generator} and {@link CommandFreezer}).
 */
class DeterministicFreezingTest {

    private static final ObjectMapper MAPPER = CanonicalObjectMapper.get();

    private static final List<ZoneId> DIVERSE_ZONES = List.of(
            ZoneOffset.UTC,
            ZoneId.of("GMT+08:00"),
            ZoneId.of("America/New_York"),
            ZoneId.of("America/Los_Angeles"),
            ZoneId.of("Europe/London"),
            ZoneId.of("Asia/Tokyo"),
            ZoneId.of("Asia/Kolkata"),
            ZoneId.of("Australia/Eucla"),
            ZoneId.of("Pacific/Chatham"),
            ZoneId.of("Pacific/Kiritimati"),
            ZoneId.of("Pacific/Honolulu"),
            ZoneId.of("America/Sao_Paulo")
    );

    @Test
    void uuidV7GeneratorProducesExactRfc9562BitLayoutAndDeterministicSequences() {
        long sampleEpochMillis = 0x0193_7F5E_4A2BL;
        int sampleRandA = 0xABC;
        long sampleRandB = 0x1234_5678_9ABC_DEF0L;

        UUID composed = UuidV7Generator.compose(sampleEpochMillis, sampleRandA, sampleRandB);
        assertEquals(7, composed.version());
        assertEquals(2, composed.variant());
        assertEquals(0b10L, composed.getLeastSignificantBits() >>> 62);
        assertTrue(UuidV7Generator.matchesV7Layout(composed));
        assertSame(composed, UuidV7Generator.requireValidV7(composed));
        assertEquals(sampleEpochMillis, UuidV7Generator.extractEpochMillis(composed));
        assertEquals(Instant.ofEpochMilli(sampleEpochMillis), UuidV7Generator.extractInstant(composed));
        assertEquals(sampleRandA, UuidV7Generator.extractRandA(composed));
        assertEquals(sampleRandB, UuidV7Generator.extractRandB(composed));

        Instant instantWithSubMillis = Instant.ofEpochMilli(sampleEpochMillis).plusNanos(987_654L);
        assertEquals(composed, UuidV7Generator.compose(instantWithSubMillis, sampleRandA, sampleRandB));

        // BINARY(16) parity with AuditLogDao and ProjectionDao.
        byte[] binary16 = UuidV7Generator.toBytes(composed);
        assertEquals(16, binary16.length);
        assertArrayEquals(AuditLogDao.uuidToBytes(composed), binary16);
        assertArrayEquals(ProjectionDao.uuidToBytes(composed), binary16);
        assertEquals(composed, UuidV7Generator.fromBytes(binary16));
        assertThrows(NullPointerException.class, () -> UuidV7Generator.toBytes(null));
        assertThrows(NullPointerException.class, () -> UuidV7Generator.fromBytes(null));
        assertThrows(IllegalArgumentException.class, () -> UuidV7Generator.fromBytes(new byte[15]));
        assertThrows(IllegalArgumentException.class, () -> UuidV7Generator.fromBytes(new byte[17]));

        // Boundary timestamps: 0 (Unix epoch) and 48-bit max (year 10889, signed msb < 0).
        UUID minUuid = UuidV7Generator.compose(0L, 0, 0L);
        UUID highBitUuid = UuidV7Generator.compose(0x8000_0000_0000L, 0, 0L);
        UUID maxUuid = UuidV7Generator.compose(
                UuidV7Generator.MAX_UNIX_EPOCH_MILLIS,
                UuidV7Generator.MAX_RAND_A,
                UuidV7Generator.MAX_RAND_B
        );
        assertEquals(0L, UuidV7Generator.extractEpochMillis(minUuid));
        assertEquals(0x8000_0000_0000L, UuidV7Generator.extractEpochMillis(highBitUuid));
        assertEquals(UuidV7Generator.MAX_UNIX_EPOCH_MILLIS, UuidV7Generator.extractEpochMillis(maxUuid));
        assertTrue(highBitUuid.getMostSignificantBits() < 0L, "Year >= 6430 sets MSB bit 63");
        assertTrue(UuidV7Generator.compareUnsigned(minUuid, highBitUuid) < 0);
        assertTrue(UuidV7Generator.compareUnsigned(highBitUuid, maxUuid) < 0);
        assertTrue(Arrays.compareUnsigned(
                UuidV7Generator.toBytes(minUuid),
                UuidV7Generator.toBytes(maxUuid)
        ) < 0);

        // Out-of-range inputs and non-v7 UUIDs fail loudly.
        assertThrows(IllegalArgumentException.class, () -> UuidV7Generator.compose(-1L, 0, 0L));
        assertThrows(
                IllegalArgumentException.class,
                () -> UuidV7Generator.compose(UuidV7Generator.MAX_UNIX_EPOCH_MILLIS + 1L, 0, 0L)
        );
        assertThrows(IllegalArgumentException.class, () -> UuidV7Generator.compose(0L, -1, 0L));
        assertThrows(IllegalArgumentException.class, () -> UuidV7Generator.compose(0L, 0x1000, 0L));
        assertThrows(IllegalArgumentException.class, () -> UuidV7Generator.compose(0L, 0, -1L));
        assertThrows(
                IllegalArgumentException.class,
                () -> UuidV7Generator.compose(0L, 0, UuidV7Generator.MAX_RAND_B + 1L)
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> UuidV7Generator.compose(Instant.parse("1969-12-31T23:59:59.999Z"), 0, 0L)
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> UuidV7Generator.compose(Instant.MAX, 0, 0L)
        );

        UUID v4 = UUID.randomUUID();
        UUID badVariantV7 = new UUID((sampleEpochMillis << 16) | 0x7000L, 0x0000_0000_0000_0001L);
        assertFalse(UuidV7Generator.matchesV7Layout(null));
        assertFalse(UuidV7Generator.matchesV7Layout(v4));
        assertFalse(UuidV7Generator.matchesV7Layout(badVariantV7));
        assertThrows(NullPointerException.class, () -> UuidV7Generator.requireValidV7(null));
        assertThrows(IllegalArgumentException.class, () -> UuidV7Generator.requireValidV7(v4));
        assertThrows(IllegalArgumentException.class, () -> UuidV7Generator.requireValidV7(badVariantV7));

        // Deterministic repeatability across RandomGenerator, LongSupplier, EntropySource, and seed factories.
        Instant fixedNow = Instant.parse("2026-12-27T22:38:16.123456Z");
        Clock nonUtcFixedClock = Clock.fixed(fixedNow, ZoneId.of("Asia/Shanghai"));

        UuidV7Generator seededA = UuidV7Generator.fromSeed(nonUtcFixedClock, 424242L);
        UuidV7Generator seededB = UuidV7Generator.deterministic(
                Clock.fixed(fixedNow, ZoneOffset.UTC),
                new SplittableRandom(424242L)
        );
        assertEquals(ZoneOffset.UTC, seededA.clock().getZone());
        for (int i = 0; i < 16; i++) {
            assertEquals(seededA.nextUuid(), seededB.nextUuid());
        }

        long[] scriptedWords = {0x0000_0000_0000_05A5L, 0x2AAA_BBBB_CCCC_DDDDL};
        AtomicInteger wordIdx = new AtomicInteger();
        UuidV7Generator fromLongs = UuidV7Generator.fromLongSupplier(
                nonUtcFixedClock,
                () -> scriptedWords[wordIdx.getAndIncrement()]
        );
        UUID expectedFromScript = UuidV7Generator.compose(
                fixedNow.toEpochMilli(),
                0x5A5,
                0x2AAA_BBBB_CCCC_DDDDL
        );
        assertEquals(expectedFromScript, fromLongs.nextUuid());

        UuidV7Generator fromBytes = UuidV7Generator.deterministic(nonUtcFixedClock, buf -> {
            buf[0] = 0x05;
            buf[1] = (byte) 0xA5;
            ByteBuffer.wrap(buf, 2, Long.BYTES).putLong(0x2AAA_BBBB_CCCC_DDDDL);
        });
        assertEquals(expectedFromScript, fromBytes.nextUuid());

        UUID systemUuid = UuidV7Generator.system().nextUuid();
        assertTrue(UuidV7Generator.matchesV7Layout(systemUuid));

        assertThrows(NullPointerException.class, () -> UuidV7Generator.withClock(null));
        assertThrows(NullPointerException.class, () -> UuidV7Generator.fromSeed(null, 1L));
        assertThrows(
                NullPointerException.class,
                () -> UuidV7Generator.deterministic(nonUtcFixedClock, (RandomGenerator) null)
        );
        assertThrows(
                NullPointerException.class,
                () -> UuidV7Generator.fromLongSupplier(nonUtcFixedClock, null)
        );
        assertThrows(
                NullPointerException.class,
                () -> UuidV7Generator.deterministic(nonUtcFixedClock, (UuidV7Generator.EntropySource) null)
        );
    }

    @Test
    void uuidV7GeneratorPreservesStrictMonotonicityAcrossSameMillisecondBurstsCarryRolloverAndClockRegression() {
        Instant t0 = Instant.parse("2026-12-27T12:00:00.000Z");
        MutableClock clock = new MutableClock(t0, ZoneId.of("America/New_York"));
        UuidV7Generator burstGen = UuidV7Generator.fromSeed(clock, 987654321L);

        // 1. 5,000 UUIDs generated within a single frozen millisecond remain strictly monotonic.
        UUID prev = burstGen.nextUuid();
        Set<UUID> seen = new HashSet<>();
        seen.add(prev);
        for (int i = 1; i < 5_000; i++) {
            UUID curr = burstGen.nextUuid();
            assertTrue(seen.add(curr), "Duplicate UUID generated at index " + i);
            assertTrue(UuidV7Generator.matchesV7Layout(curr));
            assertTrue(UuidV7Generator.compareUnsigned(prev, curr) < 0);
            assertTrue(Arrays.compareUnsigned(
                    UuidV7Generator.toBytes(prev),
                    UuidV7Generator.toBytes(curr)
            ) < 0);
            assertTrue(prev.toString().compareTo(curr.toString()) < 0);
            prev = curr;
        }

        // 2. rand_b -> rand_a carry boundary within the same millisecond.
        long[] carryEntropy = {0x0042L, UuidV7Generator.MAX_RAND_B};
        AtomicInteger carryCursor = new AtomicInteger();
        UuidV7Generator carryGen = UuidV7Generator.deterministic(
                Clock.fixed(t0, ZoneOffset.UTC),
                () -> carryEntropy[carryCursor.getAndIncrement()]
        );
        UUID beforeCarry = carryGen.nextUuid();
        UUID afterCarry = carryGen.nextUuid();
        assertEquals(0x042, UuidV7Generator.extractRandA(beforeCarry));
        assertEquals(UuidV7Generator.MAX_RAND_B, UuidV7Generator.extractRandB(beforeCarry));
        assertEquals(0x043, UuidV7Generator.extractRandA(afterCarry));
        assertEquals(0L, UuidV7Generator.extractRandB(afterCarry));
        assertEquals(t0.toEpochMilli(), UuidV7Generator.extractEpochMillis(afterCarry));
        assertTrue(UuidV7Generator.compareUnsigned(beforeCarry, afterCarry) < 0);

        // 3. Full 74-bit counter rollover (randA == 0xFFF, randB == MAX_RAND_B) advances logical ms by +1.
        long[] rolloverEntropy = {
                UuidV7Generator.MAX_RAND_A,
                UuidV7Generator.MAX_RAND_B,
                0x0007L,
                0x0011L
        };
        AtomicInteger rolloverCursor = new AtomicInteger();
        UuidV7Generator rolloverGen = UuidV7Generator.deterministic(
                Clock.fixed(t0, ZoneOffset.UTC),
                () -> rolloverEntropy[rolloverCursor.getAndIncrement()]
        );
        UUID beforeRollover = rolloverGen.nextUuid();
        UUID afterRollover = rolloverGen.nextUuid();
        assertEquals(t0.toEpochMilli(), UuidV7Generator.extractEpochMillis(beforeRollover));
        assertEquals(t0.toEpochMilli() + 1L, UuidV7Generator.extractEpochMillis(afterRollover));
        assertEquals(0x007, UuidV7Generator.extractRandA(afterRollover));
        assertEquals(0x011L, UuidV7Generator.extractRandB(afterRollover));
        assertTrue(UuidV7Generator.compareUnsigned(beforeRollover, afterRollover) < 0);

        // 4. Exhaustion at MAX_UNIX_EPOCH_MILLIS + max 74-bit counter throws IllegalStateException.
        UuidV7Generator exhaustedGen = UuidV7Generator.deterministic(
                Clock.fixed(Instant.ofEpochMilli(UuidV7Generator.MAX_UNIX_EPOCH_MILLIS), ZoneOffset.UTC),
                () -> -1L
        );
        UUID maxPossible = exhaustedGen.nextUuid();
        assertEquals(UuidV7Generator.MAX_UNIX_EPOCH_MILLIS, UuidV7Generator.extractEpochMillis(maxPossible));
        assertThrows(IllegalStateException.class, exhaustedGen::nextUuid);

        // 5. Wall-clock regression clamps to high-water millisecond and increments monotonically.
        MutableClock regressingClock = new MutableClock(t0, ZoneOffset.UTC);
        UuidV7Generator regressingGen = UuidV7Generator.fromSeed(regressingClock, 77L);
        UUID u1 = regressingGen.nextUuid();
        regressingClock.advanceMillis(25L);
        UUID u2 = regressingGen.nextUuid();
        regressingClock.advanceMillis(-500L); // backward NTP jump
        UUID u3 = regressingGen.nextUuid();
        UUID u4 = regressingGen.nextUuid();
        regressingClock.advanceMillis(600L);  // surpasses high-water mark (+125ms over t0)
        UUID u5 = regressingGen.nextUuid();

        assertTrue(UuidV7Generator.compareUnsigned(u1, u2) < 0);
        assertTrue(UuidV7Generator.compareUnsigned(u2, u3) < 0);
        assertTrue(UuidV7Generator.compareUnsigned(u3, u4) < 0);
        assertTrue(UuidV7Generator.compareUnsigned(u4, u5) < 0);
        assertEquals(UuidV7Generator.extractEpochMillis(u2), UuidV7Generator.extractEpochMillis(u3));
        assertTrue(UuidV7Generator.extractEpochMillis(u5) > UuidV7Generator.extractEpochMillis(u4));
    }

    @Test
    void timestampFreezingTruncatesToUtcMicrosAcrossNonUtcJvmTimezonesAndEnforcesMysqlDatetime6Bounds()
            throws Exception {
        Instant rawWithNanos = Instant.parse("2026-12-27T22:38:16.123456987Z");
        Instant expectedMicros = Instant.parse("2026-12-27T22:38:16.123456Z");

        OffsetDateTime shanghaiOffset = OffsetDateTime.parse("2026-12-28T06:38:16.123456987+08:00");
        OffsetDateTime newYorkOffset = OffsetDateTime.parse("2026-12-27T17:38:16.123456987-05:00");
        OffsetDateTime chathamOffset = OffsetDateTime.parse("2026-12-28T11:23:16.123456987+12:45");

        TimeZone originalTz = TimeZone.getDefault();
        try {
            for (ZoneId jvmZone : DIVERSE_ZONES) {
                TimeZone.setDefault(TimeZone.getTimeZone(jvmZone));

                Clock zonedClock = Clock.fixed(rawWithNanos, jvmZone);
                ZonedDateTime zonedTimestamp = rawWithNanos.atZone(jvmZone);
                CommandFreezer freezer = CommandFreezer.fromSeed(zonedClock, 123L);

                assertEquals(ZoneOffset.UTC, freezer.clock().getZone());
                assertEquals(expectedMicros, CommandFreezer.freezeInstant(rawWithNanos));
                assertEquals(expectedMicros, CommandFreezer.freezeNullableInstant(rawWithNanos));
                assertNull(CommandFreezer.freezeNullableInstant(null));
                assertEquals(expectedMicros, CommandFreezer.freezeNow(zonedClock));
                assertEquals(expectedMicros, CommandFreezer.freezeZonedDateTime(zonedTimestamp));
                assertEquals(expectedMicros, CommandFreezer.freezeOffsetDateTime(shanghaiOffset));
                assertEquals(expectedMicros, CommandFreezer.freezeOffsetDateTime(newYorkOffset));
                assertEquals(expectedMicros, CommandFreezer.freezeOffsetDateTime(chathamOffset));
                assertEquals(expectedMicros, freezer.freezeNow());

                CommandFreezer.FrozenIdentity identity = freezer.nextIdentity();
                assertEquals(expectedMicros, identity.frozenAt());
                assertEquals(rawWithNanos.toEpochMilli(), UuidV7Generator.extractEpochMillis(identity.id()));
                assertEquals("\"2026-12-27T22:38:16.123456Z\"", MAPPER.writeValueAsString(identity.frozenAt()));
            }
        } finally {
            TimeZone.setDefault(originalTz);
        }

        // MySQL DATETIME(6) boundary checks: [1000-01-01T00:00:00.000000Z, 9999-12-31T23:59:59.999999Z].
        assertEquals(
                CommandFreezer.MIN_MYSQL_DATETIME6,
                CommandFreezer.freezeInstant(Instant.parse("1000-01-01T00:00:00.000000499Z"))
        );
        assertEquals(
                CommandFreezer.MAX_MYSQL_DATETIME6,
                CommandFreezer.freezeInstant(Instant.parse("9999-12-31T23:59:59.999999999Z"))
        );

        // Pre-1970 Instant inside [1000..9999] matches ItemState microsecond truncation identically.
        Instant preEpoch = Instant.parse("1969-12-31T23:59:59.123456789Z");
        ItemState preEpochItem = new ItemState(
                UUID.fromString("01937f5e-1111-7000-8000-000000000001"),
                null,
                "Historical",
                BigDecimal.ONE,
                List.of(),
                Map.of(),
                0L,
                preEpoch
        );
        assertEquals(preEpochItem.updatedAt(), CommandFreezer.freezeInstant(preEpoch));

        assertThrows(
                IllegalArgumentException.class,
                () -> CommandFreezer.freezeInstant(Instant.parse("0999-12-31T23:59:59.999999Z"))
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> CommandFreezer.freezeInstant(Instant.parse("+10000-01-01T00:00:00Z"))
        );
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeInstant(Instant.MIN));
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeInstant(Instant.MAX));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeInstant(null));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeNow(null));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeOffsetDateTime(null));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeZonedDateTime(null));
    }

    @Test
    void commandInputFreezingValidatesAndDetachesScalarsCollectionsBytesAndDecimals() {
        UUID cmdId = UuidV7Generator.compose(1_700_000_000_000L, 1, 2L);
        assertEquals(cmdId, CommandFreezer.freezeCommandId(cmdId));
        assertEquals(cmdId, CommandFreezer.freezeUuid(cmdId, "targetId"));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeCommandId(null));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeUuid(null, "targetId"));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeUuid(cmdId, null));

        // actorId: non-null, non-blank, <= 64 chars.
        String maxActor = "a".repeat(64);
        assertEquals("alice", CommandFreezer.freezeActorId("alice"));
        assertEquals(maxActor, CommandFreezer.freezeActorId(maxActor));
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeActorId(null));
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeActorId(""));
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeActorId("   \t\n"));
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeActorId("a".repeat(65)));

        // item name: non-null, non-blank, <= 255 chars.
        String maxName = "N".repeat(255);
        assertEquals("Widget", CommandFreezer.freezeItemName("Widget"));
        assertEquals(maxName, CommandFreezer.freezeItemName(maxName));
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeItemName(null));
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeItemName("   "));
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeItemName("N".repeat(256)));

        // BigDecimal subclass normalization and exact scale preservation.
        MutableBigDecimalSubclass sneakyDecimal = new MutableBigDecimalSubclass("19.9500");
        BigDecimal frozenDecimal = CommandFreezer.freezeDecimal(sneakyDecimal);
        sneakyDecimal.tamper("9999.0000");

        assertSame(BigDecimal.class, frozenDecimal.getClass());
        assertEquals(new BigDecimal("19.9500"), frozenDecimal);
        assertEquals(4, frozenDecimal.scale());
        assertNull(CommandFreezer.freezeNullableDecimal(null));
        assertEquals(new BigDecimal("19.9500"), CommandFreezer.freezeNullableDecimal(new MutableBigDecimalSubclass("19.9500")));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeDecimal(null));

        // Defensive byte[] cloning.
        byte[] rawBytes = {0x10, 0x20, 0x30};
        byte[] frozenBytes = CommandFreezer.freezeBytes(rawBytes);
        rawBytes[0] = (byte) 0xFF;
        assertArrayEquals(new byte[]{0x10, 0x20, 0x30}, frozenBytes);
        assertNull(CommandFreezer.freezeNullableBytes(null));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeBytes(null));

        // Tags & attributes defensive copy, null rejection, and key sorting.
        List<String> rawTags = new ArrayList<>(List.of("core", "audit"));
        List<String> frozenTags = CommandFreezer.freezeTags(rawTags);
        rawTags.add("mutated");
        assertEquals(List.of("core", "audit"), frozenTags);
        assertThrows(UnsupportedOperationException.class, () -> frozenTags.add("x"));
        assertThrows(UnsupportedOperationException.class, frozenTags::clear);
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeTags(null));
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeTags(Arrays.asList("ok", null)));

        Map<String, String> rawAttrs = new LinkedHashMap<>();
        rawAttrs.put("zeta", "3");
        rawAttrs.put("alpha", "1");
        rawAttrs.put("mid", "2");
        Map<String, String> frozenAttrs = CommandFreezer.freezeAttributes(rawAttrs);
        rawAttrs.put("alpha", "tampered");
        rawAttrs.put("injected", "4");

        assertEquals(List.of("alpha", "mid", "zeta"), new ArrayList<>(frozenAttrs.keySet()));
        assertEquals("1", frozenAttrs.get("alpha"));
        assertThrows(UnsupportedOperationException.class, () -> frozenAttrs.put("k", "v"));
        assertThrows(UnsupportedOperationException.class, frozenAttrs::clear);
        assertThrows(
                UnsupportedOperationException.class,
                () -> frozenAttrs.entrySet().iterator().next().setValue("tampered")
        );
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeAttributes(null));

        Map<String, String> nullValAttrs = new HashMap<>();
        nullValAttrs.put("k", null);
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeAttributes(nullValAttrs));

        // Jackson JsonNode deep copy.
        ObjectNode rawNode = MAPPER.createObjectNode();
        rawNode.put("env", "prod");
        rawNode.putArray("flags").add("v1");
        ObjectNode frozenNode = CommandFreezer.freezeJsonNode(rawNode);
        rawNode.put("env", "hacked");
        ((ArrayNode) rawNode.get("flags")).add("v2");
        assertEquals("prod", frozenNode.get("env").asText());
        assertEquals(1, frozenNode.get("flags").size());
        assertThrows(NullPointerException.class, () -> CommandFreezer.freezeJsonNode(null));

        // ItemState freezing normalizes BigDecimal subclass and checks VARCHAR(255) / DATETIME(6).
        MutableBigDecimalSubclass itemAmount = new MutableBigDecimalSubclass("42.1250");
        ItemState itemWithSubclassDecimal = new ItemState(
                cmdId,
                null,
                "FrozenItem",
                itemAmount,
                List.of("t1"),
                Map.of("k", "v"),
                0L,
                Instant.parse("2026-12-27T10:00:00.123456Z")
        );
        ItemState frozenItem = CommandFreezer.freezeItemState(itemWithSubclassDecimal);
        itemAmount.tamper("0.0001");
        assertSame(BigDecimal.class, frozenItem.amount().getClass());
        assertEquals(new BigDecimal("42.1250"), frozenItem.amount());
    }

    @Test
    void deepMetadataAndNestedInputFreezingPreventsCallerAndReaderMutationAtEveryDepth() throws Exception {
        byte[] callerToken = {0x01, 0x02, 0x03, 0x04};
        ObjectNode callerJson = MAPPER.createObjectNode().put("origin", "cli");
        MutableBigDecimalSubclass callerFee = new MutableBigDecimalSubclass("12.3400");

        Map<String, Object> innerMap = new HashMap<>();
        innerMap.put("token", callerToken);
        innerMap.put("json", callerJson);
        innerMap.put("fee", callerFee);
        innerMap.put("atOffset", OffsetDateTime.parse("2026-12-28T06:38:16.987654321+08:00"));

        List<Object> innerList = new ArrayList<>();
        innerList.add(Instant.parse("2026-12-27T22:38:16.111222999Z"));
        innerList.add(new byte[]{0x0A, 0x0B});
        innerList.add(new ArrayList<>(List.of("leaf-1", "leaf-2")));

        Set<Object> innerSet = new HashSet<>(Set.of("zeta", "alpha", "beta"));

        Map<String, Object> rawMetadata = new LinkedHashMap<>();
        rawMetadata.put("zNestedMap", innerMap);
        rawMetadata.put("aNestedList", innerList);
        rawMetadata.put("mNestedSet", innerSet);
        rawMetadata.put("entryKind", EntryKind.DO);
        rawMetadata.put("nullableNote", null);

        Map<String, Object> frozen = CommandFreezer.freezeMetadata(rawMetadata);
        String snapshotJsonBeforeMutation = MAPPER.writeValueAsString(frozen);

        // Idempotent shortcut when already frozen.
        assertSame(frozen, CommandFreezer.freezeMetadata(frozen));

        // 1. Mutate EVERY original caller structure after capture.
        callerToken[0] = (byte) 0xFF;
        callerJson.put("origin", "tampered");
        callerFee.tamper("8888.8888");
        innerMap.put("injectedInner", "evil");
        ((byte[]) innerList.get(1))[0] = (byte) 0xEE;
        @SuppressWarnings("unchecked")
        List<String> leafList = (List<String>) innerList.get(2);
        leafList.add("leaf-mutated");
        innerList.add("extra-item");
        innerSet.add("omega");
        rawMetadata.put("rootInjected", true);
        rawMetadata.remove("zNestedMap");

        // Frozen metadata and canonical JSON remain completely untouched.
        assertEquals(snapshotJsonBeforeMutation, MAPPER.writeValueAsString(frozen));
        assertEquals(
                List.of("aNestedList", "entryKind", "mNestedSet", "nullableNote", "zNestedMap"),
                new ArrayList<>(frozen.keySet())
        );
        assertTrue(frozen.containsKey("nullableNote"));
        assertNull(frozen.get("nullableNote"));

        // 2. Mutate byte[] and ObjectNode instances READ OUT of frozen containers -> stored state unaffected.
        @SuppressWarnings("unchecked")
        Map<String, Object> frozenInnerMap = (Map<String, Object>) frozen.get("zNestedMap");
        byte[] readToken = (byte[]) frozenInnerMap.get("token");
        assertArrayEquals(new byte[]{0x01, 0x02, 0x03, 0x04}, readToken);
        readToken[0] = (byte) 0x77;
        assertArrayEquals(new byte[]{0x01, 0x02, 0x03, 0x04}, (byte[]) frozenInnerMap.get("token"));

        ObjectNode readJson = (ObjectNode) frozenInnerMap.get("json");
        assertEquals("cli", readJson.get("origin").asText());
        readJson.put("origin", "reader-tampered");
        assertEquals("cli", ((JsonNode) frozenInnerMap.get("json")).get("origin").asText());

        assertSame(BigDecimal.class, frozenInnerMap.get("fee").getClass());
        assertEquals(new BigDecimal("12.3400"), frozenInnerMap.get("fee"));
        assertEquals(Instant.parse("2026-12-27T22:38:16.987654Z"), frozenInnerMap.get("atOffset"));

        @SuppressWarnings("unchecked")
        List<Object> frozenInnerList = (List<Object>) frozen.get("aNestedList");
        assertEquals(Instant.parse("2026-12-27T22:38:16.111222Z"), frozenInnerList.get(0));
        byte[] listBytes = (byte[]) frozenInnerList.get(1);
        listBytes[1] = (byte) 0x99;
        assertArrayEquals(new byte[]{0x0A, 0x0B}, (byte[]) frozenInnerList.get(1));

        @SuppressWarnings("unchecked")
        Set<Object> frozenInnerSet = (Set<Object>) frozen.get("mNestedSet");
        assertEquals(List.of("alpha", "beta", "zeta"), new ArrayList<>(frozenInnerSet));

        // 3. Direct mutation attempts fail at every depth (including empty frozen containers!).
        assertThrows(UnsupportedOperationException.class, () -> frozen.put("x", 1));
        assertThrows(UnsupportedOperationException.class, () -> frozen.remove("entryKind"));
        assertThrows(UnsupportedOperationException.class, frozen::clear);
        assertThrows(UnsupportedOperationException.class, () -> frozen.keySet().clear());
        assertThrows(UnsupportedOperationException.class, () -> frozen.values().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> frozen.entrySet().iterator().next().setValue("x")
        );
        assertThrows(UnsupportedOperationException.class, () -> frozenInnerMap.put("k", "v"));
        assertThrows(UnsupportedOperationException.class, () -> frozenInnerList.add("x"));
        assertThrows(UnsupportedOperationException.class, () -> frozenInnerList.set(0, "x"));
        assertThrows(UnsupportedOperationException.class, () -> frozenInnerList.subList(0, 1).clear());
        assertThrows(UnsupportedOperationException.class, () -> frozenInnerList.listIterator().add("x"));
        assertThrows(UnsupportedOperationException.class, () -> frozenInnerSet.add("x"));
        assertThrows(UnsupportedOperationException.class, () -> frozenInnerSet.iterator().remove());

        Map<String, Object> emptyMap = CommandFreezer.freezeMetadata(Map.of());
        List<Object> emptyList = CommandFreezer.freezeList(List.of());
        Set<Object> emptySet = CommandFreezer.freezeSet(Set.of());
        assertThrows(UnsupportedOperationException.class, emptyMap::clear);
        assertThrows(UnsupportedOperationException.class, () -> emptyMap.replaceAll((k, v) -> v));
        assertThrows(UnsupportedOperationException.class, emptyList::clear);
        assertThrows(UnsupportedOperationException.class, () -> emptyList.sort(null));
        assertThrows(UnsupportedOperationException.class, () -> emptyList.replaceAll(x -> x));
        assertThrows(UnsupportedOperationException.class, emptySet::clear);
        assertThrows(UnsupportedOperationException.class, () -> emptySet.removeIf(x -> true));

        // 4. Shared non-cyclic DAG sub-containers succeed, while cyclic graphs and mutable types fail loudly.
        List<String> sharedBranch = List.of("shared");
        Map<String, Object> dag = Map.of("left", sharedBranch, "right", sharedBranch);
        Map<String, Object> frozenDag = CommandFreezer.freezeMetadata(dag);
        assertEquals(frozenDag.get("left"), frozenDag.get("right"));

        Map<String, Object> cyclicMap = new HashMap<>();
        cyclicMap.put("self", cyclicMap);
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeMetadata(cyclicMap));

        List<Object> cyclicList = new ArrayList<>();
        cyclicList.add(cyclicList);
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeList(cyclicList));

        assertThrows(
                IllegalArgumentException.class,
                () -> CommandFreezer.freezeMetadata(Map.of("bad", new StringBuilder("mutable")))
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> CommandFreezer.freezeMetadata(Map.of("badDate", new java.util.Date()))
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> CommandFreezer.freezeMetadata(Map.of("badAtomic", new AtomicBoolean(true)))
        );

        Map<Object, Object> nonStringKeyMap = new HashMap<>();
        nonStringKeyMap.put(123, "badKey");
        @SuppressWarnings({"unchecked", "rawtypes"})
        Map<String, ?> smuggledMap = (Map) nonStringKeyMap;
        assertThrows(IllegalArgumentException.class, () -> CommandFreezer.freezeMetadata(smuggledMap));
    }

    @Test
    void frozenCommandInputsDriveDeterministicCommandExecutionWithoutDrift() throws Exception {
        Instant captureTime = Instant.parse("2026-12-27T15:45:30.654321999Z");
        MutableClock clock = new MutableClock(captureTime, ZoneId.of("America/Chicago"));
        CommandFreezer freezer = CommandFreezer.fromSeed(clock, 20260402L);

        List<String> callerTags = new ArrayList<>(List.of("tier-1", "audited"));
        Map<String, String> callerAttrs = new HashMap<>(Map.of("region", "apac", "owner", "ops"));
        Map<String, Object> callerMeta = new HashMap<>(Map.of(
                "requestBytes", new byte[]{0x0A, 0x0B, 0x0C},
                "receivedAt", captureTime
        ));
        MutableBigDecimalSubclass callerAmount = new MutableBigDecimalSubclass("150.7500");

        FrozenSampleCreateCommand command = FrozenSampleCreateCommand.capture(
                freezer,
                freezer.nextUuid(),
                "alice",
                "DeterministicItem",
                callerAmount,
                callerTags,
                callerAttrs,
                callerMeta
        );

        // Caller mutates all inputs AND clock moves forward by 2 hours before execute(tx).
        callerTags.clear();
        callerAttrs.put("region", "mutated");
        ((byte[]) callerMeta.get("requestBytes"))[0] = (byte) 0xFF;
        callerMeta.clear();
        callerAmount.tamper("0.0001");
        clock.advanceMillis(7_200_000L);

        AtomicBoolean closed = new AtomicBoolean(false);
        AtomicBoolean committed = new AtomicBoolean(false);
        Connection openConn = stubOpenConnection(closed, committed);
        TxContext tx = TxContext.of(openConn, EngineState.empty());

        Event first = command.execute(tx);
        clock.advanceMillis(3_600_000L);
        Event second = command.execute(tx);

        assertEquals(first, second);
        assertEquals(MAPPER.writeValueAsString(first), MAPPER.writeValueAsString(second));
        assertTrue(UuidV7Generator.matchesV7Layout(command.commandId()));
        assertTrue(UuidV7Generator.matchesV7Layout(first.eventId()));
        assertTrue(UuidV7Generator.matchesV7Layout(first.targetId()));
        assertEquals(Instant.parse("2026-12-27T15:45:30.654321Z"), first.occurredAt());

        ItemCreated created = (ItemCreated) first;
        assertEquals(List.of("tier-1", "audited"), created.item().tags());
        assertEquals(Map.of("owner", "ops", "region", "apac"), created.item().attributes());
        assertEquals(new BigDecimal("150.7500"), created.item().amount());
        assertArrayEquals(
                new byte[]{0x0A, 0x0B, 0x0C},
                (byte[]) command.metadata().get("requestBytes")
        );

        assertFalse(committed.get());
        assertFalse(closed.get());
        assertEquals(EngineState.empty(), tx.state());

        NewAuditLogEntry auditEntry = NewAuditLogEntry.ofDo(command.commandId(), first);
        assertEquals(EntryKind.DO, auditEntry.entryKind());
        EngineState nextState = StateReducer.apply(tx.state(), first);
        assertNotEquals(StateHasher.sha256Hex(tx.state()), StateHasher.sha256Hex(nextState));
    }

    @Test
    void freezingTypesDeclareNoGetterOrIsMethods() {
        List<Class<?>> commandTypes = List.of(
                TxContext.class,
                Command.class,
                UuidV7Generator.class,
                UuidV7Generator.EntropySource.class,
                CommandFreezer.class,
                CommandFreezer.FrozenIdentity.class
        );
        for (Class<?> type : commandTypes) {
            List<String> offending = Arrays.stream(type.getDeclaredMethods())
                    .filter(m -> !Modifier.isPrivate(m.getModifiers()))
                    .map(Method::getName)
                    .filter(name -> name.startsWith("get") || name.startsWith("is"))
                    .toList();
            assertEquals(List.of(), offending, type.getSimpleName() + " must not declare get*/is* methods");
        }
    }

    @Property(tries = 1000)
    void uuidV7MonotonicityBitLayoutAndBinary16OrderingHoldAcrossArbitraryClockSchedules(
            @ForAll("initialEpochMillis") long startMillis,
            @ForAll long seed,
            @ForAll("clockDeltaSchedules") List<Long> deltas
    ) {
        MutableClock clockA = new MutableClock(Instant.ofEpochMilli(startMillis), ZoneOffset.UTC);
        MutableClock clockB = new MutableClock(Instant.ofEpochMilli(startMillis), ZoneId.of("Asia/Tokyo"));
        UuidV7Generator genA = UuidV7Generator.fromSeed(clockA, seed);
        UuidV7Generator genB = UuidV7Generator.fromSeed(clockB, seed);

        UUID prev = genA.nextUuid();
        assertEquals(prev, genB.nextUuid());
        assertValidUuidV7RoundTrips(prev);

        for (long delta : deltas) {
            long candidate = Math.max(0L, Math.min(UuidV7Generator.MAX_UNIX_EPOCH_MILLIS - 1_000L,
                    clockA.instant().toEpochMilli() + delta));
            clockA.setMillis(candidate);
            clockB.setMillis(candidate);

            UUID curr = genA.nextUuid();
            UUID mirror = genB.nextUuid();
            assertEquals(curr, mirror, "Identical clock schedule and seed must yield identical UUIDv7");
            assertValidUuidV7RoundTrips(curr);

            assertTrue(UuidV7Generator.compareUnsigned(prev, curr) < 0);
            assertTrue(Arrays.compareUnsigned(
                    UuidV7Generator.toBytes(prev),
                    UuidV7Generator.toBytes(curr)
            ) < 0);
            assertTrue(prev.toString().compareTo(curr.toString()) < 0);
            prev = curr;
        }
    }

    @Property(tries = 1000)
    void utcMicrosecondTruncationIsIdempotentAndInvariantAcrossArbitraryTimezones(
            @ForAll("mysqlRangeInstantsWithNanos") Instant rawInstant,
            @ForAll("diverseZones") ZoneId jvmZone,
            @ForAll("diverseZones") ZoneId clockZone
    ) throws Exception {
        Instant expected = rawInstant.truncatedTo(ChronoUnit.MICROS);
        assertEquals(0, expected.getNano() % 1_000);

        TimeZone originalTz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone(jvmZone));
        try {
            Clock zonedClock = Clock.fixed(rawInstant, clockZone);
            ZonedDateTime zdt = rawInstant.atZone(clockZone);
            OffsetDateTime odt = zdt.toOffsetDateTime();
            CommandFreezer freezer = CommandFreezer.withClock(zonedClock);

            Instant viaInstant = CommandFreezer.freezeInstant(rawInstant);
            Instant viaClock = CommandFreezer.freezeNow(zonedClock);
            Instant viaZoned = CommandFreezer.freezeZonedDateTime(zdt);
            Instant viaOffset = CommandFreezer.freezeOffsetDateTime(odt);
            Instant viaInstance = freezer.freezeNow();

            assertEquals(expected, viaInstant);
            assertEquals(expected, viaClock);
            assertEquals(expected, viaZoned);
            assertEquals(expected, viaOffset);
            assertEquals(expected, viaInstance);
            assertEquals(expected, CommandFreezer.freezeInstant(viaInstant));

            String json = MAPPER.writeValueAsString(viaInstant);
            assertEquals(viaInstant, MAPPER.readValue(json, Instant.class));
        } finally {
            TimeZone.setDefault(originalTz);
        }
    }

    @Property(tries = 1000)
    void frozenItemInputsAndCollectionsRemainImmutableUnderArbitraryCallerMutations(
            @ForAll("validActorIds") String actorId,
            @ForAll("validItemNames") String itemName,
            @ForAll("scaledDecimals") BigDecimal rawAmount,
            @ForAll("tagLists") List<String> generatedTags,
            @ForAll("attributeMaps") Map<String, String> generatedAttributes,
            @ForAll("byteArrays") byte[] generatedBytes,
            @ForAll("modernInstantsWithNanos") Instant rawTimestamp
    ) throws Exception {
        List<String> callerTags = new ArrayList<>(generatedTags);
        Map<String, String> callerAttrs = new LinkedHashMap<>(generatedAttributes);
        List<Map.Entry<String, String>> reversedEntries = new ArrayList<>(generatedAttributes.entrySet());
        Collections.reverse(reversedEntries);
        Map<String, String> reversedCallerAttrs = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : reversedEntries) {
            reversedCallerAttrs.put(entry.getKey(), entry.getValue());
        }

        byte[] callerBytes = generatedBytes.clone();
        MutableBigDecimalSubclass sneakyAmount = new MutableBigDecimalSubclass(rawAmount);

        String frozenActor = CommandFreezer.freezeActorId(actorId);
        String frozenName = CommandFreezer.freezeItemName(itemName);
        BigDecimal frozenAmount = CommandFreezer.freezeDecimal(sneakyAmount);
        List<String> frozenTags = CommandFreezer.freezeTags(callerTags);
        Map<String, String> frozenAttrsForward = CommandFreezer.freezeAttributes(callerAttrs);
        Map<String, String> frozenAttrsReversed = CommandFreezer.freezeAttributes(reversedCallerAttrs);
        byte[] frozenBytes = CommandFreezer.freezeBytes(callerBytes);
        Instant frozenTimestamp = CommandFreezer.freezeInstant(rawTimestamp);

        UUID id = UuidV7Generator.compose(frozenTimestamp.toEpochMilli(), 0x123, 0x456L);
        ItemState frozenItem = CommandFreezer.freezeItemState(new ItemState(
                id,
                null,
                frozenName,
                sneakyAmount,
                frozenTags,
                frozenAttrsForward,
                0L,
                rawTimestamp
        ));
        String expectedItemJson = StateHasher.canonicalJson(frozenItem);

        // Aggressively mutate every caller-owned input after freezing.
        callerTags.add("tampered-tag");
        callerAttrs.put("tampered-key", "tampered-val");
        if (callerBytes.length > 0) {
            callerBytes[0] = (byte) ~callerBytes[0];
        }
        sneakyAmount.tamper("777777.7777");

        assertEquals(actorId, frozenActor);
        assertEquals(itemName, frozenName);
        assertSame(BigDecimal.class, frozenAmount.getClass());
        assertEquals(rawAmount, frozenAmount);
        assertEquals(rawAmount.scale(), frozenAmount.scale());
        assertEquals(generatedTags, frozenTags);
        assertEquals(generatedAttributes, frozenAttrsForward);
        assertEquals(
                new ArrayList<>(frozenAttrsForward.keySet()),
                new ArrayList<>(frozenAttrsReversed.keySet()),
                "Frozen attributes iteration order must be canonical regardless of input insertion order"
        );
        assertArrayEquals(generatedBytes, frozenBytes);
        assertEquals(rawTimestamp.truncatedTo(ChronoUnit.MICROS), frozenTimestamp);
        assertEquals(expectedItemJson, StateHasher.canonicalJson(frozenItem));

        assertThrows(UnsupportedOperationException.class, () -> frozenTags.add("x"));
        assertThrows(UnsupportedOperationException.class, () -> frozenAttrsForward.put("x", "y"));
    }

    @Property(tries = 1000)
    void deepFrozenMetadataIsImmuneToPostCaptureAndPostReadMutationsAndPreservesCanonicalJson(
            @ForAll("nestedMutableMetadataCases") NestedMetadataCase testCase
    ) throws Exception {
        Map<String, Object> callerCopy = testCase.buildMutableTree();
        Map<String, Object> referenceCopy = testCase.buildMutableTree();

        Map<String, Object> frozen = CommandFreezer.freezeMetadata(callerCopy);
        Map<String, Object> frozenReference = CommandFreezer.freezeMetadata(referenceCopy);
        String jsonBeforeMutation = MAPPER.writeValueAsString(frozen);

        assertEquals(frozenReference, frozen);
        assertEquals(frozenReference.hashCode(), frozen.hashCode());
        assertEquals(MAPPER.writeValueAsString(frozenReference), jsonBeforeMutation);

        // 1. Mutate caller's original nested tree in place.
        testCase.mutateTreeInPlace(callerCopy);

        // 2. Read mutable leaf types (byte[] and ObjectNode) from frozen metadata and mutate them.
        byte[] readTopBytes = (byte[]) frozen.get("rawBytes");
        if (readTopBytes.length > 0) {
            readTopBytes[0] ^= 0x5A;
        }
        ObjectNode readNode = (ObjectNode) frozen.get("jsonNode");
        readNode.put("postReadTamper", true);

        @SuppressWarnings("unchecked")
        Map<String, Object> nestedMap = (Map<String, Object>) frozen.get("nestedMap");
        byte[] nestedBytes = (byte[]) nestedMap.get("innerBytes");
        if (nestedBytes.length > 0) {
            nestedBytes[0] ^= 0x33;
        }

        // Frozen metadata must remain completely equal and serialize identically.
        assertEquals(frozenReference, frozen);
        assertEquals(frozenReference.hashCode(), frozen.hashCode());
        assertEquals(jsonBeforeMutation, MAPPER.writeValueAsString(frozen));

        assertThrows(UnsupportedOperationException.class, () -> frozen.put("illegal", "write"));
        assertThrows(UnsupportedOperationException.class, () -> nestedMap.clear());
    }

    private static void assertValidUuidV7RoundTrips(UUID uuid) {
        assertTrue(UuidV7Generator.matchesV7Layout(uuid));
        assertEquals(7, uuid.version());
        assertEquals(2, uuid.variant());
        UUID recomposed = UuidV7Generator.compose(
                UuidV7Generator.extractEpochMillis(uuid),
                UuidV7Generator.extractRandA(uuid),
                UuidV7Generator.extractRandB(uuid)
        );
        assertEquals(uuid, recomposed);
        byte[] bytes = UuidV7Generator.toBytes(uuid);
        assertArrayEquals(AuditLogDao.uuidToBytes(uuid), bytes);
        assertEquals(uuid, UuidV7Generator.fromBytes(bytes));
    }

    @Provide
    Arbitrary<Long> initialEpochMillis() {
        return Arbitraries.oneOf(
                Arbitraries.longs().between(0L, 4_102_444_800_000L),
                Arbitraries.longs().between(0L, UuidV7Generator.MAX_UNIX_EPOCH_MILLIS - 100_000L)
        );
    }

    @Provide
    Arbitrary<List<Long>> clockDeltaSchedules() {
        return Arbitraries.oneOf(
                Arbitraries.just(0L),
                Arbitraries.longs().between(-250L, 1_000L)
        ).list().ofMinSize(1).ofMaxSize(32);
    }

    @Provide
    Arbitrary<Instant> mysqlRangeInstantsWithNanos() {
        long minSec = CommandFreezer.MIN_MYSQL_DATETIME6.getEpochSecond();
        long maxSec = CommandFreezer.MAX_MYSQL_DATETIME6.getEpochSecond();
        return Combinators.combine(
                Arbitraries.longs().between(minSec, maxSec),
                Arbitraries.integers().between(0, 999_999_999)
        ).as(Instant::ofEpochSecond);
    }

    @Provide
    Arbitrary<Instant> modernInstantsWithNanos() {
        long minSec = Instant.parse("2020-01-01T00:00:00Z").getEpochSecond();
        long maxSec = Instant.parse("2035-01-01T00:00:00Z").getEpochSecond();
        return Combinators.combine(
                Arbitraries.longs().between(minSec, maxSec),
                Arbitraries.integers().between(0, 999_999_999)
        ).as(Instant::ofEpochSecond);
    }

    @Provide
    Arbitrary<ZoneId> diverseZones() {
        return Arbitraries.of(DIVERSE_ZONES);
    }

    @Provide
    Arbitrary<String> validActorIds() {
        return Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(64);
    }

    @Provide
    Arbitrary<String> validItemNames() {
        return Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(120);
    }

    @Provide
    Arbitrary<BigDecimal> scaledDecimals() {
        return Combinators.combine(
                Arbitraries.longs().between(-9_999_999_999L, 9_999_999_999L),
                Arbitraries.integers().between(0, 6)
        ).as(BigDecimal::valueOf);
    }

    @Provide
    Arbitrary<List<String>> tagLists() {
        return Arbitraries.strings().alpha().numeric().ofMaxLength(16).list().ofMaxSize(8);
    }

    @Provide
    Arbitrary<Map<String, String>> attributeMaps() {
        return Arbitraries.maps(
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(12),
                Arbitraries.strings().alpha().numeric().ofMaxLength(16)
        ).ofMaxSize(8);
    }

    @Provide
    Arbitrary<byte[]> byteArrays() {
        return Arbitraries.bytes().array(byte[].class).ofMaxSize(24);
    }

    @Provide
    Arbitrary<NestedMetadataCase> nestedMutableMetadataCases() {
        return Combinators.combine(
                Arbitraries.strings().alpha().numeric().ofMaxLength(16),
                scaledDecimals(),
                modernInstantsWithNanos(),
                byteArrays(),
                byteArrays(),
                tagLists(),
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(10).set().ofMaxSize(6),
                Arbitraries.of(true, false)
        ).as(NestedMetadataCase::new);
    }

    private record NestedMetadataCase(
            String correlationId,
            BigDecimal amount,
            Instant rawTimestamp,
            byte[] topBytes,
            byte[] innerBytes,
            List<String> steps,
            Set<String> labels,
            boolean includeOptionalNull
    ) {

        Map<String, Object> buildMutableTree() {
            ObjectNode jsonNode = MAPPER.createObjectNode();
            jsonNode.put("correlationId", correlationId);
            jsonNode.put("count", steps.size());

            Map<String, Object> nestedMap = new HashMap<>();
            nestedMap.put("innerBytes", innerBytes.clone());
            nestedMap.put("innerAmount", new MutableBigDecimalSubclass(amount));
            nestedMap.put("innerSteps", new ArrayList<>(steps));

            List<Object> nestedList = new ArrayList<>();
            nestedList.add(rawTimestamp);
            nestedList.add(new LinkedHashSet<>(labels));
            nestedList.add(correlationId);

            Map<String, Object> root = new LinkedHashMap<>();
            root.put("rawBytes", topBytes.clone());
            root.put("jsonNode", jsonNode);
            root.put("nestedMap", nestedMap);
            root.put("nestedList", nestedList);
            if (includeOptionalNull) {
                root.put("optionalField", null);
            }
            return root;
        }

        @SuppressWarnings("unchecked")
        void mutateTreeInPlace(Map<String, Object> tree) {
            byte[] raw = (byte[]) tree.get("rawBytes");
            if (raw.length > 0) {
                raw[0] = (byte) ~raw[0];
            }
            ObjectNode node = (ObjectNode) tree.get("jsonNode");
            node.put("correlationId", "mutated");

            Map<String, Object> nestedMap = (Map<String, Object>) tree.get("nestedMap");
            byte[] inner = (byte[]) nestedMap.get("innerBytes");
            if (inner.length > 0) {
                inner[0] = (byte) ~inner[0];
            }
            ((MutableBigDecimalSubclass) nestedMap.get("innerAmount")).tamper("999999.0001");
            ((List<String>) nestedMap.get("innerSteps")).add("mutated-step");
            nestedMap.put("injected", 42);

            List<Object> nestedList = (List<Object>) tree.get("nestedList");
            ((Set<String>) nestedList.get(1)).add("mutated-label");
            nestedList.add("extra");

            tree.put("rootTamper", "evil");
        }
    }

    private static final class MutableClock extends Clock {

        private final AtomicReference<Instant> current;
        private final ZoneId zone;

        private MutableClock(Instant initial, ZoneId zone) {
            this.current = new AtomicReference<>(Objects.requireNonNull(initial));
            this.zone = Objects.requireNonNull(zone);
        }

        private void advanceMillis(long deltaMillis) {
            current.updateAndGet(prev -> prev.plusMillis(deltaMillis));
        }

        private void setMillis(long newEpochMillis) {
            current.set(Instant.ofEpochMilli(newEpochMillis));
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId targetZone) {
            return new Clock() {
                @Override
                public ZoneId getZone() {
                    return targetZone;
                }

                @Override
                public Clock withZone(ZoneId z) {
                    return MutableClock.this.withZone(z);
                }

                @Override
                public Instant instant() {
                    return current.get();
                }
            };
        }

        @Override
        public Instant instant() {
            return current.get();
        }
    }

    /**
     * Test double demonstrating why {@link CommandFreezer#freezeDecimal(BigDecimal)}
     * normalizes non-final {@link BigDecimal} subclasses into {@code java.math.BigDecimal}.
     */
    private static final class MutableBigDecimalSubclass extends BigDecimal {

        private BigInteger mutableUnscaled;
        private int mutableScale;

        private MutableBigDecimalSubclass(String val) {
            this(new BigDecimal(val));
        }

        private MutableBigDecimalSubclass(BigDecimal source) {
            super(source.unscaledValue(), source.scale());
            this.mutableUnscaled = source.unscaledValue();
            this.mutableScale = source.scale();
        }

        private void tamper(String replacement) {
            BigDecimal next = new BigDecimal(replacement);
            this.mutableUnscaled = next.unscaledValue();
            this.mutableScale = next.scale();
        }

        @Override
        public BigInteger unscaledValue() {
            return mutableUnscaled;
        }

        @Override
        public int scale() {
            return mutableScale;
        }
    }

    private static Connection stubOpenConnection(AtomicBoolean closed, AtomicBoolean committed) {
        ResultSet emptyRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> false;
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(m.getName());
                }
        );
        PreparedStatement stubPs = (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "setBytes", "close" -> null;
                    case "executeQuery" -> emptyRs;
                    default -> throw new UnsupportedOperationException(m.getName());
                }
        );
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "isClosed" -> closed.get();
                    case "close" -> {
                        closed.set(true);
                        yield null;
                    }
                    case "commit" -> {
                        committed.set(true);
                        yield null;
                    }
                    case "prepareStatement" -> stubPs;
                    case "equals" -> p == a[0];
                    case "hashCode" -> System.identityHashCode(p);
                    case "toString" -> "StubOpenConnection";
                    default -> throw new UnsupportedOperationException(m.getName());
                }
        );
    }

    private record FrozenSampleCreateCommand(
            UUID commandId,
            String actorId,
            UUID frozenEventId,
            UUID frozenItemId,
            Instant frozenAt,
            String name,
            BigDecimal amount,
            List<String> tags,
            Map<String, String> attributes,
            Map<String, Object> metadata
    ) implements Command {

        private static final String LOCK_SQL = "SELECT id FROM items WHERE id = ? FOR UPDATE";

        private static FrozenSampleCreateCommand capture(
                CommandFreezer freezer,
                UUID commandId,
                String actorId,
                String name,
                BigDecimal amount,
                List<String> tags,
                Map<String, String> attributes,
                Map<String, Object> metadata
        ) {
            Objects.requireNonNull(freezer, "freezer must not be null");
            CommandFreezer.FrozenIdentity eventIdentity = freezer.nextIdentity();
            UUID itemId = freezer.nextUuid();
            return new FrozenSampleCreateCommand(
                    CommandFreezer.freezeCommandId(commandId),
                    CommandFreezer.freezeActorId(actorId),
                    UuidV7Generator.requireValidV7(eventIdentity.id()),
                    UuidV7Generator.requireValidV7(itemId),
                    eventIdentity.frozenAt(),
                    CommandFreezer.freezeItemName(name),
                    CommandFreezer.freezeDecimal(amount, "amount"),
                    CommandFreezer.freezeTags(tags),
                    CommandFreezer.freezeAttributes(attributes),
                    CommandFreezer.freezeMetadata(metadata)
            );
        }

        @Override
        public Event execute(TxContext tx) throws SQLException {
            Objects.requireNonNull(tx, "tx must not be null");
            try (PreparedStatement ps = tx.connection().prepareStatement(LOCK_SQL)) {
                ps.setBytes(1, UuidV7Generator.toBytes(frozenItemId));
                try (ResultSet rs = ps.executeQuery()) {
                    assertFalse(rs.next());
                }
            }
            ItemState created = new ItemState(
                    frozenItemId,
                    null,
                    name,
                    amount,
                    tags,
                    attributes,
                    0L,
                    frozenAt
            );
            return new ItemCreated(frozenEventId, frozenItemId, actorId, frozenAt, 1, created);
        }
    }
}
