package com.timetravel.replay.persistence.snapshot;

import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.StateHasher;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.UUID;
import java.util.zip.CRC32;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused offline JUnit 5 unit tests and jqwik property tests (1,000 tries each)
 * for WBS 3.6 ({@link SnapshotStore}, {@link NewSnapshot}, {@link Snapshot},
 * and {@link CorruptSnapshotException}).
 */
class SnapshotStoreTest {

    private static final UUID ITEM_1 = UUID.fromString("01937f5e-1111-7000-8000-000000000001");
    private static final UUID ITEM_2 = UUID.fromString("01937f5e-2222-7000-8000-000000000002");
    private static final Instant WITH_NANOS = Instant.parse("2026-12-27T11:22:33.123456789Z");
    private static final Instant TRUNCATED = Instant.parse("2026-12-27T11:22:33.123456Z");

    @Test
    void snapshotModelsValidateInvariantsDefensivelyCopyHashesAndStacksAndTruncateTimestamps() {
        NewSnapshot genesis = NewSnapshot.genesis(WITH_NANOS);
        assertEquals(SnapshotStore.GENESIS_LAST_LOG_ID, genesis.lastLogId());
        assertEquals(SnapshotStore.CURRENT_FORMAT_VERSION, genesis.formatVersion());
        assertEquals(EngineState.empty(), genesis.state());
        assertArrayEquals(StateHasher.sha256Bytes(EngineState.empty()), genesis.stateHash());
        assertEquals(List.of(), genesis.undoStack());
        assertEquals(List.of(), genesis.redoStack());
        assertEquals(TRUNCATED, genesis.createdAt());

        ItemState item = sampleItem(ITEM_1, "Widget", "49.9500", 2L);
        EngineState state = new EngineState(Map.of(ITEM_1, item));
        byte[] rawHash = StateHasher.sha256Bytes(state);
        List<Long> mutableUndo = new ArrayList<>(List.of(10L, 7L, 2L));
        List<Long> mutableRedo = new ArrayList<>(List.of(12L));

        NewSnapshot writeSnap = new NewSnapshot(15L, 1, state, rawHash, mutableUndo, mutableRedo, WITH_NANOS);

        // Mutating caller arrays/lists must not affect NewSnapshot.
        rawHash[0] = (byte) ~rawHash[0];
        mutableUndo.add(1L);
        mutableRedo.clear();
        assertArrayEquals(StateHasher.sha256Bytes(state), writeSnap.stateHash());
        assertEquals(List.of(10L, 7L, 2L), writeSnap.undoStack());
        assertEquals(List.of(12L), writeSnap.redoStack());
        assertEquals(TRUNCATED, writeSnap.createdAt());

        // Mutating returned hash array or stack views must not affect NewSnapshot.
        writeSnap.stateHash()[0] = (byte) ~writeSnap.stateHash()[0];
        assertArrayEquals(StateHasher.sha256Bytes(state), writeSnap.stateHash());
        assertThrows(UnsupportedOperationException.class, () -> writeSnap.undoStack().add(1L));
        assertThrows(UnsupportedOperationException.class, () -> writeSnap.redoStack().add(1L));

        NewSnapshot equalWriteSnap = NewSnapshot.of(15L, state, List.of(10L, 7L, 2L), List.of(12L), TRUNCATED);
        assertEquals(writeSnap, equalWriteSnap);
        assertEquals(writeSnap.hashCode(), equalWriteSnap.hashCode());
        assertTrue(writeSnap.toString().contains(StateHasher.sha256Hex(state)));

        Snapshot persisted = new Snapshot(
                9L,
                15L,
                1,
                state,
                StateHasher.sha256Bytes(state),
                List.of(10L, 7L, 2L),
                List.of(12L),
                WITH_NANOS
        );
        assertEquals(TRUNCATED, persisted.createdAt());
        assertEquals(equalWriteSnap, persisted.toNewSnapshot());
        persisted.stateHash()[1] = (byte) ~persisted.stateHash()[1];
        assertArrayEquals(StateHasher.sha256Bytes(state), persisted.stateHash());

        Snapshot equalPersisted = new Snapshot(
                9L,
                15L,
                1,
                state,
                StateHasher.sha256Bytes(state),
                List.of(10L, 7L, 2L),
                List.of(12L),
                TRUNCATED
        );
        assertEquals(persisted, equalPersisted);
        assertEquals(persisted.hashCode(), equalPersisted.hashCode());
        assertTrue(persisted.toString().contains(StateHasher.sha256Hex(state)));

        // Validation failures.
        byte[] validEmptyHash = StateHasher.sha256Bytes(EngineState.empty());
        assertThrows(IllegalArgumentException.class, () ->
                NewSnapshot.of(-1L, EngineState.empty(), List.of(), List.of(), TRUNCATED));
        assertThrows(IllegalArgumentException.class, () ->
                NewSnapshot.of(1L, 0, EngineState.empty(), List.of(), List.of(), TRUNCATED));
        assertThrows(IllegalArgumentException.class, () ->
                NewSnapshot.of(1L, Short.MAX_VALUE + 1, EngineState.empty(), List.of(), List.of(), TRUNCATED));
        assertThrows(NullPointerException.class, () ->
                NewSnapshot.of(1L, null, List.of(), List.of(), TRUNCATED));
        assertThrows(NullPointerException.class, () ->
                new NewSnapshot(0L, 1, EngineState.empty(), null, List.of(), List.of(), TRUNCATED));
        assertThrows(IllegalArgumentException.class, () ->
                new NewSnapshot(0L, 1, EngineState.empty(), new byte[31], List.of(), List.of(), TRUNCATED));
        assertThrows(IllegalArgumentException.class, () ->
                new NewSnapshot(0L, 1, EngineState.empty(), new byte[32], List.of(), List.of(), TRUNCATED));
        assertThrows(IllegalArgumentException.class, () ->
                NewSnapshot.of(0L, EngineState.empty(), List.of(1L), List.of(), TRUNCATED));
        assertThrows(IllegalArgumentException.class, () ->
                NewSnapshot.of(5L, EngineState.empty(), List.of(0L), List.of(), TRUNCATED));
        assertThrows(IllegalArgumentException.class, () ->
                NewSnapshot.of(5L, EngineState.empty(), List.of(-3L), List.of(), TRUNCATED));
        assertThrows(IllegalArgumentException.class, () ->
                NewSnapshot.of(5L, EngineState.empty(), List.of(), List.of(6L), TRUNCATED));
        assertThrows(IllegalArgumentException.class, () ->
                new Snapshot(0L, 0L, 1, EngineState.empty(), validEmptyHash, List.of(), List.of(), TRUNCATED));

        CorruptSnapshotException exWithIds = new CorruptSnapshotException(7L, 42L, "bad hash", null);
        assertEquals(OptionalLong.of(7L), exWithIds.snapshotId());
        assertEquals(OptionalLong.of(42L), exWithIds.lastLogId());
        CorruptSnapshotException exWithoutIds = new CorruptSnapshotException("bad blob");
        assertEquals(OptionalLong.empty(), exWithoutIds.snapshotId());
        assertEquals(OptionalLong.empty(), exWithoutIds.lastLogId());
    }

    @Test
    void savePersistsGzipCanonicalJsonSha256StacksAndUtcMicrosIncludingGenesisSentinelWithoutCommittingOrClosing()
            throws Exception {
        FakeSnapshotDatabase db = new FakeSnapshotDatabase();
        SnapshotStore store = new SnapshotStore(db.dataSource());
        assertEquals(SnapshotStore.DEFAULT_MAX_DECOMPRESSED_BYTES, store.maxDecompressedBytes());

        Map<String, String> unorderedAttrs = new LinkedHashMap<>();
        unorderedAttrs.put("zeta", "last");
        unorderedAttrs.put("alpha", "first");
        ItemState item1 = new ItemState(
                ITEM_1,
                null,
                "Alpha",
                new BigDecimal("19.9500"),
                List.of("t2", "t1"),
                unorderedAttrs,
                3L,
                TRUNCATED
        );
        ItemState item2 = sampleItem(ITEM_2, "Beta", "0.0050", 1L);
        Map<UUID, ItemState> unorderedItems = new LinkedHashMap<>();
        unorderedItems.put(ITEM_2, item2);
        unorderedItems.put(ITEM_1, item1);
        EngineState stateAt20 = new EngineState(unorderedItems);

        TimeZone originalTz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("GMT+08:00"));
        try {
            FakeConnectionHandle txConn = db.openTrackedConnection();
            long genesisId = store.save(txConn.connection(), NewSnapshot.genesis(WITH_NANOS));
            long snap20Id = store.save(
                    txConn.connection(),
                    NewSnapshot.of(20L, stateAt20, List.of(18L, 12L, 3L), List.of(19L, 20L), WITH_NANOS)
            );

            assertEquals(1L, genesisId);
            assertEquals(2L, snap20Id);

            // Caller owns transaction lifecycle: save must never commit, roll back, or close conn.
            assertFalse(txConn.committed());
            assertFalse(txConn.rolledBack());
            assertFalse(txConn.closed());
        } finally {
            TimeZone.setDefault(originalTz);
        }

        // Verify least-privilege SQL discipline (never DELETE or REPLACE).
        assertTrue(
                db.executedSql().stream().noneMatch(sql -> sql.contains("DELETE") || sql.contains("REPLACE")),
                "SnapshotStore must never execute DELETE or REPLACE statements"
        );

        StoredSnapshotRow genesisRow = db.rowByLastLogId(0L);
        assertEquals(0L, genesisRow.lastLogId());
        assertEquals(1, genesisRow.formatVersion());
        assertEquals("{\"items\":{}}", gunzipWithJdk(genesisRow.stateBlob()));
        assertArrayEquals(StateHasher.sha256Bytes(EngineState.empty()), genesisRow.stateHash());
        assertEquals("[]", genesisRow.undoStack());
        assertEquals("[]", genesisRow.redoStack());
        assertEquals(TRUNCATED, genesisRow.createdAtUtc());
        assertEquals("UTC", genesisRow.calendarZoneId());

        StoredSnapshotRow row20 = db.rowByLastLogId(20L);
        assertEquals(0x1F, row20.stateBlob()[0] & 0xFF);
        assertEquals(0x8B, row20.stateBlob()[1] & 0xFF);
        assertEquals(StateHasher.canonicalJson(stateAt20), gunzipWithJdk(row20.stateBlob()));
        assertArrayEquals(StateHasher.sha256Bytes(stateAt20), row20.stateHash());
        assertEquals("[18,12,3]", row20.undoStack());
        assertEquals("[19,20]", row20.redoStack());
        assertEquals(TRUNCATED, row20.createdAtUtc());
        assertEquals("UTC", row20.calendarZoneId());

        // Upserting on duplicate last_log_id updates the row in place and preserves snapshot_id,
        // including when getGeneratedKeys() is empty and the SELECT fallback is used.
        Instant refreshedTs = TRUNCATED.plusSeconds(30);
        FakeConnectionHandle upsertConn = db.openTrackedConnection();
        long upsertedGenesisId = store.save(upsertConn.connection(), NewSnapshot.genesis(refreshedTs));
        assertEquals(1L, upsertedGenesisId);
        assertEquals(2, db.rowCount());
        assertEquals(refreshedTs, store.findByLastLogId(0L).orElseThrow().createdAt());

        db.suppressGeneratedKeysOnNextUpsert(true);
        long fallbackUpsertId = store.save(
                upsertConn.connection(),
                NewSnapshot.of(20L, EngineState.empty(), List.of(), List.of(), refreshedTs)
        );
        assertEquals(2L, fallbackUpsertId);
        assertEquals(EngineState.empty(), store.findByLastLogId(20L).orElseThrow().state());
    }

    @Test
    void latestAtOrBeforeAndFindByLastLogIdResolveBoundariesSentinelZeroAndConnectionOverloads()
            throws Exception {
        FakeSnapshotDatabase db = new FakeSnapshotDatabase();
        SnapshotStore store = new SnapshotStore(db.dataSource());

        assertEquals(Optional.empty(), store.latestAtOrBefore(0L));
        assertEquals(Optional.empty(), store.latestAtOrBefore(100L));
        assertEquals(Optional.empty(), store.findByLastLogId(0L));

        EngineState s5 = new EngineState(Map.of(ITEM_1, sampleItem(ITEM_1, "Five", "5.00", 0L)));
        EngineState s15 = new EngineState(Map.of(ITEM_1, sampleItem(ITEM_1, "Fifteen", "15.00", 1L)));
        EngineState s30 = new EngineState(Map.of(
                ITEM_1, sampleItem(ITEM_1, "Thirty-A", "30.00", 2L),
                ITEM_2, sampleItem(ITEM_2, "Thirty-B", "60.00", 0L)
        ));

        FakeConnectionHandle writeConn = db.openTrackedConnection();
        store.save(writeConn.connection(), NewSnapshot.of(15L, s15, List.of(5L, 15L), List.of(), TRUNCATED.plusSeconds(15)));
        store.save(writeConn.connection(), NewSnapshot.of(5L, s5, List.of(5L), List.of(), TRUNCATED.plusSeconds(5)));
        store.save(writeConn.connection(), NewSnapshot.of(30L, s30, List.of(5L, 15L, 30L), List.of(22L), TRUNCATED.plusSeconds(30)));
        writeConn.connection().close();

        // Before genesis sentinel 0 is saved, queries < 5 return empty.
        assertEquals(Optional.empty(), store.latestAtOrBefore(0L));
        assertEquals(Optional.empty(), store.latestAtOrBefore(4L));
        assertEquals(5L, store.latestAtOrBefore(5L).orElseThrow().lastLogId());
        assertEquals(s5, store.latestAtOrBefore(14L).orElseThrow().state());
        assertEquals(15L, store.latestAtOrBefore(15L).orElseThrow().lastLogId());
        assertEquals(s15, store.latestAtOrBefore(29L).orElseThrow().state());
        assertEquals(s30, store.latestAtOrBefore(30L).orElseThrow().state());
        assertEquals(30L, store.latestAtOrBefore(Long.MAX_VALUE).orElseThrow().lastLogId());

        // Save genesis sentinel 0 -> queries in [0, 4] now resolve to sentinel 0.
        FakeConnectionHandle genesisConn = db.openTrackedConnection();
        store.save(genesisConn.connection(), NewSnapshot.genesis(TRUNCATED));
        genesisConn.connection().close();

        Snapshot loadedGenesis = store.latestAtOrBefore(0L).orElseThrow();
        assertEquals(0L, loadedGenesis.lastLogId());
        assertEquals(EngineState.empty(), loadedGenesis.state());
        assertEquals(loadedGenesis, store.latestAtOrBefore(4L).orElseThrow());
        assertEquals(loadedGenesis, store.findByLastLogId(0L).orElseThrow());
        assertEquals(Optional.empty(), store.findByLastLogId(6L));
        assertEquals(0, db.openConnectionCount(), "Pooled queries must promptly close borrowed connections");

        // Caller-connection overloads must leave caller connection open.
        FakeConnectionHandle callerConn = db.openTrackedConnection();
        assertEquals(15L, store.latestAtOrBefore(callerConn.connection(), 20L).orElseThrow().lastLogId());
        assertEquals(30L, store.findByLastLogId(callerConn.connection(), 30L).orElseThrow().lastLogId());
        assertFalse(callerConn.closed());
        callerConn.connection().close();

        // Argument & bound validation.
        assertThrows(NullPointerException.class, () -> new SnapshotStore(null));
        assertThrows(IllegalArgumentException.class, () -> new SnapshotStore(db.dataSource(), 0));
        assertThrows(IllegalArgumentException.class, () -> new SnapshotStore(db.dataSource(), -10));
        assertThrows(IllegalArgumentException.class, () -> store.latestAtOrBefore(-1L));
        assertThrows(NullPointerException.class, () -> store.latestAtOrBefore(null, 0L));
        assertThrows(IllegalArgumentException.class, () -> store.findByLastLogId(-1L));
        assertThrows(NullPointerException.class, () -> store.findByLastLogId(null, 0L));

        FakeConnectionHandle errConn = db.openTrackedConnection();
        assertThrows(NullPointerException.class, () -> store.save(null, NewSnapshot.genesis(TRUNCATED)));
        assertThrows(NullPointerException.class, () -> store.save(errConn.connection(), null));
        assertThrows(
                IllegalArgumentException.class,
                () -> store.save(errConn.connection(), NewSnapshot.of(1L, 2, EngineState.empty(), List.of(), List.of(), TRUNCATED))
        );

        SnapshotStore tinyStore = new SnapshotStore(db.dataSource(), 16);
        assertThrows(
                IllegalArgumentException.class,
                () -> tinyStore.save(errConn.connection(), NewSnapshot.of(1L, s30, List.of(), List.of(), TRUNCATED))
        );

        List<Long> oversizedStack = Collections.nCopies(12_000, 100_000L);
        assertThrows(
                IllegalArgumentException.class,
                () -> store.save(
                        errConn.connection(),
                        NewSnapshot.of(100_000L, EngineState.empty(), oversizedStack, List.of(), TRUNCATED)
                )
        );
    }

    @Test
    void loadRejectsCorruptedHashTamperedBlobMalformedGzipOptionalHeadersAndDecompressionBombLoudly()
            throws Exception {
        FakeSnapshotDatabase db = new FakeSnapshotDatabase();
        SnapshotStore store = new SnapshotStore(db.dataSource());

        EngineState state = new EngineState(Map.of(ITEM_1, sampleItem(ITEM_1, "Integrity", "99.95", 4L)));
        FakeConnectionHandle conn = db.openTrackedConnection();
        long snapId = store.save(conn.connection(), NewSnapshot.of(42L, state, List.of(10L, 42L), List.of(), TRUNCATED));
        StoredSnapshotRow baseline = db.rowByLastLogId(42L);

        // 1. Tampered state_hash (single bit flip).
        byte[] badHash = baseline.stateHash().clone();
        badHash[15] ^= 0x01;
        db.replaceRow(baseline.withStateHash(badHash));
        CorruptSnapshotException hashMismatch = assertThrows(
                CorruptSnapshotException.class,
                () -> store.latestAtOrBefore(50L)
        );
        assertEquals(OptionalLong.of(snapId), hashMismatch.snapshotId());
        assertEquals(OptionalLong.of(42L), hashMismatch.lastLogId());

        // 2. Valid gzip of different state JSON paired with original state_hash.
        byte[] tamperedStateBlob = SnapshotStore.gzipCompress(
                StateHasher.canonicalJson(EngineState.empty()).getBytes(StandardCharsets.UTF_8)
        );
        db.replaceRow(baseline.withStateBlob(tamperedStateBlob));
        assertThrows(CorruptSnapshotException.class, () -> store.latestAtOrBefore(50L));

        // 3. Invalid gzip magic, unsupported compression method, reserved header flags, truncated blob,
        //    corrupted CRC-32 trailer, corrupted ISIZE trailer, and appended trailing garbage bytes.
        byte[] badMagic = baseline.stateBlob().clone();
        badMagic[0] = 0x00;
        db.replaceRow(baseline.withStateBlob(badMagic));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(42L));

        byte[] badMethod = baseline.stateBlob().clone();
        badMethod[2] = 0x09;
        db.replaceRow(baseline.withStateBlob(badMethod));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(42L));

        byte[] reservedFlag = baseline.stateBlob().clone();
        reservedFlag[3] = (byte) 0x20;
        db.replaceRow(baseline.withStateBlob(reservedFlag));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(42L));

        byte[] truncatedBlob = Arrays.copyOf(baseline.stateBlob(), baseline.stateBlob().length - 5);
        db.replaceRow(baseline.withStateBlob(truncatedBlob));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(42L));

        byte[] shortBlob = new byte[]{0x1F, (byte) 0x8B, 0x08};
        db.replaceRow(baseline.withStateBlob(shortBlob));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(42L));

        byte[] badCrcTrailer = baseline.stateBlob().clone();
        badCrcTrailer[badCrcTrailer.length - 8] ^= 0x40;
        db.replaceRow(baseline.withStateBlob(badCrcTrailer));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(42L));

        byte[] badISizeTrailer = baseline.stateBlob().clone();
        badISizeTrailer[badISizeTrailer.length - 1] ^= 0x01;
        db.replaceRow(baseline.withStateBlob(badISizeTrailer));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(42L));

        byte[] trailingGarbage = Arrays.copyOf(baseline.stateBlob(), baseline.stateBlob().length + 1);
        trailingGarbage[trailingGarbage.length - 1] = (byte) 0xAB;
        db.replaceRow(baseline.withStateBlob(trailingGarbage));
        assertThrows(
                CorruptSnapshotException.class,
                () -> store.findByLastLogId(42L),
                "Trailing garbage bytes after GZIP trailer must be rejected"
        );

        // 4. Valid RFC 1952 optional header fields (FEXTRA + FNAME + FCOMMENT + FHCRC) and multi-member
        //    concatenated GZIP decompress cleanly when valid, and fail when FHCRC is corrupted.
        byte[] canonicalBytes = StateHasher.canonicalJson(state).getBytes(StandardCharsets.UTF_8);
        byte[] richGzip = buildGzipWithOptionalHeaders(canonicalBytes, true);
        db.replaceRow(baseline.withStateBlob(richGzip));
        assertEquals(state, store.findByLastLogId(42L).orElseThrow().state());

        byte[] badFhcrcGzip = buildGzipWithOptionalHeaders(canonicalBytes, false);
        db.replaceRow(baseline.withStateBlob(badFhcrcGzip));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(42L));

        int split = canonicalBytes.length / 2;
        byte[] part1 = SnapshotStore.gzipCompress(Arrays.copyOfRange(canonicalBytes, 0, split));
        byte[] part2 = SnapshotStore.gzipCompress(Arrays.copyOfRange(canonicalBytes, split, canonicalBytes.length));
        byte[] concatenated = new byte[part1.length + part2.length];
        System.arraycopy(part1, 0, concatenated, 0, part1.length);
        System.arraycopy(part2, 0, concatenated, part1.length, part2.length);
        db.replaceRow(baseline.withStateBlob(concatenated));
        assertEquals(state, store.findByLastLogId(42L).orElseThrow().state());

        // 5. Decompression bomb protection: highly compressible 64 KiB payload loaded via a store
        //    capped at 2,048 decompressed bytes must abort mid-stream with CorruptSnapshotException.
        Map<UUID, ItemState> largeItems = new LinkedHashMap<>();
        for (int i = 1; i <= 120; i++) {
            UUID id = new UUID(0x01937f5e55557000L, i);
            largeItems.put(id, sampleItem(id, "RepeatedName".repeat(4), "10.0000", i));
        }
        EngineState largeState = new EngineState(largeItems);
        store.save(conn.connection(), NewSnapshot.of(100L, largeState, List.of(), List.of(), TRUNCATED));
        assertTrue(
                db.rowByLastLogId(100L).stateBlob().length < 2_048,
                "Compressed LONGBLOB should be < 2 KiB while uncompressed JSON exceeds 20 KiB"
        );

        SnapshotStore boundedStore = new SnapshotStore(db.dataSource(), 2_048);
        CorruptSnapshotException bombEx = assertThrows(
                CorruptSnapshotException.class,
                () -> boundedStore.latestAtOrBefore(100L)
        );
        assertTrue(bombEx.getMessage().contains("maxDecompressedBytes"));
        assertEquals(OptionalLong.of(100L), bombEx.lastLogId());
    }

    @Test
    void loadRejectsCorruptedMetadataNonCanonicalStateAndMalformedStacksLoudly() throws Exception {
        FakeSnapshotDatabase db = new FakeSnapshotDatabase();
        SnapshotStore store = new SnapshotStore(db.dataSource());

        FakeConnectionHandle conn = db.openTrackedConnection();
        store.save(conn.connection(), NewSnapshot.of(10L, EngineState.empty(), List.of(5L), List.of(8L), TRUNCATED));
        StoredSnapshotRow valid = db.rowByLastLogId(10L);

        // Unsupported format_version.
        db.replaceRow(new StoredSnapshotRow(
                valid.snapshotId(), 10L, 2, valid.stateBlob(), valid.stateHash(),
                valid.undoStack(), valid.redoStack(), valid.createdAtUtc(), "UTC"
        ));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(10L));

        // Wrong-length or null state_hash.
        db.replaceRow(valid.withStateHash(new byte[31]));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(10L));
        db.replaceRow(valid.withStateHash(null));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(10L));

        // Empty or null state_blob and null created_at.
        db.replaceRow(valid.withStateBlob(new byte[0]));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(10L));
        db.replaceRow(valid.withStateBlob(null));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(10L));
        db.replaceRow(new StoredSnapshotRow(
                valid.snapshotId(), 10L, 1, valid.stateBlob(), valid.stateHash(),
                valid.undoStack(), valid.redoStack(), null, "UTC"
        ));
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(10L));

        // Non-canonical JSON (extra whitespace or unknown property or JSON null or invalid UTF-8 or
        // mismatched map key vs ItemState.id()), EVEN IF paired with its own raw SHA-256!
        for (byte[] badPlainBytes : List.of(
                "{ \"items\" : {} }".getBytes(StandardCharsets.UTF_8),
                "{\"extra\":1,\"items\":{}}".getBytes(StandardCharsets.UTF_8),
                "null".getBytes(StandardCharsets.UTF_8),
                "{\"items\":{}} trailing".getBytes(StandardCharsets.UTF_8),
                new byte[]{(byte) 0xC3, (byte) 0x28},
                ("{\"items\":{\"" + ITEM_1 + "\":{\"amount\":1.0,\"attributes\":{},"
                        + "\"id\":\"" + ITEM_2 + "\",\"name\":\"Mismatch\",\"parentId\":null,"
                        + "\"tags\":[],\"updatedAt\":\"2026-12-27T11:22:33.123456Z\",\"version\":0}}}")
                        .getBytes(StandardCharsets.UTF_8)
        )) {
            byte[] rawSha = MessageDigest.getInstance("SHA-256").digest(badPlainBytes);
            byte[] rawGzip = SnapshotStore.gzipCompress(badPlainBytes);
            db.replaceRow(valid.withStateBlob(rawGzip).withStateHash(rawSha));
            assertThrows(
                    CorruptSnapshotException.class,
                    () -> store.findByLastLogId(10L),
                    "Non-canonical or invalid state JSON must be rejected even with matching raw SHA-256"
            );
        }

        // Malformed or out-of-range undo_stack / redo_stack JSON values.
        for (String badStack : List.of(
                "",
                "   ",
                "not-json",
                "{}",
                "null",
                "[1, null]",
                "[\"5\"]",
                "[1.5]",
                "[0]",
                "[-1]",
                "[11]",
                "[5] trailing",
                "[99999999999999999999999999]"
        )) {
            db.replaceRow(valid.withStacks(badStack, "[]"));
            assertThrows(
                    CorruptSnapshotException.class,
                    () -> store.findByLastLogId(10L),
                    "Corrupt undo_stack must be rejected: " + badStack
            );
            db.replaceRow(valid.withStacks("[]", badStack));
            assertThrows(
                    CorruptSnapshotException.class,
                    () -> store.findByLastLogId(10L),
                    "Corrupt redo_stack must be rejected: " + badStack
            );
        }

        // Non-empty stack on sentinel last_log_id = 0 must be rejected on load.
        store.save(conn.connection(), NewSnapshot.genesis(TRUNCATED));
        StoredSnapshotRow genesisRow = db.rowByLastLogId(0L);
        db.replaceRow(genesisRow.withStacks("[1]", "[]"));
        assertThrows(CorruptSnapshotException.class, () -> store.latestAtOrBefore(0L));
    }

    @Test
    void snapshotPersistenceTypesDeclareNoGetterOrIsMethods() {
        for (Class<?> type : List.of(
                SnapshotStore.class,
                Snapshot.class,
                NewSnapshot.class,
                CorruptSnapshotException.class
        )) {
            List<String> offending = Arrays.stream(type.getDeclaredMethods())
                    .filter(m -> !Modifier.isPrivate(m.getModifiers()))
                    .map(Method::getName)
                    .filter(name -> name.startsWith("get") || name.startsWith("is"))
                    .toList();
            assertEquals(List.of(), offending, type.getSimpleName() + " must not declare get*/is* methods");
        }
    }

    @Property(tries = 1000)
    void saveAndLoadRoundTripIsLosslessAcrossGenesisAndArbitraryStatesAndStacks(
            @ForAll("newSnapshots") NewSnapshot candidate
    ) throws Exception {
        FakeSnapshotDatabase db = new FakeSnapshotDatabase();
        SnapshotStore store = new SnapshotStore(db.dataSource());
        FakeConnectionHandle conn = db.openTrackedConnection();

        long snapshotId = store.save(conn.connection(), candidate);
        assertEquals(1L, snapshotId);

        Snapshot byLatest = store.latestAtOrBefore(candidate.lastLogId()).orElseThrow();
        Snapshot byExact = store.findByLastLogId(candidate.lastLogId()).orElseThrow();
        assertEquals(byLatest, byExact);

        assertEquals(snapshotId, byLatest.snapshotId());
        assertEquals(candidate.lastLogId(), byLatest.lastLogId());
        assertEquals(candidate.formatVersion(), byLatest.formatVersion());
        assertEquals(candidate.state(), byLatest.state());
        assertArrayEquals(StateHasher.sha256Bytes(candidate.state()), byLatest.stateHash());
        assertArrayEquals(candidate.stateHash(), byLatest.stateHash());
        assertEquals(candidate.undoStack(), byLatest.undoStack());
        assertEquals(candidate.redoStack(), byLatest.redoStack());
        assertEquals(candidate.createdAt(), byLatest.createdAt());

        StoredSnapshotRow rawRow = db.rowByLastLogId(candidate.lastLogId());
        assertEquals(StateHasher.canonicalJson(candidate.state()), gunzipWithJdk(rawRow.stateBlob()));
    }

    @Property(tries = 1000)
    void latestAtOrBeforeAlwaysSelectsGreatestSnapshotNotExceedingTargetLogId(
            @ForAll("snapshotTimelines") SnapshotTimelineCase timeline
    ) throws Exception {
        FakeSnapshotDatabase db = new FakeSnapshotDatabase();
        SnapshotStore store = new SnapshotStore(db.dataSource());
        FakeConnectionHandle conn = db.openTrackedConnection();

        NavigableMap<Long, NewSnapshot> expectedByLastLogId = new TreeMap<>();
        for (NewSnapshot snap : timeline.snapshots()) {
            store.save(conn.connection(), snap);
            expectedByLastLogId.put(snap.lastLogId(), snap);
        }

        for (long queryLogId : timeline.queryLogIds()) {
            Map.Entry<Long, NewSnapshot> expectedFloor = expectedByLastLogId.floorEntry(queryLogId);
            Optional<Snapshot> actual = store.latestAtOrBefore(queryLogId);
            if (expectedFloor == null) {
                assertEquals(Optional.empty(), actual);
            } else {
                Snapshot loaded = actual.orElseThrow();
                assertEquals(expectedFloor.getKey(), loaded.lastLogId());
                assertEquals(expectedFloor.getValue(), loaded.toNewSnapshot());
            }
        }
    }

    @Property(tries = 1000)
    void anyBitFlipInStateHashOrGzipFramingOrPayloadMutationIsRejectedLoudly(
            @ForAll("newSnapshots") NewSnapshot candidate,
            @ForAll int bitSelector
    ) throws Exception {
        FakeSnapshotDatabase db = new FakeSnapshotDatabase();
        SnapshotStore store = new SnapshotStore(db.dataSource());
        FakeConnectionHandle conn = db.openTrackedConnection();

        store.save(conn.connection(), candidate);
        StoredSnapshotRow clean = db.rowByLastLogId(candidate.lastLogId());

        // 1. Flip any of the 256 bits in state_hash -> must throw CorruptSnapshotException.
        int hashBitIndex = Math.floorMod(bitSelector, 256);
        byte[] corruptedHash = clean.stateHash().clone();
        corruptedHash[hashBitIndex >>> 3] ^= (byte) (1 << (hashBitIndex & 7));
        db.replaceRow(clean.withStateHash(corruptedHash));
        assertThrows(CorruptSnapshotException.class, () -> store.latestAtOrBefore(candidate.lastLogId()));

        // 2. Flip any of the 64 bits in the 8-byte GZIP trailer (CRC32 + ISIZE) -> must throw CorruptSnapshotException.
        int trailerBitIndex = Math.floorMod(bitSelector, 64);
        byte[] corruptedTrailerBlob = clean.stateBlob().clone();
        int trailerStart = corruptedTrailerBlob.length - 8;
        corruptedTrailerBlob[trailerStart + (trailerBitIndex >>> 3)] ^= (byte) (1 << (trailerBitIndex & 7));
        db.replaceRow(clean.withStateBlob(corruptedTrailerBlob));
        assertThrows(CorruptSnapshotException.class, () -> store.latestAtOrBefore(candidate.lastLogId()));

        // 3. Mutate 1 byte of the uncompressed JSON inside a valid GZIP stream while keeping original state_hash.
        byte[] mutatedJsonBytes = StateHasher.canonicalJson(candidate.state()).getBytes(StandardCharsets.UTF_8);
        int byteIdx = Math.floorMod(bitSelector, mutatedJsonBytes.length);
        mutatedJsonBytes[byteIdx] = (byte) (mutatedJsonBytes[byteIdx] == 'x' ? 'y' : 'x');
        db.replaceRow(clean.withStateBlob(SnapshotStore.gzipCompress(mutatedJsonBytes)));
        assertThrows(CorruptSnapshotException.class, () -> store.latestAtOrBefore(candidate.lastLogId()));
    }

    @Property(tries = 1000)
    void mapInsertionOrderDoesNotAffectSavedStateHashOrCompressedCanonicalJson(
            @ForAll("engineStates") EngineState source
    ) throws Exception {
        List<Map.Entry<UUID, ItemState>> entries = new ArrayList<>(source.items().entrySet());

        Map<UUID, ItemState> forward = new LinkedHashMap<>();
        for (Map.Entry<UUID, ItemState> e : entries) {
            forward.put(e.getKey(), reorderAttributes(e.getValue(), false));
        }

        Collections.reverse(entries);
        Map<UUID, ItemState> reversed = new LinkedHashMap<>();
        for (Map.Entry<UUID, ItemState> e : entries) {
            reversed.put(e.getKey(), reorderAttributes(e.getValue(), true));
        }

        FakeSnapshotDatabase db = new FakeSnapshotDatabase();
        SnapshotStore store = new SnapshotStore(db.dataSource());
        FakeConnectionHandle conn = db.openTrackedConnection();

        store.save(conn.connection(), NewSnapshot.of(1L, new EngineState(forward), List.of(), List.of(), TRUNCATED));
        store.save(conn.connection(), NewSnapshot.of(2L, new EngineState(reversed), List.of(), List.of(), TRUNCATED));

        StoredSnapshotRow row1 = db.rowByLastLogId(1L);
        StoredSnapshotRow row2 = db.rowByLastLogId(2L);
        assertArrayEquals(row1.stateHash(), row2.stateHash());
        assertArrayEquals(row1.stateBlob(), row2.stateBlob());
        assertEquals(store.findByLastLogId(1L).orElseThrow().state(), store.findByLastLogId(2L).orElseThrow().state());
    }

    private record SnapshotTimelineCase(List<NewSnapshot> snapshots, List<Long> queryLogIds) {
    }

    @Provide
    Arbitrary<NewSnapshot> newSnapshots() {
        Arbitrary<NewSnapshot> genesisSnapshots = instantsWithNanos().map(NewSnapshot::genesis);
        Arbitrary<NewSnapshot> nonGenesisSnapshots = Combinators.combine(
                Arbitraries.longs().between(1L, 1_000_000L),
                engineStates(),
                Arbitraries.integers().between(0, 8),
                Arbitraries.integers().between(0, 8),
                instantsWithNanos(),
                Arbitraries.longs().between(1L, 1_000_000L).list().ofSize(16)
        ).as((lastLogId, state, undoCount, redoCount, createdAt, rawIds) -> {
            List<Long> undo = new ArrayList<>(undoCount);
            for (int i = 0; i < undoCount; i++) {
                undo.add(Math.floorMod(rawIds.get(i) - 1L, lastLogId) + 1L);
            }
            List<Long> redo = new ArrayList<>(redoCount);
            for (int i = 0; i < redoCount; i++) {
                redo.add(Math.floorMod(rawIds.get(8 + i) - 1L, lastLogId) + 1L);
            }
            return NewSnapshot.of(lastLogId, state, undo, redo, createdAt);
        });
        return Arbitraries.frequencyOf(
                net.jqwik.api.Tuple.of(1, genesisSnapshots),
                net.jqwik.api.Tuple.of(9, nonGenesisSnapshots)
        );
    }

    @Provide
    Arbitrary<SnapshotTimelineCase> snapshotTimelines() {
        Arbitrary<List<Long>> distinctLogIds = Arbitraries.longs()
                .between(0L, 500L)
                .set()
                .ofMinSize(1)
                .ofMaxSize(8)
                .map(ArrayList::new);
        Arbitrary<List<EngineState>> states = engineStates().list().ofSize(8);
        Arbitrary<List<Instant>> timestamps = instantsWithNanos().list().ofSize(8);
        Arbitrary<List<Long>> queries = Arbitraries.longs().between(0L, 600L).list().ofMinSize(4).ofMaxSize(12);

        return Combinators.combine(distinctLogIds, states, timestamps, queries)
                .as((logIds, statePool, tsPool, queryIds) -> {
                    List<NewSnapshot> snaps = new ArrayList<>(logIds.size());
                    for (int i = 0; i < logIds.size(); i++) {
                        long lastLogId = logIds.get(i);
                        if (lastLogId == 0L) {
                            snaps.add(NewSnapshot.genesis(tsPool.get(i)));
                        } else {
                            List<Long> undo = List.of(Math.max(1L, lastLogId / 2), lastLogId);
                            List<Long> redo = lastLogId > 1 ? List.of(1L) : List.of();
                            snaps.add(NewSnapshot.of(lastLogId, statePool.get(i), undo, redo, tsPool.get(i)));
                        }
                    }
                    List<Long> allQueries = new ArrayList<>(queryIds);
                    allQueries.add(0L);
                    for (long id : logIds) {
                        if (id > 0) {
                            allQueries.add(id - 1);
                        }
                        allQueries.add(id);
                        allQueries.add(id + 1);
                    }
                    return new SnapshotTimelineCase(snaps, allQueries);
                });
    }

    @Provide
    Arbitrary<EngineState> engineStates() {
        return itemStates().list().ofMaxSize(6).map(items -> {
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
        Arbitrary<String> names = Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(20);
        Arbitrary<BigDecimal> amounts = Arbitraries.bigDecimals()
                .between(new BigDecimal("-999999.9999"), new BigDecimal("999999.9999"))
                .ofScale(4);
        Arbitrary<List<String>> tags = Arbitraries.strings().alpha().numeric().ofMaxLength(10).list().ofMaxSize(4);
        Arbitrary<Map<String, String>> attributes = Arbitraries.maps(
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(8),
                Arbitraries.strings().alpha().numeric().ofMaxLength(12)
        ).ofMaxSize(4);
        Arbitrary<Long> versions = Arbitraries.longs().between(0L, 100_000L);
        return Combinators.combine(ids, parentIds, names, amounts, tags, attributes, versions, instantsWithNanos())
                .as(ItemState::new);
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

    private static ItemState sampleItem(UUID id, String name, String amount, long version) {
        return new ItemState(
                id,
                null,
                name,
                new BigDecimal(amount),
                List.of("tag1"),
                Map.of("env", "test"),
                version,
                TRUNCATED
        );
    }

    private static ItemState reorderAttributes(ItemState item, boolean reverse) {
        List<Map.Entry<String, String>> entries = new ArrayList<>(item.attributes().entrySet());
        if (reverse) {
            Collections.reverse(entries);
        }
        Map<String, String> reordered = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : entries) {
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

    private static String gunzipWithJdk(byte[] compressed) throws Exception {
        try (GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static byte[] buildGzipWithOptionalHeaders(byte[] plainBytes, boolean validHeaderCrc16) {
        ByteArrayOutputStream header = new ByteArrayOutputStream();
        // Fixed 10-byte header with FHCRC (0x02) | FEXTRA (0x04) | FNAME (0x08) | FCOMMENT (0x10) = 0x1E
        header.writeBytes(new byte[]{0x1F, (byte) 0x8B, 0x08, 0x1E, 0, 0, 0, 0, 0, (byte) 0xFF});
        // FEXTRA: XLEN = 3, payload = {1, 2, 3}
        header.writeBytes(new byte[]{0x03, 0x00, 0x01, 0x02, 0x03});
        // FNAME: "state.json\0"
        header.writeBytes("state.json\0".getBytes(StandardCharsets.ISO_8859_1));
        // FCOMMENT: "wbs-3.6\0"
        header.writeBytes("wbs-3.6\0".getBytes(StandardCharsets.ISO_8859_1));

        byte[] headerPrefix = header.toByteArray();
        CRC32 headerCrc = new CRC32();
        headerCrc.update(headerPrefix);
        int crc16 = ((int) headerCrc.getValue()) & 0xFFFF;
        if (!validHeaderCrc16) {
            crc16 ^= 0xFFFF;
        }

        Deflater deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
        byte[] deflated;
        try {
            deflater.setInput(plainBytes);
            deflater.finish();
            ByteArrayOutputStream deflateOut = new ByteArrayOutputStream();
            byte[] buf = new byte[512];
            while (!deflater.finished()) {
                int count = deflater.deflate(buf);
                deflateOut.write(buf, 0, count);
            }
            deflated = deflateOut.toByteArray();
        } finally {
            deflater.end();
        }

        CRC32 bodyCrc = new CRC32();
        bodyCrc.update(plainBytes);
        int crc32 = (int) bodyCrc.getValue();
        int isize = plainBytes.length;

        ByteArrayOutputStream full = new ByteArrayOutputStream();
        full.writeBytes(headerPrefix);
        full.write(crc16 & 0xFF);
        full.write((crc16 >>> 8) & 0xFF);
        full.writeBytes(deflated);
        writeInt32LE(full, crc32);
        writeInt32LE(full, isize);
        return full.toByteArray();
    }

    private static void writeInt32LE(ByteArrayOutputStream out, int value) {
        out.write(value & 0xFF);
        out.write((value >>> 8) & 0xFF);
        out.write((value >>> 16) & 0xFF);
        out.write((value >>> 24) & 0xFF);
    }

    private record StoredSnapshotRow(
            long snapshotId,
            long lastLogId,
            int formatVersion,
            byte[] stateBlob,
            byte[] stateHash,
            String undoStack,
            String redoStack,
            Instant createdAtUtc,
            String calendarZoneId
    ) {
        StoredSnapshotRow withStateHash(byte[] newHash) {
            return new StoredSnapshotRow(
                    snapshotId, lastLogId, formatVersion, stateBlob,
                    newHash == null ? null : newHash.clone(),
                    undoStack, redoStack, createdAtUtc, calendarZoneId
            );
        }

        StoredSnapshotRow withStateBlob(byte[] newBlob) {
            return new StoredSnapshotRow(
                    snapshotId, lastLogId, formatVersion,
                    newBlob == null ? null : newBlob.clone(),
                    stateHash, undoStack, redoStack, createdAtUtc, calendarZoneId
            );
        }

        StoredSnapshotRow withStacks(String newUndo, String newRedo) {
            return new StoredSnapshotRow(
                    snapshotId, lastLogId, formatVersion, stateBlob, stateHash,
                    newUndo, newRedo, createdAtUtc, calendarZoneId
            );
        }
    }

    private static final class FakeConnectionHandle {
        private final Connection connection;
        private boolean committed;
        private boolean rolledBack;
        private boolean closed;

        private FakeConnectionHandle(Connection connection) {
            this.connection = connection;
        }

        Connection connection() {
            return connection;
        }

        boolean committed() {
            return committed;
        }

        boolean rolledBack() {
            return rolledBack;
        }

        boolean closed() {
            return closed;
        }
    }

    /**
     * Pure-Java in-memory JDBC fake simulating MySQL 8 {@code snapshots} storage,
     * {@code last_log_id UNIQUE} upsert semantics, descending {@code last_log_id}
     * index scan, and explicit UTC {@link Calendar} timestamp binding.
     */
    private static final class FakeSnapshotDatabase {

        private final NavigableMap<Long, StoredSnapshotRow> rowsByLastLogId = new TreeMap<>();
        private final List<String> executedSql = new ArrayList<>();
        private long nextAutoIncrement = 1L;
        private int openConnections = 0;
        private boolean suppressGeneratedKeysOnNextUpsert = false;

        DataSource dataSource() {
            return proxy(DataSource.class, (method, args) -> {
                if ("getConnection".equals(method.getName())) {
                    return openTrackedConnection().connection();
                }
                throw new UnsupportedOperationException("Unsupported DataSource method: " + method.getName());
            });
        }

        FakeConnectionHandle openTrackedConnection() {
            openConnections++;
            FakeConnectionHandle[] holder = new FakeConnectionHandle[1];
            Connection conn = proxy(Connection.class, (method, args) -> switch (method.getName()) {
                case "prepareStatement" -> createPreparedStatement((String) args[0]);
                case "commit" -> {
                    holder[0].committed = true;
                    yield null;
                }
                case "rollback" -> {
                    holder[0].rolledBack = true;
                    yield null;
                }
                case "close" -> {
                    if (!holder[0].closed) {
                        holder[0].closed = true;
                        openConnections--;
                    }
                    yield null;
                }
                case "isClosed" -> holder[0].closed;
                default -> throw new UnsupportedOperationException("Unsupported Connection method: " + method.getName());
            });
            holder[0] = new FakeConnectionHandle(conn);
            return holder[0];
        }

        StoredSnapshotRow rowByLastLogId(long lastLogId) {
            return Objects.requireNonNull(rowsByLastLogId.get(lastLogId), "Missing row for last_log_id " + lastLogId);
        }

        void replaceRow(StoredSnapshotRow row) {
            rowsByLastLogId.put(row.lastLogId(), row);
        }

        int rowCount() {
            return rowsByLastLogId.size();
        }

        int openConnectionCount() {
            return openConnections;
        }

        List<String> executedSql() {
            return List.copyOf(executedSql);
        }

        void suppressGeneratedKeysOnNextUpsert(boolean suppress) {
            this.suppressGeneratedKeysOnNextUpsert = suppress;
        }

        private PreparedStatement createPreparedStatement(String sql) {
            Map<Integer, Object> params = new HashMap<>();
            Map<Integer, String> calendarZones = new HashMap<>();
            long[] generatedId = new long[]{-1L};

            return proxy(PreparedStatement.class, (method, args) -> switch (method.getName()) {
                case "setLong", "setInt", "setString" -> {
                    params.put((Integer) args[0], args[1]);
                    yield null;
                }
                case "setBytes" -> {
                    byte[] bytes = (byte[]) args[1];
                    params.put((Integer) args[0], bytes == null ? null : bytes.clone());
                    yield null;
                }
                case "setTimestamp" -> {
                    int idx = (Integer) args[0];
                    Timestamp ts = (Timestamp) args[1];
                    Calendar cal = args.length >= 3 ? (Calendar) args[2] : null;
                    params.put(idx, ts.toInstant());
                    calendarZones.put(idx, cal == null ? "DEFAULT" : cal.getTimeZone().toZoneId().getId());
                    yield null;
                }
                case "executeUpdate" -> {
                    executedSql.add(sql);
                    if (!sql.startsWith("INSERT INTO snapshots")) {
                        throw new SQLException("Unexpected DML SQL: " + sql);
                    }
                    long lastLogId = (Long) params.get(1);
                    StoredSnapshotRow existing = rowsByLastLogId.get(lastLogId);
                    long snapshotId = existing != null ? existing.snapshotId() : nextAutoIncrement++;
                    StoredSnapshotRow stored = new StoredSnapshotRow(
                            snapshotId,
                            lastLogId,
                            (Integer) params.get(2),
                            (byte[]) params.get(3),
                            (byte[]) params.get(4),
                            (String) params.get(5),
                            (String) params.get(6),
                            ((Instant) params.get(7)).truncatedTo(ChronoUnit.MICROS),
                            calendarZones.get(7)
                    );
                    rowsByLastLogId.put(lastLogId, stored);
                    if (suppressGeneratedKeysOnNextUpsert) {
                        suppressGeneratedKeysOnNextUpsert = false;
                        generatedId[0] = -1L;
                    } else {
                        generatedId[0] = snapshotId;
                    }
                    yield existing == null ? 1 : 2;
                }
                case "getGeneratedKeys" -> singleLongResultSet(generatedId[0]);
                case "executeQuery" -> {
                    executedSql.add(sql);
                    if (sql.equals("SELECT snapshot_id FROM snapshots WHERE last_log_id = ?")) {
                        StoredSnapshotRow row = rowsByLastLogId.get((Long) params.get(1));
                        yield singleLongResultSet(row == null ? -1L : row.snapshotId());
                    }
                    if (sql.contains("WHERE last_log_id <= ? ORDER BY last_log_id DESC LIMIT 1")) {
                        long bound = (Long) params.get(1);
                        Map.Entry<Long, StoredSnapshotRow> floor = rowsByLastLogId.floorEntry(bound);
                        yield rowsResultSet(floor == null ? List.of() : List.of(floor.getValue()));
                    }
                    if (sql.contains("FROM snapshots WHERE last_log_id = ?")) {
                        StoredSnapshotRow row = rowsByLastLogId.get((Long) params.get(1));
                        yield rowsResultSet(row == null ? List.of() : List.of(row));
                    }
                    throw new SQLException("Unexpected query SQL: " + sql);
                }
                case "close" -> null;
                default -> throw new UnsupportedOperationException(
                        "Unsupported PreparedStatement method: " + method.getName()
                );
            });
        }

        private static ResultSet singleLongResultSet(long valueOrNegativeIfEmpty) {
            boolean[] consumed = new boolean[]{false};
            return proxy(ResultSet.class, (method, args) -> switch (method.getName()) {
                case "next" -> {
                    if (valueOrNegativeIfEmpty <= 0 || consumed[0]) {
                        yield false;
                    }
                    consumed[0] = true;
                    yield true;
                }
                case "getLong" -> valueOrNegativeIfEmpty;
                case "wasNull" -> false;
                case "close" -> null;
                default -> throw new UnsupportedOperationException("Unsupported key ResultSet method: " + method.getName());
            });
        }

        private static ResultSet rowsResultSet(List<StoredSnapshotRow> rows) {
            int[] index = new int[]{-1};
            boolean[] lastWasNull = new boolean[]{false};
            return proxy(ResultSet.class, (method, args) -> switch (method.getName()) {
                case "next" -> {
                    int next = index[0] + 1;
                    if (next >= rows.size()) {
                        yield false;
                    }
                    index[0] = next;
                    yield true;
                }
                case "getLong" -> {
                    StoredSnapshotRow row = rows.get(index[0]);
                    int col = (Integer) args[0];
                    lastWasNull[0] = false;
                    yield switch (col) {
                        case 1 -> row.snapshotId();
                        case 2 -> row.lastLogId();
                        default -> throw new SQLException("Unexpected getLong column: " + col);
                    };
                }
                case "getInt" -> {
                    StoredSnapshotRow row = rows.get(index[0]);
                    int col = (Integer) args[0];
                    if (col == 3) {
                        lastWasNull[0] = false;
                        yield row.formatVersion();
                    }
                    throw new SQLException("Unexpected getInt column: " + col);
                }
                case "getBytes" -> {
                    StoredSnapshotRow row = rows.get(index[0]);
                    int col = (Integer) args[0];
                    yield switch (col) {
                        case 4 -> {
                            lastWasNull[0] = row.stateBlob() == null;
                            yield row.stateBlob() == null ? null : row.stateBlob().clone();
                        }
                        case 5 -> {
                            lastWasNull[0] = row.stateHash() == null;
                            yield row.stateHash() == null ? null : row.stateHash().clone();
                        }
                        default -> throw new SQLException("Unexpected getBytes column: " + col);
                    };
                }
                case "getString" -> {
                    StoredSnapshotRow row = rows.get(index[0]);
                    int col = (Integer) args[0];
                    yield switch (col) {
                        case 6 -> {
                            lastWasNull[0] = row.undoStack() == null;
                            yield row.undoStack();
                        }
                        case 7 -> {
                            lastWasNull[0] = row.redoStack() == null;
                            yield row.redoStack();
                        }
                        default -> throw new SQLException("Unexpected getString column: " + col);
                    };
                }
                case "getTimestamp" -> {
                    StoredSnapshotRow row = rows.get(index[0]);
                    Calendar cal = args.length >= 2 ? (Calendar) args[1] : null;
                    assertNotEquals(null, cal, "Expected explicit UTC Calendar on getTimestamp");
                    assertEquals(ZoneOffset.UTC, cal.getTimeZone().toZoneId().normalized());
                    if (row.createdAtUtc() == null) {
                        lastWasNull[0] = true;
                        yield null;
                    }
                    lastWasNull[0] = false;
                    yield Timestamp.from(row.createdAtUtc());
                }
                case "wasNull" -> lastWasNull[0];
                case "close" -> null;
                default -> throw new UnsupportedOperationException("Unsupported ResultSet method: " + method.getName());
            });
        }
    }

    private interface ProxyHandler {
        Object invoke(Method method, Object[] args) throws Throwable;
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> iface, ProxyHandler handler) {
        return (T) Proxy.newProxyInstance(
                iface.getClassLoader(),
                new Class<?>[]{iface},
                (proxyInstance, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "toString" -> iface.getSimpleName() + "Proxy";
                            case "hashCode" -> System.identityHashCode(proxyInstance);
                            case "equals" -> proxyInstance == args[0];
                            default -> method.invoke(handler, args);
                        };
                    }
                    return handler.invoke(method, args == null ? new Object[0] : args);
                }
        );
    }
}
