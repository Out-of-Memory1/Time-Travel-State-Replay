package com.timetravel.replay.persistence.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.EventTypeRegistry;
import com.timetravel.replay.domain.events.EventUpcaster;
import com.timetravel.replay.domain.events.EventUpcasterChain;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntToLongFunction;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused offline JUnit 5 unit tests and jqwik property tests (1,000 tries each)
 * for WBS 3.5 ({@link AuditLogDao}, {@link AuditLogEntry}, {@link NewAuditLogEntry},
 * and {@link EntryKind}).
 */
class AuditLogDaoTest {

    private static final ObjectMapper MAPPER = CanonicalObjectMapper.get();
    private static final UUID CMD_1 = UUID.fromString("01937f5e-1111-7000-8000-000000000001");
    private static final UUID CMD_2 = UUID.fromString("01937f5e-2222-7000-8000-000000000002");
    private static final UUID CMD_3 = UUID.fromString("01937f5e-3333-7000-8000-000000000003");
    private static final UUID EVENT_1 = UUID.fromString("01937f5e-aaaa-7000-8000-000000000001");
    private static final UUID EVENT_2 = UUID.fromString("01937f5e-aaaa-7000-8000-000000000002");
    private static final UUID TARGET_1 = UUID.fromString("01937f5e-bbbb-7000-8000-000000000001");
    private static final Instant WITH_NANOS = Instant.parse("2026-12-27T11:22:33.123456789Z");
    private static final Instant TRUNCATED = Instant.parse("2026-12-27T11:22:33.123456Z");

    @Test
    void entryModelsValidateInvariantsDefensivelyCopyHashesAndTruncateTimestamps() {
        assertEquals(EntryKind.DO, EntryKind.fromDatabaseValue("DO"));
        assertEquals(EntryKind.UNDO, EntryKind.fromDatabaseValue("UNDO"));
        assertEquals(EntryKind.REDO, EntryKind.fromDatabaseValue("REDO"));
        assertFalse(EntryKind.DO.requiresRefLogId());
        assertTrue(EntryKind.UNDO.requiresRefLogId());
        assertTrue(EntryKind.REDO.requiresRefLogId());

        assertThrows(IllegalArgumentException.class, () -> EntryKind.fromDatabaseValue(null));
        assertThrows(IllegalArgumentException.class, () -> EntryKind.fromDatabaseValue("  "));
        assertThrows(IllegalArgumentException.class, () -> EntryKind.fromDatabaseValue("do"));

        ItemState item = sampleItem(TARGET_1, "Widget", "49.95", 0L);
        ItemCreated created = new ItemCreated(EVENT_1, TARGET_1, "alice", WITH_NANOS, 1, item);

        byte[] prev = filledBytes(32, (byte) 0x11);
        byte[] row = filledBytes(32, (byte) 0x22);
        NewAuditLogEntry doEntry = NewAuditLogEntry.ofDo(CMD_1, created, WITH_NANOS).withHashes(prev, row);

        // Mutating caller arrays must not affect entry.
        prev[0] = (byte) 0xFF;
        row[0] = (byte) 0xFF;
        assertEquals((byte) 0x11, doEntry.prevHash()[0]);
        assertEquals((byte) 0x22, doEntry.rowHash()[0]);

        // Mutating returned arrays must not affect entry.
        doEntry.prevHash()[1] = (byte) 0xEE;
        doEntry.rowHash()[1] = (byte) 0xEE;
        assertEquals((byte) 0x11, doEntry.prevHash()[1]);
        assertEquals((byte) 0x22, doEntry.rowHash()[1]);
        assertEquals(TRUNCATED, doEntry.createdAt());

        NewAuditLogEntry equalDoEntry = NewAuditLogEntry.ofDo(CMD_1, created, TRUNCATED)
                .withHashes(filledBytes(32, (byte) 0x11), filledBytes(32, (byte) 0x22));
        assertEquals(doEntry, equalDoEntry);
        assertEquals(doEntry.hashCode(), equalDoEntry.hashCode());
        assertTrue(doEntry.toString().contains("11111111"));

        // refLogId rules for DO vs UNDO/REDO.
        assertThrows(IllegalArgumentException.class, () ->
                new NewAuditLogEntry(CMD_1, EntryKind.DO, 1L, created, TRUNCATED, null, null));
        assertThrows(IllegalArgumentException.class, () ->
                new NewAuditLogEntry(CMD_1, EntryKind.UNDO, null, created.inverse(), TRUNCATED, null, null));
        assertThrows(IllegalArgumentException.class, () ->
                NewAuditLogEntry.ofUndo(CMD_1, 0L, created.inverse()));
        assertThrows(IllegalArgumentException.class, () ->
                NewAuditLogEntry.ofRedo(CMD_1, -5L, created));

        // Hash length, SMALLINT payloadVersion, and VARCHAR(64) actorId bounds.
        assertThrows(IllegalArgumentException.class, () -> doEntry.withHashes(new byte[31], null));
        assertThrows(IllegalArgumentException.class, () -> doEntry.withHashes(null, new byte[33]));

        ItemCreated oversizedVersion = new ItemCreated(EVENT_1, TARGET_1, "alice", TRUNCATED, 40_000, item);
        assertThrows(IllegalArgumentException.class, () -> NewAuditLogEntry.ofDo(CMD_1, oversizedVersion));

        ItemCreated oversizedActor = new ItemCreated(EVENT_1, TARGET_1, "a".repeat(65), TRUNCATED, 1, item);
        assertThrows(IllegalArgumentException.class, () -> NewAuditLogEntry.ofDo(CMD_1, oversizedActor));

        // Persisted AuditLogEntry validation and FQCN rejection.
        String payload = assertDoesNotThrowJson(created);
        AuditLogEntry persisted = new AuditLogEntry(
                1L,
                CMD_1,
                EntryKind.DO,
                null,
                EventTypeRegistry.ITEM_CREATED,
                1,
                TARGET_1,
                "alice",
                payload,
                WITH_NANOS,
                filledBytes(32, (byte) 0xAA),
                filledBytes(32, (byte) 0xBB),
                created
        );
        assertEquals(TRUNCATED, persisted.createdAt());
        persisted.prevHash()[0] = 0;
        assertEquals((byte) 0xAA, persisted.prevHash()[0]);

        assertThrows(IllegalArgumentException.class, () -> new AuditLogEntry(
                0L, CMD_1, EntryKind.DO, null, "item.created", 1, TARGET_1, "alice", payload, TRUNCATED, null, null, created
        ));
        assertThrows(IllegalArgumentException.class, () -> new AuditLogEntry(
                1L, CMD_1, EntryKind.DO, null, ItemCreated.class.getName(), 1, TARGET_1, "alice", payload, TRUNCATED, null, null, created
        ));
        assertThrows(IllegalArgumentException.class, () -> new AuditLogEntry(
                1L, CMD_1, EntryKind.DO, null, " item.created", 1, TARGET_1, "alice", payload, TRUNCATED, null, null, created
        ));
    }

    @Test
    void appendStoresCanonicalLongtextUtcMicrosBinary16AndLogicalEventNamesWithoutCommittingOrClosing()
            throws Exception {
        FakeAuditLogDatabase db = new FakeAuditLogDatabase();
        AuditLogDao dao = new AuditLogDao(db.dataSource());

        Map<String, String> attrs = new LinkedHashMap<>();
        attrs.put("zeta", "last");
        attrs.put("alpha", "first");
        ItemState v1State = new ItemState(
                TARGET_1,
                null,
                "Alpha",
                new BigDecimal("19.9500"),
                List.of("t2", "t1"),
                attrs,
                0L,
                TRUNCATED
        );
        ItemState v2State = new ItemState(
                TARGET_1,
                null,
                "Alpha-Renamed",
                new BigDecimal("25.0000"),
                List.of("t2", "t1"),
                attrs,
                1L,
                TRUNCATED
        );

        ItemCreated createEvent = new ItemCreated(EVENT_1, TARGET_1, "alice", WITH_NANOS, 1, v1State);
        ItemDeleted undoDeleteEvent = createEvent.inverse();
        ItemUpdated redoUpdateEvent = new ItemUpdated(EVENT_2, TARGET_1, "bob", WITH_NANOS, 1, v1State, v2State);

        byte[] prevHash = filledBytes(32, (byte) 0x33);
        byte[] rowHash = filledBytes(32, (byte) 0x44);

        TimeZone originalTz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("GMT+08:00"));
        try {
            FakeConnectionHandle txConn = db.openTrackedConnection();
            long id1 = dao.append(txConn.connection(), NewAuditLogEntry.ofDo(CMD_1, createEvent, WITH_NANOS));
            long id2 = dao.append(txConn.connection(), NewAuditLogEntry.ofUndo(CMD_2, id1, undoDeleteEvent, WITH_NANOS));
            long id3 = dao.append(
                    txConn.connection(),
                    NewAuditLogEntry.ofRedo(CMD_3, id2, redoUpdateEvent, WITH_NANOS).withHashes(prevHash, rowHash)
            );

            assertEquals(1L, id1);
            assertEquals(2L, id2);
            assertEquals(3L, id3);

            // Caller owns transaction lifecycle: append must never commit, roll back, or close conn.
            assertFalse(txConn.committed());
            assertFalse(txConn.rolledBack());
            assertFalse(txConn.closed());
        } finally {
            TimeZone.setDefault(originalTz);
        }

        // Verify raw stored column formats and least-privilege SQL discipline (INSERT/SELECT only).
        assertTrue(db.executedSql().stream().noneMatch(sql ->
                sql.contains("UPDATE") || sql.contains("DELETE")),
                "AuditLogDao must never execute UPDATE or DELETE statements");

        StoredRow row1 = db.rowById(1L);
        assertArrayEquals(AuditLogDao.uuidToBytes(CMD_1), row1.commandId());
        assertEquals(16, row1.commandId().length);
        assertArrayEquals(AuditLogDao.uuidToBytes(TARGET_1), row1.targetId());
        assertEquals(16, row1.targetId().length);
        assertEquals("DO", row1.entryKind());
        assertNull(row1.refLogId());
        assertEquals("item.created", row1.eventType());
        assertNotEquals(ItemCreated.class.getName(), row1.eventType());
        assertEquals(MAPPER.writeValueAsString(createEvent), row1.payload());
        assertEquals(TRUNCATED, row1.createdAtUtc());
        assertEquals("UTC", row1.calendarZoneId());
        assertNull(row1.prevHash());
        assertNull(row1.rowHash());

        StoredRow row2 = db.rowById(2L);
        assertEquals("UNDO", row2.entryKind());
        assertEquals(1L, row2.refLogId());
        assertEquals("item.deleted", row2.eventType());
        assertEquals(MAPPER.writeValueAsString(undoDeleteEvent), row2.payload());

        StoredRow row3 = db.rowById(3L);
        assertEquals("REDO", row3.entryKind());
        assertEquals(2L, row3.refLogId());
        assertEquals("item.updated", row3.eventType());
        assertEquals(MAPPER.writeValueAsString(redoUpdateEvent), row3.payload());
        assertArrayEquals(prevHash, row3.prevHash());
        assertArrayEquals(rowHash, row3.rowHash());
    }

    @Test
    void appendHandlesDuplicateCommandIdIdempotentlyAndRethrowsUnrelatedErrors() throws Exception {
        FakeAuditLogDatabase db = new FakeAuditLogDatabase();
        AuditLogDao dao = new AuditLogDao(db.dataSource());

        ItemState item = sampleItem(TARGET_1, "Widget", "10.00", 0L);
        ItemCreated event = new ItemCreated(EVENT_1, TARGET_1, "alice", TRUNCATED, 1, item);
        NewAuditLogEntry first = NewAuditLogEntry.ofDo(CMD_1, event);

        FakeConnectionHandle conn = db.openTrackedConnection();
        long originalLogId = dao.append(conn.connection(), first);
        assertEquals(1L, originalLogId);

        // Retry with duplicate command_id (even with a different event payload) returns original log_id
        // and inserts nothing new.
        ItemState retryItem = sampleItem(TARGET_1, "Widget-Retry", "99.00", 0L);
        ItemCreated retryEvent = new ItemCreated(EVENT_2, TARGET_1, "alice", TRUNCATED.plusSeconds(5), 1, retryItem);
        long duplicateLogId = dao.append(conn.connection(), NewAuditLogEntry.ofDo(CMD_1, retryEvent));

        assertEquals(originalLogId, duplicateLogId);
        assertEquals(1, db.rowCount());
        assertEquals("Widget", ((ItemCreated) dao.findById(originalLogId).orElseThrow().event()).item().name());

        // Simulate REPEATABLE READ MVCC snapshot miss on plain SELECT resolved by FOR SHARE fallback.
        db.hideNextPlainCommandIdLookup(true);
        long mvccFallbackLogId = dao.append(conn.connection(), first);
        assertEquals(originalLogId, mvccFallbackLogId);
        assertEquals(1, db.rowCount());

        // Simulate an integrity violation (23000) where command_id is NOT in audit_log -> must rethrow.
        db.failNextInsertWith(new SQLIntegrityConstraintViolationException("Unrelated constraint", "23000", 1048));
        SQLException integrityEx = assertThrows(
                SQLException.class,
                () -> dao.append(conn.connection(), NewAuditLogEntry.ofDo(CMD_2, event))
        );
        assertEquals(1048, integrityEx.getErrorCode());

        // Simulate a non-integrity SQLException (lock wait timeout 1205) -> must propagate immediately.
        db.failNextInsertWith(new SQLException("Lock wait timeout exceeded", "40001", 1205));
        SQLException lockEx = assertThrows(
                SQLException.class,
                () -> dao.append(conn.connection(), NewAuditLogEntry.ofDo(CMD_2, event))
        );
        assertEquals(1205, lockEx.getErrorCode());

        // Future payloadVersion exceeding upcasterChain.currentVersionOf(...) fails before writing.
        ItemCreated futureVersionEvent = new ItemCreated(EVENT_1, TARGET_1, "alice", TRUNCATED, 2, item);
        assertThrows(
                IllegalArgumentException.class,
                () -> dao.append(conn.connection(), NewAuditLogEntry.ofDo(CMD_2, futureVersionEvent))
        );
        assertEquals(1, db.rowCount());

        // Unregistered Event subclass in a partial registry fails loudly with IllegalArgumentException.
        EventTypeRegistry partialRegistry = EventTypeRegistry.builder()
                .register(EventTypeRegistry.ITEM_CREATED, ItemCreated.class)
                .build();
        AuditLogDao partialDao = new AuditLogDao(db.dataSource(), EventUpcasterChain.builder(partialRegistry).build());
        ItemDeleted unregistered = event.inverse();
        assertThrows(
                IllegalArgumentException.class,
                () -> partialDao.append(conn.connection(), NewAuditLogEntry.ofUndo(CMD_3, 1L, unregistered))
        );
    }

    @Test
    void findByIdAndFindByCommandIdReturnSingleRowOptionalAndApplyUpcasterChain() throws Exception {
        FakeAuditLogDatabase db = new FakeAuditLogDatabase();

        // Seed a hand-written legacy v1 payload using old field names ("title" -> "name", "price" -> "amount").
        String legacyV1Json = "{"
                + "\"actorId\":\"alice\","
                + "\"eventId\":\"" + EVENT_1 + "\","
                + "\"item\":{"
                + "\"attributes\":{\"env\":\"prod\"},"
                + "\"id\":\"" + TARGET_1 + "\","
                + "\"legacyNote\":\"dropped-in-v2\","
                + "\"parentId\":null,"
                + "\"price\":123.4500,"
                + "\"tags\":[\"core\"],"
                + "\"title\":\"LegacyWidget\","
                + "\"updatedAt\":\"2026-12-27T11:22:33.123456Z\","
                + "\"version\":0"
                + "},"
                + "\"occurredAt\":\"2026-12-27T11:22:33.123456Z\","
                + "\"payloadVersion\":1,"
                + "\"targetId\":\"" + TARGET_1 + "\""
                + "}";
        db.seedRawRow(
                1L,
                AuditLogDao.uuidToBytes(CMD_1),
                "DO",
                null,
                EventTypeRegistry.ITEM_CREATED,
                1,
                AuditLogDao.uuidToBytes(TARGET_1),
                "alice",
                legacyV1Json,
                TRUNCATED,
                null,
                null
        );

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
            public int toVersion() {
                return 2;
            }

            @Override
            public ObjectNode upcast(ObjectNode payload) {
                ObjectNode itemNode = (ObjectNode) payload.get("item");
                itemNode.set("name", itemNode.remove("title"));
                itemNode.set("amount", itemNode.remove("price"));
                itemNode.remove("legacyNote");
                return payload;
            }
        };

        EventUpcasterChain chain = EventUpcasterChain.builder()
                .currentVersion(EventTypeRegistry.ITEM_CREATED, 2)
                .register(v1ToV2)
                .build();

        AuditLogDao dao = new AuditLogDao(db.dataSource(), chain);

        Optional<AuditLogEntry> foundById = dao.findById(1L);
        assertTrue(foundById.isPresent());
        AuditLogEntry entry = foundById.get();
        assertEquals(1L, entry.logId());
        assertEquals(1, entry.payloadVersion(), "Stored payload_version column must remain 1");
        assertEquals(legacyV1Json, entry.payload(), "Stored LONGTEXT payload must remain untouched");
        assertEquals(2, entry.event().payloadVersion(), "Deserialized Event must be upcasted to v2");
        ItemCreated upcasted = (ItemCreated) entry.event();
        assertEquals("LegacyWidget", upcasted.item().name());
        assertEquals(new BigDecimal("123.4500"), upcasted.item().amount());

        // Caller-connection overload leaves caller connection open.
        FakeConnectionHandle callerConn = db.openTrackedConnection();
        assertEquals(Optional.of(entry), dao.findByCommandId(callerConn.connection(), CMD_1));
        assertFalse(callerConn.closed());
        assertEquals(Optional.empty(), dao.findById(callerConn.connection(), 999L));
        assertEquals(Optional.empty(), dao.findByCommandId(CMD_2));

        // Argument validation.
        assertThrows(IllegalArgumentException.class, () -> dao.findById(0L));
        assertThrows(IllegalArgumentException.class, () -> dao.findById(-1L));
        assertThrows(NullPointerException.class, () -> dao.findById(null, 1L));
        assertThrows(NullPointerException.class, () -> dao.findByCommandId(null));
        assertThrows(NullPointerException.class, () -> dao.findByCommandId(null, CMD_1));
    }

    @Test
    void readAfterStreamsInStrictLogIdOrderWithCursorFetchAndBoundedLazyConsumption() throws Exception {
        FakeAuditLogDatabase db = new FakeAuditLogDatabase();
        AuditLogDao dao = new AuditLogDao(db.dataSource(), EventUpcasterChain.defaultChain(), 256);
        assertEquals(256, dao.cursorFetchSize());
        assertSame(EventTypeRegistry.defaultRegistry(), dao.eventTypeRegistry());

        FakeConnectionHandle appendConn = db.openTrackedConnection();
        for (int i = 1; i <= 10; i++) {
            UUID itemId = new UUID(0x01937f5e00007000L, i);
            UUID cmdId = new UUID(0x01937f5e11117000L, i);
            UUID evId = new UUID(0x01937f5e22227000L, i);
            ItemState item = sampleItem(itemId, "Item-" + i, i + ".00", 0L);
            ItemCreated ev = new ItemCreated(evId, itemId, "actor-" + i, TRUNCATED.plusSeconds(i), 1, item);
            assertEquals((long) i, dao.append(appendConn.connection(), NewAuditLogEntry.ofDo(cmdId, ev)));
        }
        appendConn.connection().close();

        try (Stream<AuditLogEntry> all = dao.readAfter(0L)) {
            List<Long> ids = all.map(AuditLogEntry::logId).toList();
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L), ids);
        }
        assertEquals(ResultSet.TYPE_FORWARD_ONLY, db.lastPreparedResultSetType());
        assertEquals(ResultSet.CONCUR_READ_ONLY, db.lastPreparedResultSetConcurrency());
        assertEquals(256, db.lastFetchSize());
        assertEquals(0, db.openConnectionCount(), "Pooled connection must close when stream finishes");

        try (Stream<AuditLogEntry> tail = dao.readAfter(7L)) {
            assertEquals(List.of(8L, 9L, 10L), tail.map(AuditLogEntry::logId).toList());
        }
        try (Stream<AuditLogEntry> empty = dao.readAfter(10L)) {
            assertEquals(List.of(), empty.toList());
        }

        // Verify lazy, bounded-memory cursor streaming over 50,000 on-demand rows:
        // rows are synthesized one at a time on rs.next(), never materialized in a collection.
        int totalVirtualRows = 50_000;
        AtomicInteger cursorAdvances = new AtomicInteger();
        AtomicBoolean rsClosed = new AtomicBoolean();
        AtomicBoolean psClosed = new AtomicBoolean();
        AtomicBoolean connClosed = new AtomicBoolean();

        DataSource lazyCursorDs = virtualCursorDataSource(
                totalVirtualRows,
                cursorAdvances,
                rsClosed,
                psClosed,
                connClosed,
                rowNumber -> rowNumber
        );
        AuditLogDao lazyDao = new AuditLogDao(lazyCursorDs);
        assertEquals(AuditLogDao.DEFAULT_CURSOR_FETCH_SIZE, lazyDao.cursorFetchSize());

        // Partial stream consumption (limit 5) advances cursor only 5 times and closes all JDBC handles.
        try (Stream<AuditLogEntry> partial = lazyDao.readAfter(0L)) {
            List<Long> firstFive = partial.limit(5).map(AuditLogEntry::logId).toList();
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), firstFive);
            assertEquals(5, cursorAdvances.get(), "Cursor must stream lazily one row at a time");
        }
        assertTrue(rsClosed.get(), "ResultSet must be closed on early Stream.close()");
        assertTrue(psClosed.get(), "PreparedStatement must be closed on early Stream.close()");
        assertTrue(connClosed.get(), "Borrowed Connection must be closed on early Stream.close()");

        // Full 50,000-row stream consumption processes every row sequentially with O(1) retention.
        cursorAdvances.set(0);
        rsClosed.set(false);
        psClosed.set(false);
        connClosed.set(false);
        long count = 0;
        long previousId = 0;
        try (Stream<AuditLogEntry> full = lazyDao.readAfter(0L)) {
            Iterator<AuditLogEntry> it = full.iterator();
            while (it.hasNext()) {
                AuditLogEntry next = it.next();
                assertTrue(next.logId() > previousId);
                previousId = next.logId();
                count++;
            }
        }
        assertEquals(totalVirtualRows, count);
        assertEquals(totalVirtualRows, previousId);
        assertTrue(rsClosed.get() && psClosed.get() && connClosed.get());

        // Caller-connection overload closes ResultSet & PreparedStatement while leaving caller conn open.
        FakeConnectionHandle callerConn = db.openTrackedConnection();
        try (Stream<AuditLogEntry> streamOnCallerConn = dao.readAfter(callerConn.connection(), 5L)) {
            assertEquals(List.of(6L, 7L), streamOnCallerConn.limit(2).map(AuditLogEntry::logId).toList());
        }
        assertFalse(callerConn.closed(), "Caller-managed connection must remain open after Stream.close()");

        // Connection leak guard when executeQuery fails during readAfter(long).
        db.failNextQueryWith(new SQLException("Simulated cursor open failure"));
        assertThrows(SQLException.class, () -> dao.readAfter(0L));
        assertEquals(1, db.openConnectionCount(), "Only callerConn should remain open; failed readAfter must close its connection");

        // Defensive monotonic log_id guard if a broken ResultSet returned out-of-order rows.
        AtomicBoolean badConnClosed = new AtomicBoolean();
        DataSource outOfOrderDs = virtualCursorDataSource(
                3,
                new AtomicInteger(),
                new AtomicBoolean(),
                new AtomicBoolean(),
                badConnClosed,
                rowNumber -> rowNumber == 2 ? 1L : (long) rowNumber
        );
        AuditLogDao guardedDao = new AuditLogDao(outOfOrderDs);
        try (Stream<AuditLogEntry> corruptedStream = guardedDao.readAfter(0L)) {
            assertThrows(IllegalStateException.class, corruptedStream::toList);
        }
        assertTrue(badConnClosed.get(), "Resources must close when monotonic ordering check trips");

        // Constructor & argument validation.
        assertThrows(NullPointerException.class, () -> new AuditLogDao(null));
        assertThrows(NullPointerException.class, () -> new AuditLogDao(db.dataSource(), null));
        assertThrows(IllegalArgumentException.class, () -> new AuditLogDao(db.dataSource(), EventUpcasterChain.defaultChain(), 0));
        assertThrows(IllegalArgumentException.class, () -> dao.readAfter(-1L));
        assertThrows(NullPointerException.class, () -> dao.readAfter(null, 0L));
    }

    @Test
    void auditPersistenceTypesDeclareNoPublicGetterOrIsMethods() {
        for (Class<?> type : List.of(
                EntryKind.class,
                NewAuditLogEntry.class,
                AuditLogEntry.class,
                AuditLogDao.class
        )) {
            List<String> offending = Arrays.stream(type.getDeclaredMethods())
                    .filter(m -> Modifier.isPublic(m.getModifiers()))
                    .map(Method::getName)
                    .filter(name -> name.startsWith("get") || name.startsWith("is"))
                    .toList();
            assertEquals(List.of(), offending, type.getSimpleName() + " must not declare public get*/is* methods");
        }
    }

    @Property(tries = 1000)
    void uuidBinary16RoundTripIsLosslessAndPreservesUnsignedBigEndianOrder(
            @ForAll("uuids") UUID first,
            @ForAll("uuids") UUID second
    ) {
        byte[] firstBytes = AuditLogDao.uuidToBytes(first);
        byte[] secondBytes = AuditLogDao.uuidToBytes(second);

        assertEquals(AuditLogDao.UUID_BINARY_LENGTH, firstBytes.length);
        assertEquals(first, AuditLogDao.bytesToUuid(firstBytes));
        assertEquals(second, AuditLogDao.bytesToUuid(secondBytes));

        int unsignedByteComparison = Arrays.compareUnsigned(firstBytes, secondBytes);
        int unsignedBitComparison = Long.compareUnsigned(
                first.getMostSignificantBits(),
                second.getMostSignificantBits()
        );
        if (unsignedBitComparison == 0) {
            unsignedBitComparison = Long.compareUnsigned(
                    first.getLeastSignificantBits(),
                    second.getLeastSignificantBits()
            );
        }
        assertEquals(Integer.signum(unsignedBitComparison), Integer.signum(unsignedByteComparison));
    }

    @Property(tries = 1000)
    void appendAndLookupRoundTripPreservesCanonicalJsonTimestampsAndEvents(
            @ForAll("newAuditLogEntries") NewAuditLogEntry newEntry
    ) throws Exception {
        FakeAuditLogDatabase db = new FakeAuditLogDatabase();
        String expectedType = EventTypeRegistry.defaultRegistry().logicalNameOf(newEntry.event());
        EventUpcasterChain chain = chainSupportingVersion(expectedType, newEntry.event().payloadVersion());
        AuditLogDao dao = new AuditLogDao(db.dataSource(), chain);
        FakeConnectionHandle conn = db.openTrackedConnection();

        long logId = dao.append(conn.connection(), newEntry);
        assertEquals(1L, logId);

        AuditLogEntry loaded = dao.findById(logId).orElseThrow();
        assertEquals(loaded, dao.findByCommandId(newEntry.commandId()).orElseThrow());

        String expectedPayload = MAPPER.writeValueAsString(newEntry.event());

        assertEquals(logId, loaded.logId());
        assertEquals(newEntry.commandId(), loaded.commandId());
        assertEquals(newEntry.entryKind(), loaded.entryKind());
        assertEquals(newEntry.refLogId(), loaded.refLogId());
        assertEquals(expectedType, loaded.eventType());
        assertFalse(loaded.eventType().contains("com.timetravel"), "event_type must never contain package/FQCN");
        assertEquals(newEntry.event().payloadVersion(), loaded.payloadVersion());
        assertEquals(newEntry.event().targetId(), loaded.targetId());
        assertEquals(newEntry.event().actorId(), loaded.actorId());
        assertEquals(expectedPayload, loaded.payload());
        assertEquals(newEntry.createdAt(), loaded.createdAt());
        assertArrayEquals(newEntry.prevHash(), loaded.prevHash());
        assertArrayEquals(newEntry.rowHash(), loaded.rowHash());
        assertEquals(newEntry.event(), loaded.event());
    }

    @Property(tries = 1000)
    void randomSequencesWithDuplicateCommandIdsStayIdempotentAndStreamInStrictLogIdOrder(
            @ForAll("entryBatchesWithDuplicates") List<NewAuditLogEntry> batch
    ) throws Exception {
        FakeAuditLogDatabase db = new FakeAuditLogDatabase();
        AuditLogDao dao = new AuditLogDao(db.dataSource(), chainSupportingAllTypesAtVersion(8));
        FakeConnectionHandle conn = db.openTrackedConnection();

        Map<UUID, Long> firstSeenLogIdByCommand = new LinkedHashMap<>();
        for (NewAuditLogEntry candidate : batch) {
            long returnedId = dao.append(conn.connection(), candidate);
            Long expectedExisting = firstSeenLogIdByCommand.putIfAbsent(candidate.commandId(), returnedId);
            if (expectedExisting != null) {
                assertEquals(expectedExisting, returnedId, "Duplicate command_id must return original log_id");
            }
        }

        assertEquals(firstSeenLogIdByCommand.size(), db.rowCount());

        List<AuditLogEntry> streamed;
        try (Stream<AuditLogEntry> stream = dao.readAfter(0L)) {
            streamed = stream.toList();
        }

        assertEquals(firstSeenLogIdByCommand.size(), streamed.size());
        long expectedLogId = 1L;
        for (AuditLogEntry entry : streamed) {
            assertEquals(expectedLogId, entry.logId());
            assertEquals(expectedLogId, firstSeenLogIdByCommand.get(entry.commandId()));
            expectedLogId++;
        }

        if (!streamed.isEmpty()) {
            long pivot = streamed.size() / 2;
            try (Stream<AuditLogEntry> suffix = dao.readAfter(pivot)) {
                List<AuditLogEntry> suffixList = suffix.toList();
                assertEquals(streamed.subList((int) pivot, streamed.size()), suffixList);
            }
        }
    }

    @Property(tries = 1000)
    void auditEntriesRemainImmutableUnderByteArrayMutationsAndPreserveValueEquality(
            @ForAll("newAuditLogEntries") NewAuditLogEntry template,
            @ForAll("sha256Digests") byte[] prevHash,
            @ForAll("sha256Digests") byte[] rowHash
    ) {
        byte[] prevCopy = prevHash.clone();
        byte[] rowCopy = rowHash.clone();

        NewAuditLogEntry writeEntry = template.withHashes(prevCopy, rowCopy);
        String payload = assertDoesNotThrowJson(template.event());
        String logicalType = EventTypeRegistry.defaultRegistry().logicalNameOf(template.event());
        AuditLogEntry readEntry = new AuditLogEntry(
                42L,
                template.commandId(),
                template.entryKind(),
                template.refLogId(),
                logicalType,
                template.event().payloadVersion(),
                template.event().targetId(),
                template.event().actorId(),
                payload,
                template.createdAt(),
                prevCopy,
                rowCopy,
                template.event()
        );

        Arrays.fill(prevCopy, (byte) 0x00);
        Arrays.fill(rowCopy, (byte) 0xFF);
        Arrays.fill(writeEntry.prevHash(), (byte) 0x7F);
        Arrays.fill(readEntry.rowHash(), (byte) 0x7F);

        assertArrayEquals(prevHash, writeEntry.prevHash());
        assertArrayEquals(rowHash, writeEntry.rowHash());
        assertArrayEquals(prevHash, readEntry.prevHash());
        assertArrayEquals(rowHash, readEntry.rowHash());

        AuditLogEntry duplicateReadEntry = new AuditLogEntry(
                42L,
                template.commandId(),
                template.entryKind(),
                template.refLogId(),
                logicalType,
                template.event().payloadVersion(),
                template.event().targetId(),
                template.event().actorId(),
                payload,
                template.createdAt(),
                prevHash.clone(),
                rowHash.clone(),
                template.event()
        );
        assertEquals(readEntry, duplicateReadEntry);
        assertEquals(readEntry.hashCode(), duplicateReadEntry.hashCode());
    }

    @Provide
    Arbitrary<NewAuditLogEntry> newAuditLogEntries() {
        Arbitrary<EntryKind> kinds = Arbitraries.of(EntryKind.values());
        Arbitrary<Long> refLogIds = Arbitraries.longs().between(1L, 1_000_000L);
        Arbitrary<byte[]> optionalHashes = Arbitraries.oneOf(Arbitraries.just(null), sha256Digests());
        return Combinators.combine(
                uuids(),
                kinds,
                refLogIds,
                domainEvents(),
                instantsWithNanos(),
                optionalHashes,
                optionalHashes
        ).as((cmdId, kind, refId, event, createdAt, prevHash, rowHash) ->
                new NewAuditLogEntry(
                        cmdId,
                        kind,
                        kind.requiresRefLogId() ? refId : null,
                        event,
                        createdAt,
                        prevHash,
                        rowHash
                )
        );
    }

    @Provide
    Arbitrary<List<NewAuditLogEntry>> entryBatchesWithDuplicates() {
        Arbitrary<List<UUID>> commandPool = uuids().list().ofMinSize(1).ofMaxSize(6);
        Arbitrary<List<NewAuditLogEntry>> rawEntries = newAuditLogEntries().list().ofMinSize(1).ofMaxSize(15);
        return Combinators.combine(commandPool, rawEntries).as((pool, entries) -> {
            List<NewAuditLogEntry> result = new ArrayList<>(entries.size());
            for (int i = 0; i < entries.size(); i++) {
                NewAuditLogEntry e = entries.get(i);
                UUID chosenCommandId = pool.get(i % pool.size());
                result.add(new NewAuditLogEntry(
                        chosenCommandId,
                        e.entryKind(),
                        e.refLogId(),
                        e.event(),
                        e.createdAt(),
                        e.prevHash(),
                        e.rowHash()
                ));
            }
            return result;
        });
    }

    @Provide
    Arbitrary<Event> domainEvents() {
        Arbitrary<Event> created = Combinators.combine(
                uuids(), actorIds(), instantsWithNanos(), payloadVersions(), itemStates()
        ).as((eventId, actor, ts, ver, item) -> new ItemCreated(eventId, item.id(), actor, ts, ver, item));

        Arbitrary<Event> updated = Combinators.combine(
                uuids(), actorIds(), instantsWithNanos(), payloadVersions(), itemStates(), itemStates()
        ).as((eventId, actor, ts, ver, before, afterTemplate) -> {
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
            return new ItemUpdated(eventId, before.id(), actor, ts, ver, before, after);
        });

        Arbitrary<Event> deleted = Combinators.combine(
                uuids(), actorIds(), instantsWithNanos(), payloadVersions(), itemStates().list().ofMinSize(1).ofMaxSize(3)
        ).as((eventId, actor, ts, ver, templates) -> {
            List<ItemState> subtree = new ArrayList<>(templates.size());
            ItemState root = templates.getFirst();
            UUID rootId = root.id();
            subtree.add(new ItemState(
                    rootId, null, root.name(), root.amount(), root.tags(), root.attributes(), root.version(), root.updatedAt()
            ));
            List<UUID> seen = new ArrayList<>();
            seen.add(rootId);
            for (int i = 1; i < templates.size(); i++) {
                ItemState t = templates.get(i);
                UUID id = seen.contains(t.id()) ? new UUID(t.id().getMostSignificantBits(), i + 100L) : t.id();
                if (seen.contains(id)) {
                    id = UUID.randomUUID();
                }
                subtree.add(new ItemState(
                        id, seen.get(i % seen.size()), t.name(), t.amount(), t.tags(), t.attributes(), t.version(), t.updatedAt()
                ));
                seen.add(id);
            }
            return new ItemDeleted(eventId, rootId, actor, ts, ver, subtree);
        });

        return Arbitraries.oneOf(created, updated, deleted);
    }

    @Provide
    Arbitrary<ItemState> itemStates() {
        Arbitrary<UUID> parentIds = Arbitraries.oneOf(Arbitraries.just(null), uuids());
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
        return Combinators.combine(uuids(), parentIds, names, amounts, tags, attributes, versions, instantsWithNanos())
                .as(ItemState::new);
    }

    @Provide
    Arbitrary<UUID> uuids() {
        return Arbitraries.longs().tuple2().map(t -> new UUID(t.get1(), t.get2()));
    }

    @Provide
    Arbitrary<String> actorIds() {
        return Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(24);
    }

    @Provide
    Arbitrary<Integer> payloadVersions() {
        return Arbitraries.integers().between(1, 8);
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
    Arbitrary<byte[]> sha256Digests() {
        return Arbitraries.bytes().array(byte[].class).ofSize(32);
    }

    private static ItemState sampleItem(UUID id, String name, String amount, long version) {
        return new ItemState(
                id,
                null,
                name,
                new BigDecimal(amount),
                List.of("tag"),
                Map.of("k", "v"),
                version,
                TRUNCATED
        );
    }

    private static byte[] filledBytes(int length, byte value) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, value);
        return bytes;
    }

    private static String assertDoesNotThrowJson(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static EventUpcasterChain chainSupportingVersion(String logicalType, int targetVersion) {
        if (targetVersion == 1) {
            return EventUpcasterChain.defaultChain();
        }
        EventUpcasterChain.Builder builder = EventUpcasterChain.builder()
                .currentVersion(logicalType, targetVersion);
        for (int v = 1; v < targetVersion; v++) {
            int from = v;
            builder.register(new EventUpcaster() {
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
                    return from + 1;
                }

                @Override
                public ObjectNode upcast(ObjectNode payload) {
                    return payload;
                }
            });
        }
        return builder.build();
    }

    private static EventUpcasterChain chainSupportingAllTypesAtVersion(int targetVersion) {
        EventUpcasterChain.Builder builder = EventUpcasterChain.builder();
        for (String logicalType : EventTypeRegistry.defaultRegistry().registeredNames()) {
            builder.currentVersion(logicalType, targetVersion);
            for (int v = 1; v < targetVersion; v++) {
                int from = v;
                builder.register(new EventUpcaster() {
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
                        return from + 1;
                    }

                    @Override
                    public ObjectNode upcast(ObjectNode payload) {
                        return payload;
                    }
                });
            }
        }
        return builder.build();
    }

    private static DataSource virtualCursorDataSource(
            int totalRows,
            AtomicInteger cursorAdvances,
            AtomicBoolean rsClosed,
            AtomicBoolean psClosed,
            AtomicBoolean connClosed,
            IntToLongFunction logIdMapper
    ) {
        ItemState templateItem = sampleItem(TARGET_1, "Streamed", "1.00", 0L);
        ItemCreated templateEvent = new ItemCreated(EVENT_1, TARGET_1, "streamer", TRUNCATED, 1, templateItem);
        String canonicalPayload = assertDoesNotThrowJson(templateEvent);
        byte[] targetBytes = AuditLogDao.uuidToBytes(TARGET_1);

        PreparedStatement ps = proxy(PreparedStatement.class, (method, args) -> switch (method.getName()) {
            case "setFetchSize", "setLong" -> null;
            case "executeQuery" -> {
                AtomicInteger currentRow = new AtomicInteger(0);
                AtomicInteger lastReadCol = new AtomicInteger(0);
                yield proxy(ResultSet.class, (rsMethod, rsArgs) -> switch (rsMethod.getName()) {
                    case "next" -> {
                        if (rsClosed.get()) {
                            throw new SQLException("ResultSet already closed");
                        }
                        int next = currentRow.incrementAndGet();
                        if (next > totalRows) {
                            yield false;
                        }
                        cursorAdvances.incrementAndGet();
                        yield true;
                    }
                    case "getLong" -> {
                        int col = (Integer) rsArgs[0];
                        lastReadCol.set(col);
                        yield col == 1 ? logIdMapper.applyAsLong(currentRow.get()) : 0L;
                    }
                    case "wasNull" -> lastReadCol.get() == 4;
                    case "getBytes" -> {
                        int col = (Integer) rsArgs[0];
                        lastReadCol.set(col);
                        if (col == 2) {
                            ByteBuffer buf = ByteBuffer.allocate(16);
                            buf.putLong(0x01937f5e99997000L);
                            buf.putLong(currentRow.get());
                            yield buf.array();
                        }
                        if (col == 7) {
                            yield targetBytes.clone();
                        }
                        yield null;
                    }
                    case "getString" -> {
                        int col = (Integer) rsArgs[0];
                        lastReadCol.set(col);
                        yield switch (col) {
                            case 3 -> "DO";
                            case 5 -> EventTypeRegistry.ITEM_CREATED;
                            case 8 -> "streamer";
                            case 9 -> canonicalPayload;
                            default -> null;
                        };
                    }
                    case "getInt" -> {
                        lastReadCol.set((Integer) rsArgs[0]);
                        yield 1;
                    }
                    case "getTimestamp" -> {
                        lastReadCol.set((Integer) rsArgs[0]);
                        yield Timestamp.from(TRUNCATED);
                    }
                    case "close" -> {
                        rsClosed.set(true);
                        yield null;
                    }
                    case "isClosed" -> rsClosed.get();
                    default -> throw new UnsupportedOperationException(
                            "Unexpected ResultSet call: " + rsMethod.getName()
                    );
                });
            }
            case "close" -> {
                psClosed.set(true);
                yield null;
            }
            default -> throw new UnsupportedOperationException("Unexpected PreparedStatement call: " + method.getName());
        });

        Connection conn = proxy(Connection.class, (method, args) -> switch (method.getName()) {
            case "prepareStatement" -> ps;
            case "close" -> {
                connClosed.set(true);
                yield null;
            }
            case "isClosed" -> connClosed.get();
            default -> throw new UnsupportedOperationException("Unexpected Connection call: " + method.getName());
        });

        return proxy(DataSource.class, (method, args) -> {
            if ("getConnection".equals(method.getName())) {
                return conn;
            }
            throw new UnsupportedOperationException("Unexpected DataSource call: " + method.getName());
        });
    }

    private record StoredRow(
            long logId,
            byte[] commandId,
            String entryKind,
            Long refLogId,
            String eventType,
            int payloadVersion,
            byte[] targetId,
            String actorId,
            String payload,
            Instant createdAtUtc,
            String calendarZoneId,
            byte[] prevHash,
            byte[] rowHash
    ) {
    }

    private record ByteArrayKey(byte[] bytes) {
        @Override
        public boolean equals(Object obj) {
            return obj instanceof ByteArrayKey other && Arrays.equals(bytes, other.bytes);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(bytes);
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
     * Lightweight, pure-Java in-memory JDBC fake simulating MySQL 8 {@code audit_log}
     * primary-key clustering, {@code command_id UNIQUE} constraint ({@code ER_DUP_ENTRY = 1062}),
     * forward-only cursor {@code ResultSet}s, and UTC {@code Calendar} timestamp binding.
     */
    private static final class FakeAuditLogDatabase {

        private final NavigableMap<Long, StoredRow> rowsById = new TreeMap<>();
        private final Map<ByteArrayKey, Long> logIdByCommandId = new HashMap<>();
        private final List<String> executedSql = new ArrayList<>();
        private long nextAutoIncrement = 1L;
        private int openConnections = 0;
        private int lastPreparedResultSetType = ResultSet.TYPE_FORWARD_ONLY;
        private int lastPreparedResultSetConcurrency = ResultSet.CONCUR_READ_ONLY;
        private int lastFetchSize = 0;
        private boolean hideNextPlainCommandIdLookup = false;
        private SQLException nextInsertFailure = null;
        private SQLException nextQueryFailure = null;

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
                case "prepareStatement" -> {
                    String sql = (String) args[0];
                    int rsType = ResultSet.TYPE_FORWARD_ONLY;
                    int rsConcur = ResultSet.CONCUR_READ_ONLY;
                    if (args.length == 3) {
                        rsType = (Integer) args[1];
                        rsConcur = (Integer) args[2];
                    }
                    lastPreparedResultSetType = rsType;
                    lastPreparedResultSetConcurrency = rsConcur;
                    yield createPreparedStatement(sql);
                }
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

        void seedRawRow(
                long logId,
                byte[] commandId,
                String entryKind,
                Long refLogId,
                String eventType,
                int payloadVersion,
                byte[] targetId,
                String actorId,
                String payload,
                Instant createdAtUtc,
                byte[] prevHash,
                byte[] rowHash
        ) {
            StoredRow row = new StoredRow(
                    logId,
                    commandId.clone(),
                    entryKind,
                    refLogId,
                    eventType,
                    payloadVersion,
                    targetId.clone(),
                    actorId,
                    payload,
                    createdAtUtc,
                    "UTC",
                    prevHash == null ? null : prevHash.clone(),
                    rowHash == null ? null : rowHash.clone()
            );
            rowsById.put(logId, row);
            logIdByCommandId.put(new ByteArrayKey(commandId.clone()), logId);
            if (logId >= nextAutoIncrement) {
                nextAutoIncrement = logId + 1;
            }
        }

        StoredRow rowById(long logId) {
            return Objects.requireNonNull(rowsById.get(logId), "Missing row " + logId);
        }

        int rowCount() {
            return rowsById.size();
        }

        int openConnectionCount() {
            return openConnections;
        }

        int lastPreparedResultSetType() {
            return lastPreparedResultSetType;
        }

        int lastPreparedResultSetConcurrency() {
            return lastPreparedResultSetConcurrency;
        }

        int lastFetchSize() {
            return lastFetchSize;
        }

        List<String> executedSql() {
            return List.copyOf(executedSql);
        }

        void hideNextPlainCommandIdLookup(boolean hide) {
            this.hideNextPlainCommandIdLookup = hide;
        }

        void failNextInsertWith(SQLException failure) {
            this.nextInsertFailure = failure;
        }

        void failNextQueryWith(SQLException failure) {
            this.nextQueryFailure = failure;
        }

        private PreparedStatement createPreparedStatement(String sql) {
            Map<Integer, Object> params = new HashMap<>();
            Map<Integer, String> paramCalendarZones = new HashMap<>();
            long[] generatedId = new long[]{-1L};

            return proxy(PreparedStatement.class, (method, args) -> switch (method.getName()) {
                case "setBytes" -> {
                    byte[] raw = (byte[]) args[1];
                    params.put((Integer) args[0], raw == null ? null : raw.clone());
                    yield null;
                }
                case "setString", "setInt", "setLong" -> {
                    params.put((Integer) args[0], args[1]);
                    yield null;
                }
                case "setNull" -> {
                    params.put((Integer) args[0], null);
                    yield null;
                }
                case "setTimestamp" -> {
                    int idx = (Integer) args[0];
                    Timestamp ts = (Timestamp) args[1];
                    Calendar cal = args.length >= 3 ? (Calendar) args[2] : null;
                    params.put(idx, ts.toInstant());
                    paramCalendarZones.put(idx, cal == null ? "DEFAULT" : cal.getTimeZone().toZoneId().getId());
                    yield null;
                }
                case "setFetchSize" -> {
                    lastFetchSize = (Integer) args[0];
                    yield null;
                }
                case "executeUpdate" -> {
                    executedSql.add(sql);
                    if (nextInsertFailure != null) {
                        SQLException toThrow = nextInsertFailure;
                        nextInsertFailure = null;
                        throw toThrow;
                    }
                    if (!sql.startsWith("INSERT INTO audit_log")) {
                        throw new SQLException("Unexpected DML statement: " + sql);
                    }
                    byte[] commandId = (byte[]) params.get(1);
                    ByteArrayKey key = new ByteArrayKey(commandId);
                    if (logIdByCommandId.containsKey(key)) {
                        throw new SQLIntegrityConstraintViolationException(
                                "Duplicate entry for key 'audit_log.command_id'",
                                "23000",
                                1062
                        );
                    }
                    long id = nextAutoIncrement++;
                    StoredRow row = new StoredRow(
                            id,
                            commandId,
                            (String) params.get(2),
                            (Long) params.get(3),
                            (String) params.get(4),
                            (Integer) params.get(5),
                            (byte[]) params.get(6),
                            (String) params.get(7),
                            (String) params.get(8),
                            ((Instant) params.get(9)).truncatedTo(ChronoUnit.MICROS),
                            paramCalendarZones.get(9),
                            (byte[]) params.get(10),
                            (byte[]) params.get(11)
                    );
                    rowsById.put(id, row);
                    logIdByCommandId.put(key, id);
                    generatedId[0] = id;
                    yield 1;
                }
                case "getGeneratedKeys" -> singleLongResultSet(generatedId[0]);
                case "executeQuery" -> {
                    executedSql.add(sql);
                    if (nextQueryFailure != null) {
                        SQLException toThrow = nextQueryFailure;
                        nextQueryFailure = null;
                        throw toThrow;
                    }
                    if (sql.equals("SELECT log_id FROM audit_log WHERE command_id = ?")) {
                        if (hideNextPlainCommandIdLookup) {
                            hideNextPlainCommandIdLookup = false;
                            yield singleLongResultSet(-1L);
                        }
                        Long id = logIdByCommandId.get(new ByteArrayKey((byte[]) params.get(1)));
                        yield singleLongResultSet(id == null ? -1L : id);
                    }
                    if (sql.equals("SELECT log_id FROM audit_log WHERE command_id = ? FOR SHARE")) {
                        Long id = logIdByCommandId.get(new ByteArrayKey((byte[]) params.get(1)));
                        yield singleLongResultSet(id == null ? -1L : id);
                    }
                    if (sql.contains("FROM audit_log WHERE log_id = ?")) {
                        StoredRow row = rowsById.get((Long) params.get(1));
                        yield rowsResultSet(row == null ? List.of() : List.of(row));
                    }
                    if (sql.contains("FROM audit_log WHERE command_id = ?")) {
                        Long id = logIdByCommandId.get(new ByteArrayKey((byte[]) params.get(1)));
                        StoredRow row = id == null ? null : rowsById.get(id);
                        yield rowsResultSet(row == null ? List.of() : List.of(row));
                    }
                    if (sql.contains("FROM audit_log WHERE log_id > ? ORDER BY log_id ASC")) {
                        long after = (Long) params.get(1);
                        List<StoredRow> slice = new ArrayList<>(rowsById.tailMap(after, false).values());
                        yield rowsResultSet(slice);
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

        private static ResultSet rowsResultSet(List<StoredRow> rows) {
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
                    StoredRow row = rows.get(index[0]);
                    int col = (Integer) args[0];
                    if (col == 1) {
                        lastWasNull[0] = false;
                        yield row.logId();
                    }
                    if (col == 4) {
                        if (row.refLogId() == null) {
                            lastWasNull[0] = true;
                            yield 0L;
                        }
                        lastWasNull[0] = false;
                        yield row.refLogId();
                    }
                    throw new SQLException("Unexpected getLong column: " + col);
                }
                case "getInt" -> {
                    StoredRow row = rows.get(index[0]);
                    int col = (Integer) args[0];
                    if (col == 6) {
                        lastWasNull[0] = false;
                        yield row.payloadVersion();
                    }
                    throw new SQLException("Unexpected getInt column: " + col);
                }
                case "getBytes" -> {
                    StoredRow row = rows.get(index[0]);
                    int col = (Integer) args[0];
                    yield switch (col) {
                        case 2 -> {
                            lastWasNull[0] = false;
                            yield row.commandId().clone();
                        }
                        case 7 -> {
                            lastWasNull[0] = false;
                            yield row.targetId().clone();
                        }
                        case 11 -> {
                            lastWasNull[0] = row.prevHash() == null;
                            yield row.prevHash() == null ? null : row.prevHash().clone();
                        }
                        case 12 -> {
                            lastWasNull[0] = row.rowHash() == null;
                            yield row.rowHash() == null ? null : row.rowHash().clone();
                        }
                        default -> throw new SQLException("Unexpected getBytes column: " + col);
                    };
                }
                case "getString" -> {
                    StoredRow row = rows.get(index[0]);
                    int col = (Integer) args[0];
                    lastWasNull[0] = false;
                    yield switch (col) {
                        case 3 -> row.entryKind();
                        case 5 -> row.eventType();
                        case 8 -> row.actorId();
                        case 9 -> row.payload();
                        default -> throw new SQLException("Unexpected getString column: " + col);
                    };
                }
                case "getTimestamp" -> {
                    StoredRow row = rows.get(index[0]);
                    Calendar cal = args.length >= 2 ? (Calendar) args[1] : null;
                    assertNotEquals(null, cal, "Expected explicit UTC Calendar on getTimestamp");
                    assertEquals(ZoneOffset.UTC, cal.getTimeZone().toZoneId().normalized());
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
