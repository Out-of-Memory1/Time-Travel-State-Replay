package com.timetravel.replay.persistence.audit;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.timetravel.replay.config.DatabaseConfig;
import com.timetravel.replay.config.DatabaseMigration;
import com.timetravel.replay.domain.events.EventTypeRegistry;
import com.timetravel.replay.domain.events.EventUpcaster;
import com.timetravel.replay.domain.events.EventUpcasterChain;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Calendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WBS 3.5 MySQL 8 Testcontainers integration test for {@link AuditLogDao}.
 *
 * <p>Runs all DAO operations through the least-privilege runtime application user
 * defined in {@code db/grants/mysql_grants.sql} ({@code INSERT, SELECT} on
 * {@code audit_log}, with no {@code UPDATE} or {@code DELETE} privileges) and a
 * pooled {@link HikariDataSource} configured with {@code useCursorFetch=true},
 * {@code connectionTimeZone=UTC}, and {@code preserveInstants=true}.
 *
 * <p>Skipped automatically when Docker is unavailable so offline test runs pass cleanly.
 */
@Testcontainers(disabledWithoutDocker = true)
class AuditLogDaoIntegrationTest {

    private static final String APP_USER = "replay_audit_app";
    private static final String APP_PASSWORD = "replay_audit_app_pw";
    private static final String MAINT_USER = "replay_audit_maint";
    private static final String MAINT_PASSWORD = "replay_audit_maint_pw";

    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0");

    private static HikariDataSource appDataSource;

    @BeforeAll
    static void migrateAndOpenAppPool() throws Exception {
        DatabaseConfig adminConfig = new DatabaseConfig(
                MYSQL.getJdbcUrl(),
                MYSQL.getUsername(),
                MYSQL.getPassword()
        );
        try (HikariDataSource adminDs = adminConfig.createDataSource()) {
            assertTrue(
                    DatabaseMigration.migrate(adminDs).success,
                    "Flyway V1-V3 migrations must succeed on MySQL 8"
            );
        }

        String grantsSql = loadGrantScript()
                .replace("{{DB_NAME}}", MYSQL.getDatabaseName())
                .replace("{{APP_USER}}", APP_USER)
                .replace("{{APP_PASSWORD}}", APP_PASSWORD)
                .replace("{{MAINTENANCE_USER}}", MAINT_USER)
                .replace("{{MAINTENANCE_PASSWORD}}", MAINT_PASSWORD);

        try (Connection rootConn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), "root", MYSQL.getPassword());
             Statement stmt = rootConn.createStatement()) {
            for (String statement : splitSqlStatements(grantsSql)) {
                stmt.execute(statement);
            }
        }

        DatabaseConfig appConfig = new DatabaseConfig(
                MYSQL.getJdbcUrl(),
                APP_USER,
                APP_PASSWORD,
                2,
                "audit-log-dao-it-pool"
        );
        appDataSource = appConfig.createDataSource();
    }

    @AfterAll
    static void closeAppPool() {
        if (appDataSource != null) {
            appDataSource.close();
        }
    }

    @BeforeEach
    void truncateAuditLogAsRoot() throws Exception {
        try (Connection rootConn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), "root", MYSQL.getPassword());
             Statement stmt = rootConn.createStatement()) {
            stmt.execute("TRUNCATE TABLE audit_log");
        }
    }

    @Test
    void appendFindByIdAndFindByCommandIdPreserveCanonicalFormatsAcrossAllEventTypesAndEntryKinds()
            throws Exception {
        AuditLogDao dao = new AuditLogDao(appDataSource);

        UUID itemId = UUID.fromString("01937f5e-1000-7000-8000-000000000010");
        Instant ts1 = Instant.parse("2026-12-27T14:05:06.987654Z");
        Instant ts2 = Instant.parse("2026-12-27T14:05:07.000001Z");
        Instant ts3 = Instant.parse("2026-12-27T14:05:08.500000Z");

        Map<String, String> unorderedAttrs = new LinkedHashMap<>();
        unorderedAttrs.put("zeta", "last");
        unorderedAttrs.put("alpha", "first");

        ItemState initial = new ItemState(
                itemId,
                null,
                " Precision Widget ",
                new BigDecimal("42.5000"),
                List.of("b-tag", "a-tag"),
                unorderedAttrs,
                0L,
                ts1
        );
        ItemState updated = new ItemState(
                itemId,
                null,
                "Precision Widget v2",
                new BigDecimal("55.0000"),
                List.of("b-tag", "a-tag"),
                unorderedAttrs,
                1L,
                ts3
        );

        ItemCreated createdEvent = new ItemCreated(
                UUID.fromString("01937f5e-2000-7000-8000-000000000001"),
                itemId,
                "alice",
                ts1,
                1,
                initial
        );
        ItemDeleted undoEvent = createdEvent.inverse();
        ItemUpdated redoEvent = new ItemUpdated(
                UUID.fromString("01937f5e-2000-7000-8000-000000000003"),
                itemId,
                "bob",
                ts3,
                1,
                initial,
                updated
        );

        UUID cmd1 = UUID.fromString("01937f5e-3000-7000-8000-000000000001");
        UUID cmd2 = UUID.fromString("01937f5e-3000-7000-8000-000000000002");
        UUID cmd3 = UUID.fromString("01937f5e-3000-7000-8000-000000000003");
        byte[] prevHash = filledBytes(32, (byte) 0x5A);
        byte[] rowHash = filledBytes(32, (byte) 0xA5);

        long id1;
        long id2;
        long id3;
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                id1 = dao.append(conn, NewAuditLogEntry.ofDo(cmd1, createdEvent, ts1));
                id2 = dao.append(conn, NewAuditLogEntry.ofUndo(cmd2, id1, undoEvent, ts2));
                id3 = dao.append(conn, NewAuditLogEntry.ofRedo(cmd3, id2, redoEvent, ts3).withHashes(prevHash, rowHash));
                conn.commit();
            } catch (Exception e) {
                conn.rollback();
                throw e;
            } finally {
                conn.setAutoCommit(true);
            }
        }

        assertEquals(1L, id1);
        assertEquals(2L, id2);
        assertEquals(3L, id3);

        AuditLogEntry loaded1 = dao.findById(id1).orElseThrow();
        assertEquals(loaded1, dao.findByCommandId(cmd1).orElseThrow());
        assertEquals(EntryKind.DO, loaded1.entryKind());
        assertNull(loaded1.refLogId());
        assertEquals(EventTypeRegistry.ITEM_CREATED, loaded1.eventType());
        assertEquals(
                CanonicalObjectMapper.get().writeValueAsString(createdEvent),
                loaded1.payload(),
                "LONGTEXT must preserve canonical JSON byte-for-byte without MySQL JSON normalization"
        );
        assertEquals(ts1, loaded1.createdAt());
        assertEquals(createdEvent, loaded1.event());

        AuditLogEntry loaded2 = dao.findById(id2).orElseThrow();
        assertEquals(EntryKind.UNDO, loaded2.entryKind());
        assertEquals(id1, loaded2.refLogId());
        assertEquals(EventTypeRegistry.ITEM_DELETED, loaded2.eventType());
        assertEquals(ts2, loaded2.createdAt());
        assertEquals(undoEvent, loaded2.event());

        AuditLogEntry loaded3 = dao.findById(id3).orElseThrow();
        assertEquals(EntryKind.REDO, loaded3.entryKind());
        assertEquals(id2, loaded3.refLogId());
        assertEquals(EventTypeRegistry.ITEM_UPDATED, loaded3.eventType());
        assertEquals(ts3, loaded3.createdAt());
        assertArrayEquals(prevHash, loaded3.prevHash());
        assertArrayEquals(rowHash, loaded3.rowHash());
        assertEquals(redoEvent, loaded3.event());

        assertEquals(Optional.empty(), dao.findById(999L));
        assertEquals(Optional.empty(), dao.findByCommandId(UUID.randomUUID()));

        // Verify raw column storage in MySQL (BINARY(16) octet lengths and UTC DATETIME(6) text).
        try (Connection conn = appDataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT OCTET_LENGTH(command_id), OCTET_LENGTH(target_id), "
                             + "DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%fZ'), event_type "
                             + "FROM audit_log WHERE log_id = ?")) {
            ps.setLong(1, id1);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(16, rs.getInt(1));
                assertEquals(16, rs.getInt(2));
                assertEquals("2026-12-27T14:05:06.987654Z", rs.getString(3));
                assertEquals("item.created", rs.getString(4));
            }
        }
    }

    @Test
    void duplicateCommandIdIsIdempotentUnderLeastPrivilegeAppUserWithoutUpdateGrant() throws Exception {
        AuditLogDao dao = new AuditLogDao(appDataSource);

        UUID cmdId = UUID.fromString("01937f5e-4444-7000-8000-000000000001");
        UUID itemId = UUID.fromString("01937f5e-5555-7000-8000-000000000001");
        Instant ts = Instant.parse("2026-12-27T15:00:00.000123Z");

        ItemState item = new ItemState(itemId, null, "IdempotentItem", new BigDecimal("10.00"), List.of(), Map.of(), 0L, ts);
        ItemCreated event = new ItemCreated(
                UUID.fromString("01937f5e-6666-7000-8000-000000000001"),
                itemId,
                "alice",
                ts,
                1,
                item
        );
        NewAuditLogEntry entry = NewAuditLogEntry.ofDo(cmdId, event);

        // 1. Rollback leaves audit_log clean so a subsequent retry inserts normally.
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.append(conn, entry);
            conn.rollback();
            conn.setAutoCommit(true);
        }
        assertEquals(Optional.empty(), dao.findByCommandId(cmdId));

        // 2. First committed append plus same-transaction duplicate retry.
        long originalLogId;
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            originalLogId = dao.append(conn, entry);
            long sameTxRetryId = dao.append(conn, entry);
            assertEquals(originalLogId, sameTxRetryId);
            conn.commit();
            conn.setAutoCommit(true);
        }

        // 3. Subsequent-transaction duplicate retry under least-privilege app user (no UPDATE privilege).
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            long nextTxRetryId = dao.append(conn, entry);
            assertEquals(originalLogId, nextTxRetryId);
            conn.commit();
            conn.setAutoCommit(true);
        }

        try (Stream<AuditLogEntry> stream = dao.readAfter(0L)) {
            List<AuditLogEntry> rows = stream.toList();
            assertEquals(1, rows.size(), "Duplicate command_id retries must write zero extra rows");
            assertEquals(originalLogId, rows.getFirst().logId());
        }
    }

    @Test
    void readAfterStreamsInStrictLogIdOrderWithServerCursorFetchAndUpcastsHistoricalPayloads()
            throws Exception {
        // Use a single-connection pool with a small cursorFetchSize (128) across 1,000 rows to verify
        // multi-batch server-side cursor fetching and leak-free early Stream.close() release.
        DatabaseConfig singleConnConfig = new DatabaseConfig(
                MYSQL.getJdbcUrl(),
                APP_USER,
                APP_PASSWORD,
                1,
                "audit-single-conn-cursor-pool"
        );

        int totalRows = 1_000;
        Instant baseTs = Instant.parse("2026-12-27T16:00:00.000000Z");

        try (HikariDataSource singleConnDs = singleConnConfig.createDataSource()) {
            AuditLogDao dao = new AuditLogDao(singleConnDs, EventUpcasterChain.defaultChain(), 128);

            try (Connection conn = singleConnDs.getConnection()) {
                conn.setAutoCommit(false);
                for (int i = 1; i <= totalRows; i++) {
                    UUID itemId = new UUID(0x01937f5e77777000L, i);
                    UUID cmdId = new UUID(0x01937f5e88887000L, i);
                    UUID evId = new UUID(0x01937f5e99997000L, i);
                    Instant ts = baseTs.plusMillis(i);
                    ItemState item = new ItemState(
                            itemId, null, "Item-" + i, new BigDecimal(i + ".25"), List.of(), Map.of(), 0L, ts
                    );
                    ItemCreated ev = new ItemCreated(evId, itemId, "batch-writer", ts, 1, item);
                    long logId = dao.append(conn, NewAuditLogEntry.ofDo(cmdId, ev));
                    assertEquals((long) i, logId);
                }
                conn.commit();
                conn.setAutoCommit(true);
            }

            // Early stream termination must release the cursor and return the sole connection to HikariCP.
            try (Stream<AuditLogEntry> early = dao.readAfter(0L)) {
                List<Long> firstTen = early.limit(10).map(AuditLogEntry::logId).toList();
                assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L), firstTen);
            }

            // Full cursor stream across multiple 128-row server cursor batches on the same 1-connection pool.
            long count = 0;
            long prevId = 500L;
            try (Stream<AuditLogEntry> secondHalf = dao.readAfter(500L)) {
                var iterator = secondHalf.iterator();
                while (iterator.hasNext()) {
                    AuditLogEntry entry = iterator.next();
                    assertEquals(prevId + 1, entry.logId());
                    prevId = entry.logId();
                    count++;
                }
            }
            assertEquals(500L, count);
            assertEquals(1_000L, prevId);
        }

        // Verify historical v1 -> v2 payload upcasting on live MySQL LONGTEXT readback.
        UUID legacyCmdId = UUID.fromString("01937f5e-aaaa-7000-8000-000000009999");
        UUID legacyTargetId = UUID.fromString("01937f5e-bbbb-7000-8000-000000009999");
        UUID legacyEventId = UUID.fromString("01937f5e-cccc-7000-8000-000000009999");
        String legacyV1Payload = "{"
                + "\"actorId\":\"legacy-actor\","
                + "\"eventId\":\"" + legacyEventId + "\","
                + "\"item\":{"
                + "\"attributes\":{},"
                + "\"id\":\"" + legacyTargetId + "\","
                + "\"parentId\":null,"
                + "\"price\":77.50,"
                + "\"tags\":[],"
                + "\"title\":\"LegacyRow\","
                + "\"updatedAt\":\"2026-12-27T16:30:00.000000Z\","
                + "\"version\":0"
                + "},"
                + "\"occurredAt\":\"2026-12-27T16:30:00.000000Z\","
                + "\"payloadVersion\":1,"
                + "\"targetId\":\"" + legacyTargetId + "\""
                + "}";

        long legacyLogId;
        try (Connection conn = appDataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "INSERT INTO audit_log "
                             + "(command_id, entry_kind, ref_log_id, event_type, payload_version, "
                             + "target_id, actor_id, payload, created_at) "
                             + "VALUES (?, 'DO', NULL, 'item.created', 1, ?, 'legacy-actor', ?, ?)",
                     Statement.RETURN_GENERATED_KEYS)) {
            ps.setBytes(1, AuditLogDao.uuidToBytes(legacyCmdId));
            ps.setBytes(2, AuditLogDao.uuidToBytes(legacyTargetId));
            ps.setString(3, legacyV1Payload);
            ps.setTimestamp(
                    4,
                    Timestamp.from(Instant.parse("2026-12-27T16:30:00.000000Z")),
                    Calendar.getInstance(TimeZone.getTimeZone(ZoneOffset.UTC))
            );
            ps.executeUpdate();
            try (ResultSet keys = ps.getGeneratedKeys()) {
                assertTrue(keys.next());
                legacyLogId = keys.getLong(1);
            }
        }

        EventUpcasterChain upcasterChain = EventUpcasterChain.builder()
                .currentVersion(EventTypeRegistry.ITEM_CREATED, 2)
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
                    public int toVersion() {
                        return 2;
                    }

                    @Override
                    public ObjectNode upcast(ObjectNode payload) {
                        ObjectNode itemNode = (ObjectNode) payload.get("item");
                        if (itemNode.has("title")) {
                            itemNode.set("name", itemNode.remove("title"));
                        }
                        if (itemNode.has("price")) {
                            itemNode.set("amount", itemNode.remove("price"));
                        }
                        return payload;
                    }
                })
                .build();

        AuditLogDao upcastingDao = new AuditLogDao(appDataSource, upcasterChain);
        AuditLogEntry upgradedEntry = upcastingDao.findById(legacyLogId).orElseThrow();
        assertEquals(1, upgradedEntry.payloadVersion());
        assertEquals(legacyV1Payload, upgradedEntry.payload());
        assertEquals(2, upgradedEntry.event().payloadVersion());
        assertEquals("LegacyRow", ((ItemCreated) upgradedEntry.event()).item().name());
        assertEquals(new BigDecimal("77.50"), ((ItemCreated) upgradedEntry.event()).item().amount());
    }

    private static String loadGrantScript() throws IOException {
        try (InputStream in = AuditLogDaoIntegrationTest.class.getResourceAsStream("/db/grants/mysql_grants.sql")) {
            assertNotNull(in, "Expected /db/grants/mysql_grants.sql on classpath");
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static String[] splitSqlStatements(String script) {
        StringBuilder cleaned = new StringBuilder();
        for (String line : script.split("\\R")) {
            String trimmed = line.trim();
            if (!trimmed.isEmpty() && !trimmed.startsWith("--")) {
                cleaned.append(line).append('\n');
            }
        }
        return Arrays.stream(cleaned.toString().split(";"))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toArray(String[]::new);
    }

    private static byte[] filledBytes(int length, byte value) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, value);
        return bytes;
    }
}
