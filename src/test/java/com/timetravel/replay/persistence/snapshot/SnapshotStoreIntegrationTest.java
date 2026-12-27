package com.timetravel.replay.persistence.snapshot;

import com.timetravel.replay.config.DatabaseConfig;
import com.timetravel.replay.config.DatabaseMigration;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.StateHasher;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WBS 3.6 MySQL 8 Testcontainers integration test for {@link SnapshotStore}.
 *
 * <p>Executes all store operations through the least-privilege runtime application
 * user defined in {@code db/grants/mysql_grants.sql} ({@code SELECT, INSERT, UPDATE}
 * on {@code snapshots}, with no {@code DELETE} privilege) and a pooled
 * {@link HikariDataSource} configured with {@code connectionTimeZone=UTC} and
 * {@code preserveInstants=true}.
 *
 * <p>Skipped automatically when Docker is unavailable so offline test runs pass cleanly.
 */
@Testcontainers(disabledWithoutDocker = true)
class SnapshotStoreIntegrationTest {

    private static final String APP_USER = "replay_snapshot_app";
    private static final String APP_PASSWORD = "replay_snapshot_app_pw";
    private static final String MAINT_USER = "replay_snapshot_maint";
    private static final String MAINT_PASSWORD = "replay_snapshot_maint_pw";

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
                "snapshot-store-it-pool"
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
    void truncateTablesAsRoot() throws Exception {
        try (Connection rootConn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), "root", MYSQL.getPassword());
             Statement stmt = rootConn.createStatement()) {
            stmt.execute("TRUNCATE TABLE snapshots");
            stmt.execute("TRUNCATE TABLE audit_log");
        }
    }

    @Test
    void saveAndLoadGenesisSentinelZeroWithEmptyAuditLogAndUpsertUnderLeastPrivilegeAppUser()
            throws Exception {
        SnapshotStore store = new SnapshotStore(appDataSource);
        Instant ts1 = Instant.parse("2026-12-27T12:00:00.123456Z");
        Instant ts2 = Instant.parse("2026-12-27T12:05:00.654321Z");

        // 1. Rolled-back save leaves snapshots empty.
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            store.save(conn, NewSnapshot.genesis(ts1));
            conn.rollback();
            conn.setAutoCommit(true);
        }
        assertEquals(Optional.empty(), store.latestAtOrBefore(0L));

        // 2. Commit genesis sentinel last_log_id = 0 while audit_log has 0 rows (no FK to audit_log).
        long genesisId;
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            genesisId = store.save(conn, NewSnapshot.genesis(ts1));
            conn.commit();
            conn.setAutoCommit(true);
        }
        assertTrue(genesisId > 0);

        Snapshot loadedAtZero = store.latestAtOrBefore(0L).orElseThrow();
        assertEquals(genesisId, loadedAtZero.snapshotId());
        assertEquals(0L, loadedAtZero.lastLogId());
        assertEquals(SnapshotStore.CURRENT_FORMAT_VERSION, loadedAtZero.formatVersion());
        assertEquals(EngineState.empty(), loadedAtZero.state());
        assertArrayEquals(StateHasher.sha256Bytes(EngineState.empty()), loadedAtZero.stateHash());
        assertEquals(List.of(), loadedAtZero.undoStack());
        assertEquals(List.of(), loadedAtZero.redoStack());
        assertEquals(ts1, loadedAtZero.createdAt());
        assertEquals(loadedAtZero, store.latestAtOrBefore(100L).orElseThrow());
        assertEquals(loadedAtZero, store.findByLastLogId(0L).orElseThrow());

        // Verify raw stored LONGBLOB gzip bytes, BINARY(32) length, and UTC DATETIME(6) in MySQL.
        try (Connection conn = appDataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT state_blob, OCTET_LENGTH(state_hash), undo_stack, redo_stack, "
                             + "DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%fZ') "
                             + "FROM snapshots WHERE last_log_id = 0");
             ResultSet rs = ps.executeQuery()) {
            assertTrue(rs.next());
            byte[] blob = rs.getBytes(1);
            assertEquals(0x1F, blob[0] & 0xFF);
            assertEquals(0x8B, blob[1] & 0xFF);
            try (GZIPInputStream gzipIn = new GZIPInputStream(new ByteArrayInputStream(blob))) {
                assertEquals("{\"items\":{}}", new String(gzipIn.readAllBytes(), StandardCharsets.UTF_8));
            }
            assertEquals(32, rs.getInt(2));
            assertEquals("[]", rs.getString(3));
            assertEquals("[]", rs.getString(4));
            assertEquals("2026-12-27T12:00:00.123456Z", rs.getString(5));
        }

        // 3. Re-saving last_log_id = 0 upserts via ON DUPLICATE KEY UPDATE without DELETE privilege.
        long upsertedId;
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            upsertedId = store.save(conn, NewSnapshot.genesis(ts2));
            conn.commit();
            conn.setAutoCommit(true);
        }
        assertEquals(genesisId, upsertedId);
        assertEquals(ts2, store.latestAtOrBefore(0L).orElseThrow().createdAt());
    }

    @Test
    void saveAndLatestAtOrBeforeAcrossMultipleSnapshotsPreserveCanonicalStateBigDecimalScaleAndStacks()
            throws Exception {
        SnapshotStore store = new SnapshotStore(appDataSource);

        UUID rootId = UUID.fromString("01937f5e-1000-7000-8000-000000000001");
        UUID childId = UUID.fromString("01937f5e-1000-7000-8000-000000000002");
        Instant t0 = Instant.parse("2026-12-27T13:00:00.000000Z");
        Instant t5 = Instant.parse("2026-12-27T13:05:00.111111Z");
        Instant t12 = Instant.parse("2026-12-27T13:12:00.222222Z");
        Instant t25 = Instant.parse("2026-12-27T13:25:00.333333Z");

        Map<String, String> attrs = new LinkedHashMap<>();
        attrs.put("zeta", "last");
        attrs.put("alpha", "first");

        ItemState rootV0 = new ItemState(
                rootId, null, "RootWidget", new BigDecimal("42.5000"),
                List.of("core", "v0"), attrs, 0L, t5
        );
        ItemState rootV1 = new ItemState(
                rootId, null, "RootWidget-v1", new BigDecimal("108.0050"),
                List.of("core", "v1"), attrs, 1L, t12
        );
        ItemState childV0 = new ItemState(
                childId, rootId, "ChildWidget", new BigDecimal("0.1250"),
                List.of("child"), Map.of("region", "apac"), 0L, t25
        );

        EngineState state5 = new EngineState(Map.of(rootId, rootV0));
        EngineState state12 = new EngineState(Map.of(rootId, rootV1));
        EngineState state25 = new EngineState(Map.of(rootId, rootV1, childId, childV0));

        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            store.save(conn, NewSnapshot.of(5L, state5, List.of(1L, 5L), List.of(), t5));
            store.save(conn, NewSnapshot.of(12L, state12, List.of(1L, 5L, 10L), List.of(11L, 12L), t12));
            store.save(conn, NewSnapshot.of(25L, state25, List.of(25L, 19L, 5L), List.of(21L), t25));
            conn.commit();
            conn.setAutoCommit(true);
        }

        // Before genesis 0 is saved, queries < 5 return empty.
        assertEquals(Optional.empty(), store.latestAtOrBefore(0L));
        assertEquals(Optional.empty(), store.latestAtOrBefore(4L));

        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            store.save(conn, NewSnapshot.genesis(t0));
            conn.commit();
            conn.setAutoCommit(true);
        }

        assertEquals(0L, store.latestAtOrBefore(0L).orElseThrow().lastLogId());
        assertEquals(0L, store.latestAtOrBefore(4L).orElseThrow().lastLogId());

        Snapshot loaded5 = store.latestAtOrBefore(5L).orElseThrow();
        assertEquals(5L, loaded5.lastLogId());
        assertEquals(state5, loaded5.state());
        assertEquals(new BigDecimal("42.5000"), loaded5.state().findItem(rootId).orElseThrow().amount());
        assertEquals(List.of(1L, 5L), loaded5.undoStack());
        assertEquals(List.of(), loaded5.redoStack());
        assertEquals(loaded5, store.latestAtOrBefore(11L).orElseThrow());

        Snapshot loaded12 = store.latestAtOrBefore(12L).orElseThrow();
        assertEquals(12L, loaded12.lastLogId());
        assertEquals(state12, loaded12.state());
        assertEquals(List.of(1L, 5L, 10L), loaded12.undoStack());
        assertEquals(List.of(11L, 12L), loaded12.redoStack());
        assertEquals(loaded12, store.latestAtOrBefore(24L).orElseThrow());

        try (Connection readConn = appDataSource.getConnection()) {
            Snapshot loaded25 = store.latestAtOrBefore(readConn, 1_000L).orElseThrow();
            assertEquals(25L, loaded25.lastLogId());
            assertEquals(state25, loaded25.state());
            assertArrayEquals(StateHasher.sha256Bytes(state25), loaded25.stateHash());
            assertEquals(List.of(25L, 19L, 5L), loaded25.undoStack());
            assertEquals(List.of(21L), loaded25.redoStack());
            assertEquals(t25, loaded25.createdAt());
        }
    }

    @Test
    void loadFailsLoudlyWithCorruptSnapshotExceptionWhenDatabaseBlobHashOrStacksAreTampered()
            throws Exception {
        SnapshotStore store = new SnapshotStore(appDataSource);

        UUID itemId = UUID.fromString("01937f5e-2000-7000-8000-000000000099");
        Instant ts10 = Instant.parse("2026-12-27T15:10:00.000000Z");
        Instant ts20 = Instant.parse("2026-12-27T15:20:00.000000Z");
        ItemState item = new ItemState(
                itemId, null, "ProtectedItem", new BigDecimal("75.00"),
                List.of("prod"), Map.of("tier", "gold"), 2L, ts10
        );
        EngineState validState = new EngineState(Map.of(itemId, item));

        long snap10Id;
        long snap20Id;
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            snap10Id = store.save(conn, NewSnapshot.of(10L, validState, List.of(10L), List.of(), ts10));
            snap20Id = store.save(conn, NewSnapshot.of(20L, validState, List.of(10L, 20L), List.of(), ts20));
            conn.commit();
            conn.setAutoCommit(true);
        }
        assertTrue(snap10Id > 0 && snap20Id > snap10Id);

        // 1. Corrupt state_hash on last_log_id = 20 -> fails loudly and reports lastLogId = 20,
        //    allowing fallback lookup at lastLogId - 1 (19) to recover snapshot 10 cleanly.
        byte[] wrongHash = new byte[32];
        Arrays.fill(wrongHash, (byte) 0xEE);
        try (Connection conn = appDataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "UPDATE snapshots SET state_hash = ? WHERE last_log_id = 20")) {
            ps.setBytes(1, wrongHash);
            assertEquals(1, ps.executeUpdate());
        }

        CorruptSnapshotException hashEx = assertThrows(
                CorruptSnapshotException.class,
                () -> store.latestAtOrBefore(Long.MAX_VALUE)
        );
        assertEquals(OptionalLong.of(snap20Id), hashEx.snapshotId());
        assertEquals(OptionalLong.of(20L), hashEx.lastLogId());

        Snapshot fallback = store.latestAtOrBefore(hashEx.lastLogId().orElseThrow() - 1L).orElseThrow();
        assertEquals(10L, fallback.lastLogId());
        assertEquals(validState, fallback.state());

        // 2. Restore valid state_hash on 20, then tamper state_blob with valid gzip of empty state.
        try (Connection conn = appDataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "UPDATE snapshots SET state_hash = ?, state_blob = ? WHERE last_log_id = 20")) {
            ps.setBytes(1, StateHasher.sha256Bytes(validState));
            ps.setBytes(2, SnapshotStore.gzipCompress("{\"items\":{}}".getBytes(StandardCharsets.UTF_8)));
            assertEquals(1, ps.executeUpdate());
        }
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(20L));

        // 3. Tamper state_blob with non-gzip corrupted bytes.
        try (Connection conn = appDataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "UPDATE snapshots SET state_blob = ? WHERE last_log_id = 20")) {
            ps.setBytes(1, "corrupted-raw-blob-bytes".getBytes(StandardCharsets.UTF_8));
            assertEquals(1, ps.executeUpdate());
        }
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(20L));

        // 4. Restore valid state_blob on 20, then corrupt undo_stack JSON.
        try (Connection conn = appDataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "UPDATE snapshots SET state_blob = ?, undo_stack = '{\"bad\":true}' WHERE last_log_id = 20")) {
            ps.setBytes(
                    1,
                    SnapshotStore.gzipCompress(StateHasher.canonicalJson(validState).getBytes(StandardCharsets.UTF_8))
            );
            assertEquals(1, ps.executeUpdate());
        }
        assertThrows(CorruptSnapshotException.class, () -> store.findByLastLogId(20L));
    }

    private static String loadGrantScript() throws IOException {
        try (InputStream in = SnapshotStoreIntegrationTest.class.getResourceAsStream("/db/grants/mysql_grants.sql")) {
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
}
