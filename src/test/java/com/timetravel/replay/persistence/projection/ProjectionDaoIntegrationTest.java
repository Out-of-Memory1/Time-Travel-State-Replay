package com.timetravel.replay.persistence.projection;

import com.timetravel.replay.config.DatabaseConfig;
import com.timetravel.replay.config.DatabaseMigration;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WBS 3.7 MySQL 8 Testcontainers integration test for {@link ProjectionDao}.
 *
 * <p>Executes all projection operations through the least-privilege runtime
 * application user defined in {@code db/grants/mysql_grants.sql}
 * ({@code SELECT, INSERT, UPDATE, DELETE} on {@code items}) and a pooled
 * {@link HikariDataSource} configured with {@code connectionTimeZone=UTC} and
 * {@code preserveInstants=true}.
 *
 * <p>Skipped automatically when Docker is unavailable so offline test runs pass cleanly.
 */
@Testcontainers(disabledWithoutDocker = true)
class ProjectionDaoIntegrationTest {

    private static final String APP_USER = "replay_proj_app";
    private static final String APP_PASSWORD = "replay_proj_app_pw";
    private static final String MAINT_USER = "replay_proj_maint";
    private static final String MAINT_PASSWORD = "replay_proj_maint_pw";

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
                "projection-dao-it-pool"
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
    void truncateItemsAsRoot() throws Exception {
        try (Connection rootConn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), "root", MYSQL.getPassword());
             Statement stmt = rootConn.createStatement()) {
            stmt.execute("TRUNCATE TABLE items");
        }
    }

    @Test
    void createOptimisticUpdateInverseUndoAndDeleteRoundTripWithCanonicalLongtextBinary16AndUtcMicros()
            throws Exception {
        ProjectionDao dao = new ProjectionDao(appDataSource);

        UUID itemId = UUID.fromString("01937f5e-1000-7000-8000-000000000010");
        Instant ts0 = Instant.parse("2026-12-27T14:05:06.987654Z");
        Instant ts1 = Instant.parse("2026-12-27T14:10:07.123456Z");

        Map<String, String> unorderedAttrs = new LinkedHashMap<>();
        unorderedAttrs.put("zeta", "last");
        unorderedAttrs.put("alpha", "first");

        ItemState v0 = new ItemState(
                itemId,
                null,
                "Precision Widget",
                new BigDecimal("42.5000"),
                List.of("b-tag", "a-tag"),
                unorderedAttrs,
                0L,
                ts0
        );
        ItemState v1 = new ItemState(
                itemId,
                null,
                "Precision Widget v2",
                new BigDecimal("108.0050"),
                List.of("b-tag", "a-tag", "v2"),
                unorderedAttrs,
                1L,
                ts1
        );

        ItemCreated createEvent = new ItemCreated(
                UUID.fromString("01937f5e-2000-7000-8000-000000000001"),
                itemId,
                "alice",
                ts0,
                1,
                v0
        );
        ItemUpdated updateEvent = new ItemUpdated(
                UUID.fromString("01937f5e-2000-7000-8000-000000000002"),
                itemId,
                "bob",
                ts1,
                1,
                v0,
                v1
        );
        ItemDeleted deleteEvent = new ItemDeleted(
                UUID.fromString("01937f5e-2000-7000-8000-000000000003"),
                itemId,
                "carol",
                ts1.plusSeconds(5),
                1,
                List.of(v1)
        );

        // 1. Rolled-back create leaves items table empty.
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.apply(conn, createEvent);
            conn.rollback();
            conn.setAutoCommit(true);
        }
        assertEquals(Optional.empty(), dao.findById(itemId));

        // 2. Commit ItemCreated and verify raw MySQL BINARY(16), LONGTEXT canonical JSON, BIGINT UNSIGNED, and UTC DATETIME(6).
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.apply(conn, createEvent);
            conn.commit();
            conn.setAutoCommit(true);
        }
        assertEquals(v0, dao.findById(itemId).orElseThrow());

        try (Connection conn = appDataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT OCTET_LENGTH(id), name, payload, version, "
                             + "DATE_FORMAT(updated_at, '%Y-%m-%dT%H:%i:%s.%fZ') "
                             + "FROM items WHERE id = ?")) {
            ps.setBytes(1, ProjectionDao.uuidToBytes(itemId));
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(16, rs.getInt(1));
                assertEquals("Precision Widget", rs.getString(2));
                assertEquals(
                        StateHasher.canonicalJson(v0),
                        rs.getString(3),
                        "LONGTEXT must preserve canonical JSON byte-for-byte without MySQL JSON normalization"
                );
                assertEquals(0L, rs.getLong(4));
                assertEquals("2026-12-27T14:05:06.987654Z", rs.getString(5));
            }
        }

        // 3. Commit optimistic ItemUpdated (v0 -> v1), compensating inverse undo (v1 -> v0), and redo (v0 -> v1).
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.apply(conn, updateEvent);
            conn.commit();
            conn.setAutoCommit(true);
        }
        assertEquals(v1, dao.findById(itemId).orElseThrow());

        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.apply(conn, updateEvent.inverse());
            conn.commit();
            conn.setAutoCommit(true);
        }
        assertEquals(v0, dao.findById(itemId).orElseThrow());

        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.apply(conn, updateEvent);
            conn.commit();
            conn.setAutoCommit(true);
        }
        assertEquals(v1, dao.findById(itemId).orElseThrow());

        // 4. Commit optimistic ItemDeleted (expecting v1) and confirm removal.
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.apply(conn, deleteEvent);
            conn.commit();
            conn.setAutoCommit(true);
        }
        assertEquals(Optional.empty(), dao.findById(itemId));
    }

    @Test
    void subtreeDeleteRemovesHierarchyAtomicallyAndRollsBackOnDescendantVersionConflict() throws Exception {
        ProjectionDao dao = new ProjectionDao(appDataSource);

        UUID rootId = UUID.fromString("01937f5e-3000-7000-8000-000000000001");
        UUID childId = UUID.fromString("01937f5e-3000-7000-8000-000000000002");
        UUID grandChildId = UUID.fromString("01937f5e-3000-7000-8000-000000000003");
        UUID siblingId = UUID.fromString("01937f5e-3000-7000-8000-000000000004");
        Instant ts = Instant.parse("2026-12-27T15:00:00.000123Z");

        ItemState root = new ItemState(rootId, null, "Root", new BigDecimal("50.00"), List.of(), Map.of(), 1L, ts);
        ItemState child = new ItemState(childId, rootId, "Child", new BigDecimal("20.00"), List.of(), Map.of(), 2L, ts);
        ItemState grandChild = new ItemState(grandChildId, childId, "GrandChild", new BigDecimal("5.00"), List.of(), Map.of(), 3L, ts);
        ItemState sibling = new ItemState(siblingId, null, "Sibling", new BigDecimal("10.00"), List.of(), Map.of(), 0L, ts);

        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.apply(conn, new ItemCreated(UUID.randomUUID(), rootId, "alice", ts, 1, root));
            dao.apply(conn, new ItemCreated(UUID.randomUUID(), childId, "alice", ts, 1, child));
            dao.apply(conn, new ItemCreated(UUID.randomUUID(), grandChildId, "alice", ts, 1, grandChild));
            dao.apply(conn, new ItemCreated(UUID.randomUUID(), siblingId, "alice", ts, 1, sibling));
            conn.commit();
            conn.setAutoCommit(true);
        }

        // 1. Stale version on child inside multi-node ItemDeleted -> throws ProjectionConflictException;
        //    rolling back the transaction leaves every row in the subtree intact in MySQL.
        ItemState staleChild = new ItemState(childId, rootId, "Child", new BigDecimal("20.00"), List.of(), Map.of(), 1L, ts);
        ItemDeleted conflictingSubtreeDelete = new ItemDeleted(
                UUID.randomUUID(),
                rootId,
                "carol",
                ts.plusSeconds(10),
                1,
                List.of(root, staleChild, grandChild)
        );

        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                ProjectionConflictException conflict = assertThrows(
                        ProjectionConflictException.class,
                        () -> dao.apply(conn, conflictingSubtreeDelete)
                );
                assertEquals(Optional.of(childId), conflict.itemId());
                assertEquals(OptionalLong.of(1L), conflict.expectedVersion());
                conn.rollback();
            } finally {
                conn.setAutoCommit(true);
            }
        }

        assertEquals(Optional.of(root), dao.findById(rootId));
        assertEquals(Optional.of(child), dao.findById(childId));
        assertEquals(Optional.of(grandChild), dao.findById(grandChildId));
        assertEquals(Optional.of(sibling), dao.findById(siblingId));

        // 2. Matching subtree versions delete root, child, and grandChild cleanly while preserving sibling.
        ItemDeleted validSubtreeDelete = new ItemDeleted(
                UUID.randomUUID(),
                rootId,
                "carol",
                ts.plusSeconds(20),
                1,
                List.of(root, child, grandChild)
        );
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.apply(conn, validSubtreeDelete);
            conn.commit();
            conn.setAutoCommit(true);
        }

        assertEquals(Optional.empty(), dao.findById(rootId));
        assertEquals(Optional.empty(), dao.findById(childId));
        assertEquals(Optional.empty(), dao.findById(grandChildId));
        assertEquals(Optional.of(sibling), dao.findById(siblingId));
    }

    @Test
    void conflictsOnDuplicateCreateMissingTargetAndStaleVersionThrowProjectionConflictException()
            throws Exception {
        ProjectionDao dao = new ProjectionDao(appDataSource);

        UUID itemId = UUID.fromString("01937f5e-4000-7000-8000-000000000099");
        UUID missingId = UUID.fromString("01937f5e-4000-7000-8000-000000000404");
        Instant ts0 = Instant.parse("2026-12-27T16:00:00.000000Z");
        Instant ts1 = Instant.parse("2026-12-27T16:01:00.000000Z");
        Instant ts2 = Instant.parse("2026-12-27T16:02:00.000000Z");

        ItemState v0 = new ItemState(itemId, null, "Item-v0", new BigDecimal("10.00"), List.of(), Map.of(), 0L, ts0);
        ItemState v1 = new ItemState(itemId, null, "Item-v1", new BigDecimal("20.00"), List.of(), Map.of(), 1L, ts1);
        ItemState v2 = new ItemState(itemId, null, "Item-v2", new BigDecimal("30.00"), List.of(), Map.of(), 2L, ts2);
        ItemState missingState = new ItemState(missingId, null, "Ghost", new BigDecimal("1.00"), List.of(), Map.of(), 0L, ts0);

        // Seed item at version 1.
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            dao.apply(conn, new ItemCreated(UUID.randomUUID(), itemId, "alice", ts1, 1, v1));
            conn.commit();
            conn.setAutoCommit(true);
        }

        // 1. Duplicate ItemCreated on existing BINARY(16) id -> MySQL 1062 -> ProjectionConflictException.
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                ProjectionConflictException dupConflict = assertThrows(
                        ProjectionConflictException.class,
                        () -> dao.apply(conn, new ItemCreated(UUID.randomUUID(), itemId, "bob", ts0, 1, v0))
                );
                assertEquals(Optional.of(itemId), dupConflict.itemId());
                conn.rollback();
            } finally {
                conn.setAutoCommit(true);
            }
        }
        assertEquals(v1, dao.findById(itemId).orElseThrow());

        // 2. Stale ItemUpdated (expects version 0 while MySQL holds version 1) -> 0 rows affected -> ProjectionConflictException.
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                ProjectionConflictException staleUpdate = assertThrows(
                        ProjectionConflictException.class,
                        () -> dao.apply(conn, new ItemUpdated(UUID.randomUUID(), itemId, "bob", ts2, 1, v0, v2))
                );
                assertEquals(Optional.of(itemId), staleUpdate.itemId());
                assertEquals(OptionalLong.of(0L), staleUpdate.expectedVersion());
                conn.rollback();
            } finally {
                conn.setAutoCommit(true);
            }
        }
        assertEquals(v1, dao.findById(itemId).orElseThrow());

        // 3. Missing-target ItemUpdated and ItemDeleted -> 0 rows affected -> ProjectionConflictException.
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                ItemState missingNext = new ItemState(missingId, null, "Ghost-v1", new BigDecimal("2.00"), List.of(), Map.of(), 1L, ts1);
                ProjectionConflictException missingUpdate = assertThrows(
                        ProjectionConflictException.class,
                        () -> dao.apply(conn, new ItemUpdated(UUID.randomUUID(), missingId, "bob", ts1, 1, missingState, missingNext))
                );
                assertEquals(Optional.of(missingId), missingUpdate.itemId());

                ProjectionConflictException missingDelete = assertThrows(
                        ProjectionConflictException.class,
                        () -> dao.apply(conn, new ItemDeleted(UUID.randomUUID(), missingId, "carol", ts1, 1, List.of(missingState)))
                );
                assertEquals(Optional.of(missingId), missingDelete.itemId());
                conn.rollback();
            } finally {
                conn.setAutoCommit(true);
            }
        }

        // 4. Stale ItemDeleted (expects version 0 while MySQL holds version 1) -> 0 rows affected -> ProjectionConflictException.
        try (Connection conn = appDataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                ProjectionConflictException staleDelete = assertThrows(
                        ProjectionConflictException.class,
                        () -> dao.apply(conn, new ItemDeleted(UUID.randomUUID(), itemId, "carol", ts2, 1, List.of(v0)))
                );
                assertEquals(Optional.of(itemId), staleDelete.itemId());
                assertEquals(OptionalLong.of(0L), staleDelete.expectedVersion());
                conn.rollback();
            } finally {
                conn.setAutoCommit(true);
            }
        }
        assertEquals(v1, dao.findById(itemId).orElseThrow());
    }

    private static String loadGrantScript() throws IOException {
        try (InputStream in = ProjectionDaoIntegrationTest.class.getResourceAsStream("/db/grants/mysql_grants.sql")) {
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
