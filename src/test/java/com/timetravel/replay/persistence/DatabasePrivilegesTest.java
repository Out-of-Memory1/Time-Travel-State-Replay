package com.timetravel.replay.persistence;

import com.timetravel.replay.config.DatabaseConfig;
import com.timetravel.replay.config.DatabaseMigration;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WBS 3.4 MySQL 8 Testcontainers privilege verification test.
 * Applies {@code db/grants/mysql_grants.sql} and verifies split least-privilege
 * grants for the application user and the snapshot maintenance user.
 *
 * <p>Skipped automatically when Docker is unavailable so offline unit/property runs pass cleanly.</p>
 */
@Testcontainers(disabledWithoutDocker = true)
class DatabasePrivilegesTest {

    private static final int ER_TABLEACCESS_DENIED_ERROR = 1142;

    private static final String APP_USER = "replay_app";
    private static final String APP_PASSWORD = "replay_app_test_pw";
    private static final String MAINTENANCE_USER = "replay_maint";
    private static final String MAINTENANCE_PASSWORD = "replay_maint_test_pw";

    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0");

    @BeforeAll
    static void migrateAndApplyGrants() throws Exception {
        DatabaseConfig adminConfig = new DatabaseConfig(
                MYSQL.getJdbcUrl(),
                MYSQL.getUsername(),
                MYSQL.getPassword()
        );
        try (HikariDataSource dataSource = adminConfig.createDataSource()) {
            assertTrue(DatabaseMigration.migrate(dataSource).success,
                    "Flyway V1-V3 migrations must succeed before applying grants");
        }

        String grantScript = loadGrantScript()
                .replace("{{DB_NAME}}", MYSQL.getDatabaseName())
                .replace("{{APP_USER}}", APP_USER)
                .replace("{{APP_PASSWORD}}", APP_PASSWORD)
                .replace("{{MAINTENANCE_USER}}", MAINTENANCE_USER)
                .replace("{{MAINTENANCE_PASSWORD}}", MAINTENANCE_PASSWORD);

        try (Connection rootConn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), "root", MYSQL.getPassword());
             Statement stmt = rootConn.createStatement()) {
            for (String statement : splitSqlStatements(grantScript)) {
                stmt.execute(statement);
            }
        }
    }

    @Test
    void appUserCanInsertAndReadAuditLogButCannotUpdateOrDelete() throws Exception {
        try (Connection conn = openConnection(APP_USER, APP_PASSWORD)) {
            byte[] commandId = uuidToBytes(UUID.randomUUID());
            byte[] targetId = uuidToBytes(UUID.randomUUID());
            Instant now = Instant.parse("2026-12-27T11:00:00.123456Z");
            long logId;

            try (PreparedStatement insert = conn.prepareStatement(
                    "INSERT INTO audit_log "
                            + "(command_id, entry_kind, ref_log_id, event_type, payload_version, "
                            + "target_id, actor_id, payload, created_at) "
                            + "VALUES (?, 'DO', NULL, 'item.created', 1, ?, 'priv-test', '{}', ?)",
                    Statement.RETURN_GENERATED_KEYS)) {
                insert.setBytes(1, commandId);
                insert.setBytes(2, targetId);
                insert.setTimestamp(3, Timestamp.from(now));
                assertEquals(1, insert.executeUpdate());

                try (ResultSet keys = insert.getGeneratedKeys()) {
                    assertTrue(keys.next(), "Generated log_id should be returned");
                    logId = keys.getLong(1);
                }
            }
            assertTrue(logId > 0, "log_id must be positive");

            try (PreparedStatement lastId = conn.prepareStatement("SELECT LAST_INSERT_ID()");
                 ResultSet rs = lastId.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(logId, rs.getLong(1), "LAST_INSERT_ID() should match inserted log_id");
            }

            try (PreparedStatement select = conn.prepareStatement(
                    "SELECT actor_id FROM audit_log WHERE log_id = ?")) {
                select.setLong(1, logId);
                try (ResultSet rs = select.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals("priv-test", rs.getString(1));
                }
            }

            SQLException updateEx = assertThrows(SQLException.class, () -> {
                try (PreparedStatement update = conn.prepareStatement(
                        "UPDATE audit_log SET actor_id = 'tampered' WHERE log_id = ?")) {
                    update.setLong(1, logId);
                    update.executeUpdate();
                }
            }, "UPDATE on audit_log must be denied for the app user");
            assertEquals(ER_TABLEACCESS_DENIED_ERROR, updateEx.getErrorCode());

            SQLException deleteEx = assertThrows(SQLException.class, () -> {
                try (PreparedStatement delete = conn.prepareStatement(
                        "DELETE FROM audit_log WHERE log_id = ?")) {
                    delete.setLong(1, logId);
                    delete.executeUpdate();
                }
            }, "DELETE on audit_log must be denied for the app user");
            assertEquals(ER_TABLEACCESS_DENIED_ERROR, deleteEx.getErrorCode());
        }
    }

    @Test
    void appUserHasCrudOnItemsProjection() throws Exception {
        try (Connection conn = openConnection(APP_USER, APP_PASSWORD)) {
            byte[] itemId = uuidToBytes(UUID.randomUUID());
            Instant now = Instant.parse("2026-12-27T11:05:00.000000Z");

            try (PreparedStatement insert = conn.prepareStatement(
                    "INSERT INTO items (id, name, payload, version, updated_at) VALUES (?, ?, ?, ?, ?)")) {
                insert.setBytes(1, itemId);
                insert.setString(2, "widget");
                insert.setString(3, "{}");
                insert.setLong(4, 1L);
                insert.setTimestamp(5, Timestamp.from(now));
                assertEquals(1, insert.executeUpdate());
            }

            try (PreparedStatement select = conn.prepareStatement(
                    "SELECT name, version FROM items WHERE id = ?")) {
                select.setBytes(1, itemId);
                try (ResultSet rs = select.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals("widget", rs.getString(1));
                    assertEquals(1L, rs.getLong(2));
                }
            }

            try (PreparedStatement update = conn.prepareStatement(
                    "UPDATE items SET name = ?, version = ? WHERE id = ? AND version = ?")) {
                update.setString(1, "widget-v2");
                update.setLong(2, 2L);
                update.setBytes(3, itemId);
                update.setLong(4, 1L);
                assertEquals(1, update.executeUpdate());
            }

            try (PreparedStatement delete = conn.prepareStatement(
                    "DELETE FROM items WHERE id = ?")) {
                delete.setBytes(1, itemId);
                assertEquals(1, delete.executeUpdate());
            }
        }
    }

    @Test
    void snapshotWritesAndRetentionDeletesAreSplitBetweenAppAndMaintenanceUsers() throws Exception {
        long lastLogId = 100L;
        Instant now = Instant.parse("2026-12-27T11:10:00.000000Z");
        byte[] stateHash = new byte[32];

        try (Connection appConn = openConnection(APP_USER, APP_PASSWORD)) {
            try (PreparedStatement insert = appConn.prepareStatement(
                    "INSERT INTO snapshots "
                            + "(last_log_id, format_version, state_blob, state_hash, undo_stack, redo_stack, created_at) "
                            + "VALUES (?, 1, ?, ?, '[]', '[]', ?)")) {
                insert.setLong(1, lastLogId);
                insert.setBytes(2, new byte[]{1, 2, 3});
                insert.setBytes(3, stateHash);
                insert.setTimestamp(4, Timestamp.from(now));
                assertEquals(1, insert.executeUpdate());
            }

            try (PreparedStatement select = appConn.prepareStatement(
                    "SELECT format_version FROM snapshots WHERE last_log_id = ?")) {
                select.setLong(1, lastLogId);
                try (ResultSet rs = select.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(1, rs.getInt(1));
                }
            }

            try (PreparedStatement update = appConn.prepareStatement(
                    "UPDATE snapshots SET format_version = 2 WHERE last_log_id = ?")) {
                update.setLong(1, lastLogId);
                assertEquals(1, update.executeUpdate());
            }

            SQLException appDeleteEx = assertThrows(SQLException.class, () -> {
                try (PreparedStatement delete = appConn.prepareStatement(
                        "DELETE FROM snapshots WHERE last_log_id = ?")) {
                    delete.setLong(1, lastLogId);
                    delete.executeUpdate();
                }
            }, "DELETE on snapshots must be denied for the app user");
            assertEquals(ER_TABLEACCESS_DENIED_ERROR, appDeleteEx.getErrorCode());
        }

        try (Connection maintConn = openConnection(MAINTENANCE_USER, MAINTENANCE_PASSWORD)) {
            SQLException maintAuditSelectEx = assertThrows(SQLException.class, () -> {
                try (PreparedStatement select = maintConn.prepareStatement("SELECT COUNT(*) FROM audit_log")) {
                    select.executeQuery();
                }
            }, "Maintenance user must not read audit_log");
            assertEquals(ER_TABLEACCESS_DENIED_ERROR, maintAuditSelectEx.getErrorCode());

            SQLException maintUpdateEx = assertThrows(SQLException.class, () -> {
                try (PreparedStatement update = maintConn.prepareStatement(
                        "UPDATE snapshots SET format_version = 3 WHERE last_log_id = ?")) {
                    update.setLong(1, lastLogId);
                    update.executeUpdate();
                }
            }, "Maintenance user must not update snapshots");
            assertEquals(ER_TABLEACCESS_DENIED_ERROR, maintUpdateEx.getErrorCode());

            try (PreparedStatement delete = maintConn.prepareStatement(
                    "DELETE FROM snapshots WHERE last_log_id = ?")) {
                delete.setLong(1, lastLogId);
                assertEquals(1, delete.executeUpdate());
            }
        }
    }

    private static Connection openConnection(String user, String password) throws SQLException {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), user, password);
    }

    private static String loadGrantScript() throws IOException {
        try (InputStream in = DatabasePrivilegesTest.class.getResourceAsStream("/db/grants/mysql_grants.sql")) {
            assertNotNull(in, "Expected /db/grants/mysql_grants.sql on the classpath");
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
        return java.util.Arrays.stream(cleaned.toString().split(";"))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toArray(String[]::new);
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }
}
