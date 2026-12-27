package com.timetravel.replay;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.timetravel.replay.config.DatabaseConfig;
import com.timetravel.replay.config.DatabaseMigration;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.api.output.MigrateResult;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WBS 1.5 MySQL 8 Testcontainers smoke test verifying migrations,
 * pooled vs. lease connection separation, and canonical JSON round-trips.
 */
@Testcontainers
class FoundationSmokeTest {

    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0");

    private static DatabaseConfig databaseConfig() {
        return new DatabaseConfig(
                MYSQL.getJdbcUrl(),
                MYSQL.getUsername(),
                MYSQL.getPassword()
        );
    }

    private static MigrateResult initialMigration;

    @BeforeAll
    static void migrateOnce() {
        try (HikariDataSource dataSource = databaseConfig().createDataSource()) {
            initialMigration = DatabaseMigration.migrate(dataSource);
        }
        assertTrue(initialMigration.success, "Initial Flyway migration should succeed");
        assertEquals(3, initialMigration.migrationsExecuted,
                "Expected V1, V2, and V3 migrations to execute on fresh MySQL 8 container");
    }

    @Test
    void migrationsApplyCleanlyAndTablesExist() throws Exception {
        DatabaseConfig config = databaseConfig();
        try (HikariDataSource dataSource = config.createDataSource()) {
            MigrateResult repeatResult = DatabaseMigration.migrate(dataSource);
            assertTrue(repeatResult.success, "Repeat Flyway migration should succeed");
            assertEquals(0, repeatResult.migrationsExecuted,
                    "Schema should already be up to date after initial migration");

            Set<String> tables = new HashSet<>();
            try (Connection conn = dataSource.getConnection();
                 PreparedStatement ps = conn.prepareStatement(
                         "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()");
                 ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    tables.add(rs.getString(1));
                }
            }

            assertTrue(tables.contains("audit_log"), "audit_log table should exist");
            assertTrue(tables.contains("snapshots"), "snapshots table should exist");
            assertTrue(tables.contains("items"), "items table should exist");
        }
    }

    @Test
    void pooledDataSourceAndLeaseConnectionWorkSeparately() throws Exception {
        DatabaseConfig config = databaseConfig();
        String lockName = "engine_writer_smoke";

        try (HikariDataSource dataSource = config.createDataSource();
             Connection pooledConn = dataSource.getConnection();
             Connection leaseConn = config.openLeaseConnection()) {

            assertFalse(pooledConn.isClosed());
            assertFalse(leaseConn.isClosed());

            long pooledId = queryLong(pooledConn, "SELECT CONNECTION_ID()");
            long leaseId = queryLong(leaseConn, "SELECT CONNECTION_ID()");
            assertNotEquals(pooledId, leaseId, "Lease connection must be a distinct MySQL session");

            assertEquals(1L, queryLong(leaseConn, "SELECT GET_LOCK('" + lockName + "', 0)"));
            assertEquals(0L, queryLong(pooledConn, "SELECT GET_LOCK('" + lockName + "', 0)"));
            assertEquals(1L, queryLong(leaseConn, "SELECT RELEASE_LOCK('" + lockName + "')"));
        }
    }

    @Test
    void canonicalJsonRoundTripsThroughLiveAuditLog() throws Exception {
        DatabaseConfig config = databaseConfig();
        ObjectMapper mapper = CanonicalObjectMapper.get();

        Instant occurredAt = Instant.parse("2026-12-27T06:18:45.123456Z")
                .truncatedTo(ChronoUnit.MICROS);
        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("zeta", "last");
        attrs.put("alpha", "first");
        SamplePayload original = new SamplePayload(
                "widget",
                new BigDecimal("19.95"),
                occurredAt,
                attrs
        );

        String canonicalJson = mapper.writeValueAsString(original);
        assertEquals(
                "{\"amount\":19.95,\"attributes\":{\"alpha\":\"first\",\"zeta\":\"last\"},"
                        + "\"name\":\"widget\",\"occurredAt\":\"2026-12-27T06:18:45.123456Z\"}",
                canonicalJson
        );

        try (HikariDataSource dataSource = config.createDataSource()) {
            byte[] commandId = uuidToBytes(UUID.randomUUID());
            byte[] targetId = uuidToBytes(UUID.randomUUID());
            String storedJson;

            try (Connection conn = dataSource.getConnection()) {
                try (PreparedStatement insert = conn.prepareStatement(
                        "INSERT INTO audit_log "
                                + "(command_id, entry_kind, ref_log_id, event_type, payload_version, "
                                + "target_id, actor_id, payload, created_at) "
                                + "VALUES (?, 'DO', NULL, 'item.created', 1, ?, 'smoke-test', ?, ?)")) {
                    insert.setBytes(1, commandId);
                    insert.setBytes(2, targetId);
                    insert.setString(3, canonicalJson);
                    insert.setTimestamp(4, Timestamp.from(occurredAt));
                    insert.executeUpdate();
                }

                try (PreparedStatement select = conn.prepareStatement(
                        "SELECT payload FROM audit_log WHERE command_id = ?")) {
                    select.setBytes(1, commandId);
                    try (ResultSet rs = select.executeQuery()) {
                        assertTrue(rs.next(), "Inserted audit_log row should be readable");
                        storedJson = rs.getString(1);
                    }
                }
            }

            assertEquals(canonicalJson, storedJson, "LONGTEXT must preserve canonical JSON byte-for-byte");

            SamplePayload roundTripped = mapper.readValue(storedJson, SamplePayload.class);
            assertEquals(original, roundTripped);

            String withUnknown = canonicalJson.substring(0, canonicalJson.length() - 1)
                    + ",\"futureField\":\"ignored\"}";
            assertEquals(original, mapper.readValue(withUnknown, SamplePayload.class));
        }
    }

    private static long queryLong(Connection conn, String sql) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            assertTrue(rs.next(), "Query returned no rows: " + sql);
            return rs.getLong(1);
        }
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }

    record SamplePayload(
            String name,
            BigDecimal amount,
            Instant occurredAt,
            Map<String, Object> attributes
    ) {
    }
}
