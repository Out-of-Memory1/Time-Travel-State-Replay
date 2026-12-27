package com.timetravel.replay.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Properties;

/**
 * Database connection configuration separating the pooled {@link HikariDataSource}
 * for normal reads/writes from the dedicated non-pooled {@link Connection} used
 * strictly for the MySQL {@code GET_LOCK} writer lease.
 */
public final class DatabaseConfig {

    public static final String DEFAULT_POOL_NAME = "replay-engine-pool";
    public static final int DEFAULT_MAX_POOL_SIZE = 10;

    static final String PROP_CONNECTION_TIME_ZONE = "connectionTimeZone";
    static final String PROP_PRESERVE_INSTANTS = "preserveInstants";
    static final String PROP_USE_CURSOR_FETCH = "useCursorFetch";
    static final String PROP_REWRITE_BATCHED_STATEMENTS = "rewriteBatchedStatements";

    private static final long DEFAULT_CONNECTION_TIMEOUT_MS = 30_000L;
    private static final long DEFAULT_IDLE_TIMEOUT_MS = 600_000L;
    private static final long DEFAULT_MAX_LIFETIME_MS = 1_800_000L;
    private static final long DEFAULT_KEEPALIVE_TIME_MS = 300_000L;

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final int maxPoolSize;
    private final String poolName;

    public DatabaseConfig(String jdbcUrl, String username, String password) {
        this(jdbcUrl, username, password, DEFAULT_MAX_POOL_SIZE, DEFAULT_POOL_NAME);
    }

    public DatabaseConfig(
            String jdbcUrl,
            String username,
            String password,
            int maxPoolSize,
            String poolName
    ) {
        this.jdbcUrl = requireNonBlank(jdbcUrl, "jdbcUrl");
        this.username = Objects.requireNonNull(username, "username must not be null");
        this.password = Objects.requireNonNull(password, "password must not be null");
        if (maxPoolSize <= 0) {
            throw new IllegalArgumentException("maxPoolSize must be positive, got: " + maxPoolSize);
        }
        this.maxPoolSize = maxPoolSize;
        this.poolName = requireNonBlank(poolName, "poolName");
    }

    /**
     * Builds a new pooled {@link HikariDataSource} for normal transactional writes
     * and read-only replay/time-travel queries.
     *
     * <p>Do <strong>not</strong> acquire the single-writer {@code GET_LOCK} lease
     * from this pool; use {@link #openLeaseConnection()} instead so the lease
     * session is never recycled or returned to the pool.
     */
    public HikariDataSource createDataSource() {
        HikariConfig config = new HikariConfig();
        config.setPoolName(poolName);
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(maxPoolSize);
        config.setConnectionTimeout(DEFAULT_CONNECTION_TIMEOUT_MS);
        config.setIdleTimeout(DEFAULT_IDLE_TIMEOUT_MS);
        config.setMaxLifetime(DEFAULT_MAX_LIFETIME_MS);
        config.setKeepaliveTime(DEFAULT_KEEPALIVE_TIME_MS);

        Properties connectorProps = pooledConnectorProperties();
        connectorProps.forEach((key, value) -> config.addDataSourceProperty(key.toString(), value));

        return new HikariDataSource(config);
    }

    /**
     * Opens a dedicated, non-pooled JDBC {@link Connection} strictly for holding
     * the MySQL {@code GET_LOCK} single-writer lease.
     *
     * <p>Because this connection bypasses HikariCP, closing it terminates the
     * underlying MySQL session (releasing the advisory lock) and it is never
     * returned to or recycled by the connection pool.
     */
    public Connection openLeaseConnection() throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", username);
        props.setProperty("password", password);
        props.setProperty(PROP_CONNECTION_TIME_ZONE, "UTC");
        props.setProperty(PROP_PRESERVE_INSTANTS, "true");
        return DriverManager.getConnection(jdbcUrl, props);
    }

    public String getJdbcUrl() {
        return jdbcUrl;
    }

    public String getUsername() {
        return username;
    }

    public int getMaxPoolSize() {
        return maxPoolSize;
    }

    public String getPoolName() {
        return poolName;
    }

    private static Properties pooledConnectorProperties() {
        Properties props = new Properties();
        props.setProperty(PROP_CONNECTION_TIME_ZONE, "UTC");
        props.setProperty(PROP_PRESERVE_INSTANTS, "true");
        props.setProperty(PROP_USE_CURSOR_FETCH, "true");
        props.setProperty(PROP_REWRITE_BATCHED_STATEMENTS, "true");
        return props;
    }

    private static String requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be null or blank");
        }
        return value;
    }
}
