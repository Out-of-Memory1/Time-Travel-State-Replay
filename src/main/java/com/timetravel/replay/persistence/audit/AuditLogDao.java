package com.timetravel.replay.persistence.audit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.EventTypeRegistry;
import com.timetravel.replay.domain.events.EventUpcasterChain;
import com.timetravel.replay.serialization.CanonicalObjectMapper;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.Objects;
import java.util.Optional;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Data access object for the append-only {@code audit_log} table (WBS 3.5).
 *
 * <p>Invariants enforced:
 * <ul>
 *     <li><strong>{@code log_id} is the sole ordering key:</strong> {@link #readAfter(long)}
 *         streams rows strictly ordered by {@code log_id ASC}.</li>
 *     <li><strong>Append-only &amp; least-privilege compatible:</strong> only {@code INSERT}
 *         and {@code SELECT} statements are executed (never {@code UPDATE}, {@code DELETE}, or
 *         {@code ON DUPLICATE KEY UPDATE}), complying with {@code mysql_grants.sql}.</li>
 *     <li><strong>Idempotency awareness (WBS 3.1 / 4.5):</strong> when {@code append} encounters
 *         a duplicate {@code command_id} constraint violation, it resolves and returns the
 *         existing {@code log_id} on the same {@link Connection} without writing a new row.</li>
 *     <li><strong>Bounded-heap cursor streaming:</strong> {@link #readAfter(long)} prepares a
 *         forward-only, read-only {@link ResultSet} with a positive {@code fetchSize} so MySQL
 *         Connector/J ({@code useCursorFetch=true}) streams batches via server-side cursors.</li>
 *     <li><strong>Canonical formats:</strong> {@code LONGTEXT} canonical JSON payloads via
 *         {@link CanonicalObjectMapper#get()}, logical {@code event_type} names via
 *         {@link EventTypeRegistry} (never FQCNs), {@code BINARY(16)} big-endian UUIDs, and
 *         explicit UTC {@code DATETIME(6)} microsecond timestamps.</li>
 * </ul>
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains aligned with project conventions.
 */
public final class AuditLogDao {

    /**
     * Default server-side cursor batch size used by {@link #readAfter(long)} when
     * {@code useCursorFetch=true} is enabled on the MySQL Connector/J {@link DataSource}.
     */
    public static final int DEFAULT_CURSOR_FETCH_SIZE = 1_000;

    /**
     * Byte length of {@code BINARY(16)} UUID columns ({@code command_id}, {@code target_id}).
     */
    public static final int UUID_BINARY_LENGTH = 16;

    /**
     * Byte length of {@code BINARY(32)} SHA-256 columns ({@code prev_hash}, {@code row_hash}).
     */
    public static final int SHA256_BINARY_LENGTH = 32;

    /**
     * Maximum character length of {@code VARCHAR(64)} columns ({@code event_type}, {@code actor_id}).
     */
    public static final int MAX_VARCHAR_64_LENGTH = 64;

    private static final int MYSQL_ER_DUP_ENTRY = 1062;
    private static final String SQL_STATE_INTEGRITY_VIOLATION = "23000";
    private static final TimeZone UTC_TIME_ZONE = TimeZone.getTimeZone(ZoneOffset.UTC);

    private static final String SELECT_COLUMNS =
            "log_id, command_id, entry_kind, ref_log_id, event_type, payload_version, "
                    + "target_id, actor_id, payload, created_at, prev_hash, row_hash";

    private static final String INSERT_SQL =
            "INSERT INTO audit_log ("
                    + "command_id, entry_kind, ref_log_id, event_type, payload_version, "
                    + "target_id, actor_id, payload, created_at, prev_hash, row_hash"
                    + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String SELECT_LOG_ID_BY_COMMAND_ID_SQL =
            "SELECT log_id FROM audit_log WHERE command_id = ?";

    private static final String SELECT_LOG_ID_BY_COMMAND_ID_FOR_SHARE_SQL =
            "SELECT log_id FROM audit_log WHERE command_id = ? FOR SHARE";

    private static final String FIND_BY_ID_SQL =
            "SELECT " + SELECT_COLUMNS + " FROM audit_log WHERE log_id = ?";

    private static final String FIND_BY_COMMAND_ID_SQL =
            "SELECT " + SELECT_COLUMNS + " FROM audit_log WHERE command_id = ?";

    private static final String READ_AFTER_SQL =
            "SELECT " + SELECT_COLUMNS + " FROM audit_log WHERE log_id > ? ORDER BY log_id ASC";

    private static final int COL_LOG_ID = 1;
    private static final int COL_COMMAND_ID = 2;
    private static final int COL_ENTRY_KIND = 3;
    private static final int COL_REF_LOG_ID = 4;
    private static final int COL_EVENT_TYPE = 5;
    private static final int COL_PAYLOAD_VERSION = 6;
    private static final int COL_TARGET_ID = 7;
    private static final int COL_ACTOR_ID = 8;
    private static final int COL_PAYLOAD = 9;
    private static final int COL_CREATED_AT = 10;
    private static final int COL_PREV_HASH = 11;
    private static final int COL_ROW_HASH = 12;

    private final DataSource dataSource;
    private final EventUpcasterChain upcasterChain;
    private final int cursorFetchSize;

    /**
     * Creates an {@link AuditLogDao} backed by {@code dataSource},
     * {@link EventUpcasterChain#defaultChain()}, and {@link #DEFAULT_CURSOR_FETCH_SIZE}.
     */
    public AuditLogDao(DataSource dataSource) {
        this(dataSource, EventUpcasterChain.defaultChain(), DEFAULT_CURSOR_FETCH_SIZE);
    }

    /**
     * Creates an {@link AuditLogDao} backed by {@code dataSource}, the supplied
     * {@link EventUpcasterChain}, and {@link #DEFAULT_CURSOR_FETCH_SIZE}.
     */
    public AuditLogDao(DataSource dataSource, EventUpcasterChain upcasterChain) {
        this(dataSource, upcasterChain, DEFAULT_CURSOR_FETCH_SIZE);
    }

    /**
     * Creates an {@link AuditLogDao} with an explicit positive server-side cursor
     * {@code cursorFetchSize}.
     *
     * @throws NullPointerException     if {@code dataSource} or {@code upcasterChain} is {@code null}
     * @throws IllegalArgumentException if {@code cursorFetchSize <= 0}
     */
    public AuditLogDao(DataSource dataSource, EventUpcasterChain upcasterChain, int cursorFetchSize) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.upcasterChain = Objects.requireNonNull(upcasterChain, "upcasterChain must not be null");
        if (cursorFetchSize <= 0) {
            throw new IllegalArgumentException(
                    "cursorFetchSize must be > 0 for MySQL cursor fetch, got: " + cursorFetchSize
            );
        }
        this.cursorFetchSize = cursorFetchSize;
    }

    /**
     * Returns the {@link EventUpcasterChain} used to deserialize and upgrade stored payloads.
     */
    public EventUpcasterChain upcasterChain() {
        return upcasterChain;
    }

    /**
     * Returns the {@link EventTypeRegistry} used to map events to logical names.
     */
    public EventTypeRegistry eventTypeRegistry() {
        return upcasterChain.registry();
    }

    /**
     * Returns the configured positive JDBC cursor fetch size for {@link #readAfter(long)}.
     */
    public int cursorFetchSize() {
        return cursorFetchSize;
    }

    /**
     * Appends {@code entry} to {@code audit_log} within the caller's open transaction
     * on {@code conn} and returns its {@code log_id} (WBS 3.5, 4.5, 5.2).
     *
     * <p>The supplied {@link Connection} is never committed, rolled back, or closed by
     * this method. If {@code entry.commandId()} already exists in {@code audit_log},
     * no new row is written and the original {@code log_id} is returned using only
     * {@code SELECT} privileges.
     *
     * @param conn  caller-managed JDBC connection
     * @param entry immutable entry to append
     * @return generated {@code log_id} (or existing {@code log_id} on duplicate {@code command_id})
     * @throws NullPointerException     if {@code conn} or {@code entry} is {@code null}
     * @throws IllegalArgumentException if {@code entry.event()} is not registered in
     *                                  {@link #eventTypeRegistry()} or violates column bounds
     * @throws SQLException             if a database error occurs
     */
    public long append(Connection conn, NewAuditLogEntry entry) throws SQLException {
        Objects.requireNonNull(conn, "conn must not be null");
        Objects.requireNonNull(entry, "entry must not be null");

        Event event = entry.event();
        String logicalEventType = upcasterChain.registry().logicalNameOf(event);
        if (logicalEventType.length() > MAX_VARCHAR_64_LENGTH) {
            throw new IllegalArgumentException(
                    "Logical event_type length must be <= " + MAX_VARCHAR_64_LENGTH
                            + ", got: " + logicalEventType.length()
            );
        }
        int currentVersion = upcasterChain.currentVersionOf(logicalEventType);
        if (event.payloadVersion() > currentVersion) {
            throw new IllegalArgumentException(
                    "Unsupported future payloadVersion " + event.payloadVersion()
                            + " for logical event type '" + logicalEventType
                            + "'; current version is " + currentVersion
            );
        }

        String canonicalPayload = serializeCanonicalPayload(event);
        byte[] commandIdBytes = uuidToBytes(entry.commandId());
        byte[] targetIdBytes = uuidToBytes(event.targetId());

        try (PreparedStatement ps = conn.prepareStatement(INSERT_SQL, Statement.RETURN_GENERATED_KEYS)) {
            ps.setBytes(1, commandIdBytes);
            ps.setString(2, entry.entryKind().name());
            if (entry.refLogId() == null) {
                ps.setNull(3, Types.BIGINT);
            } else {
                ps.setLong(3, entry.refLogId());
            }
            ps.setString(4, logicalEventType);
            ps.setInt(5, event.payloadVersion());
            ps.setBytes(6, targetIdBytes);
            ps.setString(7, event.actorId());
            ps.setString(8, canonicalPayload);
            ps.setTimestamp(9, Timestamp.from(entry.createdAt()), utcCalendar());

            byte[] prevHash = entry.prevHash();
            if (prevHash == null) {
                ps.setNull(10, Types.BINARY);
            } else {
                ps.setBytes(10, prevHash);
            }

            byte[] rowHash = entry.rowHash();
            if (rowHash == null) {
                ps.setNull(11, Types.BINARY);
            } else {
                ps.setBytes(11, rowHash);
            }

            ps.executeUpdate();

            try (ResultSet keys = ps.getGeneratedKeys()) {
                if (!keys.next()) {
                    throw new SQLException("INSERT into audit_log succeeded without returning a generated log_id");
                }
                long generatedLogId = keys.getLong(1);
                if (keys.wasNull() || generatedLogId <= 0) {
                    throw new SQLException(
                            "Expected positive generated log_id from audit_log, got: " + generatedLogId
                    );
                }
                return generatedLogId;
            }
        } catch (SQLException e) {
            if (hasIntegrityViolationCause(e)) {
                Optional<Long> existingLogId = findExistingLogIdByCommandId(conn, commandIdBytes);
                if (existingLogId.isPresent()) {
                    return existingLogId.get();
                }
            }
            throw e;
        }
    }

    /**
     * Looks up a single {@code audit_log} row by primary key {@code logId} using
     * a pooled connection from the configured {@link DataSource} (WBS 3.5).
     *
     * @param logId positive {@code log_id} ({@code >= 1})
     * @return matching {@link AuditLogEntry}, or {@link Optional#empty()} if not found
     * @throws IllegalArgumentException if {@code logId <= 0}
     * @throws SQLException             if a database error occurs
     */
    public Optional<AuditLogEntry> findById(long logId) throws SQLException {
        validatePositiveLogId(logId);
        try (Connection conn = dataSource.getConnection()) {
            return findById(conn, logId);
        }
    }

    /**
     * Looks up a single {@code audit_log} row by primary key {@code logId} on the
     * caller-supplied {@link Connection} (leaving {@code conn} open).
     *
     * @param conn  caller-managed JDBC connection
     * @param logId positive {@code log_id} ({@code >= 1})
     * @return matching {@link AuditLogEntry}, or {@link Optional#empty()} if not found
     * @throws NullPointerException     if {@code conn} is {@code null}
     * @throws IllegalArgumentException if {@code logId <= 0}
     * @throws SQLException             if a database error occurs
     */
    public Optional<AuditLogEntry> findById(Connection conn, long logId) throws SQLException {
        Objects.requireNonNull(conn, "conn must not be null");
        validatePositiveLogId(logId);

        try (PreparedStatement ps = conn.prepareStatement(FIND_BY_ID_SQL)) {
            ps.setLong(1, logId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(mapRow(rs));
            }
        }
    }

    /**
     * Looks up a single {@code audit_log} row by its idempotency key {@code commandId}
     * using a pooled connection from the configured {@link DataSource} (WBS 3.1, 4.5).
     *
     * @param commandId non-null command UUID
     * @return matching {@link AuditLogEntry}, or {@link Optional#empty()} if not found
     * @throws NullPointerException if {@code commandId} is {@code null}
     * @throws SQLException         if a database error occurs
     */
    public Optional<AuditLogEntry> findByCommandId(UUID commandId) throws SQLException {
        Objects.requireNonNull(commandId, "commandId must not be null");
        try (Connection conn = dataSource.getConnection()) {
            return findByCommandId(conn, commandId);
        }
    }

    /**
     * Looks up a single {@code audit_log} row by its idempotency key {@code commandId}
     * on the caller-supplied {@link Connection} (leaving {@code conn} open).
     *
     * @param conn      caller-managed JDBC connection
     * @param commandId non-null command UUID
     * @return matching {@link AuditLogEntry}, or {@link Optional#empty()} if not found
     * @throws NullPointerException if {@code conn} or {@code commandId} is {@code null}
     * @throws SQLException         if a database error occurs
     */
    public Optional<AuditLogEntry> findByCommandId(Connection conn, UUID commandId) throws SQLException {
        Objects.requireNonNull(conn, "conn must not be null");
        Objects.requireNonNull(commandId, "commandId must not be null");

        try (PreparedStatement ps = conn.prepareStatement(FIND_BY_COMMAND_ID_SQL)) {
            ps.setBytes(1, uuidToBytes(commandId));
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(mapRow(rs));
            }
        }
    }

    /**
     * Streams {@code audit_log} rows with {@code log_id > logId} in strict ascending
     * {@code log_id} order using server-side cursor fetching ({@code ResultSet.TYPE_FORWARD_ONLY},
     * {@code ResultSet.CONCUR_READ_ONLY}, and positive {@code fetchSize}) so large logs
     * keep JVM heap usage bounded (WBS 3.5, 6.1).
     *
     * <p>Pass {@code 0L} (the genesis sentinel) to stream from the start of the audit log.
     *
     * <p><strong>Resource management:</strong> Callers <em>must</em> close the returned
     * {@link Stream} (preferably via {@code try-with-resources}) so the underlying
     * {@link ResultSet}, {@link PreparedStatement}, and pooled {@link Connection} are
     * promptly released.
     *
     * @param logId lower bound ({@code >= 0}); rows strictly greater than {@code logId} are streamed
     * @return sequential, ordered {@link Stream} of {@link AuditLogEntry} items
     * @throws IllegalArgumentException if {@code logId < 0}
     * @throws SQLException             if opening the cursor query fails
     */
    public Stream<AuditLogEntry> readAfter(long logId) throws SQLException {
        validateNonNegativeAfterLogId(logId);

        Connection conn = dataSource.getConnection();
        try {
            return openCursorStream(conn, logId, true);
        } catch (Throwable t) {
            closeQuietlyWithSuppressed(conn, t);
            throw t;
        }
    }

    /**
     * Streams {@code audit_log} rows with {@code log_id > logId} in strict ascending
     * {@code log_id} order on a caller-supplied {@link Connection}.
     *
     * <p>Closing the returned {@link Stream} closes the underlying {@link ResultSet}
     * and {@link PreparedStatement} while leaving the caller's {@code conn} open.
     *
     * @param conn  caller-managed JDBC connection
     * @param logId lower bound ({@code >= 0}); rows strictly greater than {@code logId} are streamed
     * @return sequential, ordered {@link Stream} of {@link AuditLogEntry} items
     * @throws NullPointerException     if {@code conn} is {@code null}
     * @throws IllegalArgumentException if {@code logId < 0}
     * @throws SQLException             if opening the cursor query fails
     */
    public Stream<AuditLogEntry> readAfter(Connection conn, long logId) throws SQLException {
        Objects.requireNonNull(conn, "conn must not be null");
        validateNonNegativeAfterLogId(logId);
        return openCursorStream(conn, logId, false);
    }

    /**
     * Encodes a {@link UUID} into a big-endian 16-byte array suitable for
     * MySQL {@code BINARY(16)} storage (preserving lexicographical timestamp
     * order for UUIDv7 identifiers).
     *
     * @throws NullPointerException if {@code uuid} is {@code null}
     */
    public static byte[] uuidToBytes(UUID uuid) {
        Objects.requireNonNull(uuid, "uuid must not be null");
        ByteBuffer buffer = ByteBuffer.allocate(UUID_BINARY_LENGTH);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }

    /**
     * Decodes a big-endian 16-byte MySQL {@code BINARY(16)} value back into a {@link UUID}.
     *
     * @throws NullPointerException     if {@code bytes} is {@code null}
     * @throws IllegalArgumentException if {@code bytes.length != 16}
     */
    public static UUID bytesToUuid(byte[] bytes) {
        return bytesToUuid(bytes, "uuid");
    }

    private Stream<AuditLogEntry> openCursorStream(
            Connection conn,
            long afterLogId,
            boolean closeConnectionOnStreamClose
    ) throws SQLException {
        PreparedStatement ps = conn.prepareStatement(
                READ_AFTER_SQL,
                ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY
        );
        ResultSet rs = null;
        try {
            ps.setFetchSize(cursorFetchSize);
            ps.setLong(1, afterLogId);
            rs = ps.executeQuery();
        } catch (Throwable t) {
            if (rs != null) {
                closeQuietlyWithSuppressed(rs, t);
            }
            closeQuietlyWithSuppressed(ps, t);
            throw t;
        }

        CursorSpliterator spliterator = new CursorSpliterator(
                afterLogId,
                rs,
                ps,
                closeConnectionOnStreamClose ? conn : null
        );
        return StreamSupport.stream(spliterator, false)
                .onClose(spliterator::closeOnStreamClose);
    }

    private AuditLogEntry mapRow(ResultSet rs) throws SQLException {
        long logId = rs.getLong(COL_LOG_ID);
        if (rs.wasNull() || logId <= 0) {
            throw new SQLException("Invalid audit_log.log_id value: " + logId);
        }

        UUID commandId = bytesToUuid(rs.getBytes(COL_COMMAND_ID), "command_id");
        EntryKind entryKind = EntryKind.fromDatabaseValue(rs.getString(COL_ENTRY_KIND));

        long rawRefLogId = rs.getLong(COL_REF_LOG_ID);
        Long refLogId = rs.wasNull() ? null : rawRefLogId;

        String eventType = rs.getString(COL_EVENT_TYPE);
        int payloadVersion = rs.getInt(COL_PAYLOAD_VERSION);
        if (rs.wasNull()) {
            throw new SQLException("audit_log.payload_version must not be NULL for log_id " + logId);
        }

        UUID targetId = bytesToUuid(rs.getBytes(COL_TARGET_ID), "target_id");
        String actorId = rs.getString(COL_ACTOR_ID);
        String payload = rs.getString(COL_PAYLOAD);

        Timestamp createdAtTs = rs.getTimestamp(COL_CREATED_AT, utcCalendar());
        if (createdAtTs == null) {
            throw new SQLException("audit_log.created_at must not be NULL for log_id " + logId);
        }
        Instant createdAt = createdAtTs.toInstant().truncatedTo(ChronoUnit.MICROS);

        byte[] prevHash = rs.getBytes(COL_PREV_HASH);
        byte[] rowHash = rs.getBytes(COL_ROW_HASH);

        Event event = upcasterChain.deserialize(eventType, payloadVersion, payload);

        return new AuditLogEntry(
                logId,
                commandId,
                entryKind,
                refLogId,
                eventType,
                payloadVersion,
                targetId,
                actorId,
                payload,
                createdAt,
                prevHash,
                rowHash,
                event
        );
    }

    private static Optional<Long> findExistingLogIdByCommandId(Connection conn, byte[] commandIdBytes)
            throws SQLException {
        Optional<Long> snapshotRead = queryLogIdByCommandId(conn, SELECT_LOG_ID_BY_COMMAND_ID_SQL, commandIdBytes);
        if (snapshotRead.isPresent()) {
            return snapshotRead;
        }
        // Under InnoDB REPEATABLE READ, if another connection committed command_id after this
        // transaction established an earlier MVCC read view, a locking shared read (requiring
        // only SELECT privilege) observes the latest committed row.
        try {
            return queryLogIdByCommandId(conn, SELECT_LOG_ID_BY_COMMAND_ID_FOR_SHARE_SQL, commandIdBytes);
        } catch (SQLException ignored) {
            return Optional.empty();
        }
    }

    private static Optional<Long> queryLogIdByCommandId(
            Connection conn,
            String sql,
            byte[] commandIdBytes
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, commandIdBytes);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                long existingLogId = rs.getLong(1);
                if (rs.wasNull() || existingLogId <= 0) {
                    throw new SQLException(
                            "Invalid existing audit_log.log_id for duplicate command_id: " + existingLogId
                    );
                }
                return Optional.of(existingLogId);
            }
        }
    }

    private static boolean hasIntegrityViolationCause(SQLException error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof SQLException sqlEx) {
                if (sqlEx.getErrorCode() == MYSQL_ER_DUP_ENTRY
                        || SQL_STATE_INTEGRITY_VIOLATION.equals(sqlEx.getSQLState())
                        || sqlEx instanceof SQLIntegrityConstraintViolationException) {
                    return true;
                }
                SQLException next = sqlEx.getNextException();
                if (next != null && next != current.getCause()) {
                    if (hasIntegrityViolationCause(next)) {
                        return true;
                    }
                }
            }
            current = current.getCause();
        }
        return false;
    }

    private static String serializeCanonicalPayload(Event event) {
        try {
            return CanonicalObjectMapper.get().writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(
                    "Failed to serialize " + event.getClass().getSimpleName()
                            + " to canonical JSON: " + e.getOriginalMessage(),
                    e
            );
        }
    }

    private static UUID bytesToUuid(byte[] bytes, String columnName) {
        Objects.requireNonNull(bytes, columnName + " bytes must not be null");
        if (bytes.length != UUID_BINARY_LENGTH) {
            throw new IllegalArgumentException(
                    columnName + " must be " + UUID_BINARY_LENGTH
                            + " bytes (BINARY(16)), got: " + bytes.length
            );
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        long mostSigBits = buffer.getLong();
        long leastSigBits = buffer.getLong();
        return new UUID(mostSigBits, leastSigBits);
    }

    private static Calendar utcCalendar() {
        return Calendar.getInstance(UTC_TIME_ZONE);
    }

    private static void validatePositiveLogId(long logId) {
        if (logId <= 0) {
            throw new IllegalArgumentException("logId must be > 0, got: " + logId);
        }
    }

    private static void validateNonNegativeAfterLogId(long logId) {
        if (logId < 0) {
            throw new IllegalArgumentException("logId must be >= 0, got: " + logId);
        }
    }

    private static void closeQuietlyWithSuppressed(AutoCloseable resource, Throwable primary) {
        try {
            resource.close();
        } catch (Exception closeFailure) {
            primary.addSuppressed(closeFailure);
        }
    }

    private final class CursorSpliterator extends Spliterators.AbstractSpliterator<AuditLogEntry> {

        private static final int CHARACTERISTICS =
                Spliterator.ORDERED | Spliterator.NONNULL | Spliterator.IMMUTABLE | Spliterator.DISTINCT;

        private final long afterLogId;
        private final ResultSet rs;
        private final PreparedStatement ps;
        private final Connection ownedConnection;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private long lastSeenLogId;

        private CursorSpliterator(
                long afterLogId,
                ResultSet rs,
                PreparedStatement ps,
                Connection ownedConnection
        ) {
            super(Long.MAX_VALUE, CHARACTERISTICS);
            this.afterLogId = afterLogId;
            this.rs = rs;
            this.ps = ps;
            this.ownedConnection = ownedConnection;
            this.lastSeenLogId = afterLogId;
        }

        @Override
        public boolean tryAdvance(Consumer<? super AuditLogEntry> action) {
            Objects.requireNonNull(action, "action must not be null");
            if (closed.get()) {
                return false;
            }

            AuditLogEntry entry;
            try {
                if (!rs.next()) {
                    closeResources();
                    return false;
                }
                entry = mapRow(rs);
                if (entry.logId() <= lastSeenLogId) {
                    throw new IllegalStateException(
                            "Non-monotonic audit_log order detected: log_id " + entry.logId()
                                    + " followed log_id " + lastSeenLogId
                    );
                }
                lastSeenLogId = entry.logId();
            } catch (SQLException e) {
                IllegalStateException failure = new IllegalStateException(
                        "Failed while streaming audit_log after log_id " + afterLogId,
                        e
                );
                closeResourcesWithSuppressed(failure);
                throw failure;
            } catch (RuntimeException | Error e) {
                closeResourcesWithSuppressed(e);
                throw e;
            }

            action.accept(entry);
            return true;
        }

        private void closeOnStreamClose() {
            try {
                closeResources();
            } catch (SQLException e) {
                throw new IllegalStateException(
                        "Failed to close audit_log cursor resources after log_id " + afterLogId,
                        e
                );
            }
        }

        private void closeResources() throws SQLException {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            SQLException firstError = null;
            try {
                rs.close();
            } catch (SQLException e) {
                firstError = e;
            }
            try {
                ps.close();
            } catch (SQLException e) {
                if (firstError == null) {
                    firstError = e;
                } else {
                    firstError.addSuppressed(e);
                }
            }
            if (ownedConnection != null) {
                try {
                    ownedConnection.close();
                } catch (SQLException e) {
                    if (firstError == null) {
                        firstError = e;
                    } else {
                        firstError.addSuppressed(e);
                    }
                }
            }
            if (firstError != null) {
                throw firstError;
            }
        }

        private void closeResourcesWithSuppressed(Throwable primary) {
            try {
                closeResources();
            } catch (Exception closeFailure) {
                primary.addSuppressed(closeFailure);
            }
        }
    }
}
