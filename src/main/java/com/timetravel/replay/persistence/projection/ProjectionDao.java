package com.timetravel.replay.persistence.projection;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
import com.timetravel.replay.serialization.StateHasher;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;

/**
 * Data access object for the materialized {@code items} read-model projection
 * table defined in {@code V3__projection.sql} (WBS 3.3, 3.7).
 *
 * <p>Invariants enforced:
 * <ul>
 *     <li><strong>Optimistic concurrency:</strong> updates and deletes execute
 *         {@code WHERE id = ? AND version = ?} against the event's captured pre-image
 *         version and throw {@link ProjectionConflictException} (distinct from
 *         {@link SQLException}) whenever {@code 0} rows are affected; duplicate
 *         primary-key collisions on {@link ItemCreated} likewise throw
 *         {@link ProjectionConflictException}.</li>
 *     <li><strong>Caller-owned transactions:</strong> {@link #apply(Connection, Event)}
 *         participates in the caller's open transaction on {@code conn} and never commits,
 *         rolls back, or closes {@code conn} (WBS 5.2).</li>
 *     <li><strong>Deterministic replay &amp; canonical formats:</strong> uses app-generated
 *         big-endian {@code BINARY(16)} UUID primary keys, canonical {@code LONGTEXT}
 *         {@link ItemState} JSON produced via {@link StateHasher#canonicalJson(ItemState)}
 *         ({@link CanonicalObjectMapper#get()}), and explicit app-frozen UTC
 *         {@code DATETIME(6)} microsecond timestamps — with no {@code AUTO_INCREMENT},
 *         no {@code CURRENT_TIMESTAMP}, and no database triggers.</li>
 *     <li><strong>Least-privilege SQL discipline:</strong> executes only {@code SELECT},
 *         {@code INSERT}, {@code UPDATE}, and {@code DELETE} statements on {@code items},
 *         complying with the runtime application grants in {@code mysql_grants.sql}.</li>
 * </ul>
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains aligned with project conventions.
 */
public final class ProjectionDao {

    /**
     * Byte length of the {@code items.id} {@code BINARY(16)} primary-key column.
     */
    public static final int UUID_BINARY_LENGTH = 16;

    /**
     * Maximum character length of the {@code items.name} {@code VARCHAR(255)} column.
     */
    public static final int MAX_NAME_LENGTH = 255;

    private static final int MYSQL_ER_DUP_ENTRY = 1062;
    private static final String SQL_STATE_INTEGRITY_VIOLATION = "23000";
    private static final TimeZone UTC_TIME_ZONE = TimeZone.getTimeZone(ZoneOffset.UTC);

    private static final ObjectReader STRICT_ITEM_READER = CanonicalObjectMapper.get()
            .readerFor(ItemState.class)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private static final String INSERT_SQL =
            "INSERT INTO items (id, name, payload, version, updated_at) VALUES (?, ?, ?, ?, ?)";

    private static final String UPDATE_SQL =
            "UPDATE items SET name = ?, payload = ?, version = ?, updated_at = ? "
                    + "WHERE id = ? AND version = ?";

    private static final String DELETE_SQL =
            "DELETE FROM items WHERE id = ? AND version = ?";

    private static final String FIND_BY_ID_SQL =
            "SELECT id, name, payload, version, updated_at FROM items WHERE id = ?";

    private static final int COL_ID = 1;
    private static final int COL_NAME = 2;
    private static final int COL_PAYLOAD = 3;
    private static final int COL_VERSION = 4;
    private static final int COL_UPDATED_AT = 5;

    private final DataSource dataSource;

    /**
     * Creates a stateless {@link ProjectionDao} for callers supplying an explicit
     * JDBC {@link Connection} to {@link #apply(Connection, Event)} and
     * {@link #findById(Connection, UUID)}.
     */
    public ProjectionDao() {
        this.dataSource = null;
    }

    /**
     * Creates a {@link ProjectionDao} backed by {@code dataSource} for pooled
     * read convenience methods alongside caller-managed write transactions.
     *
     * @throws NullPointerException if {@code dataSource} is {@code null}
     */
    public ProjectionDao(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    /**
     * Applies {@code event} to the {@code items} read-model projection within the
     * caller's open transaction on {@code conn} using optimistic concurrency checks
     * (WBS 3.7, 5.2).
     *
     * <p>The supplied {@link Connection} is never committed, rolled back, or closed
     * by this method. Dispatch uses an exhaustive {@code switch} over the sealed
     * {@link Event} hierarchy:
     * <ul>
     *     <li>{@link ItemCreated}: inserts the new item row; throws
     *         {@link ProjectionConflictException} on duplicate {@code id} or {@code 0}
     *         rows affected.</li>
     *     <li>{@link ItemUpdated}: updates {@code name}, {@code payload}, {@code version},
     *         and {@code updated_at} from {@code event.after()} guarded by
     *         {@code WHERE id = ? AND version = ?} matching {@code event.before().version()}
     *         (supporting both forward updates and compensating {@code event.inverse()}
     *         undo updates); throws {@link ProjectionConflictException} if {@code 0} rows
     *         are affected.</li>
     *     <li>{@link ItemDeleted}: deletes every node in {@code event.deletedSubtree()} in
     *         leaves-first order guarded by {@code WHERE id = ? AND version = ?} matching
     *         each captured node's version; throws {@link ProjectionConflictException} if
     *         any node affects {@code 0} rows.</li>
     * </ul>
     *
     * @param conn  caller-managed JDBC connection
     * @param event domain event to project into {@code items}
     * @throws NullPointerException        if {@code conn} or {@code event} is {@code null}
     * @throws IllegalArgumentException    if an item field violates {@code V3__projection.sql} column bounds
     * @throws ProjectionConflictException if an optimistic concurrency check affects {@code 0} rows
     *                                     or creation collides with an existing item {@code id}
     * @throws SQLException                if an underlying database transport/execution error occurs
     */
    public void apply(Connection conn, Event event) throws SQLException {
        Objects.requireNonNull(conn, "conn must not be null");
        Objects.requireNonNull(event, "event must not be null");

        switch (event) {
            case ItemCreated created -> applyCreated(conn, created);
            case ItemUpdated updated -> applyUpdated(conn, updated);
            case ItemDeleted deleted -> applyDeleted(conn, deleted);
        }
    }

    /**
     * Looks up a single projected {@link ItemState} by {@code id} using a pooled
     * connection from the configured {@link DataSource}.
     *
     * @param id non-null item UUID
     * @return projected {@link ItemState}, or {@link Optional#empty()} if not found
     * @throws NullPointerException  if {@code id} is {@code null}
     * @throws IllegalStateException if no {@link DataSource} was configured or the stored row is inconsistent
     * @throws SQLException          if a database error occurs
     */
    public Optional<ItemState> findById(UUID id) throws SQLException {
        Objects.requireNonNull(id, "id must not be null");
        DataSource ds = requireDataSource();
        try (Connection conn = ds.getConnection()) {
            return findById(conn, id);
        }
    }

    /**
     * Looks up a single projected {@link ItemState} by {@code id} on the
     * caller-supplied {@link Connection} (leaving {@code conn} open).
     *
     * @param conn caller-managed JDBC connection
     * @param id   non-null item UUID
     * @return projected {@link ItemState}, or {@link Optional#empty()} if not found
     * @throws NullPointerException  if {@code conn} or {@code id} is {@code null}
     * @throws IllegalStateException if the stored projection row is corrupt or inconsistent
     * @throws SQLException          if a database error occurs
     */
    public Optional<ItemState> findById(Connection conn, UUID id) throws SQLException {
        Objects.requireNonNull(conn, "conn must not be null");
        Objects.requireNonNull(id, "id must not be null");

        try (PreparedStatement ps = conn.prepareStatement(FIND_BY_ID_SQL)) {
            ps.setBytes(1, uuidToBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(mapAndVerifyRow(rs, id));
            }
        }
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
        return bytesToUuid(bytes, "id");
    }

    private static void applyCreated(Connection conn, ItemCreated event) throws SQLException {
        ItemState item = event.item();
        validateItemForStorage(event.targetId(), item);

        String canonicalPayload = StateHasher.canonicalJson(item);
        byte[] idBytes = uuidToBytes(item.id());

        int rowsAffected;
        try (PreparedStatement ps = conn.prepareStatement(INSERT_SQL)) {
            ps.setBytes(1, idBytes);
            ps.setString(2, item.name());
            ps.setString(3, canonicalPayload);
            ps.setLong(4, item.version());
            ps.setTimestamp(5, Timestamp.from(item.updatedAt()), utcCalendar());
            rowsAffected = ps.executeUpdate();
        } catch (SQLException e) {
            if (hasDuplicateKeyCause(e)) {
                throw new ProjectionConflictException(
                        item.id(),
                        item.version(),
                        "Cannot apply ItemCreated: item already exists in projection with id " + item.id(),
                        e
                );
            }
            throw e;
        }

        if (rowsAffected == 0) {
            throw new ProjectionConflictException(
                    item.id(),
                    item.version(),
                    "Cannot apply ItemCreated: INSERT into items affected 0 rows for id " + item.id()
            );
        }
        if (rowsAffected != 1) {
            throw new IllegalStateException(
                    "Expected 1 row affected inserting into items for id " + item.id()
                            + ", got: " + rowsAffected
            );
        }
    }

    private static void applyUpdated(Connection conn, ItemUpdated event) throws SQLException {
        UUID targetId = event.targetId();
        ItemState before = event.before();
        ItemState after = event.after();
        validateItemForStorage(targetId, before);
        validateItemForStorage(targetId, after);

        String canonicalPayload = StateHasher.canonicalJson(after);
        byte[] idBytes = uuidToBytes(targetId);
        long expectedVersion = before.version();

        int rowsAffected;
        try (PreparedStatement ps = conn.prepareStatement(UPDATE_SQL)) {
            ps.setString(1, after.name());
            ps.setString(2, canonicalPayload);
            ps.setLong(3, after.version());
            ps.setTimestamp(4, Timestamp.from(after.updatedAt()), utcCalendar());
            ps.setBytes(5, idBytes);
            ps.setLong(6, expectedVersion);
            rowsAffected = ps.executeUpdate();
        }

        if (rowsAffected == 0) {
            throw new ProjectionConflictException(
                    targetId,
                    expectedVersion,
                    "Optimistic concurrency conflict updating items projection for id " + targetId
                            + " at expected version " + expectedVersion + " (0 rows affected)"
            );
        }
        if (rowsAffected != 1) {
            throw new IllegalStateException(
                    "Expected 1 row affected updating items for id " + targetId
                            + ", got: " + rowsAffected
            );
        }
    }

    private static void applyDeleted(Connection conn, ItemDeleted event) throws SQLException {
        List<ItemState> deletionOrder = orderSubtreeLeavesFirst(event.targetId(), event.deletedSubtree());

        try (PreparedStatement ps = conn.prepareStatement(DELETE_SQL)) {
            for (ItemState captured : deletionOrder) {
                UUID itemId = captured.id();
                long expectedVersion = captured.version();
                ps.setBytes(1, uuidToBytes(itemId));
                ps.setLong(2, expectedVersion);

                int rowsAffected = ps.executeUpdate();
                if (rowsAffected == 0) {
                    throw new ProjectionConflictException(
                            itemId,
                            expectedVersion,
                            "Optimistic concurrency conflict deleting items projection for id " + itemId
                                    + " at expected version " + expectedVersion + " (0 rows affected)"
                    );
                }
                if (rowsAffected != 1) {
                    throw new IllegalStateException(
                            "Expected 1 row affected deleting from items for id " + itemId
                                    + ", got: " + rowsAffected
                    );
                }
            }
        }
    }

    /**
     * Orders a captured {@code deletedSubtree} leaves-first (descendants before their
     * parents, with {@code rootId} deleted last) so hierarchical deletes remain safe
     * regardless of caller list order.
     */
    private static List<ItemState> orderSubtreeLeavesFirst(UUID rootId, List<ItemState> deletedSubtree) {
        if (deletedSubtree.size() <= 1) {
            return deletedSubtree;
        }

        Map<UUID, ItemState> byId = new LinkedHashMap<>(deletedSubtree.size());
        Map<UUID, List<ItemState>> childrenByParent = new HashMap<>();
        for (ItemState node : deletedSubtree) {
            byId.put(node.id(), node);
            if (!node.id().equals(rootId) && node.parentId() != null) {
                childrenByParent.computeIfAbsent(node.parentId(), ignored -> new ArrayList<>()).add(node);
            }
        }

        List<ItemState> topDown = new ArrayList<>(deletedSubtree.size());
        Set<UUID> visited = new HashSet<>(deletedSubtree.size());
        ItemState root = byId.get(rootId);
        if (root != null) {
            ArrayDeque<ItemState> queue = new ArrayDeque<>();
            queue.add(root);
            visited.add(root.id());
            while (!queue.isEmpty()) {
                ItemState current = queue.removeFirst();
                topDown.add(current);
                for (ItemState child : childrenByParent.getOrDefault(current.id(), List.of())) {
                    if (visited.add(child.id())) {
                        queue.addLast(child);
                    }
                }
            }
        }

        for (ItemState node : deletedSubtree) {
            if (visited.add(node.id())) {
                topDown.add(node);
            }
        }

        Collections.reverse(topDown);
        return topDown;
    }

    private static ItemState mapAndVerifyRow(ResultSet rs, UUID requestedId) throws SQLException {
        UUID storedId = bytesToUuid(rs.getBytes(COL_ID), "id");
        if (!requestedId.equals(storedId)) {
            throw new IllegalStateException(
                    "Projected items.id mismatch: requested " + requestedId + ", got " + storedId
            );
        }

        String storedName = rs.getString(COL_NAME);
        if (storedName == null || storedName.isBlank()) {
            throw new IllegalStateException(
                    "Projected items.name must not be NULL or blank for id " + storedId
            );
        }

        String rawPayload = rs.getString(COL_PAYLOAD);
        if (rawPayload == null || rawPayload.isBlank()) {
            throw new IllegalStateException(
                    "Projected items.payload must not be NULL or blank for id " + storedId
            );
        }

        long storedVersion = rs.getLong(COL_VERSION);
        if (rs.wasNull() || storedVersion < 0) {
            throw new IllegalStateException(
                    "Projected items.version must be non-negative for id " + storedId
                            + ", got: " + (rs.wasNull() ? "NULL" : storedVersion)
            );
        }

        Timestamp updatedAtTs = rs.getTimestamp(COL_UPDATED_AT, utcCalendar());
        if (updatedAtTs == null) {
            throw new IllegalStateException(
                    "Projected items.updated_at must not be NULL for id " + storedId
            );
        }
        Instant storedUpdatedAt = updatedAtTs.toInstant().truncatedTo(ChronoUnit.MICROS);

        ItemState deserialized;
        try {
            deserialized = STRICT_ITEM_READER.readValue(rawPayload);
        } catch (IOException | RuntimeException e) {
            throw new IllegalStateException(
                    "Failed to deserialize items.payload into ItemState for id " + storedId
                            + ": " + e.getMessage(),
                    e
            );
        }

        if (deserialized == null) {
            throw new IllegalStateException(
                    "Deserialized ItemState from items.payload must not be null for id " + storedId
            );
        }
        if (!storedId.equals(deserialized.id())) {
            throw new IllegalStateException(
                    "Projected items.id (" + storedId
                            + ") does not match payload ItemState.id() (" + deserialized.id() + ")"
            );
        }
        if (!storedName.equals(deserialized.name())) {
            throw new IllegalStateException(
                    "Projected items.name ('" + storedName
                            + "') does not match payload ItemState.name() ('" + deserialized.name()
                            + "') for id " + storedId
            );
        }
        if (storedVersion != deserialized.version()) {
            throw new IllegalStateException(
                    "Projected items.version (" + storedVersion
                            + ") does not match payload ItemState.version() (" + deserialized.version()
                            + ") for id " + storedId
            );
        }
        if (!storedUpdatedAt.equals(deserialized.updatedAt())) {
            throw new IllegalStateException(
                    "Projected items.updated_at (" + storedUpdatedAt
                            + ") does not match payload ItemState.updatedAt() (" + deserialized.updatedAt()
                            + ") for id " + storedId
            );
        }

        return deserialized;
    }

    private static void validateItemForStorage(UUID expectedId, ItemState item) {
        if (!expectedId.equals(item.id())) {
            throw new IllegalArgumentException(
                    "Event targetId (" + expectedId + ") must match ItemState.id() (" + item.id() + ")"
            );
        }
        if (item.name().length() > MAX_NAME_LENGTH) {
            throw new IllegalArgumentException(
                    "ItemState.name() length must be <= " + MAX_NAME_LENGTH
                            + " for items.name VARCHAR(255), got: " + item.name().length()
            );
        }
    }

    private static boolean hasDuplicateKeyCause(SQLException error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof SQLException sqlEx) {
                int vendorCode = sqlEx.getErrorCode();
                if (vendorCode == MYSQL_ER_DUP_ENTRY) {
                    return true;
                }
                if (vendorCode == 0
                        && (SQL_STATE_INTEGRITY_VIOLATION.equals(sqlEx.getSQLState())
                        || sqlEx instanceof SQLIntegrityConstraintViolationException)) {
                    return true;
                }
                SQLException next = sqlEx.getNextException();
                if (next != null && next != current.getCause()) {
                    if (hasDuplicateKeyCause(next)) {
                        return true;
                    }
                }
            }
            current = current.getCause();
        }
        return false;
    }

    private DataSource requireDataSource() {
        if (dataSource == null) {
            throw new IllegalStateException(
                    "No DataSource configured on ProjectionDao; supply a Connection or construct ProjectionDao(DataSource)"
            );
        }
        return dataSource;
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
}
