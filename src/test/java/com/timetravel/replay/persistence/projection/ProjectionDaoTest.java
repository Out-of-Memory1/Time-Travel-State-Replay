package com.timetravel.replay.persistence.projection;

import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.serialization.StateHasher;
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
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused offline JUnit 5 unit tests and jqwik property tests (1,000 tries each)
 * for WBS 3.7 ({@link ProjectionDao} and {@link ProjectionConflictException}).
 */
class ProjectionDaoTest {

    private static final UUID EVENT_1 = UUID.fromString("01937f5e-aaaa-7000-8000-000000000001");
    private static final UUID EVENT_2 = UUID.fromString("01937f5e-aaaa-7000-8000-000000000002");
    private static final UUID EVENT_3 = UUID.fromString("01937f5e-aaaa-7000-8000-000000000003");
    private static final UUID PARENT_ID = UUID.fromString("01937f5e-bbbb-7000-8000-000000000001");
    private static final UUID ROOT_ID = UUID.fromString("01937f5e-bbbb-7000-8000-000000000002");
    private static final UUID CHILD_ID = UUID.fromString("01937f5e-bbbb-7000-8000-000000000003");
    private static final UUID GRANDCHILD_ID = UUID.fromString("01937f5e-bbbb-7000-8000-000000000004");
    private static final UUID SIBLING_ID = UUID.fromString("01937f5e-bbbb-7000-8000-000000000005");
    private static final Instant WITH_NANOS = Instant.parse("2026-12-27T11:22:33.123456789Z");
    private static final Instant TRUNCATED = Instant.parse("2026-12-27T11:22:33.123456Z");

    @Test
    void conflictExceptionCarriesOptionalContextAndRemainsDistinctFromSqlException() {
        assertFalse(
                SQLException.class.isAssignableFrom(ProjectionConflictException.class),
                "ProjectionConflictException must be distinct from SQLException"
        );
        assertTrue(IllegalStateException.class.isAssignableFrom(ProjectionConflictException.class));

        ProjectionConflictException plain = new ProjectionConflictException("version mismatch");
        assertEquals("version mismatch", plain.getMessage());
        assertEquals(Optional.empty(), plain.itemId());
        assertEquals(OptionalLong.empty(), plain.expectedVersion());

        SQLException cause = new SQLIntegrityConstraintViolationException("dup", "23000", 1062);
        ProjectionConflictException withCause = new ProjectionConflictException("duplicate key", cause);
        assertSame(cause, withCause.getCause());
        assertEquals(Optional.empty(), withCause.itemId());
        assertEquals(OptionalLong.empty(), withCause.expectedVersion());

        ProjectionConflictException withContext = new ProjectionConflictException(ROOT_ID, 3L, "stale update");
        assertEquals(Optional.of(ROOT_ID), withContext.itemId());
        assertEquals(OptionalLong.of(3L), withContext.expectedVersion());

        ProjectionConflictException full = new ProjectionConflictException(ROOT_ID, 0L, "duplicate create", cause);
        assertEquals(Optional.of(ROOT_ID), full.itemId());
        assertEquals(OptionalLong.of(0L), full.expectedVersion());
        assertSame(cause, full.getCause());

        assertThrows(NullPointerException.class, () -> new ProjectionConflictException(null));
        assertThrows(NullPointerException.class, () -> new ProjectionConflictException(ROOT_ID, 1L, null));
    }

    @Test
    void applySupportsCreateOptimisticUpdateInverseUndoAndLeavesFirstSubtreeDeleteWithoutCommittingOrClosing()
            throws Exception {
        FakeProjectionDatabase db = new FakeProjectionDatabase();
        ProjectionDao dao = new ProjectionDao(db.dataSource());

        Map<String, String> unorderedAttrs = new LinkedHashMap<>();
        unorderedAttrs.put("zeta", "last");
        unorderedAttrs.put("alpha", "first");

        Instant t0WithNanos = Instant.parse("2026-12-27T09:10:11.654321987Z");
        Instant t0Micros = Instant.parse("2026-12-27T09:10:11.654321Z");
        Instant t1WithNanos = Instant.parse("2026-12-27T09:15:00.999888777Z");
        Instant t1Micros = Instant.parse("2026-12-27T09:15:00.999888Z");

        ItemState externalParent = sampleItem(PARENT_ID, null, "ExternalParent", "100.0000", 0L, TRUNCATED);
        ItemState rootV0 = new ItemState(
                ROOT_ID,
                PARENT_ID,
                "RootWidget",
                new BigDecimal("42.5000"),
                List.of("b-tag", "a-tag"),
                unorderedAttrs,
                0L,
                t0WithNanos
        );
        ItemState rootV1 = new ItemState(
                ROOT_ID,
                PARENT_ID,
                "RootWidget-v1",
                new BigDecimal("59.9500"),
                List.of("b-tag", "a-tag", "updated"),
                unorderedAttrs,
                1L,
                t1WithNanos
        );
        ItemState child = sampleItem(CHILD_ID, ROOT_ID, "ChildWidget", "12.2500", 4L, TRUNCATED);
        ItemState grandChild = sampleItem(GRANDCHILD_ID, CHILD_ID, "GrandChildWidget", "3.7500", 2L, TRUNCATED);
        ItemState sibling = sampleItem(SIBLING_ID, PARENT_ID, "SiblingWidget", "8.0000", 0L, TRUNCATED);

        TimeZone originalTz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("GMT+08:00"));
        try {
            FakeConnectionHandle txConn = db.openTrackedConnection();

            // 1. Create external parent, root (v0), child, grandchild, and sibling.
            dao.apply(txConn.connection(), new ItemCreated(EVENT_1, PARENT_ID, "alice", t0WithNanos, 1, externalParent));
            dao.apply(txConn.connection(), new ItemCreated(EVENT_1, ROOT_ID, "alice", t0WithNanos, 1, rootV0));
            dao.apply(txConn.connection(), new ItemCreated(EVENT_1, CHILD_ID, "alice", t0WithNanos, 1, child));
            dao.apply(txConn.connection(), new ItemCreated(EVENT_1, GRANDCHILD_ID, "alice", t0WithNanos, 1, grandChild));
            dao.apply(txConn.connection(), new ItemCreated(EVENT_1, SIBLING_ID, "alice", t0WithNanos, 1, sibling));

            StoredProjectionRow createdRow = db.rowById(ROOT_ID);
            assertArrayEquals(ProjectionDao.uuidToBytes(ROOT_ID), createdRow.idBytes());
            assertEquals(16, createdRow.idBytes().length);
            assertEquals("RootWidget", createdRow.name());
            assertEquals(StateHasher.canonicalJson(rootV0), createdRow.payload());
            assertEquals(0L, createdRow.version());
            assertEquals(t0Micros, createdRow.updatedAtUtc());
            assertEquals("UTC", createdRow.calendarZoneId());

            // 2. Optimistic update (v0 -> v1).
            ItemUpdated forwardUpdate = new ItemUpdated(EVENT_2, ROOT_ID, "bob", t1WithNanos, 1, rootV0, rootV1);
            dao.apply(txConn.connection(), forwardUpdate);

            StoredProjectionRow updatedRow = db.rowById(ROOT_ID);
            assertEquals("RootWidget-v1", updatedRow.name());
            assertEquals(StateHasher.canonicalJson(rootV1), updatedRow.payload());
            assertEquals(1L, updatedRow.version());
            assertEquals(t1Micros, updatedRow.updatedAtUtc());
            assertEquals("UTC", updatedRow.calendarZoneId());
            assertEquals(rootV1, dao.findById(txConn.connection(), ROOT_ID).orElseThrow());

            // 3. Compensating undo update via inverse() (v1 -> v0), then redo (v0 -> v1).
            dao.apply(txConn.connection(), forwardUpdate.inverse());
            assertEquals(rootV0, dao.findById(txConn.connection(), ROOT_ID).orElseThrow());
            assertEquals(0L, db.rowById(ROOT_ID).version());
            assertEquals(t0Micros, db.rowById(ROOT_ID).updatedAtUtc());

            dao.apply(txConn.connection(), forwardUpdate);
            assertEquals(rootV1, dao.findById(txConn.connection(), ROOT_ID).orElseThrow());

            // 4. Multi-node subtree delete supplied top-down; ProjectionDao must delete leaves-first
            //    (grandChild -> child -> root) with WHERE id = ? AND version = ? per node.
            db.clearDeletedIdsOrder();
            ItemDeleted deleteSubtree = new ItemDeleted(
                    EVENT_3,
                    ROOT_ID,
                    "carol",
                    t1WithNanos,
                    1,
                    List.of(rootV1, child, grandChild)
            );
            dao.apply(txConn.connection(), deleteSubtree);

            assertEquals(
                    List.of(GRANDCHILD_ID, CHILD_ID, ROOT_ID),
                    db.deletedIdsOrder(),
                    "Subtree deletes must remove descendants leaves-first before their parent"
            );
            assertEquals(2, db.rowCount());
            assertEquals(Optional.empty(), dao.findById(txConn.connection(), ROOT_ID));
            assertEquals(Optional.empty(), dao.findById(txConn.connection(), CHILD_ID));
            assertEquals(Optional.empty(), dao.findById(txConn.connection(), GRANDCHILD_ID));
            assertEquals(externalParent, dao.findById(txConn.connection(), PARENT_ID).orElseThrow());
            assertEquals(sibling, dao.findById(txConn.connection(), SIBLING_ID).orElseThrow());

            // Caller owns transaction lifecycle: apply must never commit, roll back, or close conn.
            assertFalse(txConn.committed());
            assertFalse(txConn.rolledBack());
            assertFalse(txConn.closed());
        } finally {
            TimeZone.setDefault(originalTz);
        }

        // Verify least-privilege SQL discipline and absence of DB-side timestamps.
        for (String sql : db.executedSql()) {
            String upper = sql.toUpperCase(Locale.ROOT);
            assertFalse(
                    upper.contains("TRUNCATE")
                            || upper.contains("REPLACE")
                            || upper.contains("ALTER")
                            || upper.contains("DROP")
                            || upper.contains("CURRENT_TIMESTAMP")
                            || upper.contains("NOW("),
                    "Unexpected SQL executed by ProjectionDao: " + sql
            );
        }
    }

    @Test
    void applyThrowsProjectionConflictExceptionOnDuplicateCreateZeroRowsAndStaleVersions() throws Exception {
        FakeProjectionDatabase db = new FakeProjectionDatabase();
        ProjectionDao dao = new ProjectionDao();
        FakeConnectionHandle conn = db.openTrackedConnection();

        ItemState v0 = sampleItem(ROOT_ID, null, "Alpha", "10.00", 0L, TRUNCATED);
        ItemState v1 = sampleItem(ROOT_ID, null, "Alpha-v1", "15.00", 1L, TRUNCATED.plusSeconds(5));
        ItemState v2 = sampleItem(ROOT_ID, null, "Alpha-v2", "20.00", 2L, TRUNCATED.plusSeconds(10));

        // 1. Update or delete on non-existent item -> 0 rows affected -> ProjectionConflictException.
        ProjectionConflictException missingUpdate = assertThrows(
                ProjectionConflictException.class,
                () -> dao.apply(conn.connection(), new ItemUpdated(EVENT_1, ROOT_ID, "alice", TRUNCATED, 1, v0, v1))
        );
        assertEquals(Optional.of(ROOT_ID), missingUpdate.itemId());
        assertEquals(OptionalLong.of(0L), missingUpdate.expectedVersion());

        ProjectionConflictException missingDelete = assertThrows(
                ProjectionConflictException.class,
                () -> dao.apply(conn.connection(), new ItemDeleted(EVENT_1, ROOT_ID, "alice", TRUNCATED, 1, List.of(v0)))
        );
        assertEquals(Optional.of(ROOT_ID), missingDelete.itemId());
        assertEquals(OptionalLong.of(0L), missingDelete.expectedVersion());

        // 2. Insert v1, then attempt duplicate ItemCreated on same id -> MySQL 1062 -> ProjectionConflictException.
        dao.apply(conn.connection(), new ItemCreated(EVENT_1, ROOT_ID, "alice", TRUNCATED, 1, v1));

        ProjectionConflictException dupMySql1062 = assertThrows(
                ProjectionConflictException.class,
                () -> dao.apply(conn.connection(), new ItemCreated(EVENT_2, ROOT_ID, "bob", TRUNCATED, 1, v0))
        );
        assertEquals(Optional.of(ROOT_ID), dupMySql1062.itemId());
        assertEquals(OptionalLong.of(0L), dupMySql1062.expectedVersion());
        assertEquals(v1, dao.findById(conn.connection(), ROOT_ID).orElseThrow(), "Original row must remain intact");

        // Generic SQLIntegrityConstraintViolationException (vendorCode 0) also maps to ProjectionConflictException.
        db.failNextExecuteUpdateWith(new SQLIntegrityConstraintViolationException("Duplicate primary key"));
        ProjectionConflictException dupGeneric = assertThrows(
                ProjectionConflictException.class,
                () -> dao.apply(conn.connection(), new ItemCreated(EVENT_2, CHILD_ID, "bob", TRUNCATED, 1,
                        sampleItem(CHILD_ID, null, "Child", "1.00", 0L, TRUNCATED)))
        );
        assertEquals(Optional.of(CHILD_ID), dupGeneric.itemId());

        // INSERT returning 0 affected rows also throws ProjectionConflictException.
        db.overrideNextAffectedRowCount(0);
        ProjectionConflictException zeroInsert = assertThrows(
                ProjectionConflictException.class,
                () -> dao.apply(conn.connection(), new ItemCreated(EVENT_2, CHILD_ID, "bob", TRUNCATED, 1,
                        sampleItem(CHILD_ID, null, "Child", "1.00", 0L, TRUNCATED)))
        );
        assertEquals(Optional.of(CHILD_ID), zeroInsert.itemId());

        // 3. Stale version on ItemUpdated (stored version is 1, event expects before.version == 0).
        ProjectionConflictException staleUpdate = assertThrows(
                ProjectionConflictException.class,
                () -> dao.apply(conn.connection(), new ItemUpdated(EVENT_2, ROOT_ID, "bob", TRUNCATED, 1, v0, v2))
        );
        assertEquals(Optional.of(ROOT_ID), staleUpdate.itemId());
        assertEquals(OptionalLong.of(0L), staleUpdate.expectedVersion());
        assertEquals(v1, dao.findById(conn.connection(), ROOT_ID).orElseThrow(), "Stale update must not mutate row");

        // 4. Stale version on single-node ItemDeleted (stored version is 1, event expects version 0).
        ProjectionConflictException staleDelete = assertThrows(
                ProjectionConflictException.class,
                () -> dao.apply(conn.connection(), new ItemDeleted(EVENT_3, ROOT_ID, "carol", TRUNCATED, 1, List.of(v0)))
        );
        assertEquals(Optional.of(ROOT_ID), staleDelete.itemId());
        assertEquals(OptionalLong.of(0L), staleDelete.expectedVersion());
        assertEquals(v1, dao.findById(conn.connection(), ROOT_ID).orElseThrow(), "Stale delete must not remove row");

        // 5. Stale descendant version inside multi-node ItemDeleted reports the conflicting descendant ID & version.
        ItemState childLive = sampleItem(CHILD_ID, ROOT_ID, "ChildLive", "5.00", 3L, TRUNCATED);
        ItemState childStale = sampleItem(CHILD_ID, ROOT_ID, "ChildStale", "5.00", 2L, TRUNCATED);
        dao.apply(conn.connection(), new ItemCreated(EVENT_2, CHILD_ID, "alice", TRUNCATED, 1, childLive));

        ProjectionConflictException descendantConflict = assertThrows(
                ProjectionConflictException.class,
                () -> dao.apply(
                        conn.connection(),
                        new ItemDeleted(EVENT_3, ROOT_ID, "carol", TRUNCATED, 1, List.of(v1, childStale))
                )
        );
        assertEquals(Optional.of(CHILD_ID), descendantConflict.itemId());
        assertEquals(OptionalLong.of(2L), descendantConflict.expectedVersion());
    }

    @Test
    void applyPropagatesSqlExceptionsAndValidatesArgumentsAndColumnBounds() throws Exception {
        FakeProjectionDatabase db = new FakeProjectionDatabase();
        ProjectionDao dao = new ProjectionDao(db.dataSource());
        FakeConnectionHandle conn = db.openTrackedConnection();

        ItemState v0 = sampleItem(ROOT_ID, null, "Item", "10.00", 0L, TRUNCATED);
        ItemState v1 = sampleItem(ROOT_ID, null, "Item-v1", "12.00", 1L, TRUNCATED);
        ItemCreated create = new ItemCreated(EVENT_1, ROOT_ID, "alice", TRUNCATED, 1, v0);
        ItemUpdated update = new ItemUpdated(EVENT_2, ROOT_ID, "alice", TRUNCATED, 1, v0, v1);
        ItemDeleted delete = new ItemDeleted(EVENT_3, ROOT_ID, "alice", TRUNCATED, 1, List.of(v0));

        // Non-duplicate integrity violation (1048 ER_BAD_NULL_ERROR) must propagate as SQLException.
        db.failNextExecuteUpdateWith(new SQLIntegrityConstraintViolationException("Column cannot be null", "23000", 1048));
        SQLException badNull = assertThrows(SQLException.class, () -> dao.apply(conn.connection(), create));
        assertEquals(1048, badNull.getErrorCode());

        // Lock wait timeout (1205) on INSERT, UPDATE, and DELETE must propagate as SQLException.
        for (Event event : List.of(create, update, delete)) {
            db.failNextExecuteUpdateWith(new SQLException("Lock wait timeout exceeded", "40001", 1205));
            SQLException lockEx = assertThrows(SQLException.class, () -> dao.apply(conn.connection(), event));
            assertEquals(1205, lockEx.getErrorCode());
        }

        // Unexpected >1 affected row count from a broken driver fails loudly with IllegalStateException.
        for (Event event : List.of(create, update, delete)) {
            db.overrideNextAffectedRowCount(2);
            assertThrows(IllegalStateException.class, () -> dao.apply(conn.connection(), event));
        }

        // VARCHAR(255) name bound enforcement before executing SQL.
        String maxValidName = "n".repeat(ProjectionDao.MAX_NAME_LENGTH);
        ItemState maxNameItem = sampleItem(CHILD_ID, null, maxValidName, "1.00", 0L, TRUNCATED);
        dao.apply(conn.connection(), new ItemCreated(EVENT_1, CHILD_ID, "alice", TRUNCATED, 1, maxNameItem));
        assertEquals(maxValidName, dao.findById(CHILD_ID).orElseThrow().name());

        String oversizedName = "n".repeat(ProjectionDao.MAX_NAME_LENGTH + 1);
        ItemState oversizedItem = sampleItem(SIBLING_ID, null, oversizedName, "1.00", 0L, TRUNCATED);
        assertThrows(
                IllegalArgumentException.class,
                () -> dao.apply(conn.connection(), new ItemCreated(EVENT_1, SIBLING_ID, "alice", TRUNCATED, 1, oversizedItem))
        );
        assertEquals(1, db.rowCount(), "Oversized name must be rejected before writing to items");

        ItemState oversizedAfter = sampleItem(CHILD_ID, null, oversizedName, "2.00", 1L, TRUNCATED);
        assertThrows(
                IllegalArgumentException.class,
                () -> dao.apply(conn.connection(), new ItemUpdated(EVENT_2, CHILD_ID, "alice", TRUNCATED, 1, maxNameItem, oversizedAfter))
        );

        // Null, constructor, and binary UUID length validation.
        assertThrows(NullPointerException.class, () -> new ProjectionDao(null));
        assertThrows(NullPointerException.class, () -> dao.apply(null, create));
        assertThrows(NullPointerException.class, () -> dao.apply(conn.connection(), null));
        assertThrows(NullPointerException.class, () -> dao.findById((UUID) null));
        assertThrows(NullPointerException.class, () -> dao.findById(null, ROOT_ID));
        assertThrows(NullPointerException.class, () -> dao.findById(conn.connection(), null));
        assertThrows(NullPointerException.class, () -> ProjectionDao.uuidToBytes(null));
        assertThrows(NullPointerException.class, () -> ProjectionDao.bytesToUuid(null));
        assertThrows(IllegalArgumentException.class, () -> ProjectionDao.bytesToUuid(new byte[15]));
        assertThrows(IllegalArgumentException.class, () -> ProjectionDao.bytesToUuid(new byte[17]));

        ProjectionDao statelessDao = new ProjectionDao();
        assertThrows(IllegalStateException.class, () -> statelessDao.findById(ROOT_ID));
    }

    @Test
    void findByIdReturnsVerifiedItemStateClosesPooledConnectionsAndRejectsCorruptProjectionRows()
            throws Exception {
        FakeProjectionDatabase db = new FakeProjectionDatabase();
        ProjectionDao dao = new ProjectionDao(db.dataSource());

        ItemState item = sampleItem(ROOT_ID, PARENT_ID, "VerifiedWidget", "88.1250", 5L, WITH_NANOS);
        FakeConnectionHandle writeConn = db.openTrackedConnection();
        dao.apply(writeConn.connection(), new ItemCreated(EVENT_1, ROOT_ID, "alice", WITH_NANOS, 1, item));
        writeConn.connection().close();

        assertEquals(Optional.of(item), dao.findById(ROOT_ID));
        assertEquals(Optional.empty(), dao.findById(SIBLING_ID));
        assertEquals(0, db.openConnectionCount(), "Pooled findById(UUID) must promptly close borrowed connections");

        FakeConnectionHandle callerConn = db.openTrackedConnection();
        assertEquals(Optional.of(item), dao.findById(callerConn.connection(), ROOT_ID));
        assertFalse(callerConn.closed(), "findById(Connection, UUID) must leave caller connection open");
        callerConn.connection().close();

        StoredProjectionRow baseline = db.rowById(ROOT_ID);

        // Corrupt or mismatched columns vs payload JSON must fail loudly with IllegalStateException.
        db.replaceRow(ROOT_ID, baseline.withName("TamperedName"));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));

        db.replaceRow(ROOT_ID, baseline.withName("   "));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));

        db.replaceRow(ROOT_ID, baseline.withVersion(99L));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));

        db.replaceRow(ROOT_ID, baseline.withVersion(-1L));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));

        db.replaceRow(ROOT_ID, baseline.withUpdatedAtUtc(TRUNCATED.plusSeconds(60)));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));

        db.replaceRow(ROOT_ID, baseline.withUpdatedAtUtc(null));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));

        db.replaceRow(ROOT_ID, baseline.withPayload("not-valid-json"));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));

        db.replaceRow(ROOT_ID, baseline.withPayload(baseline.payload() + " trailing"));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));

        db.replaceRow(ROOT_ID, baseline.withPayload("null"));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));

        ItemState differentIdPayload = sampleItem(CHILD_ID, PARENT_ID, "VerifiedWidget", "88.1250", 5L, WITH_NANOS);
        db.replaceRow(ROOT_ID, baseline.withPayload(StateHasher.canonicalJson(differentIdPayload)));
        assertThrows(IllegalStateException.class, () -> dao.findById(ROOT_ID));
    }

    @Test
    void projectionPersistenceTypesDeclareNoGetterOrIsMethods() {
        for (Class<?> type : List.of(ProjectionDao.class, ProjectionConflictException.class)) {
            List<String> offending = Arrays.stream(type.getDeclaredMethods())
                    .filter(m -> !Modifier.isPrivate(m.getModifiers()))
                    .map(Method::getName)
                    .filter(name -> name.startsWith("get") || name.startsWith("is"))
                    .toList();
            assertEquals(List.of(), offending, type.getSimpleName() + " must not declare get*/is* methods");
        }
    }

    @Property(tries = 1000)
    void uuidBinary16RoundTripIsLosslessAndMatchesAuditLogEncoding(
            @ForAll("uuids") UUID first,
            @ForAll("uuids") UUID second
    ) {
        byte[] firstBytes = ProjectionDao.uuidToBytes(first);
        byte[] secondBytes = ProjectionDao.uuidToBytes(second);

        assertEquals(ProjectionDao.UUID_BINARY_LENGTH, firstBytes.length);
        assertArrayEquals(AuditLogDao.uuidToBytes(first), firstBytes);
        assertArrayEquals(AuditLogDao.uuidToBytes(second), secondBytes);
        assertEquals(first, ProjectionDao.bytesToUuid(firstBytes));
        assertEquals(second, ProjectionDao.bytesToUuid(secondBytes));
    }

    @Property(tries = 1000)
    void createUpdateInverseAndDeleteLifecyclePreservesCanonicalStateAndColumns(
            @ForAll("itemLifecycles") ItemLifecycleCase lifecycle
    ) throws Exception {
        FakeProjectionDatabase db = new FakeProjectionDatabase();
        ProjectionDao dao = new ProjectionDao(db.dataSource());
        FakeConnectionHandle conn = db.openTrackedConnection();

        ItemCreated create = lifecycle.create();
        ItemUpdated update = lifecycle.update();
        ItemDeleted delete = lifecycle.deleteAfterUpdate();

        dao.apply(conn.connection(), create);
        assertEquals(create.item(), dao.findById(create.targetId()).orElseThrow());
        assertEquals(StateHasher.canonicalJson(create.item()), db.rowById(create.targetId()).payload());

        dao.apply(conn.connection(), update);
        assertEquals(update.after(), dao.findById(update.targetId()).orElseThrow());
        assertEquals(StateHasher.canonicalJson(update.after()), db.rowById(update.targetId()).payload());

        dao.apply(conn.connection(), update.inverse());
        assertEquals(update.before(), dao.findById(update.targetId()).orElseThrow());
        assertEquals(StateHasher.canonicalJson(update.before()), db.rowById(update.targetId()).payload());

        dao.apply(conn.connection(), update);
        assertEquals(update.after(), dao.findById(update.targetId()).orElseThrow());

        dao.apply(conn.connection(), delete);
        assertEquals(Optional.empty(), dao.findById(delete.targetId()));
        assertEquals(0, db.rowCount());
    }

    @Property(tries = 1000)
    void randomValidEventSequencesKeepProjectionInExactParityWithStateReducer(
            @ForAll("validEventSequences") List<Event> sequence
    ) throws Exception {
        FakeProjectionDatabase db = new FakeProjectionDatabase();
        ProjectionDao dao = new ProjectionDao(db.dataSource());
        FakeConnectionHandle conn = db.openTrackedConnection();

        EngineState expectedState = EngineState.empty();
        Set<UUID> allSeenIds = new HashSet<>();

        for (Event event : sequence) {
            if (event instanceof ItemCreated created) {
                allSeenIds.add(created.targetId());
            } else if (event instanceof ItemDeleted deleted) {
                for (ItemState node : deleted.deletedSubtree()) {
                    allSeenIds.add(node.id());
                }
            }

            expectedState = StateReducer.apply(expectedState, event);
            dao.apply(conn.connection(), event);
        }

        assertEquals(expectedState.size(), db.rowCount());
        for (UUID seenId : allSeenIds) {
            Optional<ItemState> expectedItem = expectedState.findItem(seenId);
            Optional<ItemState> projectedItem = dao.findById(seenId);
            assertEquals(expectedItem, projectedItem);
            if (expectedItem.isPresent()) {
                assertEquals(
                        StateHasher.canonicalJson(expectedItem.get()),
                        db.rowById(seenId).payload()
                );
            }
        }
    }

    @Property(tries = 1000)
    void anyStaleVersionOnUpdateOrDeleteAlwaysThrowsProjectionConflictExceptionWithoutMutatingRow(
            @ForAll("itemStates") ItemState stored,
            @ForAll("positiveVersionOffsets") long offset,
            @ForAll boolean testUpdate
    ) throws Exception {
        FakeProjectionDatabase db = new FakeProjectionDatabase();
        ProjectionDao dao = new ProjectionDao(db.dataSource());
        FakeConnectionHandle conn = db.openTrackedConnection();

        dao.apply(
                conn.connection(),
                new ItemCreated(UUID.randomUUID(), stored.id(), "alice", stored.updatedAt(), 1, stored)
        );
        StoredProjectionRow beforeAttempt = db.rowById(stored.id());

        long staleVersion = stored.version() >= offset
                ? stored.version() - offset
                : stored.version() + offset;

        ItemState staleSnapshot = new ItemState(
                stored.id(),
                stored.parentId(),
                stored.name(),
                stored.amount(),
                stored.tags(),
                stored.attributes(),
                staleVersion,
                stored.updatedAt()
        );

        Event conflictingEvent;
        if (testUpdate) {
            ItemState candidateAfter = new ItemState(
                    stored.id(),
                    stored.parentId(),
                    "UpdatedName",
                    stored.amount().add(BigDecimal.ONE),
                    stored.tags(),
                    stored.attributes(),
                    staleVersion + 1L,
                    stored.updatedAt().plusSeconds(1)
            );
            conflictingEvent = new ItemUpdated(
                    UUID.randomUUID(),
                    stored.id(),
                    "bob",
                    stored.updatedAt().plusSeconds(1),
                    1,
                    staleSnapshot,
                    candidateAfter
            );
        } else {
            ItemState deletableStale = new ItemState(
                    stored.id(),
                    null,
                    stored.name(),
                    stored.amount(),
                    stored.tags(),
                    stored.attributes(),
                    staleVersion,
                    stored.updatedAt()
            );
            conflictingEvent = new ItemDeleted(
                    UUID.randomUUID(),
                    stored.id(),
                    "carol",
                    stored.updatedAt().plusSeconds(1),
                    1,
                    List.of(deletableStale)
            );
        }

        ProjectionConflictException conflict = assertThrows(
                ProjectionConflictException.class,
                () -> dao.apply(conn.connection(), conflictingEvent)
        );
        assertEquals(Optional.of(stored.id()), conflict.itemId());
        assertEquals(OptionalLong.of(staleVersion), conflict.expectedVersion());
        assertEquals(beforeAttempt, db.rowById(stored.id()));
        assertEquals(Optional.of(stored), dao.findById(stored.id()));
    }

    private record ItemLifecycleCase(
            ItemCreated create,
            ItemUpdated update,
            ItemDeleted deleteAfterUpdate
    ) {
    }

    @Provide
    Arbitrary<ItemLifecycleCase> itemLifecycles() {
        return Combinators.combine(
                uuids(),
                uuids(),
                uuids(),
                actorIds(),
                itemStates(),
                itemStates(),
                instantsWithNanos()
        ).as((ev1, ev2, ev3, actor, initialTemplate, afterTemplate, occurredAt) -> {
            UUID targetId = initialTemplate.id();
            UUID safeInitialParent = targetId.equals(initialTemplate.parentId()) ? null : initialTemplate.parentId();
            UUID safeAfterParent = targetId.equals(afterTemplate.parentId()) ? null : afterTemplate.parentId();

            ItemState v0 = new ItemState(
                    targetId,
                    safeInitialParent,
                    initialTemplate.name(),
                    initialTemplate.amount(),
                    initialTemplate.tags(),
                    initialTemplate.attributes(),
                    initialTemplate.version(),
                    initialTemplate.updatedAt()
            );
            ItemState v1 = new ItemState(
                    targetId,
                    safeAfterParent,
                    afterTemplate.name(),
                    afterTemplate.amount(),
                    afterTemplate.tags(),
                    afterTemplate.attributes(),
                    v0.version() + 1L,
                    afterTemplate.updatedAt()
            );
            ItemCreated create = new ItemCreated(ev1, targetId, actor, occurredAt, 1, v0);
            ItemUpdated update = new ItemUpdated(ev2, targetId, actor, occurredAt.plusSeconds(1), 1, v0, v1);
            ItemDeleted delete = new ItemDeleted(ev3, targetId, actor, occurredAt.plusSeconds(2), 1, List.of(v1));
            return new ItemLifecycleCase(create, update, delete);
        });
    }

    @Provide
    Arbitrary<List<Event>> validEventSequences() {
        return itemStates().list().ofMinSize(2).ofMaxSize(6).map(templates -> {
            List<Event> events = new ArrayList<>();
            Map<UUID, ItemState> live = new LinkedHashMap<>();

            // Build a root + child subtree on the first two items plus independent roots on remaining items.
            UUID rootId = new UUID(0x01937f5e10007000L, 1L);
            UUID childId = new UUID(0x01937f5e10007000L, 2L);

            ItemState t0 = templates.get(0);
            ItemState root = new ItemState(
                    rootId, null, t0.name(), t0.amount(), t0.tags(), t0.attributes(), 0L, t0.updatedAt()
            );
            events.add(new ItemCreated(UUID.randomUUID(), rootId, "alice", root.updatedAt(), 1, root));
            live.put(rootId, root);

            ItemState t1 = templates.get(1);
            ItemState child = new ItemState(
                    childId, rootId, t1.name(), t1.amount(), t1.tags(), t1.attributes(), 0L, t1.updatedAt()
            );
            events.add(new ItemCreated(UUID.randomUUID(), childId, "alice", child.updatedAt(), 1, child));
            live.put(childId, child);

            for (int i = 2; i < templates.size(); i++) {
                ItemState raw = templates.get(i);
                UUID id = new UUID(0x01937f5e10007000L, i + 1L);
                ItemState created = new ItemState(
                        id, null, raw.name(), raw.amount(), raw.tags(), raw.attributes(), 0L, raw.updatedAt()
                );
                events.add(new ItemCreated(UUID.randomUUID(), id, "alice", created.updatedAt(), 1, created));
                live.put(id, created);

                ItemState updated = new ItemState(
                        id,
                        null,
                        raw.name().length() <= 240 ? raw.name() + "_u1" : raw.name(),
                        raw.amount().add(new BigDecimal("1.2500")),
                        raw.tags(),
                        raw.attributes(),
                        1L,
                        raw.updatedAt().plusSeconds(10)
                );
                ItemUpdated updateEv = new ItemUpdated(
                        UUID.randomUUID(), id, "bob", updated.updatedAt(), 1, created, updated
                );
                events.add(updateEv);
                live.put(id, updated);

                if (i % 2 == 1) {
                    // Exercise compensating inverse undo on odd items.
                    events.add(updateEv.inverse());
                    live.put(id, created);
                }
            }

            // Update child version before deleting the [root, child] subtree.
            ItemState childUpdated = new ItemState(
                    childId,
                    rootId,
                    child.name().length() <= 240 ? child.name() + "_c1" : child.name(),
                    child.amount().add(BigDecimal.TEN),
                    child.tags(),
                    child.attributes(),
                    1L,
                    child.updatedAt().plusSeconds(5)
            );
            events.add(new ItemUpdated(
                    UUID.randomUUID(), childId, "bob", childUpdated.updatedAt(), 1, child, childUpdated
            ));
            live.put(childId, childUpdated);

            events.add(new ItemDeleted(
                    UUID.randomUUID(),
                    rootId,
                    "carol",
                    childUpdated.updatedAt().plusSeconds(5),
                    1,
                    List.of(live.get(rootId), live.get(childId))
            ));
            return events;
        });
    }

    @Provide
    Arbitrary<ItemState> itemStates() {
        Arbitrary<UUID> parentIds = Arbitraries.oneOf(Arbitraries.just(null), uuids());
        Arbitrary<String> names = Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(40);
        Arbitrary<BigDecimal> amounts = Arbitraries.bigDecimals()
                .between(new BigDecimal("-999999.9999"), new BigDecimal("999999.9999"))
                .ofScale(4);
        Arbitrary<List<String>> tags = Arbitraries.strings().alpha().numeric().ofMaxLength(10).list().ofMaxSize(4);
        Arbitrary<Map<String, String>> attributes = Arbitraries.maps(
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(8),
                Arbitraries.strings().alpha().numeric().ofMaxLength(12)
        ).ofMaxSize(4);
        Arbitrary<Long> versions = Arbitraries.longs().between(0L, 1_000_000L);
        return Combinators.combine(uuids(), parentIds, names, amounts, tags, attributes, versions, instantsWithNanos())
                .as(ItemState::new);
    }

    @Provide
    Arbitrary<Long> positiveVersionOffsets() {
        return Arbitraries.longs().between(1L, 10_000L);
    }

    @Provide
    Arbitrary<String> actorIds() {
        return Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(24);
    }

    @Provide
    Arbitrary<UUID> uuids() {
        return Arbitraries.longs().tuple2().map(t -> new UUID(t.get1(), t.get2()));
    }

    @Provide
    Arbitrary<Instant> instantsWithNanos() {
        return Combinators.combine(
                Arbitraries.longs().between(
                        Instant.parse("2000-01-01T00:00:00Z").getEpochSecond(),
                        Instant.parse("2040-01-01T00:00:00Z").getEpochSecond()
                ),
                Arbitraries.longs().between(0L, 999_999_999L)
        ).as(Instant::ofEpochSecond);
    }

    private static ItemState sampleItem(
            UUID id,
            UUID parentId,
            String name,
            String amount,
            long version,
            Instant updatedAt
    ) {
        return new ItemState(
                id,
                parentId,
                name,
                new BigDecimal(amount),
                List.of("core"),
                Map.of("env", "test"),
                version,
                updatedAt
        );
    }

    private record StoredProjectionRow(
            byte[] idBytes,
            String name,
            String payload,
            long version,
            Instant updatedAtUtc,
            String calendarZoneId
    ) {
        StoredProjectionRow {
            idBytes = idBytes == null ? null : idBytes.clone();
        }

        @Override
        public byte[] idBytes() {
            return idBytes == null ? null : idBytes.clone();
        }

        StoredProjectionRow withName(String newName) {
            return new StoredProjectionRow(idBytes, newName, payload, version, updatedAtUtc, calendarZoneId);
        }

        StoredProjectionRow withPayload(String newPayload) {
            return new StoredProjectionRow(idBytes, name, newPayload, version, updatedAtUtc, calendarZoneId);
        }

        StoredProjectionRow withVersion(long newVersion) {
            return new StoredProjectionRow(idBytes, name, payload, newVersion, updatedAtUtc, calendarZoneId);
        }

        StoredProjectionRow withUpdatedAtUtc(Instant newUpdatedAt) {
            return new StoredProjectionRow(idBytes, name, payload, version, newUpdatedAt, calendarZoneId);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof StoredProjectionRow that)) {
                return false;
            }
            return version == that.version
                    && Arrays.equals(idBytes, that.idBytes)
                    && Objects.equals(name, that.name)
                    && Objects.equals(payload, that.payload)
                    && Objects.equals(updatedAtUtc, that.updatedAtUtc)
                    && Objects.equals(calendarZoneId, that.calendarZoneId);
        }

        @Override
        public int hashCode() {
            int result = Objects.hash(name, payload, version, updatedAtUtc, calendarZoneId);
            result = 31 * result + Arrays.hashCode(idBytes);
            return result;
        }
    }

    private record FakeConnectionHandle(
            Connection connection,
            AtomicBoolean committedFlag,
            AtomicBoolean rolledBackFlag,
            AtomicBoolean closedFlag
    ) {
        boolean committed() {
            return committedFlag.get();
        }

        boolean rolledBack() {
            return rolledBackFlag.get();
        }

        boolean closed() {
            return closedFlag.get();
        }
    }

    private static final class FakeProjectionDatabase {

        private final Map<ByteBuffer, StoredProjectionRow> rows = new LinkedHashMap<>();
        private final List<String> executedSql = new ArrayList<>();
        private final List<UUID> deletedIdsOrder = new ArrayList<>();
        private final AtomicInteger openConnections = new AtomicInteger();
        private SQLException nextUpdateFailure;
        private Integer nextAffectedRowCountOverride;

        DataSource dataSource() {
            return (DataSource) Proxy.newProxyInstance(
                    DataSource.class.getClassLoader(),
                    new Class<?>[]{DataSource.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getConnection" -> openTrackedConnection().connection();
                        case "toString" -> "FakeProjectionDataSource";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> throw new UnsupportedOperationException("Unsupported DataSource method: " + method.getName());
                    }
            );
        }

        FakeConnectionHandle openTrackedConnection() {
            AtomicBoolean committed = new AtomicBoolean(false);
            AtomicBoolean rolledBack = new AtomicBoolean(false);
            AtomicBoolean closed = new AtomicBoolean(false);
            openConnections.incrementAndGet();

            Connection conn = (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "prepareStatement" -> createPreparedStatement((String) args[0]);
                        case "commit" -> {
                            committed.set(true);
                            yield null;
                        }
                        case "rollback" -> {
                            rolledBack.set(true);
                            yield null;
                        }
                        case "close" -> {
                            if (closed.compareAndSet(false, true)) {
                                openConnections.decrementAndGet();
                            }
                            yield null;
                        }
                        case "isClosed" -> closed.get();
                        case "toString" -> "FakeProjectionConnection";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> throw new UnsupportedOperationException("Unsupported Connection method: " + method.getName());
                    }
            );

            return new FakeConnectionHandle(conn, committed, rolledBack, closed);
        }

        void failNextExecuteUpdateWith(SQLException failure) {
            this.nextUpdateFailure = failure;
        }

        void overrideNextAffectedRowCount(int rowCount) {
            this.nextAffectedRowCountOverride = rowCount;
        }

        StoredProjectionRow rowById(UUID id) {
            StoredProjectionRow row = rows.get(ByteBuffer.wrap(ProjectionDao.uuidToBytes(id)));
            Objects.requireNonNull(row, "Expected row in fake items table for id " + id);
            return row;
        }

        void replaceRow(UUID id, StoredProjectionRow replacement) {
            rows.put(ByteBuffer.wrap(ProjectionDao.uuidToBytes(id)), replacement);
        }

        int rowCount() {
            return rows.size();
        }

        int openConnectionCount() {
            return openConnections.get();
        }

        List<String> executedSql() {
            return List.copyOf(executedSql);
        }

        List<UUID> deletedIdsOrder() {
            return List.copyOf(deletedIdsOrder);
        }

        void clearDeletedIdsOrder() {
            deletedIdsOrder.clear();
        }

        private PreparedStatement createPreparedStatement(String sql) {
            Map<Integer, Object> params = new HashMap<>();
            Map<Integer, String> calendarZones = new HashMap<>();
            AtomicBoolean psClosed = new AtomicBoolean(false);

            return (PreparedStatement) Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[]{PreparedStatement.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "setBytes" -> {
                            byte[] value = (byte[]) args[1];
                            params.put((Integer) args[0], value == null ? null : value.clone());
                            yield null;
                        }
                        case "setString" -> {
                            params.put((Integer) args[0], args[1]);
                            yield null;
                        }
                        case "setLong" -> {
                            params.put((Integer) args[0], args[1]);
                            yield null;
                        }
                        case "setTimestamp" -> {
                            if (args.length != 3 || !(args[2] instanceof Calendar cal)) {
                                throw new AssertionError(
                                        "ProjectionDao must bind DATETIME(6) via setTimestamp(idx, ts, utcCalendar)"
                                );
                            }
                            params.put((Integer) args[0], args[1]);
                            calendarZones.put((Integer) args[0], cal.getTimeZone().getID());
                            yield null;
                        }
                        case "executeUpdate" -> executeUpdate(sql, params, calendarZones);
                        case "executeQuery" -> executeQuery(sql, params);
                        case "close" -> {
                            psClosed.set(true);
                            yield null;
                        }
                        case "isClosed" -> psClosed.get();
                        case "toString" -> "FakeProjectionPreparedStatement[" + sql + "]";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> throw new UnsupportedOperationException(
                                "Unsupported PreparedStatement method: " + method.getName()
                        );
                    }
            );
        }

        private int executeUpdate(
                String sql,
                Map<Integer, Object> params,
                Map<Integer, String> calendarZones
        ) throws SQLException {
            executedSql.add(sql);

            if (nextUpdateFailure != null) {
                SQLException error = nextUpdateFailure;
                nextUpdateFailure = null;
                throw error;
            }
            if (nextAffectedRowCountOverride != null) {
                int overridden = nextAffectedRowCountOverride;
                nextAffectedRowCountOverride = null;
                return overridden;
            }

            String normalized = sql.trim();
            if (normalized.startsWith("INSERT INTO items")) {
                byte[] idBytes = requireBinary16(params.get(1), "INSERT id");
                String name = (String) Objects.requireNonNull(params.get(2), "INSERT name");
                String payload = (String) Objects.requireNonNull(params.get(3), "INSERT payload");
                long version = (Long) Objects.requireNonNull(params.get(4), "INSERT version");
                Timestamp ts = (Timestamp) Objects.requireNonNull(params.get(5), "INSERT updated_at");
                String zoneId = calendarZones.get(5);
                assertEquals("UTC", zoneId, "updated_at must be bound with a UTC Calendar");

                ByteBuffer key = ByteBuffer.wrap(idBytes.clone());
                if (rows.containsKey(key)) {
                    throw new SQLIntegrityConstraintViolationException(
                            "Duplicate entry for key 'items.PRIMARY'",
                            "23000",
                            1062
                    );
                }
                rows.put(
                        key,
                        new StoredProjectionRow(
                                idBytes,
                                name,
                                payload,
                                version,
                                ts.toInstant().truncatedTo(ChronoUnit.MICROS),
                                zoneId
                        )
                );
                return 1;
            }

            if (normalized.startsWith("UPDATE items")) {
                assertTrue(
                        normalized.contains("WHERE id = ? AND version = ?"),
                        "UPDATE must enforce optimistic concurrency via WHERE id = ? AND version = ?"
                );
                String name = (String) Objects.requireNonNull(params.get(1), "UPDATE name");
                String payload = (String) Objects.requireNonNull(params.get(2), "UPDATE payload");
                long newVersion = (Long) Objects.requireNonNull(params.get(3), "UPDATE new version");
                Timestamp ts = (Timestamp) Objects.requireNonNull(params.get(4), "UPDATE updated_at");
                String zoneId = calendarZones.get(4);
                assertEquals("UTC", zoneId, "updated_at must be bound with a UTC Calendar");
                byte[] idBytes = requireBinary16(params.get(5), "UPDATE WHERE id");
                long expectedVersion = (Long) Objects.requireNonNull(params.get(6), "UPDATE WHERE version");

                ByteBuffer key = ByteBuffer.wrap(idBytes.clone());
                StoredProjectionRow current = rows.get(key);
                if (current == null || current.version() != expectedVersion) {
                    return 0;
                }
                rows.put(
                        key,
                        new StoredProjectionRow(
                                idBytes,
                                name,
                                payload,
                                newVersion,
                                ts.toInstant().truncatedTo(ChronoUnit.MICROS),
                                zoneId
                        )
                );
                return 1;
            }

            if (normalized.startsWith("DELETE FROM items")) {
                assertTrue(
                        normalized.contains("WHERE id = ? AND version = ?"),
                        "DELETE must enforce optimistic concurrency via WHERE id = ? AND version = ?"
                );
                byte[] idBytes = requireBinary16(params.get(1), "DELETE WHERE id");
                long expectedVersion = (Long) Objects.requireNonNull(params.get(2), "DELETE WHERE version");

                ByteBuffer key = ByteBuffer.wrap(idBytes.clone());
                StoredProjectionRow current = rows.get(key);
                if (current == null || current.version() != expectedVersion) {
                    return 0;
                }
                rows.remove(key);
                deletedIdsOrder.add(ProjectionDao.bytesToUuid(idBytes));
                return 1;
            }

            throw new SQLException("Unsupported SQL statement in FakeProjectionDatabase: " + sql);
        }

        private ResultSet executeQuery(String sql, Map<Integer, Object> params) throws SQLException {
            executedSql.add(sql);
            if (!sql.trim().startsWith("SELECT id, name, payload, version, updated_at FROM items WHERE id = ?")) {
                throw new SQLException("Unsupported query in FakeProjectionDatabase: " + sql);
            }

            byte[] idBytes = requireBinary16(params.get(1), "SELECT WHERE id");
            StoredProjectionRow found = rows.get(ByteBuffer.wrap(idBytes.clone()));
            List<StoredProjectionRow> result = found == null ? List.of() : List.of(found);
            return createResultSet(result);
        }

        private static ResultSet createResultSet(List<StoredProjectionRow> resultRows) {
            AtomicInteger cursor = new AtomicInteger(-1);
            AtomicBoolean lastWasNull = new AtomicBoolean(false);
            AtomicBoolean rsClosed = new AtomicBoolean(false);

            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(),
                    new Class<?>[]{ResultSet.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "next" -> {
                            int nextIdx = cursor.incrementAndGet();
                            yield nextIdx < resultRows.size();
                        }
                        case "getBytes" -> {
                            StoredProjectionRow row = resultRows.get(cursor.get());
                            int col = (Integer) args[0];
                            if (col != 1) {
                                throw new SQLException("Unexpected getBytes column: " + col);
                            }
                            byte[] val = row.idBytes();
                            lastWasNull.set(val == null);
                            yield val;
                        }
                        case "getString" -> {
                            StoredProjectionRow row = resultRows.get(cursor.get());
                            int col = (Integer) args[0];
                            String val = switch (col) {
                                case 2 -> row.name();
                                case 3 -> row.payload();
                                default -> throw new SQLException("Unexpected getString column: " + col);
                            };
                            lastWasNull.set(val == null);
                            yield val;
                        }
                        case "getLong" -> {
                            StoredProjectionRow row = resultRows.get(cursor.get());
                            int col = (Integer) args[0];
                            if (col != 4) {
                                throw new SQLException("Unexpected getLong column: " + col);
                            }
                            lastWasNull.set(false);
                            yield row.version();
                        }
                        case "getTimestamp" -> {
                            if (args.length != 2 || !(args[1] instanceof Calendar cal)
                                    || !"UTC".equals(cal.getTimeZone().getID())) {
                                throw new AssertionError(
                                        "ProjectionDao must read DATETIME(6) via getTimestamp(idx, utcCalendar)"
                                );
                            }
                            StoredProjectionRow row = resultRows.get(cursor.get());
                            int col = (Integer) args[0];
                            if (col != 5) {
                                throw new SQLException("Unexpected getTimestamp column: " + col);
                            }
                            Instant ts = row.updatedAtUtc();
                            lastWasNull.set(ts == null);
                            yield ts == null ? null : Timestamp.from(ts);
                        }
                        case "wasNull" -> lastWasNull.get();
                        case "close" -> {
                            rsClosed.set(true);
                            yield null;
                        }
                        case "isClosed" -> rsClosed.get();
                        case "toString" -> "FakeProjectionResultSet";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> throw new UnsupportedOperationException(
                                "Unsupported ResultSet method: " + method.getName()
                        );
                    }
            );
        }

        private static byte[] requireBinary16(Object value, String label) {
            if (!(value instanceof byte[] bytes) || bytes.length != ProjectionDao.UUID_BINARY_LENGTH) {
                throw new AssertionError(label + " must be bound as 16-byte BINARY(16)");
            }
            return bytes;
        }
    }
}
