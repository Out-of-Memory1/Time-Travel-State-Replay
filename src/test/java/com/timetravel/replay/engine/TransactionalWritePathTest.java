package com.timetravel.replay.engine;

import com.timetravel.replay.command.Command;
import com.timetravel.replay.command.CreateItemCommand;
import com.timetravel.replay.command.DeleteItemCommand;
import com.timetravel.replay.command.DuplicateCommandException;
import com.timetravel.replay.command.IdempotencyResult;
import com.timetravel.replay.command.TxContext;
import com.timetravel.replay.command.UpdateItemCommand;
import com.timetravel.replay.command.UuidV7Generator;
import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.audit.EntryKind;
import com.timetravel.replay.persistence.audit.NewAuditLogEntry;
import com.timetravel.replay.persistence.projection.ProjectionConflictException;
import com.timetravel.replay.persistence.projection.ProjectionDao;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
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
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Offline JUnit 5 unit tests and jqwik property test (1,000 tries) for WBS 5.2
 * transactional write path ({@link TransactionalWritePath}, {@link StackHook},
 * {@link SnapshotPolicy}, and {@link CommandManager#execute(Command)}).
 */
class TransactionalWritePathTest {

    private static final long TIMEOUT_SECONDS = 10;
    private static final Instant T0 = Instant.parse("2026-12-30T01:00:00.123456789Z");
    private static final Clock FIXED_CLOCK = Clock.fixed(T0, ZoneOffset.UTC);

    private record StackEvent(EntryKind kind, long logId) {
    }

    @Test
    void fullWritePathCommitsAndUpdatesStateStacksAndSnapshotCounterStrictlyAfterCommit() throws Exception {
        FakeTransactionalDb db = new FakeTransactionalDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        List<StackEvent> stackEvents = Collections.synchronizedList(new ArrayList<>());
        List<Long> snapshotLogIds = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<CommandManager> managerRef = new AtomicReference<>();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> {
                    assertTrue(managerRef.get().onWriterThread());
                    assertEquals(logId, managerRef.get().lastCommittedLogId());
                    db.timeline.add("stack:" + kind + ":" + logId);
                    stackEvents.add(new StackEvent(kind, logId));
                },
                logId -> {
                    assertTrue(managerRef.get().onWriterThread());
                    assertEquals(logId, managerRef.get().lastCommittedLogId());
                    db.timeline.add("snapshot:" + logId);
                    snapshotLogIds.add(logId);
                }
        )) {
            managerRef.set(manager);
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 42);
            UUID parentId = ids.nextUuid();
            UUID childId = ids.nextUuid();

            CreateItemCommand createParent = new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), parentId, null, "Parent",
                    new BigDecimal("100.00"), List.of("root"), Map.of("role", "parent"), T0
            );
            CreateItemCommand createChild = new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), childId, parentId, "Child",
                    new BigDecimal("25.50"), List.of("leaf"), Map.of("role", "child"), T0
            );
            UpdateItemCommand updateParent = new UpdateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), parentId, 0L, true, null, "Parent-v1",
                    new BigDecimal("150.25"), List.of("root", "edited"), Map.of("role", "parent"), T0,
                    UpdateItemCommand.DEFAULT_PAYLOAD_VERSION
            );
            DeleteItemCommand deleteSubtree = new DeleteItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), parentId, 1L, T0
            );

            // Execute createParent and check timeline ordering relative to commit.
            IdempotencyResult r1 = manager.execute(createParent).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(1L, assertInstanceOf(IdempotencyResult.Appended.class, r1).logId());
            int commitIdx = db.timeline.indexOf("commit");
            int stackIdx = db.timeline.indexOf("stack:DO:1");
            int snapIdx = db.timeline.indexOf("snapshot:1");
            assertTrue(commitIdx >= 0 && stackIdx > commitIdx && snapIdx > stackIdx,
                    "expected commit -> stack -> snapshot order, got: " + db.timeline);
            assertEquals(1, manager.state().size());
            assertEquals(1L, manager.lastCommittedLogId());
            assertEquals(projectionDao.findById(parentId), manager.state().findItem(parentId));

            // Create child, verifying pre-commit state visibility inside a wrapping Command.
            EngineState preChildState = manager.state();
            Command checkingChild = new Command() {
                @Override
                public UUID commandId() {
                    return createChild.commandId();
                }

                @Override
                public String actorId() {
                    return createChild.actorId();
                }

                @Override
                public Event execute(TxContext tx) throws SQLException {
                    assertTrue(manager.onWriterThread());
                    assertEquals(preChildState, tx.state());
                    assertEquals(preChildState, manager.state());
                    return createChild.execute(tx);
                }
            };
            IdempotencyResult r2 = manager.execute(checkingChild).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(2L, assertInstanceOf(IdempotencyResult.Appended.class, r2).logId());
            assertEquals(2, manager.state().size());

            // Update parent.
            IdempotencyResult r3 = manager.execute(updateParent).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(3L, assertInstanceOf(IdempotencyResult.Appended.class, r3).logId());
            assertEquals("Parent-v1", manager.state().findItem(parentId).orElseThrow().name());
            assertEquals(1L, manager.state().findItem(parentId).orElseThrow().version());
            assertEquals(projectionDao.findById(parentId), manager.state().findItem(parentId));

            // Delete full subtree (parent + child).
            IdempotencyResult r4 = manager.execute(deleteSubtree).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(4L, assertInstanceOf(IdempotencyResult.Appended.class, r4).logId());
            assertEquals(EngineState.empty(), manager.state());
            assertTrue(db.committedItems.isEmpty());
            assertEquals(4L, manager.lastCommittedLogId());

            assertEquals(List.of(
                    new StackEvent(EntryKind.DO, 1L),
                    new StackEvent(EntryKind.DO, 2L),
                    new StackEvent(EntryKind.DO, 3L),
                    new StackEvent(EntryKind.DO, 4L)
            ), stackEvents);
            assertEquals(List.of(1L, 2L, 3L, 4L), snapshotLogIds);
            assertEquals(replayCommitted(db, auditLogDao), manager.state());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void failureBetweenAuditAppendAndCommitRollsBackAndLeavesStateStacksAndCountersUntouched() throws Exception {
        FakeTransactionalDb db = new FakeTransactionalDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        List<StackEvent> stackEvents = new ArrayList<>();
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> stackEvents.add(new StackEvent(kind, logId)),
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 7);
            UUID item1 = ids.nextUuid();
            UUID item2 = ids.nextUuid();
            UUID item3 = ids.nextUuid();

            manager.execute(new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), item1, null, "Baseline",
                    new BigDecimal("10.00"), List.of(), Map.of(), T0
            )).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            EngineState baselineState = manager.state();
            long baselineLogId = manager.lastCommittedLogId();
            int baselineAuditRows = db.committedAudit.size();
            int baselineItems = db.committedItems.size();

            // Inject failure right at commit(), after prepare + projection + audit INSERT already ran.
            SQLException commitFailure = new SQLException("Simulated failure before commit completion", "08S01", 0);
            db.failNextCommit = commitFailure;
            db.timeline.clear();

            CreateItemCommand failedCmd = new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), item2, null, "MustRollback",
                    new BigDecimal("99.99"), List.of(), Map.of(), T0
            );
            ExecutionException ex = assertThrows(ExecutionException.class, () -> manager.execute(failedCmd)
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));

            UnknownCommitOutcomeException unknown = assertInstanceOf(UnknownCommitOutcomeException.class, ex.getCause());
            assertSame(commitFailure, unknown.getCause());
            assertEquals(failedCmd.commandId(), unknown.commandId());
            assertEquals(baselineLogId + 1, unknown.attemptedLogId());
            assertTrue(manager.dirty());
            assertTrue(db.timeline.contains("audit.insert"));
            assertTrue(db.timeline.contains("items.insert"));
            assertTrue(db.timeline.contains("commit.fail"));
            assertTrue(db.timeline.contains("rollback"));
            assertEquals(baselineState, manager.state());
            assertEquals(baselineLogId, manager.lastCommittedLogId());
            assertEquals(List.of(new StackEvent(EntryKind.DO, baselineLogId)), stackEvents);
            assertEquals(1, snapshotCount.get());
            assertEquals(baselineAuditRows, db.committedAudit.size());
            assertEquals(baselineItems, db.committedItems.size());
            assertFalse(db.committedItems.containsKey(keyOf(item2)));

            // Subsequent writes are rejected while dirty without touching the database.
            CreateItemCommand recoveryCmd = new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), item3, null, "Recovered",
                    new BigDecimal("5.00"), List.of(), Map.of(), T0
            );
            db.timeline.clear();
            ExecutionException dirtyEx = assertThrows(ExecutionException.class, () -> manager.execute(recoveryCmd)
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(EngineDirtyException.class, dirtyEx.getCause());
            assertTrue(db.timeline.isEmpty());

            // Explicit rehydration clears dirty state and restores ability to resume writes.
            RehydratedState rehydrated = manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertEquals(baselineState, rehydrated.state());
            assertEquals(baselineLogId, rehydrated.lastCommittedLogId());

            IdempotencyResult next = manager.execute(recoveryCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertInstanceOf(IdempotencyResult.Appended.class, next);
            assertEquals(2, manager.state().size());
            assertEquals(2, stackEvents.size());
            assertEquals(2, snapshotCount.get());
            assertEquals(replayCommitted(db, auditLogDao), manager.state());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void commandProjectionAndAuditFailuresRollbackWithoutTouchingMemoryOrStacks() throws Exception {
        FakeTransactionalDb db = new FakeTransactionalDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        List<StackEvent> stackEvents = new ArrayList<>();
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> stackEvents.add(new StackEvent(kind, logId)),
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 11);
            UUID itemId = ids.nextUuid();
            manager.execute(new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), itemId, null, "Item",
                    new BigDecimal("20.00"), List.of(), Map.of(), T0
            )).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            EngineState baselineState = manager.state();
            long baselineLogId = manager.lastCommittedLogId();

            // (a) Command failure (expectedVersion mismatch).
            db.timeline.clear();
            ExecutionException cmdEx = assertThrows(ExecutionException.class, () -> manager.execute(
                    new UpdateItemCommand(
                            ids.nextUuid(), "alice", ids.nextUuid(), itemId, 99L, true, null, "Bad",
                            new BigDecimal("21.00"), List.of(), Map.of(), T0,
                            UpdateItemCommand.DEFAULT_PAYLOAD_VERSION
                    )
            ).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, cmdEx.getCause());
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));

            // (b) ProjectionConflictException (stale projection row version returned inside command -> conflict on apply).
            UUID conflictItemId = ids.nextUuid();
            db.timeline.clear();
            db.committedItems.put(keyOf(conflictItemId), itemRowFor(new ItemState(
                    conflictItemId, null, "Existing", new BigDecimal("1.00"), List.of(), Map.of(), 0L, T0
            )));
            Command conflictingEmit = new Command() {
                private final UUID cmdId = ids.nextUuid();
                private final UUID eventId = ids.nextUuid();

                @Override
                public UUID commandId() {
                    return cmdId;
                }

                @Override
                public String actorId() {
                    return "alice";
                }

                @Override
                public Event execute(TxContext tx) {
                    return new ItemCreated(eventId, conflictItemId, "alice", T0, 1,
                            new ItemState(conflictItemId, null, "Dup", new BigDecimal("2.00"),
                                    List.of(), Map.of(), 0L, T0));
                }
            };
            ExecutionException projEx = assertThrows(ExecutionException.class,
                    () -> manager.execute(conflictingEmit).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(ProjectionConflictException.class, projEx.getCause());
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            db.committedItems.remove(keyOf(conflictItemId));

            // (c) SQLException during audit_log INSERT after projection INSERT already ran.
            UUID item2 = ids.nextUuid();
            SQLException auditFailure = new SQLException("Disk full on audit_log", "HY000", 1114);
            db.failNextAuditInsert = auditFailure;
            db.timeline.clear();
            ExecutionException auditEx = assertThrows(ExecutionException.class, () -> manager.execute(
                    new CreateItemCommand(
                            ids.nextUuid(), "alice", ids.nextUuid(), item2, null, "Uncommitted",
                            new BigDecimal("50.00"), List.of(), Map.of(), T0
                    )
            ).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(auditFailure, auditEx.getCause());
            assertTrue(db.timeline.contains("items.insert"));
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertFalse(db.committedItems.containsKey(keyOf(item2)));

            assertEquals(baselineState, manager.state());
            assertEquals(baselineLogId, manager.lastCommittedLogId());
            assertEquals(List.of(new StackEvent(EntryKind.DO, baselineLogId)), stackEvents);
            assertEquals(1, snapshotCount.get());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void duplicateCommandIdReturnsOriginalLogIdAndSkipsMemoryStacksAndSnapshotUpdates() throws Exception {
        FakeTransactionalDb db = new FakeTransactionalDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        List<StackEvent> stackEvents = new ArrayList<>();
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> stackEvents.add(new StackEvent(kind, logId)),
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 19);
            UUID cmdId = ids.nextUuid();
            CreateItemCommand create = new CreateItemCommand(
                    cmdId, "alice", ids.nextUuid(), ids.nextUuid(), null, "Once",
                    new BigDecimal("12.34"), List.of("uniq"), Map.of(), T0
            );

            IdempotencyResult first = manager.execute(create).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            long originalLogId = assertInstanceOf(IdempotencyResult.Appended.class, first).logId();
            EngineState stateAfterFirst = manager.state();

            db.timeline.clear();
            IdempotencyResult second = manager.execute(create).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            IdempotencyResult.Duplicate dup = assertInstanceOf(IdempotencyResult.Duplicate.class, second);
            assertEquals(originalLogId, dup.logId());
            assertEquals(cmdId, dup.commandId());
            assertFalse(db.timeline.contains("commit"));
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("items.insert"));
            assertFalse(db.timeline.contains("audit.insert"));

            assertEquals(stateAfterFirst, manager.state());
            assertEquals(originalLogId, manager.lastCommittedLogId());
            assertEquals(List.of(new StackEvent(EntryKind.DO, originalLogId)), stackEvents);
            assertEquals(1, snapshotCount.get());
            assertEquals(1, db.committedAudit.size());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void duplicateCommandExceptionOnLostRaceRollsBackProjectionAndLeavesMemoryUntouched() throws Exception {
        FakeTransactionalDb db = new FakeTransactionalDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        List<StackEvent> stackEvents = new ArrayList<>();
        AtomicInteger snapshotCount = new AtomicInteger();

        UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 23);
        UUID sharedCmdId = ids.nextUuid();
        UUID existingItemId = ids.nextUuid();
        ItemCreated winnerEvent = new ItemCreated(
                ids.nextUuid(), existingItemId, "bob", T0, 1,
                new ItemState(existingItemId, null, "Winner", new BigDecimal("7.00"),
                        List.of(), Map.of(), 0L, T0)
        );
        // Seed audit_log with a "concurrent winner" using sharedCmdId.
        long winnerLogId;
        try (Connection conn = db.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            winnerLogId = auditLogDao.append(conn, NewAuditLogEntry.ofDo(sharedCmdId, winnerEvent));
            conn.commit();
        }

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> stackEvents.add(new StackEvent(kind, logId)),
                logId -> snapshotCount.incrementAndGet()
        )) {
            UUID loserItemId = ids.nextUuid();
            CreateItemCommand loser = new CreateItemCommand(
                    sharedCmdId, "alice", ids.nextUuid(), loserItemId, null, "Loser",
                    new BigDecimal("8.00"), List.of(), Map.of(), T0
            );
            db.hideNextCommandIdRowLookup = true;
            db.timeline.clear();

            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> manager.execute(loser).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            DuplicateCommandException dupEx = assertInstanceOf(DuplicateCommandException.class, ex.getCause());
            assertEquals(sharedCmdId, dupEx.commandId());
            assertEquals(winnerLogId, dupEx.originalLogId());

            assertTrue(db.timeline.contains("items.insert"));
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertFalse(db.committedItems.containsKey(keyOf(loserItemId)));
            assertEquals(1, db.committedAudit.size());
            assertEquals(EngineState.empty(), manager.state());
            assertEquals(0L, manager.lastCommittedLogId());
            assertTrue(stackEvents.isEmpty());
            assertEquals(0, snapshotCount.get());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void optionalNullProjectionDaoRunsCommitFirstWritePathWithoutTouchingItems() throws Exception {
        FakeTransactionalDb db = new FakeTransactionalDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao);
        assertTrue(writePath.projectionDao().isEmpty());

        List<StackEvent> stackEvents = new ArrayList<>();
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> stackEvents.add(new StackEvent(kind, logId)),
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 29);
            UUID itemId = ids.nextUuid();
            CreateItemCommand create = new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), itemId, null, "NoProj",
                    new BigDecimal("3.33"), List.of("a"), Map.of(), T0
            );

            IdempotencyResult r1 = manager.execute(create).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(1L, assertInstanceOf(IdempotencyResult.Appended.class, r1).logId());
            assertEquals(1, manager.state().size());
            assertTrue(db.committedItems.isEmpty());
            assertFalse(db.timeline.contains("items.insert"));

            // Duplicate no-op.
            IdempotencyResult rDup = manager.execute(create).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(1L, assertInstanceOf(IdempotencyResult.Duplicate.class, rDup).logId());
            assertEquals(1, stackEvents.size());
            assertEquals(1, snapshotCount.get());

            // Commit failure rolls back cleanly without touching items.
            db.failNextCommit = new SQLException("boom");
            assertThrows(ExecutionException.class, () -> manager.execute(new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, "Rollback",
                    new BigDecimal("4.44"), List.of(), Map.of(), T0
            )).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(1, manager.state().size());
            assertEquals(1L, manager.lastCommittedLogId());
            assertEquals(1, stackEvents.size());
            assertEquals(1, snapshotCount.get());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void connectionLifecycleValidationSuppressedRollbackErrorAndNoGetOrIsMethods() throws Exception {
        // autoCommit initially true -> toggled false and restored to true.
        FakeTransactionalDb dbAuto = new FakeTransactionalDb();
        dbAuto.initialAutoCommit = true;
        AuditLogDao auditDaoAuto = new AuditLogDao(dbAuto.dataSource());
        TransactionalWritePath pathAuto = new TransactionalWritePath(dbAuto.dataSource(), auditDaoAuto);
        UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 31);
        CreateItemCommand cmd = new CreateItemCommand(
                ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, "Auto",
                new BigDecimal("1.00"), List.of(), Map.of(), T0
        );
        pathAuto.execute(EngineState.empty(), cmd);
        assertEquals(List.of(false, true), dbAuto.autoCommitChanges);
        assertEquals(0, dbAuto.openConnections);

        // autoCommit initially false -> never toggled.
        FakeTransactionalDb dbManual = new FakeTransactionalDb();
        dbManual.initialAutoCommit = false;
        AuditLogDao auditDaoManual = new AuditLogDao(dbManual.dataSource());
        TransactionalWritePath pathManual = new TransactionalWritePath(dbManual.dataSource(), auditDaoManual);
        pathManual.execute(EngineState.empty(), new CreateItemCommand(
                ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, "Manual",
                new BigDecimal("2.00"), List.of(), Map.of(), T0
        ));
        assertEquals(List.of(), dbManual.autoCommitChanges);
        assertEquals(0, dbManual.openConnections);

        // Rollback SQLException is attached as suppressed on a pre-commit primary error.
        SQLException preCommitPrimary = new SQLException("audit insert broke");
        SQLException preCommitRollbackErr = new SQLException("rollback broke on pre-commit");
        dbManual.failNextAuditInsert = preCommitPrimary;
        dbManual.failNextRollback = preCommitRollbackErr;
        SQLException thrownPreCommit = assertThrows(SQLException.class, () -> pathManual.execute(
                EngineState.empty(),
                new CreateItemCommand(
                        ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, "PreCommitDoubleFail",
                        new BigDecimal("3.00"), List.of(), Map.of(), T0
                )
        ));
        assertSame(preCommitPrimary, thrownPreCommit);
        assertEquals(1, thrownPreCommit.getSuppressed().length);
        assertSame(preCommitRollbackErr, thrownPreCommit.getSuppressed()[0]);
        assertEquals(0, dbManual.openConnections);

        // On commit failure + rollback failure, throws UnknownCommitOutcomeException wrapping primary with rollback suppressed.
        SQLException primary = new SQLException("commit broke");
        SQLException rollbackErr = new SQLException("rollback broke");
        dbManual.failNextCommit = primary;
        dbManual.failNextRollback = rollbackErr;
        UnknownCommitOutcomeException thrown = assertThrows(UnknownCommitOutcomeException.class, () -> pathManual.execute(
                EngineState.empty(),
                new CreateItemCommand(
                        ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, "DoubleFail",
                        new BigDecimal("3.00"), List.of(), Map.of(), T0
                )
        ));
        assertSame(primary, thrown.getCause());
        assertEquals(1, primary.getSuppressed().length);
        assertSame(rollbackErr, primary.getSuppressed()[0]);
        assertEquals(0, dbManual.openConnections);

        // Skeleton CommandManager without TransactionalWritePath rejects execute().
        try (CommandManager skeleton = new CommandManager()) {
            assertThrows(IllegalStateException.class, () -> skeleton.execute(cmd));
            assertThrows(NullPointerException.class, () -> skeleton.execute(null));
        }

        // Null validations.
        assertThrows(NullPointerException.class, () -> new TransactionalWritePath(null, auditDaoAuto));
        assertThrows(NullPointerException.class, () -> new TransactionalWritePath(dbAuto.dataSource(), (AuditLogDao) null));
        assertThrows(NullPointerException.class, () -> new TransactionalWritePath(dbAuto.dataSource(), (com.timetravel.replay.command.IdempotencyGuard) null, null));
        assertThrows(NullPointerException.class, () -> new CommandManager(null));
        assertThrows(NullPointerException.class, () -> new CommandManager(pathAuto, null, StackHook.NO_OP, SnapshotPolicy.NO_OP));
        assertThrows(NullPointerException.class, () -> new CommandManager(pathAuto, EngineState.empty(), null, SnapshotPolicy.NO_OP));
        assertThrows(NullPointerException.class, () -> new CommandManager(pathAuto, EngineState.empty(), StackHook.NO_OP, null));
        assertThrows(NullPointerException.class, () -> pathAuto.execute(null, cmd));
        assertThrows(NullPointerException.class, () -> pathAuto.execute(EngineState.empty(), null));
        assertThrows(NullPointerException.class, () -> pathAuto.execute(EngineState.empty(), cmd, null));

        // No public get* or is* methods on new/updated engine types.
        for (Class<?> type : List.of(
                CommandManager.class,
                TransactionalWritePath.class,
                StackHook.class,
                SnapshotPolicy.class
        )) {
            for (Method m : type.getDeclaredMethods()) {
                if (Modifier.isPublic(m.getModifiers())) {
                    assertFalse(
                            m.getName().startsWith("get") || m.getName().startsWith("is"),
                            type.getSimpleName() + " declares forbidden accessor " + m.getName()
                    );
                }
            }
        }
    }

    @Property(tries = 1000)
    void randomSequencesWithDuplicatesAndFailuresPreserveLogProjectionAndMemoryParity(
            @ForAll("ops") List<Integer> ops
    ) throws Exception {
        FakeTransactionalDb db = new FakeTransactionalDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        List<Long> stackLogIds = new ArrayList<>();
        AtomicInteger snapshotCount = new AtomicInteger();
        List<Command> submitted = new ArrayList<>();
        List<UUID> liveItems = new ArrayList<>();
        UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 12345);

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> {
                    assertEquals(EntryKind.DO, kind);
                    stackLogIds.add(logId);
                },
                logId -> snapshotCount.incrementAndGet()
        )) {
            for (int op : ops) {
                int action = Math.floorMod(op, 6);
                boolean injectedAuditFail = false;
                boolean injectedCommitFail = false;
                Command command;
                if (action == 0 || (action == 1 && liveItems.isEmpty())) {
                    UUID itemId = ids.nextUuid();
                    UUID parentId = !liveItems.isEmpty() && (op & 1) == 0
                            ? liveItems.get(Math.floorMod(op, liveItems.size()))
                            : null;
                    command = new CreateItemCommand(
                            ids.nextUuid(), "alice", ids.nextUuid(), itemId, parentId, "Item-" + itemId.toString().substring(0, 8),
                            new BigDecimal("10.00"), List.of("t"), Map.of("k", "v"), T0
                    );
                } else if (action == 1) {
                    UUID targetId = liveItems.get(Math.floorMod(op, liveItems.size()));
                    ItemState current = manager.state().findItem(targetId).orElseThrow();
                    command = new UpdateItemCommand(
                            ids.nextUuid(), "alice", ids.nextUuid(), targetId, current.version(), true, null,
                            "Upd-" + (current.version() + 1), current.amount().add(BigDecimal.ONE),
                            current.tags(), current.attributes(), T0,
                            UpdateItemCommand.DEFAULT_PAYLOAD_VERSION
                    );
                } else if (action == 2 && !liveItems.isEmpty()) {
                    UUID targetId = liveItems.get(Math.floorMod(op, liveItems.size()));
                    command = new DeleteItemCommand(ids.nextUuid(), "alice", ids.nextUuid(), targetId, null, T0);
                } else if (action == 3 && !submitted.isEmpty()) {
                    // Duplicate resubmission.
                    command = submitted.get(Math.floorMod(op, submitted.size()));
                } else if (action == 4) {
                    // Audit INSERT failure.
                    injectedAuditFail = true;
                    db.failNextAuditInsert = new SQLException("injected audit failure");
                    command = new CreateItemCommand(
                            ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, "FailAudit",
                            new BigDecimal("1.00"), List.of(), Map.of(), T0
                    );
                } else {
                    // Commit failure after audit append.
                    injectedCommitFail = true;
                    db.failNextCommit = new SQLException("injected commit failure");
                    command = new CreateItemCommand(
                            ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, "FailCommit",
                            new BigDecimal("2.00"), List.of(), Map.of(), T0
                    );
                }

                try {
                    IdempotencyResult result = manager.execute(command).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    if (result instanceof IdempotencyResult.Appended) {
                        submitted.add(command);
                    }
                    assertFalse(manager.dirty());
                } catch (ExecutionException expected) {
                    if (injectedAuditFail) {
                        assertInstanceOf(SQLException.class, expected.getCause());
                        assertFalse(manager.dirty());
                    } else if (injectedCommitFail) {
                        UnknownCommitOutcomeException unknown =
                                assertInstanceOf(UnknownCommitOutcomeException.class, expected.getCause());
                        assertInstanceOf(SQLException.class, unknown.getCause());
                        assertTrue(manager.dirty());
                        manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                        assertFalse(manager.dirty());
                    } else {
                        assertInstanceOf(SQLException.class, expected.getCause());
                    }
                } finally {
                    db.failNextAuditInsert = null;
                    db.failNextCommit = null;
                }

                liveItems = new ArrayList<>(manager.state().items().keySet());
                liveItems.sort(UuidV7Generator::compareUnsigned);

                EngineState replayed = replayCommitted(db, auditLogDao);
                assertEquals(replayed, manager.state());
                assertEquals(replayed, projectionState(db, projectionDao));

                List<Long> committedIds = new ArrayList<>(db.committedAudit.keySet());
                assertEquals(committedIds, stackLogIds);
                assertEquals(committedIds.size(), snapshotCount.get());
                long expectedLastLogId = committedIds.isEmpty() ? 0L : committedIds.get(committedIds.size() - 1);
                assertEquals(expectedLastLogId, manager.lastCommittedLogId());
            }
            assertEquals(0, db.openConnections);
        }
    }

    @Provide
    Arbitrary<List<Integer>> ops() {
        return Arbitraries.integers().between(0, 1000).list().ofMinSize(1).ofMaxSize(25);
    }

    // ------------------------------------------------------------------ helpers

    private static EngineState replayCommitted(FakeTransactionalDb db, AuditLogDao auditLogDao) throws SQLException {
        EngineState state = EngineState.empty();
        try (Connection conn = db.dataSource().getConnection()) {
            for (Long logId : db.committedAudit.keySet()) {
                Event event = auditLogDao.findById(conn, logId).orElseThrow().event();
                state = StateReducer.apply(state, event);
            }
        }
        return state;
    }

    private static EngineState projectionState(FakeTransactionalDb db, ProjectionDao projectionDao) throws SQLException {
        Map<UUID, ItemState> map = new HashMap<>();
        try (Connection conn = db.dataSource().getConnection()) {
            for (ItemRow row : db.committedItems.values()) {
                UUID id = ProjectionDao.bytesToUuid(row.id());
                map.put(id, projectionDao.findById(conn, id).orElseThrow());
            }
        }
        return new EngineState(map);
    }

    private static ByteBuffer keyOf(UUID uuid) {
        return ByteBuffer.wrap(ProjectionDao.uuidToBytes(uuid));
    }

    private static ItemRow itemRowFor(ItemState item) {
        return new ItemRow(
                ProjectionDao.uuidToBytes(item.id()),
                item.name(),
                com.timetravel.replay.serialization.StateHasher.canonicalJson(item),
                item.version(),
                item.updatedAt()
        );
    }

    private record AuditRow(long logId, byte[] commandId, String entryKind, Long refLogId, String eventType,
                            int payloadVersion, byte[] targetId, String actorId, String payload,
                            Instant createdAt, byte[] prevHash, byte[] rowHash) {
    }

    private record ItemRow(byte[] id, String name, String payload, long version, Instant updatedAt) {
    }

    /**
     * Pure-Java transactional JDBC fake simulating MySQL 8 {@code audit_log} and {@code items}
     * with real commit/rollback snapshots, timeline recording, and failure injection.
     */
    private static final class FakeTransactionalDb {
        private final TreeMap<Long, AuditRow> committedAudit = new TreeMap<>();
        private final Map<ByteBuffer, Long> committedByCommandId = new HashMap<>();
        private final TreeMap<ByteBuffer, ItemRow> committedItems =
                new TreeMap<>((a, b) -> Arrays.compareUnsigned(a.array(), b.array()));
        private final List<String> timeline = Collections.synchronizedList(new ArrayList<>());
        private final List<Boolean> autoCommitChanges = Collections.synchronizedList(new ArrayList<>());

        private long nextAuditId = 1L;
        private boolean initialAutoCommit = true;
        private int openConnections;
        private boolean hideNextCommandIdRowLookup;
        private SQLException failNextCommit;
        private SQLException failNextAuditInsert;
        private SQLException failNextRollback;

        DataSource dataSource() {
            return proxy(DataSource.class, (m, a) -> {
                if ("getConnection".equals(m.getName())) {
                    return openConnection();
                }
                throw new UnsupportedOperationException("DataSource." + m.getName());
            });
        }

        private Connection openConnection() {
            openConnections++;
            boolean[] autoCommit = {initialAutoCommit};
            boolean[] closed = {false};
            TreeMap<Long, AuditRow> workAudit = new TreeMap<>(committedAudit);
            Map<ByteBuffer, Long> workByCmd = new HashMap<>(committedByCommandId);
            TreeMap<ByteBuffer, ItemRow> workItems = new TreeMap<>(committedItems);

            return proxy(Connection.class, (m, a) -> switch (m.getName()) {
                case "getAutoCommit" -> autoCommit[0];
                case "setAutoCommit" -> {
                    boolean next = (Boolean) a[0];
                    autoCommit[0] = next;
                    autoCommitChanges.add(next);
                    if (!next) {
                        workAudit.clear();
                        workAudit.putAll(committedAudit);
                        workByCmd.clear();
                        workByCmd.putAll(committedByCommandId);
                        workItems.clear();
                        workItems.putAll(committedItems);
                    }
                    yield null;
                }
                case "isClosed" -> closed[0];
                case "prepareStatement" -> statement((String) a[0], workAudit, workByCmd, workItems, autoCommit);
                case "commit" -> {
                    if (failNextCommit != null) {
                        SQLException f = failNextCommit;
                        failNextCommit = null;
                        timeline.add("commit.fail");
                        throw f;
                    }
                    committedAudit.clear();
                    committedAudit.putAll(workAudit);
                    committedByCommandId.clear();
                    committedByCommandId.putAll(workByCmd);
                    committedItems.clear();
                    committedItems.putAll(workItems);
                    timeline.add("commit");
                    yield null;
                }
                case "rollback" -> {
                    if (failNextRollback != null) {
                        SQLException f = failNextRollback;
                        failNextRollback = null;
                        timeline.add("rollback.fail");
                        throw f;
                    }
                    workAudit.clear();
                    workAudit.putAll(committedAudit);
                    workByCmd.clear();
                    workByCmd.putAll(committedByCommandId);
                    workItems.clear();
                    workItems.putAll(committedItems);
                    timeline.add("rollback");
                    yield null;
                }
                case "close" -> {
                    if (!closed[0]) {
                        closed[0] = true;
                        openConnections--;
                    }
                    yield null;
                }
                default -> throw new UnsupportedOperationException("Connection." + m.getName());
            });
        }

        private PreparedStatement statement(
                String sql,
                TreeMap<Long, AuditRow> workAudit,
                Map<ByteBuffer, Long> workByCmd,
                TreeMap<ByteBuffer, ItemRow> workItems,
                boolean[] autoCommit
        ) {
            Map<Integer, Object> params = new HashMap<>();
            long[] generated = {-1L};
            return proxy(PreparedStatement.class, (m, a) -> switch (m.getName()) {
                case "setBytes" -> {
                    params.put((Integer) a[0], a[1] == null ? null : ((byte[]) a[1]).clone());
                    yield null;
                }
                case "setString", "setInt", "setLong" -> {
                    params.put((Integer) a[0], a[1]);
                    yield null;
                }
                case "setNull" -> {
                    params.put((Integer) a[0], null);
                    yield null;
                }
                case "setTimestamp" -> {
                    params.put((Integer) a[0], ((Timestamp) a[1]).toInstant());
                    yield null;
                }
                case "executeUpdate" -> {
                    int affected = executeUpdate(sql, params, workAudit, workByCmd, workItems, generated);
                    if (autoCommit[0]) {
                        committedAudit.clear();
                        committedAudit.putAll(workAudit);
                        committedByCommandId.clear();
                        committedByCommandId.putAll(workByCmd);
                        committedItems.clear();
                        committedItems.putAll(workItems);
                    }
                    yield affected;
                }
                case "setFetchSize" -> null;
                case "getGeneratedKeys" -> longResult(generated[0]);
                case "executeQuery" -> executeQuery(sql, params, workAudit, workByCmd, workItems);
                case "close" -> null;
                default -> throw new UnsupportedOperationException("PreparedStatement." + m.getName());
            });
        }

        private int executeUpdate(
                String sql,
                Map<Integer, Object> params,
                TreeMap<Long, AuditRow> workAudit,
                Map<ByteBuffer, Long> workByCmd,
                TreeMap<ByteBuffer, ItemRow> workItems,
                long[] generated
        ) throws SQLException {
            if (sql.startsWith("INSERT INTO audit_log")) {
                if (failNextAuditInsert != null) {
                    SQLException f = failNextAuditInsert;
                    failNextAuditInsert = null;
                    throw f;
                }
                ByteBuffer key = ByteBuffer.wrap((byte[]) params.get(1));
                if (workByCmd.containsKey(key)) {
                    throw new SQLIntegrityConstraintViolationException(
                            "Duplicate entry for key 'audit_log.command_id'", "23000", 1062);
                }
                long id = nextAuditId++;
                workAudit.put(id, new AuditRow(
                        id,
                        (byte[]) params.get(1),
                        (String) params.get(2),
                        (Long) params.get(3),
                        (String) params.get(4),
                        (Integer) params.get(5),
                        (byte[]) params.get(6),
                        (String) params.get(7),
                        (String) params.get(8),
                        (Instant) params.get(9),
                        (byte[]) params.get(10),
                        (byte[]) params.get(11)
                ));
                workByCmd.put(key, id);
                generated[0] = id;
                timeline.add("audit.insert");
                return 1;
            }
            if (sql.startsWith("INSERT INTO items")) {
                byte[] id = (byte[]) params.get(1);
                ByteBuffer key = ByteBuffer.wrap(id);
                if (workItems.containsKey(key)) {
                    throw new SQLIntegrityConstraintViolationException(
                            "Duplicate entry for key 'items.PRIMARY'", "23000", 1062);
                }
                workItems.put(key, new ItemRow(
                        id,
                        (String) params.get(2),
                        (String) params.get(3),
                        (Long) params.get(4),
                        (Instant) params.get(5)
                ));
                timeline.add("items.insert");
                return 1;
            }
            if (sql.startsWith("UPDATE items")) {
                byte[] id = (byte[]) params.get(5);
                long expectedVersion = (Long) params.get(6);
                ByteBuffer key = ByteBuffer.wrap(id);
                ItemRow existing = workItems.get(key);
                if (existing == null || existing.version() != expectedVersion) {
                    return 0;
                }
                workItems.put(key, new ItemRow(
                        id,
                        (String) params.get(1),
                        (String) params.get(2),
                        (Long) params.get(3),
                        (Instant) params.get(4)
                ));
                timeline.add("items.update");
                return 1;
            }
            if (sql.startsWith("DELETE FROM items")) {
                byte[] id = (byte[]) params.get(1);
                long expectedVersion = (Long) params.get(2);
                ByteBuffer key = ByteBuffer.wrap(id);
                ItemRow existing = workItems.get(key);
                if (existing == null || existing.version() != expectedVersion) {
                    return 0;
                }
                workItems.remove(key);
                timeline.add("items.delete");
                return 1;
            }
            throw new UnsupportedOperationException("Unexpected UPDATE SQL: " + sql);
        }

        private ResultSet executeQuery(
                String sql,
                Map<Integer, Object> params,
                TreeMap<Long, AuditRow> workAudit,
                Map<ByteBuffer, Long> workByCmd,
                TreeMap<ByteBuffer, ItemRow> workItems
        ) {
            if (sql.startsWith("SELECT log_id FROM audit_log WHERE command_id = ?")) {
                Long id = workByCmd.get(ByteBuffer.wrap((byte[]) params.get(1)));
                return longResult(id == null ? -1L : id);
            }
            if (sql.contains("FROM audit_log WHERE command_id = ?")) {
                if (hideNextCommandIdRowLookup) {
                    hideNextCommandIdRowLookup = false;
                    return auditResult(List.of());
                }
                Long id = workByCmd.get(ByteBuffer.wrap((byte[]) params.get(1)));
                return auditResult(id == null ? List.of() : List.of(workAudit.get(id)));
            }
            if (sql.contains("FROM audit_log WHERE log_id > ? ORDER BY log_id ASC")) {
                long afterLogId = (Long) params.get(1);
                return auditResult(new ArrayList<>(workAudit.tailMap(afterLogId, false).values()));
            }
            if (sql.contains("FROM audit_log WHERE log_id = ?")) {
                AuditRow row = workAudit.get((Long) params.get(1));
                return auditResult(row == null ? List.of() : List.of(row));
            }
            if (sql.startsWith("SELECT id, name, payload, version, updated_at FROM items WHERE id = ?")) {
                ItemRow row = workItems.get(ByteBuffer.wrap((byte[]) params.get(1)));
                return itemResult(row == null ? List.of() : List.of(row));
            }
            if (sql.startsWith("SELECT id, name, payload, version, updated_at FROM items ORDER BY id ASC")) {
                return itemResult(new ArrayList<>(workItems.values()));
            }
            throw new UnsupportedOperationException("Unexpected SELECT SQL: " + sql);
        }

        private static ResultSet longResult(long valueOrNegative) {
            boolean[] consumed = {false};
            return proxy(ResultSet.class, (m, a) -> switch (m.getName()) {
                case "next" -> {
                    boolean has = valueOrNegative > 0 && !consumed[0];
                    consumed[0] = true;
                    yield has;
                }
                case "getLong" -> valueOrNegative;
                case "wasNull" -> false;
                case "close" -> null;
                default -> throw new UnsupportedOperationException("ResultSet." + m.getName());
            });
        }

        private static ResultSet auditResult(List<AuditRow> result) {
            int[] idx = {-1};
            boolean[] wasNull = {false};
            return proxy(ResultSet.class, (m, a) -> {
                switch (m.getName()) {
                    case "next":
                        return ++idx[0] < result.size();
                    case "wasNull":
                        return wasNull[0];
                    case "close":
                        return null;
                    default:
                        break;
                }
                AuditRow r = result.get(idx[0]);
                int col = (Integer) a[0];
                Object value = switch (col) {
                    case 1 -> r.logId();
                    case 2 -> r.commandId().clone();
                    case 3 -> r.entryKind();
                    case 4 -> r.refLogId();
                    case 5 -> r.eventType();
                    case 6 -> r.payloadVersion();
                    case 7 -> r.targetId().clone();
                    case 8 -> r.actorId();
                    case 9 -> r.payload();
                    case 10 -> {
                        assertInstanceOf(Calendar.class, a[1], "explicit UTC Calendar expected");
                        yield Timestamp.from(r.createdAt());
                    }
                    case 11 -> r.prevHash();
                    case 12 -> r.rowHash();
                    default -> throw new SQLException("Unexpected audit_log column " + col);
                };
                wasNull[0] = value == null;
                if (value == null && "getLong".equals(m.getName())) {
                    return 0L;
                }
                return value;
            });
        }

        private static ResultSet itemResult(List<ItemRow> result) {
            int[] idx = {-1};
            boolean[] wasNull = {false};
            return proxy(ResultSet.class, (m, a) -> {
                switch (m.getName()) {
                    case "next":
                        return ++idx[0] < result.size();
                    case "wasNull":
                        return wasNull[0];
                    case "close":
                        return null;
                    default:
                        break;
                }
                ItemRow r = result.get(idx[0]);
                int col = (Integer) a[0];
                Object value = switch (col) {
                    case 1 -> r.id().clone();
                    case 2 -> r.name();
                    case 3 -> r.payload();
                    case 4 -> r.version();
                    case 5 -> {
                        assertInstanceOf(Calendar.class, a[1], "explicit UTC Calendar expected");
                        yield Timestamp.from(r.updatedAt());
                    }
                    default -> throw new SQLException("Unexpected items column " + col);
                };
                wasNull[0] = value == null;
                return value;
            });
        }
    }

    private interface Handler {
        Object invoke(Method method, Object[] args) throws Throwable;
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> iface, Handler handler) {
        return (T) Proxy.newProxyInstance(iface.getClassLoader(), new Class<?>[]{iface}, (p, m, a) -> {
            if (m.getDeclaringClass() == Object.class) {
                return switch (m.getName()) {
                    case "toString" -> iface.getSimpleName() + "Fake";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> throw new UnsupportedOperationException(m.getName());
                };
            }
            return handler.invoke(m, a == null ? new Object[0] : a);
        });
    }
}
