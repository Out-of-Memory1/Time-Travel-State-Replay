package com.timetravel.replay.engine;

import com.timetravel.replay.command.Command;
import com.timetravel.replay.command.CreateItemCommand;
import com.timetravel.replay.command.DeleteItemCommand;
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
import com.timetravel.replay.persistence.projection.ProjectionConflictException;
import com.timetravel.replay.persistence.projection.ProjectionDao;
import com.timetravel.replay.serialization.StateHasher;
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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Offline JUnit 5 unit, failure-injection, and jqwik property tests (1,000 tries) for
 * WBS 5.3 unknown commit outcome and dirty-state gating.
 */
class DirtyStateGateTest {

    private static final long TIMEOUT_SECONDS = 10;
    private static final Instant T0 = Instant.parse("2026-12-30T02:00:00.123456789Z");
    private static final Clock FIXED_CLOCK = Clock.fixed(T0, ZoneOffset.UTC);

    private record StackEvent(EntryKind kind, long logId) {
    }

    @Test
    void ambiguousCommitFailureWhereDbRolledBackMarksDirtyRejectsWritesAndRecoversAfterRehydration()
            throws Exception {
        FakeDirtyDb db = new FakeDirtyDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        List<StackEvent> stackEvents = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> stackEvents.add(new StackEvent(kind, logId)),
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 101);
            UUID baselineId = ids.nextUuid();
            CreateItemCommand baselineCmd = createCmd(ids, baselineId, "Baseline", "10.00");

            IdempotencyResult baseRes = manager.execute(baselineCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(1L, assertInstanceOf(IdempotencyResult.Appended.class, baseRes).logId());
            EngineState baselineState = manager.state();
            assertFalse(manager.dirty());
            assertTrue(manager.dirtyCause().isEmpty());

            // Inject ambiguous commit drop where the DB rolled back.
            SQLException commitDrop = new SQLException("Communications link failure during commit", "08S01", 0);
            db.failNextCommit = commitDrop;
            UUID failedItemId = ids.nextUuid();
            CreateItemCommand failedCmd = createCmd(ids, failedItemId, "AmbiguousRollback", "55.00");

            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> manager.execute(failedCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            UnknownCommitOutcomeException unknown =
                    assertInstanceOf(UnknownCommitOutcomeException.class, ex.getCause());
            assertEquals(failedCmd.commandId(), unknown.commandId());
            assertEquals(2L, unknown.attemptedLogId());
            assertSame(commitDrop, unknown.getCause());

            assertTrue(manager.dirty());
            assertEquals(Optional.of(unknown), manager.dirtyCause());
            assertEquals(baselineState, manager.state());
            assertEquals(1L, manager.lastCommittedLogId());
            assertEquals(List.of(new StackEvent(EntryKind.DO, 1L)), stackEvents);
            assertEquals(1, snapshotCount.get());
            assertEquals(1, db.committedAudit.size());
            assertFalse(db.committedItems.containsKey(keyOf(failedItemId)));

            // Subsequent writes are rejected immediately without opening any DB connection.
            int connectionsBefore = db.connectionOpenCount;
            CreateItemCommand rejectedCmd = createCmd(ids, ids.nextUuid(), "Rejected", "1.00");
            ExecutionException dirtyEx = assertThrows(ExecutionException.class,
                    () -> manager.execute(rejectedCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            EngineDirtyException dirty = assertInstanceOf(EngineDirtyException.class, dirtyEx.getCause());
            assertEquals(Optional.of(failedCmd.commandId()), dirty.failedCommandId());
            assertEquals(OptionalLong.of(2L), dirty.attemptedLogId());
            assertSame(unknown, dirty.getCause());
            assertEquals(connectionsBefore, db.connectionOpenCount);

            // Explicit rehydration restores baseline and clears the dirty marker.
            RehydratedState rehydrated = manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertTrue(manager.dirtyCause().isEmpty());
            assertEquals(baselineState, rehydrated.state());
            assertEquals(1L, rehydrated.lastCommittedLogId());
            assertEquals(1L, rehydrated.replayedEntries());
            assertEquals(baselineState, manager.state());
            assertEquals(1L, manager.lastCommittedLogId());

            // Resubmitting failedCmd and executing a new command both succeed with full parity.
            IdempotencyResult retryRes = manager.execute(failedCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertInstanceOf(IdempotencyResult.Appended.class, retryRes);
            IdempotencyResult newRes = manager.execute(rejectedCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertInstanceOf(IdempotencyResult.Appended.class, newRes);

            assertEquals(3, manager.state().size());
            assertEquals(replayCommitted(db, auditLogDao), manager.state());
            assertEquals(projectionState(db, projectionDao), manager.state());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void ambiguousCommitFailureWhereDbActuallyCommittedNeverGuessesAndRehydratesCommittedRow()
            throws Exception {
        FakeDirtyDb db = new FakeDirtyDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        List<StackEvent> stackEvents = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> stackEvents.add(new StackEvent(kind, logId)),
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 202);
            UUID baselineId = ids.nextUuid();
            manager.execute(createCmd(ids, baselineId, "Baseline", "10.00"))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState baselineState = manager.state();

            // Simulate TCP drop AFTER server committed the transaction but BEFORE client ACK.
            SQLException ackLost = new SQLException("Connection reset after server commit", "08S01", 0);
            db.persistThenFailNextCommit = ackLost;
            UUID persistedItemId = ids.nextUuid();
            CreateItemCommand ambiguousCmd = createCmd(ids, persistedItemId, "CommittedOnServer", "77.77");

            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> manager.execute(ambiguousCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            UnknownCommitOutcomeException unknown =
                    assertInstanceOf(UnknownCommitOutcomeException.class, ex.getCause());
            assertEquals(ambiguousCmd.commandId(), unknown.commandId());
            assertEquals(2L, unknown.attemptedLogId());
            assertSame(ackLost, unknown.getCause());

            // Engine MUST NOT guess whether the commit happened: memory/stacks stay at baseline.
            assertTrue(manager.dirty());
            assertEquals(baselineState, manager.state());
            assertEquals(1L, manager.lastCommittedLogId());
            assertEquals(List.of(new StackEvent(EntryKind.DO, 1L)), stackEvents);
            assertEquals(1, snapshotCount.get());
            assertEquals(2, db.committedAudit.size());
            assertTrue(db.committedItems.containsKey(keyOf(persistedItemId)));

            // Writes rejected while dirty.
            int connectionsBefore = db.connectionOpenCount;
            ExecutionException dirtyEx = assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "Blocked", "2.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(EngineDirtyException.class, dirtyEx.getCause());
            assertEquals(connectionsBefore, db.connectionOpenCount);

            // Rehydration replays committed row from audit_log and advances live state to log_id=2.
            RehydratedState rehydrated = manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertEquals(2L, rehydrated.lastCommittedLogId());
            assertEquals(2L, rehydrated.replayedEntries());
            assertEquals(2, manager.state().size());
            assertEquals(2L, manager.lastCommittedLogId());
            assertTrue(manager.state().findItem(persistedItemId).isPresent());
            assertEquals(replayCommitted(db, auditLogDao), manager.state());

            // Resubmitting original command resolves to Duplicate (no second row, no double apply).
            IdempotencyResult dupRes = manager.execute(ambiguousCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            IdempotencyResult.Duplicate dup = assertInstanceOf(IdempotencyResult.Duplicate.class, dupRes);
            assertEquals(2L, dup.logId());
            assertEquals(2, db.committedAudit.size());

            // Subsequent update on top of the rehydrated item succeeds cleanly.
            UpdateItemCommand updateCmd = new UpdateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), persistedItemId, 0L, true, null,
                    "CommittedOnServer-v1", new BigDecimal("88.88"), List.of("updated"), Map.of(), T0,
                    UpdateItemCommand.DEFAULT_PAYLOAD_VERSION
            );
            IdempotencyResult updRes = manager.execute(updateCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(3L, assertInstanceOf(IdempotencyResult.Appended.class, updRes).logId());
            assertEquals("CommittedOnServer-v1", manager.state().findItem(persistedItemId).orElseThrow().name());
            assertEquals(replayCommitted(db, auditLogDao), manager.state());
            assertEquals(projectionState(db, projectionDao), manager.state());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void queuedWritesBehindAmbiguousCommitFailureAreRejectedWithoutTouchingDatabase() throws Exception {
        FakeDirtyDb db = new FakeDirtyDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                StackHook.NO_OP,
                SnapshotPolicy.NO_OP
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 303);
            CountDownLatch gateEntered = new CountDownLatch(1);
            CountDownLatch releaseGate = new CountDownLatch(1);

            CompletableFuture<Void> blocker = manager.submit(() -> {
                gateEntered.countDown();
                releaseGate.await();
                return null;
            });
            assertTrue(gateEntered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

            db.failNextCommit = new SQLException("drop on cmd1", "08S01", 0);
            CompletableFuture<IdempotencyResult> f1 = manager.execute(createCmd(ids, ids.nextUuid(), "Cmd1", "1.00"));
            AtomicBoolean cmd2Ran = new AtomicBoolean(false);
            AtomicBoolean cmd3Ran = new AtomicBoolean(false);
            CreateItemCommand base2 = createCmd(ids, ids.nextUuid(), "Cmd2", "2.00");
            CreateItemCommand base3 = createCmd(ids, ids.nextUuid(), "Cmd3", "3.00");
            CompletableFuture<IdempotencyResult> f2 = manager.execute(trackingCmd(base2, cmd2Ran));
            CompletableFuture<IdempotencyResult> f3 = manager.execute(trackingCmd(base3, cmd3Ran));

            int connectionsBefore = db.connectionOpenCount;
            releaseGate.countDown();
            blocker.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            ExecutionException e1 = assertThrows(ExecutionException.class,
                    () -> f1.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(UnknownCommitOutcomeException.class, e1.getCause());

            ExecutionException e2 = assertThrows(ExecutionException.class,
                    () -> f2.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(EngineDirtyException.class, e2.getCause());

            ExecutionException e3 = assertThrows(ExecutionException.class,
                    () -> f3.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(EngineDirtyException.class, e3.getCause());

            assertFalse(cmd2Ran.get());
            assertFalse(cmd3Ran.get());
            // Only cmd1 opened a connection; cmd2 and cmd3 were rejected before touching the DB.
            assertEquals(connectionsBefore + 1, db.connectionOpenCount);
            assertTrue(manager.dirty());

            manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());

            IdempotencyResult r4 = manager.execute(createCmd(ids, ids.nextUuid(), "Cmd4", "4.00"))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertInstanceOf(IdempotencyResult.Appended.class, r4);
            assertEquals(1, manager.state().size());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void failedRehydrationKeepsEngineDirtyUntilSubsequentRehydrationSucceeds() throws Exception {
        FakeDirtyDb db = new FakeDirtyDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                StackHook.NO_OP,
                SnapshotPolicy.NO_OP
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 404);
            UUID baseId = ids.nextUuid();
            manager.execute(createCmd(ids, baseId, "Base", "5.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState baseline = manager.state();

            db.failNextCommit = new SQLException("drop", "08S01", 0);
            ExecutionException commitEx = assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "Fail", "6.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            Throwable originalDirtyCause = assertInstanceOf(UnknownCommitOutcomeException.class, commitEx.getCause());
            assertTrue(manager.dirty());
            assertEquals(Optional.of(originalDirtyCause), manager.dirtyCause());

            // 1) Default rehydrate() fails on SQLException during readAfter.
            SQLException readFailure = new SQLException("DB unavailable for replay", "08S01", 0);
            db.failNextReadAfter = readFailure;
            ExecutionException rh1 = assertThrows(ExecutionException.class,
                    () -> manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(readFailure, rh1.getCause());
            assertTrue(manager.dirty());
            assertEquals(Optional.of(originalDirtyCause), manager.dirtyCause());

            // 2) Custom RehydrationSource returning null fails with NullPointerException.
            ExecutionException rh2 = assertThrows(ExecutionException.class,
                    () -> manager.rehydrate(() -> null).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(NullPointerException.class, rh2.getCause());
            assertTrue(manager.dirty());
            assertEquals(Optional.of(originalDirtyCause), manager.dirtyCause());

            // 3) Custom RehydrationSource throwing checked exception keeps dirty.
            Exception sourceErr = new Exception("snapshot checksum mismatch");
            ExecutionException rh3 = assertThrows(ExecutionException.class,
                    () -> manager.rehydrate(() -> {
                        throw sourceErr;
                    }).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(sourceErr, rh3.getCause());
            assertTrue(manager.dirty());
            assertEquals(Optional.of(originalDirtyCause), manager.dirtyCause());

            // Writes are still rejected.
            assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "StillBlocked", "7.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));

            // 4) Subsequent default rehydrate() succeeds and clears dirty state.
            RehydratedState ok = manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertTrue(manager.dirtyCause().isEmpty());
            assertEquals(baseline, ok.state());
            assertEquals(1L, ok.lastCommittedLogId());

            // 5) Custom RehydrationSource succeeds and updates committed position.
            RehydratedState custom = RehydratedState.of(baseline, 1L);
            RehydratedState okCustom = manager.rehydrate(() -> custom).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(custom, okCustom);
            assertFalse(manager.dirty());

            IdempotencyResult after = manager.execute(createCmd(ids, ids.nextUuid(), "Resumed", "8.00"))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertInstanceOf(IdempotencyResult.Appended.class, after);
            assertEquals(2, manager.state().size());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void preCommitFailuresAndPostCommitCleanupErrorsDoNotMarkDirtyWhilePostCommitHookFailureDoes()
            throws Exception {
        FakeDirtyDb db = new FakeDirtyDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        AtomicBoolean failNextStackHook = new AtomicBoolean(false);
        RuntimeException hookBoom = new RuntimeException("stack hook boom");

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                (kind, logId) -> {
                    if (failNextStackHook.getAndSet(false)) {
                        throw hookBoom;
                    }
                },
                SnapshotPolicy.NO_OP
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 505);

            // (a) Pre-commit "08S01" on audit_log INSERT does NOT mark dirty.
            SQLException preCommitLinkDrop = new SQLException("link drop before commit", "08S01", 0);
            db.failNextAuditInsert = preCommitLinkDrop;
            ExecutionException exA = assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "PreAudit", "1.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(preCommitLinkDrop, exA.getCause());
            assertFalse(manager.dirty());

            // (b) ProjectionConflictException does NOT mark dirty.
            UUID existingId = ids.nextUuid();
            db.committedItems.put(keyOf(existingId), itemRowFor(new ItemState(
                    existingId, null, "Existing", new BigDecimal("1.00"), List.of(), Map.of(), 0L, T0
            )));
            Command conflictingCmd = new Command() {
                private final UUID cmdId = ids.nextUuid();
                private final UUID evId = ids.nextUuid();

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
                    return new ItemCreated(evId, existingId, "alice", T0, 1,
                            new ItemState(existingId, null, "Dup", new BigDecimal("2.00"),
                                    List.of(), Map.of(), 0L, T0));
                }
            };
            ExecutionException exB = assertThrows(ExecutionException.class,
                    () -> manager.execute(conflictingCmd).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(ProjectionConflictException.class, exB.getCause());
            assertFalse(manager.dirty());
            db.committedItems.remove(keyOf(existingId));

            // (c) Command error does NOT mark dirty.
            UUID missingId = ids.nextUuid();
            ExecutionException exC = assertThrows(ExecutionException.class, () -> manager.execute(
                    new UpdateItemCommand(
                            ids.nextUuid(), "alice", ids.nextUuid(), missingId, 0L, true, null, "Missing",
                            new BigDecimal("1.00"), List.of(), Map.of(), T0,
                            UpdateItemCommand.DEFAULT_PAYLOAD_VERSION
                    )
            ).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, exC.getCause());
            assertFalse(manager.dirty());

            // (d) getConnection() failure does NOT mark dirty.
            SQLException getConnErr = new SQLException("pool exhausted", "08001", 0);
            db.failNextGetConnection = getConnErr;
            ExecutionException exD = assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "NoConn", "1.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(getConnErr, exD.getCause());
            assertFalse(manager.dirty());

            // (e) Post-commit conn.close() and setAutoCommit(true) failures do NOT mark dirty.
            SQLException closeErr = new SQLException("close failed after commit");
            db.failNextClose = closeErr;
            ExecutionException exE1 = assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "CloseFail", "2.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(closeErr, exE1.getCause());
            assertFalse(manager.dirty());
            assertEquals(1, manager.state().size());
            assertEquals(1L, manager.lastCommittedLogId());

            SQLException restoreErr = new SQLException("restore autoCommit failed after commit");
            db.failNextRestoreAutoCommit = restoreErr;
            ExecutionException exE2 = assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "RestoreFail", "3.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(restoreErr, exE2.getCause());
            assertFalse(manager.dirty());
            assertEquals(2, manager.state().size());
            assertEquals(2L, manager.lastCommittedLogId());

            // (f) Post-commit StackHook failure DOES mark dirty, rejects writes, and recovers on rehydrate.
            failNextStackHook.set(true);
            ExecutionException exF = assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "HookFail", "4.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(hookBoom, exF.getCause());
            assertTrue(manager.dirty());
            assertEquals(Optional.of(hookBoom), manager.dirtyCause());

            ExecutionException rejected = assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "BlockedAfterHook", "5.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(EngineDirtyException.class, rejected.getCause());

            manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertEquals(3, manager.state().size());
            assertEquals(3L, manager.lastCommittedLogId());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void validationSuppressedExceptionsShutdownRehydrationAndNoGetOrIsMethods() throws Exception {
        UUID cmdId = UUID.randomUUID();
        RuntimeException cause = new RuntimeException("root");

        // UnknownCommitOutcomeException validations.
        assertThrows(NullPointerException.class,
                () -> new UnknownCommitOutcomeException(null, 1L, "msg", cause));
        assertThrows(NullPointerException.class,
                () -> new UnknownCommitOutcomeException(cmdId, 1L, null, cause));
        assertThrows(IllegalArgumentException.class,
                () -> new UnknownCommitOutcomeException(cmdId, 0L, "msg", cause));
        assertThrows(IllegalArgumentException.class,
                () -> new UnknownCommitOutcomeException(cmdId, -5L, "msg", cause));
        UnknownCommitOutcomeException validUnknown =
                new UnknownCommitOutcomeException(cmdId, 9L, "msg", null);
        assertEquals(cmdId, validUnknown.commandId());
        assertEquals(9L, validUnknown.attemptedLogId());

        // EngineDirtyException validations.
        assertThrows(NullPointerException.class, () -> new EngineDirtyException(null));
        assertThrows(IllegalArgumentException.class, () -> new EngineDirtyException("   "));
        assertThrows(NullPointerException.class,
                () -> new EngineDirtyException("msg", null, null, null, null));
        assertThrows(IllegalArgumentException.class,
                () -> new EngineDirtyException("msg", " ", null, null, null));
        assertThrows(IllegalArgumentException.class,
                () -> new EngineDirtyException("msg", "reason", cmdId, 0L, null));
        assertThrows(IllegalArgumentException.class,
                () -> new EngineDirtyException("msg", "reason", cmdId, -1L, null));
        EngineDirtyException simpleDirty = new EngineDirtyException("dirty");
        assertEquals("dirty", simpleDirty.reason());
        assertTrue(simpleDirty.failedCommandId().isEmpty());
        assertTrue(simpleDirty.attemptedLogId().isEmpty());

        // RehydratedState validations.
        assertThrows(NullPointerException.class, () -> new RehydratedState(null, 0L, 0L));
        assertThrows(IllegalArgumentException.class,
                () -> new RehydratedState(EngineState.empty(), -1L, 0L));
        assertThrows(IllegalArgumentException.class,
                () -> new RehydratedState(EngineState.empty(), 0L, -1L));
        assertThrows(IllegalArgumentException.class,
                () -> new RehydratedState(EngineState.empty(), 0L, 1L));
        assertEquals(new RehydratedState(EngineState.empty(), 0L, 0L), RehydratedState.empty());
        assertEquals(new RehydratedState(EngineState.empty(), 5L, 0L),
                RehydratedState.of(EngineState.empty(), 5L));

        // Skeleton CommandManager rehydrate validations and post-shutdown rejection.
        CommandManager skeleton = new CommandManager();
        assertThrows(IllegalStateException.class, skeleton::rehydrate);
        assertThrows(NullPointerException.class, () -> skeleton.rehydrate(null));
        skeleton.shutdown();
        ExecutionException shutEx = assertThrows(ExecutionException.class,
                () -> skeleton.rehydrate(RehydratedState::empty).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertInstanceOf(RejectedExecutionException.class, shutEx.getCause());
        skeleton.close();

        // Simultaneous commit + rollback + setAutoCommit + close failures preserve suppressed chain.
        FakeDirtyDb db = new FakeDirtyDb();
        db.initialAutoCommit = true;
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao);
        UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 606);

        SQLException commitEx = new SQLException("commit fail", "08S01", 0);
        SQLException rollbackEx = new SQLException("rollback fail");
        SQLException restoreEx = new SQLException("restore fail");
        SQLException closeEx = new SQLException("close fail");
        db.failNextCommit = commitEx;
        db.failNextRollback = rollbackEx;
        db.failNextRestoreAutoCommit = restoreEx;
        db.failNextClose = closeEx;

        UnknownCommitOutcomeException thrown = assertThrows(
                UnknownCommitOutcomeException.class,
                () -> writePath.execute(EngineState.empty(), createCmd(ids, ids.nextUuid(), "MultiFail", "9.00"))
        );
        assertSame(commitEx, thrown.getCause());
        assertEquals(1, commitEx.getSuppressed().length);
        assertSame(rollbackEx, commitEx.getSuppressed()[0]);
        assertEquals(2, thrown.getSuppressed().length);
        assertSame(restoreEx, thrown.getSuppressed()[0]);
        assertSame(closeEx, thrown.getSuppressed()[1]);
        assertEquals(0, db.openConnections);

        // No public get* or is* methods on any com.timetravel.replay.engine type.
        for (Class<?> type : List.of(
                CommandManager.class,
                TransactionalWritePath.class,
                StackHook.class,
                SnapshotPolicy.class,
                UnknownCommitOutcomeException.class,
                EngineDirtyException.class,
                RehydratedState.class,
                RehydrationSource.class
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
    void randomAmbiguousCommitOutcomesRolledBackOrPersistedRecoverWithExactParity(
            @ForAll("ops") List<Integer> ops
    ) throws Exception {
        FakeDirtyDb db = new FakeDirtyDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        List<Command> committedOrAmbiguous = new ArrayList<>();
        List<UUID> liveItems = new ArrayList<>();
        UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 9876);

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                StackHook.NO_OP,
                SnapshotPolicy.NO_OP
        )) {
            for (int op : ops) {
                int action = Math.floorMod(op, 7);
                int injected = 0; // 0 = none, 1 = pre-commit, 2 = commit rolled back, 3 = commit persisted
                Command command;
                if (action == 0 || (action == 1 && liveItems.isEmpty())) {
                    UUID itemId = ids.nextUuid();
                    UUID parentId = !liveItems.isEmpty() && (op & 1) == 0
                            ? liveItems.get(Math.floorMod(op, liveItems.size()))
                            : null;
                    command = new CreateItemCommand(
                            ids.nextUuid(), "alice", ids.nextUuid(), itemId, parentId,
                            "Item-" + itemId.toString().substring(0, 8),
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
                } else if (action == 3 && !committedOrAmbiguous.isEmpty()) {
                    command = committedOrAmbiguous.get(Math.floorMod(op, committedOrAmbiguous.size()));
                } else if (action == 4) {
                    // Pre-commit failure (does NOT mark dirty).
                    injected = 1;
                    db.failNextAuditInsert = new SQLException("pre-commit fail", "HY000", 1114);
                    command = createCmd(ids, ids.nextUuid(), "PreFail", "1.00");
                } else if (action == 5) {
                    // Ambiguous commit where DB rolled back.
                    injected = 2;
                    db.failNextCommit = new SQLException("drop rolled back", "08S01", 0);
                    command = createCmd(ids, ids.nextUuid(), "DropRollback", "2.00");
                } else {
                    // Ambiguous commit where DB actually committed before dropping ACK.
                    injected = 3;
                    db.persistThenFailNextCommit = new SQLException("drop after commit", "08S01", 0);
                    command = createCmd(ids, ids.nextUuid(), "DropPersisted", "3.00");
                }

                try {
                    IdempotencyResult result = manager.execute(command).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    if (result instanceof IdempotencyResult.Appended) {
                        committedOrAmbiguous.add(command);
                    }
                    assertFalse(manager.dirty());
                } catch (ExecutionException expected) {
                    if (injected == 1) {
                        assertInstanceOf(SQLException.class, expected.getCause());
                        assertFalse(manager.dirty());
                    } else if (injected == 2 || injected == 3) {
                        assertInstanceOf(UnknownCommitOutcomeException.class, expected.getCause());
                        assertTrue(manager.dirty());

                        // Probe write must be rejected without touching the DB.
                        int opensBefore = db.connectionOpenCount;
                        ExecutionException probe = assertThrows(ExecutionException.class,
                                () -> manager.execute(createCmd(ids, ids.nextUuid(), "Probe", "0.01"))
                                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                        assertInstanceOf(EngineDirtyException.class, probe.getCause());
                        assertEquals(opensBefore, db.connectionOpenCount);

                        // Explicit rehydration recovers cleanly.
                        manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                        assertFalse(manager.dirty());

                        if (injected == 3) {
                            // Idempotent retry of persisted command must return Duplicate without double apply.
                            committedOrAmbiguous.add(command);
                            int auditBefore = db.committedAudit.size();
                            IdempotencyResult retry = manager.execute(command)
                                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                            assertInstanceOf(IdempotencyResult.Duplicate.class, retry);
                            assertEquals(auditBefore, db.committedAudit.size());
                        }
                    } else {
                        assertInstanceOf(SQLException.class, expected.getCause());
                    }
                } finally {
                    db.failNextAuditInsert = null;
                    db.failNextCommit = null;
                    db.persistThenFailNextCommit = null;
                }

                EngineState replayed = replayCommitted(db, auditLogDao);
                assertEquals(replayed, manager.state());
                assertEquals(replayed, projectionState(db, projectionDao));
                long expectedLastLogId = db.committedAudit.isEmpty() ? 0L : db.committedAudit.lastKey();
                assertEquals(expectedLastLogId, manager.lastCommittedLogId());

                liveItems = new ArrayList<>(manager.state().items().keySet());
                liveItems.sort(UuidV7Generator::compareUnsigned);
            }
            assertEquals(0, db.openConnections);
        }
    }

    @Provide
    Arbitrary<List<Integer>> ops() {
        return Arbitraries.integers().between(0, 1000).list().ofMinSize(1).ofMaxSize(25);
    }

    // ------------------------------------------------------------------ helpers

    private static CreateItemCommand createCmd(UuidV7Generator ids, UUID itemId, String name, String amount) {
        return new CreateItemCommand(
                ids.nextUuid(), "alice", ids.nextUuid(), itemId, null, name,
                new BigDecimal(amount), List.of("tag"), Map.of("k", "v"), T0
        );
    }

    private static Command trackingCmd(Command delegate, AtomicBoolean executed) {
        return new Command() {
            @Override
            public UUID commandId() {
                return delegate.commandId();
            }

            @Override
            public String actorId() {
                return delegate.actorId();
            }

            @Override
            public Event execute(TxContext tx) throws SQLException {
                executed.set(true);
                return delegate.execute(tx);
            }
        };
    }

    private static EngineState replayCommitted(FakeDirtyDb db, AuditLogDao auditLogDao) throws SQLException {
        EngineState state = EngineState.empty();
        try (Connection conn = db.dataSource().getConnection()) {
            for (Long logId : db.committedAudit.keySet()) {
                Event event = auditLogDao.findById(conn, logId).orElseThrow().event();
                state = StateReducer.apply(state, event);
            }
        }
        return state;
    }

    private static EngineState projectionState(FakeDirtyDb db, ProjectionDao projectionDao) throws SQLException {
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
                StateHasher.canonicalJson(item),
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

    private static final class FakeDirtyDb {
        private final TreeMap<Long, AuditRow> committedAudit = new TreeMap<>();
        private final Map<ByteBuffer, Long> committedByCommandId = new HashMap<>();
        private final TreeMap<ByteBuffer, ItemRow> committedItems =
                new TreeMap<>((a, b) -> Arrays.compareUnsigned(a.array(), b.array()));

        private long nextAuditId = 1L;
        private boolean initialAutoCommit = true;
        private int openConnections;
        private int connectionOpenCount;

        private SQLException failNextGetConnection;
        private SQLException failNextCommit;
        private SQLException persistThenFailNextCommit;
        private SQLException failNextAuditInsert;
        private SQLException failNextRollback;
        private SQLException failNextRestoreAutoCommit;
        private SQLException failNextClose;
        private SQLException failNextReadAfter;

        DataSource dataSource() {
            return proxy(DataSource.class, (m, a) -> {
                if ("getConnection".equals(m.getName())) {
                    if (failNextGetConnection != null) {
                        SQLException f = failNextGetConnection;
                        failNextGetConnection = null;
                        throw f;
                    }
                    return openConnection();
                }
                throw new UnsupportedOperationException("DataSource." + m.getName());
            });
        }

        private Connection openConnection() {
            openConnections++;
            connectionOpenCount++;
            boolean[] autoCommit = {initialAutoCommit};
            boolean[] closed = {false};
            TreeMap<Long, AuditRow> workAudit = new TreeMap<>(committedAudit);
            Map<ByteBuffer, Long> workByCmd = new HashMap<>(committedByCommandId);
            TreeMap<ByteBuffer, ItemRow> workItems = new TreeMap<>(committedItems);

            return proxy(Connection.class, (m, a) -> switch (m.getName()) {
                case "getAutoCommit" -> autoCommit[0];
                case "setAutoCommit" -> {
                    boolean next = (Boolean) a[0];
                    if (next && failNextRestoreAutoCommit != null) {
                        SQLException f = failNextRestoreAutoCommit;
                        failNextRestoreAutoCommit = null;
                        throw f;
                    }
                    autoCommit[0] = next;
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
                        throw f;
                    }
                    committedAudit.clear();
                    committedAudit.putAll(workAudit);
                    committedByCommandId.clear();
                    committedByCommandId.putAll(workByCmd);
                    committedItems.clear();
                    committedItems.putAll(workItems);
                    if (persistThenFailNextCommit != null) {
                        SQLException f = persistThenFailNextCommit;
                        persistThenFailNextCommit = null;
                        throw f;
                    }
                    yield null;
                }
                case "rollback" -> {
                    if (failNextRollback != null) {
                        SQLException f = failNextRollback;
                        failNextRollback = null;
                        throw f;
                    }
                    workAudit.clear();
                    workAudit.putAll(committedAudit);
                    workByCmd.clear();
                    workByCmd.putAll(committedByCommandId);
                    workItems.clear();
                    workItems.putAll(committedItems);
                    yield null;
                }
                case "close" -> {
                    if (!closed[0]) {
                        closed[0] = true;
                        openConnections--;
                    }
                    if (failNextClose != null) {
                        SQLException f = failNextClose;
                        failNextClose = null;
                        throw f;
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
                case "setFetchSize" -> null;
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
        ) throws SQLException {
            if (sql.startsWith("SELECT log_id FROM audit_log WHERE command_id = ?")) {
                Long id = workByCmd.get(ByteBuffer.wrap((byte[]) params.get(1)));
                return longResult(id == null ? -1L : id);
            }
            if (sql.contains("FROM audit_log WHERE command_id = ?")) {
                Long id = workByCmd.get(ByteBuffer.wrap((byte[]) params.get(1)));
                return auditResult(id == null ? List.of() : List.of(workAudit.get(id)));
            }
            if (sql.contains("FROM audit_log WHERE log_id > ? ORDER BY log_id ASC")) {
                if (failNextReadAfter != null) {
                    SQLException f = failNextReadAfter;
                    failNextReadAfter = null;
                    throw f;
                }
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
