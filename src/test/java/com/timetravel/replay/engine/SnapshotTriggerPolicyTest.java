package com.timetravel.replay.engine;

import com.timetravel.replay.command.CreateItemCommand;
import com.timetravel.replay.command.IdempotencyResult;
import com.timetravel.replay.command.UuidV7Generator;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.audit.EntryKind;
import com.timetravel.replay.persistence.projection.ProjectionDao;
import com.timetravel.replay.persistence.snapshot.NewSnapshot;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** WBS 5.8 - snapshot trigger policy (offline; fake transactional JDBC, no Docker). */
class SnapshotTriggerPolicyTest {

    private static final long TIMEOUT_SECONDS = 10;
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final Clock CLOCK = Clock.fixed(T0, ZoneOffset.UTC);

    private static CommittedEntry entry(long logId, long bytes) {
        return new CommittedEntry(logId, bytes, EngineState.empty(), List.of(logId), List.of());
    }

    private static CreateItemCommand create(UuidV7Generator ids, String name) {
        return new CreateItemCommand(
                ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, name,
                new BigDecimal("1.00"), List.of("t"), Map.of("k", "v"), T0);
    }

    // ---- pure policy unit tests -------------------------------------------------------------

    @Test
    void countThresholdFiresAtNthEntryAndResetsCounters() {
        List<SnapshotRequest> requests = new ArrayList<>();
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(3, Long.MAX_VALUE, requests::add);

        policy.afterCommit(entry(1, 10));
        policy.afterCommit(entry(2, 10));
        assertTrue(requests.isEmpty());
        assertEquals(2, policy.entriesSinceSnapshot());
        assertEquals(20, policy.bytesSinceSnapshot());

        policy.afterCommit(entry(3, 10));
        assertEquals(1, requests.size());
        SnapshotRequest request = requests.get(0);
        assertEquals(3L, request.lastLogId());
        assertEquals(3L, request.entriesSinceLast());
        assertEquals(30L, request.bytesSinceLast());
        assertEquals(List.of(3L), request.undoStack());
        assertEquals(0, policy.entriesSinceSnapshot());
        assertEquals(0, policy.bytesSinceSnapshot());
        assertEquals(1, policy.triggerCount());

        NewSnapshot spec = request.toNewSnapshot(T0);
        assertEquals(3L, spec.lastLogId());
    }

    @Test
    void bytesThresholdFiresWhenPayloadBytesReachBBeforeCountN() {
        List<SnapshotRequest> requests = new ArrayList<>();
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(100, 50, requests::add);

        policy.afterCommit(entry(1, 20));
        policy.afterCommit(entry(2, 20));
        assertTrue(requests.isEmpty());
        policy.afterCommit(entry(3, 10)); // exactly B
        assertEquals(1, requests.size());
        assertEquals(50L, requests.get(0).bytesSinceLast());
        assertEquals(3L, requests.get(0).entriesSinceLast());

        policy.afterCommit(entry(4, 500)); // a single huge entry fires immediately
        assertEquals(2, requests.size());
        assertEquals(1L, requests.get(1).entriesSinceLast());
    }

    @Test
    void failingTriggerIsContainedKeepsCountersAndRetriesOnNextCommit() {
        AtomicInteger calls = new AtomicInteger();
        List<SnapshotRequest> accepted = new ArrayList<>();
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(2, Long.MAX_VALUE, r -> {
            if (calls.incrementAndGet() == 1) {
                throw new SQLException("injected trigger failure");
            }
            accepted.add(r);
        });

        policy.afterCommit(entry(1, 5));
        policy.afterCommit(entry(2, 5)); // trigger fails, nothing propagates
        assertEquals(1, policy.failureCount());
        assertInstanceOf(SQLException.class, policy.lastFailure().orElseThrow());
        assertEquals(0, policy.triggerCount());
        assertEquals(2, policy.entriesSinceSnapshot());

        policy.afterCommit(entry(3, 5)); // retry with accumulated counters
        assertEquals(1, accepted.size());
        assertEquals(3L, accepted.get(0).lastLogId());
        assertEquals(3L, accepted.get(0).entriesSinceLast());
        assertEquals(15L, accepted.get(0).bytesSinceLast());
        assertEquals(0, policy.entriesSinceSnapshot());
    }

    @Test
    void errorsPropagateAndResetRebuildsCountersAndValidationRejectsBadInput() {
        Error boom = new AssertionError("fatal");
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(1, 10, r -> {
            throw boom;
        });
        assertSame(boom, assertThrows(AssertionError.class, () -> policy.afterCommit(entry(1, 1))));

        ThresholdSnapshotPolicy p2 = new ThresholdSnapshotPolicy(5, 1000, r -> {
        });
        p2.reset(4, 0);
        p2.afterCommit(entry(9, 1));
        assertEquals(1, p2.triggerCount());
        assertThrows(IllegalArgumentException.class, () -> p2.reset(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> new ThresholdSnapshotPolicy(0, 1, r -> {
        }));
        assertThrows(IllegalArgumentException.class, () -> new ThresholdSnapshotPolicy(1, 0, r -> {
        }));
        assertThrows(NullPointerException.class, () -> new ThresholdSnapshotPolicy(1, 1, null));
        assertThrows(NullPointerException.class, () -> p2.afterCommit((CommittedEntry) null));
        assertThrows(UnsupportedOperationException.class, () -> p2.afterCommit(1L));
        assertThrows(IllegalArgumentException.class, () -> new CommittedEntry(0, 1, EngineState.empty(), List.of(), List.of()));
        assertThrows(IllegalArgumentException.class, () -> new CommittedEntry(1, -1, EngineState.empty(), List.of(), List.of()));
    }

    @Test
    void requestAndEntryDefensivelyCopyStacksAndDeclareNoGetOrIsMethods() {
        List<Long> undo = new ArrayList<>(List.of(2L, 1L));
        CommittedEntry committed = new CommittedEntry(2, 1, EngineState.empty(), undo, List.of());
        undo.add(99L);
        assertEquals(List.of(2L, 1L), committed.undoStack());
        assertThrows(UnsupportedOperationException.class, () -> committed.undoStack().add(5L));

        for (Class<?> type : List.of(ThresholdSnapshotPolicy.class, SnapshotTrigger.class,
                SnapshotRequest.class, CommittedEntry.class, SnapshotPolicy.class, StackHook.class)) {
            for (Method m : type.getDeclaredMethods()) {
                if (Modifier.isPublic(m.getModifiers())) {
                    assertFalse(m.getName().startsWith("get") || m.getName().startsWith("is"),
                            type.getSimpleName() + " declares " + m.getName());
                }
            }
        }
    }

    // ---- wired to CommandManager --------------------------------------------------------------

    @Test
    void triggerRunsOnWriterThreadStrictlyAfterCommitWithCommittedStateAndStacks() throws Exception {
        TransactionalWritePathTest.FakeTransactionalDb db = new TransactionalWritePathTest.FakeTransactionalDb();
        TransactionalWritePath path = new TransactionalWritePath(
                db.dataSource(), new AuditLogDao(db.dataSource()), new ProjectionDao(db.dataSource()));
        BoundedUndoRedoStacks stacks = new BoundedUndoRedoStacks();
        AtomicReference<CommandManager> ref = new AtomicReference<>();
        List<SnapshotRequest> requests = Collections.synchronizedList(new ArrayList<>());
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(2, Long.MAX_VALUE, r -> {
            assertTrue(ref.get().onWriterThread());
            assertEquals(r.lastLogId(), ref.get().lastCommittedLogId());
            assertEquals(ref.get().state(), r.state());
            db.timeline.add("snapshot:" + r.lastLogId());
            requests.add(r);
        });
        UuidV7Generator ids = UuidV7Generator.fromSeed(CLOCK, 7);

        try (CommandManager manager = new CommandManager(path, EngineState.empty(), stacks, policy)) {
            ref.set(manager);
            manager.execute(create(ids, "a")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertTrue(requests.isEmpty());
            manager.execute(create(ids, "b")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            assertEquals(1, requests.size());
            SnapshotRequest request = requests.get(0);
            assertEquals(2L, request.lastLogId());
            assertEquals(2, request.state().size());
            assertEquals(List.of(2L, 1L), request.undoStack());
            assertEquals(2L, request.entriesSinceLast());
            assertTrue(request.bytesSinceLast() > 0);
            int lastCommit = db.timeline.lastIndexOf("commit");
            assertTrue(lastCommit >= 0 && db.timeline.indexOf("snapshot:2") > lastCommit, db.timeline.toString());
        }
    }

    @Test
    void failingTriggerHookDoesNotCorruptStateStacksOrDirtyFlagAndLaterWritesRetry() throws Exception {
        TransactionalWritePathTest.FakeTransactionalDb db = new TransactionalWritePathTest.FakeTransactionalDb();
        TransactionalWritePath path = new TransactionalWritePath(
                db.dataSource(), new AuditLogDao(db.dataSource()), new ProjectionDao(db.dataSource()));
        BoundedUndoRedoStacks stacks = new BoundedUndoRedoStacks();
        AtomicInteger calls = new AtomicInteger();
        List<SnapshotRequest> accepted = Collections.synchronizedList(new ArrayList<>());
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(1, Long.MAX_VALUE, r -> {
            if (calls.incrementAndGet() <= 2) {
                throw new IllegalStateException("injected");
            }
            accepted.add(r);
        });
        UuidV7Generator ids = UuidV7Generator.fromSeed(CLOCK, 11);

        try (CommandManager manager = new CommandManager(path, EngineState.empty(), stacks, policy)) {
            IdempotencyResult r1 = manager.execute(create(ids, "a")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            IdempotencyResult r2 = manager.execute(create(ids, "b")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(1L, assertInstanceOf(IdempotencyResult.Appended.class, r1).logId());
            assertEquals(2L, assertInstanceOf(IdempotencyResult.Appended.class, r2).logId());
            assertFalse(manager.dirty());
            assertEquals(2, manager.state().size());
            assertEquals(2L, manager.lastCommittedLogId());
            assertEquals(List.of(2L, 1L), stacks.undoSnapshot());
            assertEquals(2, policy.failureCount());

            manager.execute(create(ids, "c")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(1, accepted.size());
            assertEquals(3L, accepted.get(0).lastLogId());
            assertEquals(3L, accepted.get(0).entriesSinceLast());
            assertEquals(List.of(3L, 2L, 1L), stacks.undoSnapshot());
            assertEquals(3, manager.state().size());
        }
    }

    @Test
    void failedCommitNeverCountsOrTriggersAndEngineGoesDirty() throws Exception {
        TransactionalWritePathTest.FakeTransactionalDb db = new TransactionalWritePathTest.FakeTransactionalDb();
        TransactionalWritePath path = new TransactionalWritePath(
                db.dataSource(), new AuditLogDao(db.dataSource()), new ProjectionDao(db.dataSource()));
        List<SnapshotRequest> requests = Collections.synchronizedList(new ArrayList<>());
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(1, Long.MAX_VALUE, requests::add);
        BoundedUndoRedoStacks stacks = new BoundedUndoRedoStacks();
        UuidV7Generator ids = UuidV7Generator.fromSeed(CLOCK, 13);

        try (CommandManager manager = new CommandManager(path, EngineState.empty(), stacks, policy)) {
            db.failNextCommit = new SQLException("injected commit failure");
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> manager.execute(create(ids, "a")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(UnknownCommitOutcomeException.class, failure.getCause());
            assertTrue(manager.dirty());
            assertTrue(requests.isEmpty());
            assertEquals(0, policy.entriesSinceSnapshot());
            assertEquals(0, manager.state().size());
            assertEquals(0, stacks.undoDepth());
        }
    }

    @Test
    void postCommitStackHookFailureMarksDirtySkipsTriggerAndRejectsLaterWrites() throws Exception {
        TransactionalWritePathTest.FakeTransactionalDb db = new TransactionalWritePathTest.FakeTransactionalDb();
        TransactionalWritePath path = new TransactionalWritePath(
                db.dataSource(), new AuditLogDao(db.dataSource()), new ProjectionDao(db.dataSource()));
        List<SnapshotRequest> requests = Collections.synchronizedList(new ArrayList<>());
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(1, Long.MAX_VALUE, requests::add);
        StackHook failing = (kind, logId) -> {
            throw new IllegalStateException("stack hook failure");
        };
        UuidV7Generator ids = UuidV7Generator.fromSeed(CLOCK, 17);

        try (CommandManager manager = new CommandManager(path, EngineState.empty(), failing, policy)) {
            assertThrows(ExecutionException.class,
                    () -> manager.execute(create(ids, "a")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue(manager.dirty());
            assertTrue(requests.isEmpty());
            ExecutionException rejected = assertThrows(ExecutionException.class,
                    () -> manager.execute(create(ids, "b")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(EngineDirtyException.class, rejected.getCause());
            assertTrue(requests.isEmpty());
            assertEquals(0, policy.triggerCount());
        }
    }

    @Test
    void shutdownDrainsQueuedWritesThenTriggersAndRejectsNewOnes() throws Exception {
        TransactionalWritePathTest.FakeTransactionalDb db = new TransactionalWritePathTest.FakeTransactionalDb();
        TransactionalWritePath path = new TransactionalWritePath(
                db.dataSource(), new AuditLogDao(db.dataSource()), new ProjectionDao(db.dataSource()));
        List<Long> triggered = Collections.synchronizedList(new ArrayList<>());
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(2, Long.MAX_VALUE, r -> triggered.add(r.lastLogId()));
        UuidV7Generator ids = UuidV7Generator.fromSeed(CLOCK, 19);

        CommandManager manager = new CommandManager(path, EngineState.empty(), new BoundedUndoRedoStacks(), policy);
        var f1 = manager.execute(create(ids, "a"));
        var f2 = manager.execute(create(ids, "b"));
        manager.shutdown();
        var late = manager.execute(create(ids, "c"));
        assertTrue(manager.awaitTermination(java.time.Duration.ofSeconds(TIMEOUT_SECONDS)));
        f1.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        f2.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        ExecutionException e = assertThrows(ExecutionException.class, () -> late.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertInstanceOf(RejectedExecutionException.class, e.getCause());
        assertEquals(List.of(2L), triggered);
        assertEquals(0, policy.entriesSinceSnapshot());
    }

    // ---- property: matches reference model ----------------------------------------------------

    @Property(tries = 1000)
    void randomEntriesMatchReferenceModel(
            @ForAll @IntRange(min = 1, max = 6) int n,
            @ForAll @IntRange(min = 1, max = 200) int b,
            @ForAll @Size(max = 60) List<@IntRange(min = 0, max = 120) Integer> sizes
    ) {
        List<long[]> fired = new ArrayList<>();
        ThresholdSnapshotPolicy policy = new ThresholdSnapshotPolicy(n, b, r ->
                fired.add(new long[]{r.lastLogId(), r.entriesSinceLast(), r.bytesSinceLast()}));
        List<long[]> expected = new ArrayList<>();
        long entries = 0;
        long bytes = 0;
        long id = 0;
        for (int size : sizes) {
            id++;
            policy.afterCommit(entry(id, size));
            entries++;
            bytes += size;
            if (entries >= n || bytes >= b) {
                expected.add(new long[]{id, entries, bytes});
                entries = 0;
                bytes = 0;
            }
            assertEquals(entries, policy.entriesSinceSnapshot());
            assertEquals(bytes, policy.bytesSinceSnapshot());
        }
        assertEquals(expected.size(), fired.size());
        for (int i = 0; i < expected.size(); i++) {
            assertTrue(java.util.Arrays.equals(expected.get(i), fired.get(i)));
        }
    }
}
