package com.timetravel.replay.engine;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.timetravel.replay.command.Command;
import com.timetravel.replay.command.CommandFreezer;
import com.timetravel.replay.command.CreateItemCommand;
import com.timetravel.replay.command.DeleteItemCommand;
import com.timetravel.replay.command.DuplicateCommandException;
import com.timetravel.replay.command.IdempotencyResult;
import com.timetravel.replay.command.UndoNotPossibleException;
import com.timetravel.replay.command.UpdateItemCommand;
import com.timetravel.replay.command.UuidV7Generator;
import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.EventTypeRegistry;
import com.timetravel.replay.domain.events.EventUpcaster;
import com.timetravel.replay.domain.events.EventUpcasterChain;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.audit.AuditLogEntry;
import com.timetravel.replay.persistence.audit.EntryKind;
import com.timetravel.replay.persistence.audit.NewAuditLogEntry;
import com.timetravel.replay.persistence.projection.ProjectionConflictException;
import com.timetravel.replay.persistence.projection.ProjectionDao;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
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
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Offline JUnit 5 unit, failure-injection, and jqwik property tests (1,000 tries) for
 * WBS 5.4 undo execution as compensating log entries.
 */
class UndoExecutionTest {

    private static final long TIMEOUT_SECONDS = 10;
    private static final Instant T0 = Instant.parse("2026-12-30T03:00:00.123456789Z");
    private static final Instant T0_MICROS = T0.truncatedTo(ChronoUnit.MICROS);
    private static final Instant T_UNDO = Instant.parse("2026-12-30T03:05:00.654321987Z");
    private static final Instant T_UNDO_MICROS = T_UNDO.truncatedTo(ChronoUnit.MICROS);
    private static final Clock FIXED_CLOCK = Clock.fixed(T0, ZoneOffset.UTC);

    /**
     * Test-only undo stack implementing {@link StackHook} (WBS 5.6 bounded stacks
     * are intentionally not implemented in {@code src/main/java}).
     */
    private static final class TestUndoStack implements StackHook {
        private final Deque<Long> undo = new ArrayDeque<>();
        private final List<String> events = Collections.synchronizedList(new ArrayList<>());
        private final Runnable onCommittedCallback;

        TestUndoStack() {
            this(() -> {
            });
        }

        TestUndoStack(Runnable onCommittedCallback) {
            this.onCommittedCallback = onCommittedCallback;
        }

        @Override
        public void onCommitted(EntryKind kind, long logId) {
            events.add(kind + ":" + logId);
            onCommittedCallback.run();
            if (kind == EntryKind.DO || kind == EntryKind.REDO) {
                undo.push(logId);
            } else if (kind == EntryKind.UNDO) {
                undo.pop();
            }
        }

        @Override
        public OptionalLong peekUndo() {
            return undo.isEmpty() ? OptionalLong.empty() : OptionalLong.of(undo.peek());
        }

        List<Long> snapshot() {
            return new ArrayList<>(undo);
        }
    }

    @Test
    void undoAppendsCompensatingLogEntriesWithRefLogIdAndConcretePayloadsForCreateUpdateAndDelete()
            throws Exception {
        FakeUndoDb db = new FakeUndoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        AtomicReference<CommandManager> managerRef = new AtomicReference<>();
        TestUndoStack stack = new TestUndoStack(() -> {
            assertTrue(managerRef.get().onWriterThread());
            db.timeline.add("stack.onCommitted");
        });
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                stack,
                logId -> {
                    assertTrue(managerRef.get().onWriterThread());
                    assertEquals(logId, managerRef.get().lastCommittedLogId());
                    db.timeline.add("snapshot:" + logId);
                    snapshotCount.incrementAndGet();
                }
        )) {
            managerRef.set(manager);
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5401);
            UUID itemId = ids.nextUuid();

            CreateItemCommand create = new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), itemId, null, "Alpha",
                    new BigDecimal("10.00"), List.of("v0"), Map.of("k", "0"), T0
            );
            UpdateItemCommand update = new UpdateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), itemId, 0L, true, null, "Alpha-v1",
                    new BigDecimal("25.50"), List.of("v1"), Map.of("k", "1"), T0,
                    UpdateItemCommand.DEFAULT_PAYLOAD_VERSION
            );
            DeleteItemCommand delete = new DeleteItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), itemId, 1L, T0
            );

            assertEquals(1L, assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.execute(create).get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).logId());
            EngineState afterCreate = manager.state();

            assertEquals(2L, assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.execute(update).get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).logId());
            EngineState afterUpdate = manager.state();

            assertEquals(3L, assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.execute(delete).get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).logId());
            assertEquals(EngineState.empty(), manager.state());
            assertEquals(List.of(3L, 2L, 1L), stack.snapshot());

            // Undo log 3 (ItemDeleted) -> UNDO log 4 carrying concrete ItemCreated payload.
            db.timeline.clear();
            UndoRequest undo3 = new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO);
            IdempotencyResult.Appended rUndo3 = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(undo3).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(4L, rUndo3.logId());
            assertEquals(undo3.commandId(), rUndo3.commandId());
            assertInstanceOf(ItemCreated.class, rUndo3.event());

            int itemsIdx = db.timeline.indexOf("items.insert");
            int auditIdx = db.timeline.indexOf("audit.insert");
            int commitIdx = db.timeline.indexOf("commit");
            int stackIdx = db.timeline.indexOf("stack.onCommitted");
            int snapIdx = db.timeline.indexOf("snapshot:4");
            assertTrue(itemsIdx >= 0 && auditIdx > itemsIdx && commitIdx > auditIdx
                            && stackIdx > commitIdx && snapIdx > stackIdx,
                    "expected items.insert -> audit.insert -> commit -> stack -> snapshot, got: " + db.timeline);

            AuditLogEntry row4 = auditLogDao.findById(4L).orElseThrow();
            assertEquals(EntryKind.UNDO, row4.entryKind());
            assertEquals(3L, row4.refLogId());
            assertEquals("item.created", row4.eventType());
            assertEquals(1, row4.payloadVersion());
            assertEquals(itemId, row4.targetId());
            assertEquals("bob", row4.actorId());
            assertEquals(T_UNDO_MICROS, row4.createdAt());
            assertEquals(undo3.eventId(), row4.event().eventId());
            assertEquals("bob", row4.event().actorId());
            assertEquals(T_UNDO_MICROS, row4.event().occurredAt());
            assertEquals(afterUpdate, manager.state());
            assertEquals(projectionState(db, projectionDao), manager.state());
            assertEquals(List.of(2L, 1L), stack.snapshot());

            // Verify raw canonical JSON payload stores concrete ItemCreated directly.
            ItemCreated decoded4 = CanonicalObjectMapper.get().readValue(row4.payload(), ItemCreated.class);
            assertEquals(row4.event(), decoded4);

            // Undo log 2 (ItemUpdated) -> UNDO log 5 carrying concrete swapped ItemUpdated payload.
            UndoRequest undo2 = new UndoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_UNDO.plusSeconds(1));
            IdempotencyResult.Appended rUndo2 = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(undo2).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(5L, rUndo2.logId());
            AuditLogEntry row5 = auditLogDao.findById(5L).orElseThrow();
            assertEquals(EntryKind.UNDO, row5.entryKind());
            assertEquals(2L, row5.refLogId());
            assertEquals("item.updated", row5.eventType());
            assertEquals(1, row5.payloadVersion());
            assertEquals("carol", row5.actorId());
            ItemUpdated decoded5 = CanonicalObjectMapper.get().readValue(row5.payload(), ItemUpdated.class);
            assertEquals(row5.event(), decoded5);
            assertEquals("Alpha-v1", decoded5.before().name());
            assertEquals("Alpha", decoded5.after().name());
            assertEquals(afterCreate, manager.state());
            assertEquals(projectionState(db, projectionDao), manager.state());
            assertEquals(List.of(1L), stack.snapshot());

            // Undo log 1 (ItemCreated) -> UNDO log 6 carrying concrete single-node ItemDeleted payload.
            UndoRequest undo1 = new UndoRequest(ids.nextUuid(), "dave", ids.nextUuid(), T_UNDO.plusSeconds(2));
            IdempotencyResult.Appended rUndo1 = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(undo1).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(6L, rUndo1.logId());
            AuditLogEntry row6 = auditLogDao.findById(6L).orElseThrow();
            assertEquals(EntryKind.UNDO, row6.entryKind());
            assertEquals(1L, row6.refLogId());
            assertEquals("item.deleted", row6.eventType());
            assertEquals(1, row6.payloadVersion());
            assertEquals("dave", row6.actorId());
            ItemDeleted decoded6 = CanonicalObjectMapper.get().readValue(row6.payload(), ItemDeleted.class);
            assertEquals(row6.event(), decoded6);
            assertEquals(1, decoded6.deletedSubtree().size());
            assertEquals(EngineState.empty(), manager.state());
            assertTrue(db.committedItems.isEmpty());
            assertTrue(stack.snapshot().isEmpty());
            assertEquals(6, snapshotCount.get());
            assertEquals(6L, manager.lastCommittedLogId());

            // Replay from genesis via readAfter(0L) consumes stored payloads directly with zero re-inversion.
            assertEquals(replayFromGenesis(auditLogDao), manager.state());
            RehydratedState rehydrated = manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(EngineState.empty(), rehydrated.state());
            assertEquals(6L, rehydrated.lastCommittedLogId());
            assertEquals(6L, rehydrated.replayedEntries());

            // Subsequent DO command after undo succeeds cleanly.
            CreateItemCommand afterUndoCreate = new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, "PostUndo",
                    new BigDecimal("99.99"), List.of("fresh"), Map.of(), T_UNDO.plusSeconds(3)
            );
            IdempotencyResult.Appended r7 = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.execute(afterUndoCreate).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(7L, r7.logId());
            assertEquals(1, manager.state().size());
            assertEquals(List.of(7L), stack.snapshot());
            assertEquals(replayFromGenesis(auditLogDao), manager.state());
            assertEquals(projectionState(db, projectionDao), manager.state());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void undoSupportsUpcastedLegacyPayloadAndOptionalNullProjectionDao() throws Exception {
        FakeUndoDb db = new FakeUndoDb();
        EventUpcaster v1ToV2 = new EventUpcaster() {
            @Override
            public String logicalEventType() {
                return "item.updated";
            }

            @Override
            public int fromVersion() {
                return 1;
            }

            @Override
            public ObjectNode upcast(ObjectNode payload) {
                ObjectNode next = payload.deepCopy();
                next.put("payloadVersion", 2);
                return next;
            }
        };
        EventUpcasterChain chain = EventUpcasterChain.builder()
                .currentVersion("item.updated", 2)
                .register(v1ToV2)
                .build();

        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource(), chain);
        // Optional null ProjectionDao.
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao);
        assertTrue(writePath.projectionDao().isEmpty());

        UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5402);
        UUID itemId = ids.nextUuid();
        ItemState before = new ItemState(itemId, null, "OldName", new BigDecimal("5.00"),
                List.of(), Map.of(), 0L, T0_MICROS);
        ItemState after = new ItemState(itemId, null, "NewName", new BigDecimal("15.00"),
                List.of("u"), Map.of(), 1L, T0_MICROS);

        // Seed log 1: ItemCreated v1, and log 2: legacy ItemUpdated v1 raw row directly in DB.
        ItemCreated created = new ItemCreated(ids.nextUuid(), itemId, "alice", T0_MICROS, 1, before);
        ItemUpdated legacyV1Update = new ItemUpdated(ids.nextUuid(), itemId, "alice", T0_MICROS, 1, before, after);
        String legacyPayload = CanonicalObjectMapper.get().writeValueAsString(legacyV1Update);

        try (Connection conn = db.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            auditLogDao.append(conn, NewAuditLogEntry.ofDo(ids.nextUuid(), created));
            conn.commit();
        }
        long legacyLogId = db.nextAuditId++;
        AuditRow legacyRow = new AuditRow(
                legacyLogId,
                UuidV7Generator.toBytes(ids.nextUuid()),
                "DO",
                null,
                EventTypeRegistry.defaultRegistry().logicalNameOf(ItemUpdated.class),
                1,
                UuidV7Generator.toBytes(itemId),
                "alice",
                legacyPayload,
                T0_MICROS,
                null,
                null
        );
        db.committedAudit.put(legacyLogId, legacyRow);
        db.committedByCommandId.put(ByteBuffer.wrap(legacyRow.commandId()), legacyLogId);

        TestUndoStack stack = new TestUndoStack();
        stack.onCommitted(EntryKind.DO, 1L);
        stack.onCommitted(EntryKind.DO, legacyLogId);

        EngineState initialState = StateReducer.apply(StateReducer.apply(EngineState.empty(), created), legacyV1Update);
        try (CommandManager manager = new CommandManager(writePath, initialState, stack, SnapshotPolicy.NO_OP)) {
            UndoRequest req = new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO);
            IdempotencyResult.Appended appended = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(req).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(3L, appended.logId());
            assertEquals(2, appended.event().payloadVersion());

            AuditLogEntry undoRow = auditLogDao.findById(3L).orElseThrow();
            assertEquals(EntryKind.UNDO, undoRow.entryKind());
            assertEquals(legacyLogId, undoRow.refLogId());
            assertEquals("item.updated", undoRow.eventType());
            assertEquals(2, undoRow.payloadVersion());
            assertEquals(2, undoRow.event().payloadVersion());
            ItemUpdated decoded = CanonicalObjectMapper.get().readValue(undoRow.payload(), ItemUpdated.class);
            assertEquals(after, decoded.before());
            assertEquals(before, decoded.after());
            assertEquals(2, decoded.payloadVersion());

            assertEquals(StateReducer.apply(EngineState.empty(), created), manager.state());
            assertEquals(replayFromGenesis(auditLogDao), manager.state());
            assertTrue(db.committedItems.isEmpty());
            assertFalse(db.timeline.contains("items.update"));
            assertFalse(db.timeline.contains("items.insert"));
            assertFalse(db.timeline.contains("items.delete"));
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void undoIdempotencyReturnsOriginalLogIdEvenWhenStackIsEmptyAndLostRaceRollsBackProjection()
            throws Exception {
        FakeUndoDb db = new FakeUndoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);
        TestUndoStack stack = new TestUndoStack();
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                stack,
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5403);
            UUID itemId = ids.nextUuid();
            CreateItemCommand create = createCmd(ids, itemId, "Solo", "7.00");
            manager.execute(create).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // First undo succeeds and empties the undo stack.
            UndoRequest undoReq = new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO);
            IdempotencyResult.Appended first = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(undoReq).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(2L, first.logId());
            assertTrue(stack.snapshot().isEmpty());
            assertEquals(EngineState.empty(), manager.state());
            assertEquals(2, snapshotCount.get());

            // Retrying the exact same UndoRequest when stack is empty returns Duplicate(log 2).
            db.timeline.clear();
            IdempotencyResult.Duplicate retry = assertInstanceOf(IdempotencyResult.Duplicate.class,
                    manager.undo(undoReq).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(2L, retry.logId());
            assertEquals(undoReq.commandId(), retry.commandId());
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertFalse(db.timeline.contains("audit.insert"));
            assertFalse(db.timeline.contains("items.delete"));
            assertEquals(2, db.committedAudit.size());
            assertEquals(2, snapshotCount.get());
            assertEquals(2L, manager.lastCommittedLogId());
            assertFalse(manager.dirty());

            // Lost concurrent race: pre-seed a different row with competingCmdId and hide pre-check lookup.
            UUID item2 = ids.nextUuid();
            manager.execute(createCmd(ids, item2, "RaceItem", "8.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState preRaceState = manager.state();
            List<Long> preRaceStack = stack.snapshot();

            UUID competingCmdId = ids.nextUuid();
            UUID winnerItemId = ids.nextUuid();
            ItemCreated winnerEvent = new ItemCreated(
                    ids.nextUuid(), winnerItemId, "other", T0_MICROS, 1,
                    new ItemState(winnerItemId, null, "Other", BigDecimal.ONE, List.of(), Map.of(), 0L, T0_MICROS)
            );
            long winnerLogId;
            try (Connection conn = db.dataSource().getConnection()) {
                conn.setAutoCommit(false);
                winnerLogId = auditLogDao.append(conn, NewAuditLogEntry.ofDo(competingCmdId, winnerEvent));
                conn.commit();
            }

            UndoRequest racingUndo = new UndoRequest(competingCmdId, "bob", ids.nextUuid(), T_UNDO.plusSeconds(1));
            db.hideNextCommandIdRowLookup = true;
            db.timeline.clear();
            int auditBeforeRace = db.committedAudit.size();
            int snapBeforeRace = snapshotCount.get();

            ExecutionException raceEx = assertThrows(ExecutionException.class,
                    () -> manager.undo(racingUndo).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            DuplicateCommandException dupEx = assertInstanceOf(DuplicateCommandException.class, raceEx.getCause());
            assertEquals(competingCmdId, dupEx.commandId());
            assertEquals(winnerLogId, dupEx.originalLogId());
            assertTrue(db.timeline.contains("items.delete"));
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertTrue(db.committedItems.containsKey(keyOf(item2)));
            assertEquals(auditBeforeRace, db.committedAudit.size());
            assertEquals(preRaceState, manager.state());
            assertEquals(preRaceStack, stack.snapshot());
            assertEquals(snapBeforeRace, snapshotCount.get());
            assertFalse(manager.dirty());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void undoConflictsRollbackAndLeaveStateStacksProjectionAndAuditLogIntact() throws Exception {
        FakeUndoDb db = new FakeUndoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);
        TestUndoStack stack = new TestUndoStack();
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                stack,
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5404);

            // 1. Empty undo stack -> UndoNotPossibleException.
            ExecutionException emptyEx = assertThrows(ExecutionException.class,
                    () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(UndoNotPossibleException.class, emptyEx.getCause());
            assertTrue(db.committedAudit.isEmpty());
            assertFalse(manager.dirty());

            // 2. Projection optimistic conflict (items row bumped externally while in-memory state matches).
            UUID itemId = ids.nextUuid();
            manager.execute(createCmd(ids, itemId, "Target", "20.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState stateAfter1 = manager.state();
            List<Long> stackAfter1 = stack.snapshot();
            int auditAfter1 = db.committedAudit.size();
            int snapAfter1 = snapshotCount.get();

            ItemRow currentRow = db.committedItems.get(keyOf(itemId));
            ItemState bumped = new ItemState(itemId, null, "Target-bumped", new BigDecimal("21.00"),
                    List.of(), Map.of(), 99L, T0_MICROS);
            db.committedItems.put(keyOf(itemId), itemRowFor(bumped));
            db.timeline.clear();

            ExecutionException projEx = assertThrows(ExecutionException.class,
                    () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(ProjectionConflictException.class, projEx.getCause());
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertEquals(stateAfter1, manager.state());
            assertEquals(1L, manager.lastCommittedLogId());
            assertEquals(stackAfter1, stack.snapshot());
            assertEquals(auditAfter1, db.committedAudit.size());
            assertEquals(snapAfter1, snapshotCount.get());
            assertFalse(manager.dirty());

            // Restore projection row to match committed state.
            db.committedItems.put(keyOf(itemId), currentRow);

            // 3. Multi-node ItemDeleted undo -> UndoNotPossibleException with UnsupportedOperationException cause.
            UUID childId = ids.nextUuid();
            CreateItemCommand createChild = new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), childId, itemId, "Child",
                    new BigDecimal("5.00"), List.of(), Map.of(), T0
            );
            manager.execute(createChild).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // 4. Orphan-parent hazard: stack peeks log 1 (create parent) while child (log 2) still exists!
            TestUndoStack orphanPeekStack = new TestUndoStack();
            orphanPeekStack.onCommitted(EntryKind.DO, 1L);
            try (CommandManager orphanMgr = new CommandManager(
                    writePath,
                    manager.state(),
                    orphanPeekStack,
                    SnapshotPolicy.NO_OP
            )) {
                EngineState beforeOrphan = orphanMgr.state();
                db.timeline.clear();
                ExecutionException orphanEx = assertThrows(ExecutionException.class,
                        () -> orphanMgr.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                UndoNotPossibleException unp = assertInstanceOf(UndoNotPossibleException.class, orphanEx.getCause());
                assertEquals(OptionalLong.of(1L), unp.logId());
                assertInstanceOf(IllegalStateException.class, unp.getCause());
                assertTrue(db.timeline.contains("rollback"));
                assertFalse(db.timeline.contains("audit.insert"));
                assertFalse(db.timeline.contains("items.delete"));
                assertEquals(beforeOrphan, orphanMgr.state());
                assertEquals(List.of(1L), orphanPeekStack.snapshot());
                assertFalse(orphanMgr.dirty());
            }

            // 5. Stale target conflict: update item (log 3), then try to undo log 1 directly.
            UpdateItemCommand update = new UpdateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), itemId, 0L, true, null, "Target-v1",
                    new BigDecimal("30.00"), List.of(), Map.of(), T0,
                    UpdateItemCommand.DEFAULT_PAYLOAD_VERSION
            );
            manager.execute(update).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            UndoNotPossibleException staleUnp = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeUndo(
                            manager.state(),
                            OptionalLong.of(1L),
                            new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO)
                    ));
            assertEquals(OptionalLong.of(1L), staleUnp.logId());
            // Delete entire 2-node subtree (log 4) and try to undo it.
            DeleteItemCommand deleteTree = new DeleteItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), itemId, 1L, T0
            );
            IdempotencyResult.Appended delRes = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.execute(deleteTree).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(4L, delRes.logId());
            EngineState stateAfterTreeDel = manager.state();
            List<Long> stackAfterTreeDel = stack.snapshot();

            ExecutionException multiEx = assertThrows(ExecutionException.class,
                    () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            UndoNotPossibleException multiUnp = assertInstanceOf(UndoNotPossibleException.class, multiEx.getCause());
            assertEquals(OptionalLong.of(4L), multiUnp.logId());
            assertInstanceOf(UnsupportedOperationException.class, multiUnp.getCause());
            assertEquals(stateAfterTreeDel, manager.state());
            assertEquals(stackAfterTreeDel, stack.snapshot());
            assertFalse(manager.dirty());

            // 6. Direct writePath checks: non-positive refLogId, missing refLogId, and UNDO entry target.
            UndoNotPossibleException nonPosEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeUndo(
                            EngineState.empty(),
                            OptionalLong.of(0L),
                            new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO)
                    ));
            assertEquals(OptionalLong.of(0L), nonPosEx.logId());

            UndoNotPossibleException missingEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeUndo(
                            EngineState.empty(),
                            OptionalLong.of(999L),
                            new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO)
                    ));
            assertEquals(OptionalLong.of(999L), missingEx.logId());

            // Undo a single-node create to produce a real UNDO row, then reject undoing that UNDO row.
            UUID soloId = ids.nextUuid();
            IdempotencyResult.Appended soloCreate = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.execute(createCmd(ids, soloId, "Solo", "1.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            IdempotencyResult.Appended soloUndo = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue(soloUndo.logId() > soloCreate.logId());
            UndoNotPossibleException undoOfUndoEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeUndo(
                            manager.state(),
                            OptionalLong.of(soloUndo.logId()),
                            new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO)
                    ));
            assertEquals(OptionalLong.of(soloUndo.logId()), undoOfUndoEx.logId());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void undoFailureInjectionPreCommitAmbiguousCommitDirtyGateAndPostCommitHook() throws Exception {
        FakeUndoDb db = new FakeUndoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        AtomicBoolean failNextStackHook = new AtomicBoolean(false);
        RuntimeException hookBoom = new RuntimeException("undo stack hook boom");
        TestUndoStack stack = new TestUndoStack(() -> {
            if (failNextStackHook.getAndSet(false)) {
                throw hookBoom;
            }
        });
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                stack,
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5405);
            UUID itemId = ids.nextUuid();
            manager.execute(createCmd(ids, itemId, "Base", "12.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState baseline = manager.state();
            List<Long> baselineStack = stack.snapshot();

            // (a) Pre-commit SQLException on audit_log INSERT after items DELETE -> rollback, NOT dirty.
            SQLException preCommitErr = new SQLException("disk full on UNDO insert", "HY000", 1114);
            db.failNextAuditInsert = preCommitErr;
            db.timeline.clear();
            ExecutionException exA = assertThrows(ExecutionException.class,
                    () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(preCommitErr, exA.getCause());
            assertTrue(db.timeline.contains("items.delete"));
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertTrue(db.committedItems.containsKey(keyOf(itemId)));
            assertEquals(baseline, manager.state());
            assertEquals(baselineStack, stack.snapshot());
            assertEquals(1, snapshotCount.get());
            assertFalse(manager.dirty());

            // (b) Ambiguous commit failure where DB rolled back -> dirty, rejects both execute and undo.
            SQLException commitDropRollback = new SQLException("link lost on commit", "08S01", 0);
            db.failNextCommit = commitDropRollback;
            UndoRequest rolledBackUndo = new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO);
            ExecutionException exB = assertThrows(ExecutionException.class,
                    () -> manager.undo(rolledBackUndo).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            UnknownCommitOutcomeException unknownB =
                    assertInstanceOf(UnknownCommitOutcomeException.class, exB.getCause());
            assertEquals(rolledBackUndo.commandId(), unknownB.commandId());
            assertSame(commitDropRollback, unknownB.getCause());
            assertTrue(manager.dirty());
            assertEquals(baseline, manager.state());
            assertEquals(baselineStack, stack.snapshot());

            int opensBefore = db.connectionOpenCount;
            assertInstanceOf(EngineDirtyException.class, assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "Blocked", "1.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertInstanceOf(EngineDirtyException.class, assertThrows(ExecutionException.class,
                    () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertEquals(opensBefore, db.connectionOpenCount);

            manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertEquals(baseline, manager.state());

            // (c) Ambiguous commit failure where DB ACTUALLY persisted before ACK dropped.
            SQLException ackLost = new SQLException("connection reset after server commit", "08S01", 0);
            db.persistThenFailNextCommit = ackLost;
            UndoRequest persistedUndo = new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO);
            ExecutionException exC = assertThrows(ExecutionException.class,
                    () -> manager.undo(persistedUndo).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            UnknownCommitOutcomeException unknownC =
                    assertInstanceOf(UnknownCommitOutcomeException.class, exC.getCause());
            assertEquals(persistedUndo.commandId(), unknownC.commandId());
            long persistedUndoLogId = unknownC.attemptedLogId();
            assertEquals(3L, persistedUndoLogId); // gap at 2 from rolled-back InnoDB AUTO_INCREMENT in (b)
            assertTrue(manager.dirty());
            // Engine MUST NOT guess: memory and stack remain at pre-undo baseline.
            assertEquals(baseline, manager.state());
            assertEquals(baselineStack, stack.snapshot());
            assertTrue(db.committedItems.isEmpty());
            assertEquals(2, db.committedAudit.size());

            // Rehydration replays committed UNDO row directly -> state becomes empty.
            RehydratedState rehydratedC = manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertEquals(EngineState.empty(), rehydratedC.state());
            assertEquals(EngineState.empty(), manager.state());
            assertEquals(persistedUndoLogId, manager.lastCommittedLogId());

            // Retrying persistedUndo returns Duplicate with zero new rows.
            IdempotencyResult.Duplicate dupC = assertInstanceOf(IdempotencyResult.Duplicate.class,
                    manager.undo(persistedUndo).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(persistedUndoLogId, dupC.logId());
            assertEquals(2, db.committedAudit.size());

            // (d) Post-commit StackHook failure on UNDO marks dirty and recovers on rehydrate.
            UUID item2 = ids.nextUuid();
            manager.execute(createCmd(ids, item2, "HookUndo", "5.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            failNextStackHook.set(true);
            ExecutionException exD = assertThrows(ExecutionException.class,
                    () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(hookBoom, exD.getCause());
            assertTrue(manager.dirty());
            assertEquals(Optional.of(hookBoom), manager.dirtyCause());
            assertInstanceOf(EngineDirtyException.class, assertThrows(ExecutionException.class,
                    () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());

            manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertEquals(EngineState.empty(), manager.state());
            assertEquals(replayFromGenesis(auditLogDao), manager.state());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void validationThreadConfinementShutdownAndNoGetOrIsMethods() throws Exception {
        CommandFreezer freezer = CommandFreezer.fromSeed(FIXED_CLOCK, 5406);
        UUID cmdId = freezer.nextUuid();
        UUID v7EventId = freezer.nextUuid();
        UUID v4Uuid = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");

        assertThrows(NullPointerException.class, () -> new UndoRequest(null, "bob", v7EventId, T_UNDO));
        assertThrows(IllegalArgumentException.class, () -> new UndoRequest(cmdId, null, v7EventId, T_UNDO));
        assertThrows(IllegalArgumentException.class, () -> new UndoRequest(cmdId, "   ", v7EventId, T_UNDO));
        assertThrows(IllegalArgumentException.class, () -> new UndoRequest(cmdId, "a".repeat(65), v7EventId, T_UNDO));
        assertThrows(IllegalArgumentException.class, () -> new UndoRequest(cmdId, "bob", v4Uuid, T_UNDO));
        assertThrows(IllegalArgumentException.class,
                () -> new UndoRequest(cmdId, "bob", v7EventId, Instant.parse("0999-12-31T23:59:59Z")));

        UndoRequest truncated = new UndoRequest(cmdId, "bob", v7EventId, T_UNDO);
        assertEquals(T_UNDO_MICROS, truncated.occurredAt());

        UndoRequest captured1 = UndoRequest.capture(freezer, "bob");
        assertEquals(T0_MICROS, captured1.occurredAt());
        assertEquals("bob", captured1.actorId());
        assertEquals(7, captured1.eventId().version());

        UUID explicitCmd = freezer.nextUuid();
        UndoRequest captured2 = UndoRequest.capture(freezer, explicitCmd, "carol");
        assertEquals(explicitCmd, captured2.commandId());
        assertEquals("carol", captured2.actorId());
        assertEquals(T0_MICROS, captured2.occurredAt());

        assertThrows(NullPointerException.class, () -> UndoRequest.capture(null, "bob"));
        assertThrows(NullPointerException.class, () -> UndoRequest.capture(null, explicitCmd, "bob"));

        // Skeleton CommandManager rejects undo(), null request, and post-shutdown undo().
        try (CommandManager skeleton = new CommandManager()) {
            assertThrows(NullPointerException.class, () -> skeleton.undo(null));
            assertThrows(IllegalStateException.class, () -> skeleton.undo(captured1));
        }

        FakeUndoDb db = new FakeUndoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao);
        assertThrows(NullPointerException.class,
                () -> writePath.executeUndo(null, OptionalLong.empty(), captured1));
        assertThrows(NullPointerException.class,
                () -> writePath.executeUndo(EngineState.empty(), null, captured1));
        assertThrows(NullPointerException.class,
                () -> writePath.executeUndo(EngineState.empty(), OptionalLong.empty(), null));
        assertThrows(NullPointerException.class,
                () -> writePath.executeUndo(EngineState.empty(), OptionalLong.empty(), captured1, null));

        CommandManager mgr = new CommandManager(writePath);
        mgr.shutdown();
        ExecutionException shutEx = assertThrows(ExecutionException.class,
                () -> mgr.undo(captured1).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertInstanceOf(RejectedExecutionException.class, shutEx.getCause());
        mgr.close();

        // No public get* or is* methods on engine types touched/added in WBS 5.4.
        for (Class<?> type : List.of(
                UndoRequest.class,
                StackHook.class,
                TransactionalWritePath.class,
                CommandManager.class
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
    void randomDoAndUndoSequencesWithConflictsAndFailuresPreserveLogProjectionAndMemoryParity(
            @ForAll("ops") List<Integer> ops
    ) throws Exception {
        FakeUndoDb db = new FakeUndoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);
        TestUndoStack stack = new TestUndoStack();

        List<UndoRequest> committedUndos = new ArrayList<>();
        UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5407);

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                stack,
                SnapshotPolicy.NO_OP
        )) {
            for (int op : ops) {
                int action = Math.floorMod(op, 8);
                List<Long> stackBefore = stack.snapshot();
                EngineState stateBefore = manager.state();
                int auditBefore = db.committedAudit.size();

                if (action <= 2) {
                    // DO: create, update, or delete single leaf item.
                    List<UUID> liveItems = sortedLiveIds(manager.state());
                    Command command;
                    if (action == 0 || liveItems.isEmpty()) {
                        UUID itemId = ids.nextUuid();
                        command = createCmd(ids, itemId, "I-" + itemId.toString().substring(0, 6), "10.00");
                    } else if (action == 1) {
                        UUID targetId = liveItems.get(Math.floorMod(op, liveItems.size()));
                        ItemState current = manager.state().findItem(targetId).orElseThrow();
                        command = new UpdateItemCommand(
                                ids.nextUuid(), "alice", ids.nextUuid(), targetId, current.version(), true, null,
                                "U-" + (current.version() + 1), current.amount().add(BigDecimal.ONE),
                                current.tags(), current.attributes(), T0,
                                UpdateItemCommand.DEFAULT_PAYLOAD_VERSION
                        );
                    } else {
                        UUID targetId = liveItems.get(Math.floorMod(op, liveItems.size()));
                        command = new DeleteItemCommand(ids.nextUuid(), "alice", ids.nextUuid(), targetId, null, T0);
                    }
                    manager.execute(command).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } else if (action == 3) {
                    // Normal UNDO (may succeed or hit empty stack / conflict).
                    UndoRequest req = new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO);
                    try {
                        IdempotencyResult res = manager.undo(req).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                        if (res instanceof IdempotencyResult.Appended) {
                            committedUndos.add(req);
                        }
                    } catch (ExecutionException ex) {
                        assertInstanceOf(UndoNotPossibleException.class, ex.getCause());
                        assertEquals(stateBefore, manager.state());
                        assertEquals(stackBefore, stack.snapshot());
                        assertEquals(auditBefore, db.committedAudit.size());
                    }
                } else if (action == 4 && !committedUndos.isEmpty()) {
                    // Duplicate UNDO retry.
                    UndoRequest prev = committedUndos.get(Math.floorMod(op, committedUndos.size()));
                    IdempotencyResult.Duplicate dup = assertInstanceOf(IdempotencyResult.Duplicate.class,
                            manager.undo(prev).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(prev.commandId(), dup.commandId());
                    assertEquals(stateBefore, manager.state());
                    assertEquals(stackBefore, stack.snapshot());
                    assertEquals(auditBefore, db.committedAudit.size());
                } else if (action == 5 && !stack.snapshot().isEmpty()) {
                    // Pre-commit audit INSERT failure during undo.
                    db.failNextAuditInsert = new SQLException("pre-commit undo fail");
                    try {
                        ExecutionException ex = assertThrows(ExecutionException.class,
                                () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                        assertInstanceOf(SQLException.class, ex.getCause());
                        assertFalse(manager.dirty());
                        assertEquals(stateBefore, manager.state());
                        assertEquals(stackBefore, stack.snapshot());
                        assertEquals(auditBefore, db.committedAudit.size());
                    } finally {
                        db.failNextAuditInsert = null;
                    }
                } else if (action == 6 && !stack.snapshot().isEmpty()) {
                    // Ambiguous commit failure (rolled back or persisted) during undo.
                    boolean persist = (op & 1) == 0;
                    if (persist) {
                        db.persistThenFailNextCommit = new SQLException("drop after undo commit", "08S01", 0);
                    } else {
                        db.failNextCommit = new SQLException("drop undo commit", "08S01", 0);
                    }
                    UndoRequest req = new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO);
                    try {
                        ExecutionException ex = assertThrows(ExecutionException.class,
                                () -> manager.undo(req).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                        assertInstanceOf(UnknownCommitOutcomeException.class, ex.getCause());
                        assertTrue(manager.dirty());
                        assertEquals(stateBefore, manager.state());
                        assertEquals(stackBefore, stack.snapshot());
                        manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                        assertFalse(manager.dirty());
                        if (persist) {
                            // Align test-only stack after rehydration (WBS 5.6/6.1 owns stack rehydration).
                            stack.undo.pop();
                            committedUndos.add(req);
                        }
                    } finally {
                        db.failNextCommit = null;
                        db.persistThenFailNextCommit = null;
                    }
                } else if (action == 7 && !stack.snapshot().isEmpty() && !manager.state().items().isEmpty()) {
                    // Simulated projection conflict during undo.
                    UUID topTarget = auditLogDao.findById(stack.peekUndo().getAsLong()).orElseThrow().targetId();
                    ByteBuffer key = keyOf(topTarget);
                    ItemRow saved = db.committedItems.get(key);
                    if (saved != null) {
                        db.committedItems.put(key, new ItemRow(saved.id(), saved.name(), saved.payload(),
                                saved.version() + 10, saved.updatedAt()));
                        try {
                            ExecutionException ex = assertThrows(ExecutionException.class,
                                    () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                            assertTrue(
                                    ex.getCause() instanceof ProjectionConflictException
                                            || ex.getCause() instanceof UndoNotPossibleException
                            );
                            assertFalse(manager.dirty());
                            assertEquals(stateBefore, manager.state());
                            assertEquals(stackBefore, stack.snapshot());
                            assertEquals(auditBefore, db.committedAudit.size());
                        } finally {
                            db.committedItems.put(key, saved);
                        }
                    }
                }

                // Invariants verified after every step:
                EngineState replayed = replayFromGenesis(auditLogDao);
                assertEquals(replayed, manager.state());
                assertEquals(replayed, projectionState(db, projectionDao));
                long expectedLastLogId = db.committedAudit.isEmpty() ? 0L : db.committedAudit.lastKey();
                assertEquals(expectedLastLogId, manager.lastCommittedLogId());
                for (AuditRow row : db.committedAudit.values()) {
                    if ("UNDO".equals(row.entryKind())) {
                        assertTrue(row.refLogId() != null && row.refLogId() > 0);
                        assertFalse(row.eventType().contains("com.timetravel."));
                    }
                }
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

    private static List<UUID> sortedLiveIds(EngineState state) {
        List<UUID> ids = new ArrayList<>(state.items().keySet());
        ids.sort(UuidV7Generator::compareUnsigned);
        return ids;
    }

    private static EngineState replayFromGenesis(AuditLogDao auditLogDao) throws SQLException {
        EngineState state = EngineState.empty();
        try (Stream<AuditLogEntry> stream = auditLogDao.readAfter(0L)) {
            var it = stream.iterator();
            while (it.hasNext()) {
                state = StateReducer.apply(state, it.next().event());
            }
        }
        return state;
    }

    private static EngineState projectionState(FakeUndoDb db, ProjectionDao projectionDao) throws SQLException {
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

    private static final class FakeUndoDb {
        private final TreeMap<Long, AuditRow> committedAudit = new TreeMap<>();
        private final Map<ByteBuffer, Long> committedByCommandId = new HashMap<>();
        private final TreeMap<ByteBuffer, ItemRow> committedItems =
                new TreeMap<>((a, b) -> Arrays.compareUnsigned(a.array(), b.array()));
        private final List<String> timeline = Collections.synchronizedList(new ArrayList<>());

        private long nextAuditId = 1L;
        private int openConnections;
        private int connectionOpenCount;
        private boolean hideNextCommandIdRowLookup;

        private SQLException failNextCommit;
        private SQLException persistThenFailNextCommit;
        private SQLException failNextAuditInsert;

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
            connectionOpenCount++;
            boolean[] autoCommit = {true};
            boolean[] closed = {false};
            TreeMap<Long, AuditRow> workAudit = new TreeMap<>(committedAudit);
            Map<ByteBuffer, Long> workByCmd = new HashMap<>(committedByCommandId);
            TreeMap<ByteBuffer, ItemRow> workItems = new TreeMap<>(committedItems);

            return proxy(Connection.class, (m, a) -> switch (m.getName()) {
                case "getAutoCommit" -> autoCommit[0];
                case "setAutoCommit" -> {
                    boolean next = (Boolean) a[0];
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
                        timeline.add("commit.fail");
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
                        timeline.add("commit.persistThenFail");
                        SQLException f = persistThenFailNextCommit;
                        persistThenFailNextCommit = null;
                        throw f;
                    }
                    timeline.add("commit");
                    yield null;
                }
                case "rollback" -> {
                    timeline.add("rollback");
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
