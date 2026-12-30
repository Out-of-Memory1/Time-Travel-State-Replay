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
 * WBS 5.5 redo execution as re-applied log entries.
 */
class RedoExecutionTest {

    private static final long TIMEOUT_SECONDS = 10;
    private static final Instant T0 = Instant.parse("2026-12-30T03:00:00.123456789Z");
    private static final Instant T0_MICROS = T0.truncatedTo(ChronoUnit.MICROS);
    private static final Instant T_UNDO = Instant.parse("2026-12-30T03:05:00.654321987Z");
    private static final Instant T_REDO = Instant.parse("2026-12-30T03:10:00.987654321Z");
    private static final Instant T_REDO_MICROS = T_REDO.truncatedTo(ChronoUnit.MICROS);
    private static final Clock FIXED_CLOCK = Clock.fixed(T0, ZoneOffset.UTC);

    /**
     * Test-only undo/redo stack implementing {@link StackHook} (WBS 5.6 bounded stacks
     * are intentionally not implemented in {@code src/main/java}).
     */
    private static final class TestUndoRedoStack implements StackHook {
        private final Deque<Long> undo = new ArrayDeque<>();
        private final Deque<Long> redo = new ArrayDeque<>();
        private final List<String> events = Collections.synchronizedList(new ArrayList<>());
        private final Runnable onCommittedCallback;
        private Runnable onPeekRedoCallback = () -> {
        };

        TestUndoRedoStack() {
            this(() -> {
            });
        }

        TestUndoRedoStack(Runnable onCommittedCallback) {
            this.onCommittedCallback = onCommittedCallback;
        }

        @Override
        public void onCommitted(EntryKind kind, long logId) {
            events.add(kind + ":" + logId);
            onCommittedCallback.run();
            switch (kind) {
                case DO -> {
                    undo.push(logId);
                    redo.clear();
                }
                case UNDO -> {
                    long undone = undo.pop();
                    redo.push(undone);
                }
                case REDO -> {
                    redo.pop();
                    undo.push(logId);
                }
            }
        }

        @Override
        public OptionalLong peekUndo() {
            return undo.isEmpty() ? OptionalLong.empty() : OptionalLong.of(undo.peek());
        }

        @Override
        public OptionalLong peekRedo() {
            onPeekRedoCallback.run();
            return redo.isEmpty() ? OptionalLong.empty() : OptionalLong.of(redo.peek());
        }

        List<Long> undoSnapshot() {
            return new ArrayList<>(undo);
        }

        List<Long> redoSnapshot() {
            return new ArrayList<>(redo);
        }
    }

    @Test
    void redoAppendsReappliedLogEntriesWithRefLogIdAndConcretePayloadsForCreateUpdateAndDelete()
            throws Exception {
        FakeRedoDb db = new FakeRedoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        AtomicReference<CommandManager> managerRef = new AtomicReference<>();
        TestUndoRedoStack stack = new TestUndoRedoStack(() -> {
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
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5501);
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

            // Undo all three -> logs 4, 5, 6.
            assertEquals(4L, assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).logId());
            assertEquals(5L, assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO.plusSeconds(1)))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).logId());
            assertEquals(6L, assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO.plusSeconds(2)))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).logId());

            assertEquals(EngineState.empty(), manager.state());
            assertEquals(List.of(), stack.undoSnapshot());
            assertEquals(List.of(1L, 2L, 3L), stack.redoSnapshot());

            // Redo log 1 (ItemCreated) -> REDO log 7 carrying concrete ItemCreated payload.
            db.timeline.clear();
            RedoRequest redo1 = new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO);
            IdempotencyResult.Appended rRedo1 = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.redo(redo1).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(7L, rRedo1.logId());
            assertEquals(redo1.commandId(), rRedo1.commandId());
            assertInstanceOf(ItemCreated.class, rRedo1.event());

            int itemsIdx = db.timeline.indexOf("items.insert");
            int auditIdx = db.timeline.indexOf("audit.insert");
            int commitIdx = db.timeline.indexOf("commit");
            int stackIdx = db.timeline.indexOf("stack.onCommitted");
            int snapIdx = db.timeline.indexOf("snapshot:7");
            assertTrue(itemsIdx >= 0 && auditIdx > itemsIdx && commitIdx > auditIdx
                            && stackIdx > commitIdx && snapIdx > stackIdx,
                    "expected items.insert -> audit.insert -> commit -> stack -> snapshot, got: " + db.timeline);

            AuditLogEntry row7 = auditLogDao.findById(7L).orElseThrow();
            assertEquals(EntryKind.REDO, row7.entryKind());
            assertEquals(1L, row7.refLogId());
            assertEquals("item.created", row7.eventType());
            assertEquals(1, row7.payloadVersion());
            assertEquals(itemId, row7.targetId());
            assertEquals("carol", row7.actorId());
            assertEquals(T_REDO_MICROS, row7.createdAt());
            assertEquals(redo1.eventId(), row7.event().eventId());
            assertEquals("carol", row7.event().actorId());
            assertEquals(T_REDO_MICROS, row7.event().occurredAt());
            ItemCreated decoded7 = CanonicalObjectMapper.get().readValue(row7.payload(), ItemCreated.class);
            assertEquals(row7.event(), decoded7);
            assertEquals(afterCreate, manager.state());
            assertEquals(projectionState(db, projectionDao), manager.state());
            assertEquals(List.of(7L), stack.undoSnapshot());
            assertEquals(List.of(2L, 3L), stack.redoSnapshot());

            // Redo log 2 (ItemUpdated) -> REDO log 8 carrying concrete ItemUpdated payload.
            RedoRequest redo2 = new RedoRequest(ids.nextUuid(), "dave", ids.nextUuid(), T_REDO.plusSeconds(1));
            IdempotencyResult.Appended rRedo2 = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.redo(redo2).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(8L, rRedo2.logId());
            AuditLogEntry row8 = auditLogDao.findById(8L).orElseThrow();
            assertEquals(EntryKind.REDO, row8.entryKind());
            assertEquals(2L, row8.refLogId());
            assertEquals("item.updated", row8.eventType());
            assertEquals(1, row8.payloadVersion());
            assertEquals("dave", row8.actorId());
            ItemUpdated decoded8 = CanonicalObjectMapper.get().readValue(row8.payload(), ItemUpdated.class);
            assertEquals(row8.event(), decoded8);
            assertEquals("Alpha", decoded8.before().name());
            assertEquals("Alpha-v1", decoded8.after().name());
            assertEquals(afterUpdate, manager.state());
            assertEquals(projectionState(db, projectionDao), manager.state());
            assertEquals(List.of(8L, 7L), stack.undoSnapshot());
            assertEquals(List.of(3L), stack.redoSnapshot());

            // Redo log 3 (ItemDeleted) -> REDO log 9 carrying concrete ItemDeleted payload.
            RedoRequest redo3 = new RedoRequest(ids.nextUuid(), "eve", ids.nextUuid(), T_REDO.plusSeconds(2));
            IdempotencyResult.Appended rRedo3 = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.redo(redo3).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(9L, rRedo3.logId());
            AuditLogEntry row9 = auditLogDao.findById(9L).orElseThrow();
            assertEquals(EntryKind.REDO, row9.entryKind());
            assertEquals(3L, row9.refLogId());
            assertEquals("item.deleted", row9.eventType());
            assertEquals(1, row9.payloadVersion());
            assertEquals("eve", row9.actorId());
            ItemDeleted decoded9 = CanonicalObjectMapper.get().readValue(row9.payload(), ItemDeleted.class);
            assertEquals(row9.event(), decoded9);
            assertEquals(EngineState.empty(), manager.state());
            assertTrue(db.committedItems.isEmpty());
            assertEquals(List.of(9L, 8L, 7L), stack.undoSnapshot());
            assertEquals(List.of(), stack.redoSnapshot());

            // DO -> UNDO -> REDO -> UNDO -> REDO cycle on REDO row 9.
            IdempotencyResult.Appended undoOfRedo = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(new UndoRequest(ids.nextUuid(), "frank", ids.nextUuid(), T_REDO.plusSeconds(3)))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(10L, undoOfRedo.logId());
            assertEquals(9L, auditLogDao.findById(10L).orElseThrow().refLogId());
            assertEquals(afterUpdate, manager.state());
            assertEquals(List.of(9L), stack.redoSnapshot());

            IdempotencyResult.Appended redoOfRedo = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.redo(new RedoRequest(ids.nextUuid(), "grace", ids.nextUuid(), T_REDO.plusSeconds(4)))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(11L, redoOfRedo.logId());
            AuditLogEntry row11 = auditLogDao.findById(11L).orElseThrow();
            assertEquals(EntryKind.REDO, row11.entryKind());
            assertEquals(9L, row11.refLogId());
            assertEquals("item.deleted", row11.eventType());
            assertEquals(EngineState.empty(), manager.state());
            assertEquals(List.of(11L, 8L, 7L), stack.undoSnapshot());
            assertEquals(List.of(), stack.redoSnapshot());

            // Replay from genesis via readAfter(0L) and rehydrate() matches live & projection state.
            assertEquals(replayFromGenesis(auditLogDao), manager.state());
            RehydratedState rehydrated = manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(EngineState.empty(), rehydrated.state());
            assertEquals(11L, rehydrated.lastCommittedLogId());
            assertEquals(11L, rehydrated.replayedEntries());
            assertEquals(11, snapshotCount.get());

            // New DO after UNDO clears redo stack so subsequent redo fails with UndoNotPossibleException.
            assertEquals(12L, assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_REDO.plusSeconds(5)))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).logId());
            assertEquals(List.of(11L), stack.redoSnapshot());

            CreateItemCommand branchCreate = new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), ids.nextUuid(), null, "Branch",
                    new BigDecimal("42.00"), List.of(), Map.of(), T_REDO.plusSeconds(6)
            );
            assertEquals(13L, assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.execute(branchCreate).get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).logId());
            assertTrue(stack.redoSnapshot().isEmpty());

            ExecutionException emptyAfterBranch = assertThrows(ExecutionException.class,
                    () -> manager.redo(new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO.plusSeconds(7)))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(UndoNotPossibleException.class, emptyAfterBranch.getCause());
            assertEquals(replayFromGenesis(auditLogDao), manager.state());
            assertEquals(projectionState(db, projectionDao), manager.state());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void redoSupportsUpcastedLegacyPayloadAndOptionalNullProjectionDao() throws Exception {
        FakeRedoDb db = new FakeRedoDb();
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

        UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5502);
        UUID itemId = ids.nextUuid();
        ItemState before = new ItemState(itemId, null, "OldName", new BigDecimal("5.00"),
                List.of(), Map.of(), 0L, T0_MICROS);
        ItemState after = new ItemState(itemId, null, "NewName", new BigDecimal("15.00"),
                List.of("u"), Map.of(), 1L, T0_MICROS);

        // Seed log 1: ItemCreated v1, log 2: legacy ItemUpdated v1 raw row directly in DB.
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

        TestUndoRedoStack stack = new TestUndoRedoStack();
        stack.onCommitted(EntryKind.DO, 1L);
        stack.onCommitted(EntryKind.DO, legacyLogId);

        EngineState afterUpdate = StateReducer.apply(StateReducer.apply(EngineState.empty(), created), legacyV1Update);
        try (CommandManager manager = new CommandManager(writePath, afterUpdate, stack, SnapshotPolicy.NO_OP)) {
            // Undo legacy v1 update -> log 3 (upcasted to v2), redo stack now peeks legacyLogId (2).
            IdempotencyResult.Appended undone = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(3L, undone.logId());
            assertEquals(List.of(legacyLogId), stack.redoSnapshot());

            db.timeline.clear();
            RedoRequest req = new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO);
            IdempotencyResult.Appended redone = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.redo(req).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(4L, redone.logId());
            assertEquals(2, redone.event().payloadVersion());

            AuditLogEntry redoRow = auditLogDao.findById(4L).orElseThrow();
            assertEquals(EntryKind.REDO, redoRow.entryKind());
            assertEquals(legacyLogId, redoRow.refLogId());
            assertEquals("item.updated", redoRow.eventType());
            assertEquals(2, redoRow.payloadVersion());
            assertEquals(2, redoRow.event().payloadVersion());
            ItemUpdated decoded = CanonicalObjectMapper.get().readValue(redoRow.payload(), ItemUpdated.class);
            assertEquals(before, decoded.before());
            assertEquals(after, decoded.after());
            assertEquals(2, decoded.payloadVersion());

            assertEquals(afterUpdate.items(), manager.state().items());
            assertEquals(replayFromGenesis(auditLogDao), manager.state());
            assertTrue(db.committedItems.isEmpty());
            assertFalse(db.timeline.contains("items.update"));
            assertFalse(db.timeline.contains("items.insert"));
            assertFalse(db.timeline.contains("items.delete"));
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void redoIdempotencyReturnsOriginalLogIdEvenWhenRedoStackIsEmptyAndLostRaceRollsBackProjection()
            throws Exception {
        FakeRedoDb db = new FakeRedoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);
        TestUndoRedoStack stack = new TestUndoRedoStack();
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                stack,
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5503);
            UUID itemId = ids.nextUuid();
            manager.execute(createCmd(ids, itemId, "Solo", "7.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState afterCreate = manager.state();
            manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // First redo succeeds and empties the redo stack.
            RedoRequest redoReq = new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO);
            IdempotencyResult.Appended first = assertInstanceOf(IdempotencyResult.Appended.class,
                    manager.redo(redoReq).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(3L, first.logId());
            assertTrue(stack.redoSnapshot().isEmpty());
            assertEquals(afterCreate, manager.state());
            assertEquals(3, snapshotCount.get());

            // Retrying exact same RedoRequest when redo stack is empty returns Duplicate(log 3).
            db.timeline.clear();
            IdempotencyResult.Duplicate retry = assertInstanceOf(IdempotencyResult.Duplicate.class,
                    manager.redo(redoReq).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(3L, retry.logId());
            assertEquals(redoReq.commandId(), retry.commandId());
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertFalse(db.timeline.contains("audit.insert"));
            assertFalse(db.timeline.contains("items.insert"));
            assertEquals(3, db.committedAudit.size());
            assertEquals(3, snapshotCount.get());
            assertEquals(3L, manager.lastCommittedLogId());
            assertFalse(manager.dirty());

            // Undo again so redo stack is non-empty, then simulate lost concurrent race.
            manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO.plusSeconds(1)))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState preRaceState = manager.state();
            List<Long> preRaceUndo = stack.undoSnapshot();
            List<Long> preRaceRedo = stack.redoSnapshot();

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

            RedoRequest racingRedo = new RedoRequest(competingCmdId, "carol", ids.nextUuid(), T_REDO.plusSeconds(1));
            db.hideNextCommandIdRowLookup = true;
            db.timeline.clear();
            int auditBeforeRace = db.committedAudit.size();
            int snapBeforeRace = snapshotCount.get();

            ExecutionException raceEx = assertThrows(ExecutionException.class,
                    () -> manager.redo(racingRedo).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            DuplicateCommandException dupEx = assertInstanceOf(DuplicateCommandException.class, raceEx.getCause());
            assertEquals(competingCmdId, dupEx.commandId());
            assertEquals(winnerLogId, dupEx.originalLogId());
            assertTrue(db.timeline.contains("items.insert"));
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertFalse(db.committedItems.containsKey(keyOf(itemId)));
            assertEquals(auditBeforeRace, db.committedAudit.size());
            assertEquals(preRaceState, manager.state());
            assertEquals(preRaceUndo, stack.undoSnapshot());
            assertEquals(preRaceRedo, stack.redoSnapshot());
            assertEquals(snapBeforeRace, snapshotCount.get());
            assertFalse(manager.dirty());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void redoConflictsRollbackAndLeaveStateAndUndoRedoStacksIntact() throws Exception {
        FakeRedoDb db = new FakeRedoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);
        TestUndoRedoStack stack = new TestUndoRedoStack();
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                stack,
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5504);

            // 1. Empty redo stack -> UndoNotPossibleException.
            ExecutionException emptyEx = assertThrows(ExecutionException.class,
                    () -> manager.redo(new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(UndoNotPossibleException.class, emptyEx.getCause());
            assertTrue(db.committedAudit.isEmpty());
            assertFalse(manager.dirty());

            // 2. Projection conflict on redo (update item externally bumped in items table).
            UUID itemId = ids.nextUuid();
            manager.execute(createCmd(ids, itemId, "Target", "20.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            manager.execute(new UpdateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), itemId, 0L, true, null, "Target-v1",
                    new BigDecimal("30.00"), List.of(), Map.of(), T0,
                    UpdateItemCommand.DEFAULT_PAYLOAD_VERSION
            )).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            EngineState preConflictState = manager.state();
            List<Long> preConflictUndo = stack.undoSnapshot();
            List<Long> preConflictRedo = stack.redoSnapshot();
            int auditBeforeConflict = db.committedAudit.size();
            int snapBeforeConflict = snapshotCount.get();

            ItemRow savedRow = db.committedItems.get(keyOf(itemId));
            ItemState bumped = new ItemState(itemId, null, "Target-bumped", new BigDecimal("21.00"),
                    List.of(), Map.of(), 99L, T0_MICROS);
            db.committedItems.put(keyOf(itemId), itemRowFor(bumped));
            db.timeline.clear();

            ExecutionException projEx = assertThrows(ExecutionException.class,
                    () -> manager.redo(new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(ProjectionConflictException.class, projEx.getCause());
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertEquals(preConflictState, manager.state());
            assertEquals(3L, manager.lastCommittedLogId());
            assertEquals(preConflictUndo, stack.undoSnapshot());
            assertEquals(preConflictRedo, stack.redoSnapshot());
            assertEquals(auditBeforeConflict, db.committedAudit.size());
            assertEquals(snapBeforeConflict, snapshotCount.get());
            assertFalse(manager.dirty());

            // Restore projection row.
            db.committedItems.put(keyOf(itemId), savedRow);

            // 3. Pure reducer conflicts via writePath.executeRedo (no DB writes):
            // (a) duplicate ItemCreated conflict (item already exists in state).
            UndoNotPossibleException dupCreateEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeRedo(
                            manager.state(),
                            OptionalLong.of(1L),
                            new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO)
                    ));
            assertEquals(OptionalLong.of(1L), dupCreateEx.logId());
            assertInstanceOf(IllegalStateException.class, dupCreateEx.getCause());

            // (b) stale ItemUpdated target conflict (version mismatch vs event.before).
            UndoNotPossibleException staleUpdateEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeRedo(
                            EngineState.empty(),
                            OptionalLong.of(2L),
                            new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO)
                    ));
            assertEquals(OptionalLong.of(2L), staleUpdateEx.logId());
            assertInstanceOf(IllegalStateException.class, staleUpdateEx.getCause());

            // (c) orphan-parent delete conflict (redo parent delete while child still exists).
            UUID childId = ids.nextUuid();
            manager.execute(new CreateItemCommand(
                    ids.nextUuid(), "alice", ids.nextUuid(), childId, itemId, "Child",
                    new BigDecimal("5.00"), List.of(), Map.of(), T0
            )).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            // Seed a single-node ItemDeleted for itemId (parent) directly in audit_log.
            ItemState parentState = manager.state().findItem(itemId).orElseThrow();
            ItemDeleted parentOnlyDelete = new ItemDeleted(
                    ids.nextUuid(), itemId, "alice", T0_MICROS, 1, List.of(parentState)
            );
            long parentDelLogId;
            try (Connection conn = db.dataSource().getConnection()) {
                conn.setAutoCommit(false);
                parentDelLogId = auditLogDao.append(conn, NewAuditLogEntry.ofDo(ids.nextUuid(), parentOnlyDelete));
                conn.commit();
            }
            UndoNotPossibleException orphanEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeRedo(
                            manager.state(),
                            OptionalLong.of(parentDelLogId),
                            new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO)
                    ));
            assertEquals(OptionalLong.of(parentDelLogId), orphanEx.logId());
            assertInstanceOf(IllegalStateException.class, orphanEx.getCause());

            // 4. Direct invalid targets: non-positive, missing, and UNDO entry target.
            UndoNotPossibleException zeroEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeRedo(
                            EngineState.empty(),
                            OptionalLong.of(0L),
                            new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO)
                    ));
            assertEquals(OptionalLong.of(0L), zeroEx.logId());

            UndoNotPossibleException negEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeRedo(
                            EngineState.empty(),
                            OptionalLong.of(-5L),
                            new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO)
                    ));
            assertEquals(OptionalLong.of(-5L), negEx.logId());

            UndoNotPossibleException missingEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeRedo(
                            EngineState.empty(),
                            OptionalLong.of(999L),
                            new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO)
                    ));
            assertEquals(OptionalLong.of(999L), missingEx.logId());

            // Log 3 is an UNDO entry.
            UndoNotPossibleException undoTargetEx = assertThrows(UndoNotPossibleException.class,
                    () -> writePath.executeRedo(
                            manager.state(),
                            OptionalLong.of(3L),
                            new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO)
                    ));
            assertEquals(OptionalLong.of(3L), undoTargetEx.logId());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void redoFailureInjectionPreCommitAmbiguousCommitDirtyGateAndPostCommitHook() throws Exception {
        FakeRedoDb db = new FakeRedoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);

        AtomicBoolean failNextStackHook = new AtomicBoolean(false);
        RuntimeException hookBoom = new RuntimeException("redo stack hook boom");
        TestUndoRedoStack stack = new TestUndoRedoStack(() -> {
            if (failNextStackHook.getAndSet(false)) {
                throw hookBoom;
            }
        });
        AtomicInteger peekRedoCalls = new AtomicInteger();
        stack.onPeekRedoCallback = peekRedoCalls::incrementAndGet;
        AtomicInteger snapshotCount = new AtomicInteger();

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                stack,
                logId -> snapshotCount.incrementAndGet()
        )) {
            UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5505);
            UUID itemId = ids.nextUuid();
            manager.execute(createCmd(ids, itemId, "Base", "12.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState afterCreate = manager.state();
            manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState baseline = manager.state();
            List<Long> baselineUndo = stack.undoSnapshot();
            List<Long> baselineRedo = stack.redoSnapshot();

            // (a) Pre-commit SQLException on audit_log INSERT after items INSERT -> rollback, NOT dirty.
            SQLException preCommitErr = new SQLException("disk full on REDO insert", "HY000", 1114);
            db.failNextAuditInsert = preCommitErr;
            db.timeline.clear();
            ExecutionException exA = assertThrows(ExecutionException.class,
                    () -> manager.redo(new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(preCommitErr, exA.getCause());
            assertTrue(db.timeline.contains("items.insert"));
            assertTrue(db.timeline.contains("rollback"));
            assertFalse(db.timeline.contains("commit"));
            assertTrue(db.committedItems.isEmpty());
            assertEquals(baseline, manager.state());
            assertEquals(baselineUndo, stack.undoSnapshot());
            assertEquals(baselineRedo, stack.redoSnapshot());
            assertEquals(2, snapshotCount.get());
            assertFalse(manager.dirty());

            // (b) Ambiguous commit failure where DB rolled back -> dirty, rejects execute/undo/redo
            // without opening DB connections or calling peekRedo().
            SQLException commitDropRollback = new SQLException("link lost on commit", "08S01", 0);
            db.failNextCommit = commitDropRollback;
            RedoRequest rolledBackRedo = new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO);
            ExecutionException exB = assertThrows(ExecutionException.class,
                    () -> manager.redo(rolledBackRedo).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            UnknownCommitOutcomeException unknownB =
                    assertInstanceOf(UnknownCommitOutcomeException.class, exB.getCause());
            assertEquals(rolledBackRedo.commandId(), unknownB.commandId());
            assertSame(commitDropRollback, unknownB.getCause());
            assertTrue(manager.dirty());
            assertEquals(baseline, manager.state());
            assertEquals(baselineUndo, stack.undoSnapshot());
            assertEquals(baselineRedo, stack.redoSnapshot());

            int opensBefore = db.connectionOpenCount;
            int peeksBefore = peekRedoCalls.get();
            assertInstanceOf(EngineDirtyException.class, assertThrows(ExecutionException.class,
                    () -> manager.execute(createCmd(ids, ids.nextUuid(), "Blocked", "1.00"))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertInstanceOf(EngineDirtyException.class, assertThrows(ExecutionException.class,
                    () -> manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertInstanceOf(EngineDirtyException.class, assertThrows(ExecutionException.class,
                    () -> manager.redo(new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());
            assertEquals(opensBefore, db.connectionOpenCount);
            assertEquals(peeksBefore, peekRedoCalls.get());

            manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertEquals(baseline, manager.state());

            // (c) Ambiguous commit failure where DB ACTUALLY persisted before ACK dropped.
            SQLException ackLost = new SQLException("connection reset after server commit", "08S01", 0);
            db.persistThenFailNextCommit = ackLost;
            RedoRequest persistedRedo = new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO);
            ExecutionException exC = assertThrows(ExecutionException.class,
                    () -> manager.redo(persistedRedo).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            UnknownCommitOutcomeException unknownC =
                    assertInstanceOf(UnknownCommitOutcomeException.class, exC.getCause());
            assertEquals(persistedRedo.commandId(), unknownC.commandId());
            long persistedRedoLogId = unknownC.attemptedLogId();
            assertEquals(4L, persistedRedoLogId); // gap at 3 from rolled-back AUTO_INCREMENT in (b)
            assertTrue(manager.dirty());
            // Engine MUST NOT guess: memory and stacks remain at pre-redo baseline.
            assertEquals(baseline, manager.state());
            assertEquals(baselineUndo, stack.undoSnapshot());
            assertEquals(baselineRedo, stack.redoSnapshot());
            assertTrue(db.committedItems.containsKey(keyOf(itemId)));
            assertEquals(3, db.committedAudit.size());

            // Rehydration replays committed REDO row directly -> state becomes afterCreate.
            RehydratedState rehydratedC = manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertEquals(afterCreate, rehydratedC.state());
            assertEquals(afterCreate, manager.state());
            assertEquals(persistedRedoLogId, manager.lastCommittedLogId());

            // Retrying persistedRedo returns Duplicate with zero new rows.
            IdempotencyResult.Duplicate dupC = assertInstanceOf(IdempotencyResult.Duplicate.class,
                    manager.redo(persistedRedo).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(persistedRedoLogId, dupC.logId());
            assertEquals(3, db.committedAudit.size());

            // (d) Post-commit StackHook failure on REDO marks dirty and recovers on rehydrate.
            UUID item2 = ids.nextUuid();
            manager.execute(createCmd(ids, item2, "HookRedo", "5.00")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EngineState withHookRedo = manager.state();
            manager.undo(new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            failNextStackHook.set(true);
            ExecutionException exD = assertThrows(ExecutionException.class,
                    () -> manager.redo(new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(hookBoom, exD.getCause());
            assertTrue(manager.dirty());
            assertEquals(Optional.of(hookBoom), manager.dirtyCause());
            assertInstanceOf(EngineDirtyException.class, assertThrows(ExecutionException.class,
                    () -> manager.redo(new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause());

            manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(manager.dirty());
            assertEquals(withHookRedo, manager.state());
            assertEquals(replayFromGenesis(auditLogDao), manager.state());
            assertEquals(0, db.openConnections);
        }
    }

    @Test
    void validationThreadConfinementShutdownAndNoGetOrIsMethods() throws Exception {
        CommandFreezer freezer = CommandFreezer.fromSeed(FIXED_CLOCK, 5506);
        UUID cmdId = freezer.nextUuid();
        UUID v7EventId = freezer.nextUuid();
        UUID v4Uuid = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");

        assertThrows(NullPointerException.class, () -> new RedoRequest(null, "carol", v7EventId, T_REDO));
        assertThrows(IllegalArgumentException.class, () -> new RedoRequest(cmdId, null, v7EventId, T_REDO));
        assertThrows(IllegalArgumentException.class, () -> new RedoRequest(cmdId, "   ", v7EventId, T_REDO));
        assertThrows(IllegalArgumentException.class, () -> new RedoRequest(cmdId, "a".repeat(65), v7EventId, T_REDO));
        assertThrows(IllegalArgumentException.class, () -> new RedoRequest(cmdId, "carol", v4Uuid, T_REDO));
        assertThrows(IllegalArgumentException.class,
                () -> new RedoRequest(cmdId, "carol", v7EventId, Instant.parse("0999-12-31T23:59:59Z")));

        RedoRequest truncated = new RedoRequest(cmdId, "carol", v7EventId, T_REDO);
        assertEquals(T_REDO_MICROS, truncated.occurredAt());

        RedoRequest captured1 = RedoRequest.capture(freezer, "carol");
        assertEquals(T0_MICROS, captured1.occurredAt());
        assertEquals("carol", captured1.actorId());
        assertEquals(7, captured1.eventId().version());

        UUID explicitCmd = freezer.nextUuid();
        RedoRequest captured2 = RedoRequest.capture(freezer, explicitCmd, "dave");
        assertEquals(explicitCmd, captured2.commandId());
        assertEquals("dave", captured2.actorId());
        assertEquals(T0_MICROS, captured2.occurredAt());

        assertThrows(NullPointerException.class, () -> RedoRequest.capture(null, "carol"));
        assertThrows(NullPointerException.class, () -> RedoRequest.capture(null, explicitCmd, "carol"));

        // Skeleton CommandManager rejects redo(), null request, and post-shutdown redo().
        try (CommandManager skeleton = new CommandManager()) {
            assertThrows(NullPointerException.class, () -> skeleton.redo(null));
            assertThrows(IllegalStateException.class, () -> skeleton.redo(captured1));
        }

        FakeRedoDb db = new FakeRedoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao);
        assertThrows(NullPointerException.class,
                () -> writePath.executeRedo(null, OptionalLong.empty(), captured1));
        assertThrows(NullPointerException.class,
                () -> writePath.executeRedo(EngineState.empty(), null, captured1));
        assertThrows(NullPointerException.class,
                () -> writePath.executeRedo(EngineState.empty(), OptionalLong.empty(), null));
        assertThrows(NullPointerException.class,
                () -> writePath.executeRedo(EngineState.empty(), OptionalLong.empty(), captured1, null));

        CommandManager mgr = new CommandManager(writePath);
        mgr.shutdown();
        ExecutionException shutEx = assertThrows(ExecutionException.class,
                () -> mgr.redo(captured1).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertInstanceOf(RejectedExecutionException.class, shutEx.getCause());
        mgr.close();

        // No public get* or is* methods on engine types touched/added in WBS 5.5.
        for (Class<?> type : List.of(
                RedoRequest.class,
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
    void randomDoUndoAndRedoSequencesWithConflictsAndFailuresPreserveLogProjectionAndMemoryParity(
            @ForAll("ops") List<Integer> ops
    ) throws Exception {
        FakeRedoDb db = new FakeRedoDb();
        AuditLogDao auditLogDao = new AuditLogDao(db.dataSource());
        ProjectionDao projectionDao = new ProjectionDao(db.dataSource());
        TransactionalWritePath writePath = new TransactionalWritePath(db.dataSource(), auditLogDao, projectionDao);
        TestUndoRedoStack stack = new TestUndoRedoStack();

        List<RedoRequest> committedRedos = new ArrayList<>();
        UuidV7Generator ids = UuidV7Generator.fromSeed(FIXED_CLOCK, 5507);

        try (CommandManager manager = new CommandManager(
                writePath,
                EngineState.empty(),
                stack,
                SnapshotPolicy.NO_OP
        )) {
            for (int op : ops) {
                int action = Math.floorMod(op, 10);
                List<Long> undoBefore = stack.undoSnapshot();
                List<Long> redoBefore = stack.redoSnapshot();
                EngineState stateBefore = manager.state();
                int auditBefore = db.committedAudit.size();

                if (action <= 2) {
                    // DO: create, update, or delete single root leaf item.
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
                    // Normal UNDO.
                    UndoRequest req = new UndoRequest(ids.nextUuid(), "bob", ids.nextUuid(), T_UNDO);
                    try {
                        manager.undo(req).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    } catch (ExecutionException ex) {
                        assertInstanceOf(UndoNotPossibleException.class, ex.getCause());
                        assertEquals(stateBefore, manager.state());
                        assertEquals(undoBefore, stack.undoSnapshot());
                        assertEquals(redoBefore, stack.redoSnapshot());
                        assertEquals(auditBefore, db.committedAudit.size());
                    }
                } else if (action == 4) {
                    // Normal REDO.
                    RedoRequest req = new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO);
                    try {
                        IdempotencyResult res = manager.redo(req).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                        if (res instanceof IdempotencyResult.Appended) {
                            committedRedos.add(req);
                        }
                    } catch (ExecutionException ex) {
                        assertInstanceOf(UndoNotPossibleException.class, ex.getCause());
                        assertEquals(stateBefore, manager.state());
                        assertEquals(undoBefore, stack.undoSnapshot());
                        assertEquals(redoBefore, stack.redoSnapshot());
                        assertEquals(auditBefore, db.committedAudit.size());
                    }
                } else if (action == 5 && !committedRedos.isEmpty()) {
                    // Duplicate REDO retry.
                    RedoRequest prev = committedRedos.get(Math.floorMod(op, committedRedos.size()));
                    IdempotencyResult.Duplicate dup = assertInstanceOf(IdempotencyResult.Duplicate.class,
                            manager.redo(prev).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(prev.commandId(), dup.commandId());
                    assertEquals(stateBefore, manager.state());
                    assertEquals(undoBefore, stack.undoSnapshot());
                    assertEquals(redoBefore, stack.redoSnapshot());
                    assertEquals(auditBefore, db.committedAudit.size());
                } else if (action == 6 && !stack.redoSnapshot().isEmpty()) {
                    // Pre-commit audit INSERT failure during redo.
                    db.failNextAuditInsert = new SQLException("pre-commit redo fail");
                    try {
                        ExecutionException ex = assertThrows(ExecutionException.class,
                                () -> manager.redo(new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO))
                                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                        assertInstanceOf(SQLException.class, ex.getCause());
                        assertFalse(manager.dirty());
                        assertEquals(stateBefore, manager.state());
                        assertEquals(undoBefore, stack.undoSnapshot());
                        assertEquals(redoBefore, stack.redoSnapshot());
                        assertEquals(auditBefore, db.committedAudit.size());
                    } finally {
                        db.failNextAuditInsert = null;
                    }
                } else if (action == 7 && !stack.redoSnapshot().isEmpty()) {
                    // Ambiguous commit failure (rolled back or persisted) during redo.
                    boolean persist = (op & 1) == 0;
                    if (persist) {
                        db.persistThenFailNextCommit = new SQLException("drop after redo commit", "08S01", 0);
                    } else {
                        db.failNextCommit = new SQLException("drop redo commit", "08S01", 0);
                    }
                    RedoRequest req = new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO);
                    try {
                        ExecutionException ex = assertThrows(ExecutionException.class,
                                () -> manager.redo(req).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                        UnknownCommitOutcomeException unknown =
                                assertInstanceOf(UnknownCommitOutcomeException.class, ex.getCause());
                        assertTrue(manager.dirty());
                        assertEquals(stateBefore, manager.state());
                        assertEquals(undoBefore, stack.undoSnapshot());
                        assertEquals(redoBefore, stack.redoSnapshot());
                        manager.rehydrate().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                        assertFalse(manager.dirty());
                        if (persist) {
                            // Align test-only stack after rehydration (WBS 5.6/6.1 owns stack rehydration).
                            stack.redo.pop();
                            stack.undo.push(unknown.attemptedLogId());
                            committedRedos.add(req);
                        }
                    } finally {
                        db.failNextCommit = null;
                        db.persistThenFailNextCommit = null;
                    }
                } else if (action == 8 && !stack.redoSnapshot().isEmpty()) {
                    // Simulated projection conflict during redo (works for create, update, and delete).
                    UUID topTarget = auditLogDao.findById(stack.peekRedo().getAsLong()).orElseThrow().targetId();
                    ByteBuffer key = keyOf(topTarget);
                    ItemRow saved = db.committedItems.get(key);
                    if (saved != null) {
                        db.committedItems.put(key, new ItemRow(saved.id(), saved.name(), saved.payload(),
                                saved.version() + 10, saved.updatedAt()));
                    } else {
                        ItemState blocker = new ItemState(topTarget, null, "Blocker", BigDecimal.ONE,
                                List.of(), Map.of(), 99L, T0_MICROS);
                        db.committedItems.put(key, itemRowFor(blocker));
                    }
                    try {
                        ExecutionException ex = assertThrows(ExecutionException.class,
                                () -> manager.redo(new RedoRequest(ids.nextUuid(), "carol", ids.nextUuid(), T_REDO))
                                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                        assertInstanceOf(ProjectionConflictException.class, ex.getCause());
                        assertFalse(manager.dirty());
                        assertEquals(stateBefore, manager.state());
                        assertEquals(undoBefore, stack.undoSnapshot());
                        assertEquals(redoBefore, stack.redoSnapshot());
                        assertEquals(auditBefore, db.committedAudit.size());
                    } finally {
                        if (saved != null) {
                            db.committedItems.put(key, saved);
                        } else {
                            db.committedItems.remove(key);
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
                    if ("UNDO".equals(row.entryKind()) || "REDO".equals(row.entryKind())) {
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

    private static EngineState projectionState(FakeRedoDb db, ProjectionDao projectionDao) throws SQLException {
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

    private static final class FakeRedoDb {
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
