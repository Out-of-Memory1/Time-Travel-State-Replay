package com.timetravel.replay.command;

import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.audit.EntryKind;
import com.timetravel.replay.persistence.audit.NewAuditLogEntry;
import com.timetravel.replay.persistence.projection.ProjectionDao;
import com.timetravel.replay.serialization.CanonicalObjectMapper;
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
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.ShardingKey;
import java.sql.Statement;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Focused offline JUnit 5 unit tests and jqwik property tests (1,000 tries each)
 * for WBS 4.1 ({@link TxContext} and {@link Command}).
 */
class TxContextAndCommandTest {

    private static final UUID CMD_ID = UUID.fromString("01937f5e-1111-7000-8000-000000000001");
    private static final UUID EVENT_ID = UUID.fromString("01937f5e-2222-7000-8000-000000000002");
    private static final UUID ITEM_ID = UUID.fromString("01937f5e-3333-7000-8000-000000000003");
    private static final Instant T0 = Instant.parse("2026-12-27T10:15:30.123456Z");
    private static final Instant T1 = Instant.parse("2026-12-27T10:20:00.654321Z");

    @Test
    void txContextValidatesNonNullAndOpenConnectionAndPreservesValueEquality() throws Exception {
        TrackedConnection handle = TrackedConnection.open();
        TrackedConnection otherHandle = TrackedConnection.open();

        assertThrows(NullPointerException.class, () -> new TxContext(null));
        assertThrows(NullPointerException.class, () -> new TxContext(null, EngineState.empty()));
        assertThrows(NullPointerException.class, () -> TxContext.of(null));
        assertThrows(NullPointerException.class, () -> TxContext.of(null, EngineState.empty()));
        assertThrows(NullPointerException.class, () -> new TxContext(handle.rawConnection(), null));
        assertThrows(NullPointerException.class, () -> TxContext.of(handle.rawConnection(), null));

        TrackedConnection closedHandle = TrackedConnection.open();
        closedHandle.rawConnection().close();
        assertTrue(closedHandle.closed());
        assertThrows(IllegalArgumentException.class, () -> new TxContext(closedHandle.rawConnection()));
        assertThrows(
                IllegalArgumentException.class,
                () -> TxContext.of(closedHandle.rawConnection(), EngineState.empty())
        );

        SQLException probeFailure = new SQLException("broken socket during isClosed");
        Connection failingIsClosed = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if ("isClosed".equals(method.getName())) {
                        throw probeFailure;
                    }
                    throw new UnsupportedOperationException(method.getName());
                }
        );
        IllegalStateException stateEx = assertThrows(
                IllegalStateException.class,
                () -> TxContext.of(failingIsClosed)
        );
        assertSame(probeFailure, stateEx.getCause());

        TxContext emptyByCtor = new TxContext(handle.rawConnection());
        TxContext emptyByFactory = TxContext.of(handle.rawConnection());
        assertEquals(EngineState.empty(), emptyByCtor.state());
        assertEquals(emptyByCtor, emptyByFactory);
        assertEquals(emptyByCtor.hashCode(), emptyByFactory.hashCode());
        assertNotSame(handle.rawConnection(), emptyByCtor.connection());

        ItemState item = sampleItem(ITEM_ID, null, "AlphaWidget", "19.9500", 0L, T0);
        EngineState populatedState = new EngineState(Map.of(ITEM_ID, item));
        TxContext withStateA = new TxContext(handle.rawConnection(), populatedState);
        TxContext withStateB = TxContext.of(handle.rawConnection(), populatedState);
        TxContext nested = TxContext.of(withStateA.connection(), populatedState);

        assertEquals(populatedState, withStateA.state());
        assertEquals(withStateA, withStateB);
        assertEquals(withStateA.hashCode(), withStateB.hashCode());
        assertEquals(withStateA, nested);
        assertSame(withStateA.connection(), nested.connection(), "Guarded connection must not double-wrap");
        assertNotEquals(withStateA, emptyByCtor);
        assertNotEquals(withStateA, TxContext.of(otherHandle.rawConnection(), populatedState));
        assertTrue(withStateA.toString().contains("TxContext"));

        assertFalse(withStateA.connection().isClosed());
        handle.rawConnection().close();
        assertTrue(withStateA.connection().isClosed());
        otherHandle.rawConnection().close();
    }

    @Test
    void txContextConnectionEnforcesNonClosingAndNonCommittingDiscipline() throws Exception {
        TrackedConnection handle = TrackedConnection.open();
        TxContext tx = TxContext.of(handle.rawConnection());
        Connection guarded = tx.connection();

        Savepoint dummySavepoint = (Savepoint) Proxy.newProxyInstance(
                Savepoint.class.getClassLoader(),
                new Class<?>[]{Savepoint.class},
                (p, m, a) -> 1
        );
        ShardingKey dummyShardingKey = new ShardingKey() {
        };

        // Even try-with-resources on tx.connection() must fail loudly without closing the caller's connection.
        assertThrows(UnsupportedOperationException.class, () -> {
            try (Connection ignored = tx.connection()) {
                assertFalse(ignored.isClosed());
            }
        });

        assertThrows(UnsupportedOperationException.class, guarded::close);
        assertThrows(UnsupportedOperationException.class, () -> guarded.abort(Runnable::run));
        assertThrows(UnsupportedOperationException.class, guarded::commit);
        assertThrows(UnsupportedOperationException.class, guarded::rollback);
        assertThrows(UnsupportedOperationException.class, () -> guarded.rollback(dummySavepoint));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setAutoCommit(true));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setAutoCommit(false));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setReadOnly(true));
        assertThrows(
                UnsupportedOperationException.class,
                () -> guarded.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE)
        );
        assertThrows(UnsupportedOperationException.class, guarded::setSavepoint);
        assertThrows(UnsupportedOperationException.class, () -> guarded.setSavepoint("sp1"));
        assertThrows(UnsupportedOperationException.class, () -> guarded.releaseSavepoint(dummySavepoint));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setCatalog("other_db"));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setSchema("other_schema"));
        assertThrows(
                UnsupportedOperationException.class,
                () -> guarded.setHoldability(ResultSet.CLOSE_CURSORS_AT_COMMIT)
        );
        assertThrows(
                UnsupportedOperationException.class,
                () -> guarded.setNetworkTimeout(Runnable::run, 5_000)
        );
        assertThrows(UnsupportedOperationException.class, () -> guarded.setTypeMap(Map.of()));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setClientInfo("app", "test"));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setClientInfo(new Properties()));
        assertThrows(UnsupportedOperationException.class, guarded::beginRequest);
        assertThrows(UnsupportedOperationException.class, guarded::endRequest);
        assertThrows(UnsupportedOperationException.class, () -> guarded.setShardingKey(dummyShardingKey));
        assertThrows(
                UnsupportedOperationException.class,
                () -> guarded.setShardingKey(dummyShardingKey, dummyShardingKey)
        );
        assertThrows(
                UnsupportedOperationException.class,
                () -> guarded.setShardingKeyIfValid(dummyShardingKey, 1)
        );
        assertThrows(
                UnsupportedOperationException.class,
                () -> guarded.setShardingKeyIfValid(dummyShardingKey, dummyShardingKey, 1)
        );
        assertThrows(UnsupportedOperationException.class, () -> guarded.unwrap(Connection.class));
        assertThrows(NullPointerException.class, () -> guarded.unwrap(null));
        assertThrows(NullPointerException.class, () -> guarded.isWrapperFor(null));
        assertFalse(guarded.isWrapperFor(Connection.class));

        handle.assertUntouchedAndOpen();

        // Caller retains full lifecycle control over the underlying connection.
        handle.rawConnection().commit();
        assertTrue(handle.committed());
        handle.rawConnection().close();
        assertTrue(handle.closed());
    }

    @Test
    void txContextConnectionDelegatesQueriesStatementsAndDaoReadsWithoutSideEffects() throws Exception {
        TrackedConnection handle = TrackedConnection.open();
        TxContext tx = TxContext.of(handle.rawConnection());
        Connection guarded = tx.connection();

        try (PreparedStatement ps1 = guarded.prepareStatement("SELECT id FROM items WHERE id = ? FOR UPDATE");
             PreparedStatement ps2 = guarded.prepareStatement("INSERT INTO t VALUES (?)", Statement.RETURN_GENERATED_KEYS);
             PreparedStatement ps3 = guarded.prepareStatement("INSERT INTO t VALUES (?)", new int[]{1});
             PreparedStatement ps4 = guarded.prepareStatement("INSERT INTO t VALUES (?)", new String[]{"id"});
             PreparedStatement ps5 = guarded.prepareStatement(
                     "SELECT 1",
                     ResultSet.TYPE_FORWARD_ONLY,
                     ResultSet.CONCUR_READ_ONLY
             );
             PreparedStatement ps6 = guarded.prepareStatement(
                     "SELECT 1",
                     ResultSet.TYPE_FORWARD_ONLY,
                     ResultSet.CONCUR_READ_ONLY,
                     ResultSet.HOLD_CURSORS_OVER_COMMIT
             );
             Statement st1 = guarded.createStatement();
             Statement st2 = guarded.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
             Statement st3 = guarded.createStatement(
                     ResultSet.TYPE_FORWARD_ONLY,
                     ResultSet.CONCUR_READ_ONLY,
                     ResultSet.HOLD_CURSORS_OVER_COMMIT
             );
             CallableStatement cs1 = guarded.prepareCall("{call noop()}");
             CallableStatement cs2 = guarded.prepareCall(
                     "{call noop()}",
                     ResultSet.TYPE_FORWARD_ONLY,
                     ResultSet.CONCUR_READ_ONLY
             );
             CallableStatement cs3 = guarded.prepareCall(
                     "{call noop()}",
                     ResultSet.TYPE_FORWARD_ONLY,
                     ResultSet.CONCUR_READ_ONLY,
                     ResultSet.HOLD_CURSORS_OVER_COMMIT
             )) {
            assertFalse(ps1.isClosed());
            assertFalse(ps2.isClosed());
            assertFalse(ps3.isClosed());
            assertFalse(ps4.isClosed());
            assertFalse(ps5.isClosed());
            assertFalse(ps6.isClosed());
            assertFalse(st1.isClosed());
            assertFalse(st2.isClosed());
            assertFalse(st3.isClosed());
            assertFalse(cs1.isClosed());
            assertFalse(cs2.isClosed());
            assertFalse(cs3.isClosed());
        }

        assertEquals("SELECT 1", guarded.nativeSQL("SELECT 1"));
        assertFalse(guarded.getAutoCommit());
        assertFalse(guarded.isClosed());
        assertFalse(guarded.isReadOnly());
        assertEquals(Connection.TRANSACTION_REPEATABLE_READ, guarded.getTransactionIsolation());
        assertEquals("timetravel_db", guarded.getCatalog());
        assertEquals("timetravel_db", guarded.getSchema());
        assertEquals(ResultSet.HOLD_CURSORS_OVER_COMMIT, guarded.getHoldability());
        assertEquals(10_000, guarded.getNetworkTimeout());
        assertTrue(guarded.isValid(2));
        assertNull(guarded.getWarnings());
        guarded.clearWarnings();
        assertTrue(handle.warningsCleared());
        assertNull(guarded.getMetaData());
        assertEquals(Map.of(), guarded.getTypeMap());
        assertNull(guarded.getClientInfo("ApplicationName"));
        assertEquals(new Properties(), guarded.getClientInfo());
        assertNull(guarded.createClob());
        assertNull(guarded.createBlob());
        assertNull(guarded.createNClob());
        assertNull(guarded.createSQLXML());
        assertNull(guarded.createArrayOf("VARCHAR", new Object[0]));
        assertNull(guarded.createStruct("PAIR", new Object[0]));

        // Verify DAO read helpers accept tx.connection() and leave caller connection open & uncommitted.
        ProjectionDao projectionDao = new ProjectionDao();
        assertEquals(Optional.empty(), projectionDao.findById(tx.connection(), ITEM_ID));

        DataSource unusedDs = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> {
                    throw new AssertionError("DataSource must not be used when Connection is supplied");
                }
        );
        AuditLogDao auditLogDao = new AuditLogDao(unusedDs);
        assertEquals(Optional.empty(), auditLogDao.findByCommandId(tx.connection(), CMD_ID));

        assertTrue(handle.preparedSql().contains("SELECT id FROM items WHERE id = ? FOR UPDATE"));
        handle.assertUntouchedAndOpen();
    }

    @Test
    void commandExecutionEmitsDeterministicEventWithoutCommittingOrMutatingState() throws Exception {
        ItemState before = sampleItem(ITEM_ID, null, "BeforeWidget", "25.0000", 3L, T0);
        EngineState initialState = new EngineState(Map.of(ITEM_ID, before));
        String initialHash = StateHasher.sha256Hex(initialState);

        TrackedConnection handle = TrackedConnection.open();
        TxContext tx = TxContext.of(handle.rawConnection(), initialState);

        Command updateCommand = new SampleLockingUpdateCommand(
                CMD_ID,
                "alice",
                ITEM_ID,
                3L,
                "AfterWidget",
                new BigDecimal("49.9500"),
                EVENT_ID,
                T1
        );

        assertEquals(CMD_ID, updateCommand.commandId());
        assertEquals("alice", updateCommand.actorId());

        Event firstEmission = updateCommand.execute(tx);
        Event secondEmission = updateCommand.execute(tx);

        assertEquals(firstEmission, secondEmission);
        assertEquals(
                CanonicalObjectMapper.get().writeValueAsString(firstEmission),
                CanonicalObjectMapper.get().writeValueAsString(secondEmission)
        );
        assertTrue(firstEmission instanceof ItemUpdated);
        assertEquals(EVENT_ID, firstEmission.eventId());
        assertEquals(ITEM_ID, firstEmission.targetId());
        assertEquals("alice", firstEmission.actorId());
        assertEquals(T1, firstEmission.occurredAt());

        // Pre-commit invariant: in-memory state in TxContext is untouched and connection is uncommitted/open.
        assertEquals(initialState, tx.state());
        assertEquals(initialHash, StateHasher.sha256Hex(tx.state()));
        assertEquals(
                List.of(
                        "SELECT id, version FROM items WHERE id = ? FOR UPDATE",
                        "SELECT id, version FROM items WHERE id = ? FOR UPDATE"
                ),
                handle.preparedSql()
        );
        handle.assertUntouchedAndOpen();

        // Emitted Event composes directly with NewAuditLogEntry.ofDo and StateReducer.apply.
        NewAuditLogEntry auditEntry = NewAuditLogEntry.ofDo(updateCommand.commandId(), firstEmission);
        assertEquals(CMD_ID, auditEntry.commandId());
        assertEquals(EntryKind.DO, auditEntry.entryKind());
        assertNull(auditEntry.refLogId());
        assertEquals(firstEmission, auditEntry.event());

        EngineState postCommitState = StateReducer.apply(tx.state(), firstEmission);
        assertEquals("AfterWidget", postCommitState.findItem(ITEM_ID).orElseThrow().name());
        assertEquals(4L, postCommitState.findItem(ITEM_ID).orElseThrow().version());
        assertEquals("BeforeWidget", tx.state().findItem(ITEM_ID).orElseThrow().name());
    }

    @Test
    void commandFailuresLeaveCallerInFullControlOfRollbackAndClose() throws Exception {
        Command command = new SampleLockingUpdateCommand(
                CMD_ID,
                "bob",
                ITEM_ID,
                0L,
                "Renamed",
                new BigDecimal("10.0000"),
                EVENT_ID,
                T1
        );
        assertThrows(NullPointerException.class, () -> command.execute(null));

        // 1. Database failure during SELECT ... FOR UPDATE propagates SQLException untouched.
        SQLException lockTimeout = new SQLException("Lock wait timeout exceeded", "HY000", 1205);
        TrackedConnection sqlFailHandle = TrackedConnection.open();
        sqlFailHandle.failNextQueryWith(lockTimeout);
        ItemState stored = sampleItem(ITEM_ID, null, "Stored", "5.0000", 0L, T0);
        TxContext sqlFailTx = TxContext.of(sqlFailHandle.rawConnection(), new EngineState(Map.of(ITEM_ID, stored)));

        SQLException thrownSql = assertThrows(SQLException.class, () -> command.execute(sqlFailTx));
        assertSame(lockTimeout, thrownSql);
        sqlFailHandle.assertUntouchedAndOpen();
        sqlFailHandle.rawConnection().rollback();
        assertTrue(sqlFailHandle.rolledBack());
        sqlFailHandle.rawConnection().close();
        assertTrue(sqlFailHandle.closed());

        // 2. Misbehaving command attempting commit() or close() is blocked before touching underlying Connection.
        TrackedConnection misbehavingHandle = TrackedConnection.open();
        TxContext misbehavingTx = TxContext.of(misbehavingHandle.rawConnection());
        Command rogueCommitCommand = new Command() {
            @Override
            public UUID commandId() {
                return CMD_ID;
            }

            @Override
            public String actorId() {
                return "rogue";
            }

            @Override
            public Event execute(TxContext tx) throws SQLException {
                tx.connection().commit();
                throw new AssertionError("commit() should have thrown UnsupportedOperationException");
            }
        };

        assertThrows(UnsupportedOperationException.class, () -> rogueCommitCommand.execute(misbehavingTx));
        misbehavingHandle.assertUntouchedAndOpen();
        misbehavingHandle.rawConnection().rollback();
        assertTrue(misbehavingHandle.rolledBack());
        misbehavingHandle.rawConnection().close();
        assertTrue(misbehavingHandle.closed());
    }

    @Test
    void commandPackageTypesDeclareNoGetterOrIsMethods() {
        for (Class<?> type : List.of(TxContext.class, Command.class)) {
            List<String> offending = Arrays.stream(type.getDeclaredMethods())
                    .filter(m -> !Modifier.isPrivate(m.getModifiers()))
                    .map(Method::getName)
                    .filter(name -> name.startsWith("get") || name.startsWith("is"))
                    .toList();
            assertEquals(List.of(), offending, type.getSimpleName() + " must not declare get*/is* methods");
        }
    }

    @Property(tries = 1000)
    void txContextPreservesArbitraryEngineStatesAndValueEquality(
            @ForAll("engineStates") EngineState state
    ) {
        TrackedConnection handle = TrackedConnection.open();
        String expectedHash = StateHasher.sha256Hex(state);

        TxContext viaCtor = new TxContext(handle.rawConnection(), state);
        TxContext viaFactory = TxContext.of(handle.rawConnection(), state);

        assertEquals(state, viaCtor.state());
        assertEquals(expectedHash, StateHasher.sha256Hex(viaCtor.state()));
        assertEquals(viaCtor, viaFactory);
        assertEquals(viaCtor.hashCode(), viaFactory.hashCode());
        handle.assertUntouchedAndOpen();
    }

    @Property(tries = 1000)
    void guardedConnectionBlocksAllForbiddenOperationsAcrossArbitraryArguments(
            @ForAll boolean flag,
            @ForAll int numericArg,
            @ForAll("shortStrings") String textArg
    ) {
        TrackedConnection handle = TrackedConnection.open();
        Connection guarded = TxContext.of(handle.rawConnection()).connection();

        assertThrows(UnsupportedOperationException.class, guarded::close);
        assertThrows(UnsupportedOperationException.class, () -> guarded.abort(Runnable::run));
        assertThrows(UnsupportedOperationException.class, guarded::commit);
        assertThrows(UnsupportedOperationException.class, guarded::rollback);
        assertThrows(UnsupportedOperationException.class, () -> guarded.setAutoCommit(flag));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setReadOnly(flag));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setTransactionIsolation(numericArg));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setCatalog(textArg));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setSchema(textArg));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setHoldability(numericArg));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setNetworkTimeout(Runnable::run, numericArg));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setSavepoint(textArg));
        assertThrows(UnsupportedOperationException.class, () -> guarded.setClientInfo(textArg, textArg));
        assertThrows(UnsupportedOperationException.class, () -> guarded.unwrap(Connection.class));

        handle.assertUntouchedAndOpen();
    }

    @Property(tries = 1000)
    void deterministicCommandsEmitCanonicalEventsComposableWithReducerAndAuditEntry(
            @ForAll("validCommandCases") ValidCommandCase testCase
    ) throws Exception {
        TrackedConnection handle = TrackedConnection.open();
        EngineState preState = testCase.preState();
        String preHash = StateHasher.sha256Hex(preState);
        TxContext tx = TxContext.of(handle.rawConnection(), preState);

        Command command = new DeterministicReplayableCommand(
                testCase.commandId(),
                testCase.actorId(),
                testCase.expectedEvent()
        );

        Event emittedFirst = command.execute(tx);
        Event emittedSecond = command.execute(tx);

        assertEquals(testCase.commandId(), command.commandId());
        assertEquals(testCase.actorId(), command.actorId());
        assertEquals(testCase.expectedEvent(), emittedFirst);
        assertEquals(emittedFirst, emittedSecond);
        assertEquals(
                CanonicalObjectMapper.get().writeValueAsString(emittedFirst),
                CanonicalObjectMapper.get().writeValueAsString(emittedSecond)
        );
        assertEquals(command.actorId(), emittedFirst.actorId());

        // TxContext state and caller's JDBC connection remain untouched.
        assertEquals(preState, tx.state());
        assertEquals(preHash, StateHasher.sha256Hex(tx.state()));
        assertEquals(2, handle.preparedSql().size());
        handle.assertUntouchedAndOpen();

        // Emitted event integrates cleanly with AuditLog write specification and StateReducer.
        NewAuditLogEntry doEntry = NewAuditLogEntry.ofDo(command.commandId(), emittedFirst);
        assertEquals(command.commandId(), doEntry.commandId());
        assertEquals(EntryKind.DO, doEntry.entryKind());
        assertEquals(emittedFirst, doEntry.event());

        EngineState nextState = StateReducer.apply(tx.state(), emittedFirst);
        assertNotEquals(preHash, StateHasher.sha256Hex(nextState));
        assertEquals(preHash, StateHasher.sha256Hex(tx.state()));
    }

    @Provide
    Arbitrary<ValidCommandCase> validCommandCases() {
        return Combinators.combine(
                uuids(),
                uuids(),
                actorIds(),
                engineStates(),
                itemStates(),
                instantsWithNanos(),
                Arbitraries.integers().between(0, 2)
        ).as((commandId, eventId, actorId, preState, template, occurredAt, kindSelector) -> {
            int effectiveKind = preState.items().isEmpty() ? 0 : kindSelector;
            List<ItemState> existing = new ArrayList<>(preState.items().values());

            Event event = switch (effectiveKind) {
                case 0 -> {
                    UUID newId = ensureAbsentId(template.id(), preState.items().keySet());
                    UUID parentId = existing.isEmpty() || (newId.getLeastSignificantBits() & 1L) == 0L
                            ? null
                            : existing.get(Math.floorMod(newId.hashCode(), existing.size())).id();
                    ItemState createdItem = new ItemState(
                            newId,
                            parentId,
                            template.name(),
                            template.amount(),
                            template.tags(),
                            template.attributes(),
                            0L,
                            occurredAt
                    );
                    yield new ItemCreated(eventId, newId, actorId, occurredAt, 1, createdItem);
                }
                case 1 -> {
                    ItemState before = existing.get(Math.floorMod(eventId.hashCode(), existing.size()));
                    Instant nextTs = occurredAt.truncatedTo(ChronoUnit.MICROS).equals(before.updatedAt())
                            ? before.updatedAt().plusSeconds(1)
                            : occurredAt;
                    ItemState after = new ItemState(
                            before.id(),
                            before.parentId(),
                            before.name() + "_v",
                            before.amount().add(new BigDecimal("1.2500")),
                            template.tags(),
                            template.attributes(),
                            before.version() + 1L,
                            nextTs
                    );
                    yield new ItemUpdated(eventId, before.id(), actorId, nextTs, 1, before, after);
                }
                default -> {
                    ItemState root = existing.get(Math.floorMod(eventId.hashCode(), existing.size()));
                    List<ItemState> subtree = collectSubtree(root.id(), preState.items());
                    yield new ItemDeleted(eventId, root.id(), actorId, occurredAt, 1, subtree);
                }
            };

            return new ValidCommandCase(commandId, actorId, preState, event);
        });
    }

    @Provide
    Arbitrary<EngineState> engineStates() {
        return itemStates().list().ofMaxSize(8).map(templates -> {
            Map<UUID, ItemState> built = new LinkedHashMap<>();
            List<UUID> placedIds = new ArrayList<>();
            for (int i = 0; i < templates.size(); i++) {
                ItemState t = templates.get(i);
                UUID id = ensureAbsentId(t.id(), built.keySet());
                UUID parentId = (placedIds.isEmpty() || (i % 2 == 0))
                        ? null
                        : placedIds.get(i % placedIds.size());
                ItemState normalized = new ItemState(
                        id,
                        parentId,
                        t.name(),
                        t.amount(),
                        t.tags(),
                        t.attributes(),
                        t.version(),
                        t.updatedAt()
                );
                built.put(id, normalized);
                placedIds.add(id);
            }
            return new EngineState(built);
        });
    }

    @Provide
    Arbitrary<ItemState> itemStates() {
        Arbitrary<String> names = Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(20);
        Arbitrary<BigDecimal> amounts = Arbitraries.bigDecimals()
                .between(new BigDecimal("-999999.9999"), new BigDecimal("999999.9999"))
                .ofScale(4);
        Arbitrary<List<String>> tags = Arbitraries.strings().alpha().numeric().ofMaxLength(10).list().ofMaxSize(4);
        Arbitrary<Map<String, String>> attributes = Arbitraries.maps(
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(8),
                Arbitraries.strings().alpha().numeric().ofMaxLength(12)
        ).ofMaxSize(4);
        Arbitrary<Long> versions = Arbitraries.longs().between(0L, 100_000L);
        return Combinators.combine(
                uuids(),
                Arbitraries.just((UUID) null),
                names,
                amounts,
                tags,
                attributes,
                versions,
                instantsWithNanos()
        ).as(ItemState::new);
    }

    @Provide
    Arbitrary<UUID> uuids() {
        return Arbitraries.longs().tuple2().map(t -> new UUID(t.get1(), t.get2()));
    }

    @Provide
    Arbitrary<String> actorIds() {
        return Arbitraries.strings().alpha().numeric().ofMinLength(1).ofMaxLength(32);
    }

    @Provide
    Arbitrary<String> shortStrings() {
        return Arbitraries.strings().alpha().numeric().ofMaxLength(16);
    }

    @Provide
    Arbitrary<Instant> instantsWithNanos() {
        return Combinators.combine(
                Arbitraries.longs().between(
                        Instant.parse("2020-01-01T00:00:00Z").getEpochSecond(),
                        Instant.parse("2035-01-01T00:00:00Z").getEpochSecond()
                ),
                Arbitraries.integers().between(0, 999_999_999)
        ).as(Instant::ofEpochSecond);
    }

    private static UUID ensureAbsentId(UUID candidate, Set<UUID> existing) {
        UUID current = candidate;
        long salt = 1L;
        while (existing.contains(current)) {
            current = new UUID(
                    candidate.getMostSignificantBits() ^ salt,
                    candidate.getLeastSignificantBits() + salt
            );
            salt++;
        }
        return current;
    }

    private static List<ItemState> collectSubtree(UUID rootId, Map<UUID, ItemState> allItems) {
        List<ItemState> collected = new ArrayList<>();
        Set<UUID> visited = new HashSet<>();
        ArrayDeque<UUID> queue = new ArrayDeque<>();
        queue.add(rootId);
        visited.add(rootId);

        while (!queue.isEmpty()) {
            UUID currentId = queue.removeFirst();
            ItemState current = Objects.requireNonNull(allItems.get(currentId));
            collected.add(current);
            for (ItemState candidate : allItems.values()) {
                if (currentId.equals(candidate.parentId()) && visited.add(candidate.id())) {
                    queue.addLast(candidate.id());
                }
            }
        }
        return collected;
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

    private record ValidCommandCase(
            UUID commandId,
            String actorId,
            EngineState preState,
            Event expectedEvent
    ) {
    }

    private record SampleLockingUpdateCommand(
            UUID commandId,
            String actorId,
            UUID targetId,
            long expectedVersion,
            String newName,
            BigDecimal newAmount,
            UUID frozenEventId,
            Instant frozenNow
    ) implements Command {

        private static final String LOCK_SQL =
                "SELECT id, version FROM items WHERE id = ? FOR UPDATE";

        @Override
        public Event execute(TxContext tx) throws SQLException {
            Objects.requireNonNull(tx, "tx must not be null");

            try (PreparedStatement ps = tx.connection().prepareStatement(LOCK_SQL)) {
                ps.setBytes(1, ProjectionDao.uuidToBytes(targetId));
                try (ResultSet rs = ps.executeQuery()) {
                    assertFalse(rs.next(), "Empty fake ResultSet expected in unit test");
                }
            }

            ItemState before = tx.state().findItem(targetId).orElseThrow(
                    () -> new IllegalStateException("Missing item in state: " + targetId)
            );
            if (before.version() != expectedVersion) {
                throw new IllegalStateException(
                        "Version mismatch: expected " + expectedVersion + ", got " + before.version()
                );
            }

            ItemState after = new ItemState(
                    before.id(),
                    before.parentId(),
                    newName,
                    newAmount,
                    before.tags(),
                    before.attributes(),
                    before.version() + 1L,
                    frozenNow
            );
            return new ItemUpdated(frozenEventId, targetId, actorId, frozenNow, 1, before, after);
        }
    }

    private record DeterministicReplayableCommand(
            UUID commandId,
            String actorId,
            Event eventToEmit
    ) implements Command {

        private static final String LOCK_SQL =
                "SELECT id FROM items WHERE id = ? FOR UPDATE";

        @Override
        public Event execute(TxContext tx) throws SQLException {
            Objects.requireNonNull(tx, "tx must not be null");
            try (PreparedStatement ps = tx.connection().prepareStatement(LOCK_SQL)) {
                ps.setBytes(1, ProjectionDao.uuidToBytes(eventToEmit.targetId()));
                try (ResultSet ignored = ps.executeQuery()) {
                    // Locking read participates in caller's open transaction without committing or closing.
                }
            }
            return eventToEmit;
        }
    }

    private static final class TrackedConnection {

        private final Connection rawConnection;
        private final AtomicBoolean committed = new AtomicBoolean(false);
        private final AtomicBoolean rolledBack = new AtomicBoolean(false);
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicBoolean aborted = new AtomicBoolean(false);
        private final AtomicBoolean sessionMutated = new AtomicBoolean(false);
        private final AtomicBoolean warningsCleared = new AtomicBoolean(false);
        private final List<String> preparedSql = new ArrayList<>();
        private SQLException nextQueryFailure;

        private TrackedConnection() {
            this.rawConnection = (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> handleConnectionCall(proxy, method.getName(), args)
            );
        }

        static TrackedConnection open() {
            return new TrackedConnection();
        }

        Connection rawConnection() {
            return rawConnection;
        }

        boolean committed() {
            return committed.get();
        }

        boolean rolledBack() {
            return rolledBack.get();
        }

        boolean closed() {
            return closed.get();
        }

        boolean warningsCleared() {
            return warningsCleared.get();
        }

        List<String> preparedSql() {
            return List.copyOf(preparedSql);
        }

        void failNextQueryWith(SQLException failure) {
            this.nextQueryFailure = failure;
        }

        void assertUntouchedAndOpen() {
            assertFalse(committed.get(), "Underlying Connection must not be committed");
            assertFalse(rolledBack.get(), "Underlying Connection must not be rolled back");
            assertFalse(closed.get(), "Underlying Connection must not be closed");
            assertFalse(aborted.get(), "Underlying Connection must not be aborted");
            assertFalse(sessionMutated.get(), "Underlying Connection session settings must not be mutated");
        }

        private Object handleConnectionCall(Object proxy, String methodName, Object[] args) throws SQLException {
            return switch (methodName) {
                case "prepareStatement" -> {
                    String sql = (String) args[0];
                    preparedSql.add(sql);
                    yield createStatementProxy(PreparedStatement.class);
                }
                case "createStatement" -> createStatementProxy(Statement.class);
                case "prepareCall" -> createStatementProxy(CallableStatement.class);
                case "nativeSQL" -> (String) args[0];
                case "getAutoCommit", "isReadOnly" -> false;
                case "isClosed" -> closed.get();
                case "getTransactionIsolation" -> Connection.TRANSACTION_REPEATABLE_READ;
                case "getCatalog", "getSchema" -> "timetravel_db";
                case "getHoldability" -> ResultSet.HOLD_CURSORS_OVER_COMMIT;
                case "getNetworkTimeout" -> 10_000;
                case "isValid" -> !closed.get();
                case "getWarnings", "getMetaData", "getClientInfo",
                     "createClob", "createBlob", "createNClob", "createSQLXML",
                     "createArrayOf", "createStruct" -> {
                    if ("getClientInfo".equals(methodName) && (args == null || args.length == 0)) {
                        yield new Properties();
                    }
                    yield null;
                }
                case "clearWarnings" -> {
                    warningsCleared.set(true);
                    yield null;
                }
                case "getTypeMap" -> Map.of();
                case "commit" -> {
                    committed.set(true);
                    yield null;
                }
                case "rollback" -> {
                    rolledBack.set(true);
                    yield null;
                }
                case "close" -> {
                    closed.set(true);
                    yield null;
                }
                case "abort" -> {
                    aborted.set(true);
                    closed.set(true);
                    yield null;
                }
                case "setAutoCommit", "setReadOnly", "setTransactionIsolation",
                     "setCatalog", "setSchema", "setHoldability", "setNetworkTimeout",
                     "setTypeMap", "setClientInfo", "setSavepoint", "releaseSavepoint",
                     "beginRequest", "endRequest", "setShardingKey", "setShardingKeyIfValid" -> {
                    sessionMutated.set(true);
                    yield null;
                }
                case "toString" -> "TrackedRawConnection";
                case "hashCode" -> System.identityHashCode(proxy);
                case "equals" -> proxy == args[0];
                default -> throw new UnsupportedOperationException("Unexpected Connection call: " + methodName);
            };
        }

        private <S extends Statement> S createStatementProxy(Class<S> iface) {
            AtomicBoolean stmtClosed = new AtomicBoolean(false);
            Object stmt = Proxy.newProxyInstance(
                    iface.getClassLoader(),
                    new Class<?>[]{iface},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "setBytes", "setLong", "setInt", "setString", "setFetchSize" -> null;
                        case "executeQuery" -> {
                            if (nextQueryFailure != null) {
                                SQLException toThrow = nextQueryFailure;
                                nextQueryFailure = null;
                                throw toThrow;
                            }
                            yield createEmptyResultSet();
                        }
                        case "close" -> {
                            stmtClosed.set(true);
                            yield null;
                        }
                        case "isClosed" -> stmtClosed.get();
                        case "toString" -> "Tracked" + iface.getSimpleName();
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> throw new UnsupportedOperationException(
                                "Unexpected " + iface.getSimpleName() + " call: " + method.getName()
                        );
                    }
            );
            return iface.cast(stmt);
        }

        private static ResultSet createEmptyResultSet() {
            AtomicBoolean rsClosed = new AtomicBoolean(false);
            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(),
                    new Class<?>[]{ResultSet.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "next" -> false;
                        case "close" -> {
                            rsClosed.set(true);
                            yield null;
                        }
                        case "isClosed" -> rsClosed.get();
                        case "toString" -> "EmptyTrackedResultSet";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> throw new UnsupportedOperationException(
                                "Unexpected ResultSet call: " + method.getName()
                        );
                    }
            );
        }
    }
}
