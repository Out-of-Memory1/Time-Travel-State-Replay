package com.timetravel.replay.command;

import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.audit.AuditLogEntry;
import com.timetravel.replay.persistence.audit.EntryKind;
import com.timetravel.replay.persistence.audit.NewAuditLogEntry;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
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
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Offline JUnit 5 unit tests and jqwik property tests (1,000 tries each) for WBS 4.5
 * {@code command_id} idempotency wiring ({@link IdempotencyGuard}, {@link IdempotencyResult},
 * {@link DuplicateCommandException}) against {@link AuditLogDao}.
 */
class IdempotencyGuardTest {

    private static final Instant T0 = Instant.parse("2026-12-29T03:00:00.123456789Z");
    private static final Instant T0_MICROS = Instant.parse("2026-12-29T03:00:00.123456Z");
    private static final UUID CMD_A = UUID.fromString("01937f5e-1000-7000-8000-00000000000a");
    private static final UUID CMD_B = UUID.fromString("01937f5e-1000-7000-8000-00000000000b");

    @Test
    void resubmittingSameCommandIdReturnsOriginalLogIdAndWritesNothingNew() throws Exception {
        FakeDb db = new FakeDb();
        IdempotencyGuard guard = new IdempotencyGuard(new AuditLogDao(db.dataSource()));
        CountingCommand command = new CountingCommand(CMD_A, eventFor(1));
        AtomicInteger stepCalls = new AtomicInteger();
        IdempotencyGuard.PreAppendStep step = (tx, ev) -> stepCalls.incrementAndGet();

        TxContext tx = TxContext.of(db.connection(), EngineState.empty());
        IdempotencyResult first = guard.execute(tx, command, step);
        IdempotencyResult.Appended appended = assertInstanceOf(IdempotencyResult.Appended.class, first);
        assertEquals(1L, appended.logId());
        assertEquals(CMD_A, appended.commandId());
        assertEquals(command.event, appended.event());

        for (int i = 0; i < 3; i++) {
            IdempotencyResult again = guard.execute(TxContext.of(db.connection()), command, step);
            IdempotencyResult.Duplicate duplicate = assertInstanceOf(IdempotencyResult.Duplicate.class, again);
            assertEquals(1L, duplicate.logId());
            assertEquals(CMD_A, duplicate.commandId());
            assertEquals(command.event.eventId(), duplicate.original().event().eventId());
            assertEquals(EntryKind.DO, duplicate.original().entryKind());
        }

        // A different command id still appends normally.
        IdempotencyResult other = guard.execute(tx, new CountingCommand(CMD_B, eventFor(2)));
        assertEquals(2L, assertInstanceOf(IdempotencyResult.Appended.class, other).logId());

        assertEquals(1, command.calls.get(), "duplicate must not re-run command.execute(tx)");
        assertEquals(1, stepCalls.get(), "duplicate must not re-run pre-append work");
        assertEquals(2, db.insertAttempts);
        assertEquals(2, db.rows.size());
        db.assertLifecycleUntouched();
    }

    @Test
    void realCreateItemCommandResubmissionSkipsLockingReadsAndInsert() throws Exception {
        FakeDb db = new FakeDb();
        IdempotencyGuard guard = new IdempotencyGuard(new AuditLogDao(db.dataSource()));
        UUID itemId = UUID.fromString("01937f5e-0001-7000-8000-000000000001");
        UUID eventId = UUID.fromString("01937f5e-2000-7000-8000-000000000001");
        CreateItemCommand create = new CreateItemCommand(
                CMD_A, "alice", eventId, itemId, null, "Widget",
                new BigDecimal("10.50"), List.of("t"), Map.of("k", "v"), T0
        );

        IdempotencyResult first = guard.execute(TxContext.of(db.connection()), create);
        assertEquals(1L, assertInstanceOf(IdempotencyResult.Appended.class, first).logId());
        int lockingReadsAfterFirst = db.itemLockReads;
        assertEquals(1, lockingReadsAfterFirst);

        // Resubmit with state that now contains the item: without idempotency this would
        // fail "item already exists"; with it, the original log_id comes back untouched.
        ItemCreated created = (ItemCreated) assertInstanceOf(IdempotencyResult.Appended.class, first).event();
        EngineState after = new EngineState(Map.of(itemId, created.item()));
        IdempotencyResult second = guard.execute(TxContext.of(db.connection(), after), create);
        IdempotencyResult.Duplicate duplicate = assertInstanceOf(IdempotencyResult.Duplicate.class, second);
        assertEquals(1L, duplicate.logId());
        assertEquals(created, duplicate.original().event());
        assertEquals(T0_MICROS, duplicate.original().createdAt());
        assertEquals(lockingReadsAfterFirst, db.itemLockReads, "no SELECT ... FOR UPDATE on duplicate");
        assertEquals(1, db.insertAttempts);
        db.assertLifecycleUntouched();
    }

    @Test
    void appendIsIdempotentForUndoEntriesAndFindOriginalResolvesRows() throws Exception {
        FakeDb db = new FakeDb();
        IdempotencyGuard guard = new IdempotencyGuard(new AuditLogDao(db.dataSource()));
        TxContext tx = TxContext.of(db.connection());
        Event doEvent = eventFor(1);

        long doLogId = guard.append(tx, NewAuditLogEntry.ofDo(CMD_A, doEvent)).logId();
        NewAuditLogEntry undo = NewAuditLogEntry.ofUndo(CMD_B, doLogId, doEvent.inverse());
        IdempotencyResult firstUndo = guard.append(tx, undo);
        IdempotencyResult secondUndo = guard.append(tx, undo);

        assertInstanceOf(IdempotencyResult.Appended.class, firstUndo);
        IdempotencyResult.Duplicate dup = assertInstanceOf(IdempotencyResult.Duplicate.class, secondUndo);
        assertEquals(firstUndo.logId(), dup.logId());
        assertEquals(EntryKind.UNDO, dup.original().entryKind());
        assertEquals(Long.valueOf(doLogId), dup.original().refLogId());
        assertEquals(2, db.insertAttempts);

        assertEquals(doLogId, guard.findOriginal(tx, CMD_A).orElseThrow().logId());
        assertTrue(guard.findOriginal(tx, UUID.fromString("01937f5e-1000-7000-8000-0000000000ff")).isEmpty());
        db.assertLifecycleUntouched();
    }

    @Test
    void lostRaceIsResolvedByUniqueConstraintWithoutWritingASecondRow() throws Exception {
        FakeDb db = new FakeDb();
        IdempotencyGuard guard = new IdempotencyGuard(new AuditLogDao(db.dataSource()));
        // A "concurrent" writer already committed CMD_A with a different event.
        guard.append(TxContext.of(db.connection()), NewAuditLogEntry.ofDo(CMD_A, eventFor(1)));

        // 1) No pre-append work ran: the race resolves to Duplicate.
        db.hideNextCommandIdRowLookup = true;
        CountingCommand racer = new CountingCommand(CMD_A, eventFor(2));
        IdempotencyResult result = guard.execute(TxContext.of(db.connection()), racer);
        IdempotencyResult.Duplicate duplicate = assertInstanceOf(IdempotencyResult.Duplicate.class, result);
        assertEquals(1L, duplicate.logId());
        assertEquals(1, racer.calls.get());
        assertEquals(1, db.rows.size(), "UNIQUE constraint must prevent a second row");

        // 2) Pre-append work ran: caller is told to roll back.
        db.hideNextCommandIdRowLookup = true;
        AtomicInteger stepCalls = new AtomicInteger();
        DuplicateCommandException ex = assertThrows(DuplicateCommandException.class, () ->
                guard.execute(TxContext.of(db.connection()), racer, (tx, ev) -> stepCalls.incrementAndGet()));
        assertEquals(CMD_A, ex.commandId());
        assertEquals(1L, ex.originalLogId());
        assertEquals(1, stepCalls.get());
        assertEquals(1, db.rows.size());
        assertEquals(3, db.insertAttempts);
        db.assertLifecycleUntouched();
    }

    @Test
    void guardAndStepsNeverControlTheCallerOwnedConnection() throws Exception {
        FakeDb db = new FakeDb();
        IdempotencyGuard guard = new IdempotencyGuard(new AuditLogDao(db.dataSource()));
        Connection raw = db.connection();

        // Pre-append steps receive the guarded TxContext: lifecycle calls are rejected.
        List<IdempotencyGuard.PreAppendStep> abusive = List.of(
                (tx, ev) -> tx.connection().commit(),
                (tx, ev) -> tx.connection().rollback(),
                (tx, ev) -> tx.connection().close(),
                (tx, ev) -> tx.connection().setAutoCommit(true),
                (tx, ev) -> tx.connection().setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE)
        );
        int i = 0;
        for (IdempotencyGuard.PreAppendStep step : abusive) {
            UUID cmd = new UUID(0x01937f5e10007000L, 0x8000000000000100L + i++);
            assertThrows(UnsupportedOperationException.class,
                    () -> guard.execute(TxContext.of(raw), new CountingCommand(cmd, eventFor(10)), step));
        }
        assertEquals(0, db.insertAttempts, "failed step must abort before INSERT");

        // Non-integrity SQLException propagates untouched; rollback stays with the caller.
        SQLException transport = new SQLException("Communications link failure", "08S01", 0);
        db.nextInsertFailure = transport;
        SQLException thrown = assertThrows(SQLException.class,
                () -> guard.execute(TxContext.of(raw), new CountingCommand(CMD_A, eventFor(11))));
        assertSame(transport, thrown);
        assertTrue(db.rows.isEmpty());

        // Commands that emit null and null arguments fail fast before any write.
        Command nullEmitter = new CountingCommand(CMD_B, null);
        assertThrows(NullPointerException.class, () -> guard.execute(TxContext.of(raw), nullEmitter));
        assertThrows(NullPointerException.class, () -> guard.execute(null, nullEmitter));
        assertThrows(NullPointerException.class, () -> guard.execute(TxContext.of(raw), null));
        assertThrows(NullPointerException.class, () -> guard.execute(TxContext.of(raw), nullEmitter, null));
        assertThrows(NullPointerException.class, () -> guard.append(TxContext.of(raw), null));
        assertThrows(NullPointerException.class, () -> new IdempotencyGuard(null));

        assertFalse(raw.isClosed());
        db.assertLifecycleUntouched();
    }

    @Test
    void resultAndErrorTypesValidateInputsAndDeclareNoGetOrIsMethods() throws Exception {
        Event event = eventFor(1);
        assertThrows(IllegalArgumentException.class, () -> new IdempotencyResult.Appended(CMD_A, 0L, event));
        assertThrows(NullPointerException.class, () -> new IdempotencyResult.Appended(null, 1L, event));
        assertThrows(NullPointerException.class, () -> new IdempotencyResult.Appended(CMD_A, 1L, null));
        assertThrows(NullPointerException.class, () -> IdempotencyResult.Duplicate.of(null));

        FakeDb db = new FakeDb();
        IdempotencyGuard guard = new IdempotencyGuard(new AuditLogDao(db.dataSource()));
        guard.append(TxContext.of(db.connection()), NewAuditLogEntry.ofDo(CMD_A, event));
        AuditLogEntry original = guard.findOriginal(TxContext.of(db.connection()), CMD_A).orElseThrow();
        assertThrows(IllegalArgumentException.class, () -> new IdempotencyResult.Duplicate(CMD_A, 2L, original));
        assertThrows(IllegalArgumentException.class, () -> new IdempotencyResult.Duplicate(CMD_B, 1L, original));
        assertEquals(new IdempotencyResult.Duplicate(CMD_A, 1L, original), IdempotencyResult.Duplicate.of(original));

        assertThrows(IllegalArgumentException.class, () -> new DuplicateCommandException(CMD_A, 0L, "m"));
        assertThrows(NullPointerException.class, () -> new DuplicateCommandException(null, 1L, "m"));
        assertThrows(NullPointerException.class, () -> new DuplicateCommandException(CMD_A, 1L, null));
        assertInstanceOf(IllegalStateException.class, new DuplicateCommandException(CMD_A, 1L, "m"));

        for (Class<?> type : List.of(IdempotencyGuard.class, IdempotencyGuard.PreAppendStep.class,
                IdempotencyResult.class, IdempotencyResult.Appended.class,
                IdempotencyResult.Duplicate.class, DuplicateCommandException.class)) {
            for (Method m : type.getDeclaredMethods()) {
                if (Modifier.isPublic(m.getModifiers())) {
                    assertFalse(m.getName().startsWith("get") || m.getName().startsWith("is"),
                            type.getSimpleName() + " declares forbidden accessor " + m.getName());
                }
            }
        }
        assertTrue(IdempotencyResult.class.isSealed());
        assertTrue(Modifier.isFinal(IdempotencyGuard.class.getModifiers()));
        assertTrue(Modifier.isFinal(DuplicateCommandException.class.getModifiers()));
    }

    // ------------------------------------------------------------------ properties

    @Property(tries = 1000)
    void anySubmissionSequenceLogsEachCommandIdExactlyOnce(@ForAll("submissions") List<Integer> submissions)
            throws Exception {
        FakeDb db = new FakeDb();
        IdempotencyGuard guard = new IdempotencyGuard(new AuditLogDao(db.dataSource()));
        Map<Integer, Long> firstLogId = new HashMap<>();
        Map<Integer, CountingCommand> commands = new HashMap<>();
        Set<Integer> distinct = new LinkedHashSet<>();

        for (int key : submissions) {
            CountingCommand cmd = commands.computeIfAbsent(key, k -> new CountingCommand(commandIdFor(k), eventFor(k)));
            IdempotencyResult result = guard.execute(TxContext.of(db.connection()), cmd);
            assertEquals(cmd.commandId(), result.commandId());
            if (distinct.add(key)) {
                IdempotencyResult.Appended a = assertInstanceOf(IdempotencyResult.Appended.class, result);
                assertEquals(distinct.size(), a.logId(), "fresh command ids get strictly increasing log_ids");
                firstLogId.put(key, a.logId());
            } else {
                IdempotencyResult.Duplicate d = assertInstanceOf(IdempotencyResult.Duplicate.class, result);
                assertEquals(firstLogId.get(key), d.logId());
            }
        }

        assertEquals(distinct.size(), db.rows.size());
        assertEquals(distinct.size(), db.insertAttempts);
        commands.values().forEach(c -> assertEquals(1, c.calls.get()));
        db.assertLifecycleUntouched();
    }

    @Property(tries = 1000)
    void repeatedResubmissionIsANoOpRegardlessOfPayload(
            @ForAll @IntRange(min = 1, max = 25) int resubmissions,
            @ForAll @IntRange(min = 0, max = 10_000) int seed
    ) throws Exception {
        FakeDb db = new FakeDb();
        IdempotencyGuard guard = new IdempotencyGuard(new AuditLogDao(db.dataSource()));
        UUID commandId = commandIdFor(seed);
        long original = guard.execute(TxContext.of(db.connection()), new CountingCommand(commandId, eventFor(seed)))
                .logId();
        int rowsBefore = db.rows.size();

        for (int i = 1; i <= resubmissions; i++) {
            // Same key, different payload: the key alone decides, and nothing is executed.
            CountingCommand variant = new CountingCommand(commandId, eventFor(seed + i));
            IdempotencyResult r = i % 2 == 0
                    ? guard.execute(TxContext.of(db.connection()), variant, (tx, ev) -> {
                        throw new AssertionError("pre-append step must not run for duplicates");
                    })
                    : guard.append(TxContext.of(db.connection()), NewAuditLogEntry.ofDo(commandId, eventFor(seed + i)));
            assertEquals(original, assertInstanceOf(IdempotencyResult.Duplicate.class, r).logId());
            assertEquals(0, variant.calls.get());
        }
        assertEquals(rowsBefore, db.rows.size());
        assertEquals(1, db.insertAttempts);
        db.assertLifecycleUntouched();
    }

    @Provide
    Arbitrary<List<Integer>> submissions() {
        return Arbitraries.integers().between(0, 7).list().ofMinSize(1).ofMaxSize(30);
    }

    // ------------------------------------------------------------------ fixtures

    private static UUID commandIdFor(int key) {
        return new UUID(0x01937f5e10007000L, 0x8000000000000000L | (key & 0xFFFFFFFFL));
    }

    private static ItemCreated eventFor(int key) {
        UUID itemId = new UUID(0x01937f5e00017000L, 0x8000000000000000L | (key & 0xFFFFFFFFL));
        UUID eventId = new UUID(0x01937f5e20007000L, 0x8000000000000000L | (key & 0xFFFFFFFFL));
        ItemState item = new ItemState(itemId, null, "Item-" + key, new BigDecimal("1.50"),
                List.of("a"), Map.of("k", "v"), 0L, T0);
        return new ItemCreated(eventId, itemId, "alice", T0, 1, item);
    }

    private static final class CountingCommand implements Command {
        private final UUID commandId;
        private final ItemCreated event;
        private final AtomicInteger calls = new AtomicInteger();

        private CountingCommand(UUID commandId, ItemCreated event) {
            this.commandId = commandId;
            this.event = event;
        }

        @Override
        public UUID commandId() {
            return commandId;
        }

        @Override
        public String actorId() {
            return "alice";
        }

        @Override
        public Event execute(TxContext tx) {
            Objects.requireNonNull(tx, "tx must not be null");
            calls.incrementAndGet();
            return event;
        }
    }

    private record Row(long logId, byte[] commandId, String entryKind, Long refLogId, String eventType,
                       int payloadVersion, byte[] targetId, String actorId, String payload,
                       Instant createdAt, byte[] prevHash, byte[] rowHash) {
    }

    /**
     * Pure-Java JDBC fake simulating MySQL 8 {@code audit_log} ({@code command_id UNIQUE},
     * {@code ER_DUP_ENTRY 1062}) and an empty {@code items} projection, recording every
     * transaction/lifecycle call that reaches the raw connection.
     */
    private static final class FakeDb {
        private final TreeMap<Long, Row> rows = new TreeMap<>();
        private final Map<ByteBuffer, Long> byCommandId = new HashMap<>();
        private final List<String> lifecycleCalls = new ArrayList<>();
        private long nextId = 1L;
        private int insertAttempts;
        private int itemLockReads;
        private boolean hideNextCommandIdRowLookup;
        private SQLException nextInsertFailure;
        private Connection connection;

        DataSource dataSource() {
            return proxy(DataSource.class, (m, a) -> {
                throw new UnsupportedOperationException("pooled access not expected: " + m.getName());
            });
        }

        Connection connection() {
            if (connection == null) {
                connection = proxy(Connection.class, (m, a) -> switch (m.getName()) {
                    case "prepareStatement" -> statement((String) a[0]);
                    case "isClosed" -> lifecycleCalls.contains("close");
                    case "commit", "rollback", "close", "abort", "setAutoCommit",
                         "setTransactionIsolation", "setReadOnly", "setSavepoint", "releaseSavepoint" -> {
                        lifecycleCalls.add(m.getName());
                        yield null;
                    }
                    default -> throw new UnsupportedOperationException("Connection." + m.getName());
                });
            }
            return connection;
        }

        void assertLifecycleUntouched() {
            assertEquals(List.of(), lifecycleCalls, "guard must never touch transaction/connection lifecycle");
        }

        private PreparedStatement statement(String sql) {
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
                    insertAttempts++;
                    if (nextInsertFailure != null) {
                        SQLException f = nextInsertFailure;
                        nextInsertFailure = null;
                        throw f;
                    }
                    assertTrue(sql.startsWith("INSERT INTO audit_log"), sql);
                    ByteBuffer key = ByteBuffer.wrap((byte[]) params.get(1));
                    if (byCommandId.containsKey(key)) {
                        throw new SQLIntegrityConstraintViolationException(
                                "Duplicate entry for key 'audit_log.command_id'", "23000", 1062);
                    }
                    long id = nextId++;
                    rows.put(id, new Row(id, (byte[]) params.get(1), (String) params.get(2),
                            (Long) params.get(3), (String) params.get(4), (Integer) params.get(5),
                            (byte[]) params.get(6), (String) params.get(7), (String) params.get(8),
                            (Instant) params.get(9), (byte[]) params.get(10), (byte[]) params.get(11)));
                    byCommandId.put(key, id);
                    generated[0] = id;
                    yield 1;
                }
                case "getGeneratedKeys" -> longResult(generated[0]);
                case "executeQuery" -> query(sql, params);
                case "close" -> null;
                default -> throw new UnsupportedOperationException("PreparedStatement." + m.getName());
            });
        }

        private ResultSet query(String sql, Map<Integer, Object> params) {
            if (sql.startsWith("SELECT id, name, payload, version, updated_at FROM items")) {
                itemLockReads++;
                return rowResult(List.of());
            }
            if (sql.startsWith("SELECT log_id FROM audit_log WHERE command_id = ?")) {
                Long id = byCommandId.get(ByteBuffer.wrap((byte[]) params.get(1)));
                return longResult(id == null ? -1L : id);
            }
            if (sql.contains("FROM audit_log WHERE command_id = ?")) {
                if (hideNextCommandIdRowLookup) {
                    hideNextCommandIdRowLookup = false; // simulate a concurrent commit after our read view
                    return rowResult(List.of());
                }
                Long id = byCommandId.get(ByteBuffer.wrap((byte[]) params.get(1)));
                return rowResult(id == null ? List.of() : List.of(rows.get(id)));
            }
            if (sql.contains("FROM audit_log WHERE log_id = ?")) {
                Row row = rows.get((Long) params.get(1));
                return rowResult(row == null ? List.of() : List.of(row));
            }
            throw new UnsupportedOperationException("Unexpected SQL: " + sql);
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

        private static ResultSet rowResult(List<Row> result) {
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
                Row r = result.get(idx[0]);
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
                    default -> throw new SQLException("Unexpected column " + col);
                };
                wasNull[0] = value == null;
                if (value == null && "getLong".equals(m.getName())) {
                    return 0L;
                }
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
