package com.timetravel.replay.command;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.EventTypeRegistry;
import com.timetravel.replay.domain.events.EventUpcasterChain;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.reducer.StateReducer;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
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

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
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
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Offline JUnit 5 unit tests and jqwik property tests (1,000 tries each) for
 * WBS 4.3 concrete commands ({@link CreateItemCommand}, {@link UpdateItemCommand},
 * and {@link DeleteItemCommand}).
 */
class ConcreteCommandsTest {

    private static final ObjectMapper MAPPER = CanonicalObjectMapper.get();
    private static final EventTypeRegistry REGISTRY = EventTypeRegistry.defaultRegistry();
    private static final EventUpcasterChain UPCASTER_CHAIN = EventUpcasterChain.defaultChain();

    private static final UUID CMD_1 = UUID.fromString("01937f5e-1000-7000-8000-000000000001");
    private static final UUID CMD_2 = UUID.fromString("01937f5e-1000-7000-8000-000000000002");
    private static final UUID CMD_3 = UUID.fromString("01937f5e-1000-7000-8000-000000000003");
    private static final UUID EVENT_1 = UUID.fromString("01937f5e-2000-7000-8000-000000000001");
    private static final UUID EVENT_2 = UUID.fromString("01937f5e-2000-7000-8000-000000000002");
    private static final UUID EVENT_3 = UUID.fromString("01937f5e-2000-7000-8000-000000000003");
    private static final UUID ITEM_LOW = UUID.fromString("01937f5e-0001-7000-8000-000000000001");
    private static final UUID ITEM_MID = UUID.fromString("01937f5e-0002-7000-8000-000000000002");
    private static final UUID ITEM_HIGH = UUID.fromString("01937f5e-0003-7000-8000-000000000003");

    private static final Instant T0_NANOS = Instant.parse("2026-12-29T02:15:30.123456789Z");
    private static final Instant T0_MICROS = Instant.parse("2026-12-29T02:15:30.123456Z");
    private static final Instant T1_NANOS = Instant.parse("2026-12-29T02:20:45.987654321Z");
    private static final Instant T1_MICROS = Instant.parse("2026-12-29T02:20:45.987654Z");

    @Test
    void createItemCommandFreezesInputsValidatesBoundsAndEmitsDeterministicItemCreated() throws Exception {
        MutableClock clock = new MutableClock(T0_NANOS, ZoneId.of("Asia/Shanghai"));
        CommandFreezer freezer = CommandFreezer.fromSeed(clock, 20261229L);

        List<String> callerTags = new ArrayList<>(List.of("alpha", "tier-1"));
        Map<String, String> callerAttrs = new LinkedHashMap<>();
        callerAttrs.put("zeta", "3");
        callerAttrs.put("alpha", "1");
        callerAttrs.put("mid", "2");
        TamperableBigDecimal callerAmount = new TamperableBigDecimal("149.9500");

        CreateItemCommand captured = CreateItemCommand.capture(
                freezer,
                "alice",
                null,
                "PrimaryWidget",
                callerAmount,
                callerTags,
                callerAttrs
        );

        // Mutate all caller inputs and advance clock by 3 hours before execute(tx).
        callerTags.add("tampered");
        callerAttrs.put("alpha", "hacked");
        callerAttrs.put("injected", "999");
        callerAmount.tamper("0.0001");
        clock.advanceSeconds(10_800L);

        assertTrue(UuidV7Generator.matchesV7Layout(captured.commandId()));
        assertTrue(UuidV7Generator.matchesV7Layout(captured.itemId()));
        assertTrue(UuidV7Generator.matchesV7Layout(captured.eventId()));
        assertTrue(UuidV7Generator.compareUnsigned(captured.commandId(), captured.itemId()) < 0);
        assertTrue(UuidV7Generator.compareUnsigned(captured.itemId(), captured.eventId()) < 0);
        assertSame(BigDecimal.class, captured.amount().getClass());
        assertEquals(new BigDecimal("149.9500"), captured.amount());
        assertEquals(List.of("alpha", "tier-1"), captured.tags());
        assertEquals(List.of("alpha", "mid", "zeta"), new ArrayList<>(captured.attributes().keySet()));
        assertEquals(T0_MICROS, captured.occurredAt());
        assertEquals(CreateItemCommand.DEFAULT_PAYLOAD_VERSION, captured.payloadVersion());
        assertThrows(UnsupportedOperationException.class, () -> captured.tags().add("x"));
        assertThrows(UnsupportedOperationException.class, () -> captured.attributes().put("x", "y"));

        // Execute twice against the same TxContext -> deterministic identical ItemCreated event.
        InMemoryItemsDb db = new InMemoryItemsDb();
        InMemoryItemsDb.Session session = db.openSession();
        TxContext tx = TxContext.of(session.connection(), EngineState.empty());

        ItemCreated first = captured.execute(tx);
        clock.advanceSeconds(3_600L);
        ItemCreated second = captured.execute(tx);

        assertEquals(first, second);
        assertEquals(MAPPER.writeValueAsString(first), MAPPER.writeValueAsString(second));
        assertEquals(captured.eventId(), first.eventId());
        assertEquals(captured.itemId(), first.targetId());
        assertEquals("alice", first.actorId());
        assertEquals(T0_MICROS, first.occurredAt());
        assertEquals(0L, first.item().version());
        assertEquals(T0_MICROS, first.item().updatedAt());
        assertEquals(List.of(captured.itemId(), captured.itemId()), session.lockedIdsOrder());
        session.assertOpenAndUncommitted();
        assertEquals(EngineState.empty(), tx.state());

        // Verify ascending BINARY(16) FOR UPDATE lock order when parentId != null regardless of ID order.
        ItemState highParent = sampleItem(ITEM_HIGH, null, "HighParent", "10.0000", 0L, T0_MICROS);
        EngineState withHighParent = new EngineState(Map.of(ITEM_HIGH, highParent));
        CreateItemCommand childWithLowerId = new CreateItemCommand(
                CMD_1,
                "alice",
                EVENT_1,
                ITEM_LOW,
                ITEM_HIGH,
                "LowChild",
                new BigDecimal("5.0000"),
                List.of(),
                Map.of(),
                T0_NANOS
        );
        session.clearLockedIdsOrder();
        ItemCreated lowChildCreated = childWithLowerId.execute(TxContext.of(session.connection(), withHighParent));
        assertEquals(ITEM_HIGH, lowChildCreated.item().parentId());
        assertEquals(
                List.of(ITEM_LOW, ITEM_HIGH),
                session.lockedIdsOrder(),
                "itemId < parentId must lock itemId then parentId"
        );

        ItemState lowParent = sampleItem(ITEM_LOW, null, "LowParent", "10.0000", 0L, T0_MICROS);
        EngineState withLowParent = new EngineState(Map.of(ITEM_LOW, lowParent));
        CreateItemCommand childWithHigherId = new CreateItemCommand(
                CMD_2,
                "alice",
                EVENT_2,
                ITEM_HIGH,
                ITEM_LOW,
                "HighChild",
                new BigDecimal("5.0000"),
                List.of(),
                Map.of(),
                T0_NANOS
        );
        session.clearLockedIdsOrder();
        childWithHigherId.execute(TxContext.of(session.connection(), withLowParent));
        assertEquals(
                List.of(ITEM_LOW, ITEM_HIGH),
                session.lockedIdsOrder(),
                "parentId < itemId must still lock in ascending unsigned BINARY(16) order"
        );

        // Precondition failures: duplicate itemId (in state or DB) and missing parentId.
        assertThrows(
                IllegalStateException.class,
                () -> childWithHigherId.execute(TxContext.of(session.connection(), new EngineState(Map.of(
                        ITEM_LOW, lowParent,
                        ITEM_HIGH, highParent
                ))))
        );
        new ProjectionDao().apply(session.connection(), new ItemCreated(EVENT_3, ITEM_MID, "alice", T0_MICROS, 1,
                sampleItem(ITEM_MID, null, "ProjectedOnly", "1.0000", 0L, T0_MICROS)));
        CreateItemCommand duplicateInDbOnly = CreateItemCommand.capture(freezer, CMD_3, "alice", "Dup", BigDecimal.ONE);
        CreateItemCommand explicitDupInDb = new CreateItemCommand(
                duplicateInDbOnly.commandId(),
                "alice",
                EVENT_3,
                ITEM_MID,
                null,
                "DupInDb",
                BigDecimal.ONE,
                List.of(),
                Map.of(),
                T0_MICROS
        );
        assertThrows(
                IllegalStateException.class,
                () -> explicitDupInDb.execute(TxContext.of(session.connection(), EngineState.empty()))
        );
        CreateItemCommand missingParentCmd = new CreateItemCommand(
                CMD_3,
                "alice",
                EVENT_3,
                ITEM_LOW,
                UUID.fromString("01937f5e-9999-7000-8000-000000000099"),
                "OrphanChild",
                BigDecimal.ONE,
                List.of(),
                Map.of(),
                T0_MICROS
        );
        assertThrows(
                IllegalStateException.class,
                () -> missingParentCmd.execute(TxContext.of(session.connection(), EngineState.empty()))
        );

        // Bounds & null validation via CommandFreezer / UuidV7Generator rules.
        UUID v4 = UUID.randomUUID();
        assertThrows(NullPointerException.class, () -> CreateItemCommand.capture(null, "alice", "N", BigDecimal.ONE));
        assertThrows(NullPointerException.class, () -> new CreateItemCommand(
                null, "alice", EVENT_1, ITEM_LOW, null, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "   ", EVENT_1, ITEM_LOW, null, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "a".repeat(65), EVENT_1, ITEM_LOW, null, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "alice", v4, ITEM_LOW, null, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "alice", EVENT_1, v4, null, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "alice", EVENT_1, ITEM_LOW, ITEM_LOW, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "alice", EVENT_1, ITEM_LOW, null, "", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "alice", EVENT_1, ITEM_LOW, null, "N".repeat(256), BigDecimal.ONE, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(NullPointerException.class, () -> new CreateItemCommand(
                CMD_1, "alice", EVENT_1, ITEM_LOW, null, "N", null, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(NullPointerException.class, () -> new CreateItemCommand(
                CMD_1, "alice", EVENT_1, ITEM_LOW, null, "N", BigDecimal.ONE, Arrays.asList("ok", null), Map.of(), T0_MICROS
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "alice", EVENT_1, ITEM_LOW, null, "N", BigDecimal.ONE, List.of(), Map.of(),
                Instant.parse("0999-12-31T23:59:59Z")
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "alice", EVENT_1, ITEM_LOW, null, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS, 0
        ));
        assertThrows(IllegalArgumentException.class, () -> new CreateItemCommand(
                CMD_1, "alice", EVENT_1, ITEM_LOW, null, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS,
                Short.MAX_VALUE + 1
        ));
    }

    @Test
    void updateItemCommandCapturesLiveLockedPreImageValidatesOptimisticVersionAndSupportsReparenting()
            throws Exception {
        MutableClock clock = new MutableClock(T1_NANOS, ZoneId.of("America/New_York"));
        CommandFreezer freezer = CommandFreezer.fromSeed(clock, 777L);
        InMemoryItemsDb db = new InMemoryItemsDb();
        ProjectionDao projectionDao = new ProjectionDao();
        InMemoryItemsDb.Session session = db.openSession();

        ItemState parentItem = sampleItem(ITEM_LOW, null, "ParentFolder", "0.0000", 0L, T0_MICROS);
        ItemState targetAtCreationTime = sampleItem(ITEM_HIGH, ITEM_LOW, "DraftName", "10.0000", 0L, T0_MICROS);
        ItemState targetInsideTransaction = new ItemState(
                ITEM_HIGH,
                ITEM_LOW,
                "CommittedBeforeLock",
                new BigDecimal("25.5000"),
                List.of("live"),
                Map.of("stage", "in-tx"),
                1L,
                T0_MICROS.plusSeconds(10)
        );

        projectionDao.apply(session.connection(), new ItemCreated(EVENT_1, ITEM_LOW, "alice", T0_MICROS, 1, parentItem));
        projectionDao.apply(
                session.connection(),
                new ItemCreated(EVENT_2, ITEM_HIGH, "alice", T0_MICROS, 1, targetAtCreationTime)
        );

        // Construct unpinned update command BEFORE row advances to v1 inside the open transaction.
        List<String> mutableTags = new ArrayList<>(List.of("published", "v2"));
        Map<String, String> mutableAttrs = new HashMap<>(Map.of("zKey", "zVal", "aKey", "aVal"));
        TamperableBigDecimal mutableAmount = new TamperableBigDecimal("99.9900");
        UpdateItemCommand unpinnedUpdate = UpdateItemCommand.capture(
                freezer,
                "bob",
                ITEM_HIGH,
                null,
                "FinalName",
                mutableAmount,
                mutableTags,
                mutableAttrs
        );
        mutableTags.clear();
        mutableAttrs.clear();
        mutableAmount.tamper("1.0000");

        // Advance DB row from v0 -> v1 inside transaction while TxContext.state() still holds stale v0!
        projectionDao.apply(
                session.connection(),
                new ItemUpdated(
                        EVENT_3,
                        ITEM_HIGH,
                        "concurrent-tx",
                        T0_MICROS.plusSeconds(10),
                        1,
                        targetAtCreationTime,
                        targetInsideTransaction
                )
        );

        EngineState staleMemoryState = new EngineState(Map.of(
                ITEM_LOW, parentItem,
                ITEM_HIGH, targetAtCreationTime
        ));
        TxContext txWithStaleMemory = TxContext.of(session.connection(), staleMemoryState);

        // WBS 4.1 / 4.3: pre-image MUST match the locked row as it stands inside the transaction (v1), not v0!
        ItemUpdated updated = unpinnedUpdate.execute(txWithStaleMemory);
        assertEquals(targetInsideTransaction, updated.before());
        assertEquals(1L, updated.before().version());
        assertEquals(2L, updated.after().version());
        assertEquals(ITEM_LOW, updated.after().parentId(), "retainParent must preserve live parentId");
        assertEquals("FinalName", updated.after().name());
        assertEquals(new BigDecimal("99.9900"), updated.after().amount());
        assertEquals(List.of("published", "v2"), updated.after().tags());
        assertEquals(List.of("aKey", "zKey"), new ArrayList<>(updated.after().attributes().keySet()));
        assertEquals(T1_MICROS, updated.after().updatedAt());
        assertEquals(T1_MICROS, updated.occurredAt());

        // Stale expectedVersion (expecting 0 when locked row is 1) fails loudly.
        UpdateItemCommand stalePinned = UpdateItemCommand.capture(
                freezer,
                CMD_1,
                "bob",
                ITEM_HIGH,
                0L,
                "StaleWrite",
                BigDecimal.TEN,
                List.of(),
                Map.of()
        );
        assertThrows(IllegalStateException.class, () -> stalePinned.execute(txWithStaleMemory));

        // Reparenting & cycle detection: Root (ITEM_LOW) -> Child (ITEM_MID) -> GrandChild (ITEM_HIGH).
        ItemState root = sampleItem(ITEM_LOW, null, "Root", "1.0000", 0L, T0_MICROS);
        ItemState child = sampleItem(ITEM_MID, ITEM_LOW, "Child", "2.0000", 0L, T0_MICROS);
        ItemState grandChild = sampleItem(ITEM_HIGH, ITEM_MID, "GrandChild", "3.0000", 0L, T0_MICROS);
        EngineState chainState = new EngineState(Map.of(
                ITEM_LOW, root,
                ITEM_MID, child,
                ITEM_HIGH, grandChild
        ));

        InMemoryItemsDb emptyProjectionDb = new InMemoryItemsDb();
        InMemoryItemsDb.Session stubSession = emptyProjectionDb.openSession();
        TxContext chainTx = TxContext.of(stubSession.connection(), chainState);

        // Attempting to reparent Root under Child or GrandChild must reject cycle!
        UpdateItemCommand cyclicReparent = UpdateItemCommand.captureWithParent(
                freezer,
                CMD_2,
                "bob",
                ITEM_LOW,
                0L,
                ITEM_HIGH,
                "CyclicRoot",
                BigDecimal.ONE,
                List.of(),
                Map.of()
        );
        assertThrows(IllegalStateException.class, () -> cyclicReparent.execute(chainTx));

        // Reparenting GrandChild directly under Root locks {ITEM_LOW, ITEM_HIGH} in ascending PK order and succeeds.
        stubSession.clearLockedIdsOrder();
        UpdateItemCommand validReparent = UpdateItemCommand.captureWithParent(
                freezer,
                CMD_3,
                "bob",
                ITEM_HIGH,
                0L,
                ITEM_LOW,
                "PromotedChild",
                new BigDecimal("3.5000"),
                List.of(),
                Map.of()
        );
        ItemUpdated reparented = validReparent.execute(chainTx);
        assertEquals(ITEM_MID, reparented.before().parentId());
        assertEquals(ITEM_LOW, reparented.after().parentId());
        assertEquals(List.of(ITEM_LOW, ITEM_HIGH), stubSession.lockedIdsOrder());

        // Promoting Child to root (retainParent == false, parentId == null) sets parentId to null.
        UpdateItemCommand promoteToRoot = UpdateItemCommand.captureWithParent(
                freezer,
                "bob",
                ITEM_MID,
                0L,
                null,
                "NowRoot",
                new BigDecimal("2.5000"),
                List.of(),
                Map.of()
        );
        ItemUpdated promoted = promoteToRoot.execute(chainTx);
        assertNull(promoted.after().parentId());

        // Missing target and missing new parent fail with IllegalStateException.
        UUID missingId = UUID.fromString("01937f5e-dead-7000-8000-000000000404");
        UpdateItemCommand updateMissing = UpdateItemCommand.capture(
                freezer, "bob", missingId, null, "Ghost", BigDecimal.ONE, List.of(), Map.of()
        );
        assertThrows(IllegalStateException.class, () -> updateMissing.execute(chainTx));

        UpdateItemCommand reparentToMissing = UpdateItemCommand.captureWithParent(
                freezer, "bob", ITEM_HIGH, 0L, missingId, "BadParent", BigDecimal.ONE, List.of(), Map.of()
        );
        assertThrows(IllegalStateException.class, () -> reparentToMissing.execute(chainTx));

        // Constructor / factory validation checks.
        assertThrows(IllegalArgumentException.class, () -> new UpdateItemCommand(
                CMD_1, "bob", EVENT_1, ITEM_LOW, -1L, true, null, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS, 1
        ));
        assertThrows(IllegalArgumentException.class, () -> new UpdateItemCommand(
                CMD_1, "bob", EVENT_1, ITEM_LOW, 0L, true, ITEM_MID, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS, 1
        ));
        assertThrows(IllegalArgumentException.class, () -> new UpdateItemCommand(
                CMD_1, "bob", EVENT_1, ITEM_LOW, 0L, ITEM_LOW, "N", BigDecimal.ONE, List.of(), Map.of(), T0_MICROS
        ));
        assertThrows(IllegalArgumentException.class, () -> UpdateItemCommand.captureWithParent(
                freezer, CMD_1, "bob", ITEM_LOW, 0L, ITEM_LOW, "N", BigDecimal.ONE, List.of(), Map.of()
        ));

        session.assertOpenAndUncommitted();
        stubSession.assertOpenAndUncommitted();
    }

    @Test
    void deleteItemCommandCapturesFullParentFirstSubtreeInDeterministicLockOrder() throws Exception {
        UUID extParentId = UUID.fromString("01937f5e-0090-7000-8000-000000000090");
        UUID extSiblingId = UUID.fromString("01937f5e-0080-7000-8000-000000000080");
        UUID rootId = UUID.fromString("01937f5e-0050-7000-8000-000000000050");
        UUID childHighId = UUID.fromString("01937f5e-0070-7000-8000-000000000070");
        UUID childLowId = UUID.fromString("01937f5e-0020-7000-8000-000000000020");
        UUID grandChildHighId = UUID.fromString("01937f5e-0060-7000-8000-000000000060");
        UUID grandChildLowId = UUID.fromString("01937f5e-0010-7000-8000-000000000010");

        ItemState extParent = sampleItem(extParentId, null, "ExtParent", "100.0000", 0L, T0_MICROS);
        ItemState extSibling = sampleItem(extSiblingId, extParentId, "ExtSibling", "80.0000", 0L, T0_MICROS);
        ItemState root = sampleItem(rootId, extParentId, "SubtreeRoot", "50.0000", 3L, T0_MICROS);
        ItemState childHigh = sampleItem(childHighId, rootId, "ChildHigh", "20.0000", 1L, T0_MICROS);
        ItemState childLow = sampleItem(childLowId, rootId, "ChildLow", "15.0000", 2L, T0_MICROS);
        ItemState grandChildHigh = sampleItem(grandChildHighId, childLowId, "GrandChildHigh", "5.0000", 0L, T0_MICROS);
        ItemState grandChildLow = sampleItem(grandChildLowId, childLowId, "GrandChildLow", "4.0000", 4L, T0_MICROS);

        Map<UUID, ItemState> allItems = new LinkedHashMap<>();
        allItems.put(grandChildHighId, grandChildHigh);
        allItems.put(childHighId, childHigh);
        allItems.put(extParentId, extParent);
        allItems.put(grandChildLowId, grandChildLow);
        allItems.put(rootId, root);
        allItems.put(extSiblingId, extSibling);
        allItems.put(childLowId, childLow);
        EngineState initialState = new EngineState(allItems);

        InMemoryItemsDb db = new InMemoryItemsDb();
        ProjectionDao projectionDao = new ProjectionDao();
        InMemoryItemsDb.Session session = db.openSession();
        for (ItemState item : List.of(extParent, extSibling, root, childLow, childHigh, grandChildLow, grandChildHigh)) {
            projectionDao.apply(session.connection(), new ItemCreated(EVENT_1, item.id(), "seed", T0_MICROS, 1, item));
        }

        CommandFreezer freezer = CommandFreezer.fromSeed(Clock.fixed(T1_NANOS, ZoneOffset.UTC), 99L);
        DeleteItemCommand deleteRoot = DeleteItemCommand.capture(freezer, CMD_1, "carol", rootId, 3L);

        session.clearLockedIdsOrder();
        TxContext tx = TxContext.of(session.connection(), initialState);
        ItemDeleted deleted = deleteRoot.execute(tx);
        ItemDeleted deletedRepeat = deleteRoot.execute(tx);

        assertEquals(deleted, deletedRepeat);
        assertEquals(MAPPER.writeValueAsString(deleted), MAPPER.writeValueAsString(deletedRepeat));
        assertEquals(rootId, deleted.targetId());
        assertEquals("carol", deleted.actorId());
        assertEquals(T1_MICROS, deleted.occurredAt());

        // 1. Subtree locks MUST be acquired in ascending unsigned BINARY(16) PK order (deadlock-free).
        List<UUID> expectedLockOrder = List.of(
                grandChildLowId,
                childLowId,
                rootId,
                grandChildHighId,
                childHighId
        );
        assertEquals(
                expectedLockOrder,
                session.lockedIdsOrder().subList(0, 5),
                "SELECT ... FOR UPDATE locks must follow ascending BINARY(16) PK order"
        );

        // 2. Emitted deletedSubtree MUST be deterministic parent-first BFS order with unsigned sibling tie-breaking.
        assertEquals(
                List.of(root, childLow, childHigh, grandChildLow, grandChildHigh),
                deleted.deletedSubtree()
        );

        // 3. DB-only TxContext.of(conn) (with EngineState.empty()) captures the exact same subtree from items!
        ItemDeleted deletedFromDbOnly = deleteRoot.execute(TxContext.of(session.connection()));
        assertEquals(deleted, deletedFromDbOnly);

        // 4. Stale expectedVersion on root fails before any projection or state mutation.
        DeleteItemCommand staleDelete = DeleteItemCommand.capture(freezer, CMD_2, "carol", rootId, 2L);
        assertThrows(IllegalStateException.class, () -> staleDelete.execute(tx));

        // 5. Apply ItemDeleted to both StateReducer and ProjectionDao (which deletes leaves-first!).
        EngineState postDeleteState = StateReducer.apply(initialState, deleted);
        assertEquals(2, postDeleteState.size());
        assertEquals(Optional.of(extParent), postDeleteState.findItem(extParentId));
        assertEquals(Optional.of(extSibling), postDeleteState.findItem(extSiblingId));

        db.clearDeletedIdsOrder();
        projectionDao.apply(session.connection(), deleted);
        assertEquals(2, db.rowCount());
        for (int i = 0; i < db.deletedIdsOrder().size(); i++) {
            UUID removedId = db.deletedIdsOrder().get(i);
            ItemState removedNode = allItems.get(removedId);
            if (removedNode.parentId() != null && !removedNode.parentId().equals(extParentId)) {
                int parentDeleteIdx = db.deletedIdsOrder().indexOf(removedNode.parentId());
                assertTrue(
                        i < parentDeleteIdx,
                        "ProjectionDao must delete descendant " + removedId + " before parent " + removedNode.parentId()
                );
            }
        }

        // 6. Missing item and state-vs-projection missing-descendant conflict fail loudly.
        DeleteItemCommand deleteAlreadyGone = DeleteItemCommand.capture(freezer, "carol", rootId);
        assertThrows(
                IllegalStateException.class,
                () -> deleteAlreadyGone.execute(TxContext.of(session.connection(), postDeleteState))
        );

        // Re-seed only root in DB while state expects root + childLow -> projection/state mismatch detected!
        projectionDao.apply(session.connection(), new ItemCreated(EVENT_2, rootId, "seed", T0_MICROS, 1, root));
        EngineState partialMismatchState = new EngineState(Map.of(
                extParentId, extParent,
                rootId, root,
                childLowId, childLow
        ));
        assertThrows(
                IllegalStateException.class,
                () -> deleteRoot.execute(TxContext.of(session.connection(), partialMismatchState))
        );

        session.assertOpenAndUncommitted();
    }

    @Test
    void emittedEventsSupportSingleNodeInverseAndFullSubtreeUndoRedoParityAcrossReducerAndProjection()
            throws Exception {
        CommandFreezer freezer = CommandFreezer.fromSeed(Clock.fixed(T0_NANOS, ZoneOffset.UTC), 314159L);
        InMemoryItemsDb db = new InMemoryItemsDb();
        ProjectionDao projectionDao = new ProjectionDao();
        InMemoryItemsDb.Session session = db.openSession();
        EngineState state = EngineState.empty();

        // 1. Create root, leafChild, branchChild, and grandChild via CreateItemCommand.
        CreateItemCommand createRoot = CreateItemCommand.capture(
                freezer, "alice", null, "RootNode", new BigDecimal("100.0000"), List.of("root"), Map.of("k", "1")
        );
        ItemCreated rootCreated = createRoot.execute(TxContext.of(session.connection(), state));
        projectionDao.apply(session.connection(), rootCreated);
        state = StateReducer.apply(state, rootCreated);

        CreateItemCommand createLeaf = CreateItemCommand.capture(
                freezer, "alice", rootCreated.targetId(), "LeafNode", new BigDecimal("10.0000"), List.of(), Map.of()
        );
        ItemCreated leafCreated = createLeaf.execute(TxContext.of(session.connection(), state));
        projectionDao.apply(session.connection(), leafCreated);
        state = StateReducer.apply(state, leafCreated);

        CreateItemCommand createBranch = CreateItemCommand.capture(
                freezer, "alice", rootCreated.targetId(), "BranchNode", new BigDecimal("25.0000"), List.of(), Map.of()
        );
        ItemCreated branchCreated = createBranch.execute(TxContext.of(session.connection(), state));
        projectionDao.apply(session.connection(), branchCreated);
        state = StateReducer.apply(state, branchCreated);

        CreateItemCommand createGrandChild = CreateItemCommand.capture(
                freezer, "alice", branchCreated.targetId(), "GrandChild", new BigDecimal("5.0000"), List.of(), Map.of()
        );
        ItemCreated grandChildCreated = createGrandChild.execute(TxContext.of(session.connection(), state));
        projectionDao.apply(session.connection(), grandChildCreated);
        state = StateReducer.apply(state, grandChildCreated);

        EngineState fourNodeBaseline = state;
        String fourNodeHash = StateHasher.sha256Hex(fourNodeBaseline);
        assertProjectionMatchesState(db, fourNodeBaseline);

        // 2. Update branchChild, then UNDO via updated.inverse(), then REDO via updated.
        UpdateItemCommand updateBranch = UpdateItemCommand.capture(
                freezer,
                "bob",
                branchCreated.targetId(),
                0L,
                "BranchNodeRenamed",
                new BigDecimal("42.7500"),
                List.of("edited"),
                Map.of("rev", "1")
        );
        ItemUpdated branchUpdated = updateBranch.execute(TxContext.of(session.connection(), state));
        projectionDao.apply(session.connection(), branchUpdated);
        state = StateReducer.apply(state, branchUpdated);
        assertNotEquals(fourNodeHash, StateHasher.sha256Hex(state));
        assertProjectionMatchesState(db, state);

        ItemUpdated undoUpdate = branchUpdated.inverse();
        NewAuditLogEntry undoEntry = NewAuditLogEntry.ofUndo(freezer.nextUuid(), 1L, undoUpdate);
        assertEquals(EntryKind.UNDO, undoEntry.entryKind());
        projectionDao.apply(session.connection(), undoUpdate);
        state = StateReducer.apply(state, undoUpdate);
        assertEquals(fourNodeBaseline, state);
        assertEquals(fourNodeHash, StateHasher.sha256Hex(state));
        assertProjectionMatchesState(db, fourNodeBaseline);

        NewAuditLogEntry redoEntry = NewAuditLogEntry.ofRedo(freezer.nextUuid(), 2L, branchUpdated);
        assertEquals(EntryKind.REDO, redoEntry.entryKind());
        projectionDao.apply(session.connection(), branchUpdated);
        state = StateReducer.apply(state, branchUpdated);

        EngineState updatedBaseline = state;
        String updatedBaselineHash = StateHasher.sha256Hex(updatedBaseline);

        // 3. Delete single-node leafChild, then UNDO directly via leafDeleted.inverse() (single ItemCreated).
        DeleteItemCommand deleteLeaf = DeleteItemCommand.capture(freezer, "carol", leafCreated.targetId(), 0L);
        ItemDeleted leafDeleted = deleteLeaf.execute(TxContext.of(session.connection(), state));
        assertEquals(1, leafDeleted.deletedSubtree().size());
        projectionDao.apply(session.connection(), leafDeleted);
        state = StateReducer.apply(state, leafDeleted);
        assertEquals(3, state.size());

        ItemCreated leafUndo = leafDeleted.inverse();
        projectionDao.apply(session.connection(), leafUndo);
        state = StateReducer.apply(state, leafUndo);
        assertEquals(updatedBaseline, state);
        assertEquals(updatedBaselineHash, StateHasher.sha256Hex(state));
        assertProjectionMatchesState(db, updatedBaseline);

        // 4. Delete entire 4-node root subtree, then restore in parent-first order from deletedSubtree()!
        DeleteItemCommand deleteAll = DeleteItemCommand.capture(freezer, "carol", rootCreated.targetId(), 0L);
        ItemDeleted treeDeleted = deleteAll.execute(TxContext.of(session.connection(), state));
        assertEquals(4, treeDeleted.deletedSubtree().size());
        assertThrows(UnsupportedOperationException.class, treeDeleted::inverse);

        projectionDao.apply(session.connection(), treeDeleted);
        state = StateReducer.apply(state, treeDeleted);
        assertEquals(EngineState.empty(), state);
        assertEquals(0, db.rowCount());

        for (ItemState capturedNode : treeDeleted.deletedSubtree()) {
            ItemCreated restoreStep = new ItemCreated(
                    freezer.nextUuid(),
                    capturedNode.id(),
                    treeDeleted.actorId(),
                    treeDeleted.occurredAt(),
                    treeDeleted.payloadVersion(),
                    capturedNode
            );
            projectionDao.apply(session.connection(), restoreStep);
            state = StateReducer.apply(state, restoreStep);
        }

        assertEquals(updatedBaseline, state);
        assertEquals(updatedBaselineHash, StateHasher.sha256Hex(state));
        assertProjectionMatchesState(db, updatedBaseline);
        session.assertOpenAndUncommitted();
    }

    @Test
    void commandsRespectConnectionLifecycleDisciplineAndPropagateSqlExceptionsCleanly() throws Exception {
        CommandFreezer freezer = CommandFreezer.fromSeed(Clock.fixed(T0_MICROS, ZoneOffset.UTC), 12345L);
        CreateItemCommand createCmd = CreateItemCommand.capture(freezer, "alice", "Widget", BigDecimal.TEN);
        UpdateItemCommand updateCmd = UpdateItemCommand.capture(
                freezer, "alice", ITEM_LOW, 0L, "WidgetV1", BigDecimal.TEN, List.of(), Map.of()
        );
        DeleteItemCommand deleteCmd = DeleteItemCommand.capture(freezer, "alice", ITEM_LOW, 0L);

        assertThrows(NullPointerException.class, () -> createCmd.execute(null));
        assertThrows(NullPointerException.class, () -> updateCmd.execute(null));
        assertThrows(NullPointerException.class, () -> deleteCmd.execute(null));

        ItemState existing = sampleItem(ITEM_LOW, null, "Existing", "10.0000", 0L, T0_MICROS);
        EngineState populated = new EngineState(Map.of(ITEM_LOW, existing));

        // 1. SQLException during SELECT ... FOR UPDATE propagates untouched and closes statements/result sets.
        for (Command command : List.of(createCmd, updateCmd, deleteCmd)) {
            SQLException lockTimeout = new SQLException("Lock wait timeout exceeded", "HY000", 1205);
            InMemoryItemsDb db = new InMemoryItemsDb();
            db.failNextQueryWith(lockTimeout);
            InMemoryItemsDb.Session session = db.openSession();
            TxContext tx = TxContext.of(session.connection(), populated);

            SQLException thrown = assertThrows(SQLException.class, () -> command.execute(tx));
            assertSame(lockTimeout, thrown);
            session.assertAllStatementsAndResultSetsClosed();
            session.assertOpenAndUncommitted();

            session.connection().rollback();
            assertTrue(session.rolledBack());
            session.connection().close();
            assertTrue(session.closed());
        }

        // 2. Corrupt projection row payload under lock throws IllegalStateException while closing JDBC resources.
        InMemoryItemsDb corruptDb = new InMemoryItemsDb();
        corruptDb.putRawRow(ITEM_LOW, "Existing", "{not-valid-json", 0L, T0_MICROS);
        InMemoryItemsDb.Session corruptSession = corruptDb.openSession();
        TxContext corruptTx = TxContext.of(corruptSession.connection(), populated);

        assertThrows(IllegalStateException.class, () -> updateCmd.execute(corruptTx));
        assertThrows(IllegalStateException.class, () -> deleteCmd.execute(corruptTx));
        corruptSession.assertAllStatementsAndResultSetsClosed();
        corruptSession.assertOpenAndUncommitted();
    }

    @Test
    void concreteCommandTypesDeclareNoGetterOrIsMethods() {
        List<Class<?>> commandTypes = List.of(
                CreateItemCommand.class,
                UpdateItemCommand.class,
                DeleteItemCommand.class,
                Command.class,
                TxContext.class,
                UuidV7Generator.class,
                CommandFreezer.class
        );
        for (Class<?> type : commandTypes) {
            List<String> offending = Arrays.stream(type.getDeclaredMethods())
                    .filter(m -> !Modifier.isPrivate(m.getModifiers()))
                    .map(Method::getName)
                    .filter(name -> name.startsWith("get") || name.startsWith("is"))
                    .toList();
            assertEquals(List.of(), offending, type.getSimpleName() + " must not declare get*/is* methods");
        }
    }

    @Property(tries = 1000)
    void createCommandFreezingAndExecutionAreDeterministicAndInvertible(
            @ForAll("engineStates") EngineState initialState,
            @ForAll("actorIds") String actorId,
            @ForAll("itemNames") String itemName,
            @ForAll("scaledAmounts") BigDecimal rawAmount,
            @ForAll("tagLists") List<String> rawTags,
            @ForAll("attributeMaps") Map<String, String> rawAttrs,
            @ForAll("instantsWithNanos") Instant rawInstant,
            @ForAll boolean attachToExistingParent,
            @ForAll long seed
    ) throws Exception {
        MutableClock clock = new MutableClock(rawInstant, ZoneId.of("Europe/London"));
        CommandFreezer freezer = CommandFreezer.fromSeed(clock, seed);

        List<ItemState> existingItems = new ArrayList<>(initialState.items().values());
        UUID parentId = (!attachToExistingParent || existingItems.isEmpty())
                ? null
                : existingItems.get(Math.floorMod(Long.hashCode(seed), existingItems.size())).id();

        List<String> callerTags = new ArrayList<>(rawTags);
        Map<String, String> callerAttrs = new LinkedHashMap<>(rawAttrs);
        TamperableBigDecimal callerAmount = new TamperableBigDecimal(rawAmount);

        CreateItemCommand cmd = CreateItemCommand.capture(
                freezer,
                actorId,
                parentId,
                itemName,
                callerAmount,
                callerTags,
                callerAttrs
        );
        while (initialState.items().containsKey(cmd.itemId())) {
            cmd = CreateItemCommand.capture(
                    freezer,
                    actorId,
                    parentId,
                    itemName,
                    new TamperableBigDecimal(rawAmount),
                    callerTags,
                    callerAttrs
            );
        }

        // Mutate caller inputs and advance clock before execute(tx).
        callerTags.add("post-capture-mutation");
        callerAttrs.put("post-capture-key", "mutated");
        callerAmount.tamper("777777.7777");
        clock.advanceSeconds(900L);

        InMemoryItemsDb db = InMemoryItemsDb.seededFrom(initialState);
        ProjectionDao projectionDao = new ProjectionDao();
        InMemoryItemsDb.Session session = db.openSession();
        TxContext tx = TxContext.of(session.connection(), initialState);
        String preHash = StateHasher.sha256Hex(initialState);

        ItemCreated first = cmd.execute(tx);
        ItemCreated second = cmd.execute(tx);

        assertEquals(first, second);
        String json = MAPPER.writeValueAsString(first);
        assertEquals(json, MAPPER.writeValueAsString(second));
        assertEquals(first, UPCASTER_CHAIN.deserialize(REGISTRY.logicalNameOf(first), json));

        session.assertAllStatementsAndResultSetsClosed();
        session.assertOpenAndUncommitted();
        assertEquals(preHash, StateHasher.sha256Hex(tx.state()));

        // Apply forward create, then inverse delete -> restores exact prior state & projection.
        projectionDao.apply(session.connection(), first);
        EngineState afterCreate = StateReducer.apply(initialState, first);
        assertProjectionMatchesState(db, afterCreate);

        ItemDeleted inverseDelete = first.inverse();
        projectionDao.apply(session.connection(), inverseDelete);
        EngineState restored = StateReducer.apply(afterCreate, inverseDelete);

        assertEquals(initialState, restored);
        assertEquals(preHash, StateHasher.sha256Hex(restored));
        assertProjectionMatchesState(db, initialState);
    }

    @Property(tries = 1000)
    void updateCommandCapturesLivePreImageAndRoundTripsInverseUndoRedo(
            @ForAll("nonEmptyEngineStates") EngineState initialState,
            @ForAll("actorIds") String actorId,
            @ForAll("itemNames") String newName,
            @ForAll("scaledAmounts") BigDecimal newAmount,
            @ForAll("tagLists") List<String> newTags,
            @ForAll("attributeMaps") Map<String, String> newAttrs,
            @ForAll("instantsWithNanos") Instant rawInstant,
            @ForAll int targetPick,
            @ForAll int parentMode,
            @ForAll long seed
    ) throws Exception {
        CommandFreezer freezer = CommandFreezer.fromSeed(Clock.fixed(rawInstant, ZoneOffset.UTC), seed);
        List<ItemState> items = new ArrayList<>(initialState.items().values());
        ItemState target = items.get(Math.floorMod(targetPick, items.size()));

        Set<UUID> targetSubtreeIds = collectDescendantIds(target.id(), initialState.items());
        List<ItemState> validNewParents = items.stream()
                .filter(candidate -> !targetSubtreeIds.contains(candidate.id()))
                .toList();

        int mode = Math.floorMod(parentMode, 3);
        UpdateItemCommand cmd;
        if (mode == 0) {
            cmd = UpdateItemCommand.capture(
                    freezer,
                    actorId,
                    target.id(),
                    target.version(),
                    newName,
                    newAmount,
                    newTags,
                    newAttrs
            );
        } else if (mode == 1 || validNewParents.isEmpty()) {
            cmd = UpdateItemCommand.captureWithParent(
                    freezer,
                    actorId,
                    target.id(),
                    target.version(),
                    null,
                    newName,
                    newAmount,
                    newTags,
                    newAttrs
            );
        } else {
            UUID chosenParent = validNewParents.get(Math.floorMod(targetPick + 1, validNewParents.size())).id();
            cmd = UpdateItemCommand.captureWithParent(
                    freezer,
                    actorId,
                    target.id(),
                    target.version(),
                    chosenParent,
                    newName,
                    newAmount,
                    newTags,
                    newAttrs
            );
        }

        InMemoryItemsDb db = InMemoryItemsDb.seededFrom(initialState);
        ProjectionDao projectionDao = new ProjectionDao();
        InMemoryItemsDb.Session session = db.openSession();
        TxContext tx = TxContext.of(session.connection(), initialState);
        String preHash = StateHasher.sha256Hex(initialState);

        session.clearLockedIdsOrder();
        ItemUpdated first = cmd.execute(tx);
        List<UUID> firstLocks = new ArrayList<>(session.lockedIdsOrder());
        ItemUpdated second = cmd.execute(tx);

        assertEquals(first, second);
        assertStrictlySortedUnsigned(firstLocks);
        String json = MAPPER.writeValueAsString(first);
        assertEquals(first, UPCASTER_CHAIN.deserialize(REGISTRY.logicalNameOf(first), json));
        assertEquals(target, first.before());
        assertEquals(target.version() + 1L, first.after().version());

        session.assertAllStatementsAndResultSetsClosed();
        session.assertOpenAndUncommitted();

        // Forward update -> inverse undo -> forward redo parity across StateReducer and ProjectionDao.
        projectionDao.apply(session.connection(), first);
        EngineState updatedState = StateReducer.apply(initialState, first);
        assertProjectionMatchesState(db, updatedState);

        ItemUpdated inverse = first.inverse();
        projectionDao.apply(session.connection(), inverse);
        EngineState undoneState = StateReducer.apply(updatedState, inverse);
        assertEquals(initialState, undoneState);
        assertEquals(preHash, StateHasher.sha256Hex(undoneState));
        assertProjectionMatchesState(db, initialState);

        projectionDao.apply(session.connection(), first);
        EngineState redoneState = StateReducer.apply(undoneState, first);
        assertEquals(updatedState, redoneState);
        assertProjectionMatchesState(db, updatedState);
    }

    @Property(tries = 1000)
    void deleteCommandCapturesCompleteSubtreeAndRestoresExactStateInReducerAndProjection(
            @ForAll("nonEmptyEngineStates") EngineState initialState,
            @ForAll("actorIds") String actorId,
            @ForAll("instantsWithNanos") Instant rawInstant,
            @ForAll int targetPick,
            @ForAll boolean pinVersion,
            @ForAll long seed
    ) throws Exception {
        CommandFreezer freezer = CommandFreezer.fromSeed(Clock.fixed(rawInstant, ZoneOffset.UTC), seed);
        List<ItemState> items = new ArrayList<>(initialState.items().values());
        ItemState target = items.get(Math.floorMod(targetPick, items.size()));

        Long expectedVersion = pinVersion ? target.version() : null;
        DeleteItemCommand cmd = DeleteItemCommand.capture(freezer, actorId, target.id(), expectedVersion);

        InMemoryItemsDb db = InMemoryItemsDb.seededFrom(initialState);
        ProjectionDao projectionDao = new ProjectionDao();
        InMemoryItemsDb.Session session = db.openSession();
        TxContext tx = TxContext.of(session.connection(), initialState);
        String preHash = StateHasher.sha256Hex(initialState);

        session.clearLockedIdsOrder();
        ItemDeleted first = cmd.execute(tx);
        List<UUID> lockOrder = new ArrayList<>(session.lockedIdsOrder());
        ItemDeleted second = cmd.execute(tx);

        assertEquals(first, second);
        assertStrictlySortedUnsigned(lockOrder);
        assertEquals(first.deletedSubtree().size(), lockOrder.size());
        assertParentFirstOrder(target.id(), first.deletedSubtree());

        String json = MAPPER.writeValueAsString(first);
        assertEquals(first, UPCASTER_CHAIN.deserialize(REGISTRY.logicalNameOf(first), json));

        session.assertAllStatementsAndResultSetsClosed();
        session.assertOpenAndUncommitted();

        // Forward delete removes full subtree cleanly in both StateReducer and ProjectionDao.
        projectionDao.apply(session.connection(), first);
        EngineState afterDelete = StateReducer.apply(initialState, first);
        assertEquals(initialState.size() - first.deletedSubtree().size(), afterDelete.size());
        assertProjectionMatchesState(db, afterDelete);

        // Undo restoration: single-node via inverse(), multi-node via parent-first deletedSubtree() replay.
        EngineState cursorState = afterDelete;
        if (first.deletedSubtree().size() == 1) {
            ItemCreated singleRestore = first.inverse();
            projectionDao.apply(session.connection(), singleRestore);
            cursorState = StateReducer.apply(cursorState, singleRestore);
        } else {
            assertThrows(UnsupportedOperationException.class, first::inverse);
            for (ItemState node : first.deletedSubtree()) {
                ItemCreated step = new ItemCreated(
                        freezer.nextUuid(),
                        node.id(),
                        first.actorId(),
                        first.occurredAt(),
                        first.payloadVersion(),
                        node
                );
                projectionDao.apply(session.connection(), step);
                cursorState = StateReducer.apply(cursorState, step);
            }
        }

        assertEquals(initialState, cursorState);
        assertEquals(preHash, StateHasher.sha256Hex(cursorState));
        assertProjectionMatchesState(db, initialState);
    }

    @Property(tries = 1000)
    void randomCommandSequencesMaintainExactParityBetweenReducerAndProjectionWithoutTouchingTxLifecycle(
            @ForAll long seed,
            @ForAll("stepCounts") int steps
    ) throws Exception {
        SplittableRandom rng = new SplittableRandom(seed);
        MutableClock clock = new MutableClock(T0_NANOS, ZoneOffset.UTC);
        CommandFreezer freezer = CommandFreezer.fromSeed(clock, seed ^ 0x9E3779B97F4A7C15L);

        InMemoryItemsDb db = new InMemoryItemsDb();
        ProjectionDao projectionDao = new ProjectionDao();
        InMemoryItemsDb.Session session = db.openSession();
        EngineState state = EngineState.empty();

        for (int i = 0; i < steps; i++) {
            clock.advanceMicros(rng.nextLong(1L, 5_000_000L));
            List<ItemState> currentItems = new ArrayList<>(state.items().values());
            currentItems.sort((a, b) -> UuidV7Generator.compareUnsigned(a.id(), b.id()));

            int op = currentItems.isEmpty() ? 0 : rng.nextInt(10);
            Command command;
            if (op < 5) {
                UUID parentId = (!currentItems.isEmpty() && rng.nextBoolean())
                        ? currentItems.get(rng.nextInt(currentItems.size())).id()
                        : null;
                command = CreateItemCommand.capture(
                        freezer,
                        "actor-" + (i % 4),
                        parentId,
                        "Item-" + i,
                        BigDecimal.valueOf(rng.nextLong(-50_000L, 50_000L), 4),
                        List.of("s" + i),
                        Map.of("step", Integer.toString(i))
                );
            } else if (op < 8) {
                ItemState target = currentItems.get(rng.nextInt(currentItems.size()));
                Set<UUID> forbidden = collectDescendantIds(target.id(), state.items());
                List<ItemState> allowedParents = currentItems.stream()
                        .filter(c -> !forbidden.contains(c.id()))
                        .toList();
                if (rng.nextBoolean()) {
                    command = UpdateItemCommand.capture(
                            freezer,
                            "actor-" + (i % 4),
                            target.id(),
                            target.version(),
                            "Renamed-" + i,
                            BigDecimal.valueOf(rng.nextLong(-50_000L, 50_000L), 4),
                            List.of("u" + i),
                            Map.of("updated", Integer.toString(i))
                    );
                } else {
                    UUID nextParent = (!allowedParents.isEmpty() && rng.nextBoolean())
                            ? allowedParents.get(rng.nextInt(allowedParents.size())).id()
                            : null;
                    command = UpdateItemCommand.captureWithParent(
                            freezer,
                            "actor-" + (i % 4),
                            target.id(),
                            target.version(),
                            nextParent,
                            "Reparented-" + i,
                            BigDecimal.valueOf(rng.nextLong(-50_000L, 50_000L), 4),
                            List.of("r" + i),
                            Map.of("reparented", Integer.toString(i))
                    );
                }
            } else {
                ItemState target = currentItems.get(rng.nextInt(currentItems.size()));
                command = DeleteItemCommand.capture(
                        freezer,
                        "actor-" + (i % 4),
                        target.id(),
                        target.version()
                );
            }

            TxContext tx = TxContext.of(session.connection(), state);
            Event event = command.execute(tx);
            assertEquals(event, command.execute(tx), "Command execution on unchanged TxContext must be idempotent");

            NewAuditLogEntry doEntry = NewAuditLogEntry.ofDo(command.commandId(), event);
            assertEquals(EntryKind.DO, doEntry.entryKind());
            String serialized = MAPPER.writeValueAsString(event);
            assertEquals(event, UPCASTER_CHAIN.deserialize(REGISTRY.logicalNameOf(event), serialized));

            projectionDao.apply(session.connection(), event);
            state = StateReducer.apply(state, event);

            session.assertAllStatementsAndResultSetsClosed();
            session.assertOpenAndUncommitted();
            assertProjectionMatchesState(db, state);
        }
    }

    @Provide
    Arbitrary<EngineState> engineStates() {
        return itemTemplates().list().ofMaxSize(12).map(ConcreteCommandsTest::buildForestState);
    }

    @Provide
    Arbitrary<EngineState> nonEmptyEngineStates() {
        return itemTemplates().list().ofMinSize(1).ofMaxSize(14).map(ConcreteCommandsTest::buildForestState);
    }

    @Provide
    Arbitrary<ItemState> itemTemplates() {
        return Combinators.combine(
                uuids(),
                itemNames(),
                scaledAmounts(),
                tagLists(),
                attributeMaps(),
                Arbitraries.longs().between(0L, 10_000L),
                instantsWithNanos()
        ).as((id, name, amount, tags, attrs, version, updatedAt) ->
                new ItemState(id, null, name, amount, tags, attrs, version, updatedAt));
    }

    @Provide
    Arbitrary<UUID> uuids() {
        return Combinators.combine(
                Arbitraries.longs().between(0L, UuidV7Generator.MAX_UNIX_EPOCH_MILLIS),
                Arbitraries.integers().between(0, UuidV7Generator.MAX_RAND_A),
                Arbitraries.longs().between(0L, UuidV7Generator.MAX_RAND_B)
        ).as(UuidV7Generator::compose);
    }

    @Provide
    Arbitrary<String> actorIds() {
        return Arbitraries.strings().alpha().numeric().withChars('-', '_', '.')
                .ofMinLength(1)
                .ofMaxLength(CommandFreezer.MAX_ACTOR_ID_LENGTH);
    }

    @Provide
    Arbitrary<String> itemNames() {
        return Arbitraries.strings().alpha().numeric().withChars(' ', '-', '_')
                .ofMinLength(1)
                .ofMaxLength(64)
                .filter(s -> !s.isBlank());
    }

    @Provide
    Arbitrary<BigDecimal> scaledAmounts() {
        return Combinators.combine(
                Arbitraries.longs().between(-9_999_999_999L, 9_999_999_999L),
                Arbitraries.integers().between(0, 6)
        ).as(BigDecimal::valueOf);
    }

    @Provide
    Arbitrary<List<String>> tagLists() {
        return Arbitraries.strings().alpha().numeric().ofMaxLength(12).list().ofMaxSize(5);
    }

    @Provide
    Arbitrary<Map<String, String>> attributeMaps() {
        return Arbitraries.maps(
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(10),
                Arbitraries.strings().alpha().numeric().ofMaxLength(14)
        ).ofMaxSize(5);
    }

    @Provide
    Arbitrary<Instant> instantsWithNanos() {
        return Combinators.combine(
                Arbitraries.longs().between(
                        Instant.parse("2020-01-01T00:00:00Z").getEpochSecond(),
                        Instant.parse("2035-12-31T23:59:59Z").getEpochSecond()
                ),
                Arbitraries.integers().between(0, 999_999_999)
        ).as(Instant::ofEpochSecond);
    }

    @Provide
    Arbitrary<Integer> stepCounts() {
        return Arbitraries.integers().between(1, 18);
    }

    private static EngineState buildForestState(List<ItemState> templates) {
        Map<UUID, ItemState> built = new LinkedHashMap<>();
        List<UUID> placed = new ArrayList<>();
        for (int i = 0; i < templates.size(); i++) {
            ItemState t = templates.get(i);
            UUID id = t.id();
            long salt = 1L;
            while (built.containsKey(id)) {
                id = UuidV7Generator.compose(
                        (UuidV7Generator.extractEpochMillis(t.id()) + salt) & UuidV7Generator.MAX_UNIX_EPOCH_MILLIS,
                        (int) ((UuidV7Generator.extractRandA(t.id()) + salt) & UuidV7Generator.MAX_RAND_A),
                        (UuidV7Generator.extractRandB(t.id()) + salt) & UuidV7Generator.MAX_RAND_B
                );
                salt++;
            }
            UUID parentId = (placed.isEmpty() || (i % 3 == 0))
                    ? null
                    : placed.get(Math.floorMod(id.hashCode(), placed.size()));
            ItemState node = new ItemState(
                    id,
                    parentId,
                    t.name(),
                    t.amount(),
                    t.tags(),
                    t.attributes(),
                    t.version(),
                    t.updatedAt()
            );
            built.put(id, node);
            placed.add(id);
        }
        return new EngineState(built);
    }

    private static Set<UUID> collectDescendantIds(UUID rootId, Map<UUID, ItemState> items) {
        Set<UUID> result = new HashSet<>();
        List<UUID> queue = new ArrayList<>();
        queue.add(rootId);
        result.add(rootId);
        for (int idx = 0; idx < queue.size(); idx++) {
            UUID current = queue.get(idx);
            for (ItemState item : items.values()) {
                if (current.equals(item.parentId()) && result.add(item.id())) {
                    queue.add(item.id());
                }
            }
        }
        return result;
    }

    private static void assertStrictlySortedUnsigned(List<UUID> ids) {
        for (int i = 1; i < ids.size(); i++) {
            assertTrue(
                    UuidV7Generator.compareUnsigned(ids.get(i - 1), ids.get(i)) < 0,
                    "Locked IDs must be strictly ordered by unsigned BINARY(16): " + ids
            );
        }
    }

    private static void assertParentFirstOrder(UUID expectedRootId, List<ItemState> subtree) {
        assertFalse(subtree.isEmpty());
        assertEquals(expectedRootId, subtree.getFirst().id());
        Set<UUID> seen = new HashSet<>();
        seen.add(expectedRootId);
        for (int i = 1; i < subtree.size(); i++) {
            ItemState node = subtree.get(i);
            assertTrue(
                    seen.contains(node.parentId()),
                    "Parent " + node.parentId() + " must appear before child " + node.id()
            );
            assertTrue(seen.add(node.id()));
        }
    }

    private static void assertProjectionMatchesState(InMemoryItemsDb db, EngineState state) {
        EngineState projectedState = db.toEngineState();
        assertEquals(state, projectedState);
        assertEquals(StateHasher.sha256Hex(state), StateHasher.sha256Hex(projectedState));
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

    private static final class TamperableBigDecimal extends BigDecimal {

        private BigInteger mutableUnscaled;
        private final int fixedScale;

        private TamperableBigDecimal(String val) {
            this(new BigDecimal(val));
        }

        private TamperableBigDecimal(BigDecimal base) {
            super(base.unscaledValue(), base.scale());
            this.mutableUnscaled = base.unscaledValue();
            this.fixedScale = base.scale();
        }

        void tamper(String newVal) {
            BigInteger delta = new BigDecimal(newVal).unscaledValue().abs();
            this.mutableUnscaled = this.mutableUnscaled.add(
                    delta.equals(BigInteger.ZERO) ? BigInteger.ONE : delta
            );
        }

        @Override
        public BigInteger unscaledValue() {
            return mutableUnscaled;
        }

        @Override
        public int scale() {
            return fixedScale;
        }
    }

    private static final class MutableClock extends Clock {

        private Instant current;
        private final ZoneId zone;

        private MutableClock(Instant initial, ZoneId zone) {
            this.current = Objects.requireNonNull(initial);
            this.zone = Objects.requireNonNull(zone);
        }

        void advanceSeconds(long deltaSeconds) {
            this.current = this.current.plusSeconds(deltaSeconds);
        }

        void advanceMicros(long deltaMicros) {
            this.current = this.current.plus(deltaMicros, ChronoUnit.MICROS);
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return new MutableClock(current, zone);
        }

        @Override
        public Instant instant() {
            return current;
        }
    }

    /**
     * In-memory fake implementation of the {@code items} MySQL 8 projection table
     * supporting both {@link ProjectionDao} CRUD operations and command-layer
     * {@code SELECT ... FOR UPDATE} locking queries without Docker/network I/O.
     */
    private static final class InMemoryItemsDb {

        private final TreeMap<UUID, StoredRow> rows = new TreeMap<>(UuidV7Generator::compareUnsigned);
        private final List<UUID> deletedIdsOrder = new ArrayList<>();
        private SQLException nextQueryFailure;

        static InMemoryItemsDb seededFrom(EngineState state) throws SQLException {
            InMemoryItemsDb db = new InMemoryItemsDb();
            ProjectionDao dao = new ProjectionDao();
            Session seedSession = db.openSession();
            for (ItemState item : state.items().values()) {
                dao.apply(
                        seedSession.connection(),
                        new ItemCreated(EVENT_1, item.id(), "seed", item.updatedAt(), 1, item)
                );
            }
            return db;
        }

        void failNextQueryWith(SQLException error) {
            this.nextQueryFailure = error;
        }

        void putRawRow(UUID id, String name, String rawPayload, long version, Instant updatedAt) {
            rows.put(id, new StoredRow(UuidV7Generator.toBytes(id), name, rawPayload, version, updatedAt));
        }

        int rowCount() {
            return rows.size();
        }

        void clearDeletedIdsOrder() {
            deletedIdsOrder.clear();
        }

        List<UUID> deletedIdsOrder() {
            return List.copyOf(deletedIdsOrder);
        }

        EngineState toEngineState() {
            try {
                ProjectionDao dao = new ProjectionDao();
                Session readSession = openSession();
                Map<UUID, ItemState> loaded = new LinkedHashMap<>();
                for (UUID id : new ArrayList<>(rows.keySet())) {
                    loaded.put(id, dao.findById(readSession.connection(), id).orElseThrow());
                }
                return new EngineState(loaded);
            } catch (SQLException e) {
                throw new AssertionError("Unexpected SQLException reading InMemoryItemsDb", e);
            }
        }

        Session openSession() {
            return new Session();
        }

        private record StoredRow(
                byte[] idBytes,
                String name,
                String payload,
                long version,
                Instant updatedAt
        ) {
        }

        private final class Session {

            private final List<UUID> lockedIdsOrder = new ArrayList<>();
            private final List<Boolean> statementClosedFlags = new ArrayList<>();
            private final List<Boolean> resultSetClosedFlags = new ArrayList<>();
            private boolean committed;
            private boolean rolledBack;
            private boolean closed;

            private final Connection proxyConnection = (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "isClosed" -> closed;
                        case "close" -> {
                            closed = true;
                            yield null;
                        }
                        case "commit" -> {
                            committed = true;
                            yield null;
                        }
                        case "rollback" -> {
                            rolledBack = true;
                            yield null;
                        }
                        case "getAutoCommit" -> false;
                        case "prepareStatement" -> createPreparedStatement((String) args[0]);
                        case "equals" -> proxy == args[0];
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "toString" -> "InMemoryItemsDb.SessionConnection";
                        default -> throw new UnsupportedOperationException("Unexpected Connection call: " + method.getName());
                    }
            );

            Connection connection() {
                return proxyConnection;
            }

            List<UUID> lockedIdsOrder() {
                return List.copyOf(lockedIdsOrder);
            }

            void clearLockedIdsOrder() {
                lockedIdsOrder.clear();
            }

            boolean rolledBack() {
                return rolledBack;
            }

            boolean closed() {
                return closed;
            }

            void assertOpenAndUncommitted() {
                assertFalse(committed, "Connection must not be committed by command");
                assertFalse(rolledBack, "Connection must not be rolled back by command");
                assertFalse(closed, "Connection must not be closed by command");
            }

            void assertAllStatementsAndResultSetsClosed() {
                for (int i = 0; i < statementClosedFlags.size(); i++) {
                    assertTrue(statementClosedFlags.get(i), "PreparedStatement #" + i + " leaked open");
                }
                for (int i = 0; i < resultSetClosedFlags.size(); i++) {
                    assertTrue(resultSetClosedFlags.get(i), "ResultSet #" + i + " leaked open");
                }
            }

            private PreparedStatement createPreparedStatement(String sql) {
                int stmtIndex = statementClosedFlags.size();
                statementClosedFlags.add(false);
                Map<Integer, Object> params = new HashMap<>();

                return (PreparedStatement) Proxy.newProxyInstance(
                        PreparedStatement.class.getClassLoader(),
                        new Class<?>[]{PreparedStatement.class},
                        (proxy, method, args) -> switch (method.getName()) {
                            case "setBytes", "setString", "setLong" -> {
                                params.put((Integer) args[0], args[1]);
                                yield null;
                            }
                            case "setTimestamp" -> {
                                Timestamp ts = (Timestamp) args[1];
                                params.put((Integer) args[0], ts.toInstant().truncatedTo(ChronoUnit.MICROS));
                                yield null;
                            }
                            case "executeQuery" -> executeSelect(sql, params);
                            case "executeUpdate" -> executeDml(sql, params);
                            case "close" -> {
                                statementClosedFlags.set(stmtIndex, true);
                                yield null;
                            }
                            case "isClosed" -> statementClosedFlags.get(stmtIndex);
                            default -> throw new UnsupportedOperationException(
                                    "Unexpected PreparedStatement call: " + method.getName()
                            );
                        }
                );
            }

            private ResultSet executeSelect(String sql, Map<Integer, Object> params) throws SQLException {
                if (nextQueryFailure != null) {
                    SQLException err = nextQueryFailure;
                    nextQueryFailure = null;
                    throw err;
                }

                String normalized = sql.trim().toUpperCase(Locale.ROOT);
                boolean forUpdate = normalized.endsWith("FOR UPDATE");
                List<StoredRow> matched = new ArrayList<>();

                if (normalized.contains("WHERE ID = ?")) {
                    UUID id = UuidV7Generator.fromBytes((byte[]) params.get(1));
                    if (forUpdate) {
                        lockedIdsOrder.add(id);
                    }
                    StoredRow found = rows.get(id);
                    if (found != null) {
                        matched.add(found);
                    }
                } else if (normalized.contains("FROM ITEMS ORDER BY ID ASC FOR UPDATE")) {
                    for (Map.Entry<UUID, StoredRow> entry : rows.entrySet()) {
                        lockedIdsOrder.add(entry.getKey());
                        matched.add(entry.getValue());
                    }
                } else {
                    throw new UnsupportedOperationException("Unexpected SELECT SQL: " + sql);
                }

                int rsIndex = resultSetClosedFlags.size();
                resultSetClosedFlags.add(false);
                int[] cursor = {-1};
                boolean[] lastWasNull = {false};

                return (ResultSet) Proxy.newProxyInstance(
                        ResultSet.class.getClassLoader(),
                        new Class<?>[]{ResultSet.class},
                        (proxy, method, args) -> switch (method.getName()) {
                            case "next" -> {
                                cursor[0]++;
                                yield cursor[0] < matched.size();
                            }
                            case "getBytes" -> {
                                byte[] val = matched.get(cursor[0]).idBytes();
                                lastWasNull[0] = (val == null);
                                yield val == null ? null : val.clone();
                            }
                            case "getString" -> {
                                int col = (Integer) args[0];
                                StoredRow row = matched.get(cursor[0]);
                                String val = (col == 2) ? row.name() : row.payload();
                                lastWasNull[0] = (val == null);
                                yield val;
                            }
                            case "getLong" -> {
                                long val = matched.get(cursor[0]).version();
                                lastWasNull[0] = false;
                                yield val;
                            }
                            case "getTimestamp" -> {
                                Calendar cal = (Calendar) args[1];
                                assertEquals("UTC", cal.getTimeZone().getID());
                                Instant val = matched.get(cursor[0]).updatedAt();
                                lastWasNull[0] = (val == null);
                                yield val == null ? null : Timestamp.from(val);
                            }
                            case "wasNull" -> lastWasNull[0];
                            case "close" -> {
                                resultSetClosedFlags.set(rsIndex, true);
                                yield null;
                            }
                            case "isClosed" -> resultSetClosedFlags.get(rsIndex);
                            default -> throw new UnsupportedOperationException(
                                    "Unexpected ResultSet call: " + method.getName()
                            );
                        }
                );
            }

            private int executeDml(String sql, Map<Integer, Object> params) throws SQLException {
                String normalized = sql.trim().toUpperCase(Locale.ROOT);
                if (normalized.startsWith("INSERT INTO ITEMS")) {
                    byte[] idBytes = ((byte[]) params.get(1)).clone();
                    UUID id = UuidV7Generator.fromBytes(idBytes);
                    if (rows.containsKey(id)) {
                        throw new SQLException("Duplicate entry for PRIMARY", "23000", 1062);
                    }
                    rows.put(id, new StoredRow(
                            idBytes,
                            (String) params.get(2),
                            (String) params.get(3),
                            (Long) params.get(4),
                            (Instant) params.get(5)
                    ));
                    return 1;
                }
                if (normalized.startsWith("UPDATE ITEMS")) {
                    byte[] idBytes = ((byte[]) params.get(5)).clone();
                    UUID id = UuidV7Generator.fromBytes(idBytes);
                    long expectedVer = (Long) params.get(6);
                    StoredRow existing = rows.get(id);
                    if (existing == null || existing.version() != expectedVer) {
                        return 0;
                    }
                    rows.put(id, new StoredRow(
                            idBytes,
                            (String) params.get(1),
                            (String) params.get(2),
                            (Long) params.get(3),
                            (Instant) params.get(4)
                    ));
                    return 1;
                }
                if (normalized.startsWith("DELETE FROM ITEMS")) {
                    UUID id = UuidV7Generator.fromBytes((byte[]) params.get(1));
                    long expectedVer = (Long) params.get(2);
                    StoredRow existing = rows.get(id);
                    if (existing == null || existing.version() != expectedVer) {
                        return 0;
                    }
                    rows.remove(id);
                    deletedIdsOrder.add(id);
                    return 1;
                }
                throw new UnsupportedOperationException("Unexpected DML SQL: " + sql);
            }
        }
    }
}
