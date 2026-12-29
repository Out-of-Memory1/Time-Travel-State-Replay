package com.timetravel.replay.command;

import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.state.ItemState;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Concrete deterministic command that captures an item and its entire descendant
 * subtree under lock and emits an {@link ItemDeleted} domain event within a
 * caller-managed {@link TxContext} (WBS 4.3).
 *
 * <p>Invariants enforced:
 * <ul>
 *     <li><strong>Creation-time deterministic freezing:</strong> {@code commandId},
 *         {@code actorId} ({@code VARCHAR(64)}), RFC 9562 UUIDv7 {@code eventId},
 *         non-null {@code targetId}, optional non-negative {@code expectedVersion},
 *         UTC microsecond {@code occurredAt} ({@code DATETIME(6)}), and
 *         {@code SMALLINT} {@code payloadVersion} are validated and frozen at
 *         construction/capture time.</li>
 *     <li><strong>Full-subtree capture &amp; deadlock-free locking:</strong>
 *         {@link #execute(TxContext)} discovers {@code targetId} and all transitive
 *         descendants, locks their {@code items} rows via {@code SELECT ... FOR UPDATE}
 *         in ascending unsigned {@code BINARY(16)} primary-key order, verifies any
 *         specified {@code expectedVersion} on the target root, and emits
 *         {@link ItemDeleted} with {@code deletedSubtree} ordered deterministically
 *         parent-first (root at index {@code 0}, siblings ordered by unsigned
 *         {@code BINARY(16)} ID) so {@code StateReducer} removes no incomplete
 *         orphan-leaving subtrees, {@code ProjectionDao} deletes leaves-first,
 *         single-node {@link ItemDeleted#inverse()} restores directly, and
 *         multi-node restoration replays parent-first cleanly.</li>
 *     <li><strong>Caller-owned connection lifecycle:</strong> never commits, rolls
 *         back, or closes {@link TxContext#connection()}.</li>
 *     <li><strong>Canonical accessor convention:</strong> declares no {@code get*} or
 *         {@code is*} helper methods.</li>
 * </ul>
 *
 * @param commandId       unique idempotency key mapped to {@code audit_log.command_id}
 * @param actorId         non-blank actor identifier ({@code <= 64} chars)
 * @param eventId         app-generated RFC 9562 UUIDv7 identifier for the emitted {@link ItemDeleted}
 * @param targetId        identifier of the root item (and its subtree) to delete
 * @param expectedVersion optional expected root version ({@code >= 0}), or {@code null} to accept live locked version
 * @param occurredAt      frozen UTC timestamp truncated to microseconds within MySQL {@code DATETIME(6)} bounds
 * @param payloadVersion  positive schema payload version fitting MySQL {@code SMALLINT} ({@code [1, 32767]})
 */
public record DeleteItemCommand(
        UUID commandId,
        String actorId,
        UUID eventId,
        UUID targetId,
        Long expectedVersion,
        Instant occurredAt,
        int payloadVersion
) implements Command {

    /**
     * Default event schema payload version ({@code 1}).
     */
    public static final int DEFAULT_PAYLOAD_VERSION = CreateItemCommand.DEFAULT_PAYLOAD_VERSION;

    private static final String LOCK_ALL_ITEMS_SQL =
            "SELECT id, name, payload, version, updated_at FROM items ORDER BY id ASC FOR UPDATE";

    private static final Comparator<ItemState> UNSIGNED_ID_ORDER =
            Comparator.comparing(ItemState::id, UuidV7Generator::compareUnsigned);

    public DeleteItemCommand {
        commandId = CommandFreezer.freezeCommandId(commandId);
        actorId = CommandFreezer.freezeActorId(actorId);
        eventId = UuidV7Generator.requireValidV7(eventId);
        targetId = CommandFreezer.freezeUuid(targetId, "targetId");
        UpdateItemCommand.validateExpectedVersion(expectedVersion);
        occurredAt = CommandFreezer.freezeInstant(occurredAt);
        CreateItemCommand.validatePayloadVersion(payloadVersion);
    }

    /**
     * Creates a {@link DeleteItemCommand} using {@link #DEFAULT_PAYLOAD_VERSION}.
     */
    public DeleteItemCommand(
            UUID commandId,
            String actorId,
            UUID eventId,
            UUID targetId,
            Long expectedVersion,
            Instant occurredAt
    ) {
        this(
                commandId,
                actorId,
                eventId,
                targetId,
                expectedVersion,
                occurredAt,
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Creates a {@link DeleteItemCommand} without a pinned {@code expectedVersion}
     * using {@link #DEFAULT_PAYLOAD_VERSION}.
     */
    public DeleteItemCommand(
            UUID commandId,
            String actorId,
            UUID eventId,
            UUID targetId,
            Instant occurredAt
    ) {
        this(
                commandId,
                actorId,
                eventId,
                targetId,
                null,
                occurredAt,
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Captures and freezes a {@link DeleteItemCommand} with an explicit
     * {@code commandId} and optional {@code expectedVersion}, minting RFC 9562
     * UUIDv7 {@code eventId} and UTC microsecond {@code occurredAt} atomically
     * from {@code freezer}.
     */
    public static DeleteItemCommand capture(
            CommandFreezer freezer,
            UUID commandId,
            String actorId,
            UUID targetId,
            Long expectedVersion
    ) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        UUID validCommandId = CommandFreezer.freezeCommandId(commandId);
        String validActorId = CommandFreezer.freezeActorId(actorId);
        UUID validTargetId = CommandFreezer.freezeUuid(targetId, "targetId");
        UpdateItemCommand.validateExpectedVersion(expectedVersion);

        CommandFreezer.FrozenIdentity eventIdentity = freezer.nextIdentity();
        return new DeleteItemCommand(
                validCommandId,
                validActorId,
                eventIdentity.id(),
                validTargetId,
                expectedVersion,
                eventIdentity.frozenAt(),
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Captures and freezes a {@link DeleteItemCommand} with an explicit
     * {@code commandId} and no pinned {@code expectedVersion}.
     */
    public static DeleteItemCommand capture(
            CommandFreezer freezer,
            UUID commandId,
            String actorId,
            UUID targetId
    ) {
        return capture(freezer, commandId, actorId, targetId, null);
    }

    /**
     * Captures and freezes a {@link DeleteItemCommand}, minting {@code commandId},
     * {@code eventId}, and UTC microsecond {@code occurredAt} atomically from
     * {@code freezer}.
     */
    public static DeleteItemCommand capture(
            CommandFreezer freezer,
            String actorId,
            UUID targetId,
            Long expectedVersion
    ) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        String validActorId = CommandFreezer.freezeActorId(actorId);
        UUID validTargetId = CommandFreezer.freezeUuid(targetId, "targetId");
        UpdateItemCommand.validateExpectedVersion(expectedVersion);

        UUID commandId;
        UUID eventId;
        Instant occurredAt;
        synchronized (freezer.uuidGenerator()) {
            Instant now = Objects.requireNonNull(freezer.clock().instant(), "clock.instant() must not be null");
            occurredAt = CommandFreezer.freezeInstant(now);
            commandId = freezer.uuidGenerator().nextUuidAt(now);
            eventId = freezer.uuidGenerator().nextUuidAt(now);
        }

        return new DeleteItemCommand(
                commandId,
                validActorId,
                eventId,
                validTargetId,
                expectedVersion,
                occurredAt,
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Captures and freezes a {@link DeleteItemCommand} without a pinned
     * {@code expectedVersion}, minting {@code commandId}, {@code eventId}, and
     * UTC microsecond {@code occurredAt} atomically from {@code freezer}.
     */
    public static DeleteItemCommand capture(
            CommandFreezer freezer,
            String actorId,
            UUID targetId
    ) {
        return capture(freezer, actorId, targetId, null);
    }

    /**
     * Locks {@code targetId} and all transitive descendants in ascending unsigned
     * {@code BINARY(16)} primary-key order on {@link TxContext#connection()},
     * verifies root existence, optional {@code expectedVersion}, and subtree
     * structural consistency, and returns the deterministic {@link ItemDeleted}
     * event without committing, rolling back, or closing {@link TxContext#connection()}.
     *
     * @param tx active transaction context
     * @return immutable {@link ItemDeleted} domain event carrying the full parent-first subtree
     * @throws NullPointerException  if {@code tx} is {@code null}
     * @throws IllegalStateException if {@code targetId} does not exist, {@code expectedVersion}
     *                               mismatches, or the captured subtree is inconsistent
     * @throws SQLException          if a locking query on {@code tx.connection()} fails
     */
    @Override
    public ItemDeleted execute(TxContext tx) throws SQLException {
        Objects.requireNonNull(tx, "tx must not be null");

        Map<UUID, ItemState> stateItems = tx.state().items();
        Map<UUID, ItemState> effectiveItems;

        if (!stateItems.containsKey(targetId)) {
            Optional<ItemState> lockedRoot = UpdateItemCommand.lockSingleItem(tx.connection(), targetId);
            if (lockedRoot.isEmpty()) {
                throw new IllegalStateException(
                        "Cannot delete item: item does not exist with id " + targetId
                );
            }
            Map<UUID, ItemState> allLockedFromDb = lockAllProjectionItems(tx.connection());
            effectiveItems = new LinkedHashMap<>(stateItems);
            effectiveItems.putAll(allLockedFromDb);
            effectiveItems.putIfAbsent(targetId, lockedRoot.get());
        } else {
            List<ItemState> stateSubtree = collectParentFirstSubtree(targetId, stateItems);
            List<UUID> lockOrder = new ArrayList<>(stateSubtree.size());
            for (ItemState node : stateSubtree) {
                lockOrder.add(node.id());
            }
            lockOrder.sort(UuidV7Generator::compareUnsigned);

            Map<UUID, ItemState> lockedFromDb = UpdateItemCommand.lockItemsById(tx.connection(), lockOrder);
            if (lockedFromDb.isEmpty()) {
                effectiveItems = stateItems;
            } else {
                for (UUID expectedId : lockOrder) {
                    if (!lockedFromDb.containsKey(expectedId)) {
                        throw new IllegalStateException(
                                "Subtree projection conflict deleting " + targetId
                                        + ": item " + expectedId
                                        + " exists in state but is missing from items projection"
                        );
                    }
                }
                effectiveItems = new HashMap<>(stateItems);
                effectiveItems.putAll(lockedFromDb);
            }
        }

        List<ItemState> deletedSubtree = collectParentFirstSubtree(targetId, effectiveItems);
        ItemState root = deletedSubtree.getFirst();

        if (expectedVersion != null && root.version() != expectedVersion) {
            throw new IllegalStateException(
                    "Version mismatch deleting item " + targetId + ": expected version "
                            + expectedVersion + ", got " + root.version()
            );
        }

        return new ItemDeleted(
                eventId,
                targetId,
                actorId,
                occurredAt,
                payloadVersion,
                deletedSubtree
        );
    }

    private static List<ItemState> collectParentFirstSubtree(
            UUID rootId,
            Map<UUID, ItemState> allItems
    ) {
        ItemState rawRoot = allItems.get(rootId);
        if (rawRoot == null) {
            throw new IllegalStateException(
                    "Cannot delete item: item does not exist with id " + rootId
            );
        }

        Map<UUID, List<ItemState>> childrenByParent = new HashMap<>();
        for (ItemState candidate : allItems.values()) {
            UUID parentId = candidate.parentId();
            if (parentId != null && !candidate.id().equals(rootId)) {
                childrenByParent.computeIfAbsent(parentId, ignored -> new ArrayList<>()).add(candidate);
            }
        }
        for (List<ItemState> siblings : childrenByParent.values()) {
            siblings.sort(UNSIGNED_ID_ORDER);
        }

        List<ItemState> orderedSubtree = new ArrayList<>();
        Set<UUID> capturedIds = new HashSet<>();
        ArrayDeque<ItemState> queue = new ArrayDeque<>();

        ItemState frozenRoot = CommandFreezer.freezeItemState(rawRoot);
        queue.add(frozenRoot);
        capturedIds.add(frozenRoot.id());

        while (!queue.isEmpty()) {
            ItemState current = queue.removeFirst();
            orderedSubtree.add(current);
            for (ItemState child : childrenByParent.getOrDefault(current.id(), List.of())) {
                if (capturedIds.add(child.id())) {
                    queue.addLast(CommandFreezer.freezeItemState(child));
                }
            }
        }

        if (frozenRoot.parentId() != null && capturedIds.contains(frozenRoot.parentId())) {
            throw new IllegalStateException(
                    "Cannot delete item " + rootId + ": cyclic parent reference involves descendant "
                            + frozenRoot.parentId()
            );
        }

        return orderedSubtree;
    }

    private static Map<UUID, ItemState> lockAllProjectionItems(Connection conn) throws SQLException {
        Map<UUID, ItemState> locked = new LinkedHashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(LOCK_ALL_ITEMS_SQL);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                ItemState item = UpdateItemCommand.mapAndVerifyLockedRow(rs, null);
                locked.put(item.id(), item);
            }
        }
        return locked;
    }
}
