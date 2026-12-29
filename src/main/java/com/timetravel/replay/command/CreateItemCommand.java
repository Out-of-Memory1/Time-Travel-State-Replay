package com.timetravel.replay.command;

import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.state.ItemState;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Concrete deterministic command that validates and emits an {@link ItemCreated}
 * domain event within a caller-managed {@link TxContext} (WBS 4.3).
 *
 * <p>Invariants enforced:
 * <ul>
 *     <li><strong>Creation-time deterministic freezing:</strong> {@code commandId},
 *         {@code actorId} ({@code VARCHAR(64)}), RFC 9562 UUIDv7 {@code eventId} and
 *         {@code itemId}, optional {@code parentId}, {@code name} ({@code VARCHAR(255)}),
 *         normalized {@link BigDecimal} {@code amount}, unmodifiable {@code tags} and
 *         key-sorted {@code attributes}, UTC microsecond {@code occurredAt}
 *         ({@code DATETIME(6)}), and {@code SMALLINT} {@code payloadVersion} are
 *         validated and frozen at construction/capture time via {@link CommandFreezer}
 *         and {@link UuidV7Generator}.</li>
 *     <li><strong>Locking precondition checks:</strong> {@link #execute(TxContext)}
 *         acquires {@code SELECT ... FOR UPDATE} locks on {@code items} in ascending
 *         unsigned {@code BINARY(16)} primary-key order (covering {@code itemId} and
 *         any non-null {@code parentId}), rejects duplicate item IDs and missing parent
 *         references against both locked projection rows and {@link TxContext#state()},
 *         and never commits, rolls back, or closes {@link TxContext#connection()}.</li>
 *     <li><strong>Canonical accessor convention:</strong> declares no {@code get*} or
 *         {@code is*} helper methods.</li>
 * </ul>
 *
 * @param commandId      unique idempotency key mapped to {@code audit_log.command_id}
 * @param actorId        non-blank actor identifier ({@code <= 64} chars)
 * @param eventId        app-generated RFC 9562 UUIDv7 identifier for the emitted {@link ItemCreated}
 * @param itemId         app-generated RFC 9562 UUIDv7 identifier for the new item
 * @param parentId       optional parent item identifier; {@code null} for root items
 * @param name           non-blank item name ({@code <= 255} chars)
 * @param amount         frozen {@link BigDecimal} amount preserving exact scale
 * @param tags           immutable list of non-null tag strings
 * @param attributes     immutable key-sorted map of non-null attribute pairs
 * @param occurredAt     frozen UTC timestamp truncated to microseconds within MySQL {@code DATETIME(6)} bounds
 * @param payloadVersion positive schema payload version fitting MySQL {@code SMALLINT} ({@code [1, 32767]})
 */
public record CreateItemCommand(
        UUID commandId,
        String actorId,
        UUID eventId,
        UUID itemId,
        UUID parentId,
        String name,
        BigDecimal amount,
        List<String> tags,
        Map<String, String> attributes,
        Instant occurredAt,
        int payloadVersion
) implements Command {

    /**
     * Default event schema payload version ({@code 1}).
     */
    public static final int DEFAULT_PAYLOAD_VERSION = 1;

    /**
     * Initial optimistic concurrency version assigned to newly created items ({@code 0L}).
     */
    public static final long INITIAL_VERSION = 0L;

    static final String LOCK_ITEM_SQL =
            "SELECT id, name, payload, version, updated_at FROM items WHERE id = ? FOR UPDATE";

    public CreateItemCommand {
        commandId = CommandFreezer.freezeCommandId(commandId);
        actorId = CommandFreezer.freezeActorId(actorId);
        eventId = UuidV7Generator.requireValidV7(eventId);
        itemId = UuidV7Generator.requireValidV7(itemId);
        if (parentId != null && itemId.equals(parentId)) {
            throw new IllegalArgumentException(
                    "itemId must not reference itself as parentId: " + itemId
            );
        }
        name = CommandFreezer.freezeItemName(name);
        amount = CommandFreezer.freezeDecimal(amount, "amount");
        tags = CommandFreezer.freezeTags(tags);
        attributes = CommandFreezer.freezeAttributes(attributes);
        occurredAt = CommandFreezer.freezeInstant(occurredAt);
        validatePayloadVersion(payloadVersion);
    }

    /**
     * Creates a {@link CreateItemCommand} using {@link #DEFAULT_PAYLOAD_VERSION}.
     */
    public CreateItemCommand(
            UUID commandId,
            String actorId,
            UUID eventId,
            UUID itemId,
            UUID parentId,
            String name,
            BigDecimal amount,
            List<String> tags,
            Map<String, String> attributes,
            Instant occurredAt
    ) {
        this(
                commandId,
                actorId,
                eventId,
                itemId,
                parentId,
                name,
                amount,
                tags,
                attributes,
                occurredAt,
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Captures and freezes a {@link CreateItemCommand} with an explicit idempotency
     * {@code commandId}, minting RFC 9562 UUIDv7 {@code itemId} and {@code eventId}
     * and UTC microsecond {@code occurredAt} atomically from {@code freezer}.
     */
    public static CreateItemCommand capture(
            CommandFreezer freezer,
            UUID commandId,
            String actorId,
            UUID parentId,
            String name,
            BigDecimal amount,
            List<String> tags,
            Map<String, String> attributes
    ) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        UUID validCommandId = CommandFreezer.freezeCommandId(commandId);
        String validActorId = CommandFreezer.freezeActorId(actorId);
        String validName = CommandFreezer.freezeItemName(name);
        BigDecimal frozenAmount = CommandFreezer.freezeDecimal(amount, "amount");
        List<String> frozenTags = CommandFreezer.freezeTags(tags);
        Map<String, String> frozenAttributes = CommandFreezer.freezeAttributes(attributes);

        UUID itemId;
        UUID eventId;
        Instant occurredAt;
        synchronized (freezer.uuidGenerator()) {
            Instant now = Objects.requireNonNull(freezer.clock().instant(), "clock.instant() must not be null");
            occurredAt = CommandFreezer.freezeInstant(now);
            itemId = freezer.uuidGenerator().nextUuidAt(now);
            if (parentId != null && itemId.equals(parentId)) {
                itemId = freezer.uuidGenerator().nextUuidAt(now);
            }
            eventId = freezer.uuidGenerator().nextUuidAt(now);
        }

        return new CreateItemCommand(
                validCommandId,
                validActorId,
                eventId,
                itemId,
                parentId,
                validName,
                frozenAmount,
                frozenTags,
                frozenAttributes,
                occurredAt,
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Captures and freezes a root {@link CreateItemCommand} ({@code parentId == null},
     * empty {@code tags} and {@code attributes}) with an explicit {@code commandId}.
     */
    public static CreateItemCommand capture(
            CommandFreezer freezer,
            UUID commandId,
            String actorId,
            String name,
            BigDecimal amount
    ) {
        return capture(freezer, commandId, actorId, null, name, amount, List.of(), Map.of());
    }

    /**
     * Captures and freezes a {@link CreateItemCommand}, minting {@code commandId},
     * {@code itemId}, {@code eventId}, and UTC microsecond {@code occurredAt}
     * atomically from {@code freezer}.
     */
    public static CreateItemCommand capture(
            CommandFreezer freezer,
            String actorId,
            UUID parentId,
            String name,
            BigDecimal amount,
            List<String> tags,
            Map<String, String> attributes
    ) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        String validActorId = CommandFreezer.freezeActorId(actorId);
        String validName = CommandFreezer.freezeItemName(name);
        BigDecimal frozenAmount = CommandFreezer.freezeDecimal(amount, "amount");
        List<String> frozenTags = CommandFreezer.freezeTags(tags);
        Map<String, String> frozenAttributes = CommandFreezer.freezeAttributes(attributes);

        UUID commandId;
        UUID itemId;
        UUID eventId;
        Instant occurredAt;
        synchronized (freezer.uuidGenerator()) {
            Instant now = Objects.requireNonNull(freezer.clock().instant(), "clock.instant() must not be null");
            occurredAt = CommandFreezer.freezeInstant(now);
            commandId = freezer.uuidGenerator().nextUuidAt(now);
            itemId = freezer.uuidGenerator().nextUuidAt(now);
            if (parentId != null && itemId.equals(parentId)) {
                itemId = freezer.uuidGenerator().nextUuidAt(now);
            }
            eventId = freezer.uuidGenerator().nextUuidAt(now);
        }

        return new CreateItemCommand(
                commandId,
                validActorId,
                eventId,
                itemId,
                parentId,
                validName,
                frozenAmount,
                frozenTags,
                frozenAttributes,
                occurredAt,
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Captures and freezes a root {@link CreateItemCommand} ({@code parentId == null},
     * empty {@code tags} and {@code attributes}), minting {@code commandId},
     * {@code itemId}, {@code eventId}, and {@code occurredAt} from {@code freezer}.
     */
    public static CreateItemCommand capture(
            CommandFreezer freezer,
            String actorId,
            String name,
            BigDecimal amount
    ) {
        return capture(freezer, actorId, null, name, amount, List.of(), Map.of());
    }

    /**
     * Locks {@code itemId} (and {@code parentId} when non-null) in ascending unsigned
     * {@code BINARY(16)} primary-key order on {@link TxContext#connection()}, verifies
     * that {@code itemId} does not already exist and that any non-null {@code parentId}
     * exists, and returns the deterministic {@link ItemCreated} event without
     * committing, rolling back, or closing the connection.
     *
     * @param tx active transaction context
     * @return immutable {@link ItemCreated} domain event
     * @throws NullPointerException  if {@code tx} is {@code null}
     * @throws IllegalStateException if {@code itemId} already exists or {@code parentId} does not exist
     * @throws SQLException          if a locking query on {@code tx.connection()} fails
     */
    @Override
    public ItemCreated execute(TxContext tx) throws SQLException {
        Objects.requireNonNull(tx, "tx must not be null");

        List<UUID> idsToLock = new ArrayList<>(parentId == null ? 1 : 2);
        idsToLock.add(itemId);
        if (parentId != null) {
            idsToLock.add(parentId);
            idsToLock.sort(UuidV7Generator::compareUnsigned);
        }

        Set<UUID> lockedExistingIds = lockExistingIds(tx.connection(), idsToLock);

        if (lockedExistingIds.contains(itemId) || tx.state().findItem(itemId).isPresent()) {
            throw new IllegalStateException(
                    "Cannot create item: item already exists with id " + itemId
            );
        }

        if (parentId != null
                && !lockedExistingIds.contains(parentId)
                && tx.state().findItem(parentId).isEmpty()) {
            throw new IllegalStateException(
                    "Cannot create item " + itemId + ": parent item does not exist with id " + parentId
            );
        }

        ItemState createdItem = new ItemState(
                itemId,
                parentId,
                name,
                amount,
                tags,
                attributes,
                INITIAL_VERSION,
                occurredAt
        );
        return new ItemCreated(
                eventId,
                itemId,
                actorId,
                occurredAt,
                payloadVersion,
                createdItem
        );
    }

    static void validatePayloadVersion(int payloadVersion) {
        if (payloadVersion < 1 || payloadVersion > Short.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "payloadVersion must fit MySQL SMALLINT [1, " + Short.MAX_VALUE
                            + "], got: " + payloadVersion
            );
        }
    }

    private static Set<UUID> lockExistingIds(Connection conn, List<UUID> sortedIds) throws SQLException {
        Set<UUID> existing = new HashSet<>(sortedIds.size());
        try (PreparedStatement ps = conn.prepareStatement(LOCK_ITEM_SQL)) {
            for (UUID id : sortedIds) {
                ps.setBytes(1, UuidV7Generator.toBytes(id));
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        byte[] rawId = rs.getBytes(1);
                        if (rawId != null) {
                            UUID storedId = UuidV7Generator.fromBytes(rawId);
                            if (!id.equals(storedId)) {
                                throw new IllegalStateException(
                                        "Projected items.id mismatch under FOR UPDATE lock: requested "
                                                + id + ", got " + storedId
                                );
                            }
                        }
                        existing.add(id);
                    }
                }
            }
        }
        return existing;
    }
}
