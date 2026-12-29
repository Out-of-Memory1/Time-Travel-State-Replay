package com.timetravel.replay.command;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.serialization.CanonicalObjectMapper;

import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;

/**
 * Concrete deterministic command that captures the live pre-image under lock,
 * validates preconditions and optional optimistic concurrency bounds, and emits
 * an {@link ItemUpdated} domain event within a caller-managed {@link TxContext}
 * (WBS 4.3).
 *
 * <p>Invariants enforced:
 * <ul>
 *     <li><strong>Creation-time deterministic freezing:</strong> {@code commandId},
 *         {@code actorId} ({@code VARCHAR(64)}), RFC 9562 UUIDv7 {@code eventId},
 *         non-null {@code targetId}, optional non-negative {@code expectedVersion},
 *         parent-retention / explicit {@code parentId} intent, {@code name}
 *         ({@code VARCHAR(255)}), normalized {@link BigDecimal} {@code amount},
 *         unmodifiable {@code tags} and key-sorted {@code attributes}, UTC microsecond
 *         {@code occurredAt} ({@code DATETIME(6)}), and {@code SMALLINT}
 *         {@code payloadVersion} are validated and frozen at construction/capture time.</li>
 *     <li><strong>Execution-time pre-image capture under lock:</strong>
 *         {@link #execute(TxContext)} issues {@code SELECT ... FOR UPDATE} on
 *         {@code items} in ascending unsigned {@code BINARY(16)} primary-key order
 *         so {@link ItemUpdated#before()} reflects the live in-transaction row
 *         (falling back to {@link TxContext#state()} when the optional read projection
 *         is unpopulated), checks {@code expectedVersion} when provided, prevents
 *         missing-parent and cyclic reparenting hazards, increments {@code version} by
 *         {@code +1}, and never commits, rolls back, or closes
 *         {@link TxContext#connection()}.</li>
 *     <li><strong>Canonical accessor convention:</strong> declares no {@code get*} or
 *         {@code is*} helper methods.</li>
 * </ul>
 *
 * @param commandId       unique idempotency key mapped to {@code audit_log.command_id}
 * @param actorId         non-blank actor identifier ({@code <= 64} chars)
 * @param eventId         app-generated RFC 9562 UUIDv7 identifier for the emitted {@link ItemUpdated}
 * @param targetId        identifier of the existing item to update
 * @param expectedVersion optional expected pre-update version ({@code >= 0}), or {@code null} to accept live locked version
 * @param retainParent    {@code true} to preserve {@code before.parentId()}; {@code false} to apply {@code parentId}
 * @param parentId        explicit post-update parent identifier when {@code retainParent} is {@code false}; must be {@code null} when {@code retainParent} is {@code true}
 * @param name            non-blank updated item name ({@code <= 255} chars)
 * @param amount          frozen updated {@link BigDecimal} amount preserving exact scale
 * @param tags            immutable list of non-null updated tag strings
 * @param attributes      immutable key-sorted map of non-null updated attribute pairs
 * @param occurredAt      frozen UTC timestamp truncated to microseconds within MySQL {@code DATETIME(6)} bounds
 * @param payloadVersion  positive schema payload version fitting MySQL {@code SMALLINT} ({@code [1, 32767]})
 */
public record UpdateItemCommand(
        UUID commandId,
        String actorId,
        UUID eventId,
        UUID targetId,
        Long expectedVersion,
        boolean retainParent,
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
    public static final int DEFAULT_PAYLOAD_VERSION = CreateItemCommand.DEFAULT_PAYLOAD_VERSION;

    private static final TimeZone UTC_TIME_ZONE = TimeZone.getTimeZone(ZoneOffset.UTC);
    private static final ObjectReader STRICT_ITEM_READER = CanonicalObjectMapper.get()
            .readerFor(ItemState.class)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private static final int COL_ID = 1;
    private static final int COL_NAME = 2;
    private static final int COL_PAYLOAD = 3;
    private static final int COL_VERSION = 4;
    private static final int COL_UPDATED_AT = 5;

    public UpdateItemCommand {
        commandId = CommandFreezer.freezeCommandId(commandId);
        actorId = CommandFreezer.freezeActorId(actorId);
        eventId = UuidV7Generator.requireValidV7(eventId);
        targetId = CommandFreezer.freezeUuid(targetId, "targetId");
        validateExpectedVersion(expectedVersion);
        if (retainParent && parentId != null) {
            throw new IllegalArgumentException(
                    "parentId must be null when retainParent is true, got: " + parentId
            );
        }
        if (!retainParent && parentId != null && targetId.equals(parentId)) {
            throw new IllegalArgumentException(
                    "targetId must not reference itself as parentId: " + targetId
            );
        }
        name = CommandFreezer.freezeItemName(name);
        amount = CommandFreezer.freezeDecimal(amount, "amount");
        tags = CommandFreezer.freezeTags(tags);
        attributes = CommandFreezer.freezeAttributes(attributes);
        occurredAt = CommandFreezer.freezeInstant(occurredAt);
        CreateItemCommand.validatePayloadVersion(payloadVersion);
    }

    /**
     * Creates an {@link UpdateItemCommand} that preserves the target item's existing
     * {@code parentId} and uses {@link #DEFAULT_PAYLOAD_VERSION}.
     */
    public UpdateItemCommand(
            UUID commandId,
            String actorId,
            UUID eventId,
            UUID targetId,
            Long expectedVersion,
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
                targetId,
                expectedVersion,
                true,
                null,
                name,
                amount,
                tags,
                attributes,
                occurredAt,
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Creates an {@link UpdateItemCommand} that explicitly sets the post-update
     * {@code parentId} (nullable for root items) and uses {@link #DEFAULT_PAYLOAD_VERSION}.
     */
    public UpdateItemCommand(
            UUID commandId,
            String actorId,
            UUID eventId,
            UUID targetId,
            Long expectedVersion,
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
                targetId,
                expectedVersion,
                false,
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
     * Captures and freezes an {@link UpdateItemCommand} (preserving the target item's
     * current {@code parentId}) with an explicit {@code commandId}, minting RFC 9562
     * UUIDv7 {@code eventId} and UTC microsecond {@code occurredAt} atomically from
     * {@code freezer}.
     */
    public static UpdateItemCommand capture(
            CommandFreezer freezer,
            UUID commandId,
            String actorId,
            UUID targetId,
            Long expectedVersion,
            String name,
            BigDecimal amount,
            List<String> tags,
            Map<String, String> attributes
    ) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        UUID validCommandId = CommandFreezer.freezeCommandId(commandId);
        String validActorId = CommandFreezer.freezeActorId(actorId);
        UUID validTargetId = CommandFreezer.freezeUuid(targetId, "targetId");
        validateExpectedVersion(expectedVersion);
        String validName = CommandFreezer.freezeItemName(name);
        BigDecimal frozenAmount = CommandFreezer.freezeDecimal(amount, "amount");
        List<String> frozenTags = CommandFreezer.freezeTags(tags);
        Map<String, String> frozenAttributes = CommandFreezer.freezeAttributes(attributes);

        CommandFreezer.FrozenIdentity eventIdentity = freezer.nextIdentity();
        return new UpdateItemCommand(
                validCommandId,
                validActorId,
                eventIdentity.id(),
                validTargetId,
                expectedVersion,
                true,
                null,
                validName,
                frozenAmount,
                frozenTags,
                frozenAttributes,
                eventIdentity.frozenAt(),
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Captures and freezes an {@link UpdateItemCommand} (preserving the target item's
     * current {@code parentId}), minting {@code commandId}, {@code eventId}, and UTC
     * microsecond {@code occurredAt} atomically from {@code freezer}.
     */
    public static UpdateItemCommand capture(
            CommandFreezer freezer,
            String actorId,
            UUID targetId,
            Long expectedVersion,
            String name,
            BigDecimal amount,
            List<String> tags,
            Map<String, String> attributes
    ) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        String validActorId = CommandFreezer.freezeActorId(actorId);
        UUID validTargetId = CommandFreezer.freezeUuid(targetId, "targetId");
        validateExpectedVersion(expectedVersion);
        String validName = CommandFreezer.freezeItemName(name);
        BigDecimal frozenAmount = CommandFreezer.freezeDecimal(amount, "amount");
        List<String> frozenTags = CommandFreezer.freezeTags(tags);
        Map<String, String> frozenAttributes = CommandFreezer.freezeAttributes(attributes);

        UUID commandId;
        UUID eventId;
        Instant occurredAt;
        synchronized (freezer.uuidGenerator()) {
            Instant now = Objects.requireNonNull(freezer.clock().instant(), "clock.instant() must not be null");
            occurredAt = CommandFreezer.freezeInstant(now);
            commandId = freezer.uuidGenerator().nextUuidAt(now);
            eventId = freezer.uuidGenerator().nextUuidAt(now);
        }

        return new UpdateItemCommand(
                commandId,
                validActorId,
                eventId,
                validTargetId,
                expectedVersion,
                true,
                null,
                validName,
                frozenAmount,
                frozenTags,
                frozenAttributes,
                occurredAt,
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Captures and freezes an {@link UpdateItemCommand} that explicitly sets the
     * post-update {@code parentId} (nullable to promote the item to a root) with an
     * explicit {@code commandId}.
     */
    public static UpdateItemCommand captureWithParent(
            CommandFreezer freezer,
            UUID commandId,
            String actorId,
            UUID targetId,
            Long expectedVersion,
            UUID parentId,
            String name,
            BigDecimal amount,
            List<String> tags,
            Map<String, String> attributes
    ) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        UUID validCommandId = CommandFreezer.freezeCommandId(commandId);
        String validActorId = CommandFreezer.freezeActorId(actorId);
        UUID validTargetId = CommandFreezer.freezeUuid(targetId, "targetId");
        validateExpectedVersion(expectedVersion);
        if (parentId != null && validTargetId.equals(parentId)) {
            throw new IllegalArgumentException(
                    "targetId must not reference itself as parentId: " + validTargetId
            );
        }
        String validName = CommandFreezer.freezeItemName(name);
        BigDecimal frozenAmount = CommandFreezer.freezeDecimal(amount, "amount");
        List<String> frozenTags = CommandFreezer.freezeTags(tags);
        Map<String, String> frozenAttributes = CommandFreezer.freezeAttributes(attributes);

        CommandFreezer.FrozenIdentity eventIdentity = freezer.nextIdentity();
        return new UpdateItemCommand(
                validCommandId,
                validActorId,
                eventIdentity.id(),
                validTargetId,
                expectedVersion,
                false,
                parentId,
                validName,
                frozenAmount,
                frozenTags,
                frozenAttributes,
                eventIdentity.frozenAt(),
                DEFAULT_PAYLOAD_VERSION
        );
    }

    /**
     * Captures and freezes an {@link UpdateItemCommand} that explicitly sets the
     * post-update {@code parentId} (nullable to promote the item to a root), minting
     * {@code commandId}, {@code eventId}, and UTC microsecond {@code occurredAt}
     * atomically from {@code freezer}.
     */
    public static UpdateItemCommand captureWithParent(
            CommandFreezer freezer,
            String actorId,
            UUID targetId,
            Long expectedVersion,
            UUID parentId,
            String name,
            BigDecimal amount,
            List<String> tags,
            Map<String, String> attributes
    ) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        String validActorId = CommandFreezer.freezeActorId(actorId);
        UUID validTargetId = CommandFreezer.freezeUuid(targetId, "targetId");
        validateExpectedVersion(expectedVersion);
        if (parentId != null && validTargetId.equals(parentId)) {
            throw new IllegalArgumentException(
                    "targetId must not reference itself as parentId: " + validTargetId
            );
        }
        String validName = CommandFreezer.freezeItemName(name);
        BigDecimal frozenAmount = CommandFreezer.freezeDecimal(amount, "amount");
        List<String> frozenTags = CommandFreezer.freezeTags(tags);
        Map<String, String> frozenAttributes = CommandFreezer.freezeAttributes(attributes);

        UUID commandId;
        UUID eventId;
        Instant occurredAt;
        synchronized (freezer.uuidGenerator()) {
            Instant now = Objects.requireNonNull(freezer.clock().instant(), "clock.instant() must not be null");
            occurredAt = CommandFreezer.freezeInstant(now);
            commandId = freezer.uuidGenerator().nextUuidAt(now);
            eventId = freezer.uuidGenerator().nextUuidAt(now);
        }

        return new UpdateItemCommand(
                commandId,
                validActorId,
                eventId,
                validTargetId,
                expectedVersion,
                false,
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
     * Acquires {@code SELECT ... FOR UPDATE} locks on {@code targetId} (and any
     * explicit non-null {@code parentId}) in ascending unsigned {@code BINARY(16)}
     * primary-key order, captures the live {@code before} snapshot, checks
     * {@code expectedVersion} and parent hierarchy invariants, and returns the
     * deterministic {@link ItemUpdated} event without committing, rolling back, or
     * closing {@link TxContext#connection()}.
     *
     * @param tx active transaction context
     * @return immutable {@link ItemUpdated} domain event
     * @throws NullPointerException  if {@code tx} is {@code null}
     * @throws IllegalStateException if {@code targetId} is missing, {@code expectedVersion}
     *                               mismatches, {@code parentId} is missing, reparenting
     *                               would introduce a cycle, or version overflows
     * @throws SQLException          if a locking query on {@code tx.connection()} fails
     */
    @Override
    public ItemUpdated execute(TxContext tx) throws SQLException {
        Objects.requireNonNull(tx, "tx must not be null");

        List<UUID> idsToLock = new ArrayList<>(!retainParent && parentId != null ? 2 : 1);
        idsToLock.add(targetId);
        if (!retainParent && parentId != null) {
            idsToLock.add(parentId);
            idsToLock.sort(UuidV7Generator::compareUnsigned);
        }

        Map<UUID, ItemState> lockedRows = lockItemsById(tx.connection(), idsToLock);

        ItemState rawBefore = lockedRows.get(targetId);
        if (rawBefore == null) {
            rawBefore = tx.state().findItem(targetId).orElse(null);
        }
        if (rawBefore == null) {
            throw new IllegalStateException(
                    "Cannot update item: item does not exist with id " + targetId
            );
        }
        ItemState before = CommandFreezer.freezeItemState(rawBefore);

        if (expectedVersion != null && before.version() != expectedVersion) {
            throw new IllegalStateException(
                    "Version mismatch updating item " + targetId + ": expected version "
                            + expectedVersion + ", got " + before.version()
            );
        }

        UUID effectiveParentId = retainParent ? before.parentId() : parentId;
        if (targetId.equals(effectiveParentId)) {
            throw new IllegalStateException(
                    "Item " + targetId + " must not reference itself as parentId"
            );
        }

        if (!retainParent && parentId != null) {
            ItemState parent = resolveItem(tx, lockedRows, parentId);
            if (parent == null) {
                throw new IllegalStateException(
                        "Cannot update item " + targetId + ": parent item does not exist with id " + parentId
                );
            }
            verifyNoReparentCycle(tx, lockedRows, parent);
        }

        if (before.version() == Long.MAX_VALUE) {
            throw new IllegalStateException(
                    "Item version overflow updating item " + targetId
            );
        }
        long nextVersion = before.version() + 1L;

        ItemState after = new ItemState(
                targetId,
                effectiveParentId,
                name,
                amount,
                tags,
                attributes,
                nextVersion,
                occurredAt
        );

        return new ItemUpdated(
                eventId,
                targetId,
                actorId,
                occurredAt,
                payloadVersion,
                before,
                after
        );
    }

    static void validateExpectedVersion(Long expectedVersion) {
        if (expectedVersion != null && expectedVersion < 0L) {
            throw new IllegalArgumentException(
                    "expectedVersion must be >= 0 when specified, got: " + expectedVersion
            );
        }
    }

    static Map<UUID, ItemState> lockItemsById(Connection conn, List<UUID> sortedIds) throws SQLException {
        Map<UUID, ItemState> locked = new LinkedHashMap<>(sortedIds.size());
        try (PreparedStatement ps = conn.prepareStatement(CreateItemCommand.LOCK_ITEM_SQL)) {
            for (UUID id : sortedIds) {
                ps.setBytes(1, UuidV7Generator.toBytes(id));
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        locked.put(id, mapAndVerifyLockedRow(rs, id));
                    }
                }
            }
        }
        return locked;
    }

    static Optional<ItemState> lockSingleItem(Connection conn, UUID id) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(CreateItemCommand.LOCK_ITEM_SQL)) {
            ps.setBytes(1, UuidV7Generator.toBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(mapAndVerifyLockedRow(rs, id));
            }
        }
    }

    static ItemState mapAndVerifyLockedRow(ResultSet rs, UUID expectedId) throws SQLException {
        byte[] idBytes = rs.getBytes(COL_ID);
        if (idBytes == null) {
            throw new IllegalStateException(
                    "Projected items.id must not be NULL for expected id " + expectedId
            );
        }
        UUID storedId = UuidV7Generator.fromBytes(idBytes);
        if (expectedId != null && !expectedId.equals(storedId)) {
            throw new IllegalStateException(
                    "Projected items.id mismatch: requested " + expectedId + ", got " + storedId
            );
        }

        String storedName = rs.getString(COL_NAME);
        if (storedName == null || storedName.isBlank()) {
            throw new IllegalStateException(
                    "Projected items.name must not be NULL or blank for id " + storedId
            );
        }

        String rawPayload = rs.getString(COL_PAYLOAD);
        if (rawPayload == null || rawPayload.isBlank()) {
            throw new IllegalStateException(
                    "Projected items.payload must not be NULL or blank for id " + storedId
            );
        }

        long storedVersion = rs.getLong(COL_VERSION);
        if (rs.wasNull() || storedVersion < 0L) {
            throw new IllegalStateException(
                    "Projected items.version must be non-negative for id " + storedId
                            + ", got: " + (rs.wasNull() ? "NULL" : storedVersion)
            );
        }

        Timestamp updatedAtTs = rs.getTimestamp(COL_UPDATED_AT, Calendar.getInstance(UTC_TIME_ZONE));
        if (updatedAtTs == null) {
            throw new IllegalStateException(
                    "Projected items.updated_at must not be NULL for id " + storedId
            );
        }
        Instant storedUpdatedAt = updatedAtTs.toInstant().truncatedTo(ChronoUnit.MICROS);

        ItemState deserialized;
        try {
            deserialized = STRICT_ITEM_READER.readValue(rawPayload);
        } catch (IOException | RuntimeException e) {
            throw new IllegalStateException(
                    "Failed to deserialize items.payload into ItemState for id " + storedId
                            + ": " + e.getMessage(),
                    e
            );
        }

        if (deserialized == null) {
            throw new IllegalStateException(
                    "Deserialized ItemState from items.payload must not be null for id " + storedId
            );
        }
        if (!storedId.equals(deserialized.id())) {
            throw new IllegalStateException(
                    "Projected items.id (" + storedId
                            + ") does not match payload ItemState.id() (" + deserialized.id() + ")"
            );
        }
        if (!storedName.equals(deserialized.name())) {
            throw new IllegalStateException(
                    "Projected items.name ('" + storedName
                            + "') does not match payload ItemState.name() ('" + deserialized.name()
                            + "') for id " + storedId
            );
        }
        if (storedVersion != deserialized.version()) {
            throw new IllegalStateException(
                    "Projected items.version (" + storedVersion
                            + ") does not match payload ItemState.version() (" + deserialized.version()
                            + ") for id " + storedId
            );
        }
        if (!storedUpdatedAt.equals(deserialized.updatedAt())) {
            throw new IllegalStateException(
                    "Projected items.updated_at (" + storedUpdatedAt
                            + ") does not match payload ItemState.updatedAt() (" + deserialized.updatedAt()
                            + ") for id " + storedId
            );
        }

        return CommandFreezer.freezeItemState(deserialized);
    }

    private ItemState resolveItem(
            TxContext tx,
            Map<UUID, ItemState> lockedRows,
            UUID id
    ) throws SQLException {
        ItemState fromLocked = lockedRows.get(id);
        if (fromLocked != null) {
            return fromLocked;
        }
        Optional<ItemState> fromState = tx.state().findItem(id);
        if (fromState.isPresent()) {
            return fromState.get();
        }
        if (tx.state().items().isEmpty() && !lockedRows.isEmpty()) {
            Optional<ItemState> lockedOnDemand = lockSingleItem(tx.connection(), id);
            lockedOnDemand.ifPresent(found -> lockedRows.put(id, found));
            return lockedOnDemand.orElse(null);
        }
        return null;
    }

    private void verifyNoReparentCycle(
            TxContext tx,
            Map<UUID, ItemState> lockedRows,
            ItemState newParent
    ) throws SQLException {
        Set<UUID> visitedAncestors = new HashSet<>();
        visitedAncestors.add(newParent.id());
        UUID cursor = newParent.parentId();

        while (cursor != null) {
            if (targetId.equals(cursor)) {
                throw new IllegalStateException(
                        "Cannot reparent item " + targetId + " under its own descendant " + newParent.id()
                );
            }
            if (!visitedAncestors.add(cursor)) {
                throw new IllegalStateException(
                        "Detected existing parent cycle in hierarchy at item " + cursor
                );
            }
            ItemState ancestor = resolveItem(tx, lockedRows, cursor);
            cursor = ancestor == null ? null : ancestor.parentId();
        }
    }
}
