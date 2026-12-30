package com.timetravel.replay.engine;

import com.timetravel.replay.command.CommandFreezer;
import com.timetravel.replay.command.UuidV7Generator;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable, deterministically frozen request to undo the latest eligible
 * {@code audit_log} entry by appending a compensating {@code UNDO} row (WBS 5.4).
 *
 * <p>All fields are validated and frozen at creation/capture time:
 * <ul>
 *     <li>{@code commandId}: non-null idempotency key mapped to {@code audit_log.command_id UNIQUE}</li>
 *     <li>{@code actorId}: non-null, non-blank actor identifier ({@code <= 64} chars)</li>
 *     <li>{@code eventId}: RFC 9562 UUIDv7 identifier stamped onto the compensating event</li>
 *     <li>{@code occurredAt}: UTC timestamp truncated to {@code ChronoUnit.MICROS} within
 *         MySQL {@code DATETIME(6)} bounds</li>
 * </ul>
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared.
 *
 * @param commandId  unique idempotency key for this undo operation
 * @param actorId    non-blank identifier of the actor initiating the undo ({@code <= 64} chars)
 * @param eventId    app-generated RFC 9562 UUIDv7 identifier for the compensating event
 * @param occurredAt frozen UTC timestamp truncated to microseconds within MySQL {@code DATETIME(6)} bounds
 */
public record UndoRequest(
        UUID commandId,
        String actorId,
        UUID eventId,
        Instant occurredAt
) {

    public UndoRequest {
        commandId = CommandFreezer.freezeCommandId(commandId);
        actorId = CommandFreezer.freezeActorId(actorId);
        eventId = UuidV7Generator.requireValidV7(eventId);
        occurredAt = CommandFreezer.freezeInstant(occurredAt);
    }

    /**
     * Captures and freezes an {@link UndoRequest}, minting {@code commandId},
     * {@code eventId}, and UTC microsecond {@code occurredAt} atomically under
     * {@code freezer}'s generator monitor (with {@code eventId} and {@code occurredAt}
     * taken from a single {@link CommandFreezer#nextIdentity()} clock observation).
     *
     * @throws NullPointerException     if {@code freezer} or {@code freezer.clock().instant()} is {@code null}
     * @throws IllegalArgumentException if {@code actorId} is null/blank/too long or timestamp is out of bounds
     */
    public static UndoRequest capture(CommandFreezer freezer, String actorId) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        String validActorId = CommandFreezer.freezeActorId(actorId);

        UUID commandId;
        CommandFreezer.FrozenIdentity eventIdentity;
        synchronized (freezer.uuidGenerator()) {
            commandId = freezer.nextUuid();
            eventIdentity = freezer.nextIdentity();
        }

        return new UndoRequest(commandId, validActorId, eventIdentity.id(), eventIdentity.frozenAt());
    }

    /**
     * Captures and freezes an {@link UndoRequest} using an explicit idempotency
     * {@code commandId}, atomically minting {@code eventId} and UTC microsecond
     * {@code occurredAt} via {@link CommandFreezer#nextIdentity()}.
     *
     * @throws NullPointerException     if {@code freezer} or {@code commandId} is {@code null}
     * @throws IllegalArgumentException if {@code actorId} is null/blank/too long or timestamp is out of bounds
     */
    public static UndoRequest capture(CommandFreezer freezer, UUID commandId, String actorId) {
        Objects.requireNonNull(freezer, "freezer must not be null");
        UUID validCommandId = CommandFreezer.freezeCommandId(commandId);
        String validActorId = CommandFreezer.freezeActorId(actorId);
        CommandFreezer.FrozenIdentity identity = freezer.nextIdentity();
        return new UndoRequest(validCommandId, validActorId, identity.id(), identity.frozenAt());
    }
}
