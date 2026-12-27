package com.timetravel.replay.domain.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Sealed domain event contract for all state transitions recorded in the
 * append-only audit log (WBS 2.2).
 *
 * <p>Every permitted implementation is an immutable Java record carrying the
 * shared audit metadata fields and microsecond-truncated UTC timestamp required
 * for MySQL {@code DATETIME(6)} compatibility.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so canonical
 * JSON serialization via {@code CanonicalObjectMapper.get()} emits only the
 * record components in deterministic alphabetical order.
 */
public sealed interface Event permits ItemCreated, ItemUpdated, ItemDeleted {

    /**
     * Returns the unique application-generated event identifier.
     */
    UUID eventId();

    /**
     * Returns the identifier of the primary item targeted by this event.
     */
    UUID targetId();

    /**
     * Returns the non-blank identifier of the actor that initiated this event.
     */
    String actorId();

    /**
     * Returns the UTC timestamp of this event, truncated to microsecond precision.
     */
    Instant occurredAt();

    /**
     * Returns the positive schema version of this event payload.
     */
    int payloadVersion();

    /**
     * Returns the deterministic compensating event that reverses this event's
     * state transition (WBS 2.4).
     *
     * <p>Implementations preserve {@code eventId}, {@code targetId},
     * {@code actorId}, {@code payloadVersion}, and the microsecond-truncated
     * {@code occurredAt} timestamp without reading any clock, performing I/O,
     * or using randomness.
     *
     * @return compensating {@link Event} that restores the prior state
     * @throws UnsupportedOperationException if this event cannot be reversed by
     *                                       a single {@link Event}
     */
    Event inverse();
}
