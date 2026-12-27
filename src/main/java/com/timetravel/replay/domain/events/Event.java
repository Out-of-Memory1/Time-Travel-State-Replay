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
}
