package com.timetravel.replay.domain.events;

import com.timetravel.replay.domain.state.ItemState;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable event recording an update to a single item, capturing both its
 * pre-image and post-image snapshots (WBS 2.2).
 *
 * @param eventId        unique event identifier
 * @param targetId       identifier of the updated item; must match both {@code before.id()} and {@code after.id()}
 * @param actorId        non-blank identifier of the actor performing the update
 * @param occurredAt     UTC timestamp truncated to microsecond precision
 * @param payloadVersion positive payload schema version ({@code >= 1})
 * @param before         immutable pre-image snapshot of the item before the update
 * @param after          immutable post-image snapshot of the item after the update
 */
public record ItemUpdated(
        UUID eventId,
        UUID targetId,
        String actorId,
        Instant occurredAt,
        int payloadVersion,
        ItemState before,
        ItemState after
) implements Event {

    public ItemUpdated {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(targetId, "targetId must not be null");
        if (actorId == null || actorId.isBlank()) {
            throw new IllegalArgumentException("actorId must not be null or blank");
        }
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        if (payloadVersion < 1) {
            throw new IllegalArgumentException("payloadVersion must be >= 1, got: " + payloadVersion);
        }
        Objects.requireNonNull(before, "before must not be null");
        Objects.requireNonNull(after, "after must not be null");
        if (!targetId.equals(before.id())) {
            throw new IllegalArgumentException(
                    "targetId (" + targetId + ") must match before.id() (" + before.id() + ")"
            );
        }
        if (!targetId.equals(after.id())) {
            throw new IllegalArgumentException(
                    "targetId (" + targetId + ") must match after.id() (" + after.id() + ")"
            );
        }

        occurredAt = occurredAt.truncatedTo(ChronoUnit.MICROS);
        before = new ItemState(
                before.id(),
                before.parentId(),
                before.name(),
                before.amount(),
                before.tags(),
                before.attributes(),
                before.version(),
                before.updatedAt()
        );
        after = new ItemState(
                after.id(),
                after.parentId(),
                after.name(),
                after.amount(),
                after.tags(),
                after.attributes(),
                after.version(),
                after.updatedAt()
        );
    }

    /**
     * Returns an {@link ItemUpdated} event with {@code before} and
     * {@code after} swapped, preserving {@code eventId}, {@code targetId},
     * {@code actorId}, {@code occurredAt} (microsecond precision), and
     * {@code payloadVersion} deterministically.
     */
    @Override
    public ItemUpdated inverse() {
        return new ItemUpdated(
                eventId,
                targetId,
                actorId,
                occurredAt,
                payloadVersion,
                after,
                before
        );
    }
}
