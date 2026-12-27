package com.timetravel.replay.domain.events;

import com.timetravel.replay.domain.state.ItemState;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable event recording the creation of a single item (WBS 2.2).
 *
 * @param eventId        unique event identifier
 * @param targetId       identifier of the created item; must match {@code item.id()}
 * @param actorId        non-blank identifier of the actor performing the creation
 * @param occurredAt     UTC timestamp truncated to microsecond precision
 * @param payloadVersion positive payload schema version ({@code >= 1})
 * @param item           immutable snapshot of the newly created item
 */
public record ItemCreated(
        UUID eventId,
        UUID targetId,
        String actorId,
        Instant occurredAt,
        int payloadVersion,
        ItemState item
) implements Event {

    public ItemCreated {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(targetId, "targetId must not be null");
        if (actorId == null || actorId.isBlank()) {
            throw new IllegalArgumentException("actorId must not be null or blank");
        }
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        if (payloadVersion < 1) {
            throw new IllegalArgumentException("payloadVersion must be >= 1, got: " + payloadVersion);
        }
        Objects.requireNonNull(item, "item must not be null");
        if (!targetId.equals(item.id())) {
            throw new IllegalArgumentException(
                    "targetId (" + targetId + ") must match item.id() (" + item.id() + ")"
            );
        }

        occurredAt = occurredAt.truncatedTo(ChronoUnit.MICROS);
        item = new ItemState(
                item.id(),
                item.parentId(),
                item.name(),
                item.amount(),
                item.tags(),
                item.attributes(),
                item.version(),
                item.updatedAt()
        );
    }

    /**
     * Returns an {@link ItemDeleted} event capturing the created item as a
     * single-node {@code deletedSubtree}, preserving {@code eventId},
     * {@code targetId}, {@code actorId}, {@code occurredAt} (microsecond
     * precision), and {@code payloadVersion} deterministically.
     *
     * <p>Consistent with {@link ItemDeleted} validation rules, this throws
     * {@link IllegalArgumentException} if the created item self-references via
     * {@code parentId}.
     */
    @Override
    public ItemDeleted inverse() {
        return new ItemDeleted(
                eventId,
                targetId,
                actorId,
                occurredAt,
                payloadVersion,
                List.of(item)
        );
    }
}
