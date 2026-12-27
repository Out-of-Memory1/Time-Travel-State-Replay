package com.timetravel.replay.domain.events;

import com.timetravel.replay.domain.state.ItemState;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Immutable event recording deletion of an item and its entire captured subtree
 * (WBS 2.2).
 *
 * <p>The captured {@code deletedSubtree} must contain the root item identified
 * by {@code targetId}, must not contain duplicate item IDs, and must be
 * structurally consistent with the nullable {@link ItemState#parentId()} link:
 * the root item may have a {@code null} parent or reference an external parent
 * outside the deleted subtree, while every descendant must reference a parent
 * ID present in {@code deletedSubtree}.
 *
 * @param eventId        unique event identifier
 * @param targetId       identifier of the root item deleted
 * @param actorId        non-blank identifier of the actor performing the deletion
 * @param occurredAt     UTC timestamp truncated to microsecond precision
 * @param payloadVersion positive payload schema version ({@code >= 1})
 * @param deletedSubtree immutable snapshot list containing the deleted root and all descendants
 */
public record ItemDeleted(
        UUID eventId,
        UUID targetId,
        String actorId,
        Instant occurredAt,
        int payloadVersion,
        List<ItemState> deletedSubtree
) implements Event {

    public ItemDeleted {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(targetId, "targetId must not be null");
        if (actorId == null || actorId.isBlank()) {
            throw new IllegalArgumentException("actorId must not be null or blank");
        }
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        if (payloadVersion < 1) {
            throw new IllegalArgumentException("payloadVersion must be >= 1, got: " + payloadVersion);
        }
        Objects.requireNonNull(deletedSubtree, "deletedSubtree must not be null");

        List<ItemState> copied = deletedSubtree.stream()
                .map(state -> {
                    Objects.requireNonNull(state, "deletedSubtree elements must not be null");
                    return new ItemState(
                            state.id(),
                            state.parentId(),
                            state.name(),
                            state.amount(),
                            state.tags(),
                            state.attributes(),
                            state.version(),
                            state.updatedAt()
                    );
                })
                .toList();

        if (copied.isEmpty()) {
            throw new IllegalArgumentException("deletedSubtree must not be empty");
        }

        Set<UUID> capturedIds = new HashSet<>();
        ItemState root = null;
        for (ItemState state : copied) {
            if (!capturedIds.add(state.id())) {
                throw new IllegalArgumentException("deletedSubtree contains duplicate item id: " + state.id());
            }
            if (state.id().equals(targetId)) {
                root = state;
            }
        }
        if (root == null) {
            throw new IllegalArgumentException("deletedSubtree must contain the target root item: " + targetId);
        }
        if (root.parentId() != null && capturedIds.contains(root.parentId())) {
            throw new IllegalArgumentException(
                    "target root item parentId (" + root.parentId() + ") must not reference an item inside deletedSubtree"
            );
        }
        for (ItemState state : copied) {
            if (!state.id().equals(targetId)) {
                if (state.parentId() == null || !capturedIds.contains(state.parentId())) {
                    throw new IllegalArgumentException(
                            "descendant item " + state.id() + " must reference a parentId contained in deletedSubtree"
                    );
                }
            }
        }

        occurredAt = occurredAt.truncatedTo(ChronoUnit.MICROS);
        deletedSubtree = List.copyOf(copied);
    }

    /**
     * Returns an {@link ItemCreated} event restoring the deleted item when
     * {@code deletedSubtree} contains a single node, preserving
     * {@code eventId}, {@code targetId}, {@code actorId}, {@code occurredAt}
     * (microsecond precision), and {@code payloadVersion} deterministically.
     *
     * <p>For multi-node subtrees ({@code deletedSubtree.size() > 1}), a single
     * {@link ItemCreated} event cannot restore all deleted descendants, so this
     * method throws {@link UnsupportedOperationException}. Multi-node
     * restoration must emit one {@link ItemCreated} per node in parent-first
     * order at a higher layer.
     *
     * @throws UnsupportedOperationException if {@code deletedSubtree.size() > 1}
     */
    @Override
    public ItemCreated inverse() {
        if (deletedSubtree.size() != 1) {
            throw new UnsupportedOperationException(
                    "Cannot invert ItemDeleted for a multi-node subtree of size "
                            + deletedSubtree.size()
                            + " as a single ItemCreated event; restore descendants in parent-first order"
            );
        }
        return new ItemCreated(
                eventId,
                targetId,
                actorId,
                occurredAt,
                payloadVersion,
                deletedSubtree.getFirst()
        );
    }
}
