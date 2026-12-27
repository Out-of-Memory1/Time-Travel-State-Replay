package com.timetravel.replay.domain.reducer;

import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.events.ItemCreated;
import com.timetravel.replay.domain.events.ItemDeleted;
import com.timetravel.replay.domain.events.ItemUpdated;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Pure state reducer implementing all domain state transitions (WBS 2.3).
 *
 * <p>This class performs no I/O, reads no clock, uses no randomness, and never
 * mutates its input {@link EngineState} or {@link Event}. Every valid call
 * returns a new immutable {@link EngineState}.
 *
 * <p>Dispatch uses an exhaustive {@code switch} expression over the sealed
 * {@link Event} hierarchy with no {@code default} branch so adding a new event
 * subtype fails to compile until handled here.
 */
public final class StateReducer {

    private StateReducer() {
    }

    /**
     * Applies {@code event} to {@code state} and returns the resulting immutable
     * {@link EngineState}.
     *
     * @param state current immutable domain state
     * @param event immutable domain event to apply
     * @return new immutable {@link EngineState} reflecting the transition
     * @throws NullPointerException  if {@code state} or {@code event} is {@code null}
     * @throws IllegalStateException if the event cannot be applied cleanly to {@code state}
     */
    public static EngineState apply(EngineState state, Event event) {
        Objects.requireNonNull(state, "state must not be null");
        Objects.requireNonNull(event, "event must not be null");

        return switch (event) {
            case ItemCreated created -> applyCreated(state, created);
            case ItemUpdated updated -> applyUpdated(state, updated);
            case ItemDeleted deleted -> applyDeleted(state, deleted);
        };
    }

    private static EngineState applyCreated(EngineState state, ItemCreated event) {
        UUID targetId = event.targetId();
        ItemState item = event.item();
        if (!targetId.equals(item.id())) {
            throw new IllegalStateException(
                    "Cannot apply ItemCreated: targetId (" + targetId
                            + ") does not match item.id() (" + item.id() + ")"
            );
        }
        if (state.items().containsKey(targetId)) {
            throw new IllegalStateException(
                    "Cannot apply ItemCreated: item already exists with id " + targetId
            );
        }

        Map<UUID, ItemState> next = new HashMap<>(state.items());
        next.put(targetId, item);
        return new EngineState(next);
    }

    private static EngineState applyUpdated(EngineState state, ItemUpdated event) {
        UUID targetId = event.targetId();
        ItemState current = state.items().get(targetId);
        if (current == null) {
            throw new IllegalStateException(
                    "Cannot apply ItemUpdated: item does not exist with id " + targetId
            );
        }
        if (!current.equals(event.before())) {
            throw new IllegalStateException(
                    "Cannot apply ItemUpdated: current state for id " + targetId
                            + " does not match event.before()"
            );
        }

        Map<UUID, ItemState> next = new HashMap<>(state.items());
        next.put(targetId, event.after());
        return new EngineState(next);
    }

    private static EngineState applyDeleted(EngineState state, ItemDeleted event) {
        Map<UUID, ItemState> currentItems = state.items();
        Set<UUID> deletedIds = new HashSet<>();

        for (ItemState captured : event.deletedSubtree()) {
            UUID id = captured.id();
            ItemState current = currentItems.get(id);
            if (current == null) {
                throw new IllegalStateException(
                        "Cannot apply ItemDeleted: item in deletedSubtree does not exist with id " + id
                );
            }
            if (!current.equals(captured)) {
                throw new IllegalStateException(
                        "Cannot apply ItemDeleted: current state for id " + id
                                + " does not match captured snapshot in deletedSubtree"
                );
            }
            deletedIds.add(id);
        }

        Map<UUID, ItemState> next = new HashMap<>(currentItems);
        for (UUID id : deletedIds) {
            next.remove(id);
        }

        for (ItemState remaining : next.values()) {
            UUID parentId = remaining.parentId();
            if (parentId != null && deletedIds.contains(parentId)) {
                throw new IllegalStateException(
                        "Cannot apply ItemDeleted: remaining item " + remaining.id()
                                + " references deleted parent " + parentId
                );
            }
        }

        return new EngineState(next);
    }
}
