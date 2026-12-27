package com.timetravel.replay.domain.state;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Immutable root aggregate state containing all tracked {@link ItemState}
 * entries keyed by item identifier (WBS 2.1).
 *
 * <p>The {@code items} map is defensively copied via {@link Map#copyOf(Map)}
 * in the compact constructor so callers cannot mutate the state after
 * construction.
 *
 * @param items immutable map of item IDs to {@link ItemState} snapshots
 */
public record EngineState(Map<UUID, ItemState> items) {

    private static final EngineState EMPTY = new EngineState(Map.of());

    public EngineState {
        Objects.requireNonNull(items, "items must not be null");
        items = Map.copyOf(items);
    }

    /**
     * Returns the shared empty genesis state.
     */
    public static EngineState empty() {
        return EMPTY;
    }

    /**
     * Returns the item with the given identifier, if present.
     */
    public Optional<ItemState> findItem(UUID id) {
        Objects.requireNonNull(id, "id must not be null");
        return Optional.ofNullable(items.get(id));
    }

    /**
     * Returns the number of items held in this state.
     */
    public int size() {
        return items.size();
    }
}
