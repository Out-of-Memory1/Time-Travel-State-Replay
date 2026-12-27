package com.timetravel.replay.domain.events;

import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Single-step schema migration converting an event JSON payload from
 * {@link #fromVersion()} to {@link #toVersion()} ({@code fromVersion() + 1})
 * before deserialization into the target {@link Event} record (WBS 2.6).
 *
 * <p>Implementations must be pure and deterministic: no I/O, no clock access,
 * and no randomness. They operate on a mutable {@link ObjectNode} copy supplied
 * by {@link EventUpcasterChain} to handle renamed, added, or removed fields
 * that {@code FAIL_ON_UNKNOWN_PROPERTIES = false} alone cannot resolve.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains safe alongside canonical Jackson serialization conventions.
 */
public interface EventUpcaster {

    /**
     * Returns the stable logical event name (matching {@link EventTypeRegistry})
     * handled by this upcaster.
     */
    String logicalEventType();

    /**
     * Returns the source payload schema version accepted by this upcaster ({@code >= 1}).
     */
    int fromVersion();

    /**
     * Returns the target payload schema version produced by this upcaster
     * (by default {@code fromVersion() + 1}).
     */
    default int toVersion() {
        return fromVersion() + 1;
    }

    /**
     * Upgrades a single JSON event payload object from {@link #fromVersion()}
     * to {@link #toVersion()}.
     *
     * @param payload mutable JSON object node representing the event payload
     * @return the upgraded JSON object node
     */
    ObjectNode upcast(ObjectNode payload);
}
