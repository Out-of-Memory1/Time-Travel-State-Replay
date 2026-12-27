package com.timetravel.replay.domain.state;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable snapshot of a single item in the domain state (WBS 2.1).
 *
 * <p>All fields use immutable value types or defensively copied unmodifiable
 * collections via {@link List#copyOf(java.util.Collection)} and
 * {@link Map#copyOf(Map)}. {@code updatedAt} is truncated to microseconds to
 * match MySQL {@code DATETIME(6)} precision and guarantee lossless canonical
 * JSON round-trips.
 *
 * @param id         application-generated item identifier (maps to {@code BINARY(16)})
 * @param parentId   optional parent item identifier for hierarchical items; {@code null} for root items
 * @param name       non-blank item name
 * @param amount     decimal amount represented as {@link BigDecimal} for canonical JSON compatibility
 * @param tags       immutable, ordered list of non-null tag strings
 * @param attributes immutable map of non-null attribute key/value pairs
 * @param version    non-negative optimistic concurrency version
 * @param updatedAt  UTC timestamp truncated to microsecond precision
 */
public record ItemState(
        UUID id,
        UUID parentId,
        String name,
        BigDecimal amount,
        List<String> tags,
        Map<String, String> attributes,
        long version,
        Instant updatedAt
) {

    public ItemState {
        Objects.requireNonNull(id, "id must not be null");
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("name must not be null or blank");
        }
        Objects.requireNonNull(amount, "amount must not be null");
        Objects.requireNonNull(tags, "tags must not be null");
        Objects.requireNonNull(attributes, "attributes must not be null");
        if (version < 0) {
            throw new IllegalArgumentException("version must be non-negative, got: " + version);
        }
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");

        tags = List.copyOf(tags);
        attributes = Map.copyOf(attributes);
        updatedAt = updatedAt.truncatedTo(ChronoUnit.MICROS);
    }
}
