package com.timetravel.replay.serialization;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * Provides the single shared canonical Jackson {@link ObjectMapper} used across
 * event serialization, snapshot persistence, and deterministic state hashing.
 *
 * <p>Configuration invariants:
 * <ul>
 *     <li>{@link DeserializationFeature#FAIL_ON_UNKNOWN_PROPERTIES} is disabled ({@code false}).</li>
 *     <li>{@link DeserializationFeature#USE_BIG_DECIMAL_FOR_FLOATS} is enabled ({@code true}).</li>
 *     <li>{@link JavaTimeModule} is registered with
 *         {@link SerializationFeature#WRITE_DATES_AS_TIMESTAMPS} disabled ({@code false}).</li>
 *     <li>Deterministic ordering is enforced via
 *         {@link MapperFeature#SORT_PROPERTIES_ALPHABETICALLY} and
 *         {@link SerializationFeature#ORDER_MAP_ENTRIES_BY_KEYS}.</li>
 *     <li>Polymorphic default typing is intentionally disabled (no {@code activateDefaultTyping}).</li>
 * </ul>
 *
 * <p>Callers must treat the returned instance as immutable and must not mutate its
 * configuration after retrieval.
 */
public final class CanonicalObjectMapper {

    private static final ObjectMapper INSTANCE = build();

    private CanonicalObjectMapper() {
    }

    /**
     * Returns the shared canonical {@link ObjectMapper} instance.
     */
    public static ObjectMapper get() {
        return INSTANCE;
    }

    private static ObjectMapper build() {
        return JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
                .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                .build();
    }
}
