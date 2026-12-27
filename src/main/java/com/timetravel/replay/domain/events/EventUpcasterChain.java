package com.timetravel.replay.domain.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.timetravel.replay.serialization.CanonicalObjectMapper;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Immutable chain of {@link EventUpcaster} steps keyed by stable logical event
 * type (from {@link EventTypeRegistry}) that upgrades older JSON payloads
 * step-by-step ({@code v1 -> v2 -> ... -> currentVersion}) before deserializing
 * into the target {@link Event} record (WBS 2.6).
 *
 * <p>Uses {@link CanonicalObjectMapper#get()} exclusively for JSON parsing and
 * deserialization so {@code BigDecimal}, ISO-8601 {@code Instant}, alphabetical
 * property ordering, and disabled default typing are preserved.
 *
 * <p>Fails loudly with {@link IllegalArgumentException} on null/blank event
 * names, unregistered logical types, unsupported/downgrade/future versions,
 * header-vs-payload {@code payloadVersion} mismatches, duplicate registrations,
 * or gaps in version chains.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains safe alongside canonical Jackson serialization conventions.
 */
public final class EventUpcasterChain {

    private static final String PAYLOAD_VERSION_FIELD = "payloadVersion";
    private static final ObjectReader EXACT_TREE_READER = CanonicalObjectMapper.get()
            .reader()
            .with(JsonNodeFactory.withExactBigDecimals(true));
    private static final EventUpcasterChain DEFAULT = builder().build();

    private final EventTypeRegistry registry;
    private final Map<String, Integer> currentVersions;
    private final Map<String, Map<Integer, EventUpcaster>> upcastersByType;
    private final Set<String> registeredTypes;

    private EventUpcasterChain(
            EventTypeRegistry registry,
            Map<String, Integer> currentVersions,
            Map<String, Map<Integer, EventUpcaster>> upcastersByType
    ) {
        this.registry = registry;
        this.currentVersions = Collections.unmodifiableMap(new TreeMap<>(currentVersions));
        Map<String, Map<Integer, EventUpcaster>> copiedUpcasters = new LinkedHashMap<>();
        for (Map.Entry<String, Map<Integer, EventUpcaster>> entry : upcastersByType.entrySet()) {
            copiedUpcasters.put(entry.getKey(), Collections.unmodifiableMap(new TreeMap<>(entry.getValue())));
        }
        this.upcastersByType = Collections.unmodifiableMap(copiedUpcasters);
        this.registeredTypes = Collections.unmodifiableSet(new TreeSet<>(this.currentVersions.keySet()));
    }

    /**
     * Returns the shared immutable default chain backed by
     * {@link EventTypeRegistry#defaultRegistry()} with every registered event
     * type at {@code currentVersion = 1}.
     */
    public static EventUpcasterChain defaultChain() {
        return DEFAULT;
    }

    /**
     * Returns a new builder backed by {@link EventTypeRegistry#defaultRegistry()}.
     */
    public static Builder builder() {
        return new Builder(EventTypeRegistry.defaultRegistry());
    }

    /**
     * Returns a new builder backed by the supplied {@link EventTypeRegistry}.
     *
     * @throws IllegalArgumentException if {@code registry} is {@code null}
     */
    public static Builder builder(EventTypeRegistry registry) {
        return new Builder(registry);
    }

    /**
     * Returns the backing {@link EventTypeRegistry}.
     */
    public EventTypeRegistry registry() {
        return registry;
    }

    /**
     * Returns the configured current payload version for {@code logicalEventType}.
     *
     * @throws IllegalArgumentException if {@code logicalEventType} is null, blank, or unregistered
     */
    public int currentVersionOf(String logicalEventType) {
        requireRegisteredName(registry, logicalEventType);
        return currentVersions.get(logicalEventType);
    }

    /**
     * Returns an unmodifiable, deterministically sorted view of logical event
     * types tracked by this chain.
     */
    public Set<String> registeredTypes() {
        return registeredTypes;
    }

    /**
     * Returns {@code true} if an upcaster step starting at {@code fromVersion}
     * is registered for {@code logicalEventType}.
     */
    public boolean hasUpcaster(String logicalEventType, int fromVersion) {
        if (logicalEventType == null) {
            return false;
        }
        Map<Integer, EventUpcaster> steps = upcastersByType.get(logicalEventType);
        return steps != null && steps.containsKey(fromVersion);
    }

    /**
     * Parses {@code rawJson} with {@link CanonicalObjectMapper#get()}, runs any
     * registered upcasters step-by-step from {@code payloadVersion} to the
     * current version for {@code logicalEventType}, and returns the upgraded
     * {@link ObjectNode}.
     *
     * @throws IllegalArgumentException on invalid/unregistered type, invalid/future
     *                                  version, invalid JSON, non-object JSON, or
     *                                  mismatched embedded {@code payloadVersion}
     */
    public ObjectNode upcastPayload(String logicalEventType, int payloadVersion, String rawJson) {
        requireRegisteredName(registry, logicalEventType);
        ObjectNode parsed = parseObjectNode(rawJson);
        return upcastPayload(logicalEventType, payloadVersion, parsed);
    }

    /**
     * Upgrades a defensive deep copy of {@code payload} step-by-step from
     * {@code payloadVersion} to the current version for {@code logicalEventType}.
     *
     * <p>The caller's {@code payload} instance is never mutated.
     *
     * @throws IllegalArgumentException on invalid/unregistered type, invalid/future
     *                                  version, null payload, or mismatched embedded
     *                                  {@code payloadVersion}
     */
    public ObjectNode upcastPayload(String logicalEventType, int payloadVersion, ObjectNode payload) {
        requireRegisteredName(registry, logicalEventType);
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        if (payloadVersion < 1) {
            throw new IllegalArgumentException(
                    "payloadVersion must be >= 1 for '" + logicalEventType + "', got: " + payloadVersion
            );
        }

        int targetVersion = currentVersions.get(logicalEventType);
        if (payloadVersion > targetVersion) {
            throw new IllegalArgumentException(
                    "Unsupported future payload_version " + payloadVersion
                            + " for logical event type '" + logicalEventType
                            + "'; current version is " + targetVersion
            );
        }

        JsonNode embeddedVersion = payload.get(PAYLOAD_VERSION_FIELD);
        if (embeddedVersion != null && !embeddedVersion.isNull()) {
            if (!embeddedVersion.isIntegralNumber() || !embeddedVersion.canConvertToInt()) {
                throw new IllegalArgumentException(
                        "Embedded payloadVersion must be an integer for '" + logicalEventType
                                + "', got: " + embeddedVersion
                );
            }
            int embedded = embeddedVersion.intValue();
            if (embedded != payloadVersion) {
                throw new IllegalArgumentException(
                        "Embedded payloadVersion (" + embedded
                                + ") does not match declared payload_version (" + payloadVersion
                                + ") for '" + logicalEventType + "'"
                );
            }
        }

        ObjectNode working = payload.deepCopy();
        Map<Integer, EventUpcaster> steps = upcastersByType.getOrDefault(logicalEventType, Map.of());

        int version = payloadVersion;
        while (version < targetVersion) {
            EventUpcaster upcaster = steps.get(version);
            if (upcaster == null) {
                throw new IllegalStateException(
                        "Missing upcaster step for '" + logicalEventType
                                + "' from version " + version + " to " + (version + 1)
                );
            }
            ObjectNode next = upcaster.upcast(working);
            if (next == null) {
                throw new IllegalStateException(
                        "Upcaster for '" + logicalEventType + "' v" + version
                                + " -> v" + (version + 1) + " returned null"
                );
            }
            working = next;
            version++;
            working.put(PAYLOAD_VERSION_FIELD, version);
        }

        return working;
    }

    /**
     * Parses {@code rawJson}, upgrades it from {@code payloadVersion} to the
     * current version for {@code logicalEventType}, and deserializes it into
     * the target {@link Event} record using {@link CanonicalObjectMapper#get()}.
     */
    public Event deserialize(String logicalEventType, int payloadVersion, String rawJson) {
        Class<? extends Event> targetType = registry.resolve(logicalEventType);
        ObjectNode upgraded = upcastPayload(logicalEventType, payloadVersion, rawJson);
        return toEvent(upgraded, targetType);
    }

    /**
     * Parses {@code rawJson}, reads its embedded {@code payloadVersion} field,
     * upgrades it step-by-step to the current version for {@code logicalEventType},
     * and deserializes it into the target {@link Event} record using
     * {@link CanonicalObjectMapper#get()}.
     */
    public Event deserialize(String logicalEventType, String rawJson) {
        Class<? extends Event> targetType = registry.resolve(logicalEventType);
        ObjectNode parsed = parseObjectNode(rawJson);
        int payloadVersion = extractPayloadVersion(logicalEventType, parsed);
        ObjectNode upgraded = upcastPayload(logicalEventType, payloadVersion, parsed);
        return toEvent(upgraded, targetType);
    }

    private static ObjectNode parseObjectNode(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw new IllegalArgumentException("rawJson must not be null or blank");
        }
        try {
            JsonNode root = EXACT_TREE_READER.readTree(rawJson);
            if (!(root instanceof ObjectNode objectNode)) {
                throw new IllegalArgumentException(
                        "Event payload JSON must be an object, got: "
                                + (root == null ? "null" : root.getNodeType())
                );
            }
            return objectNode;
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Failed to parse event payload JSON: " + e.getOriginalMessage(), e);
        }
    }

    private static int extractPayloadVersion(String logicalEventType, ObjectNode payload) {
        JsonNode node = payload.get(PAYLOAD_VERSION_FIELD);
        if (node == null || node.isNull()) {
            throw new IllegalArgumentException(
                    "Missing required integer field '" + PAYLOAD_VERSION_FIELD
                            + "' for logical event type '" + logicalEventType + "'"
            );
        }
        if (!node.isIntegralNumber() || !node.canConvertToInt()) {
            throw new IllegalArgumentException(
                    "Field '" + PAYLOAD_VERSION_FIELD + "' must be an integer for '"
                            + logicalEventType + "', got: " + node
            );
        }
        int version = node.intValue();
        if (version < 1) {
            throw new IllegalArgumentException(
                    "payloadVersion must be >= 1 for '" + logicalEventType + "', got: " + version
            );
        }
        return version;
    }

    private static Event toEvent(ObjectNode payload, Class<? extends Event> targetType) {
        ObjectMapper mapper = CanonicalObjectMapper.get();
        try {
            return mapper.treeToValue(payload, targetType);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException(
                    "Failed to deserialize upgraded payload into " + targetType.getSimpleName()
                            + ": " + e.getOriginalMessage(),
                    e
            );
        }
    }

    private static void requireRegisteredName(EventTypeRegistry registry, String logicalEventType) {
        if (logicalEventType == null || logicalEventType.isBlank()) {
            throw new IllegalArgumentException("logicalEventType must not be null or blank");
        }
        registry.resolve(logicalEventType);
    }

    /**
     * Builder for constructing immutable {@link EventUpcasterChain} instances
     * with duplicate, downgrade/jump, unregistered-type, and gap validation.
     */
    public static final class Builder {

        private final EventTypeRegistry registry;
        private final Map<String, Integer> explicitCurrentVersions = new LinkedHashMap<>();
        private final Map<String, Map<Integer, EventUpcaster>> upcastersByType = new LinkedHashMap<>();

        private Builder(EventTypeRegistry registry) {
            if (registry == null) {
                throw new IllegalArgumentException("registry must not be null");
            }
            this.registry = registry;
        }

        /**
         * Declares the current schema version for a registered logical event type.
         *
         * @throws IllegalArgumentException if {@code logicalEventType} is null, blank,
         *                                  unregistered, or {@code version < 1}
         */
        public Builder currentVersion(String logicalEventType, int version) {
            requireRegisteredName(registry, logicalEventType);
            if (version < 1) {
                throw new IllegalArgumentException(
                        "currentVersion must be >= 1 for '" + logicalEventType + "', got: " + version
                );
            }
            explicitCurrentVersions.put(logicalEventType, version);
            return this;
        }

        /**
         * Registers a single-step {@link EventUpcaster}.
         *
         * @throws IllegalArgumentException on null upcaster, null/blank/unregistered
         *                                  logical event type, {@code fromVersion < 1},
         *                                  downgrade/skip step ({@code toVersion != fromVersion + 1}),
         *                                  or duplicate {@code (logicalEventType, fromVersion)}
         */
        public Builder register(EventUpcaster upcaster) {
            if (upcaster == null) {
                throw new IllegalArgumentException("upcaster must not be null");
            }
            String logicalEventType = upcaster.logicalEventType();
            requireRegisteredName(registry, logicalEventType);

            int from = upcaster.fromVersion();
            int to = upcaster.toVersion();
            if (from < 1) {
                throw new IllegalArgumentException(
                        "upcaster fromVersion must be >= 1 for '" + logicalEventType + "', got: " + from
                );
            }
            if (to != from + 1) {
                throw new IllegalArgumentException(
                        "upcaster for '" + logicalEventType + "' must advance exactly one version "
                                + "(from " + from + " to " + (from + 1) + "), got: " + from + " -> " + to
                );
            }

            Map<Integer, EventUpcaster> steps =
                    upcastersByType.computeIfAbsent(logicalEventType, ignored -> new TreeMap<>());
            if (steps.containsKey(from)) {
                throw new IllegalArgumentException(
                        "Duplicate upcaster for '" + logicalEventType + "' from version " + from
                );
            }
            steps.put(from, upcaster);
            return this;
        }

        /**
         * Validates all version chains are contiguous from {@code v1} through
         * {@code currentVersion} with no gaps or trailing upcasters beyond
         * {@code currentVersion}, then builds an immutable
         * {@link EventUpcasterChain}.
         */
        public EventUpcasterChain build() {
            Map<String, Integer> resolvedVersions = new TreeMap<>();

            for (String logicalEventType : registry.registeredNames()) {
                Map<Integer, EventUpcaster> steps = upcastersByType.getOrDefault(logicalEventType, Map.of());
                Integer explicit = explicitCurrentVersions.get(logicalEventType);

                int targetVersion;
                if (explicit != null) {
                    targetVersion = explicit;
                } else if (steps.isEmpty()) {
                    targetVersion = 1;
                } else {
                    int maxTo = 1;
                    for (EventUpcaster upcaster : steps.values()) {
                        if (upcaster.toVersion() > maxTo) {
                            maxTo = upcaster.toVersion();
                        }
                    }
                    targetVersion = maxTo;
                }

                for (int version : steps.keySet()) {
                    if (version >= targetVersion) {
                        throw new IllegalArgumentException(
                                "Upcaster for '" + logicalEventType + "' from version " + version
                                        + " exceeds or equals currentVersion " + targetVersion
                        );
                    }
                }

                for (int version = 1; version < targetVersion; version++) {
                    if (!steps.containsKey(version)) {
                        throw new IllegalArgumentException(
                                "Gap in upcaster chain for '" + logicalEventType
                                        + "': missing step v" + version + " -> v" + (version + 1)
                                        + " (currentVersion is " + targetVersion + ")"
                        );
                    }
                }

                resolvedVersions.put(logicalEventType, targetVersion);
            }

            return new EventUpcasterChain(registry, resolvedVersions, upcastersByType);
        }
    }
}
