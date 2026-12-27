package com.timetravel.replay.domain.events;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Immutable bidirectional registry mapping stable logical event names (stored in
 * {@code audit_log.event_type}) to permitted {@link Event} record classes
 * (WBS 2.5).
 *
 * <p>Event types are never stored or resolved by fully qualified class name so
 * refactoring package or class names cannot break historical replay. Lookups
 * fail loudly with {@link IllegalArgumentException} for unknown names,
 * unregistered classes, null/blank names, or duplicate registrations.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains safe alongside canonical Jackson serialization conventions.
 */
public final class EventTypeRegistry {

    public static final String ITEM_CREATED = "item.created";
    public static final String ITEM_UPDATED = "item.updated";
    public static final String ITEM_DELETED = "item.deleted";

    private static final EventTypeRegistry DEFAULT = buildDefault();

    private final Map<String, Class<? extends Event>> nameToType;
    private final Map<Class<? extends Event>, String> typeToName;
    private final Set<String> names;
    private final Set<Class<? extends Event>> types;

    private EventTypeRegistry(
            Map<String, Class<? extends Event>> nameToType,
            Map<Class<? extends Event>, String> typeToName
    ) {
        this.nameToType = Collections.unmodifiableMap(new LinkedHashMap<>(nameToType));
        this.typeToName = Collections.unmodifiableMap(new LinkedHashMap<>(typeToName));
        this.names = Collections.unmodifiableSet(new TreeSet<>(nameToType.keySet()));
        this.types = Set.copyOf(typeToName.keySet());
    }

    /**
     * Returns the shared immutable default registry covering every permitted
     * {@link Event} subclass.
     */
    public static EventTypeRegistry defaultRegistry() {
        return DEFAULT;
    }

    /**
     * Returns a new builder for constructing an immutable {@link EventTypeRegistry}.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Resolves a stable logical event name to its registered {@link Event} class.
     *
     * @param logicalName non-blank logical event name (for example {@code "item.created"})
     * @return the registered {@link Event} subclass
     * @throws IllegalArgumentException if {@code logicalName} is null, blank, or unknown
     */
    public Class<? extends Event> resolve(String logicalName) {
        requireNonBlankName(logicalName);
        Class<? extends Event> resolved = nameToType.get(logicalName);
        if (resolved == null) {
            throw new IllegalArgumentException("Unknown logical event type: " + logicalName);
        }
        return resolved;
    }

    /**
     * Resolves a registered {@link Event} class to its stable logical event name.
     *
     * @param eventType registered {@link Event} subclass
     * @return the stable logical event name
     * @throws IllegalArgumentException if {@code eventType} is null or unregistered
     */
    public String logicalNameOf(Class<? extends Event> eventType) {
        if (eventType == null) {
            throw new IllegalArgumentException("eventType must not be null");
        }
        String logicalName = typeToName.get(eventType);
        if (logicalName == null) {
            throw new IllegalArgumentException("Unregistered event type: " + eventType.getSimpleName());
        }
        return logicalName;
    }

    /**
     * Resolves an {@link Event} instance to its stable logical event name.
     *
     * @param event registered {@link Event} instance
     * @return the stable logical event name
     * @throws IllegalArgumentException if {@code event} is null or its class is unregistered
     */
    public String logicalNameOf(Event event) {
        if (event == null) {
            throw new IllegalArgumentException("event must not be null");
        }
        return logicalNameOf(event.getClass());
    }

    /**
     * Returns {@code true} if {@code logicalName} is non-null and registered.
     */
    public boolean containsName(String logicalName) {
        return logicalName != null && nameToType.containsKey(logicalName);
    }

    /**
     * Returns {@code true} if {@code eventType} is non-null and registered.
     */
    public boolean containsType(Class<? extends Event> eventType) {
        return eventType != null && typeToName.containsKey(eventType);
    }

    /**
     * Returns an unmodifiable, deterministically sorted view of all registered logical names.
     */
    public Set<String> registeredNames() {
        return names;
    }

    /**
     * Returns an unmodifiable view of all registered {@link Event} classes.
     */
    public Set<Class<? extends Event>> registeredTypes() {
        return types;
    }

    /**
     * Returns the number of registered logical-name-to-class mappings.
     */
    public int size() {
        return nameToType.size();
    }

    private static EventTypeRegistry buildDefault() {
        return builder()
                .register(ITEM_CREATED, ItemCreated.class)
                .register(ITEM_UPDATED, ItemUpdated.class)
                .register(ITEM_DELETED, ItemDeleted.class)
                .build();
    }

    private static void requireNonBlankName(String logicalName) {
        if (logicalName == null || logicalName.isBlank()) {
            throw new IllegalArgumentException("logicalName must not be null or blank");
        }
    }

    /**
     * Builder for constructing immutable {@link EventTypeRegistry} instances
     * with duplicate, blank/null, and class-name-registration checks.
     */
    public static final class Builder {

        private final Map<String, Class<? extends Event>> nameToType = new LinkedHashMap<>();
        private final Map<Class<? extends Event>, String> typeToName = new LinkedHashMap<>();

        private Builder() {
        }

        /**
         * Registers a bidirectional mapping between a stable logical name and an
         * {@link Event} subclass.
         *
         * @param logicalName non-blank logical event name; must not match the class's FQCN
         * @param eventType   non-null {@link Event} subclass
         * @return this builder
         * @throws IllegalArgumentException on null/blank names, null class, FQCN names,
         *                                  duplicate logical names, or duplicate classes
         */
        public Builder register(String logicalName, Class<? extends Event> eventType) {
            requireNonBlankName(logicalName);
            if (!logicalName.equals(logicalName.strip())) {
                throw new IllegalArgumentException(
                        "logicalName must not have leading or trailing whitespace: '" + logicalName + "'"
                );
            }
            if (eventType == null) {
                throw new IllegalArgumentException("eventType must not be null");
            }
            if (logicalName.equals(eventType.getName()) || logicalName.equals(eventType.getCanonicalName())) {
                throw new IllegalArgumentException(
                        "logicalName must be a stable logical name, not a fully qualified class name: " + logicalName
                );
            }
            if (nameToType.containsKey(logicalName)) {
                throw new IllegalArgumentException("Duplicate logical event name: " + logicalName);
            }
            if (typeToName.containsKey(eventType)) {
                throw new IllegalArgumentException(
                        "Duplicate registration for event type: " + eventType.getSimpleName()
                );
            }

            nameToType.put(logicalName, eventType);
            typeToName.put(eventType, logicalName);
            return this;
        }

        /**
         * Builds an immutable {@link EventTypeRegistry} from the registered mappings.
         */
        public EventTypeRegistry build() {
            return new EventTypeRegistry(nameToType, typeToName);
        }
    }
}
