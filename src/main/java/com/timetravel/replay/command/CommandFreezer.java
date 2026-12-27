package com.timetravel.replay.command;

import com.fasterxml.jackson.databind.JsonNode;
import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;
import com.timetravel.replay.persistence.audit.AuditLogDao;
import com.timetravel.replay.persistence.projection.ProjectionDao;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.AbstractList;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.RandomAccess;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.random.RandomGenerator;

/**
 * Deterministic freezing helpers for command identifiers, UTC microsecond timestamps,
 * and deeply immutable command inputs and metadata (WBS 4.2).
 *
 * <p>Core guarantees:
 * <ul>
 *     <li><strong>Time-ordered UUIDv7 freezing:</strong> pairs a UTC-normalized
 *         {@link Clock} with an injectable {@link UuidV7Generator} so generated IDs
 *         ({@code eventId}, item {@code id}, {@code commandId}) are frozen once at
 *         capture time and never recomputed during command execution, retry, or replay.</li>
 *     <li><strong>UTC microsecond truncation ({@code DATETIME(6)}):</strong> truncates
 *         captured timestamps to {@link ChronoUnit#MICROS} in UTC regardless of the
 *         host JVM default timezone or input {@link Clock}/{@link OffsetDateTime}/{@link ZonedDateTime}
 *         zone, and enforces MySQL {@code DATETIME(6)} representable bounds
 *         ({@code [1000-01-01T00:00:00.000000Z, 9999-12-31T23:59:59.999999Z]}).</li>
 *     <li><strong>Deep-copy &amp; read-defended immutability:</strong> defensively
 *         copies scalars, {@link BigDecimal} subclasses, {@code byte[]} arrays,
 *         {@link JsonNode} trees, {@code tags}, {@code attributes}, and arbitrarily
 *         nested command input / metadata containers ({@link Map}, {@link List},
 *         {@link Set}) so neither post-capture caller mutations nor mutations of
 *         objects read out of frozen containers can alter captured state.</li>
 * </ul>
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API remains
 * aligned with project conventions.
 */
public final class CommandFreezer {

    /**
     * Minimum UTC {@link Instant} representable in MySQL 8 {@code DATETIME(6)}
     * ({@code '1000-01-01 00:00:00.000000'}).
     */
    public static final Instant MIN_MYSQL_DATETIME6 = Instant.parse("1000-01-01T00:00:00.000000Z");

    /**
     * Maximum UTC {@link Instant} representable in MySQL 8 {@code DATETIME(6)}
     * ({@code '9999-12-31 23:59:59.999999'}).
     */
    public static final Instant MAX_MYSQL_DATETIME6 = Instant.parse("9999-12-31T23:59:59.999999Z");

    /**
     * Maximum character length for {@code audit_log.actor_id} ({@code VARCHAR(64) NOT NULL}).
     */
    public static final int MAX_ACTOR_ID_LENGTH = AuditLogDao.MAX_VARCHAR_64_LENGTH;

    /**
     * Maximum character length for {@code items.name} ({@code VARCHAR(255) NOT NULL}).
     */
    public static final int MAX_ITEM_NAME_LENGTH = ProjectionDao.MAX_NAME_LENGTH;

    private final Clock clock;
    private final UuidV7Generator uuidGenerator;

    /**
     * Immutable pair of a frozen RFC 9562 UUIDv7 identifier and UTC microsecond
     * timestamp captured from the same clock observation.
     *
     * @param id       frozen version-7, variant-2 {@link UUID}
     * @param frozenAt frozen UTC {@link Instant} truncated to {@link ChronoUnit#MICROS}
     */
    public record FrozenIdentity(UUID id, Instant frozenAt) {

        public FrozenIdentity {
            UuidV7Generator.requireValidV7(id);
            frozenAt = freezeInstant(frozenAt);
        }
    }

    /**
     * Creates a {@link CommandFreezer} pairing {@code clock} (normalized to UTC)
     * with {@code uuidGenerator}.
     *
     * @throws NullPointerException if {@code clock} or {@code uuidGenerator} is {@code null}
     */
    public CommandFreezer(Clock clock, UuidV7Generator uuidGenerator) {
        this.clock = utcClock(clock);
        this.uuidGenerator = Objects.requireNonNull(uuidGenerator, "uuidGenerator must not be null");
    }

    /**
     * Creates a production {@link CommandFreezer} backed by {@link Clock#systemUTC()}
     * and {@link UuidV7Generator#system()}.
     */
    public static CommandFreezer system() {
        Clock utc = Clock.systemUTC();
        return new CommandFreezer(utc, UuidV7Generator.withClock(utc));
    }

    /**
     * Creates a {@link CommandFreezer} backed by {@code clock} (normalized to UTC)
     * and {@link UuidV7Generator#withClock(Clock)}.
     *
     * @throws NullPointerException if {@code clock} is {@code null}
     */
    public static CommandFreezer withClock(Clock clock) {
        Clock utc = utcClock(clock);
        return new CommandFreezer(utc, UuidV7Generator.withClock(utc));
    }

    /**
     * Creates a deterministic {@link CommandFreezer} backed by {@code clock}
     * (normalized to UTC) and {@code random}.
     *
     * @throws NullPointerException if {@code clock} or {@code random} is {@code null}
     */
    public static CommandFreezer deterministic(Clock clock, RandomGenerator random) {
        Clock utc = utcClock(clock);
        return new CommandFreezer(utc, UuidV7Generator.deterministic(utc, random));
    }

    /**
     * Creates a deterministic {@link CommandFreezer} backed by {@code clock}
     * (normalized to UTC) and {@code longEntropy}.
     *
     * @throws NullPointerException if {@code clock} or {@code longEntropy} is {@code null}
     */
    public static CommandFreezer fromLongSupplier(Clock clock, LongSupplier longEntropy) {
        Clock utc = utcClock(clock);
        return new CommandFreezer(utc, UuidV7Generator.fromLongSupplier(utc, longEntropy));
    }

    /**
     * Creates a deterministic {@link CommandFreezer} backed by {@code clock}
     * (normalized to UTC) and byte-oriented {@code byteEntropy}.
     *
     * @throws NullPointerException if {@code clock} or {@code byteEntropy} is {@code null}
     */
    public static CommandFreezer deterministic(Clock clock, UuidV7Generator.EntropySource byteEntropy) {
        Clock utc = utcClock(clock);
        return new CommandFreezer(utc, UuidV7Generator.deterministic(utc, byteEntropy));
    }

    /**
     * Creates a deterministic {@link CommandFreezer} backed by {@code clock}
     * (normalized to UTC) and a seeded PRNG.
     *
     * @throws NullPointerException if {@code clock} is {@code null}
     */
    public static CommandFreezer fromSeed(Clock clock, long seed) {
        Clock utc = utcClock(clock);
        return new CommandFreezer(utc, UuidV7Generator.fromSeed(utc, seed));
    }

    /**
     * Returns the UTC-normalized {@link Clock} configured on this freezer.
     */
    public Clock clock() {
        return clock;
    }

    /**
     * Returns the {@link UuidV7Generator} configured on this freezer.
     */
    public UuidV7Generator uuidGenerator() {
        return uuidGenerator;
    }

    /**
     * Freezes and returns the next strictly monotonic RFC 9562 UUIDv7 identifier.
     */
    public UUID nextUuid() {
        return uuidGenerator.nextUuid();
    }

    /**
     * Captures the current instant from {@link #clock()} and truncates it to UTC
     * microsecond precision ({@link ChronoUnit#MICROS}) within MySQL {@code DATETIME(6)} bounds.
     */
    public Instant freezeNow() {
        return freezeNow(clock);
    }

    /**
     * Atomically captures a paired RFC 9562 UUIDv7 and UTC microsecond timestamp
     * from a single observation of {@link #clock()}.
     */
    public FrozenIdentity nextIdentity() {
        synchronized (uuidGenerator) {
            Instant now = Objects.requireNonNull(clock.instant(), "clock.instant() must not be null");
            Instant frozenAt = freezeInstant(now);
            UUID id = uuidGenerator.nextUuidAt(now);
            return new FrozenIdentity(id, frozenAt);
        }
    }

    /**
     * Normalizes {@code clock} to {@link ZoneOffset#UTC}.
     *
     * @throws NullPointerException if {@code clock} is {@code null}
     */
    public static Clock utcClock(Clock clock) {
        Objects.requireNonNull(clock, "clock must not be null");
        return ZoneOffset.UTC.equals(clock.getZone()) ? clock : clock.withZone(ZoneOffset.UTC);
    }

    /**
     * Captures the current instant from {@code clock} (normalized to UTC) and
     * truncates it to microsecond precision ({@link ChronoUnit#MICROS}).
     *
     * @throws NullPointerException     if {@code clock} or {@code clock.instant()} is {@code null}
     * @throws IllegalArgumentException if the truncated instant lies outside MySQL {@code DATETIME(6)} bounds
     */
    public static Instant freezeNow(Clock clock) {
        Clock utc = utcClock(clock);
        Instant now = Objects.requireNonNull(utc.instant(), "clock.instant() must not be null");
        return freezeInstant(now);
    }

    /**
     * Truncates {@code instant} to UTC microsecond precision ({@link ChronoUnit#MICROS})
     * matching MySQL 8 {@code DATETIME(6)} storage and canonical ISO-8601 JSON round-trips.
     *
     * @throws NullPointerException     if {@code instant} is {@code null}
     * @throws IllegalArgumentException if the truncated instant falls outside
     *                                  {@code [1000-01-01T00:00:00.000000Z, 9999-12-31T23:59:59.999999Z]}
     */
    public static Instant freezeInstant(Instant instant) {
        Objects.requireNonNull(instant, "instant must not be null");
        Instant truncated = instant.truncatedTo(ChronoUnit.MICROS);
        if (truncated.isBefore(MIN_MYSQL_DATETIME6) || truncated.isAfter(MAX_MYSQL_DATETIME6)) {
            throw new IllegalArgumentException(
                    "Frozen UTC timestamp must fit MySQL DATETIME(6) range ["
                            + MIN_MYSQL_DATETIME6 + ", " + MAX_MYSQL_DATETIME6
                            + "], got: " + instant
            );
        }
        return truncated;
    }

    /**
     * Truncates {@code instant} to UTC microsecond precision if non-null, or returns {@code null}.
     *
     * @throws IllegalArgumentException if non-null {@code instant} falls outside MySQL {@code DATETIME(6)} bounds
     */
    public static Instant freezeNullableInstant(Instant instant) {
        return instant == null ? null : freezeInstant(instant);
    }

    /**
     * Converts {@code timestamp} to a UTC {@link Instant} and truncates it to
     * microsecond precision ({@link ChronoUnit#MICROS}).
     *
     * @throws NullPointerException     if {@code timestamp} is {@code null}
     * @throws IllegalArgumentException if the resulting UTC instant falls outside MySQL {@code DATETIME(6)} bounds
     */
    public static Instant freezeOffsetDateTime(OffsetDateTime timestamp) {
        Objects.requireNonNull(timestamp, "timestamp must not be null");
        return freezeInstant(timestamp.toInstant());
    }

    /**
     * Converts {@code timestamp} to a UTC {@link Instant} and truncates it to
     * microsecond precision ({@link ChronoUnit#MICROS}).
     *
     * @throws NullPointerException     if {@code timestamp} is {@code null}
     * @throws IllegalArgumentException if the resulting UTC instant falls outside MySQL {@code DATETIME(6)} bounds
     */
    public static Instant freezeZonedDateTime(ZonedDateTime timestamp) {
        Objects.requireNonNull(timestamp, "timestamp must not be null");
        return freezeInstant(timestamp.toInstant());
    }

    /**
     * Validates that {@code commandId} is non-null.
     *
     * @throws NullPointerException if {@code commandId} is {@code null}
     */
    public static UUID freezeCommandId(UUID commandId) {
        return freezeUuid(commandId, "commandId");
    }

    /**
     * Validates that {@code id} is non-null.
     *
     * @throws NullPointerException if {@code fieldName} or {@code id} is {@code null}
     */
    public static UUID freezeUuid(UUID id, String fieldName) {
        Objects.requireNonNull(fieldName, "fieldName must not be null");
        return Objects.requireNonNull(id, fieldName + " must not be null");
    }

    /**
     * Validates that {@code actorId} is non-null, non-blank, and fits
     * {@code audit_log.actor_id} ({@code VARCHAR(64) NOT NULL}).
     *
     * @throws IllegalArgumentException if {@code actorId} is {@code null}, blank, or exceeds 64 characters
     */
    public static String freezeActorId(String actorId) {
        if (actorId == null || actorId.isBlank()) {
            throw new IllegalArgumentException("actorId must not be null or blank");
        }
        if (actorId.length() > MAX_ACTOR_ID_LENGTH) {
            throw new IllegalArgumentException(
                    "actorId length must be <= " + MAX_ACTOR_ID_LENGTH
                            + " for audit_log.actor_id VARCHAR(64), got: " + actorId.length()
            );
        }
        return actorId;
    }

    /**
     * Validates that {@code name} is non-null, non-blank, and fits
     * {@code items.name} ({@code VARCHAR(255) NOT NULL}).
     *
     * @throws IllegalArgumentException if {@code name} is {@code null}, blank, or exceeds 255 characters
     */
    public static String freezeItemName(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("name must not be null or blank");
        }
        if (name.length() > MAX_ITEM_NAME_LENGTH) {
            throw new IllegalArgumentException(
                    "name length must be <= " + MAX_ITEM_NAME_LENGTH
                            + " for items.name VARCHAR(255), got: " + name.length()
            );
        }
        return name;
    }

    /**
     * Freezes a non-null {@link BigDecimal}, preserving exact {@code unscaledValue()}
     * and {@code scale()} while normalizing any custom {@link BigDecimal} subclass
     * into an immutable {@code java.math.BigDecimal} instance.
     *
     * @throws NullPointerException if {@code value} is {@code null}
     */
    public static BigDecimal freezeDecimal(BigDecimal value) {
        return freezeDecimal(value, "value");
    }

    /**
     * Freezes a non-null {@link BigDecimal} under {@code fieldName}, preserving exact
     * {@code unscaledValue()} and {@code scale()} while normalizing subclasses.
     *
     * @throws NullPointerException if {@code fieldName} or {@code value} is {@code null}
     */
    public static BigDecimal freezeDecimal(BigDecimal value, String fieldName) {
        Objects.requireNonNull(fieldName, "fieldName must not be null");
        Objects.requireNonNull(value, fieldName + " must not be null");
        if (value.getClass() == BigDecimal.class) {
            return value;
        }
        BigInteger unscaled = Objects.requireNonNull(
                value.unscaledValue(),
                fieldName + ".unscaledValue() must not be null"
        );
        BigInteger pureUnscaled = freezeBigInteger(unscaled);
        return new BigDecimal(pureUnscaled, value.scale());
    }

    /**
     * Freezes an optional {@link BigDecimal}, returning {@code null} when {@code value} is {@code null}.
     */
    public static BigDecimal freezeNullableDecimal(BigDecimal value) {
        return value == null ? null : freezeDecimal(value, "value");
    }

    /**
     * Returns an independent defensive clone of {@code bytes}.
     *
     * @throws NullPointerException if {@code bytes} is {@code null}
     */
    public static byte[] freezeBytes(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        return bytes.clone();
    }

    /**
     * Returns an independent defensive clone of {@code bytes}, or {@code null} if {@code bytes} is {@code null}.
     */
    public static byte[] freezeNullableBytes(byte[] bytes) {
        return bytes == null ? null : bytes.clone();
    }

    /**
     * Defensively copies {@code tags} into an unmodifiable {@link List} of non-null strings.
     *
     * @throws NullPointerException if {@code tags} or any element is {@code null}
     */
    public static List<String> freezeTags(List<String> tags) {
        return freezeStringList(tags, "tags");
    }

    /**
     * Defensively copies {@code values} into an unmodifiable {@link List} of non-null strings.
     *
     * @throws NullPointerException if {@code fieldName}, {@code values}, or any element is {@code null}
     */
    public static List<String> freezeStringList(List<String> values, String fieldName) {
        Objects.requireNonNull(fieldName, "fieldName must not be null");
        Objects.requireNonNull(values, fieldName + " must not be null");
        return List.copyOf(values);
    }

    /**
     * Defensively copies {@code attributes} into an unmodifiable, key-sorted
     * {@link Map} of non-null string key/value pairs.
     *
     * @throws NullPointerException if {@code attributes} or any key/value is {@code null}
     */
    public static Map<String, String> freezeAttributes(Map<String, String> attributes) {
        return freezeStringMap(attributes, "attributes");
    }

    /**
     * Defensively copies {@code map} into an unmodifiable, key-sorted {@link Map}
     * of non-null string key/value pairs.
     *
     * @throws NullPointerException if {@code fieldName}, {@code map}, or any key/value is {@code null}
     */
    public static Map<String, String> freezeStringMap(Map<String, String> map, String fieldName) {
        Objects.requireNonNull(fieldName, "fieldName must not be null");
        Objects.requireNonNull(map, fieldName + " must not be null");
        TreeMap<String, String> sorted = new TreeMap<>();
        for (Map.Entry<String, String> entry : map.entrySet()) {
            String key = Objects.requireNonNull(entry.getKey(), fieldName + " must not contain null keys");
            String val = Objects.requireNonNull(
                    entry.getValue(),
                    fieldName + " must not contain null value for key '" + key + "'"
            );
            sorted.put(key, val);
        }
        return Collections.unmodifiableMap(new LinkedHashMap<>(sorted));
    }

    /**
     * Deep-copies a Jackson {@link JsonNode} (including mutable {@code ObjectNode}
     * and {@code ArrayNode} trees) so subsequent caller mutations cannot affect the
     * frozen node.
     *
     * @throws NullPointerException if {@code node} is {@code null}
     */
    public static <T extends JsonNode> T freezeJsonNode(T node) {
        Objects.requireNonNull(node, "node must not be null");
        return node.deepCopy();
    }

    /**
     * Freezes an {@link ItemState} snapshot, ensuring {@code name} fits
     * {@code VARCHAR(255)}, {@code amount} is a pure {@link BigDecimal} instance,
     * and {@code updatedAt} fits MySQL {@code DATETIME(6)} UTC microsecond bounds.
     *
     * @throws NullPointerException     if {@code item} is {@code null}
     * @throws IllegalArgumentException if {@code item.name()} exceeds 255 characters or
     *                                  {@code item.updatedAt()} falls outside MySQL {@code DATETIME(6)} bounds
     */
    public static ItemState freezeItemState(ItemState item) {
        Objects.requireNonNull(item, "item must not be null");
        String validName = freezeItemName(item.name());
        BigDecimal pureAmount = freezeDecimal(item.amount(), "amount");
        Instant validUpdatedAt = freezeInstant(item.updatedAt());
        if (pureAmount == item.amount() && validUpdatedAt.equals(item.updatedAt())) {
            return item;
        }
        return new ItemState(
                item.id(),
                item.parentId(),
                validName,
                pureAmount,
                item.tags(),
                item.attributes(),
                item.version(),
                validUpdatedAt
        );
    }

    /**
     * Recursively deep-copies {@code list} into a deeply unmodifiable {@link List}
     * whose nested containers, {@code byte[]} elements, and {@link JsonNode} trees
     * are isolated from both post-capture caller mutations and post-read mutations.
     *
     * @throws NullPointerException     if {@code list} is {@code null}
     * @throws IllegalArgumentException if {@code list} contains cyclic container references,
     *                                  out-of-range timestamps, or unsupported mutable types
     */
    public static List<Object> freezeList(List<?> list) {
        Objects.requireNonNull(list, "list must not be null");
        if (list instanceof DeepFrozenList alreadyFrozen) {
            return alreadyFrozen;
        }
        return freezeListInternal(list, new IdentityHashMap<>());
    }

    /**
     * Recursively deep-copies {@code set} into a deeply unmodifiable {@link Set}
     * whose nested containers, {@code byte[]} elements, and {@link JsonNode} trees
     * are isolated from both post-capture caller mutations and post-read mutations.
     *
     * @throws NullPointerException     if {@code set} is {@code null}
     * @throws IllegalArgumentException if {@code set} contains cyclic container references,
     *                                  out-of-range timestamps, or unsupported mutable types
     */
    public static Set<Object> freezeSet(Set<?> set) {
        Objects.requireNonNull(set, "set must not be null");
        if (set instanceof DeepFrozenSet alreadyFrozen) {
            return alreadyFrozen;
        }
        return freezeSetInternal(set, new IdentityHashMap<>());
    }

    /**
     * Recursively deep-copies command metadata or structured inputs into a deeply
     * unmodifiable, key-sorted {@link Map} with {@link String} keys.
     *
     * <p>Supported value types at any nesting depth:
     * <ul>
     *     <li>{@code null}, {@link String}, {@link UUID}, {@link Boolean},
     *         {@link Byte}, {@link Short}, {@link Integer}, {@link Long},
     *         {@link Float}, {@link Double}, {@link Character}, and {@link Enum}</li>
     *     <li>{@link Instant}, {@link OffsetDateTime}, and {@link ZonedDateTime}
     *         (normalized to UTC and truncated to {@link ChronoUnit#MICROS})</li>
     *     <li>{@link BigDecimal} and {@link BigInteger} (normalized to exact JDK classes)</li>
     *     <li>{@code byte[]} and {@link JsonNode} (cloned on capture and defensively
     *         copied on every read from the returned container)</li>
     *     <li>{@link ItemState}, {@link EngineState}, and {@link Event}</li>
     *     <li>Nested {@link Map} (with non-null {@link String} keys), {@link List}, and {@link Set}</li>
     * </ul>
     *
     * <p>Cyclic container graphs and unknown potentially-mutable reference types fail
     * loudly with {@link IllegalArgumentException}.
     *
     * @throws NullPointerException     if {@code metadata} or any map key is {@code null}
     * @throws IllegalArgumentException if any map key is not a {@link String}, a cycle is detected,
     *                                  a timestamp falls outside MySQL {@code DATETIME(6)} bounds,
     *                                  or an unsupported mutable value type is encountered
     */
    public static Map<String, Object> freezeMetadata(Map<String, ?> metadata) {
        Objects.requireNonNull(metadata, "metadata must not be null");
        if (metadata instanceof DeepFrozenMap alreadyFrozen) {
            return alreadyFrozen;
        }
        return freezeMapInternal(metadata, new IdentityHashMap<>());
    }

    /**
     * Recursively deep-copies an arbitrary supported command input or metadata value
     * (returning defensive clones for {@code byte[]} and {@link JsonNode}, UTC
     * microsecond {@link Instant}s for temporal values, and deeply unmodifiable
     * containers for {@link Map}, {@link List}, and {@link Set}).
     *
     * @throws IllegalArgumentException if {@code value} contains a cycle, non-{@link String} map key,
     *                                  out-of-range timestamp, or unsupported mutable value type
     */
    public static Object freezeValue(Object value) {
        Object frozen = freezeValueInternal(value, new IdentityHashMap<>());
        return defensiveReadCopy(frozen);
    }

    private static BigInteger freezeBigInteger(BigInteger value) {
        Objects.requireNonNull(value, "value must not be null");
        return value.getClass() == BigInteger.class
                ? value
                : new BigInteger(value.toByteArray());
    }

    private static Object freezeValueInternal(Object value, IdentityHashMap<Object, Boolean> activeAncestors) {
        if (value == null) {
            return null;
        }
        if (value instanceof String
                || value instanceof UUID
                || value instanceof Boolean
                || value instanceof Integer
                || value instanceof Long
                || value instanceof Short
                || value instanceof Byte
                || value instanceof Double
                || value instanceof Float
                || value instanceof Character
                || value instanceof Enum<?>
                || value instanceof Event
                || value instanceof EngineState
                || value instanceof FrozenIdentity
                || value instanceof DeepFrozenMap
                || value instanceof DeepFrozenList
                || value instanceof DeepFrozenSet) {
            return value;
        }
        if (value instanceof Instant instant) {
            return freezeInstant(instant);
        }
        if (value instanceof OffsetDateTime offsetDateTime) {
            return freezeOffsetDateTime(offsetDateTime);
        }
        if (value instanceof ZonedDateTime zonedDateTime) {
            return freezeZonedDateTime(zonedDateTime);
        }
        if (value instanceof BigDecimal decimal) {
            return freezeDecimal(decimal, "decimal");
        }
        if (value instanceof BigInteger bigInt) {
            return freezeBigInteger(bigInt);
        }
        if (value instanceof ItemState itemState) {
            return freezeItemState(itemState);
        }
        if (value instanceof byte[] bytes) {
            return bytes.clone();
        }
        if (value instanceof JsonNode jsonNode) {
            return jsonNode.deepCopy();
        }
        if (value instanceof Map<?, ?> nestedMap) {
            return freezeMapInternal(nestedMap, activeAncestors);
        }
        if (value instanceof List<?> nestedList) {
            return freezeListInternal(nestedList, activeAncestors);
        }
        if (value instanceof Set<?> nestedSet) {
            return freezeSetInternal(nestedSet, activeAncestors);
        }
        throw new IllegalArgumentException(
                "Unsupported mutable or non-canonical value type in frozen command input/metadata: "
                        + value.getClass().getName()
        );
    }

    private static DeepFrozenMap freezeMapInternal(
            Map<?, ?> rawMap,
            IdentityHashMap<Object, Boolean> activeAncestors
    ) {
        if (rawMap instanceof DeepFrozenMap alreadyFrozen) {
            return alreadyFrozen;
        }
        if (activeAncestors.put(rawMap, Boolean.TRUE) != null) {
            throw new IllegalArgumentException(
                    "Cyclic container reference detected while freezing command input/metadata"
            );
        }
        try {
            TreeMap<String, Object> sorted = new TreeMap<>();
            for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
                Object rawKey = Objects.requireNonNull(
                        entry.getKey(),
                        "metadata map keys must not be null"
                );
                if (!(rawKey instanceof String stringKey)) {
                    throw new IllegalArgumentException(
                            "metadata map keys must be java.lang.String, got: "
                                    + rawKey.getClass().getName()
                    );
                }
                sorted.put(stringKey, freezeValueInternal(entry.getValue(), activeAncestors));
            }
            return new DeepFrozenMap(new LinkedHashMap<>(sorted));
        } finally {
            activeAncestors.remove(rawMap);
        }
    }

    private static DeepFrozenList freezeListInternal(
            List<?> rawList,
            IdentityHashMap<Object, Boolean> activeAncestors
    ) {
        if (rawList instanceof DeepFrozenList alreadyFrozen) {
            return alreadyFrozen;
        }
        if (activeAncestors.put(rawList, Boolean.TRUE) != null) {
            throw new IllegalArgumentException(
                    "Cyclic container reference detected while freezing command input/metadata"
            );
        }
        try {
            List<Object> copied = new ArrayList<>(rawList.size());
            for (Object element : rawList) {
                copied.add(freezeValueInternal(element, activeAncestors));
            }
            return new DeepFrozenList(copied);
        } finally {
            activeAncestors.remove(rawList);
        }
    }

    private static DeepFrozenSet freezeSetInternal(
            Set<?> rawSet,
            IdentityHashMap<Object, Boolean> activeAncestors
    ) {
        if (rawSet instanceof DeepFrozenSet alreadyFrozen) {
            return alreadyFrozen;
        }
        if (activeAncestors.put(rawSet, Boolean.TRUE) != null) {
            throw new IllegalArgumentException(
                    "Cyclic container reference detected while freezing command input/metadata"
            );
        }
        try {
            List<Object> frozenElements = new ArrayList<>(rawSet.size());
            boolean allNonNullStrings = true;
            boolean sawNull = false;
            TreeSet<String> sortedStrings = new TreeSet<>();

            for (Object rawElement : rawSet) {
                Object frozen = freezeValueInternal(rawElement, activeAncestors);
                if (frozen == null) {
                    sawNull = true;
                } else if (frozen instanceof String s && allNonNullStrings) {
                    sortedStrings.add(s);
                } else {
                    allNonNullStrings = false;
                }
                if (!containsFrozenValue(frozenElements, frozen)) {
                    frozenElements.add(frozen);
                }
            }

            if (allNonNullStrings) {
                List<Object> canonicalOrder = new ArrayList<>(sortedStrings.size() + (sawNull ? 1 : 0));
                if (sawNull) {
                    canonicalOrder.add(null);
                }
                canonicalOrder.addAll(sortedStrings);
                return new DeepFrozenSet(canonicalOrder);
            }
            return new DeepFrozenSet(frozenElements);
        } finally {
            activeAncestors.remove(rawSet);
        }
    }

    private static boolean containsFrozenValue(List<Object> elements, Object candidate) {
        for (Object existing : elements) {
            if (frozenValuesEqual(existing, candidate)) {
                return true;
            }
        }
        return false;
    }

    private static Object defensiveReadCopy(Object storedValue) {
        if (storedValue instanceof byte[] bytes) {
            return bytes.clone();
        }
        if (storedValue instanceof JsonNode jsonNode) {
            return jsonNode.deepCopy();
        }
        return storedValue;
    }

    private static boolean frozenValuesEqual(Object left, Object right) {
        if (left == right) {
            return true;
        }
        if (left == null || right == null) {
            return false;
        }
        if (left instanceof byte[] leftBytes && right instanceof byte[] rightBytes) {
            return Arrays.equals(leftBytes, rightBytes);
        }
        return Objects.equals(left, right);
    }

    private static int frozenValueHash(Object value) {
        if (value == null) {
            return 0;
        }
        if (value instanceof byte[] bytes) {
            return Arrays.hashCode(bytes);
        }
        return value.hashCode();
    }

    private static UnsupportedOperationException immutableContainer() {
        return new UnsupportedOperationException("Frozen command input/metadata container is immutable");
    }

    private static final class DeepFrozenMap extends AbstractMap<String, Object> {

        private final LinkedHashMap<String, Object> backing;
        private transient Set<Entry<String, Object>> entrySetView;

        private DeepFrozenMap(LinkedHashMap<String, Object> backing) {
            this.backing = backing;
        }

        @Override
        public int size() {
            return backing.size();
        }

        @Override
        public boolean isEmpty() {
            return backing.isEmpty();
        }

        @Override
        public boolean containsKey(Object key) {
            return backing.containsKey(key);
        }

        @Override
        public boolean containsValue(Object value) {
            for (Object stored : backing.values()) {
                if (frozenValuesEqual(stored, value)) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public Object get(Object key) {
            return defensiveReadCopy(backing.get(key));
        }

        @Override
        public Set<String> keySet() {
            return Collections.unmodifiableSet(backing.keySet());
        }

        @Override
        public Collection<Object> values() {
            return Collections.unmodifiableCollection(super.values());
        }

        @Override
        public Set<Entry<String, Object>> entrySet() {
            Set<Entry<String, Object>> view = entrySetView;
            if (view == null) {
                view = Collections.unmodifiableSet(new EntrySetView());
                entrySetView = view;
            }
            return view;
        }

        @Override
        public Object put(String key, Object value) {
            throw immutableContainer();
        }

        @Override
        public void putAll(Map<? extends String, ?> m) {
            throw immutableContainer();
        }

        @Override
        public Object putIfAbsent(String key, Object value) {
            throw immutableContainer();
        }

        @Override
        public Object remove(Object key) {
            throw immutableContainer();
        }

        @Override
        public boolean remove(Object key, Object value) {
            throw immutableContainer();
        }

        @Override
        public boolean replace(String key, Object oldValue, Object newValue) {
            throw immutableContainer();
        }

        @Override
        public Object replace(String key, Object value) {
            throw immutableContainer();
        }

        @Override
        public void replaceAll(BiFunction<? super String, ? super Object, ?> function) {
            throw immutableContainer();
        }

        @Override
        public Object computeIfAbsent(String key, Function<? super String, ?> mappingFunction) {
            throw immutableContainer();
        }

        @Override
        public Object computeIfPresent(
                String key,
                BiFunction<? super String, ? super Object, ?> remappingFunction
        ) {
            throw immutableContainer();
        }

        @Override
        public Object compute(
                String key,
                BiFunction<? super String, ? super Object, ?> remappingFunction
        ) {
            throw immutableContainer();
        }

        @Override
        public Object merge(
                String key,
                Object value,
                BiFunction<? super Object, ? super Object, ?> remappingFunction
        ) {
            throw immutableContainer();
        }

        @Override
        public void clear() {
            throw immutableContainer();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o instanceof DeepFrozenMap otherFrozen) {
                if (backing.size() != otherFrozen.backing.size()) {
                    return false;
                }
                for (Entry<String, Object> entry : backing.entrySet()) {
                    String key = entry.getKey();
                    if (!otherFrozen.backing.containsKey(key)) {
                        return false;
                    }
                    if (!frozenValuesEqual(entry.getValue(), otherFrozen.backing.get(key))) {
                        return false;
                    }
                }
                return true;
            }
            return super.equals(o);
        }

        @Override
        public int hashCode() {
            int h = 0;
            for (Entry<String, Object> entry : backing.entrySet()) {
                h += Objects.hashCode(entry.getKey()) ^ frozenValueHash(entry.getValue());
            }
            return h;
        }

        private final class EntrySetView extends AbstractSet<Entry<String, Object>> {

            @Override
            public int size() {
                return backing.size();
            }

            @Override
            public boolean contains(Object o) {
                if (!(o instanceof Entry<?, ?> entry)) {
                    return false;
                }
                Object key = entry.getKey();
                if (!backing.containsKey(key)) {
                    return false;
                }
                return Objects.equals(defensiveReadCopy(backing.get(key)), entry.getValue());
            }

            @Override
            public Iterator<Entry<String, Object>> iterator() {
                Iterator<Entry<String, Object>> delegate = backing.entrySet().iterator();
                return new Iterator<>() {
                    @Override
                    public boolean hasNext() {
                        return delegate.hasNext();
                    }

                    @Override
                    public Entry<String, Object> next() {
                        Entry<String, Object> raw = delegate.next();
                        return new FrozenMapEntry(raw.getKey(), raw.getValue());
                    }
                };
            }
        }
    }

    private static final class FrozenMapEntry implements Map.Entry<String, Object> {

        private final String key;
        private final Object rawValue;

        private FrozenMapEntry(String key, Object rawValue) {
            this.key = key;
            this.rawValue = rawValue;
        }

        @Override
        public String getKey() {
            return key;
        }

        @Override
        public Object getValue() {
            return defensiveReadCopy(rawValue);
        }

        @Override
        public Object setValue(Object value) {
            throw immutableContainer();
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof Map.Entry<?, ?> other)) {
                return false;
            }
            return Objects.equals(key, other.getKey())
                    && Objects.equals(getValue(), other.getValue());
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(key) ^ frozenValueHash(rawValue);
        }

        @Override
        public String toString() {
            return key + "=" + getValue();
        }
    }

    private static final class DeepFrozenList extends AbstractList<Object> implements RandomAccess {

        private final List<Object> backing;

        private DeepFrozenList(List<Object> backing) {
            this.backing = backing;
        }

        @Override
        public Object get(int index) {
            return defensiveReadCopy(backing.get(index));
        }

        @Override
        public int size() {
            return backing.size();
        }

        @Override
        public boolean contains(Object o) {
            for (Object stored : backing) {
                if (frozenValuesEqual(stored, o)) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public boolean add(Object o) {
            throw immutableContainer();
        }

        @Override
        public void add(int index, Object element) {
            throw immutableContainer();
        }

        @Override
        public boolean addAll(Collection<?> c) {
            throw immutableContainer();
        }

        @Override
        public boolean addAll(int index, Collection<?> c) {
            throw immutableContainer();
        }

        @Override
        public Object set(int index, Object element) {
            throw immutableContainer();
        }

        @Override
        public Object remove(int index) {
            throw immutableContainer();
        }

        @Override
        public boolean remove(Object o) {
            throw immutableContainer();
        }

        @Override
        public boolean removeAll(Collection<?> c) {
            throw immutableContainer();
        }

        @Override
        public boolean retainAll(Collection<?> c) {
            throw immutableContainer();
        }

        @Override
        public boolean removeIf(Predicate<? super Object> filter) {
            throw immutableContainer();
        }

        @Override
        public void replaceAll(UnaryOperator<Object> operator) {
            throw immutableContainer();
        }

        @Override
        public void sort(Comparator<? super Object> c) {
            throw immutableContainer();
        }

        @Override
        public void clear() {
            throw immutableContainer();
        }

        @Override
        public List<Object> subList(int fromIndex, int toIndex) {
            return Collections.unmodifiableList(super.subList(fromIndex, toIndex));
        }

        @Override
        public Iterator<Object> iterator() {
            return listIterator(0);
        }

        @Override
        public ListIterator<Object> listIterator(int index) {
            if (index < 0 || index > backing.size()) {
                throw new IndexOutOfBoundsException("Index: " + index + ", Size: " + backing.size());
            }
            return new ListIterator<>() {
                private int cursor = index;

                @Override
                public boolean hasNext() {
                    return cursor < backing.size();
                }

                @Override
                public Object next() {
                    if (cursor >= backing.size()) {
                        throw new NoSuchElementException();
                    }
                    return defensiveReadCopy(backing.get(cursor++));
                }

                @Override
                public boolean hasPrevious() {
                    return cursor > 0;
                }

                @Override
                public Object previous() {
                    if (cursor <= 0) {
                        throw new NoSuchElementException();
                    }
                    return defensiveReadCopy(backing.get(--cursor));
                }

                @Override
                public int nextIndex() {
                    return cursor;
                }

                @Override
                public int previousIndex() {
                    return cursor - 1;
                }

                @Override
                public void remove() {
                    throw immutableContainer();
                }

                @Override
                public void set(Object e) {
                    throw immutableContainer();
                }

                @Override
                public void add(Object e) {
                    throw immutableContainer();
                }
            };
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o instanceof DeepFrozenList otherFrozen) {
                if (backing.size() != otherFrozen.backing.size()) {
                    return false;
                }
                for (int i = 0; i < backing.size(); i++) {
                    if (!frozenValuesEqual(backing.get(i), otherFrozen.backing.get(i))) {
                        return false;
                    }
                }
                return true;
            }
            return super.equals(o);
        }

        @Override
        public int hashCode() {
            int hashCode = 1;
            for (Object element : backing) {
                hashCode = 31 * hashCode + frozenValueHash(element);
            }
            return hashCode;
        }
    }

    private static final class DeepFrozenSet extends AbstractSet<Object> {

        private final List<Object> elements;

        private DeepFrozenSet(List<Object> elements) {
            this.elements = elements;
        }

        @Override
        public int size() {
            return elements.size();
        }

        @Override
        public boolean contains(Object o) {
            return containsFrozenValue(elements, o);
        }

        @Override
        public boolean add(Object o) {
            throw immutableContainer();
        }

        @Override
        public boolean addAll(Collection<?> c) {
            throw immutableContainer();
        }

        @Override
        public boolean remove(Object o) {
            throw immutableContainer();
        }

        @Override
        public boolean removeAll(Collection<?> c) {
            throw immutableContainer();
        }

        @Override
        public boolean retainAll(Collection<?> c) {
            throw immutableContainer();
        }

        @Override
        public boolean removeIf(Predicate<? super Object> filter) {
            throw immutableContainer();
        }

        @Override
        public void clear() {
            throw immutableContainer();
        }

        @Override
        public Iterator<Object> iterator() {
            return new Iterator<>() {
                private int cursor = 0;

                @Override
                public boolean hasNext() {
                    return cursor < elements.size();
                }

                @Override
                public Object next() {
                    if (cursor >= elements.size()) {
                        throw new NoSuchElementException();
                    }
                    return defensiveReadCopy(elements.get(cursor++));
                }

                @Override
                public void remove() {
                    throw immutableContainer();
                }
            };
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o instanceof DeepFrozenSet otherFrozen) {
                if (elements.size() != otherFrozen.elements.size()) {
                    return false;
                }
                for (Object elem : elements) {
                    if (!containsFrozenValue(otherFrozen.elements, elem)) {
                        return false;
                    }
                }
                return true;
            }
            return super.equals(o);
        }

        @Override
        public int hashCode() {
            int h = 0;
            for (Object element : elements) {
                h += frozenValueHash(element);
            }
            return h;
        }
    }
}
