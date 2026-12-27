package com.timetravel.replay.command;

import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * Deterministic, time-ordered RFC 9562 UUID version 7 generator and layout utility
 * for freezing command, event, and domain entity identifiers (WBS 4.2).
 *
 * <p>Bit layout (RFC 9562 Section 5.7):
 * <ul>
 *     <li><strong>Bits 0..47 ({@code unix_ts_ms}):</strong> 48-bit unsigned big-endian
 *         Unix epoch timestamp in milliseconds ({@code [0, 281_474_976_710_655]}).</li>
 *     <li><strong>Bits 48..51 ({@code ver}):</strong> 4-bit version {@code 0b0111} ({@code 7}).</li>
 *     <li><strong>Bits 52..63 ({@code rand_a}):</strong> 12-bit pseudo-random / monotonic
 *         sub-millisecond counter high segment.</li>
 *     <li><strong>Bits 64..65 ({@code var}):</strong> 2-bit RFC 4122 / RFC 9562 variant
 *         {@code 0b10} ({@link UUID#variant()} {@code == 2}).</li>
 *     <li><strong>Bits 66..127 ({@code rand_b}):</strong> 62-bit pseudo-random / monotonic
 *         sub-millisecond counter low segment.</li>
 * </ul>
 *
 * <p>Monotonicity &amp; determinism guarantees (RFC 9562 Section 6.2):
 * <ul>
 *     <li>When the injected {@link Clock} advances to a strictly greater millisecond,
 *         fresh 74-bit entropy ({@code rand_a} + {@code rand_b}) is drawn from the
 *         configured entropy source.</li>
 *     <li>When multiple UUIDs are generated within the same millisecond—or if the
 *         clock steps backward—the 74-bit {@code (rand_a, rand_b)} payload increments
 *         monotonically by {@code +1} (advancing the logical millisecond by {@code +1}
 *         and re-seeding entropy on full 74-bit counter carry), guaranteeing strictly
 *         increasing unsigned 128-bit {@code BINARY(16)} order.</li>
 *     <li>Injecting a fixed or scripted {@link Clock} and deterministic entropy source
 *         produces repeatable, bit-for-bit identical UUIDv7 sequences in offline tests.</li>
 * </ul>
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API remains
 * aligned with project conventions.
 */
public final class UuidV7Generator {

    /**
     * RFC 9562 UUID version number for time-ordered UUIDv7 ({@code 7}).
     */
    public static final int VERSION = 7;

    /**
     * RFC 4122 / RFC 9562 variant number reported by {@link UUID#variant()} ({@code 2}, top bits {@code 0b10}).
     */
    public static final int RFC_4122_VARIANT = 2;

    /**
     * Byte length of MySQL {@code BINARY(16)} UUID columns.
     */
    public static final int BINARY_LENGTH = 16;

    /**
     * Maximum unsigned 48-bit Unix epoch millisecond value ({@code 2^48 - 1 = 281_474_976_710_655},
     * corresponding to {@code +10889-08-02T05:31:50.655Z}).
     */
    public static final long MAX_UNIX_EPOCH_MILLIS = 0xFFFF_FFFF_FFFFL;

    /**
     * Maximum 12-bit {@code rand_a} value ({@code 2^12 - 1 = 4095}).
     */
    public static final int MAX_RAND_A = 0xFFF;

    /**
     * Maximum 62-bit {@code rand_b} value ({@code 2^62 - 1}).
     */
    public static final long MAX_RAND_B = 0x3FFF_FFFF_FFFF_FFFFL;

    private static final int ENTROPY_BUFFER_BYTES = 10;
    private static final long VERSION_7_BITS = 0x7000L;
    private static final long VARIANT_2_BITS = 0x8000_0000_0000_0000L;

    private final Clock clock;
    private final Supplier<RandomBits> entropySupplier;

    private long lastEpochMillis = -1L;
    private int lastRandA = 0;
    private long lastRandB = 0L;

    /**
     * Injectable byte-oriented entropy source for deterministic UUIDv7 testing.
     *
     * <p>Implementations fill the supplied 10-byte buffer where bytes {@code 0..1}
     * seed the 12-bit {@code rand_a} field and bytes {@code 2..9} seed the 62-bit
     * {@code rand_b} field.
     */
    @FunctionalInterface
    public interface EntropySource {

        /**
         * Fills {@code buffer} with random or deterministic entropy bytes.
         *
         * @param buffer non-null byte buffer to populate
         */
        void fillBytes(byte[] buffer);
    }

    private UuidV7Generator(Clock clock, Supplier<RandomBits> entropySupplier) {
        Objects.requireNonNull(clock, "clock must not be null");
        Objects.requireNonNull(entropySupplier, "entropySupplier must not be null");
        this.clock = ZoneOffset.UTC.equals(clock.getZone()) ? clock : clock.withZone(ZoneOffset.UTC);
        this.entropySupplier = entropySupplier;
    }

    /**
     * Creates a production {@link UuidV7Generator} backed by {@link Clock#systemUTC()}
     * and {@link SecureRandom}.
     */
    public static UuidV7Generator system() {
        return withClock(Clock.systemUTC());
    }

    /**
     * Creates a {@link UuidV7Generator} backed by {@code clock} (normalized to UTC)
     * and {@link SecureRandom}.
     *
     * @throws NullPointerException if {@code clock} is {@code null}
     */
    public static UuidV7Generator withClock(Clock clock) {
        Objects.requireNonNull(clock, "clock must not be null");
        SecureRandom secureRandom = new SecureRandom();
        return deterministic(clock, (RandomGenerator) secureRandom);
    }

    /**
     * Creates a deterministic {@link UuidV7Generator} backed by {@code clock}
     * (normalized to UTC) and {@code random}.
     *
     * @throws NullPointerException if {@code clock} or {@code random} is {@code null}
     */
    public static UuidV7Generator deterministic(Clock clock, RandomGenerator random) {
        Objects.requireNonNull(clock, "clock must not be null");
        Objects.requireNonNull(random, "random must not be null");
        return new UuidV7Generator(clock, () -> new RandomBits(
                (int) (random.nextLong() & MAX_RAND_A),
                random.nextLong() & MAX_RAND_B
        ));
    }

    /**
     * Creates a deterministic {@link UuidV7Generator} backed by {@code clock}
     * (normalized to UTC) and {@code longEntropy} (invoked twice per fresh millisecond
     * seed: first for 12-bit {@code rand_a}, second for 62-bit {@code rand_b}).
     *
     * @throws NullPointerException if {@code clock} or {@code longEntropy} is {@code null}
     */
    public static UuidV7Generator fromLongSupplier(Clock clock, LongSupplier longEntropy) {
        Objects.requireNonNull(clock, "clock must not be null");
        Objects.requireNonNull(longEntropy, "longEntropy must not be null");
        return new UuidV7Generator(clock, () -> new RandomBits(
                (int) (longEntropy.getAsLong() & MAX_RAND_A),
                longEntropy.getAsLong() & MAX_RAND_B
        ));
    }

    /**
     * Creates a deterministic {@link UuidV7Generator} backed by {@code clock}
     * (normalized to UTC) and byte-oriented {@code byteEntropy}.
     *
     * @throws NullPointerException if {@code clock} or {@code byteEntropy} is {@code null}
     */
    public static UuidV7Generator deterministic(Clock clock, EntropySource byteEntropy) {
        Objects.requireNonNull(clock, "clock must not be null");
        Objects.requireNonNull(byteEntropy, "byteEntropy must not be null");
        return new UuidV7Generator(clock, () -> {
            byte[] buf = new byte[ENTROPY_BUFFER_BYTES];
            byteEntropy.fillBytes(buf);
            int randA = (((buf[0] & 0xFF) << 8) | (buf[1] & 0xFF)) & MAX_RAND_A;
            long randB = ByteBuffer.wrap(buf, 2, Long.BYTES).getLong() & MAX_RAND_B;
            return new RandomBits(randA, randB);
        });
    }

    /**
     * Creates a deterministic {@link UuidV7Generator} backed by {@code clock}
     * (normalized to UTC) and a seeded {@link SplittableRandom}.
     *
     * @throws NullPointerException if {@code clock} is {@code null}
     */
    public static UuidV7Generator fromSeed(Clock clock, long seed) {
        Objects.requireNonNull(clock, "clock must not be null");
        return deterministic(clock, new SplittableRandom(seed));
    }

    /**
     * Returns the UTC-normalized {@link Clock} driving this generator.
     */
    public Clock clock() {
        return clock;
    }

    /**
     * Generates the next strictly monotonic, time-ordered RFC 9562 UUIDv7.
     *
     * @return non-null UUID with {@code version() == 7} and {@code variant() == 2}
     * @throws IllegalArgumentException if {@code clock.instant()} falls outside the
     *                                  unsigned 48-bit Unix epoch millisecond range
     * @throws IllegalStateException    if the 48-bit timestamp and 74-bit counter are
     *                                  exhausted at {@link #MAX_UNIX_EPOCH_MILLIS}
     */
    public synchronized UUID nextUuid() {
        Instant now = Objects.requireNonNull(clock.instant(), "clock.instant() must not be null");
        return nextUuidAt(now);
    }

    synchronized UUID nextUuidAt(Instant now) {
        long currentMillis = toUnixEpochMillis(now);
        if (currentMillis > lastEpochMillis) {
            lastEpochMillis = currentMillis;
            RandomBits seeded = Objects.requireNonNull(
                    entropySupplier.get(),
                    "entropySupplier result must not be null"
            );
            lastRandA = seeded.randA();
            lastRandB = seeded.randB();
        } else {
            long nextB = (lastRandB + 1L) & MAX_RAND_B;
            if (nextB != 0L) {
                lastRandB = nextB;
            } else {
                int nextA = (lastRandA + 1) & MAX_RAND_A;
                if (nextA != 0) {
                    lastRandA = nextA;
                    lastRandB = 0L;
                } else {
                    if (lastEpochMillis >= MAX_UNIX_EPOCH_MILLIS) {
                        throw new IllegalStateException(
                                "UUIDv7 48-bit timestamp and 74-bit monotonic counter exhausted at max epoch millis ("
                                        + MAX_UNIX_EPOCH_MILLIS + ")"
                        );
                    }
                    lastEpochMillis += 1L;
                    RandomBits seeded = Objects.requireNonNull(
                            entropySupplier.get(),
                            "entropySupplier result must not be null"
                    );
                    lastRandA = seeded.randA();
                    lastRandB = seeded.randB();
                }
            }
        }
        return composeUnchecked(lastEpochMillis, lastRandA, lastRandB);
    }

    /**
     * Deterministically composes an RFC 9562 UUIDv7 from explicit field values
     * without reading any clock or entropy source.
     *
     * @param unixEpochMillis unsigned 48-bit Unix epoch milliseconds ({@code [0, MAX_UNIX_EPOCH_MILLIS]})
     * @param randA           12-bit {@code rand_a} field ({@code [0, 0xFFF]})
     * @param randB           62-bit {@code rand_b} field ({@code [0, 0x3FFF_FFFF_FFFF_FFFFL]})
     * @return immutable RFC 9562 version-7, variant-2 {@link UUID}
     * @throws IllegalArgumentException if any component lies outside its bit-width bounds
     */
    public static UUID compose(long unixEpochMillis, int randA, long randB) {
        if (unixEpochMillis < 0L || unixEpochMillis > MAX_UNIX_EPOCH_MILLIS) {
            throw new IllegalArgumentException(
                    "unixEpochMillis must fit unsigned 48-bit range [0, " + MAX_UNIX_EPOCH_MILLIS
                            + "], got: " + unixEpochMillis
            );
        }
        if (randA < 0 || randA > MAX_RAND_A) {
            throw new IllegalArgumentException(
                    "randA must fit unsigned 12-bit range [0, " + MAX_RAND_A + "], got: " + randA
            );
        }
        if (randB < 0L || randB > MAX_RAND_B) {
            throw new IllegalArgumentException(
                    "randB must fit unsigned 62-bit range [0, " + MAX_RAND_B + "], got: " + randB
            );
        }
        return composeUnchecked(unixEpochMillis, randA, randB);
    }

    /**
     * Deterministically composes an RFC 9562 UUIDv7 from a UTC {@link Instant}
     * (using its Unix epoch millisecond floor) and explicit {@code rand_a}/{@code rand_b} bits.
     *
     * @throws NullPointerException     if {@code timestamp} is {@code null}
     * @throws IllegalArgumentException if {@code timestamp}, {@code randA}, or {@code randB} is out of range
     */
    public static UUID compose(Instant timestamp, int randA, long randB) {
        return compose(toUnixEpochMillis(timestamp), randA, randB);
    }

    /**
     * Returns {@code true} if {@code uuid} is non-null, carries version {@code 7},
     * and carries RFC 4122 / RFC 9562 variant {@code 2} ({@code 0b10}).
     */
    public static boolean matchesV7Layout(UUID uuid) {
        return uuid != null
                && uuid.version() == VERSION
                && uuid.variant() == RFC_4122_VARIANT;
    }

    /**
     * Validates that {@code uuid} is non-null and conforms to RFC 9562 UUIDv7
     * version ({@code 7}) and variant ({@code 2}) bit layout.
     *
     * @return {@code uuid}
     * @throws NullPointerException     if {@code uuid} is {@code null}
     * @throws IllegalArgumentException if {@code uuid} does not have version 7 and RFC 4122 variant 2
     */
    public static UUID requireValidV7(UUID uuid) {
        Objects.requireNonNull(uuid, "uuid must not be null");
        if (uuid.version() != VERSION) {
            throw new IllegalArgumentException(
                    "Expected UUIDv7 (version 7), got version " + uuid.version() + " for UUID: " + uuid
            );
        }
        if (uuid.variant() != RFC_4122_VARIANT) {
            throw new IllegalArgumentException(
                    "Expected RFC 4122 / RFC 9562 variant 2 (0b10), got variant "
                            + uuid.variant() + " for UUID: " + uuid
            );
        }
        return uuid;
    }

    /**
     * Extracts the unsigned 48-bit Unix epoch millisecond timestamp from a valid UUIDv7.
     *
     * @throws NullPointerException     if {@code uuid} is {@code null}
     * @throws IllegalArgumentException if {@code uuid} is not a valid UUIDv7
     */
    public static long extractEpochMillis(UUID uuid) {
        requireValidV7(uuid);
        return (uuid.getMostSignificantBits() >>> 16) & MAX_UNIX_EPOCH_MILLIS;
    }

    /**
     * Extracts the embedded millisecond-precision UTC {@link Instant} from a valid UUIDv7.
     *
     * @throws NullPointerException     if {@code uuid} is {@code null}
     * @throws IllegalArgumentException if {@code uuid} is not a valid UUIDv7
     */
    public static Instant extractInstant(UUID uuid) {
        return Instant.ofEpochMilli(extractEpochMillis(uuid));
    }

    /**
     * Extracts the 12-bit {@code rand_a} field ({@code [0, 0xFFF]}) from a valid UUIDv7.
     *
     * @throws NullPointerException     if {@code uuid} is {@code null}
     * @throws IllegalArgumentException if {@code uuid} is not a valid UUIDv7
     */
    public static int extractRandA(UUID uuid) {
        requireValidV7(uuid);
        return (int) (uuid.getMostSignificantBits() & MAX_RAND_A);
    }

    /**
     * Extracts the 62-bit {@code rand_b} field ({@code [0, 0x3FFF_FFFF_FFFF_FFFFL]})
     * from a valid UUIDv7.
     *
     * @throws NullPointerException     if {@code uuid} is {@code null}
     * @throws IllegalArgumentException if {@code uuid} is not a valid UUIDv7
     */
    public static long extractRandB(UUID uuid) {
        requireValidV7(uuid);
        return uuid.getLeastSignificantBits() & MAX_RAND_B;
    }

    /**
     * Compares two UUIDs as unsigned 128-bit big-endian values, matching MySQL
     * {@code BINARY(16)} index ordering and canonical lowercase {@link UUID#toString()}
     * lexicographical ordering across the full 48-bit UUIDv7 timestamp range
     * (unlike {@link UUID#compareTo(UUID)}, which performs signed 64-bit comparison).
     *
     * @throws NullPointerException if {@code left} or {@code right} is {@code null}
     */
    public static int compareUnsigned(UUID left, UUID right) {
        Objects.requireNonNull(left, "left must not be null");
        Objects.requireNonNull(right, "right must not be null");
        int msbCmp = Long.compareUnsigned(left.getMostSignificantBits(), right.getMostSignificantBits());
        if (msbCmp != 0) {
            return msbCmp;
        }
        return Long.compareUnsigned(left.getLeastSignificantBits(), right.getLeastSignificantBits());
    }

    /**
     * Encodes {@code uuid} into a big-endian 16-byte array matching MySQL {@code BINARY(16)}
     * layout in {@code audit_log} and {@code items}.
     *
     * @throws NullPointerException if {@code uuid} is {@code null}
     */
    public static byte[] toBytes(UUID uuid) {
        Objects.requireNonNull(uuid, "uuid must not be null");
        ByteBuffer buffer = ByteBuffer.allocate(BINARY_LENGTH);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }

    /**
     * Decodes a big-endian 16-byte {@code BINARY(16)} array back into a {@link UUID}.
     *
     * @throws NullPointerException     if {@code bytes} is {@code null}
     * @throws IllegalArgumentException if {@code bytes.length != 16}
     */
    public static UUID fromBytes(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        if (bytes.length != BINARY_LENGTH) {
            throw new IllegalArgumentException(
                    "UUID binary representation must be " + BINARY_LENGTH + " bytes, got: " + bytes.length
            );
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    static long toUnixEpochMillis(Instant instant) {
        Objects.requireNonNull(instant, "instant must not be null");
        long seconds = instant.getEpochSecond();
        int nanos = instant.getNano();
        if (seconds < 0L) {
            throw new IllegalArgumentException(
                    "UUIDv7 timestamp must be >= 1970-01-01T00:00:00Z (0 epoch ms), got: " + instant
            );
        }
        final long millis;
        try {
            millis = Math.addExact(Math.multiplyExact(seconds, 1_000L), nanos / 1_000_000);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException(
                    "UUIDv7 timestamp exceeds unsigned 48-bit Unix epoch milliseconds [0, "
                            + MAX_UNIX_EPOCH_MILLIS + "]: " + instant,
                    e
            );
        }
        if (millis > MAX_UNIX_EPOCH_MILLIS) {
            throw new IllegalArgumentException(
                    "UUIDv7 timestamp exceeds unsigned 48-bit Unix epoch milliseconds [0, "
                            + MAX_UNIX_EPOCH_MILLIS + "]: " + instant + " (" + millis + " ms)"
            );
        }
        return millis;
    }

    private static UUID composeUnchecked(long unixEpochMillis, int randA, long randB) {
        long msb = ((unixEpochMillis & MAX_UNIX_EPOCH_MILLIS) << 16)
                | VERSION_7_BITS
                | (randA & MAX_RAND_A);
        long lsb = VARIANT_2_BITS | (randB & MAX_RAND_B);
        return new UUID(msb, lsb);
    }

    private record RandomBits(int randA, long randB) {
    }
}
