package com.timetravel.replay.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.timetravel.replay.domain.state.EngineState;
import com.timetravel.replay.domain.state.ItemState;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Deterministic canonical JSON and SHA-256 state hashing utility (WBS 2.7).
 *
 * <p>Produces UTF-8 canonical JSON exclusively via {@link CanonicalObjectMapper#get()}
 * (alphabetical property sorting, map entries ordered by key, preserved
 * {@link java.math.BigDecimal} scale, ISO-8601 {@link java.time.Instant}
 * timestamps, and no polymorphic default typing), then computes a 32-byte
 * SHA-256 digest suitable for snapshot verification, boot checks, and drift
 * detection.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains safe alongside canonical Jackson serialization conventions.
 */
public final class StateHasher {

    private static final String SHA_256 = "SHA-256";
    private static final int DIGEST_LENGTH_BYTES = 32;
    private static final HexFormat LOWER_HEX = HexFormat.of();

    private StateHasher() {
    }

    /**
     * Serializes {@code state} into canonical JSON using {@link CanonicalObjectMapper#get()}.
     *
     * @throws NullPointerException  if {@code state} is {@code null}
     * @throws IllegalStateException if canonical JSON serialization fails
     */
    public static String canonicalJson(EngineState state) {
        Objects.requireNonNull(state, "state must not be null");
        return toCanonicalJson(state, "EngineState");
    }

    /**
     * Serializes {@code item} into canonical JSON using {@link CanonicalObjectMapper#get()}.
     *
     * @throws NullPointerException  if {@code item} is {@code null}
     * @throws IllegalStateException if canonical JSON serialization fails
     */
    public static String canonicalJson(ItemState item) {
        Objects.requireNonNull(item, "item must not be null");
        return toCanonicalJson(item, "ItemState");
    }

    /**
     * Computes the deterministic 32-byte SHA-256 digest of {@code state}'s canonical JSON.
     *
     * @return a new 32-byte SHA-256 digest array
     * @throws NullPointerException  if {@code state} is {@code null}
     * @throws IllegalStateException if canonical JSON serialization or SHA-256 hashing fails
     */
    public static byte[] sha256Bytes(EngineState state) {
        return digestUtf8(canonicalJson(state));
    }

    /**
     * Computes the deterministic 32-byte SHA-256 digest of {@code item}'s canonical JSON.
     *
     * @return a new 32-byte SHA-256 digest array
     * @throws NullPointerException  if {@code item} is {@code null}
     * @throws IllegalStateException if canonical JSON serialization or SHA-256 hashing fails
     */
    public static byte[] sha256Bytes(ItemState item) {
        return digestUtf8(canonicalJson(item));
    }

    /**
     * Computes the deterministic lowercase 64-character hexadecimal SHA-256 digest
     * of {@code state}'s canonical JSON.
     *
     * @throws NullPointerException  if {@code state} is {@code null}
     * @throws IllegalStateException if canonical JSON serialization or SHA-256 hashing fails
     */
    public static String sha256Hex(EngineState state) {
        return LOWER_HEX.formatHex(sha256Bytes(state));
    }

    /**
     * Computes the deterministic lowercase 64-character hexadecimal SHA-256 digest
     * of {@code item}'s canonical JSON.
     *
     * @throws NullPointerException  if {@code item} is {@code null}
     * @throws IllegalStateException if canonical JSON serialization or SHA-256 hashing fails
     */
    public static String sha256Hex(ItemState item) {
        return LOWER_HEX.formatHex(sha256Bytes(item));
    }

    /**
     * Formats a 32-byte SHA-256 digest as a lowercase 64-character hexadecimal string.
     *
     * @throws NullPointerException     if {@code digest} is {@code null}
     * @throws IllegalArgumentException if {@code digest.length != 32}
     */
    public static String toHex(byte[] digest) {
        Objects.requireNonNull(digest, "digest must not be null");
        if (digest.length != DIGEST_LENGTH_BYTES) {
            throw new IllegalArgumentException(
                    "SHA-256 digest must be " + DIGEST_LENGTH_BYTES + " bytes, got: " + digest.length
            );
        }
        return LOWER_HEX.formatHex(digest);
    }

    private static String toCanonicalJson(Object value, String typeLabel) {
        try {
            return CanonicalObjectMapper.get().writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(
                    "Failed to serialize " + typeLabel + " to canonical JSON: " + e.getOriginalMessage(),
                    e
            );
        }
    }

    private static byte[] digestUtf8(String canonicalJson) {
        try {
            MessageDigest digest = MessageDigest.getInstance(SHA_256);
            return digest.digest(canonicalJson.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 MessageDigest algorithm is unavailable", e);
        }
    }
}
