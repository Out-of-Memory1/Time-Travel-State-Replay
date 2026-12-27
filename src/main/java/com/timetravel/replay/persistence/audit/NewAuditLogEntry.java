package com.timetravel.replay.persistence.audit;

import com.timetravel.replay.domain.events.Event;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable write-side specification for appending a new row to {@code audit_log}
 * via {@link AuditLogDao#append(java.sql.Connection, NewAuditLogEntry)}
 * (WBS 3.1, 3.5).
 *
 * <p>Logical {@code event_type} resolution (via {@code EventTypeRegistry}) and
 * canonical {@code LONGTEXT} JSON serialization (via {@code CanonicalObjectMapper})
 * are performed deterministically by {@link AuditLogDao} from {@link #event()} so
 * fully qualified class names or non-canonical JSON can never be written.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains safe alongside canonical Jackson serialization conventions.
 *
 * @param commandId idempotency key mapped to {@code audit_log.command_id} ({@code BINARY(16) UNIQUE})
 * @param entryKind classification mapped to {@code audit_log.entry_kind} ({@code DO}, {@code UNDO}, {@code REDO})
 * @param refLogId  referenced {@code log_id} for {@code UNDO}/{@code REDO} entries; {@code null} for {@code DO}
 * @param event     immutable domain event to serialize into {@code audit_log.payload}
 * @param createdAt app-frozen UTC timestamp truncated to microsecond precision for {@code DATETIME(6)}
 * @param prevHash  optional 32-byte previous-row SHA-256 digest ({@code BINARY(32) NULL}, WBS 7.3)
 * @param rowHash   optional 32-byte current-row SHA-256 digest ({@code BINARY(32) NULL}, WBS 7.3)
 */
public record NewAuditLogEntry(
        UUID commandId,
        EntryKind entryKind,
        Long refLogId,
        Event event,
        Instant createdAt,
        byte[] prevHash,
        byte[] rowHash
) {

    private static final HexFormat LOWER_HEX = HexFormat.of();

    public NewAuditLogEntry {
        Objects.requireNonNull(commandId, "commandId must not be null");
        Objects.requireNonNull(entryKind, "entryKind must not be null");
        validateRefLogId(entryKind, refLogId);
        Objects.requireNonNull(event, "event must not be null");
        if (event.payloadVersion() < 1 || event.payloadVersion() > Short.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "event.payloadVersion() must fit MySQL SMALLINT [1, " + Short.MAX_VALUE
                            + "], got: " + event.payloadVersion()
            );
        }
        if (event.actorId().length() > AuditLogDao.MAX_VARCHAR_64_LENGTH) {
            throw new IllegalArgumentException(
                    "event.actorId() length must be <= " + AuditLogDao.MAX_VARCHAR_64_LENGTH
                            + ", got: " + event.actorId().length()
            );
        }
        Objects.requireNonNull(createdAt, "createdAt must not be null");

        createdAt = createdAt.truncatedTo(ChronoUnit.MICROS);
        prevHash = copyOptionalSha256(prevHash, "prevHash");
        rowHash = copyOptionalSha256(rowHash, "rowHash");
    }

    /**
     * Creates a {@link EntryKind#DO} write entry using {@code event.occurredAt()}
     * as {@code createdAt}.
     */
    public static NewAuditLogEntry ofDo(UUID commandId, Event event) {
        Objects.requireNonNull(event, "event must not be null");
        return ofDo(commandId, event, event.occurredAt());
    }

    /**
     * Creates a {@link EntryKind#DO} write entry with an explicit UTC {@code createdAt}.
     */
    public static NewAuditLogEntry ofDo(UUID commandId, Event event, Instant createdAt) {
        return new NewAuditLogEntry(commandId, EntryKind.DO, null, event, createdAt, null, null);
    }

    /**
     * Creates an {@link EntryKind#UNDO} write entry referencing {@code refLogId}
     * and using {@code inverseEvent.occurredAt()} as {@code createdAt}.
     */
    public static NewAuditLogEntry ofUndo(UUID commandId, long refLogId, Event inverseEvent) {
        Objects.requireNonNull(inverseEvent, "inverseEvent must not be null");
        return ofUndo(commandId, refLogId, inverseEvent, inverseEvent.occurredAt());
    }

    /**
     * Creates an {@link EntryKind#UNDO} write entry referencing {@code refLogId}
     * with an explicit UTC {@code createdAt}.
     */
    public static NewAuditLogEntry ofUndo(
            UUID commandId,
            long refLogId,
            Event inverseEvent,
            Instant createdAt
    ) {
        Objects.requireNonNull(inverseEvent, "inverseEvent must not be null");
        return new NewAuditLogEntry(commandId, EntryKind.UNDO, refLogId, inverseEvent, createdAt, null, null);
    }

    /**
     * Creates a {@link EntryKind#REDO} write entry referencing {@code refLogId}
     * and using {@code event.occurredAt()} as {@code createdAt}.
     */
    public static NewAuditLogEntry ofRedo(UUID commandId, long refLogId, Event event) {
        Objects.requireNonNull(event, "event must not be null");
        return ofRedo(commandId, refLogId, event, event.occurredAt());
    }

    /**
     * Creates a {@link EntryKind#REDO} write entry referencing {@code refLogId}
     * with an explicit UTC {@code createdAt}.
     */
    public static NewAuditLogEntry ofRedo(
            UUID commandId,
            long refLogId,
            Event event,
            Instant createdAt
    ) {
        return new NewAuditLogEntry(commandId, EntryKind.REDO, refLogId, event, createdAt, null, null);
    }

    /**
     * Returns a copy of this entry carrying the optional 32-byte SHA-256 hash-chain
     * digests (WBS 7.3).
     */
    public NewAuditLogEntry withHashes(byte[] prevHash, byte[] rowHash) {
        return new NewAuditLogEntry(
                commandId,
                entryKind,
                refLogId,
                event,
                createdAt,
                prevHash,
                rowHash
        );
    }

    @Override
    public byte[] prevHash() {
        return prevHash == null ? null : prevHash.clone();
    }

    @Override
    public byte[] rowHash() {
        return rowHash == null ? null : rowHash.clone();
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof NewAuditLogEntry other)) {
            return false;
        }
        return Objects.equals(commandId, other.commandId)
                && entryKind == other.entryKind
                && Objects.equals(refLogId, other.refLogId)
                && Objects.equals(event, other.event)
                && Objects.equals(createdAt, other.createdAt)
                && Arrays.equals(prevHash, other.prevHash)
                && Arrays.equals(rowHash, other.rowHash);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(commandId, entryKind, refLogId, event, createdAt);
        result = 31 * result + Arrays.hashCode(prevHash);
        result = 31 * result + Arrays.hashCode(rowHash);
        return result;
    }

    @Override
    public String toString() {
        return "NewAuditLogEntry["
                + "commandId=" + commandId
                + ", entryKind=" + entryKind
                + ", refLogId=" + refLogId
                + ", event=" + event
                + ", createdAt=" + createdAt
                + ", prevHash=" + formatHash(prevHash)
                + ", rowHash=" + formatHash(rowHash)
                + ']';
    }

    static void validateRefLogId(EntryKind entryKind, Long refLogId) {
        if (entryKind.requiresRefLogId()) {
            if (refLogId == null || refLogId <= 0) {
                throw new IllegalArgumentException(
                        "refLogId must be > 0 for " + entryKind + " entries, got: " + refLogId
                );
            }
        } else if (refLogId != null) {
            throw new IllegalArgumentException(
                    "refLogId must be null for " + entryKind + " entries, got: " + refLogId
            );
        }
    }

    static byte[] copyOptionalSha256(byte[] hash, String fieldName) {
        if (hash == null) {
            return null;
        }
        if (hash.length != AuditLogDao.SHA256_BINARY_LENGTH) {
            throw new IllegalArgumentException(
                    fieldName + " must be " + AuditLogDao.SHA256_BINARY_LENGTH
                            + " bytes (BINARY(32)), got: " + hash.length
            );
        }
        return hash.clone();
    }

    static String formatHash(byte[] hash) {
        return hash == null ? "null" : LOWER_HEX.formatHex(hash);
    }
}
