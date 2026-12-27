package com.timetravel.replay.persistence.audit;

import com.timetravel.replay.domain.events.Event;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable persisted row read from {@code audit_log} (WBS 3.1, 3.5).
 *
 * <p>Preserves both the exact stored database columns (including the stored
 * {@code payload_version} and raw canonical {@code LONGTEXT} {@code payload})
 * and the upcasted, strongly typed {@link Event} deserialized via
 * {@link com.timetravel.replay.domain.events.EventUpcasterChain}.
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared so the API
 * remains safe alongside canonical Jackson serialization conventions.
 *
 * @param logId          strictly positive {@code AUTO_INCREMENT} primary key ({@code BIGINT UNSIGNED})
 * @param commandId      idempotency key ({@code BINARY(16) NOT NULL UNIQUE})
 * @param entryKind      log entry classification ({@code DO}, {@code UNDO}, or {@code REDO})
 * @param refLogId       referenced {@code log_id} for {@code UNDO}/{@code REDO}; {@code null} for {@code DO}
 * @param eventType      stable logical event name ({@code VARCHAR(64)}, never an FQCN)
 * @param payloadVersion stored schema version column ({@code SMALLINT NOT NULL})
 * @param targetId       primary target item identifier ({@code BINARY(16) NOT NULL})
 * @param actorId        initiating actor identifier ({@code VARCHAR(64) NOT NULL})
 * @param payload        raw stored canonical JSON text ({@code LONGTEXT NOT NULL})
 * @param createdAt      UTC timestamp truncated to microsecond precision ({@code DATETIME(6) NOT NULL})
 * @param prevHash       optional 32-byte previous-row SHA-256 digest ({@code BINARY(32) NULL})
 * @param rowHash        optional 32-byte current-row SHA-256 digest ({@code BINARY(32) NULL})
 * @param event          deserialized (and upcasted, when applicable) domain {@link Event}
 */
public record AuditLogEntry(
        long logId,
        UUID commandId,
        EntryKind entryKind,
        Long refLogId,
        String eventType,
        int payloadVersion,
        UUID targetId,
        String actorId,
        String payload,
        Instant createdAt,
        byte[] prevHash,
        byte[] rowHash,
        Event event
) {

    public AuditLogEntry {
        if (logId <= 0) {
            throw new IllegalArgumentException("logId must be > 0, got: " + logId);
        }
        Objects.requireNonNull(commandId, "commandId must not be null");
        Objects.requireNonNull(entryKind, "entryKind must not be null");
        NewAuditLogEntry.validateRefLogId(entryKind, refLogId);

        if (eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException("eventType must not be null or blank");
        }
        if (!eventType.equals(eventType.strip())) {
            throw new IllegalArgumentException(
                    "eventType must not have leading or trailing whitespace: '" + eventType + "'"
            );
        }
        if (eventType.length() > AuditLogDao.MAX_VARCHAR_64_LENGTH) {
            throw new IllegalArgumentException(
                    "eventType length must be <= " + AuditLogDao.MAX_VARCHAR_64_LENGTH
                            + ", got: " + eventType.length()
            );
        }

        if (payloadVersion < 1 || payloadVersion > Short.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "payloadVersion must fit MySQL SMALLINT [1, " + Short.MAX_VALUE
                            + "], got: " + payloadVersion
            );
        }

        Objects.requireNonNull(targetId, "targetId must not be null");

        if (actorId == null || actorId.isBlank()) {
            throw new IllegalArgumentException("actorId must not be null or blank");
        }
        if (actorId.length() > AuditLogDao.MAX_VARCHAR_64_LENGTH) {
            throw new IllegalArgumentException(
                    "actorId length must be <= " + AuditLogDao.MAX_VARCHAR_64_LENGTH
                            + ", got: " + actorId.length()
            );
        }

        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException("payload must not be null or blank");
        }

        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(event, "event must not be null");

        if (eventType.equals(event.getClass().getName())
                || eventType.equals(event.getClass().getCanonicalName())) {
            throw new IllegalArgumentException(
                    "eventType must be a stable logical name, never a fully qualified class name: " + eventType
            );
        }

        createdAt = createdAt.truncatedTo(ChronoUnit.MICROS);
        prevHash = NewAuditLogEntry.copyOptionalSha256(prevHash, "prevHash");
        rowHash = NewAuditLogEntry.copyOptionalSha256(rowHash, "rowHash");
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
        if (!(obj instanceof AuditLogEntry other)) {
            return false;
        }
        return logId == other.logId
                && Objects.equals(commandId, other.commandId)
                && entryKind == other.entryKind
                && Objects.equals(refLogId, other.refLogId)
                && Objects.equals(eventType, other.eventType)
                && payloadVersion == other.payloadVersion
                && Objects.equals(targetId, other.targetId)
                && Objects.equals(actorId, other.actorId)
                && Objects.equals(payload, other.payload)
                && Objects.equals(createdAt, other.createdAt)
                && Arrays.equals(prevHash, other.prevHash)
                && Arrays.equals(rowHash, other.rowHash)
                && Objects.equals(event, other.event);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(
                logId,
                commandId,
                entryKind,
                refLogId,
                eventType,
                payloadVersion,
                targetId,
                actorId,
                payload,
                createdAt,
                event
        );
        result = 31 * result + Arrays.hashCode(prevHash);
        result = 31 * result + Arrays.hashCode(rowHash);
        return result;
    }

    @Override
    public String toString() {
        return "AuditLogEntry["
                + "logId=" + logId
                + ", commandId=" + commandId
                + ", entryKind=" + entryKind
                + ", refLogId=" + refLogId
                + ", eventType=" + eventType
                + ", payloadVersion=" + payloadVersion
                + ", targetId=" + targetId
                + ", actorId=" + actorId
                + ", payload=" + payload
                + ", createdAt=" + createdAt
                + ", prevHash=" + NewAuditLogEntry.formatHash(prevHash)
                + ", rowHash=" + NewAuditLogEntry.formatHash(rowHash)
                + ", event=" + event
                + ']';
    }
}
