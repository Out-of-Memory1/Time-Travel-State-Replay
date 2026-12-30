package com.timetravel.replay.command;

import com.timetravel.replay.domain.events.Event;
import com.timetravel.replay.persistence.audit.AuditLogEntry;

import java.util.Objects;
import java.util.UUID;

/**
 * Immutable outcome of an idempotent audit-log write performed by {@link IdempotencyGuard}
 * (WBS 4.5).
 *
 * <p>Every outcome carries the idempotency key {@link #commandId()} and the authoritative
 * {@code audit_log.log_id} for that key ({@link #logId()}):
 * <ul>
 *     <li>{@link Appended}: this call inserted a new {@code audit_log} row.</li>
 *     <li>{@link Duplicate}: {@code command_id} was already logged, so the original
 *         {@code log_id} is returned and nothing new was written.</li>
 * </ul>
 *
 * <p>No {@code get*} or {@code is*} helper methods are declared; callers distinguish the two
 * cases with an exhaustive {@code switch} over the sealed hierarchy.
 */
public sealed interface IdempotencyResult permits IdempotencyResult.Appended, IdempotencyResult.Duplicate {

    /** Returns the idempotency key ({@code audit_log.command_id}). */
    UUID commandId();

    /** Returns the positive {@code audit_log.log_id} associated with {@link #commandId()}. */
    long logId();

    /**
     * A new {@code audit_log} row was inserted for {@code commandId} at {@code logId}.
     *
     * @param commandId idempotency key that was appended
     * @param logId     newly generated positive {@code log_id}
     * @param event     immutable domain event that was persisted
     */
    record Appended(UUID commandId, long logId, Event event) implements IdempotencyResult {

        public Appended {
            Objects.requireNonNull(commandId, "commandId must not be null");
            requirePositiveLogId(logId);
            Objects.requireNonNull(event, "event must not be null");
        }
    }

    /**
     * {@code commandId} was already present in {@code audit_log}; the original row is
     * returned unchanged and nothing new was written.
     *
     * @param commandId idempotency key that was resubmitted
     * @param logId     original positive {@code log_id} (equal to {@code original.logId()})
     * @param original  immutable original persisted row
     */
    record Duplicate(UUID commandId, long logId, AuditLogEntry original) implements IdempotencyResult {

        public Duplicate {
            Objects.requireNonNull(commandId, "commandId must not be null");
            requirePositiveLogId(logId);
            Objects.requireNonNull(original, "original must not be null");
            if (original.logId() != logId) {
                throw new IllegalArgumentException(
                        "logId " + logId + " must equal original.logId() " + original.logId()
                );
            }
            if (!commandId.equals(original.commandId())) {
                throw new IllegalArgumentException(
                        "commandId " + commandId + " must equal original.commandId() " + original.commandId()
                );
            }
        }

        /** Creates a {@link Duplicate} from the original persisted {@code audit_log} row. */
        public static Duplicate of(AuditLogEntry original) {
            Objects.requireNonNull(original, "original must not be null");
            return new Duplicate(original.commandId(), original.logId(), original);
        }
    }

    private static void requirePositiveLogId(long logId) {
        if (logId <= 0) {
            throw new IllegalArgumentException("logId must be > 0, got: " + logId);
        }
    }
}
