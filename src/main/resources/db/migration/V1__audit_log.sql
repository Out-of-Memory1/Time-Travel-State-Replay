-- WBS 1.3 / 3.1: Append-only audit log (single source of truth).
-- The InnoDB primary key is already the clustered index, so log_id needs no separate index.
-- Payload uses LONGTEXT (not JSON) because MySQL normalizes JSON and breaks hashes.
CREATE TABLE audit_log (
    log_id          BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    command_id      BINARY(16)               NOT NULL UNIQUE,   -- idempotency key
    entry_kind      ENUM('DO','UNDO','REDO') NOT NULL,
    ref_log_id      BIGINT UNSIGNED          NULL,              -- set for UNDO/REDO entries
    event_type      VARCHAR(64)              NOT NULL,          -- logical event name
    payload_version SMALLINT                 NOT NULL,
    target_id       BINARY(16)               NOT NULL,
    actor_id        VARCHAR(64)              NOT NULL,
    payload         LONGTEXT                 NOT NULL,          -- canonical JSON text
    created_at      DATETIME(6)              NOT NULL,          -- UTC, frozen by the app
    prev_hash       BINARY(32)               NULL,              -- optional hash chain (WBS 7.3)
    row_hash        BINARY(32)               NULL,              -- optional hash chain (WBS 7.3)
    INDEX idx_target_history (target_id, log_id),
    INDEX idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
