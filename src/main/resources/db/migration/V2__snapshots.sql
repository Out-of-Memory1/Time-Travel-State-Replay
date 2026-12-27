-- WBS 1.3 / 3.2: State snapshots referencing the audit log position.
-- No foreign key to audit_log so snapshots can capture baseline/empty state (last_log_id NULL).
CREATE TABLE snapshots (
    snapshot_id     BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    last_log_id     BIGINT UNSIGNED NULL UNIQUE,                -- NULL for baseline/initial state
    format_version  SMALLINT        NOT NULL,
    state_payload   LONGTEXT        NOT NULL,                   -- canonical serialized state payload
    state_hash      BINARY(32)      NOT NULL,                   -- SHA-256 hash of state_payload
    undo_stack      TEXT            NOT NULL,                   -- JSON array of log_ids
    redo_stack      TEXT            NOT NULL,                   -- JSON array of log_ids
    created_at      DATETIME(6)     NOT NULL                    -- UTC, frozen by the app
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
