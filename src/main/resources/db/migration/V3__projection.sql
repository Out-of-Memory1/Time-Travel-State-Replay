-- WBS 1.3 / 3.3: Materialized read projection table for current item state.
-- App-generated BINARY(16) IDs and explicit version column for optimistic concurrency.
-- No AUTO_INCREMENT, no DEFAULT CURRENT_TIMESTAMP, and no triggers to preserve deterministic replay.
CREATE TABLE items (
    id              BINARY(16)      NOT NULL PRIMARY KEY,
    name            VARCHAR(255)    NOT NULL,
    payload         LONGTEXT        NOT NULL,
    version         BIGINT UNSIGNED NOT NULL,
    updated_at      DATETIME(6)     NOT NULL                    -- UTC, frozen by the app
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
