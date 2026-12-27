-- WBS 3.4: Split MySQL 8 least-privilege grants for the Time-Travel State Replay & Audit Engine.
--
-- Apply this template as a MySQL admin/root user AFTER Flyway migrations (V1__audit_log.sql,
-- V2__snapshots.sql, V3__projection.sql) have created the tables. Do NOT place user/grant DDL
-- in src/main/resources/db/migration/ so credentials remain outside schema migrations.
--
-- Placeholders (substitute per environment before executing):
--   {{DB_NAME}}              Target schema name (e.g., replay_engine)
--   {{APP_USER}}             Runtime application user
--   {{APP_PASSWORD}}         Runtime application user password
--   {{MAINTENANCE_USER}}     Retention / maintenance user (WBS 7.4)
--   {{MAINTENANCE_PASSWORD}} Retention / maintenance user password

-- ---------------------------------------------------------------------------
-- 1. Application user (runtime reads/writes)
-- ---------------------------------------------------------------------------
CREATE USER IF NOT EXISTS '{{APP_USER}}'@'%' IDENTIFIED BY '{{APP_PASSWORD}}';

-- audit_log: append-only (no UPDATE, DELETE, ALTER, or DROP).
-- LAST_INSERT_ID() requires no additional privilege beyond INSERT; SELECT enables
-- log_id readback, streaming replay, and idempotency lookups.
GRANT INSERT, SELECT ON `{{DB_NAME}}`.`audit_log` TO '{{APP_USER}}'@'%';

-- Domain projection table(s): full CRUD for live read-model updates and rebuilds.
GRANT SELECT, INSERT, UPDATE, DELETE ON `{{DB_NAME}}`.`items` TO '{{APP_USER}}'@'%';

-- snapshots: inline SnapshotStore writes on the single writer thread (WBS 3.6 / 5.8).
-- No DELETE privilege — retention deletes belong exclusively to the maintenance user.
--
-- Alternative dedicated snapshot role (if SnapshotStore is moved out of the app user):
--   REVOKE INSERT, UPDATE ON `{{DB_NAME}}`.`snapshots` FROM '{{APP_USER}}'@'%';
--   CREATE ROLE IF NOT EXISTS 'snapshot_writer';
--   GRANT INSERT, UPDATE ON `{{DB_NAME}}`.`snapshots` TO 'snapshot_writer';
--   GRANT 'snapshot_writer' TO '<snapshot_writer_user>'@'%';
--   SET DEFAULT ROLE 'snapshot_writer' TO '<snapshot_writer_user>'@'%';
GRANT SELECT, INSERT, UPDATE ON `{{DB_NAME}}`.`snapshots` TO '{{APP_USER}}'@'%';

-- ---------------------------------------------------------------------------
-- 2. Maintenance user (snapshot retention deletes — WBS 7.4)
-- ---------------------------------------------------------------------------
CREATE USER IF NOT EXISTS '{{MAINTENANCE_USER}}'@'%' IDENTIFIED BY '{{MAINTENANCE_PASSWORD}}';

-- SELECT is required by MySQL 8 to evaluate WHERE predicates on retention DELETE statements.
-- No privileges on audit_log or items.
GRANT SELECT, DELETE ON `{{DB_NAME}}`.`snapshots` TO '{{MAINTENANCE_USER}}'@'%';

FLUSH PRIVILEGES;
