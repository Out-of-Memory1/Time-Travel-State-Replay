# Time-Travel State Replay — Workspace Rules

## Tech Stack & Architecture
- **Language & Build:** Java 21, Maven (offline-first runs).
- **Database:** MySQL 8.0, Flyway (`V1__audit_log.sql`, `V2__snapshots.sql`, `V3__projection.sql`), least-privilege grants (`mysql_grants.sql`).
- **Testing:** JUnit 5, `jqwik` (`tries = 1000` for property tests), Testcontainers (`mysql:8.0`, gated with `@Testcontainers(disabledWithoutDocker = true)`).
- **Packages:** Keep new classes under `com.timetravel.replay.*` matching existing `package-info.java` conventions.

## Coding Conventions (Strict)
- **No `get*` / `is*` methods** on records, value types, or command/context contracts.
- **Deep immutability:** Copy and defend mutable inputs (`Map`, `List`, `Set`, `byte[]`, Jackson `JsonNode`) on capture and read.
- **Deterministic time & IDs:** Use RFC 9562 UUIDv7 (`UuidV7Generator`) and truncate timestamps to UTC `ChronoUnit.MICROS` (matching MySQL `DATETIME(6)` bounds).
- **Transaction ownership:** Commands receive `TxContext` (lifecycle-guarded `Connection`). Never call `commit()`, `rollback()`, `close()`, or alter auto-commit/isolation inside a command.

## Do Not Touch (Unless Explicitly Requested)
- `pom.xml`
- `V1__audit_log.sql`, `V2__snapshots.sql`, `V3__projection.sql`
- `mysql_grants.sql`
- Already-verified Module 3.0 persistence DAOs (`AuditLogDao`, `SnapshotStore`, `ProjectionDao`)

## Test Commands & Docker Discipline
- **Docker Desktop stays quit** during offline drafting to preserve RAM.
- **Offline tests (default):**
  ```bash
  mvn test -o "-Daether.syncContext.named.factory=noop" "-Dtest=!FoundationSmokeTest"