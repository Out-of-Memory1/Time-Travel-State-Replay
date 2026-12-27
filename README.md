# Time-Travel State Replay & Audit Engine

An event-sourced Java 21 backend core backed by MySQL 8, designed so an append-only audit log is the single source of truth for live state, undo/redo history, snapshots, and historical "as-of" queries.

## Current Status (WBS 1.1 — Implemented)

Only **WBS 1.1 (project structure)** is implemented today:

- Maven project configuration ([pom.xml](pom.xml)) targeting Java 21 (`maven.compiler.release = 21`, UTF-8, `maven-compiler-plugin` `3.13.0`), with **no runtime or test dependencies declared yet**.
- Base package `com.timetravel.replay` with a minimal [App.java](src/main/java/com/timetravel/replay/App.java) entrypoint.
- Standard Maven directory layout and `package-info.java` placeholders for all planned modules.
- [.gitignore](.gitignore) configured for Maven, compiled artifacts, IDE metadata, and OS files.

Everything beyond WBS 1.1 (connection pooling, Flyway migrations, domain model, persistence DAOs, single-writer engine, time-travel queries, and Testcontainers/jqwik suites) is **Planned** and not yet implemented.

## Project Structure

```text
.
├── .gitignore
├── pom.xml
├── README.md
└── src
    ├── main
    │   ├── java/com/timetravel/replay
    │   │   ├── App.java
    │   │   ├── command/package-info.java
    │   │   ├── config/package-info.java
    │   │   ├── domain
    │   │   │   ├── events/package-info.java
    │   │   │   ├── reducer/package-info.java
    │   │   │   └── state/package-info.java
    │   │   ├── engine/package-info.java
    │   │   ├── persistence
    │   │   │   ├── audit/package-info.java
    │   │   │   ├── projection/package-info.java
    │   │   │   └── snapshot/package-info.java
    │   │   └── serialization/package-info.java
    │   └── resources/.gitkeep
    └── test
        └── java/com/timetravel/replay/.gitkeep
```

### Package Responsibilities

| Package (`com.timetravel.replay.*`) | Status | Responsibility |
| --- | --- | --- |
| `domain.state` | Placeholder (Planned: 2.0) | Immutable domain state records. |
| `domain.events` | Placeholder (Planned: 2.0) | Sealed `Event` records, `inverse()` mappings, logical type registry, and schema upcasters. |
| `domain.reducer` | Placeholder (Planned: 2.0) | Single pure `apply(State, Event)` function shared by live execution, replay, and time travel. |
| `command` | Placeholder (Planned: 4.0) | Command contracts, concrete commands, and validation/conflict error types. |
| `engine` | Placeholder (Planned: 5.0–6.0) | Single-writer `CommandManager`, transaction boundary, undo/redo stacks, and rehydration. |
| `persistence.audit` | Placeholder (Planned: 3.0) | Append-only `audit_log` access and cursor-based streaming reads. |
| `persistence.snapshot` | Placeholder (Planned: 3.0) | Gzip-compressed snapshot persistence and SHA-256 hash verification. |
| `persistence.projection` | Placeholder (Planned: 3.0) | Optional read-model projection tables with optimistic concurrency checks. |
| `serialization` | Placeholder (Planned: 1.4 / 2.7) | Shared canonical Jackson `ObjectMapper` configuration and state hashing. |
| `config` | Placeholder (Planned: 1.2–1.3) | Datasource, HikariCP connection pool, and environment configuration. |

## Getting Started (Current Skeleton)

### Prerequisites

- **JDK 21+** (the project compiles with `--release 21` to enforce Java 21 API and bytecode compatibility).
- **Maven** is optional for the current skeleton since no external dependencies are declared yet, though it will be required starting with **WBS 1.2–1.5**.

### Build and Run with `javac` / `java` (no Maven required)

On Windows (PowerShell):

```powershell
javac --release 21 -d target/classes (Get-ChildItem -Recurse -Filter *.java src/main/java | ForEach-Object { $_.FullName })
java -cp target/classes com.timetravel.replay.App
```

On macOS / Linux:

```bash
javac --release 21 -d target/classes $(find src/main/java -name '*.java')
java -cp target/classes com.timetravel.replay.App
```

### Build and Run with Maven

```bash
mvn compile
java -cp target/classes com.timetravel.replay.App
```

Expected output:

```text
Time-Travel State Replay & Audit Engine initialized.
```

## Planned Architecture & Invariants

All upcoming modules are designed to preserve six core invariants:

1. **`log_id` is the sole ordering key.** Timestamps are used only to map an "as of time `T`" query to a `log_id`.
2. **The log is never edited.** Undo and redo append compensating entries (`UNDO` / `REDO`); rows in `audit_log` are never updated or deleted.
3. **Memory changes only after commit.** In-memory state and undo/redo stacks mutate only after the database transaction commits.
4. **There is exactly one writer.** A single writer thread handles writes within a JVM, and a MySQL `GET_LOCK` lease prevents a second writer instance from starting.
5. **There is exactly one reducer.** `State apply(State, Event)` is the sole implementation of domain transitions across live execution, replay, and time travel.
6. **History replays the same way forever.** Versioned event payloads, `LONGTEXT` storage (to prevent MySQL `JSON` normalization from altering hashes), and upcasters keep historical events replayable across schema changes.

## Roadmap (WBS 1.0–8.0)

| Module | Status | Scope |
| --- | --- | --- |
| **1.0 Foundation & environment** | **In Progress (1.1 done)** | Maven + Java 21 package layout (**1.1**), HikariCP pooling (1.2), Flyway migrations `V1`–`V3` (1.3), canonical Jackson `ObjectMapper` (1.4), JUnit 5 + Testcontainers (MySQL 8) + jqwik harness (1.5). |
| **2.0 Domain model** | Planned | Immutable state records, sealed `Event` records (`ItemCreated`, `ItemUpdated`, `ItemDeleted`), pure reducer, `inverse()`, logical type registry, upcaster chain, SHA-256 state hash. |
| **3.0 Persistence layer** | Planned | Append-only `audit_log` (`LONGTEXT` payloads, idempotency key, `DO`/`UNDO`/`REDO`), gzipped `snapshots` with hashes, optional projections, split DB privileges, `AuditLogDao`, `SnapshotStore`, `ProjectionDao`. |
| **4.0 Command layer** | Planned | `Command.prepare(TxContext)` under `SELECT ... FOR UPDATE`, deterministic freezing (UUIDv7, microsecond-truncated UTC timestamps), concrete commands, error types, `command_id` idempotency. |
| **5.0 Execution engine** | Planned | Single-writer `CommandManager`, commit-first write path, dirty-state gate on unknown commit outcomes, compensating undo/redo, bounded `ArrayDeque` stacks, snapshot trigger policy. |
| **6.0 Rehydration & time travel** | Planned | Startup boot from snapshot + log tail, readiness gate, projection reconciliation, read-only `stateAt(logId)` / `stateAt(Instant)` and `historyOf(targetId)`, jqwik parity property suite. |
| **7.0 Hardening & operations** | Planned | `GET_LOCK` lease + health watcher, drift-check job, optional hash chain (`prev_hash` / `row_hash`), snapshot retention, metrics, opt-in 1M-row load benchmark. |
| **8.0 Documentation & packaging** | Planned | Full README with architecture diagram and benchmark results, ADRs, and GitHub Actions CI running Testcontainers and property tests. |
