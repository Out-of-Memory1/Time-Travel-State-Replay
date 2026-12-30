# Current Handoff Context

## Completed & Verified
- **Module 3.0 — Persistence Layer (WBS 3.1–3.7):** Live MySQL 8.0 / Testcontainers verified (`Tests run: 112, Failures: 0, Errors: 0, Skipped: 0`, `BUILD SUCCESS` in `03:07 min`).
- **WBS 4.1 — `TxContext` & `Command` contracts:** Offline verified (`118` run, `106` passed, `12` Docker-gated skipped).
- **WBS 4.2 — `UuidV7Generator` & `CommandFreezer`:** Offline verified (`129` run, `117` passed, `12` Docker-gated skipped).
- **WBS 4.3 — Concrete Commands (`CreateItemCommand`, `UpdateItemCommand`, `DeleteItemCommand`):** Offline verified (`139` run, `127` passed, `12` Docker-gated skipped).
- **WBS 4.4 — Command Error Types (`ValidationException`, `ConflictException`, `UndoNotPossibleException`):** Offline verified (`144` run, `132` passed, `12` Docker-gated skipped, `BUILD SUCCESS`). Standalone; not yet wired into concrete commands (they still throw `IllegalArgumentException`/`IllegalStateException`, which the new types extend).
- **WBS 4.5 — Idempotency Wiring to `AuditLogDao`:** Offline verified (`Tests run: 152, Failures: 0, Errors: 0, Skipped: 12` → `140` passed, `12` Docker-gated skipped, `BUILD SUCCESS` in `28.165 s`, finished `2026-12-29T12:09:15+08:00`). New: `IdempotencyGuard` (duplicate `commandId` pre-check via `AuditLogDao.findByCommandId(Connection, UUID)` before `Command.execute`/`PreAppendStep`/`INSERT`; `UNIQUE` constraint as final arbiter with post-append `findById` race check), sealed `IdempotencyResult` (`Appended` / `Duplicate`), `DuplicateCommandException` (lost race after in-tx work → caller rolls back), and `IdempotencyGuardTest` (6 unit + 2 jqwik properties @ 1,000 tries). No changes to `pom.xml`, V1–V3, `mysql_grants.sql`, or Module 3.0 DAOs. **Module 4.0 complete.**

## Known Issues
- **Pre-existing flaky test:** `ConcreteCommandsTest.updateItemCommandCapturesLiveLockedPreImageValidatesOptimisticVersionAndSupportsReparenting` (line 367) asserts `attributes` key order on `ItemState`, whose `Map.copyOf` iteration order is randomized per JVM (~50% failure). Seen during 4.5 verification (failed in 2 of the first 2 full runs and 1 of 3 isolated runs). Fix suggestion (not applied, out of 4.5 scope): compare as a sorted key set / map equality, or make `ItemState` preserve sorted order.

## Active / Next Slices
- **Module 5.0 — Core Engine (single-writer loop, `ArrayDeque` undo/redo, leases):** Planned (`Orchestrator (Gemini Neon High)`). Should call `IdempotencyGuard.execute(tx, command, (t, ev) -> projectionDao.apply(t.connection(), ev))` inside the 5.2 write path, roll back on `DuplicateCommandException`, and skip memory/stack updates for `IdempotencyResult.Duplicate`.
- **Module 6.0 — Snapshot-Bounded `O(N)` Replay & Drift Checks:** Planned (`Orchestrator (Gemini Neon High)`).
- **Module 7.0 — Retention Cleanup, Grant Checks & Load Tests:** Planned (`Claude Sonnet 5.5 Medium`).

## Key Environment Notes
- Docker Desktop is **quit** to preserve RAM. Use `-Dtest=!FoundationSmokeTest` for offline Maven runs.
- Always check `git status --short` before starting a new slice.
