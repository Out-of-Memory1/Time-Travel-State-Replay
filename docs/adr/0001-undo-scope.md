# ADR 0001: Undo scope — one global stack pair vs. one stack pair per actor

- **Status:** Accepted
- **WBS:** 5.7 (feeds ADR set 8.2)
- **Related:** 5.4 (undo), 5.5 (redo), 5.6 (`BoundedUndoRedoStacks`), 3.2 (`snapshots.undo_stack` / `redo_stack`)
- **Scope of this document:** decision record only. No code, migration, grant, or DAO changes; snapshot trigger (5.8) and stack rehydration are not part of this ADR.

## Context

Undo/redo is an engine operation, not a command. `CommandManager.undo` peeks the top `log_id` of the undo stack, appends the inverse as an `UNDO` row with `ref_log_id`, and only after commit mutates the stacks. `redo` mirrors this with `REDO`. The stacks hold `log_id`s only (never command objects) and follow the shared rule of 5.6:

| Entry | Undo stack | Redo stack |
|-------|-----------|-----------|
| `DO` | push new `log_id` | clear (timeline branching) |
| `UNDO` | pop | push the undone target `log_id` |
| `REDO` | push the new `REDO` `log_id` | pop |

In a multi-user system the question is whose history the "top of stack" belongs to. With one global stack, user B pressing undo reverts user A's most recent change.

## Decision

**Use one global undo/redo stack pair for the whole engine** (one `BoundedUndoRedoStacks` instance, bounded by `MAX_UNDO_DEPTH = 200` per stack).

`actorId` is not a stack key. It is recorded on every `DO`, `UNDO`, and `REDO` row, so the audit log always answers "who undid what", but it does not select which entries are undoable.

## Options considered

### A. Global stack pair (chosen)

- Matches the existing implementation: `BoundedUndoRedoStacks` is a single pair of `ArrayDeque<Long>`; `StackHook` has no actor parameter (`peekUndo()`, `peekRedo()`, `onCommitted(kind, logId)`).
- Matches the persisted shape: `snapshots.undo_stack` / `redo_stack` are one TEXT JSON array of `log_id`s each (V2, unchanged).
- Undo is strictly the reverse of global commit order, which is the same total order the single writer (5.1) already imposes on `audit_log`. The state after an undo is therefore exactly "state before the most recent surviving change", and replay/rehydration reproduces the stacks from a single linear walk of the log.
- Inverse events are always built against the immediately preceding state, so undo conflicts (5.4) can only arise from the target being later modified by non-stack paths, not from interleaved independent histories.

**Costs:** one actor can undo another actor's change; one actor's `DO` clears everyone's redo; the 200-entry bound is shared across all actors, so a busy actor evicts others' oldest undoable entries.

### B. One stack pair per actor (rejected for now)

- Each actor only undoes their own changes; redo is cleared only by that actor's own `DO`.
- Requires `Map<actorId, BoundedUndoRedoStacks>`, an actor-aware `StackHook`, an actor-keyed snapshot format (a change to the V2 `undo_stack` / `redo_stack` columns or their JSON shape), and actor-aware rehydration/replay (5.6 shared rule applied per actor).
- Undoing a non-top global change means the inverse is built against a state that later changes by other actors may have touched. Conflicts (`UndoNotPossibleException` / `ConflictException`, e.g. stale item version, deleted parent) become routine, not exceptional, and need a user-facing resolution policy.
- Redo semantics become ambiguous: "redo" after an interleaved foreign `DO` can no longer be justified by the simple branching rule.
- Per-actor memory grows with the number of actors (up to `actors × 2 × 200` ids), and snapshot payloads grow accordingly.

## Consequences

- **Authorization is out of scope of the stack.** If a deployment must prevent cross-user undo, it must enforce that policy before `CommandManager.undo`/`redo` is called, or supersede this ADR with option B. The engine itself does not compare `UndoRequest.actorId()` with the target row's actor.
- **Audit trail stays accurate.** An `UNDO`/`REDO` row carries the requesting actor's id and `ref_log_id` pointing at the row it compensates; the original row is never edited (log is append-only).
- **Single-user and trusted-team deployments** (the target of this project) get the simplest, fully deterministic behavior.
- Migrating to option B later is a forward-compatible log change (the log already has `actor_id` and `ref_log_id`); only the in-memory stacks and the snapshot stack encoding change, and old snapshots can be rebuilt by replaying the log.

## Invariants (must hold under this decision)

1. **Single writer.** Stacks are mutated only on the `CommandManager` writer thread; they are not thread-safe and use no `synchronized`.
2. **Log ids only.** Stacks hold positive `audit_log.log_id` values; no command objects, no actor ids.
3. **Shared stack rule (5.6).** `DO`: push undo, clear redo. `UNDO`: pop undo, push target on redo. `REDO`: pop redo, push the new `REDO` `log_id` on undo. The same rule is used for live execution and rehydration.
4. **Commit first.** Stacks mutate only in `onCommitted(kind, logId)` strictly after the database transaction commits. `peekUndo()`/`peekRedo()` never mutate.
5. **Failure leaves stacks unchanged.** A conflict or rollback in 5.4/5.5 (including lost idempotency races) and any rule violation (pop on empty, non-positive id) leaves both stacks untouched; violations throw before mutation.
6. **Bounded.** Each stack holds at most `MAX_UNDO_DEPTH` (200) entries; overflow evicts the oldest (bottom) entry. `restore(maxDepth, undoOldestFirst, redoOldestFirst)` trims from the oldest end so rehydrated stacks obey the same bound, and the persisted snapshot stacks are re-trimmed rather than trusted.
7. **Branching.** Any new `DO` clears redo for the whole engine (global scope).
8. **Idempotent retries.** The `command_id` pre-check precedes the empty-stack check, so a retried undo/redo returns the original `log_id` and does not pop again.
9. **Dirty gate.** After an unknown commit outcome, `execute`/`undo`/`redo` are rejected until rehydration, so stacks are never consulted while possibly out of step with the log.
10. **Actor is metadata.** `actorId` is stored on `DO`/`UNDO`/`REDO` rows for audit, and does not filter or partition stacks.

## Revisit triggers

Supersede this ADR if the product requires: per-user isolation of history, role-based undo permissions that cannot be enforced before the engine call, or a bound per actor rather than per engine.
