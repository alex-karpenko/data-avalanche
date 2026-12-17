---
updated: 2026-12-17
domain: Sink
tags: [v1.2, implementation-plan, m18f, 1.2.2, delta, walk-back, transient-errors, release-branch]
resolves: [DA-SINK-24]
---

# M18f — 1.2.2: a Storage Error in the Walk-Back Is Retried Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** fix DA-SINK-24 in a 1.2.2 patch release on `release/1.2.x`. A commit file the Delta
sink's walk-back can't read (a network blip, a 503) is a storage error, retried like every other
one, not a reason to halt the table or stop the pipeline. Then carry the fix forward to `main`.

**Architecture:**
- **The defect (DA-SINK-24, M19b's final review M7; tracker §91.1).** The sink finds its stored
  position by walking back from the table's latest commit to the newest one its pipeline wrote
  (`marker::walk_back`, Data-Flow §Delta Lake realization). `walk_back` turns
  `LogStore::read_commit_entry`'s error into text, and `TableHandle::stored_position`
  (`stored_marker` on `main`) maps every walk-back error to `Permanent`. Everywhere else the sink
  maps the same storage error through `error::sink_error`, which makes it `Transient`.
- **What it costs today** (reproduced 2026-12-17, see Verification):
  - in a commit (1.2.x's mirror guard; `main`'s changelog append too), `Permanent` halts the table
    `SINK_REJECTED` (`writer.rs`, the commit loop);
  - at the pipeline's start, `table_state` runs under `sink_retry`, which retries only transient
    errors: `Permanent` becomes `WorkerError::Sink` → `Recovery::Error`, and the whole pipeline
    stops in ERROR.
  - It needs the walk-back to read a commit file the table's load didn't: past a foreign commit
    (an `OPTIMIZE` job), or on a fresh open (a restart, a takeover).
- **The rule.** `walk_back` returns a typed error: a failed read keeps its `DeltaTableError` and
  goes through `sink_error` (transient for storage errors); an own commit whose marker doesn't
  parse stays `Permanent`. This is what the spec already says (Data-Flow §Sink Commit Failure:
  "network, … storage/catalog error" → Transient, retried without limit, DEGRADED meanwhile), so
  **no spec patch**.
- **Branches (as M18e, D-M18e.3).** This milestone's branch `feat/claude/m18f-walk-back-transient`
  is cut from `release/1.2.x` (`v1.2.1`, `ddbc6c7`) and its PR targets that branch.
  `v1.2.2-release.md`'s PR (the refresh, the verification, the bump) follows; `v1.2.2` is tagged
  on `release/1.2.x`. Task 2, the forward-port, is its own branch from `main` after the tag.

**Tech Stack:** Rust 1.100.1; `data-avalanche-sink-delta` only. deltalake 1.1.2 /
deltalake-core 1.1.5. Nothing is added; no state, config, wire or Delta format changes.

**Spec:**
- `doc/specs/Data-Flow.md` §Sink Commit Failure (storage errors are transient) and §Delta Lake
  realization (the position, by walk-back). Unchanged: the code is brought to what they say.
- Evidence: M19b's final review (M7); tracker §91.1 (DA-SINK-24); the reproduction below.

## Global Constraints

- **`marker::WalkBackError`** (crate-private module, not re-exported):
  `Read(deltalake::DeltaTableError)` and `Marker(String)`; `impl From<WalkBackError> for SinkError`:
  `Read(e)` → `error::sink_error(e)`, `Marker(reason)` → `error::permanent(reason)`.
- **`walk_back(log, latest, stop, pipeline_id) -> Result<WalkBack, WalkBackError>`**: the read's
  error → `Read`; `own_position` (`own_marker` on `main`) error → `Marker`. Its signature
  otherwise, and every `WalkBack` variant and stop rule, unchanged.
- **The caller** (`table.rs`) uses `walk_back(..).await?`, through the `From` impl; no other
  error mapping changes.
- **Unchanged:** a missing commit file still ends the walk (`NotFound` on 1.2.x; `Gone` →
  `Lookup::Unknown` on `main`); `MAX_WALK_BACK`; `own_position`'s messages; `sink_error`.
- **The tests' fault:** the commit file is made unreadable with `chmod 000` (unix only,
  `#[cfg(unix)]`). A directory in its place doesn't serve: `object_store`'s local store reports a
  directory as `NotFound`. Where the file stays readable (tests run as root), the test prints
  `skipped: …` and returns.
- **`release/1.2.x` is never merged into `main`, nor `main` into it.** The forward-port is its own
  branch from `main`.
- **Gates** (each branch): `cargo fmt --all --check`; `cargo clippy --workspace --all-targets --
  -D warnings`; `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D
  warnings`; `cargo test --workspace`. One commit per task, plus the doc commits.

## Review Focus

1. **A commit file that stays unreadable** (revoked permissions, a broken credential) now retries
   without end, DEGRADED, instead of halting. That is the spec's rule for every storage error, and
   the table's load already behaves so; the status is the operator's signal. The tests pin the
   recovery (`… is_transient` then a commit once the file is readable).
2. **An own commit whose position doesn't parse** must still halt: retrying reads the same bytes.
   Pinned by `a_walk_back_over_a_corrupt_marker_is_permanent`, which fails when `Marker` is mapped
   transient (checked in the replay).
3. **A commit file that is gone** (expired-log cleanup) is not an error and ends the walk as before.
   Pinned by the existing `checkpoints_and_log_cleanup_keep_the_marker` (`tests/sink/local.rs`)
   and, on `main`, `an_append_is_refused_when_the_log_no_longer_says_what_the_table_holds`.
4. **The retry after the blip commits once.** A transient walk-back error comes before the
   commit is attempted, so nothing is written twice. Pinned by the tests' last step (the rows, or
   the events, each once).
5. **The table's load reads the unreadable file first** on some layouts (no checkpoint past it):
   that path was already transient (`sink_error`). The tests place a foreign commit and a
   checkpoint after the own commit so the walk-back is the reader; without them the test passes
   on the unfixed code (seen in the reproduction).

## Decisions and rulings

- **D-M18f.1 — A typed error, not a text match.** `walk_back` keeps the `DeltaTableError` rather
  than `sink_error` parsing text, so the storage error is classified by the same table as every
  other sink call. Considered: mapping every walk-back error transient. Rejected: a corrupt marker
  would retry forever on the same bytes.
- **D-M18f.2 — 1.2.2 on `release/1.2.x`, then a forward-port (Oleksii, 2026-12-17).** The defect
  is in 1.2.1 and can stop a pipeline at its start. `release.yml` publishes the `v1.2.2` tag and
  moves `1.2` and `latest`: still right, as no 1.3.x is released.
- **D-M18f.3 — The release follows `doc/v1.0/README.md`'s checklist in full** in
  `v1.2.2-release.md` (the refresh, the verification, the docs consistency check, the bump), its
  own doc and PR after this milestone merges, as for 1.2.1.
- **Q-M18f-1 — `main`'s version after 1.2.2. Ruled (Oleksii, 2026-12-17): yes.** As Q-M18e-1 for 1.2.1: the
  forward-port sets `main` to 1.2.2 (Cargo.toml, Chart.yaml, the chart README's install line,
  `cargo xtask docs`) so the docs site names the newest release; 1.3.0's release bumps it again.

## File map

| File | Branch | Change |
|---|---|---|
| `crates/data-avalanche-sink-delta/src/marker.rs` | both | `WalkBackError`, its `From` impl; `walk_back` returns it |
| `crates/data-avalanche-sink-delta/src/table.rs` | both | `walk_back(..).await?` (the `permanent` mapping removed) |
| `crates/data-avalanche-sink-delta/src/sink.rs` | both | tests `a_walk_back_that_cant_read_a_commit_file_is_transient`, `a_walk_back_over_a_corrupt_marker_is_permanent` |
| `crates/data-avalanche-sink-delta/src/append.rs` | `main` | test `a_walk_back_that_cant_read_a_commit_file_is_transient` (the changelog append) |
| `doc/v1.2/M18f-walk-back-transient.md`, `doc/v1.2/README.md` | both | this plan; the index row, "For 1.2.2", its release notes |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | `main` | DA-SINK-24 → ✅, a dated section (forward-port) |
| `Cargo.toml`, `Cargo.lock`, `deploy/helm/…/Chart.yaml`, the chart README, generated docs | `main` | 1.2.2 (Q-M18f-1) |

## Verification (where the code came from)

Replayed 2026-12-17 in scratch worktrees, nothing committed:
- **`release/1.2.x` (detached at `v1.2.1`):** Task 1 as written below. Before the fix the new
  transient test fails twice over: `table_state` and `commit` both return
  `Permanent { reason: "Failed to read delta log object: … Permission denied (os error 13)" }`.
  With it, `data-avalanche-sink-delta` lib 78 passed (76 + 2). Mapping `Marker` transient fails
  `a_walk_back_over_a_corrupt_marker_is_permanent`. Workspace gates: fmt and both clippy runs clean; `cargo test --workspace` 1,932 passed, 0 failed.
- **`main` (detached at `a4d2b27`):** Task 2. Without the fix the append and the mirror transient
  tests fail and the corrupt-marker test passes; with it, lib 90 passed (87 + 3). A temporary tag
  on the mapping confirmed the `Permanent` came from the walk-back, not the table's load.
  Workspace gates: fmt and both clippy runs clean; `cargo test --workspace` 1,991 passed, 0 failed.

## Tasks

### Task 1: the walk-back's storage errors are transient (sink-delta, `release/1.2.x`)

**Files:** `marker.rs`, `table.rs`, `sink.rs` (tests) in `crates/data-avalanche-sink-delta/src/`.

**Interfaces:**
- Produces: `WalkBackError`, `walk_back(..) -> Result<WalkBack, WalkBackError>` (Global
  Constraints); Task 2 ports them unchanged.

- [ ] **Step 1: Write the failing tests** in `sink.rs`'s test module, before
  `three_lost_races_in_a_row_are_transient`:
  - `a_walk_back_that_cant_read_a_commit_file_is_transient` (`#[cfg(unix)]`):
    `seeded_then_optimized(&dir)` (own commits at versions 1 and 2, a foreign OPTIMIZE at 3);
    open the table, `assert_eq!(t.version(), Some(3))`, `create_checkpoint`; `chmod 000`
    `_delta_log/00000000000000000002.json` (skip as in Global Constraints); a fresh `sink(&dir)`:
    `table_state(orders().table())` → `err.is_transient()`; `commit(rows(30, &[3]), marker(1, ..))`
    → `err.is_transient()`; `chmod 644`; the same commit succeeds; `ids` sorted `== [1, 2, 3]`.
  - `a_walk_back_over_a_corrupt_marker_is_permanent`: `ensure_table`, `commit(rows(10, &[1]))`;
    in `00000000000000000001.json` replace `"pg:0/A"` with `"pg:nonsense"` (assert the commit
    held `"data-avalanche.committed_position":"pg:0/A"` first); a fresh sink's `table_state` →
    `SinkError::Permanent { reason }` with `reason` containing `"the committed position"`.
- [ ] **Step 2: Run** `cargo test -p data-avalanche-sink-delta --lib a_walk_back`. Expected: the
  transient test FAILS (`table_state: Permanent { reason: "Failed to read delta log object: …" }`);
  the corrupt-marker test passes (it guards the fix from going too far).
- [ ] **Step 3: Implement** `WalkBackError` and its `From` impl in `marker.rs`; `walk_back`'s
  error type; `table.rs`'s call `walk_back(..).await?`. Doc comments say which errors retry
  (DA-SINK-24).
- [ ] **Step 4: Run** the step 2 command — both PASS; then the gates — PASS.
- [ ] **Step 5: Commit** `fix(sink-delta): a storage error in the walk-back is retried, not a halt (DA-SINK-24)`.
- [ ] **Step 6: Docs:** `doc/v1.2/README.md`: the M18f row, a "For 1.2.2" section (M18f, then
  `v1.2.2-release.md`, then the forward-port) and "For the 1.2.2 release notes" (a brief storage
  error while the sink looked up a table's position halted the table, or stopped the pipeline at
  its start; 1.2.2 retries it; no state or config changes, roll the nodes as usual). Commit
  `infra: doc/v1.2 — M18f done; the 1.2.2 notes [skip ci]` only if the branch's last commit
  stays one that runs CI (otherwise fold it into Step 5's commit).

### Task 2: the forward-port to `main` (after `v1.2.2` is tagged)

Branch `feat/claude/m18f-forward-port` from `origin/main`.

**Files:** as the file map's `main` and `both` rows.

- [x] **Step 1: Write the failing tests:** Task 1's two `sink.rs` tests, verbatim (`main`'s
  `sink`, `seeded_then_optimized`, `rows`, `ids` match); and in `append.rs`,
  `a_walk_back_that_cant_read_a_commit_file_is_transient` (`#[cfg(unix)]`): `changelog(&dir)`,
  pipeline `p` appends `txn(1, 20, Insert(1, "a"))`; a second sink with `pipeline_id: "q"` appends
  `txn(1, 25, Insert(9, "z"))` with its marker's `pipeline_id: "q"` (version 2); a checkpoint at
  version 2; `chmod 000` version 1's file; a fresh `p` sink: `table_state` → transient;
  `append(txn(2, 30, Insert(2, "b")))` → transient; `chmod 644`; the same append →
  `Committed`; `events` holds `I|1|a|-|-`, `I|9|z|-|-`, `I|2|b|-|-` once each, 3 in all.
- [x] **Step 2: Run** `cargo test -p data-avalanche-sink-delta --lib a_walk_back`. Expected: both
  transient tests FAIL, the corrupt-marker test passes.
- [x] **Step 3: Implement** Task 1's change on `main`'s `marker.rs` (`own_marker`, `Stored`) and
  `table.rs` (`stored_marker`).
- [x] **Step 4: Run** step 2's command — PASS; the gates — PASS.
- [x] **Step 5: Commit** `fix(sink-delta): a storage error in the walk-back is retried, not a halt (DA-SINK-24)`.
- [x] **Step 6: Docs:** this plan and `v1.2.2-release.md` copied to `main`'s `doc/v1.2/`; the v1.2
  index; the tracker (DA-SINK-24 ✅, a dated section; Open (v1) back to 0); Q-M18f-1's bump to
  1.2.2.

## After the last task

Pause after Task 1. The whole-branch review and its fixes run when Oleksii asks; then the PR
against `release/1.2.x`. The release (`v1.2.2-release.md`) and Task 2 follow its merge.

## Deviations during execution

- Task 1: the release notes say a table 1.2.1 halted this way stays halted until it is copied
  again (`halted-table.md`: a halt stays across restarts); the controller's dispatch had said it
  resumes after the upgrade.
- Final review's fix wave: the notes cover a pipeline in ERROR (restart it) and say "doesn't
  parse"; `WalkBackError::Marker`'s doc covers a foreign commit's line that isn't JSON; a unit test
  pins the error mapping whatever delta-rs's load reads; the mirror test asserts the failed
  attempts wrote nothing (table version 4).
- Task 2: the fix-wave additions are ported (the error-mapping unit test, the version-4 assertion,
  `WalkBackError::Marker`'s doc wording), with `main`'s names (`own_marker`, `Stored`, `WalkBack::Gone`).
  With the ported unit test the counts are lib 91 and workspace 1,992 (Verification's main replay
  says 90 / 1,991).
  The changelog test compares the events sorted: their order in the table follows the files, not the
  appends. The RED run (tests first) left out the error-mapping unit test, which can't compile
  before `WalkBackError` exists. The bump to 1.2.2 (Q-M18f-1) is the branch's last commit.
- Task 2's tracker rows: §91.1's row stays as history (`🆕 🟥`, no ✅ in its note), like §88.1's and
  §89.1's rows; the closure is in §92, the dashboard and the domain table.
