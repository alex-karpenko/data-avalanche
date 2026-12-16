---
updated: 2026-12-16
domain: Data Flow
tags: [v1.2, implementation-plan, m18e, 1.2.1, position-guard, large-transaction, split, release-branch]
resolves: [DA-SINK-20, DA-SINK-21]
---

# M18e — 1.2.1: the Mirror's Slice Guard by Transaction Identity Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** fix DA-SINK-20 in a 1.2.1 patch release cut from `v1.2.0`. A split slice of a large
transaction is skipped by the position guard only once its transaction has **landed**, judged by
the transaction's identity, never by frontiers a keep-alive can move. Then carry the fix, and the
PostgreSQL "landed" correction it rests on (DA-SINK-21), forward to `main`.

**Architecture:**
- **The defect (DA-SINK-20, M19a's final review C2).** 1.2.0 skips a slice when the stored position
  is strictly past the slice's `txn_start`. Both are frontiers: a keep-alive moves the stored one,
  and a replay from an earlier checkpoint may see other keep-alives or none. A replay can then judge
  a slice landed when its transaction never committed, and its rows are lost. Only pipelines with
  `sink.max_transaction_batch_rows` set split (the default, `null`, never does).
- **The rule.** `SplitInfo` gains `txn`, the transaction's identity: its events' `source_pos`
  (PostgreSQL its commit LSN, `Begin.final_lsn`; MySQL and MariaDB with GTIDs its GTID;
  file/position mode its start). `CommitMarker::covers` skips a slice iff
  `stored.landed(&split.txn)`.
- **`landed` is strict for PostgreSQL (probe K11, DA-SINK-21).** A delivered transaction's commit
  position (`end_lsn`) equals the next transaction's `final_lsn` whenever their commit records are
  adjacent in the WAL (20 of 20 interleaved rounds). So PostgreSQL lands strictly past `final_lsn`,
  file/position mode strictly past the start, and GTIDs by set membership. M19a on `main`
  (S-M19a.3) used `≥` for PostgreSQL: its changelog guard drops such a transaction. 1.2.0 has no
  identity rule, so that half is `main`'s alone.
- **Where 1.2.1 gets the identity.** On `release/1.2.x` the accumulator keeps its open
  transaction's first event's `source_pos`: every source in 1.2.0 already sets it to the identity,
  so no source and no `StreamItem` changes (D-M18e.1). On `main`, `Begin.txn` (M19a) already
  gives the accumulator the identity.
- **Branches (Oleksii, 2026-12-15).** `release/1.2.x` is cut from `v1.2.0`. This milestone's PR
  targets it; `v1.2.1-release.md`'s PR (the refresh, the verification, the bump) follows it, and
  `v1.2.1` is tagged there. A forward-port branch from `main` then carries the fix, the PostgreSQL
  correction, the docs and the plan to `main` (D-M18e.3).

**Tech Stack:** Rust 1.100.1; `data-avalanche-core`, `data-avalanche-pipeline`,
`data-avalanche-testkit`. Nothing is added; no state, config, wire or Delta format changes.

**Spec:**
- **S-M18e.1** (`release/1.2.x`, Data-Flow Phase 4, the position guard): a slice carries its
  transaction's identity; it is skipped only when the stored position has landed it (strict for
  PostgreSQL and file/position, membership for GTIDs); the pinned start and the stored position are
  never compared. **Approved** (Oleksii, 2026-12-16); applied in Task 2's spec commit.
- **S-M18e.2** (`main`, Data-Flow: "A transaction's identity, and when it has landed" and the
  position guard): PostgreSQL lands strictly past `final_lsn`; the mirror's slice rule as in
  S-M18e.1, by reference. **Approved** (Oleksii, 2026-12-16); applied in Task 3's spec commit.
- Research `Large_Transaction_Handling.md` ("The position guard for a slice") is updated in place on
  both branches: the rule, and why frontiers can't decide it.
- Evidence: probe K11 (`prototypes/stream-capability/README.md`, `main`); the C2 reproduction
  (M19a plan, Deviations; tracker §88.1).

## Global Constraints

- **`SourcePosition::landed(&self, txn: &Self) -> Result<bool, PositionError>`:** `Pg(a), Pg(b)` →
  `a > b`; `BinlogFile` → strictly greater (`binlog_order == Greater`, a different series is
  `DifferentBinlogSeries`); `MySqlGtid`, `MariaDbGtid` → `covers`; another dialect →
  `DialectMismatch`.
- **`SplitInfo { txn_start, txn, slice }`**, field name `txn`. `validate()` refuses a slice whose
  `txn` is in another dialect than `position.end`:
  `"a slice's transaction {txn} isn't in its range's dialect ({dialect})"`.
- **The guard:** `split: Some(s)` → `stored.landed(&s.txn)`; `split: None` →
  `stored.covers(&last_change)` (unchanged); snapshot and reposition sets never skipped (unchanged).
- **`release/1.2.x` accumulator:** a split before the open transaction's first event is
  `AccumulatorError::Protocol` with detail `"a split before the transaction's first event"`.
- **Unchanged:** the sources, `StreamItem`, the Delta sink, the config, every state document
  (`SplitInfo` isn't serialized), the non-split guard. A 1.2.0 node and a 1.2.1 node read each
  other's state.
- **`release/1.2.x` is never merged into `main`, nor `main` into it.** The forward-port is its own
  branch from `main`.
- **Gates** (each branch): `cargo fmt --all --check`; `cargo clippy --workspace --all-targets --
  -D warnings`; `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D
  warnings`; `cargo test --workspace`. One commit per task, plus the spec and doc commits.

## Review Focus

1. **A slice whose table holds only transactions that committed before the open one** (they ride
   along in the split) carries the open transaction's identity. Skipping it once that transaction
   lands is right: everything in it is older. Pinned by `writer` test
   `a_replayed_slice_is_kept_when_a_keep_alive_moved_the_marker` (table `a`'s first transaction
   rides along) and the accumulator test's two change sets.
2. **The first event of a transaction belongs to a halted table.** The identity is still taken from
   it: `apply` records it before the halt check, so a later split has it. Pinned by Task 2's
   accumulator test `a_halted_tables_event_still_names_the_transaction`.
3. **MySQL file/position mode and GTIDs.** The identity rule is the same code path, by dialect;
   `landed`'s unit test covers each dialect, and the MySQL/MariaDB integration and E2E matrices run
   in CI on the PR (`e2e-mysql`: GTID, file/position, MariaDB 12.3).
4. **An upgrade from 1.2.0 mid-transaction.** Nothing persisted changes: the checkpoint is still
   pinned at the transaction's start, so 1.2.1 replays the whole transaction and re-applies every
   slice until the commit lands, as 1.2.0 did when it judged correctly.
5. **`main`'s tests built on an identity equal to its commit position** (no PostgreSQL transaction
   has one: `end_lsn > final_lsn`). Under the strict rule a marker at such a commit doesn't land
   it, so 7 tests failed in the replay. Task 3 moves those identities below their commits, as on a
   real server, and keeps every assertion; a test that still needed `≥` would have been a finding.

## Decisions and rulings

- **D-M18e.1 — On `release/1.2.x`, the identity comes from the transaction's events, not from
  `Begin`.**
  - Every 1.2.0 source sets `CdcEvent.source_pos` to the transaction's identity (PostgreSQL the
    commit LSN, D-M5.2; MySQL and MariaDB `txn.identity`). The accumulator keeps the first one.
  - Considered: backporting M19a's `StreamItem::Begin.txn`. Rejected for a patch: it changes the
    sources, the stream contract and the worker for no gain the events don't already give.
  - A split needs the transaction's identity. `SplitRequired` follows a buffered event, which records it. A timer tick could find `FlushReason::Split` due on a transaction that holds only TRUNCATEs so far (a truncate counts as an event but carries no position); `due` returns `Split` only once the identity is known (final review), so a `split` with no identity stays a protocol error.
- **D-M18e.2 — PostgreSQL lands strictly past `final_lsn` (probe K11).**
  - Measured (2026-12-15, PostgreSQL 19): adjacent commit records make T's `end_lsn` equal U's
    `final_lsn` in 20 of 20 interleaved rounds, 0 of 19 autocommit pairs.
  - Every position reached once U is delivered is at least U's `end_lsn > final_lsn`, so the strict
    rule misses no landed transaction. File/position mode already uses it for the same reason.
  - On `release/1.2.x` it is part of the new rule; on `main` it corrects S-M19a.3 (DA-SINK-21).
- **D-M18e.3 — The release branch.**
  - `release/1.2.x` from `v1.2.0` (`a0bfca5`); this PR and the release PR target it; `v1.2.1` is
    tagged on it after the release PR merges. `release.yml` publishes any `v*` tag and moves `1.2`
    and `latest`: right for 1.2.1, as no 1.3.x exists yet. When a patch follows a newer minor, that
    step needs a guard (its comment already says so); not now.
  - CI (`ci.yml`, `pull_request` with no branch filter) runs on PRs to it. The docs site deploys
    from `main` only.
  - The forward-port goes to `main` after the tag, as its own PR.
- **D-M18e.4 — `3e80303` is cherry-picked (`-x`).** The history test's hour bug is in `v1.2.0`
  unchanged (`history.rs:760`), and would fail 1.2.1's CI in the first 40 s of an hour.
- **D-M18e.5 — The release follows `doc/v1.0/README.md`'s checklist in full** in
  `v1.2.1-release.md`: the dependency refresh, the verification, the docs consistency check, the
  bump. It is its own doc and PR after this milestone merges, as for 1.2.0.
- **D-M18e.6 — The M3 property tests model a transaction's identity as PostgreSQL has it.**
  - `collapse_properties.rs` gave every event `source_pos = commit_pos(i)`: identity equal to the
    commit position, which no PostgreSQL transaction has (`end_lsn > final_lsn`, K11). Under the
    strict rule a marker at a transaction's own commit then didn't land it, and the replay
    property failed (the replay found it: one transaction of three puts and a truncate, replayed
    split, brought a truncated row back).
  - The events now carry `identity(i) = 100·i`, exactly the previous commit (`commit_pos(i-1)`):
    the adjacent commit records K11 measured, on every transaction. With it, both properties pass
    on the plan's rule and **both fail on a `≥` rule** (no crash needed: DA-SINK-21's loss), so the
    properties pin the strict rule as well as the convergence they always did.
- **Q-M18e-1 — `main`'s version after 1.2.1. Ruled (Oleksii, 2026-12-16): yes, as proposed.** `main`'s workspace and chart say 1.2.0
  until 1.3.0's bump, so the docs site (built from `main`) and the chart README would name 1.2.0
  as the newest release. Proposed: the forward-port sets `main` to 1.2.1 (Cargo.toml, Chart.yaml,
  the chart README's install line, `cargo xtask docs`); 1.3.0's release bumps it again.

## File map

| File | Branch | Change |
|---|---|---|
| `crates/data-avalanche-core/src/position/mod.rs` | both | `landed` (new on release; PostgreSQL made strict on `main`); its unit test |
| `crates/data-avalanche-core/src/change_set.rs` | both | `SplitInfo.txn`; `validate`'s dialect check; the slice tests |
| `crates/data-avalanche-core/src/sink.rs` | both | `CommitMarker::covers`' slice rule and doc; `a_slice_is_skipped_only_once_its_transaction_has_landed` |
| `crates/data-avalanche-pipeline/src/accumulator.rs` | both | the open transaction's identity into `SplitInfo` (release: from the first event; `main`: `OpenTxn.id`) |
| `crates/data-avalanche-pipeline/src/writer.rs` | both | the regression tests |
| `crates/data-avalanche-pipeline/tests/collapse_properties.rs` | both | events carry `identity(i)`, the previous commit's position, not their own commit's (D-M18e.6) |
| `crates/data-avalanche-testkit/src/memory_sink.rs` | both | `SplitInfo` literals (`main`: two) |
| `crates/data-avalanche-core/src/change_log.rs`, `crates/data-avalanche-pipeline/src/log_buffer.rs`, `crates/data-avalanche-pipeline/src/test_support.rs` | `main` | `SplitInfo` literals; identities below commits (Review Focus 5) |
| `crates/data-avalanche-api/src/history.rs` | release | cherry-pick `3e80303` |
| `doc/specs/Data-Flow.md` | both | S-M18e.1 / S-M18e.2 (after approval) |
| `doc/research/Large_Transaction_Handling.md` | both | the slice guard's rule |
| `doc/v1.2/M18e-mirror-slice-guard.md`, `doc/v1.2/README.md` | both | this plan; the index's 1.2.1 rows |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | `main` | DA-SINK-20, DA-SINK-21 → ✅ (forward-port) |

## Verification (where the code came from)

Replayed 2026-12-15 in scratch worktrees, nothing committed:
- **`release/1.2.x` (detached at `v1.2.0`):** Tasks 1–2 as written below and the cherry-pick.
  `data-avalanche-core` 157 passed, `data-avalanche-pipeline` 303 + 2 passed, `data-avalanche-testkit`
  24 passed. The two writer tests were run against each rule: 1.2.0's frontier rule fails
  `a_replayed_slice_is_kept_when_a_keep_alive_moved_the_marker`; a `≥` identity rule fails
  `a_slice_is_kept_when_the_marker_ends_where_its_commit_starts`; the plan's rule passes both.
  fmt and both clippy runs clean. `cargo test --workspace`: 1,172 passed and 1 failed, the replay
  property, which led to D-M18e.6; with it, `collapse_properties` 2/2 (512 cases each), and 0/2 on
  a `≥` rule.
- **`main` (detached at `58f8791`):** Task 3. fmt and both clippy runs clean; `cargo test
  --workspace` 1,972 passed (M19a's 1,969 and the 3 new writer tests). The first run failed 7
  tests, every one built on an identity equal to its commit (Review Focus 5); Step 3's list fixed
  them, no assertion changed. With PostgreSQL's `landed` put back to `≥`, the changelog and mirror
  adjacency tests and both properties fail.
- **Probe K11:** `prototypes/stream-capability/tests/probe_k11_pg.rs`, on PostgreSQL 19
  (test-infra), branch `feat/claude/probe-k11`.

## Tasks

### Task 1: `landed`, `SplitInfo.txn` and the slice guard (core, `release/1.2.x`)

**Files:**
- Modify: `crates/data-avalanche-core/src/position/mod.rs` (beside `covers`; tests module)
- Modify: `crates/data-avalanche-core/src/change_set.rs` (`SplitInfo`, `validate`, tests)
- Modify: `crates/data-avalanche-core/src/sink.rs` (`CommitMarker::covers`, its doc, tests)
- Modify: `crates/data-avalanche-testkit/src/memory_sink.rs` (the one `SplitInfo` literal)

**Interfaces:**
- Produces: `SourcePosition::landed(&self, txn: &Self) -> Result<bool, PositionError>`;
  `SplitInfo { pub txn_start: SourcePosition, pub txn: SourcePosition, pub slice: u32 }`.

- [ ] **Step 1: Write the failing tests**

`position/mod.rs`, before `union_and_intersect_for_scalar_dialects`:

```rust
#[test]
fn landed_is_strictly_past_for_pg_and_a_binlog_file_and_membership_for_gtids() {
    assert!(!pos("pg:0/30").landed(&pos("pg:0/30")).unwrap()); // adjacent commits, probe K11
    assert!(pos("pg:0/31").landed(&pos("pg:0/30")).unwrap());
    assert!(!pos("pg:0/20").landed(&pos("pg:0/30")).unwrap());
    let mysql = |s: &str| pos(&format!("mysql-gtid:{A}:{s}"));
    assert!(mysql("1-9").landed(&mysql("5")).unwrap());
    assert!(!mysql("1-4:6-9").landed(&mysql("5")).unwrap());
    assert!(pos("mariadb-gtid:0-1-9").landed(&pos("mariadb-gtid:0-1-9")).unwrap());
    assert!(!pos("mariadb-gtid:0-1-8,1-1-50").landed(&pos("mariadb-gtid:0-1-9")).unwrap());
    assert!(pos("binlog:b.000001:500").landed(&pos("binlog:b.000001:400")).unwrap());
    assert!(!pos("binlog:b.000001:400").landed(&pos("binlog:b.000001:400")).unwrap());
    assert!(pos("binlog:b.000002:4").landed(&pos("binlog:b.000001:900")).unwrap());
    assert!(pos("pg:0/30").landed(&pos("binlog:b.000001:4")).is_err());
}
```

`sink.rs`: replace `a_slice_is_skipped_only_once_its_transaction_has_landed`'s body. The slice is
`SplitInfo { txn_start: Pg(90), txn: Pg(105), slice: 2 }` on `change_set(90, …)`; `skips(stored)`
as today. Assert `!skips(90)`, `!skips(80)`, `!skips(95)` ("a keep-alive past the start: the
transaction hasn't landed (DA-SINK-20)"), `!skips(105)` ("the previous commit ends where this one
starts (probe K11)"), `skips(106)`, `skips(200)`.

`change_set.rs` `a_slice_ends_at_its_transaction_start`: the slice gets `txn: Pg(40)`; after the
first `validate()`, a clone with `txn = "binlog:b.000001:4"` fails with `"isn't in its range's
dialect"`. The two other slice literals in the module get `txn: Pg(40)`.

- [ ] **Step 2: Run them; expect a compile failure** (`no method named landed`, `missing field txn`)

Run: `cargo test -p data-avalanche-core --lib`

- [ ] **Step 3: Implement** `landed` (Global Constraints), `SplitInfo.txn` with its doc (the
  identity, as the events' `source_pos`; no keep-alive moves it), the `validate` check after the
  `txn_start` check, and `covers`' slice arm `Some(split) => stored.landed(&split.txn)`; reword
  `covers`' doc paragraph on slices to the identity rule (DA-SINK-20). `memory_sink.rs`'s
  `a_slice_replays_until_its_transaction_lands` literal gets `txn: Pg(105)` ("the transaction's
  commit record starts at 105 and ends at 110").

- [ ] **Step 4: Run** `cargo test -p data-avalanche-core -p data-avalanche-testkit --lib` — PASS
  (core 157, testkit 24).

- [ ] **Step 5: Commit** `fix(core): a slice is skipped only once its transaction has landed, by identity (DA-SINK-20)`

### Task 2: the accumulator names the slice's transaction; the regression tests (pipeline, `release/1.2.x`)

**Files:**
- Modify: `crates/data-avalanche-pipeline/src/accumulator.rs` (`OpenTxn`, `begin`, `apply`, `split`, tests)
- Modify: `crates/data-avalanche-pipeline/src/writer.rs` (tests module, at its end)
- Modify: `crates/data-avalanche-pipeline/tests/collapse_properties.rs` (D-M18e.6)
- Cherry-pick: `3e80303` (`crates/data-avalanche-api/src/history.rs`)

**Interfaces:**
- Consumes: Task 1's `SplitInfo.txn`, `landed`.

- [ ] **Step 1: Write the failing tests**

`accumulator.rs` `slices_pin_the_checkpoint_at_the_transaction_start`: each first-slice change set's
`(txn_start, txn, slice)` is `(lsn(200), lsn(1001), 1)` (the helper `insert` sets `source_pos` to
`seq + 1000`; the transaction's first event is seq 1); the second slice's `(slice, txn)` is
`(2, lsn(1001))`. New tests:
- `a_split_before_the_first_event_is_a_protocol_error`: `begin(1)`, `split()` →
  `Protocol { detail }` containing `"first event"`.
- `a_halted_tables_event_still_names_the_transaction`: `begin(2)`, `halt_table(a)`, apply an event
  of `a` (seq 1), then of `b` (seq 2); `split()`'s sets carry `txn == lsn(1001)`.

`writer.rs` (helpers: an `inserts(acc, xid, identity, ids)` that applies inserts into `public.a`
with `source_pos = lsn(identity)`; an `ids(&Rig)` that sorts `public.a`'s `id`s from
`MemorySink::content`):
- `a_replayed_slice_is_kept_when_a_keep_alive_moved_the_marker`: run 1: `txn(1, 200, a:1)`,
  `keepalive(250)`, flush, run. Replay from 100: `txn(1, 200, a:1)`; `begin(2)`; inserts 10–12 at
  identity 290; `split()`; insert 13; commit at 300; flush; run the slice and the tail.
  `ids == [1, 10, 11, 12, 13]`.
- `a_slice_is_kept_when_the_marker_ends_where_its_commit_starts`: `txn(1, 290, a:1)`, flush, run;
  `begin(2)`; inserts 10–11 at identity 290; `split()`; 12–13; `split()`; commit at 320; flush;
  run all three. `ids == [1, 10, 11, 12, 13]`.

`collapse_properties.rs`: add `fn identity(txn: usize) -> SourcePosition` = `Pg(Lsn(100 * txn))`
(doc: where the commit record starts, the previous commit's end, K11) and set the events'
`source_pos` to `identity(i)`; `commit_pos` and `after` are unchanged.

- [ ] **Step 2: Run; expect failures** — compile errors before Step 3; with Step 3 done but
  `covers` reverted to 1.2.0's rule, the keep-alive test fails (`[1, 13]`-shaped loss); with a `≥`
  rule, the adjacency test and both properties fail.

Run: `cargo test -p data-avalanche-pipeline --lib --test collapse_properties`

- [ ] **Step 3: Implement** `OpenTxn.identity: Option<SourcePosition>` (doc: the first event's
  `source_pos`, the same for every event of a transaction); `begin` sets `None`; `apply` sets it
  (`get_or_insert_with`) right after the xid check, before the halt check; `split` takes it (the
  Protocol error when `None`) into `SplitInfo.txn`.

- [ ] **Step 4: Run** `cargo test -p data-avalanche-pipeline --lib` — PASS; then the gates.

- [ ] **Step 5: Commit** `fix(pipeline): a slice names its transaction, so a keep-alive can't drop it (DA-SINK-20)`;
  then `git cherry-pick -x 3e80303`.

- [ ] **Step 6: Docs** (after S-M18e.1 is approved): apply S-M18e.1 to `doc/specs/Data-Flow.md`
  (`spec: Data-Flow — a slice is skipped once its transaction has landed (S-M18e.1) [skip ci]`);
  update `Large_Transaction_Handling.md`'s slice-guard paragraph; the v1.2 index's M18e row.

### Task 3: the forward-port to `main` (after `v1.2.1` is tagged)

Branch `feat/claude/m18e-forward-port` from `origin/main`.

**Files:** as the file map's `main` rows.

**Interfaces:**
- Consumes: `main`'s `OpenTxn.id` (from `Begin.txn`), `LogTxn.txn`, `TableChangeLog::after`.

- [ ] **Step 1: Write the failing tests**
  - `landed_is_covers_for_pg_and_gtids_and_strictly_past_for_a_binlog_file` becomes Task 1's
    `landed_is_strictly_past_…` (PostgreSQL: `!landed(30, 30)`, `landed(31, 30)`).
  - Task 1's `sink.rs` test and `change_set.rs` changes, verbatim.
  - `writer.rs`: Task 2's two mirror tests (`main`'s `begin(2, lsn(290))`; `main`'s existing
    `inserts`), named `a_replayed_mirror_slice_is_kept_when_a_keep_alive_moved_the_marker` and
    `a_mirror_slice_is_kept_when_the_marker_ends_where_its_commit_starts`; and
    `a_change_log_keeps_a_transaction_whose_identity_the_marker_equals`: `log_accumulator`,
    `txn(1, 290, a:1)`, flush, run; `begin(2, lsn(290))`, inserts 10–11, commit at 320, flush,
    run; `appended` ids `== [1, 10, 11]`.
- [ ] **Step 2: Run; expect failures** (compile; then the changelog adjacency test drops 10–11
  under `≥`).
- [ ] **Step 3: Implement** `landed`'s `Pg` arm `a > b` and its doc (S-M18e.2); `SplitInfo.txn`
  and `validate`; `covers`' slice arm; `split` sets `txn: txn.id.clone()`; the `SplitInfo`
  literals in `change_log.rs`, `log_buffer.rs` and `memory_sink.rs` take their open transaction's
  identity. The tests whose transaction identity equals its commit position move it below the
  commit, as on a real server (Review Focus 5), every assertion kept:
  - `change_log.rs`'s `txn(commit, …)` helper: `txn: lsn(commit - 5)`; the two pins that name a
    committed transaction follow it (`a_replay_skips_what_the_split_already_appended`: `(35, 2)`;
    `a_landed_transaction_is_dropped_whatever_the_pin`: `(25, 1)`);
  - `memory_sink.rs`'s `txn` helper the same; `a_split_transaction_is_appended_once_across_slices_and_a_replay`'s
    slices name identity 25 (commit at 30);
  - `test_support::txn` begins at `lsn(pos - 5)`;
  - `collapse_properties.rs`: Task 2's `identity(i)`, for `Item::Begin` and the events.
- [ ] **Step 4: Run** the gates — PASS.
- [ ] **Step 5: Commit** `fix(core): PostgreSQL lands a transaction strictly past its commit LSN; the mirror's slices by identity (DA-SINK-20, DA-SINK-21)`.
- [ ] **Step 6: Docs** (S-M18e.2 approved): the spec commit; `Large_Transaction_Handling.md`;
  this plan and `v1.2.1-release.md` copied to `main`'s `doc/v1.2/`; the v1.2 index; the tracker
  (DA-SINK-20 and DA-SINK-21 ✅, a dated section); Q-M18e-1's version bump (approved).

## After the last task

Pause. The whole-branch review and its fixes run when Oleksii asks; then the PR against
`release/1.2.x`. The release (`v1.2.1-release.md`) and Task 3 follow its merge.

## Deviations during execution

- **Task 1 — a bridge in the accumulator.** `SplitInfo.txn` is a required field, so Task 1 set `txn: self.frontier.clone()` in `Accumulator::split` to keep the workspace building at its commit. Task 1's review found that at that commit a split GTID transaction loses slices 2..n (`landed` is `covers` for GTIDs, and the marker is pinned at the start). Task 2 replaced the line and added `a_split_gtid_transaction_keeps_every_slice`, which fails on the bridge.
- **Verification's count.** `cargo test --workspace` on `release/1.2.x` runs 1,924 tests (Task 1's commit); the 1,172 above was a misread count of the replay.
- **Final review — a truncate-led transaction.** D-M18e.1's first premise ("a split follows buffered rows") missed TRUNCATE: a tick on `BEGIN; TRUNCATE a; …` with a small `max_transaction_batch_rows` made `split` fail with the protocol error and put the pipeline in ERROR. `due` now waits for the transaction's first event; `a_truncate_only_transaction_isnt_split_before_its_first_event` pins it. Two research docs still stated 1.2.0's rule; they now state the identity rule.
- **Task 3 — the truncate-led guard isn't ported.** On `main` the accumulator has the transaction's identity from `Begin.txn` before its first event, so a split always has one; the release's `due` guard (above) answers a case `main` can't reach.
- **Task 3 — the release's later tests and the parked minors come along.** `a_split_gtid_transaction_keeps_every_slice` (Task 1's review) is ported to `main`'s writer; `landed` matches every dialect explicitly (GTID pairs → `covers`, any other pair → `DialectMismatch`) and its test covers a different binlog series and MySQL against MariaDB GTIDs (Task 1's Minors 1–2, parked by the final review).
- **Task 3's review.** `validate`'s dialect refusal gets its test (ported from Task 1, missed at first); `test_support::txn`'s events carry the transaction's identity, as `Begin.txn` does, not the commit position (no assertion moved); `Large_Transaction_Handling.md` keeps the keep-alive test's pointer. `cargo test --workspace` on `main`: 1,973 (Verification's 1,972 plus the ported GTID test).
