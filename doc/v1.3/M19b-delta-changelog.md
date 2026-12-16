---
updated: 2026-12-16
domain: Sink
tags: [v1.3, implementation-plan, m19b, changelog, write-mode, append, delta-lake, exactly-once, before-image]
---

# M19b — Delta in Changelog Mode Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a Delta pipeline with `sink.write_mode: changelog` appends every change to an
append-only Delta table, each event **once** across crashes, replays and split transactions:
the first real sink on M19a's changelog path, proven end to end on PostgreSQL and MySQL.

**Architecture:**
- **One Delta commit per append.** The log's events, the fence's `txn` and the `commitInfo`
  marker go in one `table.write(..).with_save_mode(Append)` commit. There is no MERGE: nothing is
  read back, no file is rewritten, and the node's MERGE gate isn't taken.
- **The marker gains the pin.** `commitInfo` carries `data-avalanche.pin`, a JSON object
  `{"txn": <tagged position>, "events": n}`, beside the position, only on an append that ends in
  a slice. The walk-back returns the position and the pin together (`Stored`), and says whether
  it found none (`Never`) or couldn't tell (`Unknown`).
- **The guard is M19a's.** `append` fences, reads the stored marker, and runs
  `TableChangeLog::after`. An `Unknown` marker refuses the append: guessing would duplicate.
- **A changelog table's layout:** the source columns (nullable), the six lineage columns, a
  `__data_avalanche_before` struct of the source columns, and `__data_avalanche_unchanged`, a
  `list<string>` of the columns the source didn't send. The log's per-column masks become that
  list. The table records its mode in the property `data-avalanche.write_mode`, and keeps it.
- **Configuration:** `DeltaSinkConfig` gains `write_mode`, wired from `sink.write_mode`. The Delta
  sink declares both modes, so M19a's start check passes.

**Tech Stack:** Rust 1.100.1 (edition 2024); deltalake-core 1.1.5 (`DeltaOps::write`,
`SaveMode::Append`, `CommitProperties`, kernel `StructType` / `ArrayType`); arrow 59
(`ListBuilder`, `StructArray`); DataFusion 55.3.0 for the read helper. Nothing is added to the
workspace.

**Spec:**
- **`Data-Flow.md` Phase 4, the Delta Lake realization.** It describes the MERGE only. Spec patch
  **S-M19b.1** (drafted at the end, for approval) adds changelog mode: the layout, the commit, the
  pin carrier, the refusal of an unknown marker, the write mode. A second hunk corrects the Data
  Lineage `_seq` row for MySQL and MariaDB (Q-M19b-4).
- **`Configuration_Specification.md` §9.4, the `write_mode` row.** Spec patch **S-M19b.2** adds
  that a table keeps the mode it was created with.
- **Already in the spec (M19a, S-M19a.1–3):** the changelog boundary, `append`'s contract, the
  per-transaction guard, the pin, TRUNCATE as an event (Data-Flow Phases 3 and 4).
- **Research:** `doc/research/Sources_and_Sinks_Expansion.md` §12 (M19b proves the path);
  `prototypes/stream-capability/README.md` K9 (the replay order the pin relies on).
- **Earlier plan:** `doc/v1.3/M19a-changelog-core.md` (D-M19a.1–9; D-M19a.9 moved the operator's
  docs here).

## Global Constraints

- **Names, exact:**
  - `WRITE_MODE_KEY = "data-avalanche.write_mode"`, value `changelog`; absent means mirror (every
    table made before 1.3.0). Any other value is refused `Permanent`:
    `table property data-avalanche.write_mode is {other:?}, not "changelog"`.
  - `UNCHANGED_COLUMN = "__data_avalanche_unchanged"`, `ArrayType(string, contains_null: true)`,
    its arrow list field named `element` (`LIST_ELEMENT`).
  - `PIN_KEY = "data-avalanche.pin"`, a JSON object `{"txn": "<to_tagged()>", "events": <u64>}`.
  - `BEFORE_IMAGE_COLUMN` and the lineage columns are M19a's.
- **The refusals' texts, exact:**
  - a table of the other mode, from `commit` and `append` alike: `table {table} was created for
    write_mode {held:?}, and this pipeline writes {mode:?}: a table keeps its write mode (use
    another sink.prefix, or drop the table)`;
  - an unknown marker: `table {t}: no commit of pipeline {pipeline:?} that records its position is
    left in the table's log (cleaned up, or past {MAX_WALK_BACK} commits), so an append could
    repeat events the table holds`;
  - the marker checks, as `commit`'s: `the marker's position {m} isn't the log's end {e}`,
    `the marker's pin {m:?} isn't the log's {l:?}`, `the marker is pipeline {m:?}'s, this sink
    writes for {s:?}`.
  All are `SinkError::Permanent`, so the writer halts the table `SINK_REJECTED`.
- **Mirror doesn't change.** Its MERGE, its commit properties and its tables stay as they are: no
  pin, no `WRITE_MODE_KEY`. The changes on its path are mechanical: `props(.., None)`,
  `create(.., WriteMode::Mirror)`, `evolve(.., false, ..)`, and the made-for check before a MERGE.
- **One commit per append.** The events, the `txn` and the `commitInfo` land in one Delta version.
  An append that writes no row (a reposition) commits the marker alone (`marker_only`).
- Workspace lints as ever (`unsafe_code = "forbid"`, `thiserror`, every public type re-exported at
  its crate root). The quality gates run before every commit. One commit per task.

## Review Focus

1. **A crash after an append, before the checkpoint.** The restart replays the transaction; the
   table must not hold its events twice. Pinned by Task 3's property
   `a_changelog_table_holds_each_event_once_across_a_crash` (24 cases: random flushes, splits, crash
   points, saved or unsaved checkpoints) and Task 4's E2E.
2. **A crash after a slice, with foreign commits since.** The pin must be read back from
   `commitInfo` past an OPTIMIZE, and the replay must skip exactly the slice's events. Pinned by
   Task 2's `a_slice_is_pinned_and_a_replay_of_its_transaction_appends_each_event_once` and Task
   3's `changelog_append_and_replay` on a local disk, RustFS and Azurite (and GCS when configured).
3. **A marker the log no longer holds** (a checkpoint plus log cleanup by another writer, or 1000
   foreign commits). A mirror MERGE may go on (idempotent); an append must not, from a fresh sink
   or from the sink that wrote the commit. Pinned by Task 2's
   `an_append_is_refused_when_the_log_no_longer_says_what_the_table_holds`.
4. **A pipeline pointed at a table of the other mode** (a `write_mode` change, a shared prefix).
   It must halt the table, never MERGE into an event log or append to a mirror. Pinned by Task 2's
   `a_table_keeps_the_write_mode_it_was_made_for`, both directions.
5. **A column added mid-stream.** Old files lack the new field in the before-image struct; a
   reader must get NULL there, and new events must carry it. Pinned by Task 2's
   `an_added_column_reaches_the_before_image` and Task 3's `duckdb_reads_a_changelog_table`.

## Decisions and rulings

- **D-M19b.1 — The layout** (Q-M19b-1). After the source columns (all nullable) and the lineage
  columns:
  - `__data_avalanche_before`: a nullable struct of the source columns as their Delta types, each
    nullable. NULL when the source sent no before-image.
  - `__data_avalanche_unchanged`: `list<string>`, the names of the columns still masked (their
    value NULL), NULL when none. One column whatever the table's width, and it needs no change
    when a column is added.
  - Each before-image field converts as its column does (`to_delta`, Hop 3b), the `ntz` choice
    included.
- **D-M19b.2 — A table keeps its write mode** (Q-M19b-3). `create` writes `WRITE_MODE_KEY` on a
  changelog table. `commit` and `append` check it after the refresh and refuse a table of the other
  mode (`made_for`). The `write_mode` key is "PR, re-seed": a re-seed keeps the tables, so a switched
  pipeline halts each table until it gets another `sink.prefix` or the table is dropped.
- **D-M19b.3 — The pin's carrier is `commitInfo`.** `commit_metadata(pipeline, epoch, position,
  pin)` writes `PIN_KEY` only together with a position. `own_marker(commit, pipeline) ->
  Result<Option<Stored>, String>` replaces `own_position`; a corrupt pin is an error, not absent.
  `walk_back` returns `WalkBack::{Found{version, stored}, Reached, NotFound, Gone}`. Mirror
  commits store `pin: None`, so their `commitInfo` doesn't change.
- **D-M19b.4 — An unknown marker refuses an append** (Q-M19b-2). `TableHandle::stored_marker ->
  Lookup::{Stored(Stored), Never, Unknown}`:
  - `Found` → `Stored`; `NotFound` (read to version 0) → `Never`;
  - `Reached` or `Gone` → the handle's remembered own commit, else `Unknown`.
  `append` refuses `Unknown` `Permanent`. `commit` keeps treating `Unknown` like `Never`: a
  MERGE is idempotent. The remembered commit serves the steady state (`Reached`: the walk stops
  at it). It is the newest own commit, since a sink lives one lease term (`controller.rs` `start`
  builds it) and the fence keeps other writers out. It doesn't survive log cleanup: a handle whose
  loaded version's file is gone fails its refresh (`Transient`, "Invalid table version"), is
  dropped, and the next try finds `Unknown`. A carrier that survives log cleanup (Delta domain
  metadata) is the durable fix: proposed gap **DA-SINK-22** (Q-M19b-2).
- **D-M19b.5 — `evolve` adds a column to the before-image too.** `evolve(table, delta, image,
  ntz, props)`: with `image` (the table is a changelog one), the added fields are also merged into
  `__data_avalanche_before` (`StructField(BEFORE_IMAGE_COLUMN, Struct(added))`, delta-rs's
  `merge_delta_struct`), in the same metadata-only commit. Drops and renames are the mirror's
  (soft-drop, halt).
- **D-M19b.6 — An append takes no MERGE gate and has no MERGE checks.** Nothing is read or
  rewritten, so `merge_concurrency` doesn't apply and the clamped-key refusal (a MERGE matching
  on a clamped value) doesn't either. `CommitCost` is `files_rewritten: 0, rows_copied: 0`, `files`
  the table's files after the commit, `waited` zero.
- **D-M19b.7 — The read helper orders by `_seq`.** `DeltaSink::events(table) ->
  Result<Option<RecordBatch>, SinkError>` reads with DataFusion, sorted by `_seq`, for tests and
  the E2E. A `T` event's `_seq` is its truncate's sequence.
- **D-M19b.8 — Snapshots append.** A snapshot's rows are `r` events, every time: an initial
  snapshot, a job's copy. A job with `truncate` appends its `T` event first (D-M19a.6). The events
  already in the table stay; the docs say so.
- **D-M19b.9 — The operator's docs.** `docs/…/configuration/sink.md` gains "Changelog mode",
  `architecture/delivery.md` gains "Changelog tables" (the guard; the lost-commit halt and how to
  avoid it), and `runbooks/halted-table.md`'s `SINK_REJECTED` row names the two changelog refusals
  and their remedy (move the table aside or use another prefix, then copy again).

### Questions for Oleksii

- **Q-M19b-1 — The layout: a before-image struct and a list of unchanged columns?**
  **Decided (Oleksii, 2026-12-16): yes, as recommended.** **Recommended: yes** (D-M19b.1). Alternatives:
  - (a) the log's masks as boolean columns `__data_avalanche_unchanged:<col>`, one per source
    column: twice the columns, and each added column adds two;
  - (b) no before-image column: an update's old values would be lost, and Debezium-shaped output
    (M19c) needs them.
  Measured: delta-rs merges a nested field into the struct on `add_columns` as a metadata-only
  commit; DataFusion reads an old file's missing field as NULL; DuckDB 2.0.0's `delta_scan` reads
  the evolved struct and the list.
- **Q-M19b-2 — An append whose marker the log no longer holds.** **Decided (Oleksii,
  2026-12-16): (a), halt.** Oleksii chose (b) first; probe P12
  (`prototypes/delta-capability/README.md`) then found that delta-rs 1.1.5, the newest release,
  can't write a table that declares the `domainMetadata` feature, and that writing the action
  without it is outside the protocol. Of the alternatives (recovering the marker from the table's
  events, the action without the feature, keep-alive commits, the halt), Oleksii chose the halt.
  DA-SINK-22 waits for delta-rs to support the feature. It happens when a table gets no
  change for longer than its log retention (`sink.delta.log_retention`, 30 days) while another
  writer commits to it and cleans up the log (a routine `OPTIMIZE` job with checkpoints), or after
  1000 foreign commits since the pipeline's last. Cold tables under routine maintenance hit it.
  Appending as if the table were empty would duplicate; the marker isn't recoverable from the
  pipeline's checkpoint, which may lag the table (a crash between commit and checkpoint).
  - (a) **Recommended for M19b:** halt `SINK_REJECTED` (D-M19b.4), document it (keep a changelog
    table's log retention longer than its quietest stretch; the runbook's remedy: move the table
    aside, copy again), and record **DA-SINK-22** 🟡: keep the marker where cleanup can't reach it,
    a Delta `domainMetadata` action (writer feature `domainMetadata`, protocol writer 7, which
    `timestampNtz` tables already have). Probe first that delta-rs 1.1 commits and reads one, and
    land it before 1.3.0's release.
  - (b) Build DA-SINK-22 inside M19b: a probe, then the carrier for changelog tables (mirror
    could follow). M19b grows by a task.
- **Q-M19b-3 — A table keeps its write mode for life?** **Decided (Oleksii, 2026-12-16): yes.**
  **Recommended: yes** (D-M19b.2,
  S-M19b.2). A table's history can't be converted: an event log isn't a mirror. Switching a
  pipeline's mode means a new prefix or dropping the tables.
- **Q-M19b-4 — MySQL and MariaDB rows of one binlog rows event share a `_seq`.** Found by Task 4's
  E2E on MySQL 9.7: the `_seq` is the event's `end_log_pos`, so the 100 inserts of one statement
  read back interleaved under `ORDER BY _seq`. Each key's events stay in order (one statement
  changes a row once per event), and mirror's keep-last is unaffected. The Data Lineage row says
  `_seq` "sorts like the source order", which isn't true within an event.
  **Decided (Oleksii, 2026-12-16): as recommended.** **Recommended:** in M19b, correct the spec row (S-M19b.1) and the docs, and test per-key order on
  MySQL and total order on PostgreSQL. Record **DA-FLOW-9** 🟢: add the row's index within its event
  to the binlog `_seq` (as Debezium's `source.row`), before M19c's Debezium envelope needs it.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-sink-delta/src/marker.rs` | 1 | `PIN_KEY`, `Stored`, `commit_metadata(.., pin)`, `parse_pin`, `own_marker`, `WalkBack` |
| `crates/data-avalanche-sink-delta/src/table.rs` | 1, 2 | 1: `Lookup`, `Known.stored`, `stored_marker`, `remember(version, Stored)`; 2: `WRITE_MODE_KEY`, `UNCHANGED_COLUMN`, `create(.., mode)`, `schema()` filter, `write_mode()`, `events()` |
| `crates/data-avalanche-sink-delta/src/sink.rs` | 1, 2 | 1: `props(.., pin)`, `table_state` carries the pin, mirror `remember`; 2: capabilities, `made_for`, `Sink::append`, `append_attempts`, `append_attempt`, `events`, evolve's `image` |
| `crates/data-avalanche-sink-delta/src/write.rs` | 1, 2 | call sites only |
| `crates/data-avalanche-sink-delta/src/append.rs` (new), `src/lib.rs` | 2 | `check_log_columns`, `event_batches`, `before_image`, `unchanged`; the 7 append tests |
| `crates/data-avalanche-sink-delta/src/evolve.rs`, `src/config.rs` | 2 | `evolve(.., image, ..)`; `DeltaSinkConfig.write_mode` |
| `crates/data-avalanche-sink-delta/src/test_support.rs` | 2 | `Change`, `Changelog` (an accumulator in changelog mode over `orders`), `log_marker` |
| `crates/data-avalanche/src/wiring.rs`, `tests/e2e/harness.rs`; sink-delta `tests/sink/{common,types}.rs` | 2 | `write_mode` in every `DeltaSinkConfig` |
| `crates/data-avalanche-sink-delta/tests/sink/changelog.rs` (new), `main.rs` | 3 | the crash property |
| `crates/data-avalanche-sink-delta/tests/sink/types.rs` | 3 | before-image per type; DuckDB |
| `crates/data-avalanche-sink-delta/tests/sink/{scenarios,local,stores}.rs` | 3 | `changelog_append_and_replay` on every store |
| `crates/data-avalanche/tests/e2e/changelog.rs` (new), `main.rs` | 4 | the E2E |
| `docs/src/content/docs/configuration/sink.md`, `architecture/delivery.md`, `runbooks/halted-table.md` | 4 | D-M19b.9 |
| `doc/v1.3/README.md` | plan, 4 | the index row |

## Verification (where the code came from)

Every task's code and test was replayed on `8de4014` (origin/main, 1.2.1 forward-ported) in a
scratch worktree, 2026-12-16. The diff is 23 files, +2182/−96 (code, tests and the three docs pages).
- **A spike first** (deltalake-core 1.1.5), since removed:
  - one `write(..).with_save_mode(Append).with_commit_properties(..)` commit holds the `add`s,
    the `txn` and the `commitInfo`, with a JSON object as a `commitInfo` value;
  - `add_columns` with a nested field merges it into the struct, metadata only;
  - DataFusion reads the field as NULL from older files;
  - DuckDB 2.0.0's `delta_scan` reads the evolved struct and `list<string>`. The list's field
    must be named `element`.
- **Unit tests:** the sink-delta lib, with the 7 append tests, the marker's new test and its
  extended corrupt-marker test.
- **Mutation checks:** with the guard removed from `append_attempt`, the crash property fails;
  with no pin stored, the property and the slice test fail.
- **Integration:** `--test sink`: the property (24 cases), `types::` 4, and with
  `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1` the DuckDB tests and the store scenarios on
  RustFS and Azurite. GCS wasn't run (no credentials in the session).
- **E2E** (`--features e2e-hooks --test e2e changelog::`): PostgreSQL 19 and MySQL 9.7 pass.
  MariaDB wasn't run (no container up); its binlog `_seq` is MySQL's.
- **Gates:** `cargo fmt --all --check`, both clippy runs clean; `cargo test --workspace`:
  1985 passed, 0 failed (the generated reference's stale-page test included: `write_mode`'s field
  text already covers changelog, so `cargo xtask docs` has nothing to rewrite). `npm run build` in
  `docs/` passes with the three pages changed, its link check included.

## Tasks

S-M19b.1 and S-M19b.2 were approved and applied on 2026-12-16 (`c3ea76a`, the marker item after
Q-M19b-2's decision in the next `spec:` commit), before Task 1.

### Task 1: The marker carries the pin (D-M19b.3, D-M19b.4)

**Files:**
- Modify: `crates/data-avalanche-sink-delta/src/marker.rs`, `src/table.rs`, `src/sink.rs`,
  `src/write.rs` (call sites)

**Interfaces:**
- Produces:
  - `pub struct Stored { pub position: SourcePosition, pub pin: Option<TxnPin> }` (`Debug, Clone,
    PartialEq, Eq`);
  - `pub fn commit_metadata(pipeline_id: &str, owner_epoch: u64, position:
    Option<&SourcePosition>, pin: Option<&TxnPin>) -> HashMap<String, Value>`;
  - `pub fn own_marker(commit: &[u8], pipeline_id: &str) -> Result<Option<Stored>, String>`;
  - `pub enum WalkBack { Found { version: u64, stored: Stored }, Reached, NotFound, Gone }`;
  - `pub enum Lookup { Stored(Stored), Never, Unknown }` in `table.rs`;
    `TableHandle::stored_marker(&mut self, pipeline_id) -> Result<Lookup, SinkError>`;
    `stored_position` wraps it (`Never | Unknown` → `None`);
    `remember(&mut self, version: u64, stored: Stored)`;
  - `DeltaSink::props(&self, owner_epoch, txn_version, position: Option<&SourcePosition>, pin:
    Option<&TxnPin>)`.

- [ ] **Step 1: Write the failing tests** in `marker.rs`:
  - `a_pinned_commit_reads_back_its_pin`: `commit_metadata("p", 1, Some(&Pg(0x20)),
    Some(&TxnPin { txn: Pg(0x30), events: 2 }))` has `PIN_KEY` = `{"txn": "pg:0/30", "events":
    2}`; `own_marker` of that commit is `Some(Stored { position: Pg(0x20), pin: Some(..) })`;
    `commit_metadata("p", 1, None, Some(&pin))` has no `PIN_KEY`.
  - `a_corrupt_marker_is_an_error_not_absent`, extended: a pin without `events`, and a pin whose
    `txn` is `"nope"`, are `Err`.
  - The existing marker and walk-back tests, on `own_marker` and `Stored { pin: None, .. }`.
    `Never` is exercised by every first append (Task 2), `Unknown` by Task 2's refusal test.
- [ ] **Step 2: Run** `cargo test -p data-avalanche-sink-delta --lib marker::`. Expected: compile
  errors (`Stored`, `own_marker`, the 4-argument `commit_metadata`).
- [ ] **Step 3: Implement** the interfaces above. `table_state` returns the pin in its
  `CommitMarker`. Mirror's `attempt` remembers `Stored { position, pin: None }`.
- [ ] **Step 4: Run** `cargo test -p data-avalanche-sink-delta` (lib and `--test sink`). Expected:
  PASS, every mirror test unchanged.
- [ ] **Step 5: Commit** `feat(sink-delta): the marker carries a changelog pin`.

### Task 2: The changelog table and its append (D-M19b.1, .2, .4, .5, .6, .7)

**Files:**
- Create: `crates/data-avalanche-sink-delta/src/append.rs`
- Modify: `src/lib.rs` (`mod append;`), `src/config.rs`, `src/table.rs`, `src/evolve.rs`,
  `src/sink.rs`, `src/write.rs`, `src/test_support.rs`; `crates/data-avalanche/src/wiring.rs`,
  `tests/e2e/harness.rs`; sink-delta `tests/sink/{common,types}.rs`

**Interfaces:**
- Consumes: Task 1's `Lookup`, `Stored`, `props(.., pin)`; M19a's `TableChangeLog::{after, pin,
  validate, marker_only}`, `log_schema`, `BEFORE_IMAGE_COLUMN`, `UNCHANGED_MASK_PREFIX`,
  `LIST_ELEMENT`.
- Produces:
  - `DeltaSinkConfig.write_mode: WriteMode` (core's), set by `wiring::delta_config` from
    `p.sink.write_mode`; `Mirror` in the E2E harness's reader (it never creates a table);
  - `TableHandle::create(&mut self, spec, defaults, mode: WriteMode)`, `write_mode()`, `events()`;
  - `evolve(table, delta, image: bool, ntz, props)`;
  - `DeltaSink::events(&self, table: &TableRef) -> Result<Option<RecordBatch>, SinkError>`;
  - `capabilities().write_modes == [Mirror, Changelog]`;
  - `append::event_batches(log, table: &StructType) -> Result<Vec<RecordBatch>, SinkError>` and
    `check_log_columns(log, table) -> Result<(), SinkError>` (every log column in the table with
    its Hop 2 type; every source column in the before-image struct);
  - test support: `Change::{Insert(i64, Option<&str>), Update(i64, &str, &str), Touch(i64),
    Delete(i64), Truncate}`; `Changelog::new(split: Option<u64>)`, `.txn(xid, commit, &[Change])`,
    `.open(xid, commit, &[Change]) -> Vec<TableChangeLog>` (a split's slices), `.commit(..)`,
    `.flush() -> TableChangeLog`; `log_marker(epoch, &log) -> CommitMarker`. A transaction's
    identity is its commit − 5 (as a real server's, below its commit).

- [ ] **Step 1: Write the failing tests** in `append.rs`:
  - `an_append_lands_its_events_and_its_marker_in_one_commit`: one transaction `I 1 a`, `I 2`
    (doc NULL), `U 1 b` (before `a`), `U 2` touched (doc unchanged), `D 1`, `T`. The events read
    back as `I|1|a|-|-`, `I|2|-|-|-`, `U|1|b|a|-`, `U|2|-|-|[doc]`, `D|1|-|-|-`, `T|-|-|-|-`
    (`_op|id|doc|before.doc|unchanged`); the last version's actions are `add`s, one `txn` (epoch
    1) and a `commitInfo` with position `pg:0/1E` and no `PIN_KEY`; `table_state`'s schema is the
    upsert schema with nullable source columns; its marker is `(pg 30, pin None)`.
  - `a_slice_is_pinned_and_a_replay_of_its_transaction_appends_each_event_once`: split at 2 rows;
    the slice stores `TxnPin { txn: pg 15, events: 2 }`; replaying the transaction, the slice is
    `SkippedCovered` and the rest lands; the ids are 1, 2, 3, each once; the pin is then `None`.
  - `a_zombie_s_append_is_fenced`: after epoch 2 appended, epoch 1's append is `Fenced {
    current_epoch: 2 }` and the events don't change.
  - `a_table_keeps_the_write_mode_it_was_made_for`: a mirror commit to a changelog table, and a
    changelog append to a mirror table, fail with `was created for write_mode Changelog` and
    `… Mirror`.
  - `an_append_is_refused_when_the_log_no_longer_says_what_the_table_holds`: append, OPTIMIZE,
    `checkpoints::create_checkpoint`, delete `_delta_log/00000000000000000001.json`; a fresh sink's
    append is `Permanent` containing `could repeat events`; the sink that appended gets
    `Transient` once (its handle can't load past the file), then the same refusal.
  - `a_reposition_stores_its_own_position_and_no_event`: after pg 30, a reposition to pg 5 stores
    pg 5 and adds no event.
  - `an_added_column_reaches_the_before_image`: `evolve` adds `note`; the table's before-image
    struct has `note`; an update after it carries `before.note`, and the events before it read
    `before.note` NULL.
- [ ] **Step 2: Run** `cargo test -p data-avalanche-sink-delta --lib append::`. Expected: compile
  errors (`append` module, `write_mode`).
- [ ] **Step 3: Implement.** `create` in changelog: source fields nullable, then the before-image
  struct of the nullable source fields, then `UNCHANGED_COLUMN`; `WRITE_MODE_KEY=changelog` in the
  configuration. `schema()` drops the two columns before `hop2_schema`, so `table_state` reports
  the upsert schema. `append` validates the marker against the log, then up to `COMMIT_ATTEMPTS`
  attempts in one `with_table`, as `commit` does:
  refresh (none → `NoTable`) → `made_for(Changelog)` → fence → `stored_marker` (`Unknown` →
  refuse) → `log.after(stored)` → empty and not a reposition → `SkippedCovered` → identifier and
  `check_log_columns` → `event_batches` → position: the union, or a reposition's own; pin: the
  marker's, `None` on a reposition → one `write(Append)`, or `marker_only` with no row → a lost
  race (`race_or_fail`) retries → `remember`. Evolve passes `image = h.write_mode()? ==
  Changelog`.
- [ ] **Step 4: Run** `cargo test -p data-avalanche-sink-delta` and `cargo test -p
  data-avalanche wiring::`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(sink-delta): append to a changelog table`.

### Task 3: Changelog conformance on every store

**Files:**
- Create: `crates/data-avalanche-sink-delta/tests/sink/changelog.rs`
- Modify: `tests/sink/main.rs`, `tests/sink/types.rs`, `tests/sink/scenarios.rs`,
  `tests/sink/local.rs`, `tests/sink/stores.rs`

**Interfaces:**
- Consumes: Task 2's `DeltaSink::{append, events}` with `write_mode: Changelog`;
  `data_avalanche_testkit::MemorySink::{append, log}`; the pipeline's `Accumulator` in
  `WriteMode::Changelog` (`set_txn_limits`, `split`, `due`, `truncate`, `Flush::into_changes`).

- [ ] **Step 1: Write the tests:**
  - `changelog::a_changelog_table_holds_each_event_once_across_a_crash` (proptest, 24 cases):
    random transactions over keys 0..6 (put, touch, delete, key move with or without TOAST,
    truncate), random flush points and split size (`None` or 1..4 rows); one run with no crash
    feeds a `MemorySink` and a Delta table; a second stops after N flushes and restarts from the
    last saved checkpoint (or the one before, "unsaved"), replaying what the source would. Both
    sinks must agree on every `SkippedCovered`, and the crashed table's
    `_op|_seq|id|doc|before.id|before.doc|unchanged` rows must equal the reference's.
  - `types::every_type_lands_in_the_before_image_as_in_its_column`: the type table's rows inserted,
    then updated with before-images; for each `ntz` option, each `before.<col>` equals the
    inserted row's `<col>`.
  - `types::duckdb_reads_a_changelog_table` (IT-gated): DuckDB `delta_scan` reads 6 events, 3
    before-images, the uuid as text.
  - `scenarios::changelog_append_and_replay(location)`: a slice of transaction 1 (split at 2 of 3
    rows) is appended; a foreign OPTIMIZE; a fresh sink's `table_state` has the pin's `events`
    2; the replayed slice is `SkippedCovered`, the rest is `Committed`, its second try
    `SkippedCovered`; transaction 2 lands; the ids read 1, 2, 3, 4. It runs in `local.rs`
    (`changelog_append_and_replay_locally`) and in `stores::run_all`.
- [ ] **Step 2: Run** each with the Task 2 code reverted to `made_for` only (or before Task 2):
  they fail. Mutation checks on Task 2's code, then restore: remove the `log.after(..)` call →
  the property fails; store `pin: None` always → the property and the slice test fail.
- [ ] **Step 3: Run** `cargo test -p data-avalanche-sink-delta --test sink` and, with the test
  servers up (`test-infra/up.sh`),
  `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche-sink-delta --test
  sink`. Expected: PASS (`scenarios_on_rustfs`, `scenarios_on_azurite`; GCS when configured).
- [ ] **Step 4: Commit** `test(sink-delta): changelog conformance, types and stores`.

### Task 4: End to end, and the operator's docs (D-M19b.9, Q-M19b-4)

**Files:**
- Create: `crates/data-avalanche/tests/e2e/changelog.rs`
- Modify: `tests/e2e/main.rs`; `docs/src/content/docs/configuration/sink.md`,
  `docs/src/content/docs/architecture/delivery.md`, `docs/src/content/docs/runbooks/halted-table.md`;
  `doc/v1.3/README.md`

- [ ] **Step 1: Write** `a_changelog_pipeline_appends_each_event_once_across_a_crash`: a pipeline
  with `sink: ", write_mode: changelog, max_transaction_batch_rows: 40"`, `snapshots: { mode:
  never }`, started with `DATA_AVALANCHE_E2E_CRASH=sink_committed:1`. One transaction: 100 inserts,
  `UPDATE … WHERE id % 3 = 0` (33), `DELETE … WHERE id % 10 = 0` (10). Asserts:
  - the crash leaves 40 events (the first slice);
  - after the restart and one more insert (101): 144 events; `D` 10, `I` 101, `U` 33;
  - each key's ops are `I`, then `U` if `id % 3 = 0`, then `D` if `id % 10 = 0`;
  - on PostgreSQL, the inserts' ids in `_seq` order are 1..=101.
  `_op` is read through `ArrayFormatter` (the read's string type is a view).
- [ ] **Step 2: Run** `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche --features e2e-hooks
  --test e2e changelog:: -- --test-threads=1`, then with `DATA_AVALANCHE_E2E_SOURCE=mysql`.
  Expected: PASS on both (and on MariaDB when its container is up). No other E2E run at the same
  time.
- [ ] **Step 3: Write the docs:** `sink.md` "Changelog mode" (the two modes, the layout, `_op`,
  the `_seq` order and its MySQL limit, exactly once, cost, the write mode for life, snapshots as
  `r`); `delivery.md` "Changelog tables" (the guard is the correctness; the lost-commit halt and
  the log retention that avoids it); the runbook's `SINK_REJECTED` row (D-M19b.9).
  Run `npm run build` in `docs/`. Expected: success, "All internal links are valid".
- [ ] **Step 4: Update** `doc/v1.3/README.md`'s M19b row (executed; the new gaps for the merge's
  tracker section).
- [ ] **Step 5: Commit** `test(e2e): a changelog pipeline across a crash; docs: changelog mode`.

## After the last task

Pause for Oleksii. The whole-branch review and its fixes start only when he asks. At merge, the
tracker gets a section: DA-SINK-15 stays 🔄 (keyless tables, Q-M19a-1), DA-SINK-22 and DA-FLOW-9
🆕 (as Q-M19b-2 and Q-M19b-4 are decided).

## Spec patches (approved and applied 2026-12-16)

### S-M19b.1 — `Data-Flow.md`

**Hunk 1**, after the Delta realization's item 6 ("Maintenance: …"), add:

> **Changelog mode (`write_mode: changelog`).** One append per table per flush, no MERGE:
>
> ```
> For each TableChangeLog (after the fence and the changelog guard):
> │
> └─► write(events, SaveMode::Append) — one commit (put-if-absent of _delta_log/<N>.json) holding
>       the add actions,
>       txn { app_id: "data-avalanche/<pipeline_id>/owner", version: owner_epoch }  ← fence
>       commitInfo { "data-avalanche.committed_position", "data-avalanche.owner_epoch",
>                    "data-avalanche.pipeline",
>                    "data-avalanche.pin": { "txn", "events" } }  ← position and pin carrier
>     (a log with no row left, a reposition: the txn and commitInfo alone)
> ```
>
> 1. **Table layout:** the source columns, all nullable; the lineage columns;
>    `__data_avalanche_before`, a nullable struct of the source columns (the before-image the
>    source sent); `__data_avalanche_unchanged`, `list<string>`, the columns still masked (their
>    value NULL), NULL when none. The table property `data-avalanche.write_mode: changelog`
>    records the mode; a table keeps it, and a commit or append of the other mode is refused
>    (`SINK_REJECTED`).
> 2. **Marker:** the pin is written only with a position, on an append that ends in a slice. The
>    walk-back reads both from the latest own `commitInfo`. When the log no longer holds an own
>    commit (another writer's expired-log cleanup, or past the walk-back's 1000 commits), the append
>    is refused (`SINK_REJECTED`): without the marker the guard can't tell what the table holds
>    (DA-SINK-22). A mirror MERGE goes on, being idempotent.
> 3. **Schema evolution:** an added column is added to the source columns and to the
>    before-image struct, in one metadata-only commit; older files read NULL for it. Drop and rename
>    as in mirror mode.
> 4. **Cost:** an append writes only its events: no file is read or rewritten, and the node's MERGE
>    limit doesn't apply.

**Hunk 2**, Data Lineage, the `_seq` row: after "MySQL/MariaDB `<file index, 10 digits>:<end
offset, 20 digits>`" insert "(the rows event's end: the rows of one rows event share it, so it
orders events, and each key's changes, but not the rows within one event; DA-FLOW-9)".

### S-M19b.2 — `Configuration_Specification.md`

In §9.4's `write_mode` row, after "A sink that does not declare the mode refuses the pipeline at
start (§11.2).", insert: "A table keeps the mode it was created with: a pipeline of the other mode
halts it `SINK_REJECTED`, so a switch needs another `prefix` or the tables dropped." In the
revision history, add: "**M19b planning (2026-12-16, S-M19b.1–2)** — the Delta sink appends in
changelog mode; a table keeps its write mode; `_seq` within a binlog rows event."

## Deviations during execution

- Task 2: `an_added_column_reaches_the_before_image` gained its behavioural half (the plan's Step 1 text asked for it, the plan's code omitted it): it appends before and after the `evolve`, from a log with and without `note`; `test_support` gained `Change::Noted`, `Changelog::with_note`, `Changelog::starting_at` (commit a70ada8).
- Task 3: in `changelog_append_and_replay` the foreign OPTIMIZE was a no-op on a one-file table (delta-rs skips single-file bins); an earlier transaction (id 0) now lands first, the OPTIMIZE's `num_files_removed > 1` is asserted, and the ids read 0..=4 (commit bd2b7ef).
- Final review's fix wave (2026-12-16): the docs' caveats (a delete's values are the before-image, `_seq` doesn't order snapshot `r` rows and a job's `T` against the stream: DA-FLOW-10; snapshot chunks and a truncating job can append twice across a crash: DA-SINK-23), the two new gaps in the index, `evolve` refusing a table made for the other write mode, the append's race tests (a stale zombie append, an append that loses every race), the restart in the crash property built on a fresh sink, and the key constants re-exported at the crate root.
