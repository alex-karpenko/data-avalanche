---
updated: 2026-12-15
domain: Data Flow
tags: [v1.3, implementation-plan, m19a, changelog, write-mode, append, exactly-once, split, guard]
resolves: [DA-SINK-15, DA-SINK-16]
---

# M19a — The Changelog Core Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a pipeline with `sink.write_mode: changelog` hands its sink every change, in source
order, with its before-image, and the sink appends it **exactly once** across crashes, replays and
split transactions (Q-SS-1, DA-SINK-15, DA-SINK-16). Mirror pipelines don't change.

**Architecture:**
- **Two buffers, chosen by `write_mode`.** Mirror pipelines keep the collapsing `TableBuffer`.
  Changelog pipelines get a new `TableLog`: append-only, the same two layers (the open transaction
  and the committed ones), and no collapse. The accumulator holds one or the other per table.
- **A sibling boundary type.** `TableChangeLog` sits beside `TableChangeSet`:
  - its event batches are the upsert schema's columns (nullable), the lineage columns, a
    before-image struct, and unchanged masks;
  - it lists the transactions its events belong to, with their commit positions.
  A flush hands the writer `TableChanges::{Set, Log}`. The writer calls `Sink::commit` for a set
  and `Sink::append` for a log.
- **The guard is correctness for an append** (Q-SS-1). `TableChangeLog::after(stored)` handles
  three cases:
  - it drops every transaction the stored marker covers;
  - when a split pinned the marker at a transaction, it skips the events the earlier slices
    already appended (`CommitMarker::txn_events`);
  - it drops a slice whose transaction has already committed.
  A sink appends what remains and stores the marker in one atomic step. Probe K9 measured that a
  transaction's row events replay in the same order, on PostgreSQL, MySQL and MariaDB.
- **Configuration.** V-089 no longer refuses `changelog`. The sink's start capability check
  refuses it, and the Delta sink still declares `mirror` only, until M19b. `MemorySink`, the
  reference sink, appends, and the tests run the whole path on it.

**Tech Stack:** Rust 1.100.1 (edition 2024); arrow 59 as today (`StructArray`, `new_null_array`).
Nothing is added to the workspace.

**Spec:**
- **`Data-Flow.md` Phases 3 and 4, and Data Lineage.** Today they define collapse-only delivery
  and call the position guard "an optimization". Spec patch **S-M19a.1** (drafted at the end of
  this plan, for approval) adds:
  - the changelog boundary;
  - `append`'s contract;
  - the per-transaction guard;
  - `txn_events`;
  - TRUNCATE as an event;
  - `_op` `D` and `T` in changelog mode.
- **`Configuration_Specification.md` §9.4, V-089 and §16.** Today they call `changelog` reserved.
  Spec patch **S-M19a.2** (drafted at the end) makes `changelog` a value a sink may declare.
- **Research:** `doc/research/Sources_and_Sinks_Expansion.md` §3 (the changelog path; Q-SS-1);
  `prototypes/stream-capability/README.md`, K9 (the replay order, which counts row events and not
  messages).
- **Gaps:** DA-SINK-15 and DA-SINK-16 (tracker §86.1).
- **Not in M19a:** tables without a primary key (**Q-M19a-1**, below) and the Delta append (M19b).

## Global Constraints

- **Names:**
  - `BEFORE_IMAGE_COLUMN = "__data_avalanche_before"`, a reserved name: it carries the
    `__data_avalanche_` prefix.
  - `TRUNCATE_OP = "T"`.
  - A log's `_op` is `I`, `U`, `D` or `r` (`Op::lineage_code`), or `T`.
- **The log's event schema:** `log_schema(upsert_schema(table))`. It holds:
  - the source columns, every one nullable;
  - the six lineage columns as they are;
  - `BEFORE_IMAGE_COLUMN`, a nullable struct of the source columns (each nullable);
  - then the unchanged masks (`unchanged_mask_field`), the same set in every batch of one log.
- **The refusals' texts, exact:**
  - the default `Sink::append`: `table {t}: this sink doesn't append (write_mode changelog)`,
    `SinkError::Permanent`;
  - the start check, unchanged: `table {t}: write mode Changelog isn't supported by this sink`.
- **`CommitMarker` gains `pub pin: Option<TxnPin>`** (`TxnPin { txn: SourcePosition, events: u64 }`,
  S-M19a.3; Tasks 1–5 built it as `txn_events: u64`, replaced in the fix wave). It is `None` for
  every mirror commit and for a log that doesn't end in a slice. No stored format changes in M19a:
  the Delta sink reads `None` and writes nothing new. M19b stores the field.
- **Changed signatures:**
  - `Accumulator::new(lineage, policy, resume_from, mode: WriteMode)`;
  - `Accumulator::truncate(tables, seq: SourceSeq, commit_ts_micros: i64, now)`;
  - `Flush` gains `pub logs: Vec<TableChangeLog>` beside `change_sets`, and `Flush::into_changes()`;
  - the writer's `Job.change_sets` becomes `changes: Vec<TableChanges>`.
- **Mirror is untouched.** Its buffer, its change sets, its commit path and every existing test
  stay as they are, apart from the mechanical call-site changes above.
- Workspace lints as ever (`unsafe_code = "forbid"`, `thiserror`, every public type re-exported at
  its crate root). The quality gates run before every commit. One commit per task.

## Review Focus

1. **A crash between the append and the checkpoint.** The restart replays from the old checkpoint
   and reads further. Only the transactions the marker doesn't cover may be appended. Pinned by
   Task 5's `a_change_log_is_appended_exactly_once_across_a_replay`, and by Task 1's
   `the_guard_drops_the_transactions_the_marker_covers`.
2. **A crash after a split slice was appended.** The replay reads the whole transaction again;
   the events the slice appended must not be appended twice, and the rest must be. Pinned by
   Task 5's `a_split_transaction_is_appended_once_across_a_replay` and Task 2's
   `a_split_transaction_is_appended_once_across_slices_and_a_replay`.
3. **A stale pin.** The marker still pins a split transaction, and a log holds a different
   transaction: in a later flush, or in the very flush that carries the split transaction's commit
   (whose range still starts at its `txn_start`). Nothing may be trimmed from that transaction.
   Pinned by Task 1's `a_log_that_starts_past_the_pin_skips_nothing` and, after the fix wave, the
   final review's probe `stale_pin_in_the_commit_flush` (S-M19a.3).
   **A keep-alive-moved position** belongs here too: a stored position past a slice's `txn_start`
   doesn't mean its transaction landed (S-M19a.3); pinned by the probes
   `keepalive_txn_start_replay` and `keepalive_marker_then_replay_split`.
4. **TRUNCATE in a changelog pipeline.** It is an event (`T`) in order, not a barrier: no flush
   before it, and one append for the whole run. Pinned by Task 3's
   `a_truncate_is_an_event_and_needs_no_flush`, and end to end by Task 5's
   `a_changelog_pipeline_appends_every_change_in_order`.
5. **A changelog pipeline on a sink that can't append** (Delta today). The pipeline must be
   refused at start, naming the write mode, before any table is read. Pinned by Task 5's
   `a_changelog_pipeline_is_refused_by_a_sink_that_doesnt_append`. The config no longer refuses it
   (Task 4).

## Decisions and rulings

- **D-M19a.1 — One buffer kind per pipeline, chosen at `Accumulator::new`.**
  - A private `enum Buffer { Collapse(TableBuffer), Log(TableLog) }` dispatches the eight calls
    the accumulator makes.
  - `Flush` keeps `change_sets` and gains `logs`; for any one pipeline one of them is empty. That
    keeps every mirror test's `f.change_sets[..]` as it is (about 40 sites).
  - The session and the writer take `Vec<TableChanges>` through `Flush::into_changes()`.
- **D-M19a.2 — The log's events.**
  - **Values:** the after-image for `I`, `U` and `r`; the before-image for `D`; all NULL for `T`.
  - **The before-image struct** is NULL when the source sent none: an insert, a snapshot row, a
    truncate, or an update under PostgreSQL's default replica identity when the key didn't change.
  - **Unchanged TOAST.** A value takes the before-image's value where the source sent that column
    (REPLICA IDENTITY FULL); otherwise it stays masked. A log never reads an earlier event of the
    key: unlike a mirror, a reader replays the log in order.
  - **A NULL or unchanged identifier value** halts the table (`NULL_IDENTIFIER`), as in mirror.
  - `TableLog` reuses the mirror buffer's conformance: `conform_row` (extracted from
    `TableBuffer::conform`) and `carry_value` (a schema change's widen, then conform).
- **D-M19a.3 — The guard: `TableChangeLog::after(self, stored) -> Result<Self, PositionError>`.**
  Superseded in the fix wave by S-M19a.3 (the bullets below are the rule as rebuilt):
  - Every `LogTxn` carries its transaction's identity (`txn`): the events' `source_pos` (PG commit
    LSN, the GTID, file-mode start). `StreamItem::Begin` carries it too, so a transaction with
    only a truncate for a table has one.
  - A transaction the stored position has **landed** (`SourcePosition::landed(&self, txn)`:
    `covers` for PG and GTIDs, strictly past for file mode) is dropped, a slice's open transaction
    included.
  - When the stored marker pins a transaction and the log holds that transaction (same `txn`),
    its first `pin.events` events, counted from its `first_event`, are dropped. No other
    transaction is trimmed. K9 measured the replay order.
  - The rule as first built (the pin applied when `stored.covers(log.position.start)`; a slice
    dropped when the stored position was strictly past its `txn_start`) dropped events in two
    ways the final review reproduced (Deviations).
  - Snapshot logs and repositions are returned whole.
  - The rows are cut with `RecordBatch::slice`, not concatenated, so core needs no `arrow-select`.
- **D-M19a.4 — What an append stores.**
  - The marker's position is the union of the prior one and the log's end; a reposition stores
    its own.
  - Its pin is the log's open transaction (its `txn`, and its events up to the log's end) when the
    log ends in a slice, and `None` otherwise (S-M19a.3).
  - A log with no events left after the guard, that isn't a reposition, is `SkippedCovered` and
    changes nothing.
  - A marker that doesn't match the log (`position.end`, `pin()`) is refused as
    `Permanent`: it's a caller's bug.
  - The whole contract is `Sink::append`'s doc (Task 1). `MemorySink` realizes it (Task 2).
- **D-M19a.5 — Counting events.**
  - `txn_events` and `LogTxn::first_event` count this table's row events of the transaction:
    changes and truncates, never protocol messages. K9 found that PostgreSQL re-sends a Relation
    message in every decoding session, so a message count drifts.
  - A transaction's count runs across its slices: `TableLog` keeps `sliced` and resets it at the
    source commit.
  - `TableChangeLog::pin()` is `Some(TxnPin { txn, events: first_event + events })` of the last
    transaction when the log is a slice and that transaction has no commit, and `None` otherwise
    (S-M19a.3; first built as `txn_events() -> u64`).
- **D-M19a.6 — TRUNCATE in changelog mode.**
  - It is a `T` event in the open layer. A collapsing buffer with committed changes still answers
    `FlushRequired` (the barrier); a log never does.
  - **`_seq`** is the `StreamItem::Truncate`'s `seq`.
  - **`_ts`** is the transaction's commit time from its `Begin` (the session's `open_since`).
  - **`_lsn`** is stamped when the event leaves the open layer:
    - at the commit, with the commit position;
    - in a slice, with the position of a row event of the same transaction, else the slice's
      `txn_start`.
  - **A job's truncate** (`commit_empty`, outside a flush) appends a one-event log, flagged
    `snapshot` so the guard never drops it. Its `_seq` is the dialect's first sequence
    (`batch::first_seq`, moved from `session/snapshot.rs`) and its `_ts` is now.
- **D-M19a.7 — Schema changes in a log** follow the mirror's rule.
  - A change that keeps every column, in order and type, needs no flush; any other answers
    `FlushRequired` while the log has committed events, since one log's batches share a schema.
  - The open events and their before-images are carried by name: a new column is NULL, a dropped
    one goes, and a widened one is widened.
  - An identifier change halts (`UNSAFE_DDL`).
- **D-M19a.8 — Where `changelog` is refused.**
  - V-089 only checks the value now.
  - The start check `sink.capabilities().refusal(write_mode, …)` (`worker.rs`) refuses a sink
    that doesn't declare `WriteMode::Changelog`. That is the Delta sink until M19b.
  - The default `Sink::append` refuses `Permanent` as a second line.
  - `MemorySink` declares both modes; `MemorySink::mirror_only()` declares mirror only, for the
    refusal's test.
- **D-M19a.9 — No hand-written docs page in M19a.** The generated reference changes: V-089's row
  and `write_mode`'s field text (`cargo xtask docs`). Since no shipped sink appends yet, the
  operator's page (`docs/…/configuration/sink.md`) gains changelog mode in M19b, with the first
  sink that runs it.

### Questions for Oleksii

- **Q-M19a-1 — Tables without a primary key: defer them out of M19a?** **Decided (Oleksii,
  2026-12-14): deferred**, to their own milestone after M19b. The 1.3.0 index lists
  them under M19a, and DA-SINK-15 calls them "possible" in changelog mode. Supporting them is more
  than lifting one check:
  - `TableSchema::new` refuses an empty identifier (`HaltReason::NoIdentifier`), and every buffer
    and the guard assume a key;
  - the incremental snapshot chunks by keyset, so a keyless table needs another way to chunk
    (or a whole-table read);
  - on PostgreSQL, an UPDATE or DELETE of a published table without a replica identity fails **at
    the source**, so a keyless table needs `REPLICA IDENTITY FULL`, a preflight check, and a doc.

  **Recommended:** defer them to their own milestone after M19b (M19e), and keep M19a to the path
  and its guarantee. Until then, a keyless table in a changelog pipeline needs
  `tables.primary_key`, as in mirror.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-core/src/change_log.rs` (new) | 1 | `TableChangeLog`, `LogTxn`, `TableChanges`, `log_schema`, `BEFORE_IMAGE_COLUMN`, `TRUNCATE_OP`, the guard |
| `crates/data-avalanche-core/src/sink.rs`, `src/lib.rs` | 1 | `CommitMarker::txn_events`; `Sink::append`; the re-exports |
| every `CommitMarker { … }` literal: core `sink.rs` (test), testkit `memory_sink.rs`, sink-delta `src/sink.rs` (2), `src/test_support.rs`, `tests/sink/{common,conformance,types}.rs`, pipeline `writer.rs`, `worker.rs` (2), `tests/collapse_properties.rs` | 1 | `txn_events: 0` |
| `crates/data-avalanche-testkit/src/memory_sink.rs` | 2 | `append`, `log()`, `mirror_only()`, both write modes, `check_columns` |
| `crates/data-avalanche-pipeline/src/log_buffer.rs` (new), `src/buffer.rs`, `src/batch.rs`, `src/lib.rs` | 3 | `TableLog`, `LoggedEvent`, `LogOp`; `conform_row`, `carry_value`, `Image` crate-visible; `build_log`, `runs`, `truncate_event`, `first_seq` |
| `crates/data-avalanche-config/src/rules/domain.rs`, `src/registry.rs`, `src/enums.rs`, `src/field_docs.rs`, `tests/rules/domain.rs`; `docs/src/content/docs/reference/{configuration,validation-rules}.md` (generated) | 4 | V-089 |
| `crates/data-avalanche-pipeline/src/accumulator.rs`, `src/session.rs`, `src/session/snapshot.rs`, `src/writer.rs`, `src/worker.rs`, `src/test_support.rs`, `tests/collapse_properties.rs`; sink-delta `tests/sink/{conformance,types}.rs` | 5 | the `Buffer` enum, `Flush::logs`, the writer's dispatch, `commit_empty`'s changelog branch, the call sites |
| `doc/v1.3/README.md` | plan, 5 | the index row |

## Verification (where the code came from)

Every code block and every test below was replayed on `969954f` in a scratch worktree on
2026-12-14:
- **New tests, all passing:**
  - core `change_log` 10;
  - testkit `memory_sink` 17 (4 new);
  - pipeline `log_buffer` 6;
  - the writer's 2 replay tests, the session's changelog test, and the worker's refusal test.
- **Regressions:** the pipeline lib 313 (309 before plus the 4 above), `collapse_properties`, and
  the config suites (110 lib; the rules' "every rule has a passing and a failing case").
- **Gates:** `cargo fmt --all --check` clean, `cargo clippy --workspace --all-targets -- -D
  warnings` clean, `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D
  warnings` clean. `cargo xtask docs` rewrote the two generated pages, and the hermetic
  `cargo test --workspace` passed 1949, 0 failed.
- **Not run:** the emulator suites (`DATA_AVALANCHE_IT`) and the E2E. Nothing in M19a reaches a
  source or a store differently: Delta refuses changelog at start, and mirror is unchanged.
- **The replay-order premise** is K9's measurement (`prototypes/stream-capability/`, 2026-12-14),
  not this plan's.

## Tasks

### Task 1: The changelog boundary and the guard in core (D-M19a.3, D-M19a.4, D-M19a.5)

**Files:**
- Create: `crates/data-avalanche-core/src/change_log.rs`
- Modify: `crates/data-avalanche-core/src/sink.rs`, `src/lib.rs`; `txn_events: 0` in every `CommitMarker` literal (file map)

**Interfaces:**
- Produces, re-exported at core's root (`pub mod change_log;` and
  `pub use change_log::{BEFORE_IMAGE_COLUMN, LogTxn, TRUNCATE_OP, TableChangeLog, TableChanges, log_schema};`):

```rust
pub const BEFORE_IMAGE_COLUMN: &str = "__data_avalanche_before";
pub const TRUNCATE_OP: &str = "T";
pub fn log_schema(upsert: &SchemaRef) -> SchemaRef;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogTxn {
    /// `None` only for a slice's open transaction, always the log's last.
    pub commit: Option<SourcePosition>,
    /// The index, among the transaction's events of this table, of its first event here.
    pub first_event: u64,
    pub events: u64,
}

#[derive(Debug, Clone)]
pub struct TableChangeLog {
    pub table: TableRef,
    pub schema: SchemaRef,          // the upsert schema; events are `log_schema(schema)` + masks
    pub identifier: Vec<String>,
    pub events: Vec<RecordBatch>,   // source order
    pub txns: Vec<LogTxn>,          // in order; their events add up to the rows
    pub position: PositionRange,
    pub split: Option<SplitInfo>,
    pub snapshot: bool,             // never guarded
    pub reposition: bool,           // no events, no slice; the marker is replaced
}
impl TableChangeLog {
    pub fn marker_only(table: TableRef, schema: SchemaRef, identifier: Vec<String>,
                       at: SourcePosition, reposition: bool) -> Self;
    pub fn rows(&self) -> usize;
    pub fn txn_events(&self) -> u64;
    pub fn validate(&self) -> Result<(), ChangeSetError>;
    pub fn after(self, stored: &CommitMarker) -> Result<Self, PositionError>;
}

#[derive(Debug, Clone)]
pub enum TableChanges { Set(TableChangeSet), Log(TableChangeLog) }
impl TableChanges {
    pub fn table(&self) -> &TableRef;
    pub fn position(&self) -> &PositionRange;
    pub fn rows(&self) -> u64;          // a set's upserts + deletes; a log's events
    pub fn snapshot(&self) -> bool;
    pub fn set_snapshot(&mut self);
}
```

  - `CommitMarker::txn_events: u64`. Its doc: "A changelog sink's split slices (S-M19a.1): the
    events of the transaction starting at `committed_position` that the table already holds,
    which a replay of that transaction skips. 0 otherwise, and always for a mirror sink."
  - `Sink::append(&self, log: TableChangeLog, marker: CommitMarker) -> Result<CommitOutcome,
    SinkError>`, with a default body.

- [ ] **Step 1: The failing tests** in `change_log.rs`, over a two-column table (`id bigint`
  key, `doc text`).
  - **Helpers:**
    - `events(ids)`, a batch of `I` events built to `log_schema`, its before-image
      `StructArray::new_null`;
    - `txn(commit, first_event, events)`;
    - `log(start, end, batches, txns)`;
    - `marker(at, txn_events)`;
    - `ids(log)`.
  - **The guard's four cases, as replayed:**

```rust
#[test]
fn the_guard_drops_the_transactions_the_marker_covers() {
    let l = log(10, 40, vec![events(&[1, 2]), events(&[3])],
                vec![txn(Some(20), 0, 1), txn(Some(30), 0, 1), txn(Some(40), 0, 1)]);
    let after = l.after(&marker(30, 0)).unwrap();
    assert_eq!(ids(&after), [3]);
    assert_eq!(after.txns, [txn(Some(40), 0, 1)]);
    after.validate().unwrap();
}

#[test]
fn a_replay_skips_what_the_split_already_appended() {
    // The marker pinned the transaction after 20 with 2 of its events appended; the replay
    // reads from 10, so its first transaction past 20 is that one.
    let l = log(10, 50, vec![events(&[1, 2, 3, 4, 5])],
                vec![txn(Some(20), 0, 1), txn(Some(40), 0, 3), txn(Some(50), 0, 1)]);
    let after = l.after(&marker(20, 2)).unwrap();
    assert_eq!(ids(&after), [4, 5]);
    assert_eq!(after.txns, [txn(Some(40), 2, 1), txn(Some(50), 0, 1)]);
    after.validate().unwrap();
}

#[test]
fn a_log_that_starts_past_the_pin_skips_nothing() {
    // The pinned transaction finished in earlier flushes; this log reads from after it.
    let l = log(40, 60, vec![events(&[7, 8])], vec![txn(Some(60), 0, 2)]);
    assert_eq!(ids(&l.after(&marker(20, 2)).unwrap()), [7, 8]);
}

#[test]
fn the_next_slice_continues_where_the_marker_stopped() {
    let mut l = log(20, 20, vec![events(&[3, 4])], vec![txn(None, 2, 2)]);
    l.split = Some(SplitInfo { txn_start: lsn(20), slice: 2 });
    l.validate().unwrap();
    assert_eq!(l.txn_events(), 4);
    let after = l.after(&marker(20, 2)).unwrap();
    assert_eq!(ids(&after), [3, 4], "nothing of this slice was appended");
    assert_eq!(after.txn_events(), 4);
}
```

  - **The rest, by name and assertion:**
    - `the_log_schema_nulls_the_source_columns_and_adds_the_before_image`: `id` is nullable;
      `_op` is not; the struct's children are `["id", "doc"]`; and
      `is_reserved_column(BEFORE_IMAGE_COLUMN)`.
    - `a_log_is_validated`: the `ok` log passes. These are refused, by their error's `detail`:
      - a miscount, `"count 1 events"`;
      - an open transaction outside a slice, `"only a slice"`;
      - a commit past the end, `"past the end"`;
      - a reposition with events, `"reposition"`.
    - `a_slice_the_marker_is_past_is_dropped`: a slice at 20, marker 40 → no events.
    - `a_snapshot_log_is_never_guarded`: `snapshot` and a marker past it → every event stays.
    - `the_changes_of_a_flush_answer_alike`: `TableChanges::{Set, Log}` give the same
      `table()`, `position()`, `rows()`; `set_snapshot()` marks both.
    - `rows_between_reads_across_batches`: rows 1..4 of `[[0,1,2],[3,4]]` read `[1,2,3]`, in two
      slices.

- [ ] **Step 2: Run them, and see them fail.**
  - `cargo test -p data-avalanche-core --lib change_log`
  - Expected: a compile failure (`change_log` doesn't exist; no `txn_events`).

- [ ] **Step 3: Implement.**
  - **`log_schema`:** the fields of `upsert` in order, the non-lineage ones made nullable, then
    the struct `BEFORE_IMAGE_COLUMN` of the non-lineage fields (nullable), itself nullable.
  - **`validate`**, in this order (each failure is a `ChangeSetError` naming the table):
    - the identifier isn't empty;
    - a reposition has no events and no split;
    - a snapshot isn't a split;
    - every batch starts with `log_schema(schema)` exactly, and the rest are non-nullable Boolean
      `UNCHANGED_MASK_PREFIX` columns, the same names in every batch;
    - the transactions' events sum to `rows()`;
    - only a slice's last transaction has `commit: None`;
    - `end ⊇ start`, and `last_change` is in the range;
    - every commit is covered by `end`;
    - a slice's `end == txn_start`.
  - **`after`**, the guard (D-M19a.3); the body as replayed:

```rust
pub fn after(mut self, stored: &CommitMarker) -> Result<Self, PositionError> {
    if self.snapshot || self.reposition {
        return Ok(self);
    }
    let m = &stored.committed_position;
    let mut pinned = stored.txn_events > 0 && m.covers(&self.position.start)?;
    let mut keep: Vec<(LogTxn, u64, u64)> = Vec::new(); // (txn, skip, take) in event offsets
    let mut offset = 0u64;
    for t in std::mem::take(&mut self.txns) {
        let done = match (&t.commit, &self.split) {
            (Some(c), _) => m.covers(c)?,
            (None, Some(s)) => m.covers(&s.txn_start)? && !s.txn_start.covers(m)?,
            (None, None) => false,
        };
        let skip = if done {
            t.events
        } else if std::mem::take(&mut pinned) {
            stored.txn_events.saturating_sub(t.first_event).min(t.events)
        } else {
            0
        };
        if skip < t.events {
            let kept = LogTxn { first_event: t.first_event + skip, events: t.events - skip,
                                commit: t.commit.clone() };
            keep.push((kept, offset + skip, t.events - skip));
        }
        offset += t.events;
    }
    self.events = keep.iter()
        .flat_map(|(_, from, len)| rows_between(&self.events, *from, *len))
        .collect();
    self.txns = keep.into_iter().map(|(t, _, _)| t).collect();
    Ok(self)
}
```

  - **`rows_between(batches, from, len) -> Vec<RecordBatch>`:** the rows `from..from+len` as
    `RecordBatch::slice`s of the batches they fall in.
  - **The `Sink::append` doc** carries the contract (D-M19a.4), in this order:
    1. validate;
    2. refuse a marker whose `committed_position` isn't `log.position.end` or whose
       `txn_events` isn't `log.txn_events()`;
    3. `NoTable`;
    4. the fence, then `after`; a log with no events left that isn't a reposition is
       `SkippedCovered`;
    5. the identifier and the source columns must match the table;
    6. append and store the marker as one atomic step: the union, or a reposition's own, with
       `txn_events` as D-M19a.4 says.

    The doc ends "A sink that declares no `WriteMode::Changelog` keeps this default, which
    refuses". The default body returns the Global Constraints text.

- [ ] **Step 4: Run them, and see them pass.**
  - `cargo test -p data-avalanche-core`: all pass (10 in `change_log`).
  - `cargo build --workspace --all-targets` is clean once every literal has `txn_events: 0`.

- [ ] **Step 5: Commit.**

```bash
git add crates/data-avalanche-core crates/data-avalanche-testkit crates/data-avalanche-sink-delta crates/data-avalanche-pipeline
git commit -m "feat(core): TableChangeLog, Sink::append and the per-transaction guard (DA-SINK-15, DA-SINK-16)"
```

### Task 2: `MemorySink` appends (D-M19a.4, D-M19a.8)

**Files:**
- Modify: `crates/data-avalanche-testkit/src/memory_sink.rs`

**Interfaces:**
- Consumes: Task 1's `TableChangeLog`, `CommitMarker::txn_events`, the `Sink::append` contract.
- Produces:
  - `MemorySink::log(&self, table: &TableRef) -> Vec<RecordBatch>`: every appended event, in
    order;
  - `MemorySink::mirror_only(self) -> Self`: the same tables, declaring `[Mirror]` only;
  - `MemorySink::new()` declares `[Mirror, Changelog]`.

- [ ] **Step 1: The failing tests,** with helpers:
  - `events(ids)`;
  - `log(start, end, &[(id, commit)])`, a log with one transaction per `(id, commit)`;
  - `append(sink, log, epoch)`, which builds the marker from `log.position.end` and
    `log.txn_events()`;
  - `appended(sink) -> Vec<i64>`.

  The tests:
  - `an_append_keeps_every_event_and_a_replay_adds_none`: ids 1,1,2 at commits 20,30,40, then
    the same log again. Assert:
    - the second append is `SkippedCovered`;
    - `appended == [1, 1, 2]`;
    - the marker is 40 with `txn_events` 0.
  - `a_split_transaction_is_appended_once_across_slices_and_a_replay`:
    - slice 1 (ids 1,2, open transaction from 0) gives marker `(20, 2)`;
    - slice 2 (id 3, `first_event` 2) gives `(20, 3)`;
    - the replay of the whole transaction (1..4, committing at 30, from 20) appends only id 4.
    Assert `appended == [1, 2, 3, 4]` and the marker `(30, 0)`.
  - `an_append_is_fenced_and_checked_like_a_commit`, three refusals:
    - epoch 1 after epoch 2 is `Fenced { current_epoch: 2 }`;
    - a marker whose `txn_events` doesn't match is `Permanent`;
    - a log with a column the table lacks is `Permanent`.
  - `an_appended_reposition_replaces_the_marker`: after a marker at 40, a `marker_only(…, 10,
    reposition: true)` is `Committed`, and the marker is 10.

- [ ] **Step 2: Run them, and see them fail.**
  - `cargo test -p data-avalanche-testkit --lib memory_sink`
  - Expected: the default `append` refuses ("this sink doesn't append").

- [ ] **Step 3: Implement.**
  - `MemTable` gains `log: Vec<RecordBatch>`.
  - `check_schema` becomes `check_columns(&self, identifier, schema)`, shared by `commit` and
    `append`.
  - `append` follows the contract in order:
    - the `SinkOp::Commit` fault;
    - validate;
    - the marker match;
    - `NoTable`;
    - fence, then `after`;
    - `SkippedCovered`;
    - `check_columns`;
    - extend `log`, `version += 1`;
    - store the marker. As replayed:

```rust
let (committed_position, txn_events) = match &t.marker {
    Some(stored) if !log.reposition => {
        let union = stored.committed_position.union(&marker.committed_position)?;
        let n = match union == marker.committed_position {
            true => marker.txn_events,
            false => stored.txn_events,
        };
        (union, n)
    }
    _ => (marker.committed_position.clone(), marker.txn_events),
};
t.marker = Some(CommitMarker { committed_position, txn_events, ..marker });
```

- [ ] **Step 4: Run them, and see them pass.** `cargo test -p data-avalanche-testkit`: 17 in
  `memory_sink`, all pass.

- [ ] **Step 5: Commit.**

```bash
git add crates/data-avalanche-testkit
git commit -m "feat(testkit): MemorySink appends change logs exactly once (DA-SINK-16)"
```

### Task 3: The changelog buffer (D-M19a.2, D-M19a.5, D-M19a.6, D-M19a.7)

**Files:**
- Create: `crates/data-avalanche-pipeline/src/log_buffer.rs`
- Modify: `crates/data-avalanche-pipeline/src/buffer.rs`, `src/batch.rs`, `src/lib.rs`

**Interfaces:**
- Consumes: Task 1's `TableChangeLog`, `LogTxn`, `log_schema`, `TRUNCATE_OP`.
- Produces (`pub mod log_buffer;`, `pub use log_buffer::{LogOp, LoggedEvent, TableLog};`):

```rust
pub enum LogOp { Row(Op), Truncate }
pub struct LoggedEvent {
    pub op: LogOp,
    pub values: Vec<ColumnValue>,          // schema order (D-M19a.2)
    pub before: Option<Vec<ColumnValue>>,  // the before-image the source sent
    pub commit_ts_micros: i64,
    pub position: Option<SourcePosition>,  // None only for a truncate in the open layer
    pub seq: SourceSeq,
}
impl TableLog {
    pub fn new(schema: TableSchema) -> Self;
    pub fn schema(&self) -> &TableSchema;
    pub fn open_events(&self) -> u64;      pub fn committed_events(&self) -> u64;
    pub fn open_bytes(&self) -> usize;     pub fn committed_bytes(&self) -> usize;
    pub fn apply(&mut self, event: &CdcEvent) -> Result<(), AccumulatorError>;
    pub fn truncate(&mut self, seq: SourceSeq, commit_ts_micros: i64);
    pub fn set_schema(&mut self, schema: TableSchema) -> Result<(), AccumulatorError>;
    pub fn discard_open(&mut self);
    pub fn commit_txn(&mut self, at: &SourcePosition, committed: bool);
    pub fn flush(&mut self, lineage: &Lineage, position: PositionRange,
                 split: Option<SplitInfo>) -> TableChangeLog;
}
```

  - In `buffer.rs`:
    - `pub(crate) fn conform_row(schema, row, image: Image) -> Result<Vec<ColumnValue>, HaltReason>`,
      the body of today's `TableBuffer::conform`, which now delegates to it;
    - `pub(crate) fn carry_value(v: ColumnValue, c: &ColumnSchema) -> Option<ColumnValue>`
      (`widen`, then `conform_value`);
    - `Image` becomes `pub(crate)`.
  - In `batch.rs`:
    - `pub(crate) fn build_log(schema, events: &[LoggedEvent], lineage, max_batch_bytes) -> Vec<RecordBatch>`;
    - `chunks` generalized to `fn runs<T>(items, bytes: impl Fn(&T) -> usize, max_bytes)`, which
      the mirror's `build` also calls;
    - `pub(crate) fn first_seq(at: &SourcePosition) -> SourceSeq`, moved from
      `session/snapshot.rs`;
    - `pub(crate) fn truncate_event(upsert: &SchemaRef, lineage, at, ts_micros) -> RecordBatch`,
      used by Task 5.

- [ ] **Step 1: The failing tests** in `log_buffer.rs`, over the two-column table. `at(n)` is
  `SourcePosition::Pg(Lsn(n))`; `ops(batch)` and `ids(batch)` read `_op` and `id`.
  - `every_event_is_kept_in_order_with_its_before_image`:
    - apply an insert of 1 ("a"), an update with a before-image ("a" → "b"), an update without one
      ("c"), and a delete with a full before-image; then `commit_txn(&at(1000), true)` and flush.
    - Assert:
      - `validate()` passes;
      - `txns == [LogTxn { commit: Some(at(1000)), first_event: 0, events: 4 }]`;
      - the batch's fields equal `log_schema(&out.schema)`'s;
      - `ops == ["I", "U", "U", "D"]` and `doc == [a, b, c, c]`;
      - the before struct is valid at `[false, true, false, true]`, with `before.doc[1] == "a"`;
      - `committed_events()` is 0 after the flush.
  - `a_truncate_is_an_event_and_needs_no_flush`: an insert committed at 1000; then
    `truncate(Pg(5), 43)` and an insert of 2, committed at 1100; flush. Assert:
    - `ops == ["I", TRUNCATE_OP, "I"]` and `ids == [Some(1), None, Some(2)]`;
    - two transactions.
  - `an_unchanged_value_takes_the_before_image_or_stays_masked`:
    - an update of 1 with before `doc = "big"` and after `doc = Unchanged`;
    - an update of 2 with after `Unchanged` and no before-image.

    Assert `doc[0] == "big"`, and the `__data_avalanche_unchanged:doc` mask is
    `[Some(false), Some(true)]`.
  - `a_split_transaction_counts_its_events_across_slices`:
    - three inserts, `commit_txn(&at(900), false)`, flush as slice 1: `txn_events() == 3`;
    - two more, a slice again: `txns[0].first_event == 3`, `txn_events() == 5`;
    - one more, committed at 1000: `txns == [LogTxn { commit: Some(at(1000)), first_event: 5,
      events: 1 }]`, `txn_events() == 0`;
    - the next transaction's `first_event` is 0.
  - `a_reshaping_schema_change_needs_a_flush_and_carries_the_open_events`:
    - with a committed event, `set_schema(+ n int)` is `FlushRequired`;
    - after a flush it succeeds;
    - the open insert's flushed batch has `n` all NULL (`null_count() == 1`).
  - `a_null_identifier_halts_the_table`: an insert with `id = NULL` is
    `Halt { reason: NullIdentifier, .. }`.

- [ ] **Step 2: Run them, and see them fail.**
  - `cargo test -p data-avalanche-pipeline --lib log_buffer`
  - Expected: a compile failure (no `log_buffer`).

- [ ] **Step 3: Implement.**
  - **`apply`:**
    - `event.validate()`;
    - conform the before-image (`Image::Before`) when sent, and the after-image (`Image::After`)
      when present;
    - fill an unchanged after value from the before-image where the raw before-image sent that
      column and it isn't `Unchanged`;
    - a delete's values are its before-image;
    - a NULL or unchanged identifier value halts (`NullIdentifier`, the column's name);
    - push it; the bytes are `row_bytes(values)` plus the before-image's.
  - **`truncate`:** an event of all-NULL values with `position: None`.
  - **`set_schema`:** D-M19a.7, with `carry_value` applied to the values and to the
    before-images. A misfit halts `SchemaMismatch { detail: "a buffered value doesn't fit the
    new column type" }`.
  - **`discard_open`:** clears the open layer and `sliced`.
  - **`commit_txn`**, as replayed:

```rust
pub fn commit_txn(&mut self, at: &SourcePosition, committed: bool) {
    let events = self.open.len() as u64;
    let stamp = self.open.iter().find_map(|e| e.position.clone())
        .filter(|_| !committed)
        .unwrap_or_else(|| at.clone());
    for e in &mut self.open {
        e.position.get_or_insert_with(|| stamp.clone());
    }
    if events > 0 {
        self.txns.push(LogTxn { commit: committed.then(|| at.clone()),
                                first_event: self.sliced, events });
    }
    self.sliced = if committed { 0 } else { self.sliced + events };
    self.committed.append(&mut self.open);
    self.committed_bytes += std::mem::take(&mut self.open_bytes);
}
```

  - **`flush`:** takes `committed` and `txns`, and returns a `TableChangeLog` with
    `schema: upsert_schema(..)`, `events: batch::build_log(..)`, `snapshot: false`,
    `reposition: false`.
  - **`build_log`:**
    - the masked columns are those any event holds `Unchanged`;
    - the fields are `log_schema(upsert_schema(schema))` plus the masks;
    - `runs` splits the events by bytes, values plus the before-image.
  - **One batch:**
    - the value columns through `array(..)`;
    - `_op` from `LogOp`;
    - `_ts` as UTC micros;
    - `_lsn` from `position.untagged()` (`expect("stamped at the commit")`);
    - `_seq` from `seq.lineage_text()`, then the two lineage constants;
    - the before struct: one child per source column through `array(..)` (NULL where the event
      has no before-image), with a `NullBuffer` of `before.is_some()`;
    - the masks.
  - **`truncate_event`:**
    - the fields of `log_schema(upsert)`;
    - `_op` `T`, `_ts` in the field's own timezone, `_lsn` `at.untagged()`, `_seq`
      `first_seq(at).lineage_text()`, and the lineage constants;
    - every other column `new_null_array(type, 1)`.

- [ ] **Step 4: Run them, and see them pass.**
  - `cargo test -p data-avalanche-pipeline --lib`: all pass, `log_buffer`'s 6 among them.
  - The mirror's `batch` and `buffer` tests pass unchanged.

- [ ] **Step 5: Commit.**

```bash
git add crates/data-avalanche-pipeline
git commit -m "feat(pipeline): the changelog buffer keeps every event with its before-image (DA-SINK-15)"
```

### Task 4: `write_mode: changelog` is valid config (D-M19a.8)

**Files:**
- Modify: `crates/data-avalanche-config/src/rules/domain.rs`, `src/registry.rs`, `src/enums.rs`, `src/field_docs.rs`
- Test: `crates/data-avalanche-config/tests/rules/domain.rs`
- Generated: `docs/src/content/docs/reference/configuration.md`, `reference/validation-rules.md`

**Interfaces:**
- Produces: a config with `sink.write_mode: changelog` loads. Task 5's session test needs it.

- [ ] **Step 1: The failing test.** In `tests/rules/domain.rs`, V-089's cases become:

```rust
case("V-089", Error, "append", || {
    pg_delta().set("/pipelines/p/sink/write_mode", json!("append"))
}),
case("V-089", Silent, "changelog", || {
    pg_delta().set("/pipelines/p/sink/write_mode", json!("changelog"))
}),
case("V-089", Silent, "mirror", || {
    pg_delta().set("/pipelines/p/sink/write_mode", json!("mirror"))
}),
```

- [ ] **Step 2: Run it, and see it fail.**
  - `cargo test -p data-avalanche-config --test rules`
  - Expected: the `changelog` case fails ("write_mode changelog is reserved…").

- [ ] **Step 3: Implement.**
  - **`domain.rs`:** the V-089 block becomes `val(ctx, &s.write_mode, &at.key("write_mode"));`,
    which keeps the value check. Its comment: "V-089: the value only; a sink that doesn't append
    refuses changelog at start (its capabilities), not here (S-M19a.2)".
  - **`registry.rs`** V-089's text: `∈ {mirror, changelog}; a sink whose capabilities lack
    changelog refuses the pipeline at start (S-M19a.2).`
  - **`enums.rs`** `WriteMode`'s doc: "`changelog` runs on a sink that declares it
    (`SinkCapabilities::write_modes`), checked at start."
  - **`field_docs.rs`** `pipelines.*.sink.write_mode`: "`mirror`: the tables mirror the source,
    rows upserted and deleted. `changelog`: every change appended, in source order, with its
    before-image; a sink that can't append refuses the pipeline at start."
  - Run `cargo xtask docs`: it rewrites the two reference pages.

- [ ] **Step 4: Run them, and see them pass.**
  - `cargo test -p data-avalanche-config`: all pass ("every config rule has a passing and a
    failing case" among them).
  - `cargo xtask docs --check`: clean.

- [ ] **Step 5: Commit.**

```bash
git add crates/data-avalanche-config docs/src/content/docs/reference
git commit -m "feat(config): write_mode changelog is valid; the sink's capabilities decide at start (V-089)"
```

### Task 5: The changelog path through the accumulator, the session and the writer (D-M19a.1, D-M19a.6, D-M19a.8)

**Files:**
- Modify: `crates/data-avalanche-pipeline/src/accumulator.rs`, `src/session.rs`, `src/session/snapshot.rs`, `src/writer.rs`, `src/worker.rs`, `src/test_support.rs`, `tests/collapse_properties.rs`
- Modify (call sites): `crates/data-avalanche-sink-delta/tests/sink/conformance.rs`, `tests/sink/types.rs`
- Modify: `doc/v1.3/README.md`

**Interfaces:**
- Consumes:
  - Task 1's `TableChanges`, `TableChangeLog::marker_only`, `LogTxn`, `Sink::append`;
  - Task 2's `MemorySink::log`, `mirror_only`;
  - Task 3's `TableLog`, `batch::truncate_event`;
  - Task 4's config.
- Produces:
  - `Accumulator::new(.., mode: WriteMode)`;
  - `Accumulator::truncate(&mut self, tables: &[TableRef], seq: SourceSeq, commit_ts_micros: i64, now: Instant)`;
  - `Flush { change_sets, logs: Vec<TableChangeLog>, checkpoint }` and
    `Flush::into_changes(self) -> (Vec<TableChanges>, SourcePosition)`;
  - `Job.changes: Vec<TableChanges>`;
  - `test_support::log_accumulator(names, from)` beside `accumulator`, both through a private
    `accumulator_in(mode, ..)`.

- [ ] **Step 1: The failing tests.**
  - **In `writer.rs`'s tests:**
    - `appended(&Rig, t) -> Vec<(String, i64)>` reads `(_op, id)` from `sink.log`;
    - `inserts(acc, xid, pos, ids)` applies inserts of `public.a` to an open transaction
      (`_seq` `pos - 100 + id`).

```rust
/// Q-SS-1: a change log replayed after a crash between the append and the checkpoint adds
/// nothing; one that reads further adds only the transactions the marker doesn't cover.
#[tokio::test]
async fn a_change_log_is_appended_exactly_once_across_a_replay() {
    let r = rig(&["a"]).await;
    let mut acc = log_accumulator(&["a"], 100);
    txn(&mut acc, 1, 200, &[("a", 1, "x"), ("a", 2, "x")]);
    txn(&mut acc, 2, 300, &[("a", 1, "y")]);
    let first = acc.flush();
    // The restart reads again from the checkpoint before the crash, and further.
    let mut again = log_accumulator(&["a"], 100);
    txn(&mut again, 1, 200, &[("a", 1, "x"), ("a", 2, "x")]);
    txn(&mut again, 2, 300, &[("a", 1, "y")]);
    txn(&mut again, 3, 400, &[("a", 3, "z")]);
    let replay = again.flush();
    assert!(first.change_sets.is_empty() && first.logs.len() == 1);
    r.run(vec![job(first), job(replay)], Arc::new(NoHooks)).await;
    assert_eq!(appended(&r, "a"),
               [("I".into(), 1), ("I".into(), 2), ("I".into(), 1), ("I".into(), 3)]);
    let marker = r.state("a").await.marker.unwrap();
    assert_eq!(marker.committed_position, lsn(400));
    assert_eq!(marker.txn_events, 0);
    assert_eq!(r.checkpoint().await, Some(Lsn(400)));
}

/// A split transaction's slice is appended once: the replay of the whole transaction after
/// a crash skips the events the slice appended (the marker's `txn_events`, probe K9).
#[tokio::test]
async fn a_split_transaction_is_appended_once_across_a_replay() {
    let r = rig(&["a"]).await;
    let mut acc = log_accumulator(&["a"], 100);
    txn(&mut acc, 1, 200, &[("a", 1, "x")]);
    acc.begin(2).unwrap();
    inserts(&mut acc, 2, 300, 10..=12);
    let slice = acc.split().unwrap();
    assert_eq!(slice.logs[0].txn_events(), 3);
    r.run(vec![job(slice)], Arc::new(NoHooks)).await;
    assert_eq!(r.state("a").await.marker.unwrap().txn_events, 3);
    // Crash: the restart reads transaction 2 again from the slice's checkpoint, whole.
    assert_eq!(r.checkpoint().await, Some(Lsn(200)));
    let mut again = log_accumulator(&["a"], 200);
    again.begin(2).unwrap();
    inserts(&mut again, 2, 300, 10..=14);
    again.commit(&TransactionBoundary { xid: 2, commit_pos: lsn(300), commit_ts_micros: 1 },
                 Instant::now()).unwrap();
    r.run(vec![job(again.flush())], Arc::new(NoHooks)).await;
    let ids: Vec<i64> = appended(&r, "a").into_iter().map(|(_, id)| id).collect();
    assert_eq!(ids, [1, 10, 11, 12, 13, 14]);
    let marker = r.state("a").await.marker.unwrap();
    assert_eq!((marker.committed_position, marker.txn_events), (lsn(300), 0));
}
```

  - **In `session.rs`'s tests**, `a_changelog_pipeline_appends_every_change_in_order`, run with
    `pipeline("", "write_mode: changelog, flush: { seconds: 3600 }", "")`:
    - two source transactions:
      - inserts 1 and 2, then an update of 1;
      - a delete of 2, a truncate of `a`, then an insert of 3;
    - wait until both are read, then end the session;
    - assert the `_op`s of `w.sink.log(&t("a"))` are `["I", "I", "U", "D", "T", "I"]`, and
      `w.sink.version(&t("a")) == Some(1)` ("one append, no barrier").
  - **In `worker.rs`'s tests:**

```rust
#[tokio::test]
async fn a_changelog_pipeline_is_refused_by_a_sink_that_doesnt_append() {
    let w = World::new(&["a"]);
    let (mut core, _control, _status) = w.core(&mode("mode: never"), &[]);
    core.settings.write_mode = WriteMode::Changelog;
    core.sink = Arc::new(w.sink.clone().mirror_only());
    match start(&mut core, None).await {
        Err(WorkerError::Refused(why)) => {
            assert!(why.contains("write mode Changelog"), "{why}");
        }
        other => panic!("{other:?}"),
    }
}
```

- [ ] **Step 2: Run them, and see them fail.**
  - `cargo test -p data-avalanche-pipeline --lib -- change_log changelog split_transaction_is_appended`
  - Expected: a compile failure (no `log_accumulator`, no `Flush::logs`).

- [ ] **Step 3: Implement.**
  - **`accumulator.rs`:**
    - `enum Buffer { Collapse(TableBuffer), Log(TableLog) }`, with `open_events`,
      `committed_events`, `open_bytes`, `committed_bytes`, `apply`, `discard_open`,
      `commit_txn(at, committed)` (`Collapse` ignores both) and
      `flush(..) -> TableChanges`;
    - `tables: BTreeMap<TableRef, Buffer>`, and `mode` picks the buffer in `add_table`;
    - in `truncate`, `FlushRequired` applies only to a `Collapse` with committed events; a `Log`
      takes `truncate(seq, commit_ts_micros)`;
    - `set_schema` dispatches, and `delete_extra` is the collapse's only;
    - `commit_open(at, committed)`: `commit` passes `true`, `split` passes `false`;
    - `take` folds the `TableChanges` into a `Flush`, sets into `change_sets` and logs into
      `logs`;
    - `Flush::into_changes` chains them in that order.
  - **`session.rs`:**
    - `flush` and `split` call `submit(changes, checkpoint)` from `into_changes()`;
    - `submit` takes `Vec<TableChanges>`, and its rows are `TableChanges::rows`;
    - the `Truncate` arm passes its `seq` and `self.open_since.unwrap_or_default()`;
    - `Accumulator::new` gets `s.write_mode`.
  - **`session/snapshot.rs`:** a chunk marks each of its changes with `set_snapshot()`, and its
    `change_seq` is `crate::batch::first_seq(&at)`.
  - **`writer.rs`:**
    - `Job.changes`; the span's `change_sets` count and `rows` come from it;
    - `commit` and `attempts` take `TableChanges`;
    - the marker's `txn_events` is `log.txn_events()` for a log and 0 for a set;
    - the attempt calls `sink.commit` or `sink.append`;
    - `table` and `snapshot` are read before the loop;
    - `rows_of` goes.
  - **`worker.rs` `commit_empty`:**
    - in `WriteMode::Changelog`, build `TableChangeLog::marker_only(table, columns, identifier,
      at, kind == Empty::Reposition)`;
    - for a truncate, add `events = [batch::truncate_event(&log.schema, &lineage, at,
      Timestamp::now().as_microsecond())]`, `txns = [LogTxn { commit: Some(at), first_event: 0,
      events: 1 }]` and `snapshot = true`;
    - `sink_retry` calls `append` or `commit` by variant.
  - **Call sites:**
    - `Accumulator::new(.., WriteMode::Mirror)` in `test_support`, `accumulator.rs`'s tests,
      `collapse_properties.rs`, and sink-delta's `conformance.rs` and `types.rs`;
    - the tests' `truncate(&[..], t0)` becomes `truncate(&[..], SourceSeq::Pg(Lsn(0)), 0, t0)`;
    - the writer's tests build `Job { changes, .. }`, and the one literal `Flush` gains
      `logs: vec![]`.
  - **`doc/v1.3/README.md`:** M19a's row reads "Built; the whole-branch review next".

- [ ] **Step 4: Run them, and see them pass.**
  - `cargo test -p data-avalanche-pipeline`: all pass, the lib 313 among them.
  - `cargo test --workspace`: all pass.
  - Both clippy gates: clean.

- [ ] **Step 5: Commit.**

```bash
git add crates doc/v1.3/README.md
git commit -m "feat(pipeline): changelog pipelines append every change exactly once (DA-SINK-15, DA-SINK-16)"
```

## After the last task

The whole-branch review, then the PR. After the merge:
- the tracker's DA-SINK-16 becomes ✅ (the guard, the contract and the reference realization);
- DA-SINK-15 becomes ✅, or 🔄 until PK-less tables if Q-M19a-1 defers them;
- a dated tracker section records both;
- `doc/v1.3/README.md`'s row reads "Merged";
- the roadmap's §3 interfaces gain `Sink::append`, `TableChangeLog` and `CommitMarker::txn_events`.

## Spec patches (drafts, for approval; not applied)

### S-M19a.1 — `Data-Flow.md`

1. **Phase 3, after "Collapse is format-independent: every sink receives an already-collapsed
   change set."** That sentence becomes "…every **mirror** sink receives an already-collapsed
   change set." Then add:

   > **Changelog (`write_mode: changelog`).** The accumulator keeps every event of a table, in
   > source order, uncollapsed, and hands the sink a `TableChangeLog`:
   >
   > ```
   > TableChangeLog {
   >     table, schema, identifier,      // as TableChangeSet's
   >     events:     Vec<RecordBatch>,   // every change, in source order: the source columns
   >                                     // (nullable), the lineage columns, `__data_avalanche_before`
   >                                     // (the before-image the source sent, a struct; NULL if none),
   >                                     // unchanged masks
   >     txns:       Vec<LogTxn>,        // per transaction: commit position (None: a slice's open
   >                                     // transaction), index of its first event here, events
   >     position:   PositionRange,
   >     split:      Option<SplitInfo>,
   >     snapshot:   bool,
   >     reposition: bool,
   > }
   > ```
   >
   > An event's values are the after-image (`I`, `U`, `r`), the before-image (`D`), or NULL (`T`,
   > a truncate). An unchanged (TOAST) value takes the before-image's where the source sent it,
   > else it stays masked. A TRUNCATE is an event in order, not a barrier.

2. **Phase 3, "Oversized transactions"**, at the end of the paragraph's first half (after "no
   loss, no duplicate"):

   > In changelog mode a re-written slice would duplicate its events, so the sink's marker also
   > records how many of the open transaction's row events (changes and truncates, never protocol
   > messages) the table holds (`txn_events`). The replay of that transaction skips that many: a
   > transaction's row events replay in the same order (probe K9).

3. **Phase 4, the first sentence:** "it hands each table's `TableChangeSet` (mirror) or
   `TableChangeLog` (changelog) to the pipeline's sink".

4. **The sink contract, item 2** becomes:

   > 2. **Be idempotent under replay.** Mirror (`commit`): applying the same change set twice
   >    yields the same table content (PK-upsert semantics); the position guard is an
   >    optimization. Changelog (`append`): an append isn't idempotent, so the per-transaction
   >    guard below is the correctness basis, and the events and the marker land in one atomic
   >    commit.

5. **The sink contract, item 3:** `CommitMarker { owner_epoch, committed_position, pipeline_id,
   txn_events }`.

6. **After the "Position guard" paragraph:** its heading becomes "Position guard (mirror: an
   optimization, not correctness)". Then add:

   > **Changelog guard (correctness, Q-SS-1).** `append` guards per transaction, after the fence:
   > a transaction whose commit position the stored marker covers is dropped; a slice's open
   > transaction is dropped once the stored position is strictly past its start; and when the
   > stored marker pins a transaction (`txn_events > 0`) and the log reads from at or before its
   > position, the first transaction it doesn't cover is that one, and its first `txn_events`
   > events are dropped. Snapshot logs and repositions are never guarded. A log with nothing left
   > is `SkippedCovered`. The stored marker becomes the union of the prior one and the log's end
   > (a reposition: its own), with the log's `txn_events` when that union is the log's end. A sink
   > that doesn't declare `changelog` refuses the pipeline at start (Phase 0).

7. **Data Lineage, the `_op` row:**

   > `I` insert, `U` update, `r` snapshot; in `changelog` mode also `D` delete (its values the
   > before-image) and `T` truncate (no values). In mirror mode a delete removes the row.

### S-M19a.2 — `Configuration_Specification.md`

1. **§9.4's YAML comment:** `write_mode: mirror          # mirror | changelog (if the sink
   declares it, V-089)`.
2. **§9.4's `write_mode` row, Notes:**

   > `mirror` = the target mirrors the source (upserts + deletes). `changelog` = every change
   > appended in source order with its before-image (`_op` I/U/D/r/T; Data-Flow Phase 3). A sink
   > that does not declare the mode refuses the pipeline at start (§11.2). Tables need an
   > identifier, as in mirror.

3. **V-089 (§14):** `∈ {mirror, changelog}. A sink that doesn't declare the mode refuses the
   pipeline at start (§11.2).`
4. **§16's opening sentence:** drop "`sink.write_mode: changelog` V-089," from the list of
   values rejected in v1.
5. **Changelog item 19 (2026-09-26)** stays as history. A new dated item:

   > `sink.write_mode: changelog` is valid; the sink's capabilities decide at start (S-M19a.2,
   > Q-SS-1).

## Deviations during execution

- **Approval (Oleksii, 2026-12-14):** the plan, S-M19a.1 and S-M19a.2 (applied in `b1f330b`), and
  Q-M19a-1 (keyless tables deferred).
- **Execution (2026-12-14/15):** Tasks 1–5 complete (`aeef05a`..`ff68021`), each reviewed. Two
  rulings moved code between tasks: `truncate_event` and the `first_seq` move went from Task 3 to
  Task 5 (their first caller), and Task 3's review had the lineage and mask columns built once
  (`push_lineage`, `push_masks`, `079fe62`).
- **The final whole-branch review (2026-12-15): not ready.** Two Critical defects, reproduced by
  four probe tests (re-run by the controller):
  - **C1:** a pin left by a split whose transaction wrote nothing more to the table trimmed a later
    transaction in the flush carrying the commit: that flush still starts at `txn_start`, so
    `covers(start)` held. D-M19a.3's premise "the next log starts after the pinned transaction"
    was false.
  - **C2:** a slice was dropped although its transaction never landed: `txn_start` and the stored
    position are frontiers a keep-alive can move, and a replay from an earlier checkpoint sees
    other keep-alives. Events were lost.
  - Also: `Sink::append`'s doc understated the marker rule (I1); a job's truncate built its event
    from the sink-reported schema with an `expect` (I2); the guard's tests missed C1/C2 (I3).
  - The mirror's slice skip (Data-Flow, the position guard) has the same C2 flaw in released 1.2.0
    code; its fix is a separate 1.2.1 release (Oleksii, 2026-12-15), not this milestone.
- **S-M19a.3 approved and applied (Oleksii, 2026-12-15, `8e488a1`):** a transaction's identity and
  when it has landed; the changelog guard by identity; `CommitMarker.pin { txn, events }` replaces
  `txn_events`. D-M19a.3–5, the Global Constraints and Review Focus 3 above are updated to it; the
  fix wave rebuilds Tasks 1, 2, 3 and 5's code to match.
