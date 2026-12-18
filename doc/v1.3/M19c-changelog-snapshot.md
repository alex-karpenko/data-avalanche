---
updated: 2026-12-17
domain: Data Flow
tags: [v1.3, implementation-plan, m19c, changelog, snapshot, exactly-once, ordering, seq, debezium]
resolves: [DA-SINK-23, DA-FLOW-10, DA-FLOW-9]
---

# M19c — Snapshot Events in the Changelog: Once, and in Order — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** close the two gaps that block 1.3.0 (Oleksii, 2026-12-16), and DA-FLOW-9 with them
(Oleksii, 2026-12-17):
- **DA-SINK-23:** a snapshot chunk's `r` rows, and a truncating job's `T`, land in a changelog
  table **once**, across a crash and across a retried append.
- **DA-FLOW-10:** `r` rows and a job's `T` stand where they happen in the source order, after
  every change the pipeline applied before them and before every later one, instead of at the
  dialect's lowest `_seq`.
- **DA-FLOW-9:** on MySQL and MariaDB, `_seq` orders the rows of one binlog rows event too.

**Architecture:**
- **The snapshot step (DA-SINK-23).** A snapshot log carries a `SnapshotStep`, which the marker
  stores in the same commit as the events, as it stores the pin: a job's `T` records its job id; a
  chunk records its **run** (one table's snapshot, a new id when it starts over), the rows the run
  had read before it, and the cursor after it.
  - **The guard.** `TableChangeLog::after` drops a snapshot log whose step the stored step covers:
    the same job's `T`, or a chunk of the same run that doesn't start past the stored one's start.
    That makes a retried append (the commit landed, the reply was lost) a `SkippedCovered`.
  - **The roll-forward.** A crash between a chunk's append and the save of its progress leaves the
    snapshot document behind the table. At the next session's load the pipeline reads the table's
    marker: when it holds a chunk of the same run that starts where the document stands, the
    document takes the cursor after it. The chunk isn't read again. Skipping a re-read chunk
    instead would lose rows: a delete in between makes the re-read end later (verified: the test
    then loses row 4).
  - **Carried on.** An append without a step of its own carries the stored one, so a commit after
    a snapshot append can't disarm the guard.
- **The frontier's place (DA-FLOW-10).** `batch::made_order(frontier, known)` places an event
  the pipeline makes: `r` rows at the frontier they are emitted at, a job's `T` at the checkpoint
  its start commits it at.
  - **PostgreSQL:** `_lsn` and `_seq` are both the LSN just before the frontier. A transaction
    delivered before it has its commit LSN below it; one delivered after has its commit LSN at the
    frontier or past it (adjacent commit records, probe K11). Its changes' own LSNs can be lower
    (it was open across the frontier), so **`_lsn`, then `_seq`** orders PostgreSQL events, as
    Debezium orders by commit LSN, then change LSN (Oleksii, 2026-12-17: the two-column order).
  - **MySQL and MariaDB:** the binlog is in commit order, so `_seq` alone orders events. The
    frontier's `_seq` is the last commit's: the source now reports each commit's place
    (`TransactionBoundary::commit_seq`, the commit event's end), and a changelog pipeline records
    it with the checkpoint (`PositionDoc::seq`) for the next start's `T`. File/position mode
    derives it from the position when nothing was reported.
  - At an equal place, a job's `T` comes before its `r` rows: `_op` `T` sorts before `r`.
- **The change index (DA-FLOW-9).** `SourceSeq::Binlog` gains `index`: the change's index among
  the changes that share an offset (a rows event's rows, a compressed payload's events), from 0.
  `_seq` becomes `<file index, 10>:<offset, 20>:<index, 10>`; it is never equal for two changes.

**Tech Stack:** Rust 1.100.1 (edition 2024); the workspace's crates (uuid v7, serde_json, arrow
59, deltalake-core 1.1.5). Nothing is added to the workspace.

**Spec:**
- **`Data-Flow.md`**: Phase 1 (emit, the cursor), Phase 2b (`_seq`), Phase 3 (`TableChangeLog`),
  Phase 4 (the marker, the changelog guard, the Delta changelog realization), On-Demand Snapshot
  (the truncate), Mid-Snapshot Crash, Data Lineage. Spec patch **S-M19c.1** (drafted at the end,
  for approval) states the step, the guard, the roll-forward, the frontier's place and the order.
- **Already in the spec:** the changelog guard and the pin (S-M19a.3), the Delta changelog
  realization (S-M19b.1), `_seq`'s fixed-width text (Q-M3-2).
- **Tracker:** `doc/analysis/CDC_Design_Gap_Analysis_v1.md` §91.1 (DA-SINK-23, DA-FLOW-9,
  DA-FLOW-10).
- **Earlier plans:** `doc/v1.3/M19a-changelog-core.md` (D-M19a.3, D-M19a.6),
  `doc/v1.3/M19b-delta-changelog.md` (D-M19b.3, D-M19b.8; Q-M19b-4).

## Global Constraints

- **Names, exact:**
  - `SnapshotStep::{Truncate { job: String }, Chunk { run: String, rows_before: u64, cursor:
    String }}` in core, re-exported; `SnapshotStep::covers(&self, step: &SnapshotStep) -> bool`.
  - `CommitMarker::snapshot: Option<SnapshotStep>`; `TableChangeLog::step: Option<SnapshotStep>`.
  - `SNAPSHOT_KEY = "data-avalanche.snapshot"`: `{"job": "<id>"}` or `{"run": "<id>",
    "rows_before": <u64>, "cursor": "<text>"}`, written only with a position.
  - `SourceSeq::Binlog { file_index: u64, end_log_pos: u64, index: u32 }`; its lineage text
    `{file_index:010}:{end_log_pos:020}:{index:010}`, its display `000003:154` at index 0 and
    `000003:154#2` past it. `SourceSeq::parse_lineage(&str) -> Result<SourceSeq, SeqParseError>`.
  - `TransactionBoundary::commit_seq: Option<SourceSeq>`.
  - `PositionDoc::seq: Option<String>` and `TableSnapshotDoc::run: Option<String>`, both
    `#[serde(default, skip_serializing_if = "Option::is_none")]`.
- **Written only by a changelog pipeline:** `PositionDoc::seq`, `TableSnapshotDoc::run`, a log's
  step. A 1.2 node refuses unknown fields (`deny_unknown_fields`), and a mirror pipeline may move
  to one during a rolling upgrade; a changelog pipeline can't run on 1.2 at all.
- **The refusal texts, exact:**
  - `append`, a marker that doesn't match the log: `the marker's snapshot step {m:?} isn't the
    log's {l:?}` (Permanent, as the pin's);
  - `validate`: `a snapshot log carries its step, and only a snapshot log`;
  - the roll-forward, a cursor that doesn't parse: `table {t}: the cursor the sink table holds for
    its snapshot doesn't parse: {e}` (a protocol error);
  - the emit, a chunk with rows and no cursor after it: `table {t}: a snapshot chunk with rows has
    no cursor after it` (a protocol error).
- **Mirror doesn't change its writes.** No step, no seq, no run; its MERGE ignores both. Its
  snapshot rows' `_lsn` and `_seq` move to the frontier's place too (the same events feed both
  modes), and MySQL's `_seq` gains its third part: the release notes say so.
- Workspace lints as ever (`unsafe_code = "forbid"`, `thiserror`, every public type re-exported at
  its crate root). The quality gates run before every commit. One commit per task.

## Review Focus

1. **A crash between a chunk's append and the save of its progress, with the source changed
   before the restart.** The table must hold each row once, and no row may go missing (the reason
   for the roll-forward over a skip). Pinned by Task 4's
   `a_chunk_appended_before_a_crash_lands_once` (a delete in between) and Task 5's E2E.
2. **A truncating job's start repeated after a crash.** The `T` must land once, also when a later
   job asks for the same table. Pinned by Task 4's
   `a_jobs_truncate_repeated_by_a_restart_lands_once` and `a_table_two_jobs_truncate_is_the_lower_ids`.
3. **A snapshot that starts over** (a cursor that no longer fits the key). Its new chunks must
   not be taken for the old run's: it gets a new run, saved before any chunk is read. Pinned by
   Task 4's `a_restarted_snapshot_takes_a_new_run`.
4. **PostgreSQL adjacent commits.** The next transaction's commit LSN can equal the frontier, so
   an `r` row or a `T` placed at the frontier would tie with it; the place is the LSN before it.
   Pinned by Task 2's `made_events_stand_after_the_frontiers_changes` and
   `the_frontier_seq_follows_the_commits_that_report_one`.
5. **MySQL in GTID mode after a restart.** A job's `T` at the start, before the stream reports a
   commit, must take the checkpoint's recorded `_seq`, not the lowest. Pinned by Task 2's
   `a_position_document_keeps_the_checkpoints_seq` and `a_jobs_truncate_stands_at_its_checkpoint`.

## Decisions and rulings

- **D-M19c.1 — The step rides the marker** (DA-SINK-23). `CommitMarker::snapshot` is written
  with every changelog append: the log's own step, else the stored one carried on. The writer and
  `commit_empty` take it from the log (`log.step`), as the pin. `table_state` returns it.
- **D-M19c.2 — What covers what.** `Truncate { job: a }` covers `Truncate { job: b }` when
  `a == b`; `Chunk { run: a, rows_before: m, .. }` covers `Chunk { run: b, rows_before: n, .. }`
  when `a == b && m >= n`; nothing else covers. `rows_before` comes from the snapshot document
  (`cursor.rows_done`, 0 before the first chunk), so a re-read of the same chunk has the same
  value even when it reads a different number of rows.
- **D-M19c.3 — The roll-forward is the crash path; the guard is the retry path.** At
  `Snapshots::load`, for an `in_progress` document of a changelog pipeline with a run, the table's
  marker step `Chunk { run, rows_before, cursor }` with the same run and `rows_before ==` the
  document's `rows_done` moves the document to `cursor` (parsed as `SnapshotCursor`). The
  document's other conditions follow as before (a cursor that doesn't fit starts over).
  Only the chunk's own commit can be the table's last own commit at a crash: the chunk is its own
  flush, and the writer saves its progress before the next job (verified in `writer.rs`).
- **D-M19c.4 — The run.** `TableSnapshotDoc::run`: a UUID v7 (`simple()`), new for every
  snapshot from its first row (`worker::new_run`, at the start's request), and new when the
  snapshot starts over. A document without one (written before this) gets one at the load. Either
  is saved before any chunk is read: a run the state doesn't hold yet would be read again under
  another.
- **D-M19c.5 — A job's `T` is keyed by its job.** `Jobs::truncating() -> BTreeMap<TableRef,
  String>`: each table with the truncating job that empties it, the lowest id when two ask (ids
  are UUID v7, so a job asked later never takes a table over). `Empty::Truncate { job:
  Option<String> }`; a changelog's `T` step is `Truncate { job }` (`""` when none).
- **D-M19c.6 — The frontier's place** (DA-FLOW-10). `batch::made_order(frontier: &SourcePosition,
  known: Option<SourceSeq>) -> (SourcePosition, SourceSeq)`: the `_lsn` position and the `_seq` of
  an event the pipeline makes.
  - PostgreSQL: `(Pg(F-1), Pg(F-1))` (`saturating_sub`), whatever `known` says.
  - `BinlogFile(file, pos)`: `(frontier, known.unwrap_or(Binlog { file_index, end_log_pos: pos,
    index: 0 }))`.
  - GTID positions: `(frontier, known.unwrap_or(Binlog { 0, 0, 0 }))`. Unknown only before the
    pipeline's first reported commit, when the table holds no stream event yet.
  It replaces `batch::first_seq`. The emit's `r` events take `source_pos` and `change_seq` from
  it; `truncate_event(upsert, lineage, at, known, ts)` too.
- **D-M19c.7 — The frontier's `_seq` is tracked and recorded.** The accumulator keeps
  `frontier_seq: Option<SourceSeq>`: set from each boundary's `commit_seq`, left by keep-alives,
  seeded by `resume_seq` from the checkpoint. A changelog session's jobs carry it (`Job::seq`), and
  the writer records it in `PositionDoc::seq` as its lineage text; `Store::load` parses it back (a
  text that doesn't parse counts as none). A fresh or moved start records none: another server's
  offsets aren't this one's.
- **D-M19c.8 — The change index** (DA-FLOW-9, Q-M19b-4). The MySQL stream keeps `last_seq`:
  `seq(end)` gives index 0 at a new offset and one past the last one's at the same offset;
  `next_seq(end)` takes it. Each row of a rows event takes its own; a statement (a `TRUNCATE`, a
  schema signal) takes one; the commit takes one too (`commit_seq`), past every change of the
  transaction, also inside a compressed payload, where all its events share the payload's offset.
  PostgreSQL's boundary reports `commit_seq: None`: its frontier says it.
- **D-M19c.9 — The order the docs promise.** MySQL and MariaDB: `_seq`. PostgreSQL: `_lsn`, then
  `_seq`, compared as LSNs; `_seq` alone still orders each key's stream events. At an equal place,
  `T` before `r`. The read helper `DeltaSink::events` keeps sorting by `_seq` (D-M19b.7): the tests
  open no transaction across a chunk's read.

### Questions for Oleksii

Decided before the plan (2026-12-17): **the two-column order** on PostgreSQL (over a
commit-ordered `_seq` or a caveat), and **DA-FLOW-9 folded in**.

Q-M19c-1 and Q-M19c-2 decided as recommended, and S-M19c.1 approved (Oleksii, 2026-12-17).

- **Q-M19c-1 — Mirror tables' `_seq` changes form.** From 1.3.0 a MySQL row's `_seq` is
  `…:<offset>:<index>` in mirror tables too, and every `r` row's `_lsn`/`_seq` is its frontier's
  instead of the lowest. Old and new texts still sort together (a longer text with the same prefix
  sorts after). Recommendation: accept, and say so in the release notes; keeping mirror on the old
  form would split the source code paths for no reader's gain.
- **Q-M19c-2 — The cursor the step carries.** The chunk's step holds the cursor after it as the
  state's JSON (`SnapshotCursor`), opaque to the sink, so the roll-forward is exact. It puts the
  chunk's last key in the table's `commitInfo` (its log is readable by whoever reads the table).
  Recommendation: accept; the rows themselves are in the table.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-core/src/event.rs`, `lib.rs` | 1 | `SourceSeq::Binlog::index`, `parse_lineage`, `SeqParseError`; `TransactionBoundary::commit_seq` |
| `crates/data-avalanche-source-mysql/src/stream.rs` | 1 | `last_seq`, `seq`/`next_seq`, a seq per row, `commit_seq` |
| `crates/data-avalanche-source-pg/src/stream.rs`, every `TransactionBoundary` literal | 1 | `commit_seq: None` |
| `crates/data-avalanche/tests/e2e/changelog.rs` | 1, 5 | the insert order on every source; the chunk crash |
| `crates/data-avalanche-pipeline/src/batch.rs` | 2 | `made_order` (replaces `first_seq`); `truncate_event(.., known, ..)` |
| `crates/data-avalanche-pipeline/src/accumulator.rs` | 2 | `frontier_seq`, `resume_seq`, `made_order` |
| `crates/data-avalanche-pipeline/src/checkpoint.rs`, `writer.rs`, `session.rs` | 2 | `Stored::seq`, `Store::doc(.., seq)`, `Job::seq` |
| `crates/data-avalanche-state/src/pipeline.rs` | 2 | `PositionDoc::seq` |
| `crates/data-avalanche-pipeline/src/session/snapshot.rs`, `worker.rs` | 2, 4 | the `r` events' place; the `T`'s; the step; the roll-forward; the run |
| `crates/data-avalanche-core/src/sink.rs`, `change_log.rs` | 3 | `SnapshotStep`, `CommitMarker::snapshot`, `TableChangeLog::step`, the guard |
| `crates/data-avalanche-sink-delta/src/marker.rs`, `sink.rs`, `test_support.rs` | 3 | `SNAPSHOT_KEY`, `Stored::snapshot`, the append's step |
| `crates/data-avalanche-testkit/src/memory_sink.rs` | 3 | the step as the Delta sink keeps it |
| `crates/data-avalanche-state/src/snapshot.rs`; `pipeline/src/jobs.rs` | 4 | `TableSnapshotDoc::run`; `truncating()` per job |
| `docs/src/content/docs/configuration/sink.md`, `architecture/delivery.md`, `runbooks/upgrade.md` | 5 | the order, the once-only snapshot, the `_seq` change |
| `doc/specs/Data-Flow.md` | — | S-M19c.1, on approval |

## Verification (where the code came from)

Every task's code was written and run in a scratch worktree of `origin/main` (`5100272`) before
this plan was presented (`scratchpad/m19c-verified.patch`):
- `cargo test` of core (176), pipeline (336), sink-delta lib (93), testkit (29), and the source,
  state and cluster crates: all pass.
- Task 4's crash test was run with the roll-forward switched off: it fails exactly as D-M19c.3
  says, the re-read chunk skipped and row 4 lost (`[r1, r2, r3, D2, r5, r6]`).
- The quality gates on the whole worktree, all green: `cargo fmt --all --check`, both clippy runs,
  `cargo test --workspace` (2,004 passed, 0 failed), `cargo xtask docs --check`. The E2E runs
  (Task 5's test and the insert order on MySQL and MariaDB) are part of Task 5: not run for the
  plan.

## Tasks

### Task 1: `_seq` orders every change; the commit reports its place (DA-FLOW-9)

**Files:**
- Modify: `crates/data-avalanche-core/src/event.rs`, `crates/data-avalanche-core/src/lib.rs`
- Modify: `crates/data-avalanche-source-mysql/src/stream.rs`
- Modify: every `TransactionBoundary { .. }` literal (`commit_seq: None`): the PostgreSQL
  stream, the fake source, the test helpers of core, pipeline and sink-delta
- Modify: `crates/data-avalanche/tests/e2e/changelog.rs`

**Interfaces:**
- Produces: `SourceSeq::Binlog { file_index, end_log_pos, index: u32 }`,
  `SourceSeq::parse_lineage(&str) -> Result<SourceSeq, SeqParseError>`, `SeqParseError(String)`
  (`"{0:?} isn't a _seq"`), `TransactionBoundary::commit_seq: Option<SourceSeq>`.

- [ ] **Step 1: Write the failing tests** (`event.rs`): extend
  `lineage_text_sorts_like_the_source_order` with indexes 0, 1, 10 at one offset (each pair sorts
  as text and as `SourceSeq`), and assert `0000000010:00000000000000000004:0000000000` and
  `000010:4#10`; add:

```rust
#[test]
fn lineage_text_parses_back() {
    let seqs = [
        SourceSeq::Pg(Lsn(0x1_0000_00AB)),
        SourceSeq::Binlog { file_index: 12, end_log_pos: 4567, index: 3 },
    ];
    for s in seqs {
        assert_eq!(SourceSeq::parse_lineage(&s.lineage_text()), Ok(s));
    }
    for bad in ["", "0/1", "0000000010:00000000000000000004", "x0000000/00000001"] {
        assert!(SourceSeq::parse_lineage(bad).is_err(), "{bad:?}");
    }
}
```

  In `tests/e2e/changelog.rs` drop the PostgreSQL-only condition on the insert order: `inserted ==
  1..=101` on every source (the 100 inserts are one statement's rows).
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-core lineage_text`.
  Expected: compile errors (`index`, `parse_lineage`).
- [ ] **Step 3: Implement.**
  - `event.rs`: the field, `Ord` on `(file_index, end_log_pos, index)`, the text and display above,
    `binlog(file, pos)` with index 0, `parse_lineage` (PostgreSQL `8/8` hex digits split on `/`;
    binlog three decimal parts of 10, 20 and 10 digits; anything else is `SeqParseError`),
    `commit_seq` on the boundary with its doc (MySQL and MariaDB the commit event's end, index 0
    or past a change at the same offset; `None` from PostgreSQL).
  - `stream.rs` (D-M19c.8): `last_seq: Option<SourceSeq>` on the stream; `seq(&self, end)` and
    `next_seq(&mut self, end)`; the rows loop takes `next_seq(end)` per row (the halts before the
    loop keep `seq(end)`); a statement takes `next_seq`; `commit(end)` takes `next_seq(end)` first
    and reports it as `commit_seq: Some(..)`. `binlog_seq` builds index 0.
  - Every other boundary literal: `commit_seq: None`.
- [ ] **Step 4: Run the tests**: `cargo test -p data-avalanche-core -p
  data-avalanche-source-mysql -p data-avalanche-pipeline`. Expected: pass.
- [ ] **Step 5: Commit**: `feat(core): _seq orders every MySQL change, and a commit reports its
  place (DA-FLOW-9)`.

### Task 2: Snapshot rows and a job's `T` stand at the frontier (DA-FLOW-10)

**Files:**
- Modify: `crates/data-avalanche-pipeline/src/batch.rs`, `accumulator.rs`, `checkpoint.rs`,
  `writer.rs`, `session.rs`, `session/snapshot.rs`, `worker.rs`
- Modify: `crates/data-avalanche-state/src/pipeline.rs`

**Interfaces:**
- Consumes: Task 1's `commit_seq`, `parse_lineage`.
- Produces: `batch::made_order(&SourcePosition, Option<SourceSeq>) -> (SourcePosition,
  SourceSeq)`; `Accumulator::{resume_seq(Option<SourceSeq>), frontier_seq() ->
  Option<SourceSeq>, made_order() -> (SourcePosition, SourceSeq)}`; `PositionDoc::seq`;
  `checkpoint::Stored::seq`; `Store::doc(&Checkpoint, Option<SourceSeq>)`; `Job::seq`;
  `truncate_event(upsert, lineage, at, known: Option<SourceSeq>, ts)`; `commit_empty(.., at,
  at_seq: Option<SourceSeq>, kind)`.

- [ ] **Step 1: Write the failing tests.**
  - `batch.rs`, `made_events_stand_after_the_frontiers_changes`: `Pg(0x500)` with any `known` →
    `(Pg(0x4FF), Pg(0x4FF))`; `binlog:mysql-bin.000003:900` with `known = Binlog{3, 880, 2}` →
    that, without → `Binlog{3, 900, 0}`; a GTID position with `known` → it, without →
    `0000000000:00000000000000000000:0000000000`.
  - `batch.rs`, `a_jobs_truncate_stands_at_its_checkpoint`: `truncate_event` at a GTID position
    with `known = Binlog{3, 880, 0}` → `_lsn` the position's `untagged()`, `_seq`
    `known.lineage_text()`.
  - `accumulator.rs`:

```rust
#[test]
fn the_frontier_seq_follows_the_commits_that_report_one() {
    let mut a = acc(only_time(60));
    let first = Some(SourceSeq::Pg(Lsn(50)));
    a.resume_seq(first);
    assert_eq!(a.frontier_seq(), first);
    let seq = SourceSeq::Pg(Lsn(150));
    a.begin(1, lsn(140)).unwrap();
    a.apply(&insert("a", 1, 120, 1), Instant::now()).unwrap();
    let reported = TransactionBoundary { commit_seq: Some(seq), ..boundary(1, 160) };
    a.commit(&reported, Instant::now()).unwrap();
    assert_eq!(a.frontier_seq(), Some(seq));
    a.keepalive(&lsn(200), Instant::now()).unwrap();
    a.begin(2, lsn(210)).unwrap();
    a.commit(&boundary(2, 220), Instant::now()).unwrap();
    assert_eq!(a.frontier_seq(), Some(seq), "kept");
    assert_eq!(a.made_order(), (lsn(219), SourceSeq::Pg(Lsn(219))));
}
```

  - `checkpoint.rs`, `a_position_document_keeps_the_checkpoints_seq`: `Store::Position.doc(&at,
    Some(Binlog{3, 880, 0}))` at a GTID checkpoint saves `seq ==
    "0000000003:00000000000000000880:0000000000"`, `load` gives it back; a document whose `seq` is
    `"nope"` loads `seq: None`.
  - `worker.rs`, `a_changelog_truncate_appends_one_event_and_a_reposition_only_the_marker`: the
    `T`'s `(_op, _lsn, _seq)` is `("T", "0/4FF", "00000000/000004FF")` at `0/500`.
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-pipeline`. Expected:
  compile errors, then the `T` at `0/500` and `00000000/00000000`.
- [ ] **Step 3: Implement** D-M19c.6 and D-M19c.7:
  - `made_order` replaces `first_seq`; the emit takes `let (made_at, made_seq) =
    self.acc.made_order()` for its events' `source_pos` and `change_seq` (the log's transaction
    and range stay at the frontier).
  - The accumulator's field, set in `commit` when the boundary has one.
  - `PositionDoc::seq`; `Stored::seq` (parsed, else none); `Store::doc` writes it; the writer's
    `save_checkpoint(&checkpoint, job.seq)`; the session's `submit` sets `Job::seq` to
    `acc.frontier_seq()` in changelog mode only, and `Session::open` calls `acc.resume_seq(seq)`.
  - `start`: `at_seq` is the stored seq on a `Plan::Resume` that didn't move, else none; the
    truncate loop passes it to `commit_empty`, which passes it to `truncate_event`. The start's own
    checkpoint document records no seq.
- [ ] **Step 4: Run the tests**: `cargo test -p data-avalanche-pipeline -p data-avalanche-state`.
  Expected: pass.
- [ ] **Step 5: Commit**: `feat(pipeline): snapshot rows and a job's T stand at the frontier
  (DA-FLOW-10)`.

### Task 3: The snapshot step in core and the Delta sink (DA-SINK-23)

**Files:**
- Modify: `crates/data-avalanche-core/src/sink.rs`, `change_log.rs`, `lib.rs`
- Modify: `crates/data-avalanche-sink-delta/src/marker.rs`, `sink.rs`, `table.rs`, `write.rs`,
  `test_support.rs`
- Modify: `crates/data-avalanche-testkit/src/memory_sink.rs`
- Modify: every `CommitMarker { .. }` and `TableChangeLog { .. }` literal (`snapshot: None`,
  `step: None`); `TableChanges::set_snapshot(step: Option<SnapshotStep>)`'s callers

**Interfaces:**
- Produces: `SnapshotStep` and `covers` (D-M19c.2); `CommitMarker::snapshot`;
  `TableChangeLog::step`; `TableChanges::set_snapshot(Option<SnapshotStep>)`;
  `commit_metadata(pipeline, epoch, position, pin, snapshot: Option<&SnapshotStep>)`;
  `marker::Stored::snapshot`; `SNAPSHOT_KEY`.

- [ ] **Step 1: Write the failing tests.**
  - `change_log.rs`, replacing `a_snapshot_log_is_never_guarded`:

```rust
/// DA-SINK-23: a snapshot log isn't guarded by position (the marker's 90 covers its range),
/// but by its step: the stored step drops it when it covers it, and only then.
#[test]
fn a_snapshot_log_is_guarded_by_its_step() {
    let held = |step: Option<SnapshotStep>| CommitMarker { snapshot: step, ..marker(90, None) };
    let l = snapshot_log(chunk("r1", 3));
    assert_eq!(ids(&l.clone().after(&held(None)).unwrap()), [1, 2]);
    for (stored, kept) in [
        (chunk("r1", 3), false),
        (chunk("r1", 6), false),
        (chunk("r1", 0), true),
        (chunk("r2", 3), true),
        (SnapshotStep::Truncate { job: "r1".into() }, true),
    ] {
        let after = l.clone().after(&held(Some(stored.clone()))).unwrap();
        assert_eq!(!after.events.is_empty(), kept, "{stored:?}");
        assert_eq!(after.txns.is_empty(), !kept, "{stored:?}");
    }
    let t = snapshot_log(SnapshotStep::Truncate { job: "j".into() });
    let same = held(Some(SnapshotStep::Truncate { job: "j".into() }));
    assert!(t.clone().after(&same).unwrap().events.is_empty());
    let other = held(Some(SnapshotStep::Truncate { job: "k".into() }));
    assert_eq!(ids(&t.after(&other).unwrap()), [1, 2]);
}
```

  (`chunk(run, rows_before)` builds a `Chunk` with cursor `"after {rows_before}"`;
  `snapshot_log(step)` is `log(10, 20, [1, 2], [txn(20, 0, 2)])` with `snapshot` and the step.)
  - `change_log.rs`, `a_snapshot_log_carries_its_step_and_only_it`: a snapshot log without a step
    and a stream log with one both fail `validate` with "carries its step".
  - `marker.rs`, `a_snapshot_step_reads_back`: both kinds round-trip through `commit_metadata` and
    `own_marker`; without a position no `SNAPSHOT_KEY`; `{}`, `{"run": "r"}` and `{"job": "j",
    "run": "r"}` are corrupt (`own_marker` errs).
  - `sink.rs` (sink-delta), `a_snapshot_append_lands_once_and_its_step_is_carried_on`: a chunk
    log appended twice → `Committed`, then `SkippedCovered`; a stream append after it → the
    table's marker still holds the chunk's step; the run's next chunk lands; a fresh sink reads
    the newest step back; the table's ids `[1, 2, 7]`.
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-core -p
  data-avalanche-sink-delta --lib`. Expected: compile errors.
- [ ] **Step 3: Implement** D-M19c.1 and D-M19c.2:
  - core: the type, the fields, `after` (a reposition isn't guarded; a snapshot log is dropped
    whole when the stored step covers its step, else kept whole), `validate` (`snapshot ==
    step.is_some()`), `set_snapshot(step)` (a set ignores it).
  - Delta: `commit_metadata` and `own_marker` (D-M19b.3's pattern); `props(.., snapshot)`;
    `append` refuses a marker whose step isn't the log's, guards with the stored step, and commits
    `marker.snapshot.or(stored step)`; `table_state` returns it; mirror commits write none.
  - `MemorySink::append`: the same check and the same carry.
- [ ] **Step 4: Run the tests**: `cargo test -p data-avalanche-core -p data-avalanche-sink-delta -p
  data-avalanche-testkit`. Expected: pass.
- [ ] **Step 5: Commit**: `feat(sink-delta): a changelog snapshot append records its step and
  lands once (DA-SINK-23)`.

### Task 4: The pipeline steps its snapshots and resumes from the table (DA-SINK-23)

**Files:**
- Modify: `crates/data-avalanche-state/src/snapshot.rs` (and every `TableSnapshotDoc { .. }`
  literal: `run: None`)
- Modify: `crates/data-avalanche-pipeline/src/session/snapshot.rs`, `worker.rs`, `writer.rs`,
  `jobs.rs`

**Interfaces:**
- Consumes: Task 3's `SnapshotStep`, `TableChanges::set_snapshot(step)`, `log.step`,
  `CommitMarker::snapshot`.
- Produces: `TableSnapshotDoc::run`; `worker::new_run(WriteMode) -> Option<String>`;
  `pub(crate) worker::sink_retry`; `Jobs::truncating() -> BTreeMap<TableRef, String>`;
  `Empty::Truncate { job: Option<String> }`.

- [ ] **Step 1: Write the failing tests** (`worker.rs`, with `changelog(tables)`, a `Yaml` whose
  sink is `flush: { seconds: 0 }, write_mode: changelog`, and `events(w, table) -> Vec<(String,
  i64)>`, the memory sink's `(_op, id)` in append order):

```rust
#[tokio::test]
async fn a_chunk_appended_before_a_crash_lands_once() {
    let w = World::new(&["a"]);
    w.source.load(&t("a"), rows(1..=6));
    let p = changelog("mode: initial, chunk_size: 3");
    let mut crashing = deps(&w);
    crashing.hooks = Arc::new(CrashAt(|p| matches!(p, HookPoint::SinkCommitted { .. })));
    let end = run_with(&p, crashing, async |_| {
        wait_until("a chunk is appended", || !w.sink.log(&t("a")).is_empty()).await;
    })
    .await;
    assert!(matches!(end, Err(WorkerError::Crashed(HookPoint::SinkCommitted { .. }))), "{end:?}");
    let r = |ids: &[i64]| ids.iter().map(|i| ("r".to_owned(), *i)).collect::<Vec<_>>();
    assert_eq!(events(&w, "a"), r(&[1, 2, 3]), "the first chunk landed");
    let doc = w.docs.table_snapshot(&t("a")).await.unwrap().unwrap().doc;
    assert_eq!(doc.cursor, None, "its progress didn't");
    w.source.commit(FakeTxn::new().delete(&t("a"), row(2, "x")));
    let (end, _) = run(&w, &p, async |status| {
        wait_until("the snapshot is done", || {
            let st = status.borrow();
            st.snapshots.is_empty() && st.checkpoint.is_some()
        })
        .await;
        streamed(&status, &w).await;
    })
    .await;
    end.unwrap();
    let mut want = r(&[1, 2, 3]);
    want.push(("D".to_owned(), 2));
    want.extend(r(&[4, 5, 6]));
    assert_eq!(events(&w, "a"), want);
}
```

  - `a_jobs_truncate_repeated_by_a_restart_lands_once`: a truncating job `p~job1` on `a`; two
    starts, the job's table set back to `Queued` after each (a crash before the record); the table
    holds one `T`.
  - `a_restarted_snapshot_takes_a_new_run` (`session/snapshot.rs`): a changelog session whose
    document's cursor no longer fits (as `a_cursor_that_no_longer_fits_starts_the_count_over`)
    saves a new run before its first read; a document without a run gets one, saved.
  - `jobs.rs`, `a_table_two_jobs_truncate_is_the_lower_ids`: jobs `p~2` (`a`, `b`) and `p~1`
    (`a`) → `{a: p~1, b: p~2}`.
  - The `T` test of Task 2 runs jobs `j1`, `j1`, `j2`: two `T`s land, and the marker (also after
    the reposition) holds `Truncate { job: "j2" }`.
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-pipeline --lib`.
  Expected: the chunk lands twice (`r1 r2 r3 D2 r1 r3 r4 …`); the job's `T` twice.
- [ ] **Step 3: Implement** D-M19c.3 to D-M19c.5:
  - `TableSnapshotDoc::run`; `new_run`; the start's request writes it.
  - `Snapshots::load` (changelog): `roll_forward` (D-M19c.3, logs "the snapshot resumes after the
    chunk the sink table holds, which its progress didn't record yet"), then the fit check (a
    start-over clears the run), then a run when none, and saves the document when it changed.
  - The emit: `rows_before` from the document before the chunk; the step `Chunk { run,
    rows_before, cursor: serde_json::to_string(&doc.cursor) }` when the chunk keeps rows;
    `set_snapshot(step)`.
  - `truncating()` per job; the truncate loop passes `Empty::Truncate { job }`; `commit_empty`
    sets the `T` log's step and the marker's (`log.step`).
  - The writer's marker: `snapshot: log.step` for a log.
- [ ] **Step 4: Run the tests**: `cargo test -p data-avalanche-pipeline -p data-avalanche-state
  -p data-avalanche-cluster`. Expected: pass. Then the roll-forward switched off once by hand:
  the chunk test must fail with row 4 missing (it did in the plan's run).
- [ ] **Step 5: Commit**: `feat(pipeline): a changelog snapshot lands once across a crash; a job's
  T once per job (DA-SINK-23)`.

### Task 5: End to end, and the operator's docs

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/changelog.rs`
- Modify: `docs/src/content/docs/configuration/sink.md` ("Changelog mode"),
  `architecture/delivery.md` ("Changelog tables"), `runbooks/upgrade.md`

- [ ] **Step 1: Write the E2E** `a_snapshot_chunk_lands_once_across_a_crash`: 10 rows,
  `snapshots: { mode: initial, chunk_size: 4 }`, `write_mode: changelog`, a crash at
  `sink_committed:1` (4 events landed), a delete of row 2 while down, a restart, then an insert of
  11. Expected: 12 events, the `r` rows exactly `1..=10`, `r` 1–4 before `D` 2 in `_seq` order,
  `I` 11 last.
- [ ] **Step 2: Run it** (and the file's other test, now asserting the insert order everywhere)
  on PostgreSQL 19, MySQL 9.7 and MariaDB 12.3: `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche --features e2e-hooks --test e2e changelog` with each `DATA_AVALANCHE_E2E_SOURCE`.
  Expected: pass.
- [ ] **Step 3: The docs.**
  - `sink.md`: the `_seq` paragraph says the order (D-M19c.9), the MySQL form with its index, where
    `r` rows and a job's `T` stand; the once-only paragraph covers snapshot rows and a job's `T`
    (the DA-FLOW-10 and DA-SINK-23 caveats go).
  - `delivery.md`: the changelog section's snapshot sentence says what the step does.
  - `upgrade.md`: a "From 1.2 to 1.3" note: MySQL and MariaDB `_seq` gains `:<index>`, and snapshot
    rows' `_lsn`/`_seq` stand at their frontier, in mirror tables too (Q-M19c-1).
  - `cd docs && npm run build`.
- [ ] **Step 4: The gates**, all of them (`cargo xtask docs --check` included).
- [ ] **Step 5: Commit**: `test(e2e): a changelog snapshot chunk lands once across a crash; docs
  for M19c`.

## After the last task

Pause for the whole-branch review (CLAUDE.md). After its fixes: push, open the PR (`1.3.0 M19c:
snapshot events in the changelog, once and in order`), don't merge. At the merge, the tracker's
section marks DA-SINK-23, DA-FLOW-10 and DA-FLOW-9 ✅.

## Spec patches (approved and applied 2026-12-17)

### S-M19c.1 — `Data-Flow.md`

**Hunk 1**, Phase 1 step 2d, after "flagged `snapshot` (Phase 4: the position guard never skips
it).", add:

> Its rows stand at the frontier: after every change applied before them, before every later one
> (`_lsn`, `_seq`: Data Lineage). In changelog mode the append records the chunk's step (its run,
> the rows the run had read before it, the cursor after it), so a retry doesn't append it again
> (Phase 4).

**Hunk 2**, Phase 1 step 2e, after "never before the rows are committed.", add:

> In changelog mode a restart whose snapshot state lags the table (a crash between the append and
> that save) takes the cursor the table's marker records for the same run, starting where the state
> stands, and resumes after the chunk instead of reading it again. A snapshot that starts over
> takes a new run, saved before its first read.

**Hunk 3**, Phase 2b, replace "Per-change order (`_seq`) in every MySQL mode is (binlog file index
from the `.NNNNNN` suffix, the event's end offset in that file)." with:

> Per-change order (`_seq`) in every MySQL mode is (binlog file index from the `.NNNNNN` suffix,
> the event's end offset in that file, the change's index among the changes that share that offset:
> a rows event's rows, a compressed payload's events, from 0).

and replace "It is totally ordered within one server's log, and equal only within one transaction,
where the later change wins." with:

> It is totally ordered within one server's log. A commit's `_seq` is the commit event's end, past
> its last change: the frontier's, where snapshot rows and a job's `T` stand.

**Hunk 4**, Phase 3, `TableChangeLog`, after `reposition: bool,` add:

```
    step:       Option<SnapshotStep>, // a snapshot log's: Truncate { job } | Chunk { run,
                                      // rows_before, cursor }
```

**Hunk 5**, Phase 4 contract item 3, replace "`pipeline_id, pin }` (`pin: Option<{ txn, events
}>`, changelog only)" with "`pipeline_id, pin, snapshot }` (`pin: Option<{ txn, events }>` and
`snapshot: Option<SnapshotStep>`, changelog only)".

**Hunk 6**, the changelog guard, replace "Snapshot logs and repositions are never guarded." with:

> A reposition is never guarded. A snapshot log is guarded by its step, not its position (its rows
> are read now): it is dropped whole when the stored marker's step covers it, the same job's `T` or
> a chunk of the same run that doesn't start past the stored one's start. The stored step is the
> last snapshot log's: an append without one carries it on.

**Hunk 7**, the Delta changelog realization: in the `commitInfo` block, after
`"data-avalanche.pin": { "txn", "events" }`, add `"data-avalanche.snapshot": { "job" } | { "run",
"rows_before", "cursor" }`; in item 2 after "on an append that ends in a slice.", add "The
snapshot step is written with a position too, and every later append carries it on."

**Hunk 8**, On-Demand Snapshot step 2, after "a restart after it resumes the copy without emptying
it.", add:

> In changelog mode the emptying is a `T` event recorded with the job's id: a restart that repeats
> it finds the table holds it and appends nothing (of two truncating jobs asking for a table, the
> lower id's).

**Hunk 9**, Data Lineage:
- `_lsn`: append "; an `r` row's and a job's `T`'s: the frontier's (PostgreSQL: the LSN just
  before it)".
- `_seq`: replace "MySQL/MariaDB `<file index, 10 digits>:<end offset, 20 digits>` (the rows
  event's end: the rows of one rows event share it, so it orders events, and each key's changes,
  but not the rows within one event; DA-FLOW-9)" with "MySQL/MariaDB `<file index, 10 digits>:<end
  offset, 20 digits>:<index, 10 digits>` (the change's index among those at the offset)", and
  append "; an `r` row's and a job's `T`'s: the frontier's (PostgreSQL: the LSN just before it;
  MySQL/MariaDB: the last commit's)".
- After the table, add:

> **Order.** MySQL and MariaDB: `_seq` orders every event. PostgreSQL: `_lsn`, then `_seq`,
> compared as LSNs; `_seq` alone orders each key's stream events, but a transaction open across a
> chunk's read or a job's start commits after it with changes below it. At an equal place a job's
> `T` comes before its `r` rows.

**Hunk 10**, Mid-Snapshot Crash, after "in-progress table resumes from last checkpointed page",
add "─ changelog: past a chunk the table holds and the state doesn't record (its marker's step)".

## Deviations during execution

- **The job's `T` moved from Task 4 to Task 3** (2026-12-17). Task 3's `validate` refuses a
  snapshot log without a step, and the worker's `T` log is one: left step-less until Task 4, it
  failed `a_changelog_truncate_appends_one_event_and_a_reposition_only_the_marker`. A placeholder
  job id would make every job's `T` cover every other's, so Task 3 took the whole piece:
  `Jobs::truncating()` as a map to the lowest job id, `Empty::Truncate { job }`, the `T` log's
  step and the marker's, the writer's `snapshot: log.step`, the `j1, j1, j2` test and
  `a_jobs_truncate_repeated_by_a_restart_lands_once`. Task 4 kept the chunk's step: the run, the
  roll-forward and the emit. Between Tasks 3 and 4 a changelog chunk carried no step, which the
  Delta sink refuses; no commit was released in that state.
- **Task 4's red run** timed out ("a chunk is appended") instead of showing the chunk twice: in
  the state Task 3 left, a step-less chunk never lands. The roll-forward switched off by hand
  failed as planned, row 4 missing (`[r1 r2 r3 D2 r5 r6]`).
- **E2E, 2026-12-17**: `changelog` 2/2 on `postgres-19`, `mysql-97`, `mysql-97-nogtid` and
  `mariadb-123`. The hermetic suite: 2,004 passed.
- **Whole-branch review** (2026-12-18). The review's one important finding and its minors, in one
  fix commit:
  - **I-1, DA-FLOW-10 was not proven end to end.** Two worker tests over a fake source that speaks
    GTID positions (`FakeSource::gtid_dialect`, `FakeTxn::commit_seq`): a commit's place reaches
    the position document, the next run's snapshot rows (`r`) and a job's `T` as `_seq`, and the
    mirror twin records no `_seq` and no run (the 1.2 rolling-upgrade gate). Each wire was reverted
    in turn and the test failed. The E2E can't pin the placement: the restarted run's chunk reads
    race the stream's replay, so its module doc says what it does show.
  - **m-1:** a binlog `_seq` of file index 0 (MariaDB's InnoDB binlog) is not recorded in the
    position document, so a restart takes the lowest `_seq`, as a fresh start does.
  - **m-2:** documented, not seeded. Before a pipeline's first reported commit on a server `T` and
    `r` take the lowest place (all zeros in GTID mode); seeding a GTID fresh start from the
    server's binlog coordinates stays out of scope.
  - **m-4:** in mirror mode a cursor that no longer fits is now saved at load, not with the first
    chunk's progress. Benign (the same content, written earlier, under `may_write`); kept.
  - **`Empty::Truncate { job: String }`:** D-M19c.5's `""` for a truncate outside a job is gone;
    every truncate comes from a job.
