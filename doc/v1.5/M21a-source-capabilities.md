---
updated: 2026-12-26
domain: Data Flow
tags: [v1.5, implementation-plan, m21a, source-capabilities, snapshot, replay, kafka-source]
resolves: [DA-SRC-42]
---

# M21a — Source Capabilities and the Replayed Snapshot — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the first milestone of 1.5.0 (`doc/v1.5/README.md`), DA-SRC-42. Each source says what it
can do, as each sink does, and the pipeline's start refuses what its source can't. The engine
gains a second way to snapshot a table: a source whose log is the table's history (a Kafka topic,
M21b) replays that log inside its stream instead of reading keyset chunks. The pipeline runs a
replay as it runs a keyset snapshot: its progress, completion, dumps, copies, jobs and changelog
steps. M21b's Kafka consumer then implements the contract; a fake log source proves it here.

**Architecture:**
- **What a Kafka source can't do.** It has no keyset read (`read_chunk`), no read of a row by key
  (`fetch_rows`), no MVCC visibility (`in_flight`, `ChunkVisibility`). It has what a database
  hasn't: the table's whole retained history, in order. `SourceConnector` assumes the database's
  shape. M21a adds `SourceCapabilities` (core `source.rs`):
  - `snapshot: SnapshotRead`, `Keyset` (PostgreSQL, MySQL) or `Replay` (a log source);
  - `fetch_rows: bool` and `unchanged_values: bool`, which decide `toast_strategy: re_query`.
  The start's Phase 0 step 4 refuses `re_query` on a source that may send an unchanged value and
  can't read the row back. MySQL sends none, so it keeps ignoring `re_query` (config §5).
- **What a snapshot of a Kafka table is.** Oleksii decided 2026-12-26 (Q-SS-7 kept in full for
  1.5.0): every message the topic still holds, re-read from the earliest offset. That covers the
  first start, a table added, an on-demand job, the `always` and `dump_*` modes and a copy.
- **How the re-read runs: the stream rewinds** (D-M21a.2, Oleksii, 2026-12-26). Research §7.1
  planned a second consumer emitting old messages beside the live stream. That is wrong for a
  mirror sink. Delta's MERGE and an upsert topic overwrite unconditionally (`sink-delta`
  `write.rs`, `merge`). So an old message emitted after the stream's newer one for the same key
  reverts the row, permanently. In this design the snapshot instead moves the table back to its
  log's start *in the one stream*:
  - The stream opens with the tables to replay, each from its start, or from the cursor its last
    durable chunk left.
  - It brings each table's events in order, in `ReplayChunk`s between transactions, up to where
    the stream opened. Then comes an empty last chunk, then the table's live changes. A dump or a
    copy gets no live changes.
  - Per-key order holds, so every table converges without a reconcile.
- **How the pipeline takes a replay chunk.** As it takes a keyset chunk (`session/snapshot.rs`,
  `emit`):
  - the stream's buffered changes are flushed first;
  - the chunk's events are a set of their own at the frontier (`made_order`), flagged `snapshot`,
    so the position guard keeps them (the table's marker already covers them);
  - unlike a keyset chunk's rows, the events keep their ops (a mirror set may now carry deletes),
    their images and their commit times;
  - the cursor (the source's text) rides the flush, in the snapshot document's new
    `SnapshotCursor.replay`;
  - a changelog's step carries it, so DA-SINK-23's roll-forward and guard work unchanged;
  - the empty last chunk completes the snapshot. A dump or a copy then stops, as after a keyset
    snapshot.
- **What a replay skips.** There's no in-flight wait (2a), no reconcile (2c), no `parallelism`
  and no held-table wait (D-M6a.11). Nothing can race a replay: the table's live changes come
  after it.
- **Measured in the spike** (below): every result here is from the fake log source and the
  workspace gates. No Kafka is involved until M21b.

**Tech Stack:** Rust 1.100.1. `data-avalanche-core`, `-state`, `-pipeline`, `-testkit`,
`-source-pg`, `-source-mysql`. Nothing added.
- No config key, wire, API or table-format change.
- One state field is added: `SnapshotCursor.replay`, skipped when `None`, so a keyset document is
  written byte for byte as 1.4 wrote it.
- No new `HaltReason` variant.

**Spec:**
- `doc/specs/Data-Flow.md` Phase 0 step 4, Phase 1 and the On-Demand Snapshot Flow:
  **patched**, S-M21a.1–3 (below), applied 2026-12-26 with Oleksii's approval of the plan.
- Design records:
  - `doc/research/Sources_and_Sinks_Expansion.md` §7 and §7.1 (the snapshot as a re-read),
    amended by D-M21a.2;
  - §13 Q-SS-7;
  - `doc/v1.5/README.md` item 1.
- Evidence: the spike below.

## Global Constraints

- **Names and signatures** (core, re-exported at the crate root):
  - `pub struct SourceCapabilities { pub snapshot: SnapshotRead, pub fetch_rows: bool, pub
    unchanged_values: bool }`, `#[derive(Debug, Clone, Copy, PartialEq, Eq)]`.
  - `pub enum SnapshotRead { Keyset, Replay }`, with the same derives.
  - `impl SourceCapabilities { pub fn refusal(&self, re_query: bool) -> Option<String> }`:
    `Some` exactly when `re_query && unchanged_values && !fetch_rows`.
  - The refusal's text, verbatim: `toast_strategy re_query isn't supported by this source: it
    can't read rows back by key`.
  - `SourceConnector::capabilities(&self) -> SourceCapabilities`, required (no default), as
    `Sink::capabilities` is.
  - `SourceConnector::open_replaying(&self, from: &Checkpoint, tables: &[TableSchema], replays:
    &[Replay]) -> Result<Box<dyn ChangeStream>, SourceError>`, provided. With no replays it
    calls `open_stream`. With some it refuses: `SourceError::Permanent("this source's snapshot
    reads keyset chunks: it replays no table")`.
  - `pub struct Replay { pub schema: TableSchema, pub after: Option<String>, pub then_stream:
    bool, pub limit: usize }` and `pub struct ReplayChunk { pub table: TableRef, pub events:
    Vec<CdcEvent>, pub next: Option<String> }`, both `#[derive(Debug, Clone, PartialEq)]`.
  - `StreamItem::Replay(ReplayChunk)`.
  - `SnapshotCursor.replay: Option<String>` (state), `#[serde(default, skip_serializing_if =
    "Option::is_none")]`. A replay's cursor document has `key: vec![]`, `chunk_size` =
    `snapshots.chunk_size`, `rows_done` = the events replayed, `collation: None`.
- **Capabilities declared:**

  | Source | `snapshot` | `fetch_rows` | `unchanged_values` |
  |---|---|---|---|
  | PostgreSQL | `Keyset` | `true` | `true` |
  | MySQL / MariaDB | `Keyset` | `false` | `false` |
  | the core's test `OneTxn` | `Keyset` | `true` | `true` |
  | `FakeSource` | `Keyset` | `true` | `true` |
  | `FakeSource::replaying()` | `Replay` | `false` | `true` |

  A replaying fake refuses `read_chunk` (`Permanent("the fake log source reads no chunk")`) and
  `fetch_rows` (`Permanent("the fake log source reads no row back")`), as a log source would, so a
  session that reads a chunk of it fails instead of passing by accident.

- **The replay contract** (`Replay`, `ReplayChunk`, D-M21a.4):
  - A table's chunks come between transactions, in log order, at most `limit` events each.
    Events are row changes of that table only (`Insert`, `Update`, `Delete`), never a truncate.
  - `next` is the cursor after the chunk. The last chunk is empty, with `next: None`. It comes
    once the replay reaches the position the stream opened at, or, for a table that position
    doesn't hold, the log's end when the stream opened.
  - A `then_stream` table's live changes come only after its last chunk; another table's never.
- **The session's rules for a replay** (D-M21a.5):
  - `Snapshots::replay` is `capabilities().snapshot == SnapshotRead::Replay`. Under it no chunk is
    read (`issue_reads` returns at once), and `read_in_flight` reads nothing.
  - The stream opens with `open_replaying` when there are replays, else `open_stream`.
  - `then_stream` is `!snap.dump` (a dump or a copy is `false`). A table that isn't streamed
    after its replay isn't in `tables`.
  - Each chunk's events stand at the frontier (`made_order`: one position and `_seq` for the
    chunk) with `xid` 0. They keep their op, `before`, `after` and `commit_ts_micros`.
  - A chunk is a protocol error if it comes inside a transaction, carries another table's
    change, is the last one but not empty, or comes after its table's last.
  - A chunk of a table whose snapshot isn't running (halted) is dropped.
  - A loaded snapshot document whose cursor has no `replay` starts over on a replay source, with
    the warning `table <t>: the snapshot starts over, its cursor doesn't fit: it isn't a
    replay's`.
- **`TableChangeSet::validate`:** a snapshot set may carry deletes (a replayed log's). It still
  can't be a slice, and still carries a truncate only without rows. The error text becomes `a
  snapshot set is no slice, and carries a truncate only without rows`.
- **Unchanged:** a keyset source's snapshot (every PostgreSQL and MySQL path); the sinks; the
  config; the API and console.
- **Gates** (before each commit):
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`.

  No integration gate: the fake carries every test. One commit per task, plus the doc commits.

## Review Focus

1. **A crash between a replayed chunk's append and its progress.** Expected: each event lands
   once in a changelog table (the roll-forward takes the step's cursor, or the step guard drops
   the repeat). Pinned by Task 3's `a_replay_chunk_appended_before_a_crash_lands_once`.
2. **A replay that resumes.** Expected: after the cursor its last durable chunk left, never from
   the start. The document's `rows_done` counts on. Pinned by `a_replay_resumes_after_its_cursor`
   (Task 3).
3. **A dump or a copy on a log source.** Expected: replayed, then no live change of it is applied.
   Pinned by `a_dump_replays_then_stops` and `a_copy_on_a_log_source_replays_and_isn_t_streamed`
   (Task 3).
4. **A keyset snapshot document written by 1.5.** Expected: the same JSON 1.4 wrote, with no
   `replay` key (a 1.4 node refuses unknown fields). Pinned by Task 2's
   `a_keyset_cursor_is_written_as_1_4_wrote_it`.
5. **`re_query` on MySQL.** Expected: still ignored, not refused. MySQL's binlog sends full
   images, so a new refusal would stop pipelines that run today. Pinned by Task 1's
   `re_query_is_refused_by_a_source_that_can_t_read_rows_back` (the MySQL row).

## Decisions and rulings

- **D-M21a.1 — capabilities, as the sink's.**
  - A required `capabilities()` makes every source state them, as `Sink::capabilities` does.
  - Three fields cover what 1.5.0 needs: how a snapshot reads, and the two facts `re_query`
    depends on.
  - `in_flight` and `row_estimates` keep their `Ok(None)` and empty defaults, which already
    mean "can't say".
  - The refusal is at start, before anything is written, beside the Iceberg and sink-type
    refusals.
  - The Kafka source's config-time V-rule (`re_query` with `source.type: kafka`) comes with its
    source block in M21b.
- **D-M21a.2 — a replayed snapshot rewinds the stream** (Oleksii, 2026-12-26, choosing it over a
  second consumer guarded by the keys the stream touched, which would hold those keys for the
  replay's whole run). The costs are documented in S-M21a.2:
  - while a table replays, its mirror shows the log's past row versions until it catches up;
  - a `truncate` job rebuilds it from empty;
  - its live changes wait for the replay; other tables stream on.

  It replaces research §7.1's "How a job would run" (amended in Task 4).
- **D-M21a.3 — the replay's cursor lives in `SnapshotCursor`, as an opaque `replay` text.**
  - Every place that keeps, counts or rolls forward a keyset cursor (the progress, `rows_done`,
    DA-SINK-23's step, which holds the cursor's JSON) then works unchanged.
  - A new field is written only by a replay source, which a 1.4 node can't run anyway, so the
    rollback rule is the Kafka source's (M21d's runbook).
- **D-M21a.4 — the last chunk is empty**, as a keyset snapshot's last read is. Its completion
  then rides a flush with no rows, and a chunk with rows always has a cursor after it, which a
  changelog step needs. The source, not the pipeline, decides where a replay ends: only it knows
  a log's end.
- **D-M21a.5 — a chunk stands at the frontier,** keeping the order DA-FLOW-10 gives every
  snapshot row:
  - after every change applied before it, before every later one;
  - its events share the chunk's `_seq`, in log order, as a keyset chunk's rows do;
  - its events keep their commit times (the message's time is the change's);
  - a keyset row's time is its read's, as before;
  - known limit: events of one chunk share one `_seq`, so a changelog reader's keep-last by
    `_seq` can't order a key's I/U/D inside a chunk (the log's row order keeps it). M21b's
    `SourceSeq::Kafka` (DA-SRC-43) must give replayed events a per-event order; no source
    replays before M21b.
- **D-M21a.6 — Q-SS-7 for 1.5.0** (Oleksii, 2026-12-26): the full re-read. The 1.5.0 index
  wrongly said Q-SS-7 refused the on-demand snapshot; Task 4 corrects it.
- **D-M21a.7 — left to the Kafka milestones:**
  - a replayed truncate or schema change (M21c's decode: the contract carries row events only);
  - how far back a replay reaches, which is the topic's retention (M21b's `offset_reset_action`);
  - row estimates for a job's ETA (M21b: high watermark minus earliest);
  - `chunk_size` and `parallelism`'s wording for a replay in the config spec, with the Kafka
    source's block (M21b);
  - a keyless table on a log source. Its replay would need no reconcile, so it could be copied,
    but `decide` still streams it uncopied (M20a's rule, source-blind). M21b and M21c revisit
    that with the Kafka source's keys (KS-P5).

## Spec patches (approved and applied 2026-12-26)

**S-M21a.1 — Data-Flow Phase 0 step 4.** The heading `4. Sink preflight (per pipeline):` becomes
`4. Source and sink preflight (per pipeline):`, and a first bullet goes before the sink's
capability assertion:

```
   ├── source capability assertion — the source states what it can do: how its snapshot reads a
   │   table (keyset chunks, or a replay of its log: Phase 1), and whether it reads rows back by
   │   key. `toast_strategy: re_query` on a source that may send an unchanged value and can't read
   │   the row back is refused ("toast_strategy re_query isn't supported by this source: it can't
   │   read rows back by key"); a source that sends none (MySQL) ignores it
```

**S-M21a.2 — Data-Flow Phase 1.** A paragraph after the chunk loop's code block, before "A
keyless table":

> **A source whose log is the table's history** (a Kafka topic) reads no chunk: its snapshot
> replays the table's log inside the stream. The stream opens with the tables to snapshot, each
> from its log's start, or after the cursor its last durable chunk left. It brings each table's
> events in log order, in chunks of at most `chunk_size` events between stream transactions, up
> to the position the stream opened at (for a table that position doesn't hold, the log's end
> when it opened). An empty last chunk follows, then the table's live changes. A `dump_*`
> table's and a job's copy's live changes aren't read.
>
> Each chunk is emitted as step 2d emits a keyset chunk: a change set of its own at the frontier,
> flagged `snapshot`. Its events keep their ops (a replayed set carries deletes) and their commit
> times; in changelog mode its step records the source's cursor. The cursor is persisted as step
> 2e persists a keyset cursor, and a restart resumes the replay after it. Steps 2a–2c don't
> apply: the table's live changes come only after its replay, in the same order, so nothing is
> reconciled.
>
> While a table replays, its mirror shows the row versions of the log's past until the replay
> catches up (a `truncate` job rebuilds it from empty), and its live changes wait. Other tables
> stream on.

**S-M21a.3 — Data-Flow On-Demand Snapshot Flow, step 2,** after "the snapshot reconciles against
the live stream exactly as at startup.":

> On a source whose snapshot replays its log (Phase 1), each table's log is replayed from its
> start instead, a copy's too, with no live changes after its replay.

## File map

| File | Change | Task |
|---|---|---|
| `crates/data-avalanche-core/src/source.rs` | `SourceCapabilities`, `SnapshotRead`, `capabilities()`; `Replay`, `ReplayChunk`, `StreamItem::Replay`, `open_replaying`; tests | 1, 2 |
| `crates/data-avalanche-core/src/lib.rs` | the re-exports | 1, 2 |
| `crates/data-avalanche-core/src/change_set.rs` | a snapshot set may carry deletes; its test | 2 |
| `crates/data-avalanche-source-pg/src/connector.rs` | `capabilities()` | 1 |
| `crates/data-avalanche-source-mysql/src/connector.rs` | `capabilities()` | 1 |
| `crates/data-avalanche-state/src/snapshot.rs` | `SnapshotCursor.replay`; its serde test | 2 |
| every `SnapshotCursor { … }` literal (state, cluster `jobs.rs`, pipeline `cursor.rs`, `writer.rs`, `jobs.rs`, `session/snapshot.rs`) | `replay: None` | 2 |
| `crates/data-avalanche-testkit/src/fake_source.rs` | `capabilities`, `replaying()`, `replays()`, `open_replaying`, `Db::replay`, `FakeSource::stream`; its test | 1, 2 |
| `crates/data-avalanche-pipeline/src/worker.rs` | the start's refusal; tests | 1, 3 |
| `crates/data-avalanche-pipeline/src/session.rs` | `open` with replays; the `Replay` arm | 2, 3 |
| `crates/data-avalanche-pipeline/src/session/snapshot.rs` | `Snapshots::replay`, `replays`, the load's cursor, `Image`, `emit_snapshot`, `replay_chunk`; tests | 3 |
| `crates/data-avalanche-pipeline/src/jobs.rs` | tests | 3 |
| `doc/specs/Data-Flow.md` | S-M21a.1–3 (applied) | spec commit |
| `doc/research/Sources_and_Sinks_Expansion.md` | §7 and §7.1: the rewind, D-M21a.2 | 4 |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | §110; DA-SRC-42 🔄 | 4 |
| `doc/v1.5/README.md` | the index row; item 1 corrected; the carried list | plan commit, 4 |

No docs-site page changes: no operator sees a difference until the Kafka source exists (M21d
writes its pages).

## Verification (where the code came from)

Spike: a detached worktree of `origin/main` at `9763591`
(`/private/tmp/claude-501/s/285969122695/scratchpad/m21a-spike`). Its diff is the replay patch,
`/private/tmp/claude-501/s/285969122695/scratchpad/m21a-verify.patch`; each task's code is the
patch's part for its files.

Measured there, 2026-12-26:
- `cargo fmt --all --check` passes. Both clippy runs are clean: workspace, and `-p data-avalanche
  --features e2e-hooks`.
- `cargo test --workspace`: 2,289 passed, 0 failed (`main` 2,276, plus 13 new). The new tests:
  - core: `re_query_is_refused_by_a_source_that_can_t_read_rows_back`,
    `a_keyset_source_refuses_a_replay`, `a_snapshot_set_is_no_slice_and_truncates_only_without_rows`;
  - state: `a_keyset_cursor_is_written_as_1_4_wrote_it`;
  - testkit: `a_replaying_source_replays_the_log_up_to_the_open_position`;
  - session: `a_replay_source_replays_the_table_s_log_then_streams_it`,
    `a_replay_resumes_after_its_cursor`, `a_changelog_replay_appends_the_log_s_events_with_their_ops`,
    `a_dump_replays_then_stops`;
  - worker: `re_query_on_a_source_that_can_t_read_rows_back_is_refused`,
    `a_log_source_s_first_start_replays_the_log_then_streams`,
    `a_replay_chunk_appended_before_a_crash_lands_once`;
  - jobs: `a_job_on_a_log_source_replays_the_table_s_log`,
    `a_copy_on_a_log_source_replays_and_isn_t_streamed`.
- What the spike found:
  - The fake's first cut ended a replay on a chunk with events. With `next: None` on it, the
    completion had no cursor for a changelog step, and the session refused it as a protocol
    error. Hence D-M21a.4, the empty last chunk.
  - A test session ends `Dumped` only with `core.dump_only` set, as the worker sets it.
  - Not a failure, a precaution: a replaying fake that still answered `read_chunk` would let a
    session that read keyset chunks reach the same rows and pass the mirror tests by accident.
    Hence its refusals (Global Constraints); the tests were re-run with them.

## Tasks

### Task 1: Each source states what it can do, and the start refuses `re_query` it can't serve

**Files:**
- Modify: `crates/data-avalanche-core/src/source.rs`, `crates/data-avalanche-core/src/lib.rs`
- Modify: `crates/data-avalanche-source-pg/src/connector.rs`,
  `crates/data-avalanche-source-mysql/src/connector.rs`
- Modify: `crates/data-avalanche-testkit/src/fake_source.rs` (`Db.capabilities`, `replaying()`,
  `capabilities()`; no replay stream yet)
- Modify: `crates/data-avalanche-pipeline/src/worker.rs`

**Interfaces:**
- Produces: `SourceCapabilities`, `SnapshotRead`, `SourceCapabilities::refusal`,
  `SourceConnector::capabilities`, and `FakeSource::replaying()`. In this task `replaying()`
  only sets `{ snapshot: Replay, fetch_rows: false, unchanged_values: true }`.

- [ ] **Step 1: Write the failing tests**

  Core (`source.rs` tests), with `caps(fetch_rows, unchanged_values)` building the struct with
  `snapshot: SnapshotRead::Replay`:

  ```rust
  #[test]
  fn re_query_is_refused_by_a_source_that_can_t_read_rows_back() {
      assert_eq!(caps(true, true).refusal(true), None, "PostgreSQL");
      assert_eq!(caps(false, false).refusal(true), None, "MySQL");
      assert_eq!(caps(false, true).refusal(false), None, "carry_forward");
      assert_eq!(
          caps(false, true).refusal(true).as_deref(),
          Some("toast_strategy re_query isn't supported by this source: it can't read rows back by key")
      );
  }
  ```

  Worker (`worker.rs` tests): a `World::new(&["a"])` with `w.source.replaying()` and the pipeline
  `Yaml { source: "\n      toast_strategy: re_query", ..Yaml::default() }`:

  ```rust
  #[tokio::test]
  async fn re_query_on_a_source_that_can_t_read_rows_back_is_refused() {
      // start(&mut core, None) is Err(WorkerError::Refused(why)) with why equal to the text
      // above, and w.docs.slot() is None: nothing written.
  }
  ```

- [ ] **Step 2: Run them to see them fail**

  Run: `cargo test -p data-avalanche-core --lib re_query_is_refused`.
  Expected: it doesn't compile (`SourceCapabilities` isn't defined).

- [ ] **Step 3: Implement**
  - `SourceCapabilities`, `SnapshotRead` and `refusal` in `source.rs`, beside `Chunk`, with the
    docs the Global Constraints give.
  - `fn capabilities(&self) -> SourceCapabilities` is the trait's first method.
  - Each source declares the table's values (each with a one-line doc saying why); `OneTxn` too.
  - The fake keeps `capabilities` in `Db`, default `Keyset/true/true`.
  - In `worker::start`, after the sink-kind refusal and before `core.docs.open`:
    `if let Some(why) = core.source.capabilities().refusal(s.re_query) { return
    Err(WorkerError::Refused(why)); }`.

- [ ] **Step 4: Run them to see them pass**

  Run the step 1 tests, then the gates.

- [ ] **Step 5: Commit**

  ```bash
  git commit -am "feat(core): SourceCapabilities — each source states what it can do; re_query refused where rows can't be read back (DA-SRC-42)"
  ```

### Task 2: The replay contract, the cursor that keeps it, and a fake log source

**Files:**
- Modify: `crates/data-avalanche-core/src/source.rs`, `lib.rs`, `change_set.rs`
- Modify: `crates/data-avalanche-state/src/snapshot.rs`, and every `SnapshotCursor { … }`
  literal (`replay: None`)
- Modify: `crates/data-avalanche-testkit/src/fake_source.rs`
- Modify: `crates/data-avalanche-pipeline/src/session.rs` (the `Replay` arm only)

**Interfaces:**
- Consumes: Task 1's `SourceCapabilities`, `SnapshotRead`, `FakeSource::replaying`.
- Produces: `Replay`, `ReplayChunk`, `StreamItem::Replay`, `SourceConnector::open_replaying`
  (provided), `SnapshotCursor.replay`, `FakeSource::replays() -> Vec<Vec<Replay>>`. Also the
  fake's `open_replaying`: replays from the fake's log, cursor = the count of the table's events
  replayed, as decimal text, then an empty last chunk.

- [ ] **Step 1: Write the failing tests**
  - Core `a_keyset_source_refuses_a_replay`: `OneTxn.open_replaying(&from, &[], &[])` is `Ok`.
    With one `Replay { schema: schema(), after: None, then_stream: true, limit: 10 }` it is
    `Err(SourceError::Permanent(why))` with `why` containing `keyset`.
  - Core `a_snapshot_set_is_no_slice_and_truncates_only_without_rows` (renamed from
    `a_snapshot_set_only_upserts`):
    - a snapshot set with an upsert of 1 and a delete of 2 validates;
    - one with rows and `truncate` is refused, and so is one with `split`;
    - each refusal's detail contains `a snapshot set is no slice`.
  - State `a_keyset_cursor_is_written_as_1_4_wrote_it`:
    - a `SnapshotCursor` with `replay: None` serializes with no `replay` key;
    - one with `replay: Some("7")` round-trips;
    - the 1.4 JSON `{"key":[],"chunk_size":2,"rows_done":0,"collation":null}` deserializes
      with `replay: None`.
  - Testkit `a_replaying_source_replays_the_log_up_to_the_open_position`:
    - The log: an insert of 1; then an update of 1 and an insert of 2; `to` = the log's end; then
      a delete of 2 after `to`.
    - With `limit: 2`, the stream's first five items are: `Replay` ops `[Insert, Update]` with
      next `Some("2")`; `Replay` `[Insert]` with `Some("3")`; `Replay` `[]` with `None`; `Begin`;
      `Change` with op `Delete`.
    - Opened again with `after: Some("2")`, its first item is a `Replay` of one event, next
      `Some("3")`.
    - `src.replays().len() == 2`.

- [ ] **Step 2: Run them to see them fail**

  Run: `cargo test -p data-avalanche-testkit --lib a_replaying_source`.
  Expected: it doesn't compile (`Replay` isn't defined).

- [ ] **Step 3: Implement**
  - Core:
    - the types and the provided method (docs: the contract in the Global Constraints, Phase 1's
      S-M21a.2);
    - the `StreamItem::Replay` variant, documented "between transactions; a table's chunks in
      order; its live changes, if it is streamed, only after its last";
    - the relaxed `validate`, and the `TableChangeSet` doc bullet: "a keyset chunk's only
      upserts, a replayed log's deletes too".
  - State: the field, documented "a replayed snapshot's cursor (D-M21a.3), as its source wrote
    it: `key` is empty and `chunk_size` the replay's chunk limit; written only for a source whose
    snapshot replays its log: a 1.4 reader refuses unknown fields".
  - Fake:
    - `FakeSource::stream(&self, from, tables) -> Result<FakeStream, SourceError>` holds what
      `open_stream` did; `open_stream` boxes it;
    - `open_replaying` records the replays and pushes `Db::replay(r, lsn(&from.position))`'s
      chunks into the stream's `pending` before any live entry;
    - `Db::replay` walks `wal` entries with `end() <= to`, keeps the table's `WalChange::Change`
      events, skips `after`'s count, and chunks them by `limit` (each `next` = the count so
      far), then pushes the empty last chunk;
    - `read_chunk` and `fetch_rows` refuse under `replaying`, with the texts above;
    - the module doc gains a bullet for `replaying`.
  - Session: an arm `StreamItem::Replay(chunk) => return Err(protocol(format!("a replay chunk
    of {} from a stream opened without replays", chunk.table)))`. Task 3 replaces it.

- [ ] **Step 4: Run them to see them pass**

  Run the step 1 tests, then the gates.

- [ ] **Step 5: Commit**

  ```bash
  git commit -am "feat(core): the replay contract — a log source's snapshot replays the table's log in the stream; its cursor kept in SnapshotCursor.replay (DA-SRC-42)"
  ```

### Task 3: The session runs a replayed snapshot

**Files:**
- Modify: `crates/data-avalanche-pipeline/src/session/snapshot.rs`
- Modify: `crates/data-avalanche-pipeline/src/session.rs`
- Test: `session/snapshot.rs`, `worker.rs`, `jobs.rs` tests

**Interfaces:**
- Consumes: Task 2's contract and fake.
- Produces (private to the session):
  - `Snapshots::replay: bool`;
  - `Snapshots::replays(&self, read: &BTreeMap<TableRef, TableSchema>, limit: usize) ->
    Vec<Replay>`;
  - `struct Image { op: Op, before: Option<Row>, after: Option<Row>, commit_ts_micros: i64 }`;
  - `Session::emit_snapshot(&mut self, table: &TableRef, read: u64, next:
    Option<SnapshotCursor>, images: Vec<Image>, at_micros: i64) -> Result<(), WorkerError>`;
  - `Session::replay_chunk(&mut self, chunk: ReplayChunk) -> Result<Option<End>, WorkerError>`.

- [ ] **Step 1: Write the failing tests**

  Session tests (`session/snapshot.rs`). `replay_world()` is a `World::new(&["a"])` with
  `replaying()` and a history of 5 events: inserts of 1, 2 and 3; then an update of 2 to `"y"`
  and a delete of 3. `logged_ops(w, t)` reads `_op` from `w.sink.log`. Each test uses
  `w.started(&["a"])` and `chunks_of(2)`.
  - `a_replay_source_replays_the_table_s_log_then_streams_it`:
    - Setup: `w.request(&["a"])`. Once the snapshot is done, a live insert of 4.
    - Then: ids `[1, 2, 4]`, docs `["x", "y", "x"]`; `w.source.reads(&t("a")) == 0`.
    - One replay was opened: `after: None`, `then_stream: true`, `limit: 2`.
    - The document is `Completed`, `row_count: Some(5)`.
  - `a_replay_resumes_after_its_cursor`:
    - Setup: an `InProgress` document with cursor `{ key: [], chunk_size: 2, rows_done: 4,
      replay: Some("4") }`.
    - Then: the replay opened with `after: Some("4")`; ids empty (only 3's delete is replayed);
      `row_count: Some(5)`.
  - `a_changelog_replay_appends_the_log_s_events_with_their_ops`: with `write_mode =
    Changelog`, `logged_ops == ["I", "I", "I", "U", "D"]`, and `a`'s marker step is
    `SnapshotStep::Chunk { rows_before: 4, .. }`.
  - `a_dump_replays_then_stops`:
    - Setup: `snapshots: { mode: dump_always, chunk_size: 2 }`, `core.dump_only = true`.
    - Then: the session ends `End::Exit(Exit::Dumped)` on its own; ids `[1, 2]`; the replay's
      `then_stream` is `false`.

  Worker tests:
  - `a_log_source_s_first_start_replays_the_log_then_streams`:
    - Setup: inserts of 1 and 2, then an update of 1 to `"y"`, all before the start; `mode:
      initial`; a live insert of 9 after the first `streamed`.
    - Then: ids `[1, 2, 9]`, the first doc `"y"`, no keyset read.
    - The document is `Completed` with `row_count: Some(3)`; no warnings.
  - `a_replay_chunk_appended_before_a_crash_lands_once`:
    - Setup: inserts of 1, 2 and 3, then an update of 2; `changelog("mode: initial, chunk_size:
      2")`; a crash at `SinkCommitted`.
    - Then: after the crash, the events are `[("I", 1), ("I", 2)]` and the document's cursor is
      `None`.
    - After a run to the end: `[("I", 1), ("I", 2), ("I", 3), ("U", 2)]`.

  Jobs tests:
  - `a_job_on_a_log_source_replays_the_table_s_log`:
    - Setup: inserts of 1 and 2 (`"early"`) before `established` (`never`); after it, ids are
      empty. Then a streamed insert of 3, and `ask(&w, "p~1", &["a"])`.
    - Then: the next run brings ids `[1, 2, 3]`; the snapshot is `Completed`; one replay, of `a`
      only, with `then_stream`; no warnings.
  - `a_copy_on_a_log_source_replays_and_isn_t_streamed`:
    - Setup: `x` outside the config, an insert of 1 into it, then `established`; ask for `x`.
      Once its copy is done, an update of 1 to `"changed"`.
    - Then: `x`'s docs stay `["x"]`, and the replay's `then_stream` is `false`.

- [ ] **Step 2: Run them to see them fail**

  Run: `cargo test -p data-avalanche-pipeline --lib replay` (and the jobs and worker names).
  Expected: each fails. The session still reads keyset chunks, and the replaying fake refuses
  them (`the fake log source reads no chunk`), so the session ends `End::Source`, a worker's
  start fails, and `snapshot_done` times out. Task 1's refusal test still passes.

- [ ] **Step 3: Implement**
  - `Snapshots::load` sets `replay` from the source's capabilities. A replay source's
    in-progress document keeps a `replay` cursor (`Snap.cursor` stays `None`); one without it
    starts over, with the Global Constraints' warning.
  - `read_in_flight` and `issue_reads` return at once under `replay`.
  - `replays` gives one `Replay` per running snapshot whose schema `read` holds:
    - `after`: the document cursor's `replay`;
    - `then_stream`: `!snap.dump`;
    - `limit`: the chunk size.
  - `Session::open`:
    - `let replays = snaps.replays(&read, s.chunk_size)`;
    - `live` leaves out each table whose replay isn't `then_stream`;
    - with replays it opens with `open_replaying`, else `open_stream`.
  - The keyset `emit` keeps its reads, reconcile and cursor. Its persistence and emission move to
    `emit_snapshot`, unchanged: the flush first when there are rows; the cursor or the
    completion; the changelog step; the frontier transaction.
  - `emit` passes its kept rows as `Image { op: Op::Snapshot, before: None, after: Some(row),
    commit_ts_micros: read_at_micros }`. `emit_snapshot` builds each `CdcEvent` from the image,
    with `made_order`'s position and `_seq`, and `xid` 0.
  - `replay_chunk`:
    - checks the four protocol errors of the Global Constraints;
    - drops a chunk of a table whose snapshot isn't running;
    - counts the events as snapshot rows read;
    - builds the cursor document `{ key: [], chunk_size, rows_done, collation: None, replay:
      Some(next) }`;
    - calls `emit_snapshot` with the events' images and `micros_now()`;
    - fires `HookPoint::ChunkEmitted` as `emit` does.
  - The session's `Replay` arm calls `replay_chunk`, then `boundary`.
  - The module doc gains a paragraph on the replay.

- [ ] **Step 4: Run them to see them pass**

  Run: `cargo test -p data-avalanche-pipeline --lib`, then the gates.

- [ ] **Step 5: Commit**

  ```bash
  git commit -am "feat(pipeline): a replayed snapshot — a log source's snapshot runs in its stream, as a keyset snapshot's progress, completion, dumps, copies and changelog steps do (DA-SRC-42)"
  ```

### Task 4: The records

**Files:**
- Modify: `doc/research/Sources_and_Sinks_Expansion.md` (`updated:`; §7's `read_chunk` row says
  "a replay of the topic inside the stream (`SnapshotRead::Replay`)"; §7.1's "How a job would
  run" replaced by the rewind, D-M21a.2, with the second consumer's flaw stated)
- Modify: `doc/analysis/CDC_Design_Gap_Analysis_v1.md`:
  - `updated:`;
  - a new §110 "1.5.0 M21a: source capabilities and the replayed snapshot";
  - the DA-SRC-42 row goes 🔄 (the contract and the engine done; the Kafka source in M21b);
  - the counts-note line
- Modify: `doc/v1.5/README.md`:
  - the M21a row says landed;
  - item 1 says "the full re-read (Q-SS-7, D-M21a.6)" instead of "refused";
  - the carried list drops DA-SNAP-25 and 26 (closed by #121, §109)

- [ ] **Step 1: Write the records** as listed. Each claim points at the task's test or the
  spike.
- [ ] **Step 2: Check** that every `file:line` the edits cite resolves on the branch.
- [ ] **Step 3: Commit**

  ```bash
  git commit -am "gap: v1 §110 — M21a, the source capabilities and the replayed snapshot; research §7.1 amended"
  ```

  No `[skip ci]`: the PR carries code.

## After the last task

Pause. The whole-branch review and its fix waves start when Oleksii asks. Then push and open the
PR `1.5.0 M21a: source capabilities and the replayed snapshot` against `main`.

## Deviations during execution

The whole-branch review's fix wave (2026-12-26):

- **I1 / M4 / M2:** the session refuses, as protocol errors, a live change or truncate of a table
  before its replay's last chunk, a chunk of a table the stream wasn't opened to replay, a chunk
  after a table's last (even once its completion is durable), and a replay chunk from a keyset
  source. A halted table's chunks are still dropped. Fake knobs: `interleave_live_first`,
  `inject_item`, `opened_tables`.
- **M3:** a snapshot set with a truncate carries no rows at all (deletes included).
- **M5:** both connectors' declarations are pinned by unit tests (PG and MySQL).
- **M6:** the `live` filter is tested (`opened_tables`) for a dump and a copy.
- **M7, M8:** the contract's positional requirement and `ReplayChunk.table` documented.
- **Tests added** for a table halted mid-replay and for the start-over of a keyset cursor under a
  replay source.
- **I2 (handed to M21b):** a replayed chunk's events share one `_seq` (D-M21a.5); DA-SRC-43.
- **To M21c:** the held-table and `Unchanged`-in-replay notes.
