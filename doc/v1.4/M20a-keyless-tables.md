---
updated: 2026-12-23
domain: Data Flow
tags: [v1.4, implementation-plan, m20a, changelog, keyless, primary-key, postgres, mysql]
resolves: [DA-SINK-15]
---

# M20a — Tables Without a Primary Key in Changelog Mode — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** close DA-SINK-15's rest in 1.4.0 (Q-M19a-1 deferred it; `doc/v1.4/README.md`). A
changelog pipeline tracks a table without a primary key: each change the stream brings is logged,
in source order, once. The table is never copied: its log starts where the stream first tracked
it (D-M20a.1, Oleksii, 2026-12-23).

**Architecture:**
- **Why a keyless table can't be copied.** The incremental snapshot keeps a chunk consistent with
  the stream by key (Data-Flow Phase 1, step 2c; `pipeline/src/reconcile.rs`):
  - a chunk row whose key a transaction the read didn't see wrote is dropped;
  - a transaction the read saw, which the stream applies after the chunk, is absorbed by the
    keyed upsert.

  Without a key, neither holds: the chunk's `r` rows would duplicate or contradict stream events.
  The alternatives (one long consistent read with the table's events held in memory; chunked
  `r` rows at least once) are recorded under D-M20a.1.
- **Where the key is required today, and what changes:**
  - `TableSchema::new` refuses an empty identifier (`HaltReason::NoIdentifier`). It now accepts
    one: an empty identifier is a **keyless** table (`TableSchema::is_keyless`). The sources
    refuse it in a mirror pipeline, as before, so nothing changes there.
  - `TableChangeLog::validate` refuses a log with no identifier columns. It now accepts one.
  - The mirror's `TableBuffer::new` refuses a keyless schema (defensive: a mirror collapses by
    key).
  - The worker's start never snapshots a keyless table: where its mode would, it streams, with a
    warning; a dump mode stops it. A job's keyless table fails, without being emptied.
  - The sources track a keyless table in a changelog pipeline. On PostgreSQL it needs
    `REPLICA IDENTITY FULL` (or `USING INDEX`): published under the default identity of a table
    without a primary key, or `NOTHING`, its UPDATEs and DELETEs would fail **at the source**. Such
    a table is refused before it reaches the publication.
- **Already key-agnostic** (measured in the spike, below): the changelog buffer (`TableLog`), the
  per-transaction guard, both sinks' appends (an empty recorded key is accepted), and PostgreSQL's
  and MySQL's decoding of full before-images.

**Tech Stack:** Rust 1.100.1. `data-avalanche-core`, `-pipeline`, `-source-pg`, `-source-mysql`,
`-config` (field docs), the docs site. Nothing added. No state format, wire, API or table format
change; no new `HaltReason` variant (D-M20a.4).

**Spec:**
- `doc/specs/Configuration_Specification.md` §9.4 (`write_mode`: "Tables need an identifier, as in
  mirror"), §11.2 (the identifier row), §2 (the glob-found PK-less table): **patched**,
  S-M20a.1–3.
- `doc/specs/Data-Flow.md` Phase 1, Phase 3 (changelog) and the On-Demand Snapshot Flow:
  **patched**, S-M20a.4. Applied 2026-12-23 with Oleksii's approval of the plan.
- Design records: `doc/research/Ghost_Row_Dedup_and_Primary_Keys.md` §3 (D-13.2, "PK-less tables:
  halt"), amended for changelog mode as D-MS.6 decided (`Multi_Sink_Architecture_and_Delta_Lake.md`:
  "Yes, changelog only"); `doc/v1.3/M19a-changelog-core.md` Q-M19a-1;
  `doc/research/Sources_and_Sinks_Expansion.md` §3.2 ("PK-less tables").
- Evidence: the spike below.

## Global Constraints

- **Names and signatures:**
  - `TableSchema::is_keyless(&self) -> bool` (core `schema.rs`): `identifier().is_empty()`.
  - `pub fn table_schema(d: &Described, tables: &Tables, types: &TypeCatalog, keyless: bool)`
    (`source-pg/src/catalog.rs`) and `pub fn plan_table(d: &Described, tables: &Tables,
    tinyint1_as_bool: bool, keyless: bool)` (`source-mysql/src/catalog.rs`). `keyless` is true in
    a changelog pipeline.
  - `pub(crate) fn keyless(&self) -> bool` on `PgConnector` and `MySqlConnector`:
    `self.pipeline.sink.write_mode == WriteMode::Changelog` (the config's `WriteMode`).
  - `pub const KEYLESS_IDENTITY: &str` (`source-pg/src/catalog.rs`, re-exported at the crate
    root), verbatim: `a table without a primary key needs REPLICA IDENTITY FULL or USING INDEX:
    published without it, its UPDATEs and DELETEs fail at the source (ALTER TABLE … REPLICA
    IDENTITY FULL)`.
  - `pub(crate) const KEYLESS_NOT_COPIED: &str` (`pipeline/src/decide.rs`), verbatim: `it has no
    primary key, so it isn't copied: its changelog holds the changes the stream brought since the
    pipeline first tracked it`. It is a start's warning (the worker prefixes `table <t>: `) and a
    job table's error, unprefixed.
  - `pub(crate) const KEYLESS_GAP: &str` (`pipeline/src/decide.rs`), verbatim: `it has no primary
    key, so it isn't copied: its changelog lacks the changes made before this start that the stream
    didn't bring`. A start's warning in place of `KEYLESS_NOT_COPIED` (and of `never`'s gap
    warning) after a gap (the position lost, an orphan adopted, the source changed) or for a table
    added to the stream again (`added` and `tracked_before`), whatever the mode.
  - `pub(crate) const KEYLESS_HALT_CLEARED: &str` (`pipeline/src/decide.rs`), verbatim: `it has no
    primary key, so it isn't copied: its halt is cleared, and its changelog lacks the changes made
    while it was halted`. The error of a job table whose halt the job cleared (S-M20a.5).
  - `Facts::keyless: bool` (`pipeline/src/decide.rs`).
- **Halt codes:** no new variant. A mirror's keyless table: `NO_IDENTIFIER`, as today. A changelog's
  keyless PostgreSQL table without a usable identity: `TABLE_NOT_REPLICABLE` with
  `KEYLESS_IDENTITY` as its reason (the code an `UNLOGGED` table halts with).
- **PostgreSQL identities a keyless table may have:** `relreplident` `f` (FULL) or `i` (USING
  INDEX). `d` (the default, which for a table without a primary key sends nothing) and `n`
  (NOTHING) are refused. A glob-found table is skipped with the reason as its warning; a listed one
  halts. Neither is published: the publication holds the resolved tables only (`worker.rs`,
  `prepare_marked(…, &refs, …)`).
- **The snapshot decision** (`decide`): for a keyless table, a decision to snapshot becomes
  `Stream` (or `Stop` for a dump), with the warning `KEYLESS_NOT_COPIED`. Every other decision
  stands, without a warning. A job's keyless table, in the config or outside it, goes to the job's
  `failed` with `KEYLESS_NOT_COPIED`; a truncating job doesn't empty it. A job that asks for a
  halted keyless table which resolves clears its halt, as for a keyed table (baselined, noted on the
  job), and fails it with `KEYLESS_HALT_CLEARED` (S-M20a.5, final review); after a gap, or added to
  the stream again, the start warns `KEYLESS_GAP` instead of `KEYLESS_NOT_COPIED`.
- **Unchanged:** mirror pipelines (a keyless table skipped when a glob found it, halted
  `NO_IDENTIFIER` when listed); a keyed table in a changelog pipeline; an identifier change halts
  `UNSAFE_DDL` (a keyless table that gains a key included, D-M20a.6); the sinks; the API.
- **Gates** (before each commit): `cargo fmt --all --check`; `cargo clippy --workspace
  --all-targets -- -D warnings`; `cargo clippy -p data-avalanche --features e2e-hooks
  --all-targets -- -D warnings`; `cargo test --workspace`. Task 2's source tests need
  `DATA_AVALANCHE_IT=1` (`test-infra/up.sh`); its E2E runs on PostgreSQL 19 and MySQL 9.7, one at a
  time. Task 3: `cargo xtask docs`, `npm run build` in `docs/`. One commit per task, plus the doc
  commits.

## Review Focus

1. **A rolling upgrade, or a rollback to 1.3.** A 1.3 node can't read a keyless table's cached
   schema: its `TableSchema` decode refuses an empty identifier, so the pipeline's start fails
   there (`StateError` on `table_schemas`), and keeps failing until a 1.4 node owns it or the
   schema document is removed. Not a loss: the stream doesn't advance. Q-M20a-1 decides whether
   tracking is automatic; Task 3's upgrade runbook says what to do either way. Not tested (it needs
   a 1.3 binary).
2. **A changelog pipeline from 1.3 whose globs match keyless tables.** At its first 1.4 start those
   tables, skipped until then, are tracked from that start on (on PostgreSQL only those with a full
   identity), each with the warning. Pinned by the resolve tests (Task 2) and the decide test
   (Task 1); Q-M20a-1.
3. **PostgreSQL's publication must never hold a keyless table without a usable identity**, or the
   application's UPDATEs fail. Pinned by the E2E, which updates such a table while the pipeline
   streams, and by the resolve test. A user who sets the identity back to the default while the
   pipeline runs makes the table's own UPDATEs fail until the next start leaves it out: the docs
   say so (Task 3).
4. **A keyless table that gains a primary key** (or a keyed one that loses it) halts
   `UNSAFE_DDL`, as any identifier change does. A snapshot job then copies it, keyed. Pinned by
   `a_keyless_log_keeps_duplicates_and_halts_when_the_table_gains_a_key`.
5. **Duplicate rows.** Two identical rows inserted, then updated or deleted by one statement: one
   event each, in order. Pinned by the E2E and the worker test.

## Decisions and rulings

- **D-M20a.1 — Stream only (Oleksii, 2026-12-23).** A keyless table is never copied: its log
  starts where the stream first tracked it. Snapshot jobs and dump modes refuse it; the docs say
  how to copy existing rows another way. Considered and rejected:
  - *One consistent read:* the whole table in one long transaction, its stream events held in
    memory until the read ends. Only PostgreSQL can say what the read saw; MySQL would need
    `FLUSH TABLES WITH READ LOCK` (the `RELOAD` privilege the spec dropped). It brings back the long
    transaction Phase 1 removed, and unbounded memory for a busy table.
  - *Chunked, at least once:* `r` rows that may duplicate or contradict stream events. It breaks
    exactly-once (Q-SS-1) for the copy.
- **D-M20a.2 — The schema may be keyless; the mode decides at the source.** `TableSchema` holds an
  empty identifier, and the sources refuse one in a mirror pipeline. The alternative, a second
  constructor, would leave every place that rebuilds a schema from another (a DDL's, the stream's
  scoped schema, the stored form, the fake source's) to pick the right one. The mirror's `TableBuffer::new` refuses a
  keyless schema as a backstop.
- **D-M20a.3 — PostgreSQL: FULL or USING INDEX.** FULL sends the whole old row; USING INDEX the
  index's columns (a user who wants them as the key sets `tables.primary_key`). The refusal reuses
  `TABLE_NOT_REPLICABLE`, which already means "PostgreSQL won't replicate this table as it is".
- **D-M20a.4 — No new halt code.** An older node can't read a new `HaltReason` variant (the
  upgrade runbook's rollback rule), and the existing codes say what is wrong.
- **D-M20a.5 — No sink capability.** Every sink that appends (Delta, the object store) takes a
  keyless log; Kafka (M20c) will write it with a null key. A capability would refuse nothing.
- **D-M20a.6 — An identifier change still halts.** For a keyless table the key matters to no sink
  write, but a sink table records it, and a halt is the existing, documented path. After it, a
  snapshot job copies the table keyed.
- **D-M20a.7 — A start warns per keyless table** where it would have copied it (the first start, a
  table added, a lost position, `always`). Under `always` that is every start: the warning is the
  only sign the table isn't copied.
- **Q-M20a-1 — Track keyless tables automatically, or only when asked?** In a changelog pipeline a
  glob that matches a keyless table tracks it from the upgrade on (Review Focus 2). An opt-in (a
  new `tables` key, a V-rule) would keep 1.3's behaviour until asked, and keep a rollback to 1.3
  safe for pipelines that never opt in. **Decided (Oleksii, 2026-12-23): automatic**, as
  recommended: as D-MS.6 and config §9.4's `changelog` described the mode; the release notes and
  the upgrade runbook call it out, with the rollback step (remove the keyless tables' schema
  documents, or keep 1.4).

## Spec patches (approved and applied 2026-12-23)

- **S-M20a.1** — Configuration §9.4, `write_mode`'s note: "Tables need an identifier, as in
  mirror." becomes "A mirror's tables need an identifier. In `changelog` a table without one is
  tracked keyless: its changes are logged from where the stream first tracked it, and it is never
  snapshotted (`Data-Flow.md` Phase 1)."
- **S-M20a.2** — Configuration §11.2:
  - the identifier row ("Each table has an identifier …"): its check reads "… (mirror; in
    `changelog` a table without one is tracked keyless)";
  - a PostgreSQL row after "Identifier columns ⊆ REPLICA IDENTITY": "A keyless table (changelog)
    has REPLICA IDENTITY FULL or USING INDEX | error → halt table (explicit;
    `TABLE_NOT_REPLICABLE`) / warning + skip (glob-matched) | The default identity of a table
    without a primary key, and NOTHING, make its UPDATEs and DELETEs fail at the source once it is
    published; the table is never published."
- **S-M20a.3** — Configuration §2: "A glob-discovered table with no primary key" becomes "A
  glob-discovered table with no primary key (mirror mode)".
- **S-M20a.4** — Data-Flow:
  - Phase 1, after step 3: "**A keyless table** (changelog mode only) isn't snapshotted: without a
    key a chunk can't be reconciled with the stream (2c). Where its `snapshot_mode` would snapshot
    it, it streams, with a warning, and a dump mode stops it with nothing copied. Its log starts
    where the stream first tracked it."
  - Phase 3, `TableChangeLog`'s `identifier`: "empty for a keyless table".
  - On-Demand Snapshot Flow, step 2: "A keyless table isn't copied: the job fails it, and a
    `truncate` job doesn't empty it."
- **S-M20a.5** (added at the final review, 2026-12-23, approved by Oleksii) — Data-Flow, On-Demand
  Snapshot Flow, step 2: "…the job fails it, clearing its halt if it had one: the table streams from
  the job's start, and its log lacks the changes made while it was halted. A `truncate` job doesn't
  empty it." Without it a halted keyless table had no way back (no job cleared its halt).
- **S-M20a.6** (final review, wave 3, 2026-12-23, approved by Oleksii) — Data-Flow Phase 0 step 2,
  a ‡ note: a table a `dump_*` mode dumped or stopped has no confirmed offset; a start that streams
  it under another mode treats it as added (`initial` snapshots it, `never` warns); kept in
  `dumps.json`, recorded by the start that dumps or stops it, dropped by the first start that
  streams it. And `dumps.json` in the pipeline state layout. Without it a switch from a dump mode
  streamed the table with no snapshot and no warning, missing the changes made while it was stopped.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-core/src/schema.rs` | 1 | `new` accepts an empty identifier; `is_keyless`; `identifier_rules` |
| `crates/data-avalanche-core/src/change_log.rs` | 1 | `validate` accepts a keyless log; `a_log_is_validated` |
| `crates/data-avalanche-pipeline/src/buffer.rs` | 1 | `TableBuffer::new` refuses a keyless schema; its test |
| `crates/data-avalanche-pipeline/src/log_buffer.rs` | 1 | test only |
| `crates/data-avalanche-pipeline/src/decide.rs` | 1 | `Facts::keyless`, `KEYLESS_NOT_COPIED`, `decide` over `by_mode`; its test |
| `crates/data-avalanche-pipeline/src/worker.rs` | 1 | the keyless fact, a job's keyless table failed, `cleared`; two tests |
| `crates/data-avalanche-state/src/tables.rs`, `src/lib.rs` | wave 3 | `dumps.json`: `DUMPS_KEY`, `DumpsDoc`, `PipelineDocs::dumps` / `save_dumps`; two tests (S-M20a.6) |
| `crates/data-avalanche-source-pg/src/catalog.rs`, `src/connector.rs`, `src/lib.rs` | 1, 2 | Task 1: refuse a keyless schema (today's behaviour). Task 2: `keyless`, `KEYLESS_IDENTITY`, the skip; tests |
| `crates/data-avalanche-source-mysql/src/catalog.rs`, `src/schema.rs` | 1, 2 | as PostgreSQL's, without the identity |
| `crates/data-avalanche-source-pg/tests/pg/resolve.rs`, `crates/data-avalanche-source-mysql/tests/mysql/resolve.rs` | 2 | the resolve tests |
| `crates/data-avalanche/tests/e2e/changelog.rs` | 2 | the E2E |
| `crates/data-avalanche-config/src/field_docs.rs`, `docs/src/content/docs/reference/configuration.md` | 3 | `write_mode`, `primary_key`; regenerated |
| `docs/src/content/docs/…` (sink, sources, getting-started, index, halted-table, source-privileges, delivery, upgrade) | 3 | the docs |
| `doc/research/Ghost_Row_Dedup_and_Primary_Keys.md`, `Snapshot_Resumability_and_Consistency.md` | plan | §3 amended; the "PK-less tables already halt" line |
| `doc/specs/Configuration_Specification.md`, `doc/specs/Data-Flow.md` | plan | S-M20a.1–4, after approval |
| `doc/v1.4/M20a-keyless-tables.md`, `doc/v1.4/README.md` | plan | this plan; the index row |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | merge | DA-SINK-15 ✅, a dated section (its own gap PR) |

## Verification (where the code came from)

Replayed 2026-12-23 in a scratch worktree detached at `origin/main` (`d7cac52`), nothing
committed; Tasks 1 and 2 applied together:
- **The finding that shaped Task 1:** with the schema keyless and the worker's decision changed, a
  keyless table's flush failed in the writer with `InvalidChangeSet: "a change log with no
  identifier columns"` (`TableChangeLog::validate`), which ends the worker. Lifting that check made
  the worker test pass.
- **Unit and worker tests** (hermetic): core `schema` 18 and `change_log` 17 passed; the pipeline's
  `keyless` filter 5 passed (`decide`, `buffer`, `log_buffer`, two `worker` tests); the PostgreSQL
  catalog's 17.
- **Source integration tests** (`DATA_AVALANCHE_IT=1`, test-infra's PostgreSQL 19 and MySQL 9.7):
  the `resolve` tests, 8 of 8 on each, the new one included.
- **Workspace gates:** fmt clean; `cargo test --workspace` 2,083 passed, 0 failed (main's 2,077
  plus the new tests). Clippy flagged `[b'f', b'i']` (`byte_char_slices`): the test loops over
  `*b"fi"` and `*b"dn"`. Both clippy runs are then clean.
- **The E2E** `changelog::a_keyless_table_is_logged_from_the_stream_on`, with the two changelog
  scenarios beside it: 3 of 3 on PostgreSQL 19 (35 s) and 3 of 3 on MySQL 9.7 (34 s). On
  PostgreSQL the `UPDATE` of the keyless table without a full identity succeeded while the pipeline
  streamed: it isn't published.
- **Not replayed:** the docs (Task 3) and the spec patches.

## Tasks

### Task 1: A keyless table — the core takes it, the worker never copies it

**Files:**
- Modify: `crates/data-avalanche-core/src/schema.rs` (`TableSchema::new` and its doc, after
  `identifier()`, the test `identifier_rules`)
- Modify: `crates/data-avalanche-core/src/change_log.rs` (`TableChangeLog::validate` and its doc,
  `a_log_is_validated`)
- Modify: `crates/data-avalanche-pipeline/src/buffer.rs` (`TableBuffer::new`, the tests),
  `src/log_buffer.rs` (tests), `src/decide.rs`, `src/worker.rs`
- Modify: `crates/data-avalanche-source-pg/src/catalog.rs` (`table_schema`),
  `crates/data-avalanche-source-mysql/src/catalog.rs` (`plan_table`): refuse a keyless schema with
  `NoIdentifier` right after `TableSchema::new`, so the sources keep today's behaviour until Task 2

**Interfaces:**
- Produces: `TableSchema::is_keyless`, `Facts::keyless`, `KEYLESS_NOT_COPIED` (Global
  Constraints). Task 2 relies on a keyless schema passing `TableSchema::new` and on the worker never
  snapshotting it.

- [ ] **Step 1: Write the failing tests.**
  - **core `schema.rs`, `identifier_rules`:** its first line, `halt(cols(), &[]) == NoIdentifier`,
    becomes: `TableSchema::new(t(), cols(), vec![])` is `Ok` and `is_keyless()`, and a JSON round
    trip (`serde_json::to_string`, `from_str`) gives it back equal.
  - **core `change_log.rs`, `a_log_is_validated`:** `ok()` with `identifier.clear()` validates.
  - **`buffer.rs`, `a_mirror_buffer_refuses_a_keyless_table`:** `TableBuffer::new` of `schema()`
    without its identifier is `Err(HaltReason::NoIdentifier)`.
  - **`log_buffer.rs`, `a_keyless_log_keeps_duplicates_and_halts_when_the_table_gains_a_key`:** a
    `TableLog` of `table()` without its key applies `insert(1, "a", 1)` and `insert(1, "a", 2)`;
    then `set_schema(table())` is `AccumulatorError::Halt` with `UnsafeDdl { detail: "the
    identifier changed" }`.
  - **`decide.rs`, `a_keyless_table_is_never_snapshotted`:** with `keyless: true` (`facts` sets
    `keyless: false`):

    | mode | plan | facts (tracked, in progress, sink has it, added) | decision | warning |
    |---|---|---|---|---|
    | Initial | FIRST | new (f, f, f, f) | Stream | `KEYLESS_NOT_COPIED` |
    | Initial | LOST | known (t, f, t, f) | Stream | `KEYLESS_NOT_COPIED` |
    | Always | RESUME | known | Stream | `KEYLESS_NOT_COPIED` |
    | DumpAlways | FIRST | new | Stop | `KEYLESS_NOT_COPIED` |
    | DumpInitial | FIRST | new | Stop | `KEYLESS_NOT_COPIED` |
    | Initial | RESUME | known | Stream | none |
    | Never | FIRST | new | Stream | none |

  - **`worker.rs`**, beside the changelog tests; a helper `fn keyless(name) -> TableSchema`,
    `schema(name)`'s columns with no identifier:
    - `a_keyless_table_streams_without_a_snapshot`: `World::with(vec![keyless("a")])`, 3 rows
      loaded, `changelog("mode: initial, chunk_size: 2")`. One transaction inserts `row(4, "x")`
      twice and deletes `row(4, "x")`. After `streamed`: `events` is `[("I", 4), ("I", 4), ("D",
      4)]`; `table_snapshot(a)` is `None`; exactly one warning contains `KEYLESS_NOT_COPIED`, and
      it starts `table public.a: `.
    - `a_job_fails_a_keyless_table_without_emptying_it`: `World::with(vec![keyless("a"),
      schema("b"), keyless("c")])`, `started(&["a", "b"])`, `b` holds 2 rows, `c` is
      `outside_config`. A truncating job (`p~job1`) asks for `a`, `b` and `c`; the run waits until
      `b`'s log holds 3 events, then `streamed`. Then: `a`'s log is empty (no `T`, no `r`); the
      job's `a` and `c` are `Failed` with `KEYLESS_NOT_COPIED`, and `c` has no log; `b`'s ops are
      `["T", "r", "r"]` and its job table `Running` (the controller ends it, as in
      `a_job_snapshots_a_streamed_table_again_from_scratch`).

- [ ] **Step 2: Run them to see them fail.**
  `cargo test -p data-avalanche-core --lib schema change_log`, `cargo test -p
  data-avalanche-pipeline --lib keyless`. Expected: compile errors (`is_keyless`,
  `Facts::keyless`, `KEYLESS_NOT_COPIED` don't exist), then, once they exist, the assertions fail
  until the code below.

- [ ] **Step 3: Implement.**
  - `TableSchema::new` drops the empty-identifier check; its doc says an empty identifier is a
    keyless table, which only a changelog pipeline tracks (the source refuses one otherwise).
    `is_keyless` after `identifier()`.
  - `TableChangeLog::validate` drops "a change log with no identifier columns"; its doc's first
    bullet goes. `TableChangeSet::validate` keeps its check: a mirror's set has a key.
  - `TableBuffer::new` returns `Err(HaltReason::NoIdentifier)` for a keyless schema, first.
  - The sources: `if schema.is_keyless() { return Err(HaltReason::NoIdentifier) }` after
    `TableSchema::new` in `table_schema` and `plan_table`. Task 2 makes it depend on `keyless`.
  - `decide.rs`: today's body becomes `fn by_mode`; `decide` maps its `Snapshot { dump, .. }` for
    a keyless table to `Stop` (dump) or `Stream`, with `Some(KEYLESS_NOT_COPIED.to_owned())`, and
    passes every other result through.
  - `worker.rs`, the start:
    - `Facts { …, keyless: now.is_keyless() }`; a keyless table's decision is `decide`'s, ahead of
      the `asked` and `running` branches.
    - `cleared` leaves out a keyless table (`resolved_tables.get(t).is_some_and(|s|
      !s.is_keyless())`).
    - right after `failed` is declared: every resolved keyless table that `asked` or `running`
      holds goes to `failed` with `KEYLESS_NOT_COPIED`;
    - in the loop over `described.tables` (copies outside the config), a keyless schema goes to
      `failed` with `KEYLESS_NOT_COPIED` and `continue`s, before its sink table is ensured.

- [ ] **Step 4: Run them to see them pass.** The same commands. Expected: core 18 (`schema`) and 17
  (`change_log`); the pipeline's `keyless` filter 5. Then the gates.

- [ ] **Step 5: Commit.**
  `feat(pipeline): a keyless table is logged, never copied (DA-SINK-15)`.

### Task 2: A changelog pipeline tracks a keyless table

**Files:**
- Modify: `crates/data-avalanche-source-pg/src/catalog.rs` (`KEYLESS_IDENTITY` after
  `UNLOGGED`; `table_schema`'s signature, doc and the keyless check; the tests' `schema_of`, a
  `changelog_schema_of`, the new test), `src/connector.rs` (`keyless`, the call in `described`,
  the `NotReplicable` skip in `resolve_tables` and its doc), `src/lib.rs` (the re-export)
- Modify: `crates/data-avalanche-source-mysql/src/catalog.rs` (`plan_table`'s signature, doc, the
  check; `keyless`; the call in `described`), `src/schema.rs` (the call in `current`)
- Modify: `crates/data-avalanche-source-pg/tests/pg/resolve.rs`,
  `crates/data-avalanche-source-mysql/tests/mysql/resolve.rs` (the new tests; MySQL's
  `plan_table` call at line 153 gains `false`)
- Modify: `crates/data-avalanche/tests/e2e/changelog.rs` (the module doc, `Source` imported, the
  E2E)

**Interfaces:**
- Consumes: Task 1's `is_keyless` and the worker's keyless handling.
- Produces: `table_schema(…, keyless)`, `plan_table(…, keyless)`, `KEYLESS_IDENTITY` (Global
  Constraints).

- [ ] **Step 1: Write the failing tests.**
  - **PostgreSQL catalog, `a_keyless_table_needs_a_changelog_pipeline_and_a_full_identity`:**
    `orders(identity)` with `primary_key` cleared:
    - mirror (`schema_of`, `keyless: false`): `f` → `NoIdentifier`;
    - changelog (`changelog_schema_of`, `keyless: true`): `*b"fi"` → `Ok`, `is_keyless()`;
      `*b"dn"` → `NotReplicable { reason: KEYLESS_IDENTITY }`;
    - changelog, `orders(b'd')` with its key: identifier `["id"]`.
  - **PostgreSQL resolve (IT), `a_changelog_pipeline_tracks_a_keyless_table_with_a_full_identity`:**
    tables `log_full` (`REPLICA IDENTITY FULL`), `log_plain`, `plain`, all `(msg text)`; include
    `["log_*", "plain"]`.
    - With `p.sink.write_mode = WriteMode::Changelog`: tables `[log_full]`, keyless; halted
      `[(plain, NotReplicable { reason: KEYLESS_IDENTITY })]`; skipped `[(log_plain,
      KEYLESS_IDENTITY)]`.
    - The same pipeline in mirror mode: no table; halted `[(plain, NoIdentifier)]`; 2 skipped.
  - **MySQL resolve (IT), `a_changelog_pipeline_tracks_a_keyless_table`:** `order_log` and `audit`
    `(msg TEXT)`, include `["order*", "audit"]`, changelog: tables `[audit, order_log]`, both
    keyless; nothing halted or skipped.
  - **E2E, `changelog::a_keyless_table_is_logged_from_the_stream_on`:** tables `items` and `plain`
    `(id bigint, doc text)`, `plain` holding `(1, 'a')`; `snapshots: { mode: initial }`,
    `write_mode: changelog`. On PostgreSQL `items` gets `REPLICA IDENTITY FULL`.
    - Before the start: `items` holds `(1, 'before'), (2, 'before')`.
    - Streaming: insert `(3, 'x')` twice in one statement; `UPDATE … WHERE id = 3`; `DELETE …
      WHERE id = 1`; `TRUNCATE items`; insert `(4, 'after')`; on PostgreSQL `UPDATE plain SET doc =
      'b'`, which would fail if `plain` were published.
    - Then: the ops, in `_seq` order, are `["I", "I", "U", "U", "D", "T", "I"]`, and the ids (the
      `T` left out) `[3, 3, 3, 3, 1, 4]`: the rows from before weren't copied. `items` has no
      snapshot document. On PostgreSQL `plain` has no table in the lake.

- [ ] **Step 2: Run them to see them fail.**
  - `cargo test -p data-avalanche-source-pg --lib catalog`: compile errors (`table_schema`'s
    arity, `KEYLESS_IDENTITY`).
  - `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-pg --test pg resolve`, and `-p
    data-avalanche-source-mysql --test mysql resolve`: the new tests fail (the keyless tables are
    skipped or halted `NO_IDENTIFIER`).
  - The E2E fails waiting for the events: `items` isn't tracked.

- [ ] **Step 3: Implement.**
  - PostgreSQL `table_schema(…, keyless)`: after `TableSchema::new`, a keyless schema returns
    `NoIdentifier` unless `keyless`, then `NotReplicable { reason: KEYLESS_IDENTITY }` unless
    `relreplident` is `f` or `i`. The doc names the rule. `resolve_tables` skips `Err(NotReplicable
    { reason }) if !explicit` with `reason` as the warning (a glob-found unlogged table never
    reaches it: `select` skips those first). Its doc names both skips.
  - MySQL `plan_table(…, keyless)`: the check depends on `keyless`. The binlog's full row images
    (`binlog_row_image = FULL`, required) carry a keyless table's rows whole, so there is no other
    rule.
  - `keyless()` on both connectors; every call of `table_schema` and `plan_table` passes it.

- [ ] **Step 4: Run them to see them pass.**
  - The catalog test; the resolve tests, 8 of 8 on each source.
  - The E2E: `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche --features
    e2e-hooks --test e2e -- --test-threads=1 changelog::`, with `DATA_AVALANCHE_E2E_SOURCE=postgres`,
    then `mysql`: 3 of 3 on each.
  - Then the gates.

- [ ] **Step 5: Commit.**
  `feat(source): a changelog pipeline tracks a table without a primary key (DA-SINK-15)`.

### Task 3: The docs

**Files:**
- Modify: `crates/data-avalanche-config/src/field_docs.rs` (`sink.write_mode`,
  `tables.primary_key.*`); regenerate with `cargo xtask docs`
  (`docs/src/content/docs/reference/configuration.md`)
- Modify, in `docs/src/content/docs/`: `configuration/sink.md` (Changelog mode),
  `configuration/sources.md` (PostgreSQL's "Each table", MySQL's "Tables"), `getting-started.md`,
  `index.md`, `runbooks/halted-table.md`, `runbooks/source-privileges.mdx`,
  `architecture/delivery.md`, `runbooks/upgrade.md`

- [ ] **Step 1: The field docs.**
  - `sink.write_mode`: append "In `changelog` a table without a primary key is tracked too, from
    the stream on: it isn't copied."
  - `tables.primary_key.*`: append "A changelog pipeline doesn't need one: a table without a key is
    logged, not copied."
  - `cargo xtask docs`; the workspace test that compares the reference page passes.

- [ ] **Step 2: The pages.**
  - **`sink.md`, Changelog mode:** a paragraph "Tables without a primary key": a changelog
    pipeline logs them, from the moment the stream first tracks the table: their existing rows
    aren't copied (a snapshot can't line a copied row up with the stream without a key), a start
    that would copy one warns, and a snapshot job fails it. Copying the existing rows is the
    user's (for example an `INSERT … SELECT` into the lake's table before the pipeline starts, or a
    one-off export). On PostgreSQL such a table needs `REPLICA IDENTITY FULL`; without it the table
    is skipped (a pattern matched it) or halted (`TABLE_NOT_REPLICABLE`), and never published. A
    table that gains a key later halts `UNSAFE_DDL`; a snapshot job then copies it.
  - **`sources.md`:** PostgreSQL's "Each table" gains "in a changelog pipeline, a table without a
    key instead needs `REPLICA IDENTITY FULL`"; its sentence on a keyless table a pattern matches
    names mirror mode. MySQL's "Tables": "Each table needs a primary key or a `tables.primary_key`
    override, except in a changelog pipeline."
  - **`getting-started.md`, `index.md`, `source-privileges.mdx`, `delivery.md`:** each place that
    says every table needs a key adds "in mirror mode; see [Changelog mode]" (`index.md`'s "Tables
    without a primary key" bullet: "replicate with a `tables.primary_key` override, or as a changelog
    from the stream on").
  - **`halted-table.md`:** `NO_IDENTIFIER`'s fix adds "or run the table in a changelog pipeline";
    `TABLE_NOT_REPLICABLE`'s row names the keyless case and its fix (`ALTER TABLE … REPLICA IDENTITY
    FULL`, then resume).
  - **`upgrade.md`:** a section "From 1.3 to 1.4: tables without a primary key": a changelog
    pipeline whose patterns match a keyless table tracks it after the upgrade (Q-M20a-1), with a
    warning; on PostgreSQL only with `REPLICA IDENTITY FULL`. Rolling back to 1.3: a 1.3 node can't
    read such a table's cached schema, so the pipeline doesn't start there; exclude the tables,
    then remove their schema documents (under the pipeline's state location, `schemas/`), before
    going back.

- [ ] **Step 3: Check.** `npm run build` in `docs/` (33 pages, no broken link); the gates.

- [ ] **Step 4: Commit.** `docs: tables without a primary key in changelog mode (DA-SINK-15)`.

## After the last task

- **Pause** for the whole-branch review (CLAUDE.md).
- **After its fixes:** push, open the PR (`1.4.0 M20a: tables without a primary key in changelog
  mode`), and don't merge.
- **At the merge:** the tracker's section marks DA-SINK-15 ✅.

## Deviations during execution

- **No failing-first runs in Tasks 1 and 2.** Neither task ran its new tests red before the
  implementation. Accepted by ruling: the spike's failing runs are Task 1's red evidence, and
  Task 2's reviewer judged that each new test fails on `main`.
- **Task 2: the mirror's halt order.** The mirror's keyless refusal first moved before
  `TableSchema::new`. The review flagged that this changed `main`'s halt order, so it was restored
  exactly (a reserved-name collision first, then `NO_IDENTIFIER`): fix `658e58b`.
- **Final review: a halted keyless table had no way back.** Snapshot jobs skipped keyless tables, so
  nothing cleared such a table's halt. S-M20a.5 (approved, Data-Flow On-Demand step 2) lets a job
  clear it without a copy: the table is baselined and streams from the job's start, and the job
  fails it with `KEYLESS_HALT_CLEARED`. The same review found that the start's warning after a gap
  overstated the log: `KEYLESS_GAP` replaces it there. A keyless `dump_*` table is no longer listed
  `copied` (nothing was copied).
- **Task 3 docs, fix round:** the identity-reset hazard, the jobs and dumps, and the upgrade wording
  were added.
- **Fix wave: a source change didn't reposition a keyless table.** `commit_empty` returned
  `Ok(false)` for an empty identifier, so after a failover a changelog's keyless table kept its
  marker on the old server, and the guard skipped the new server's changes below it (DA-SRC-20).
  A changelog's log needs no key: the marker-only log is now committed under the empty
  identifier, and `Ok(false)` (with its warning) is a mirror's only. No spec change: the spec
  already repositions every table the lake holds (DA-SRC-20/32). Pinned by
  `a_source_change_repositions_a_keyless_log`.
- **Fix wave 2: the remaining minors (Oleksii, 2026-12-23: fix all).** A restart after a crash
  between a keyless halt's clear and the job's record fails the table with `KEYLESS_HALT_CLEARED`
  (the job's noted `from_halt` keeps the text), not `KEYLESS_NOT_COPIED`. `KEYLESS_IDENTITY` now
  names `USING INDEX` beside `FULL` (the Global Constraint's text is amended; the check already
  accepted both). Tests pin what was already so: a keyless log's reposition on both sinks, a USING
  INDEX keyless table on PostgreSQL, the skipped tables' reasons, and MySQL's mirror halt order.
  The docs' keyless links point at `#tables-without-a-primary-key`, the halt table names
  `USING INDEX`, and the identity-reset sentence says what the restart does. Investigated, not
  fixed (a ruling is needed): a `dump_*` table switched to `initial` or `never` streams on with no
  snapshot and no warning, though the changes made while it was stopped never reached the sink
  (keyed tables too, both sources; outside M20a).
- **Fix wave 3: a switch from a dump mode (Oleksii, 2026-12-23: a new `dumps.json`).** The defect
  wave 2 found is fixed by S-M20a.6. A new per-pipeline document, `dumps.json` (`DumpsDoc`, in
  `data-avalanche-state`'s `tables.rs`), names the tables a `dump_*` mode dumped or stopped. The
  start records them, drops each one that streams from it, and writes the set before the
  checkpoint (after the snapshot requests), only when it changed. `Facts::dumped` makes such a
  table count as added under a mode that streams it: `initial` snapshots it, `never` warns `the
  table was copied by a dump mode and not streamed since`, and a keyless one is warned
  `KEYLESS_GAP`. Under a dump mode it changes nothing. A new file, not a field: every existing
  document is `deny_unknown_fields`, and a 1.3 node never reads the new file, so a rollback still
  works. A table switched from a dump mode before the upgrade isn't caught (the upgrade runbook
  says so). Pinned by four worker tests and two `decide` tests.
