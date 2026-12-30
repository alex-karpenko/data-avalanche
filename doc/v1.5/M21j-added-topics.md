---
updated: 2026-12-30
domain: Architecture
tags: [v1.5, implementation-plan, m21j, kafka-source, table-discovery, snapshots]
resolves: [DA-SRC-45, DA-SRC-46]
---

# M21j — Topics Created After the Start — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the first milestone of 1.5.1 (Oleksii, 2026-12-30: "let's plan fix of DA-SRC-45 and five
Kafka tests gaps"; the tests are M21k). 1.5.1 is built on `main`, which carries nothing past 1.5.0. A running Kafka pipeline reads a topic created after its
start, without a restart. And a gap this plan's probe found on the way:
- **DA-SRC-45** (🟢, §113.1): a topic created after the start is read only from the next start.
- **DA-SRC-46** (new, 🟡): under `snapshots.mode: never`, the default, a topic new to a pipeline
  that already has a checkpoint is assigned at offset 0. If retention has deleted its first
  messages the stream loses its position: the whole pipeline stops with
  `KAFKA_OFFSET_OUT_OF_RANGE`, again at every start (or, under `re_snapshot`, reads every topic
  again). If none are deleted, the start warns and records a `table.gap` event that the table's
  "changes before now are missing", though the stream reads every one of them.

**Architecture:**
- **The source is asked** (`SourceConnector::added_tables(known)`): the tables the patterns select
  that the last start didn't resolve, and that a start would track or halt. The default names none.
  The Kafka source lists the cluster's topics and resolves the unknown ones alone.
- **The session asks at each heartbeat**, beside its reads of `retained` and `detail`. Once tables
  are named and no transaction is open, it flushes, waits until that is durable and ends
  (`End::Added`).
- **The worker runs Phase 0 again** (`take_added`), as it does after a lost position. Phase 0
  already takes a new table: its schema, its sink table, its snapshot by mode. The others resume at
  the checkpoint. A copy that was running resumes at its cursor.
- **The Kafka stream reads a topic its checkpoint doesn't name from its oldest message**, and
  `prepare` no longer calls such a table `added`.

**Tech Stack:** Rust 1.101, no new dependency. Astro Starlight in `docs/`.

**Spec:**
- `doc/specs/Data-Flow.md`: Phase 0 (the resolved table set), Phase 2c (Kafka). **Patched** by
  S-M21j.1–3, `doc/specs/Configuration_Specification.md` by S-M21j.4, on approval.
- `doc/research/Sources_and_Sinks_Expansion.md` §7.0 (the limit).
- The gap tracker: DA-SRC-45 (§86.1, §113.1).
- Evidence: V1–V7 below.

## Global Constraints

- **No restart of the pod or of the worker**, no reconnect counted
  (`data_avalanche_source_reconnects_total`), no lease change.
- **A topic that can't be described yet is never named**: created, but with no message and no
  registered schema. Naming it would run the start again at every heartbeat.
- **The start runs again once per batch of tables**, not once per heartbeat: `known` holds every
  table the last start resolved, the halted ones among them.
- **A rerun copies nothing twice**: `always` and `dump_always` don't copy a table the last start had.
- **No new config key, V-rule, halt code, metric, event kind or persisted field.** A 1.5 node reads
  every document this writes.
- **Databases don't change** (Q-M21j-1): `PgConnector` and `MySqlConnector` keep the default.

## Review Focus

1. **An empty topic must not cause a restart loop.** Debezium creates a topic just before its first
   message, and a heartbeat can fall between. Pinned:
   `an_added_topic_is_named_once_it_gives_a_schema`.
2. **`snapshots.mode: always`.** Every Phase 0 copies every table under it, so a plain rerun would
   copy the whole pipeline for one new topic. Pinned:
   `always_copies_only_the_added_table_at_a_rerun`.
3. **A paused pipeline** must stay parked. Pinned:
   `an_added_table_waits_for_a_resume_and_outlives_a_failed_look`.
4. **A new topic whose first messages expired** must not stop the pipeline. Pinned:
   `a_new_topic_whose_first_messages_expired_streams_from_its_oldest`.
5. **A partition missing from a topic the checkpoint names** isn't new: it stays at offset 0, so
   what expired there is still reported as a loss. Pinned by the standing
   `an_offset_retention_deleted_is_out_of_range`; the reviewer checks `KafkaStream::open` tells the
   two apart by topic, not by partition.

## Decisions and rulings

- **D-M21j.1 — A rerun of Phase 0, not a table added to a live session (Claude).** Phase 0 holds
  every rule for a new table (mode, keyless, halts, the sink table, a wiped state), and the worker
  already reruns it mid-run. Adding a table inside a session would need a second copy of those
  rules. Cost: the pipeline's other tables pause for a flush and a start (seconds), at most once a
  heartbeat while new topics keep appearing.
- **D-M21j.2 — A trait method with a default, not a field of `RescanReport` (Claude).** The rescan
  runs hourly by default and only on the tables it is given; topics are looked for at the
  heartbeat, as added partitions are (DA-SRC-45's own proposal).
- **D-M21j.3 — A look that fails is a log line (Claude).** The next heartbeat looks again. Whether
  the brokers answer is the watchdog's business (`retained`), and the partition look does the same.
- **D-M21j.4 — `always` means the pipeline's start (Claude).** At a rerun a table the last start
  had is decided as under `initial` (`dump_always`: as under `dump_initial`): a finished copy
  isn't repeated and a running one resumes.
- **D-M21j.5 — A Kafka table is never `added` (Claude).** `Prepared::added` says "their changes
  before now never reached the stream", which is true of a PostgreSQL publication and false of a
  topic. The Kafka source leaves it empty, so `never` neither warns nor records a gap.
- **D-M21j.6 — No event of its own (Claude).** The log says which tables were found; the pipeline's
  page lists them, and a copy shows its progress there. A new event kind would need a rolling-upgrade
  rule for a line nobody acts on.

### Questions, answered (Oleksii, 2026-12-30: both as recommended)

- **Q-M21j-1 — Only Kafka, or PostgreSQL and MySQL too?** They also resolve their tables only at
  start. **Recommended: Kafka only.** Online schema-change tools (gh-ost, pt-online-schema-change)
  create short-lived copies such as `_orders_new`; under a pattern like `public.*` each would be
  copied to the lake as soon as it appeared. A topic is rarely created by accident. The docs gain
  the databases' limit, which no page states today.
- **Q-M21j-2 — Under `never`, where does a new topic start?** **Recommended: at its oldest retained
  message**, which is what 1.5.0 does when nothing has expired. A topic that appears while the
  pipeline runs is all new changes. The other way (its end) would lose what was written in the up
  to 60 s before the topic is found. The cost: a long-lived topic added to `tables.include` later
  is read whole, though the mode says `never`. The first start still begins at each partition's end.

## Spec patches (approved by Oleksii, 2026-12-30; applied in the spec commit after the plan's)

- **S-M21j.1 — Data-Flow, Phase 0, after "Each time table set changes against current publication
  set, publication should be updated to reflect actual set."** Add the paragraph:
  > A source may also find tables while it streams (Kafka: topics created since). At each heartbeat
  > it names the selected tables the last start didn't resolve and a start would now track or halt.
  > The session then makes everything read durable and ends, and Phase 0 runs again: it takes the
  > new tables as any start does, and the others go on from the checkpoint. `always` and
  > `dump_always` copy at the pipeline's start only: at this rerun they don't copy a table the last
  > start had. A paused pipeline doesn't look. A database's tables are resolved at start alone.
- **S-M21j.2 — Data-Flow, Phase 2c, the consumer's outline.**
  - "(a partition the position doesn't name: offset 0)" becomes "(a topic the position doesn't
    name: its oldest message; a partition it lacks in a topic it names: offset 0)".
  - "each heartbeat: the cluster's metadata; a partition added to a topic is assigned from offset 0
    (a manually assigned consumer is told of none)" gains "; a topic added since the start is named
    to the pipeline (Phase 0) once it holds a message or a registered schema".
- **S-M21j.3 — Data-Flow, Phase 2c, Schemas.** "The tables are resolved at start, so a topic created
  later is read from the pipeline's next start (a restart)." becomes "A topic created after the start
  is found at a heartbeat (Phase 0). Under `never` a topic new to the checkpoint is read from its
  oldest message: none of its changes is missing, so nothing is warned of."
- **S-M21j.4 — Configuration §9.2.3, `heartbeat`.** "How often the stream looks for partitions added
  to its topics" becomes "How often the pipeline looks for topics created since its start and
  partitions added to its topics".
- **S-M21j.5 — Data-Flow, Phase 2c, "At start"** (the whole-branch review, approved 2026-12-30): a
  halted table's partitions aren't checked; when a snapshot job brings it back, an offset before the
  log's start is no error.
- **S-M21j.6 — Data-Flow, Phase 2c, Schemas** (the same): a topic the pipeline's own Kafka sink
  writes for one of its tables is never a table when source and sink share a broker (as V-169).

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-core/src/source.rs` | 1 | `SourceConnector::added_tables`, its default |
| `crates/data-avalanche-testkit/src/fake_source.rs` | 1 | `look_for_tables`, `Method::AddedTables`, `added_tables` |
| `crates/data-avalanche-pipeline/src/session.rs` | 1 | `Core::known`, `End::Added`, the heartbeat's look |
| `crates/data-avalanche-pipeline/src/worker.rs` | 1 | `phase_0`, `start`, `take_added`; the modes at a rerun; three tests |
| `crates/data-avalanche-pipeline/src/test_support.rs` | 1 | `known` in `World::core` |
| `crates/data-avalanche-source-kafka/src/connector.rs` | 2 | `added_tables`, `Live::selects`; `prepare` names none `added` |
| `crates/data-avalanche-source-kafka/src/stream.rs` | 2 | a new topic's partitions at their oldest message |
| `crates/data-avalanche-source-kafka/src/tests.rs` | 2 | two tests |
| `crates/data-avalanche/tests/e2e/kafka_source.rs` | 2 | `topics_created_after_the_start_are_read_without_a_restart` |
| `crates/data-avalanche-config/src/field_docs.rs`, the generated reference | 3 | the heartbeat's text (`cargo xtask docs`) |
| `docs/src/content/docs/{configuration/kafka-source.md,limitations.md,architecture/snapshots.md}` | 3 | below |
| `doc/research/Sources_and_Sinks_Expansion.md`, `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md` | 3 | §7.0; the new section; the row |
| `doc/specs/{Data-Flow,Configuration_Specification}.md` | spec | S-M21j.1–6, after approval |

## Verification (where the code came from)

Replayed on 2026-12-30 in a scratch worktree at `origin/main` (`f4dccb7`), against test-infra's Kafka
4.4, PostgreSQL 19, MySQL 9.7 and RustFS.

- **V1, the probe behind DA-SRC-46** (on `f4dccb7`, unchanged code): a checkpoint that names one
  topic, a second topic with three messages. `prepare` → `Resume`, `added: [public.new]`; the
  stream's first items are the second topic's messages 0, 1 and 2. With messages 0 and 1 deleted
  (`delete_records`): `PositionUnreachable … AutoOffsetReset (Local: No offset to automatically
  reset to)`.
- **V2, the worker:** the pipeline crate's unit tests, 400 passed, the three new ones among them.
- **V3, each part taken away:** the rerun's modes → `always_copies_only_the_added_table_at_a_rerun`
  fails; the two pause checks → `an_added_table_waits_for_a_resume_and_outlives_a_failed_look`
  fails; `known` not updated → that and `a_table_added_while_streaming_is_taken_without_a_restart`
  fail.
- **V4, the Kafka source:** its tests against the broker, 73 passed, the two new ones among them.
- **V5, the E2E scenario:** passed on PostgreSQL 19 (19.8 s) and on MySQL 9.7 (12.8 s).
- **V6, the gates:** `cargo fmt --all --check`, `cargo xtask docs`, clippy on the workspace and with
  `e2e-hooks`, both without a warning; `cargo test --workspace`: 2,531 passed, none failed.
- **V6a, under load** (M21k's runs, on this code, PostgreSQL 19): a pipeline started before its four
  topics existed logged them 5 s later (`heartbeat: 5s`) and read all 20,000 rows, no restart.
- **V7, the spec patches:** each old text occurs once in its spec.

## Tasks

### Task 1: The worker takes a table its source gained

**Files:** `core/src/source.rs`, `testkit/src/fake_source.rs`, `pipeline/src/{session,worker,test_support}.rs`.

**Interfaces — Produces:**
```rust
// SourceConnector (core)
async fn added_tables(&self, _known: &BTreeSet<TableRef>) -> Result<Vec<TableRef>, SourceError> { Ok(vec![]) }
// FakeSource (testkit): off by default, so every standing test keeps a database's behaviour
pub fn look_for_tables(&self);           // Method::AddedTables takes faults
// pipeline
enum End { Exit(Exit), Source(SourceError), Added(Vec<TableRef>) }
Core { pub known: BTreeSet<TableRef>, .. } // resolved.tables ∪ resolved.halted of the last Phase 0
pub(crate) async fn start(core: &mut Core, lost: Option<Checkpoint>) -> Result<(), WorkerError>; // unchanged signature
async fn take_added(core: &mut Core) -> Result<(), WorkerError>;
async fn phase_0(core: &mut Core, lost: Option<Checkpoint>, rerun: bool) -> Result<(), WorkerError>;
```

- [ ] **Step 1: Write the failing tests** in `worker.rs`, over a `run_looking` helper (`run` with
  `look_for_tables()` and `worker.core.settings.heartbeat = 5 ms`; its driver gets the
  `WorkerHandle`):
  - `a_table_added_while_streaming_is_taken_without_a_restart` (`mode: initial`): `a` streams; `b`
    is created with rows 1–3; once `b` is in `status.tracked`, row 9 is committed to it. Asserts:
    `ids("a") == [1, 2, 3]`, `ids("b") == [1, 2, 3, 9]`, `reads(a)` unchanged,
    `prepares().len() == 2` and still 2 after 50 ms, `reconnects == 0`.
  - `always_copies_only_the_added_table_at_a_rerun` (`mode: always`): `ids("b") == [1, 2, 3]`,
    `reads(a)` unchanged.
  - `an_added_table_waits_for_a_resume_and_outlives_a_failed_look`: paused, `b` created, 50 ms
    later `prepares().len() == 1`; one `Transient` fault on `Method::AddedTables`; resumed, `b` is
    tracked, `reconnects == 0`.
- [ ] **Step 2: Run them.** `cargo test -p data-avalanche-pipeline --lib -- added always_copies`.
  Expected: no `added_tables` in the trait (a compile error); with the trait and the fake alone, the
  three time out waiting for `b`.
- [ ] **Step 3: Implement.**
  - `session.rs`: `added_read: JoinSet<Result<Vec<TableRef>, SourceError>>`, spawned in
    `heartbeat()` when it is empty and the pipeline isn't paused, with a clone of `core.known`; its
    `select!` arm after `detail_read`'s. A named list goes into `added: Vec<TableRef>`; a failure is
    `tracing::warn!("looking for tables added to the source: {e}")`. In `event_loop`, after the
    draining check and before the pause check: `!added.is_empty() && !core.pause &&
    !acc.in_transaction()` → `flush`, `until_durable`, `End::Added`.
  - `worker.rs`: `run` answers `End::Added` with an `info` line naming the tables, `attempt = 0`,
    `contended_since = None`, `take_added(core).await?`, `continue`. In `phase_0`, when `rerun` and
    `core.known` holds the table, `Always` is decided as `Initial` and `DumpAlways` as
    `DumpInitial`. `core.known` is set beside `core.tracked`, from `configured`.
- [ ] **Step 4: Run** the same command (3 new pass), then `cargo test -p data-avalanche-pipeline`.
- [ ] **Step 5: Gates and commit.** `feat(pipeline): a table the source gains mid-run is taken by a
  rerun of the start (DA-SRC-45)`

### Task 2: The Kafka source finds new topics, and reads them from their oldest message

**Files:** `source-kafka/src/{connector,stream,tests}.rs`, `data-avalanche/tests/e2e/kafka_source.rs`.

**Interfaces — Consumes:** `SourceConnector::added_tables` (Task 1). **Produces:**
`Live::selects(&self, t: &TableRef) -> bool`, used by `resolve_tables` too.

- [ ] **Step 1: Write the failing tests** (`tests.rs`, `require_it!`):
  - `an_added_topic_is_named_once_it_gives_a_schema`, on `KafkaDecoder` (`json_decoder()`; the
    tests' `Json` stand-in gives an empty topic a schema): topics `public.old` (known), `public.new`,
    `public.bare`, `sales.other`. While `new` and `bare` are empty, `added_tables` is `[]`. After a
    Debezium message to `new` and a schemaless one to `bare` (a table that halts), it is
    `[public.bare, public.new]`; never `sales.other`, which `public.*` doesn't select.
  - `a_new_topic_whose_first_messages_expired_streams_from_its_oldest`: a checkpoint naming
    `public.old`; `public.new` with messages 0–3, 0 and 1 deleted. `prepare` → `Resume` with
    `added == []`; the stream's first two transactions carry ids `[2, 3]`.
- [ ] **Step 2: Write the failing scenario** `topics_created_after_the_start_are_read_without_a_restart`
  (`heartbeat: 1s`, our own Kafka sink upstream, no Debezium): the process starts before any topic
  exists and `items` is mirrored; a second table is created, the *upstream* restarted, `more` is
  mirrored; both take changes after; no halt.
- [ ] **Step 3: Run them.** Expected: `added_tables` gives `[]` where two tables are asked; the
  stream ends with `PositionUnreachable`; the scenario times out on `items`.
- [ ] **Step 4: Implement.**
  - `added_tables`: `control.topics(None)`, `table_of`, not in `known`, `selects`, then `schemas`
    on those alone. Return `out.tables` and `out.halted`; `out.skipped` is left out. A topic the
    broker can't describe now, or a name that fills the template two ways, is left out too.
  - `prepare`: `added: vec![]`, with D-M21j.5's reason.
  - `KafkaStream::open`: a live table's partition starts at its low watermark (`s.marks`) when
    `s.from.topic(&topic)` is `None`, else at `s.from.next`.
- [ ] **Step 5: Run** the crate's tests with `DATA_AVALANCHE_IT=1`, and the scenario on PostgreSQL and
  on MySQL (`--test-threads=1`).
- [ ] **Step 6: Gates and commit.** `feat(source-kafka): topics created after the start are found at a
  heartbeat and read from their oldest message (DA-SRC-45, DA-SRC-46)`

### Task 3: The docs, the research and the tracker

- [ ] **Step 1: The heartbeat's text** in `field_docs.rs`: "How often the pipeline looks for topics
  created since its start and partitions added to its topics, and the pace of the stream watchdog. 1 s
  to 10 m." Then `cargo xtask docs`; `cargo xtask docs --check` passes.
- [ ] **Step 2: The site.**
  - `configuration/kafka-source.md`: "A topic created after the pipeline started is read from its
    next start" becomes **A topic created after the start** is found at a heartbeat (60 s), once it
    holds a message (or its schema is registered), and read without a restart: the pipeline makes
    what it read durable and runs its start again, a pause of seconds for its other tables. A pattern
    no topic fills yet still warns at the start. In "Snapshots", "The first start" gains: a topic
    new to a running pipeline, or added to `tables.include` later, is read from its oldest retained
    message under either mode.
  - `limitations.md`: the topic entry goes; under PostgreSQL, MySQL and MariaDB: **A table created
    after the start is read from the next start**, with the restart call and the schema-change
    tools' reason (Q-M21j-1).
  - `architecture/snapshots.md`: `never`'s warning is a database's; a new Kafka topic misses nothing.
  - `npm run build` in `docs/`: every internal link valid.
- [ ] **Step 3: The research and the tracker.** `Sources_and_Sinks_Expansion.md` §7.0's limit marked
  fixed; the tracker's new section: DA-SRC-45 ✅, DA-SRC-46 🆕 ✅ (found and fixed together), both
  rows beyond v1's count; `updated:`; `doc/v1.5/README.md`'s row.
- [ ] **Step 4: Commit.** `docs: topics created after the start (DA-SRC-45)`

## Deviations

Task 1 (`d0a989d`, `05ce8d1`):
- **A storage error during the rerun is retried in place**, not `take_added(core).await?` as Step 3
  says. The first review found that a transient one ended the worker, and the next worker, with an
  empty `known`, copied every table again under `always`: two Global Constraints broken.
  `take_added_retried` backs off as a reconnect does, shows the error as `degraded`, counts no
  reconnect, and a drain ends it. Pinned: `a_storage_error_during_the_rerun_is_retried`,
  `a_drain_ends_a_rerun_the_store_keeps_failing`.
- **A named table the start doesn't resolve is logged** (`warn`): the start would run again at each
  heartbeat.
- **Three more tests**, each failing without its condition: `End::Added` waits for the open
  transaction, and for the resume; `dump_always` doesn't dump again.
- **Left:** a drain or a pause that arrives while Phase 0 itself runs waits for it, as at the first
  start and after a lost position.

Task 2 (`c004e0a`, `20d065b`):
- **A new topic is in the position from the stream's open**, each partition at its start, 0 included.
  Step 4 only assigned it there. Two losses of the plan's code followed: with several partitions, one
  whose messages had all expired read as offset 0 at the next start, a false
  `KAFKA_OFFSET_OUT_OF_RANGE`; and a topic found empty was new again at the next start, so what
  arrived and expired meanwhile was skipped with nothing reported. Pinned:
  `a_new_topic_whose_first_messages_expired_streams_from_its_oldest` (two partitions, a restart),
  `a_new_topic_without_messages_is_in_the_position_from_the_open`.
- **A look fails while the broker can't describe a topic of the template**, not "left out too": the
  rerun's `resolve_tables` waits for such a topic with every table, so naming another one would stop
  them all. Pinned on librdkafka's mock cluster:
  `a_look_fails_while_a_topic_of_the_template_can_t_be_described`.
- **A look doesn't log the topics it skips**; a start does.
- **The scenario's second table is under `never`**, with no `table.gap` event.
- **Left:** a crash after the open and before the pipeline's next checkpoint write forgets the topic;
  what expires before the next start is then skipped unreported. The window is one flush where
  `flush.seconds` is set; with only a rows or bytes trigger an idle pipeline holds it until its next
  flush.
- **For Task 3's docs:** each heartbeat asks the registry about every selected topic that has no
  message yet.

Task 3 (`2109157`, `74e5e2e`, `1af5771`):
- **"`never`'s warning is a database's" was wrong**: only a PostgreSQL start that adds the table to
  its publication warns. `MySqlConnector::prepare` never names an added table, and PostgreSQL doesn't
  name one its publication already published. The site now says so (Snapshots, the `table.gap` event,
  the sink's keyless tables). The missing warning is older than M21j and against Data-Flow Phase 0
  step 2 §: recorded as **DA-SRC-47** (🟡, open), not fixed here.
- **"Under either mode" became "under every mode"**: `always` and the `dump_*` modes read a new topic
  from its oldest message too.
- **The site also says** that the tables the pipeline already had aren't copied again under `always`,
  and that a database's rows written before the restart aren't read under `never`.
- **Left, outside the plan:** `test-infra/manual` still explains its `kafka-sources` Job by the old
  limit; the Job restarts pipelines that no longer need it.

Whole-branch review (one fix wave, `3dc1014`, `9660ac5` and the docs' commit; S-M21j.5–6 its spec
patches):
- **Found, Important: a halted table's stale offset stopped the pipeline at a rerun.** The start
  checked every resolved table's topic, but a halted table isn't streamed, so its offset stands
  still: once retention passed it, or its topic was created again, the next start stopped the whole
  pipeline (or, under `re_snapshot`, copied every table). 1.5.0 has the cause too (a restart meets
  it); a rerun for a new topic made it happen unasked. **Fixed:** `prepare_marked` is told the halted
  tables (`HaltedTables`: those that stay so, those a job copies again, the keyless ones it
  streams on). Kafka doesn't check the first kind; the other two pass what retention deleted.
- **Decided: where a table brought back resumes.** A partition whose offset is before its log's start
  is set to its end for a copied table, so the replay copies all it holds and what follows is live.
  Raised only to the oldest message, the replay would end at once, and the messages would come as
  live changes, which the sink skips up to the table's marker: after a crash between a commit and its
  checkpoint, a truncating job would lose them. A keyless table's goes on from the oldest message. A
  partition whose offset is in its log stays there: what follows it is live, so a truncate (`op` `t`)
  since the halt is applied, where a replay would halt at it. `prepare` returns the position
  (`Prepared::resume_at`) and the start saves it as the checkpoint **before** it clears the halt, not
  in a `KeepAlive` from the stream's open: a crash in between would leave a table halted no more at
  an offset that stops the pipeline, and the stream can't tell a keyless table brought back from
  one whose loss must be reported. The checkpoint's document is unchanged.
- **Found, Important: a pipeline into its source's cluster read its own output**, a topic further
  each heartbeat (`…_v2`, `…_v2_v2`), where the templates differ (V-169 compares them alone).
  **Fixed:** with a broker in common, a topic the sink writes for a selected table is no table. Of the
  selected tables alone (the spec's "one of its tables"): the sink writes no other, so a topic
  named after an excluded table is somebody else's. The sink's template is filled by one function,
  moved to `data-avalanche-kafka` (`table_topic`).
- **A lost position is blamed on the topics the stream read** (`reset_position` checked every one
  the checkpoint names, a halted table's too).
- **Minors, fixed:** a rerun that recovers starts a running `dump_always` copy over (it ended partial,
  shown `copied`); the warnings "schema changed since the checkpoint" and "named, but not resolved" are
  true at a rerun too; two tests of what already held (a halted table at a rerun, a replay
  resumed at one); the docs' four sentences.
- **Left:** a topic created again under a table brought back is still `KAFKA_SOURCE_CHANGED`, so
  that job's start stops the pipeline under `error`. A topic written for a table that is no longer
  read (excluded, or its topic deleted) is a table again.
- **Recorded, not fixed: DA-SRC-48** (🟡, older than M21j): a truncating job of a table whose marker
  a crash left past the checkpoint loses the messages in between (measured on the fake source).
- **Recorded, not fixed: DA-SRC-49** (🟡, older than M21j): a table's second dump, or a second job's
  copy of one outside the config, ends where the first one did (measured on Kafka).
- **After the re-review:** a partition set past what expired is warned of, with its offsets.

## Exit criteria

- The three commits pass `CLAUDE.md`'s quality gates; the Kafka integration tests and the scenario
  pass on PostgreSQL and MySQL.
- `ksrc_*` scenarios that restart their pipeline keep doing so (`started_after_the_topic`): they
  still cover the restart path.
