---
updated: 2026-12-30
domain: Data Flow
tags: [v1.5, implementation-plan, m21l, snapshots, table-discovery, kafka-source]
resolves: [DA-SRC-47, DA-SRC-48, DA-SRC-49, DA-SNAP-27]
---

# M21l — Changes That Went By Unread — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 1.5.1's second milestone (Oleksii, 2026-12-30: "yes, write the M21l plan once M21j is
merged"). Four cases where a table silently lacks rows, all older than M21j:
- **DA-SRC-47** (🟡): a table the pipeline didn't stream for a while. The tracker knew that `never`
  doesn't warn of one first read at a later start on MySQL and MariaDB, nor on PostgreSQL when the
  publication already held it. **This plan's probe found it is worse:** on MySQL and MariaDB a
  table excluded and later included again loses the changes made meanwhile **under `initial` too**,
  with nothing said. Of three rows, the middle one is missing.
- **DA-SRC-48** (🟡): a truncating snapshot job of a Kafka table whose marker is past the checkpoint
  (a crash between the two) skips the messages in between.
- **DA-SRC-49** (🟡): a Kafka table's second dump, or a second job's copy of a topic outside the
  config, ends where the first one did.
- **DA-SNAP-27** (new, 🟡): an unfinished copy goes on from its cursor, or is taken as finished,
  though rows before the cursor changed unread. Three ways in: the config leaves the table out
  halfway and takes it back; the config takes a table a job is still copying; a lost position cuts
  a `dump_initial` copy, which is then stopped and shown `copied` with part of its rows.

**Architecture:**
- **A start records what it leaves out.** Where one position stands for every table (PostgreSQL,
  MySQL, MariaDB), a tracked table this start doesn't resolve goes into `dumps.json`, the list that
  already means "not streamed since". A later start that streams it treats it as it treats a table
  a dump mode copied: `initial` copies it, `never` records the gap. Its unfinished copy loses its
  cursor.
- **A table first read at a resume** is a gap under `never` (`Facts::first_read`).
- **A Kafka replay not followed by streaming ends at the topic's end now**, not at the checkpoint.
- **A truncating job's Kafka table gets its marker put back to the checkpoint** (a reposition) once
  it is emptied, so the changes that then come live pass the guard.

**Tech Stack:** Rust 1.101, no new dependency. Astro Starlight in `docs/`.

**Spec:**
- `doc/specs/Data-Flow.md`: Phase 0 step 2, Phase 1 (a source whose log is the table's history),
  Phase 4 (reposition), On-Demand Snapshot steps 2 and 3, State Layout. **Patched** by
  S-M21l.1–4 below.
- The gap tracker: DA-SRC-47, 48, 49 (§86.1, §120).
- Evidence: V1–V7 below.

## Global Constraints

- **No new config key, V-rule, halt code, metric, event kind or persisted field.** `dumps.json`
  keeps its format: a 1.5.0 node reads what this writes, and treats a listed table the same way.
- **A Kafka table left out is not recorded and not copied again**: its topic keeps its own offsets,
  so it goes on where it stopped.
- **A halted table left out keeps its halt**, isn't recorded and isn't copied.
- **A job's running copy of a table outside the config resumes at its cursor** at every start, as
  today.
- **Under `initial` a table with a key raises no new warning**: it is copied, so nothing is missing.
  One without a key can't be copied, so its gap is told, as after a dump mode today.
- Each `table.gap` is written before the start persists its decisions (Phase 0 step 2 §).

## Review Focus

1. **A table excluded under 1.5.0 and included after the upgrade** must be copied: a start records
   every tracked table it leaves out, not only one newly left out. Pinned:
   `a_table_an_older_node_left_out_is_copied_too`.
2. **A copy that never finishes.** Starting over must not repeat at each start. Pinned:
   `a_job_s_copy_of_a_table_left_out_goes_on`; the reviewer checks that `first_read` and `dumped`
   are false at the start after the one that streams the table.
3. **A halted table excluded and included again** must not be copied over its halt. Pinned:
   `a_halted_table_left_out_stays_halted`.
4. **The truncate's marker in changelog mode**: the reposition must carry the snapshot step on, or a
   restart appends a second `T`. Pinned by the changelog half of
   `a_truncating_copy_of_a_log_table_passes_the_marker` and by each sink's standing reposition test.
5. **A Kafka table excluded for a while** must neither be copied again nor warned of. Pinned:
   `a_log_table_included_again_goes_on_from_its_place`.

## Decisions and rulings

- **D-M21l.1 — `dumps.json` holds the tables left out too (Claude).** It already means "no start has
  streamed it since", and every rule after it (treated as added; dropped by the first start that
  streams it; written before the checkpoint) is the one needed. A second document would repeat them.
  The name stays: a rename would be a format change.
- **D-M21l.2 — Every start records what it leaves out (Claude)**, from the cached schemas, not from
  the config's change. So a table excluded under an older release is caught as long as it is still
  excluded at the first start on 1.5.1. One already included again before the upgrade can't be told
  from a table that always streamed: the release note says to run a snapshot job for it.
- **D-M21l.3 — Under `initial` an included-again table is copied whole (Claude).** PostgreSQL does
  so today, when it adds the table to its publication. A changelog gets a second set of `r` rows.
- **D-M21l.4 — `never` may warn when nothing is missing (Claude).** A table created while the
  pipeline was down, after its position, is streamed from its first row, and still warned of: the
  start can't tell when it was created. The text says "changes before the position the stream
  resumes from are missing", which is then true of none. A needless warning is better than a silent
  loss.
- **D-M21l.5 — A reposition for DA-SRC-48, not a longer replay (Claude).** The tracker proposed to
  end the replay at the marker. A truncate (`op` `t`) between the two would then be met inside the
  replay, which halts the table. With the marker put back, those messages come live, where a
  truncate is applied. A crash between the truncate and the reposition repeats both: the job still
  has the table queued. Databases don't need it: a keyset copy reads the rows as they are now.
- **D-M21l.6 — A dump switched to a streaming mode halfway still resumes (Claude).** A dump's live
  changes are applied while it copies, so nothing before its cursor is stale (checked, V3).

**Not included:**
- A Kafka table included again after retention passed its offsets still stops the pipeline. That is
  a documented limit, and nothing is lost silently.
- A job's copy of a table the config left out, then takes back under a `dump_*` mode before the copy
  is done, still resumes at its cursor.

## Spec patches (approved by Oleksii, 2026-12-30; applied in the spec commit after the plan's)

All in `doc/specs/Data-Flow.md`.

- **S-M21l.1 — Phase 0 step 2.** In ‡, "recorded by the start that dumps or stops a table, dropped by
  the first start that streams it." gains:
  > A table an earlier start tracked and a later one leaves out (the config excludes it, or the
  > source doesn't list it) is recorded there too, unless it is halted, where one position stands
  > for every table (PostgreSQL, MySQL, MariaDB). A Kafka topic keeps its own offsets, and goes on
  > from them.

  In §, "(`never` after a gap, a dump or an addition; a keyless table's gap)" becomes "(`never` after
  a gap, a dump or an addition, for a table left out since an earlier start, or for one a resume
  reads for the first time; a keyless table's gap)". The state layout's `dumps.json` line: "the
  tables a `dump_*` mode dumped or stopped, or a start left out, and no start has streamed since".
- **S-M21l.2 — Phase 0 step 2, a new note ¶ after §:**
  > ¶ A snapshot in progress resumes at its cursor only while the table's changes were streamed or
  > its copy is all there is of it. It starts over when rows before the cursor may have changed
  > unread: after a lost position or a source change (a `dump_initial` copy too), when the table was
  > left out meanwhile, and when the config takes a table a job is still copying.
- **S-M21l.3 — Phase 1, a source whose log is the table's history.** "(for a table that position
  doesn't hold, the log's end when it opened)" becomes "(for a table that position doesn't hold, or
  one not streamed after its replay, a `dump_*` table's or a job's copy, the log's end when it
  opened)".
- **S-M21l.4 — On-Demand Snapshot step 2**, after "a restart after it resumes the copy without
  emptying it.":
  > On a source whose snapshot replays its log, the emptied table's marker then goes back to the
  > checkpoint (a reposition, Phase 4): the replay ends there, and the changes from there to the old
  > marker come live, where the guard would skip them.

  And Phase 4's reposition: "A recovery from a changed source commits one per table …" is preceded by
  "A truncating job of a log source commits one per table it emptied (On-Demand Snapshot, step 2)."

From the reviews (approved by Oleksii, 2026-12-30):
- **S-M21l.5 — Phase 1, a source whose log is the table's history** (DA-SRC-50): in mirror mode, a
  table replayed at a start and then streamed, not emptied first, gets its marker put back to the
  checkpoint when it is past it. Phase 4's list of repositions names it.
- **S-M21l.6 — Phase 0 step 2 ¶**: a copy starts over for a table left out, or taken by the config
  while a job copies it, where one position stands for every table; a Kafka topic's copy goes on.
- **S-M21l.7 — Phase 0 step 2 §** (DA-SNAP-30): a table switched to `never` with its copy unfinished
  is a gap.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-pipeline/src/decide.rs` | 1 | `Facts::first_read`; the two `never` texts |
| `crates/data-avalanche-pipeline/src/worker.rs` | 1, 2 | `left_out`, `restarted`, `unread`; the reposition after a truncate; the tests |
| `crates/data-avalanche-state/src/{tables,lib}.rs` | 1 | doc comments: what `dumps.json` holds |
| `crates/data-avalanche-testkit/src/fake_source.rs` | 1 | `FakeSource::inside_config` |
| `crates/data-avalanche/tests/e2e/reload.rs` | 1 | `a_table_included_again_is_copied_or_its_gap_is_told` |
| `crates/data-avalanche-source-kafka/src/{stream,tests}.rs` | 2 | where a replay ends; one test |
| `crates/data-avalanche/tests/e2e/{kafka_source,jobs}.rs` | 2 | `a_second_job_copies_what_a_topic_got_since_the_first`; `jobs::ended` made `pub` |
| `docs/src/content/docs/` (five pages) | 3 | below |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md` | 3 | §121, the rows; M21j merged, M21l's row, the order |
| `doc/specs/Data-Flow.md` | spec | S-M21l.1–4 |

## Verification (where the code came from)

Replayed on 2026-12-30 in a scratch worktree at `origin/main` (`d3713a4`), against test-infra's Kafka
4.4, PostgreSQL 19, MySQL 9.7 and RustFS. Not run: MariaDB, which takes the same path as MySQL.

- **V1, without the fixes** (the pipeline crate): eight tests fail, each as Task 1 or 2 says. An
  included-again table under `initial` has `[1, 3]` of `[1, 2, 3]`; under `never`, no gap; the older
  node's, `[]`; a copy left out halfway lacks row 3; a job's, row 1; a cut `dump_initial` has `[1, 2]`
  of six rows; a truncating copy of a log table has `[2, 4]` of `[1, 2, 4]`.
- **V2, end to end without the fixes,** on MySQL 9.7: both new scenarios fail (`extra` keeps `[1, 2]`
  of `[1, 2, 3]`; `kept` never converges).
- **V3, the pipeline crate with them:** 422 passed. The dump cut halfway and then streamed lacks
  nothing, with the fixes or without (D-M21l.6).
- **V4, each part of the halfway fix taken away** (`first_read`, `dumped`, the cursor's reset, the
  exception for a job's running copy): one test fails for each.
- **V5, the Kafka source:** 85 passed against the broker, the new one among them.
- **V6, the neighbouring E2E suites** (`jobs`, `snapshots`, `kafka_source`, `reload`, `lifecycle`): 24
  passed on MySQL 9.7. On PostgreSQL 19, 24 passed before the halfway fix was added; `jobs`,
  `snapshots` and `reload` ran again with it, 11 passed.
- **V7, the gates:** `cargo fmt --all --check`; clippy on the workspace and with `e2e-hooks`, no
  warning in our code; `cargo test --workspace`: 2,563 passed, none failed. Each old text of the spec
  patches occurs once in the spec.

## Tasks

### Task 1: A table that wasn't streamed is copied, or its gap is told

**Files:** `pipeline/src/{decide,worker}.rs`, `state/src/{tables,lib}.rs` (doc comments),
`testkit/src/fake_source.rs`, `data-avalanche/tests/e2e/reload.rs`.

**Interfaces — Produces:**
```rust
// decide.rs
pub(crate) struct Facts { /* … */ pub first_read: bool }
// testkit: undoes `outside_config`
impl FakeSource { pub fn inside_config(&self, table: &TableRef); }
```

- [ ] **Step 1: Write the failing tests.**
  - `decide.rs`: the all-facts test covers `first_read` (bit 6; a gap's text contains "changes before
    now are missing" or "resumes from are missing"); `a_dumped_table_is_treated_as_added_when_streamed`
    expects the new text.
  - `worker.rs`, on a MySQL pipeline over `a` and `b` (`set_server(Some(server(1)))`): `a` streams row
    1, is outside the config while row 2 is written, is inside again when row 3 is.
    - `a_table_included_again_is_copied_under_initial`: `ids("a") == [1, 2, 3]`.
    - `a_table_included_again_is_a_gap_under_never`: one recorded gap.
    - `a_table_first_read_at_a_resume_is_a_gap_under_never`: `a` is created before the third start:
      no gap at the first two, one at the third.
    - `a_table_an_older_node_left_out_is_copied_too`: `save_dumps(∅)` after the start that left `a`
      out, one more start without it, then with it: `ids("a") == [1]`, and `dumps.json` is empty.
    - `a_halted_table_left_out_stays_halted`: `a` is still in `status.halted`, `reads(a)` unchanged.
    - `a_log_table_included_again_goes_on_from_its_place` (`replaying()`, `initial`): `dumps.json` is
      empty while `a` is out; `replays().len() == 1`; no gap.
  - `worker.rs`, a copy cut halfway: `a` holds rows 2, 4, … 12, `chunk_size: 2`; a `Hooks` that commits
    row 1 at the first `ChunkEmitted` and crashes at the third, so the second chunk's cursor and a
    position past row 1 are saved.
    - `a_copy_left_out_halfway_starts_over` (`initial`; row 3 written while `a` is out):
      `[1, 2, 3, 4, 6, 8, 10, 12]`.
    - `a_job_s_copy_halfway_starts_over_when_the_config_takes_the_table` (`never`; `a` tracked before
      the job, and not): `[1, 2, 4, 6, 8, 10, 12]`.
    - `a_job_s_copy_of_a_table_left_out_goes_on` (the same, `a` still outside): `[2, 4, 6, 8, 10, 12]`,
      row 1 not read: the copy resumed.
    - `a_dump_cut_halfway_lacks_nothing_when_streamed`: `dump_initial`, then `initial`:
      `[1, 2, 4, 6, 8, 10, 12]`. It passes before the fix too (D-M21l.6).
    - `a_dump_initial_cut_by_a_lost_position_starts_over`: rows 1–6, a crash at the first
      `CheckpointPersisted`, `lose_slot()`: `[1, 2, 3, 4, 5, 6]`.
- [ ] **Step 2: Run them.** `cargo test -p data-avalanche-pipeline --lib`. Expected failures: `[1, 3]`
  for `[1, 2, 3]`; no gap, twice; `[]` for the older node's; row 3 missing; row 1 missing; the dump
  left at `[1, 2]`. The halted, log, resumed-job and dump-cut-halfway tests pass: they guard the fix.
- [ ] **Step 3: Write the failing scenario** `a_table_included_again_is_copied_or_its_gap_is_told`
  (`reload.rs`): `items`, `kept` (`initial`), `told` and `late` (`never`). A reload excludes `kept` and
  `told`; both get a row, and `late` is created with one; a reload takes the first config back. `kept`
  converges; `told` has ids `[1, 3]` and `late` `[2]`; `GET /v1/events?kind=table.gap` names `late` and
  `told` in `object`, nothing else. Create `late` only once `items` has converged after the first
  reload: that start must have resolved its tables before.
- [ ] **Step 4: Implement**, in `phase_0`:
  - `let one_position = source.capabilities().snapshot == SnapshotRead::Keyset;`
  - `left_out`: the tables of `gone` (cached, not resolved, not halted before), when `one_position`,
    less this start's `halts`. They join `dumps.json`'s next set.
  - Beside `requests`, before `dumps.json` is written: for a `left_out` table that isn't in `running`
    and whose document is `InProgress` with a cursor, the same document a request writes (no cursor, a
    new run).
  - `first_read: one_position && !tracked_before && plan == Plan::Resume`.
  - `in_progress: in_progress && !cancelling.contains_key(table)`: the `!gap` goes, as `by_mode`
    already starts a copy over after a recovery, and `dump_initial` then sees it was unfinished.
  - The job's running copy: `resume = !gap && !(facts.first_read || (facts.dumped && !dump))`.
  - `by_mode`, `Never`, the texts (wrapped with `\`, at most 100 columns):
    - dumped: "the table wasn't streamed since an earlier start (a dump mode copied it, or the config
      left it out), and snapshot mode never takes no snapshot: changes before now are missing;
      snapshot the table on demand"
    - `first_read`, when nothing else applies: "the table is new to the pipeline, and snapshot mode
      never takes no snapshot: changes before the position the stream resumes from are missing;
      snapshot the table on demand"
  - The comments that say `dumps.json` holds a dump mode's tables alone: `decide.rs`, `state`'s
    `tables.rs` and `lib.rs`.
- [ ] **Step 5: Run** `cargo test -p data-avalanche-pipeline`, then the scenario on PostgreSQL and on
  MySQL (`--test-threads=1`).
- [ ] **Step 6: Gates and commit.** `fix(pipeline): a table that wasn't streamed for a while is copied
  again, or its gap is told (DA-SRC-47, DA-SNAP-27)`

### Task 2: A Kafka table's copy holds every message

**Files:** `pipeline/src/worker.rs`, `source-kafka/src/{stream,tests}.rs`,
`data-avalanche/tests/e2e/{kafka_source,jobs}.rs`.

**Interfaces — Consumes:** `one_position` (Task 1).

- [ ] **Step 1: Write the failing tests.**
  - `worker.rs`, `a_truncating_copy_of_a_log_table_passes_the_marker` (`replaying()`, `never`; a mirror
    and a changelog): rows 1 and 2 committed, a crash at `SinkCommitted`, the checkpoint asserted
    behind; a truncating job of `a`; row 4 after the start. The mirror holds `[1, 2, 4]`; the changelog
    gains `[T, 1, 2, 4]`; nothing is halted.
  - `source-kafka/src/tests.rs`, `a_second_dump_copies_what_came_since_the_first`: 3 messages, a replay
    with `then_stream: false`, 2 more, a second one opened at the first's position. Each brings every
    message, and its first `KeepAlive` is at offset 3, then 5.
- [ ] **Step 2: Write the failing scenario** `a_second_job_copies_what_a_topic_got_since_the_first`
  (`kafka_source.rs`; our own Kafka sink upstream, `extra` excluded): a job copies `[1, 2]`; row 3; a
  second job, `[1, 2, 3]`; row 4; a truncating one, `[1, 2, 3, 4]`; `items` still streams.
- [ ] **Step 3: Run them.** Expected: `[2, 4]` for `[1, 2, 4]`; the second replay without the 2 new
  messages; the second job leaves `[1, 2]`.
- [ ] **Step 4: Implement.**
  - `KafkaStream::open`: `opened_at = r.then_stream && s.from.topic(&topic).is_some()`.
  - `worker.rs`, the loop that empties a truncating job's tables: when `commit_empty(…,
    Empty::Truncate { job })` succeeds and not `one_position`, `commit_empty(core, &tuning, table, key,
    &at, None, Empty::Reposition)`, its result handled by the same `match`.
- [ ] **Step 5: Run** both crates' tests (`DATA_AVALANCHE_IT=1` for the Kafka source), and the scenario
  on PostgreSQL and on MySQL.
- [ ] **Step 6: Gates and commit.** `fix(source-kafka): a copy holds what its topic got since the last
  one, and a truncating one skips nothing (DA-SRC-48, DA-SRC-49)`

### Task 3: The docs and the tracker

- [ ] **Step 1: The site** (M21j's text describes the bug as it was):
  - `architecture/snapshots.md`: the `never` paragraph becomes: a database table a later start takes for
    the first time, or takes back after the config left it out, is streamed without the changes in
    between; the start warns and records a `table.gap` event, on every database; under `initial` it is
    copied whole. The Kafka sentence stays.
  - `deployment/events.md`, `table.gap`: "or the start adding the table to a PostgreSQL publication"
    becomes "the config leaving the table out for a while, or the table being new to the pipeline".
  - `configuration/sink.md`, "Tables without a primary key": the gap warning comes "when the table is
    included again" on every database; the sentence that MySQL and MariaDB don't warn goes.
  - `limitations.md`, "A table created after the start": under `never` the start that takes it warns.
  - `runbooks/upgrade.md`, for 1.5.1: a MySQL or MariaDB table excluded and included again before the
    upgrade may lack rows, and a Kafka table copied more than once by jobs or `dump_always` too: a
    snapshot job (for Kafka on 1.5.1) brings them. One still excluded at the upgrade is copied by
    itself. `dumps.json` needs nothing at an upgrade or a rollback.
  - `npm run build` in `docs/`; `cargo xtask docs --check`.
- [ ] **Step 2: The tracker.** §121; DA-SRC-47 retitled (silent under `initial` too) ✅, DA-SRC-48 ✅,
  DA-SRC-49 ✅, DA-SNAP-27 🆕 ✅ (found and fixed together), rows beyond v1's count; `updated:`.
- [ ] **Step 3: `doc/v1.5/README.md`**: M21j's row merged (#138); M21l's row; "For 1.5.1" in the order
  M21j, M21l, M21k, the release; the release note of Step 1's upgrade text, under the 1.5.1 notes.
- [ ] **Step 4: Commit.** `docs: a table left out for a while, and Kafka's repeated copies (M21l)`

## Deviations

The reviews found more ways to the same silent loss than the plan named. Each is fixed here unless it
says otherwise.

Task 1 (`2967dee`, `670e859`, `11b9a1c`, `0cfcf91`):
- **A table whose halt a job clears while it is left out** is recorded too: Step 4's `left_out` took only
  tables without a halt, and the job's start removed the halt after it was computed.
- **A table first read at a start never resumes a copy** (`by_mode`), whatever left the document. Step 4
  asked only that a running job's copy start over; a job that had failed left its cursor behind.

Task 2 (`3fe25a9`, `5c70642`, `cd1d2f7`):
- **A copy not streamed after moves its topic's offset when it ends, and never back.** Moved at the open,
  as in the plan's code, a topic created again shorter stopped the whole pipeline, and a copy cut short
  left a gap under `never`.
- **A table whose copy the pipeline halted** (a sink's rejection, `timeouts.snapshot`) is a gap under
  `never` on Kafka too.
- **A copy the config takes over** streams from its cursor, so a changelog doesn't hold its messages twice.

Task 3 (`c4ed0a9`, `2eea0fb`):
- The site keeps the PostgreSQL publication as a reason of `table.gap`: the start still warns of it.
- The upgrade notes name every way a table may lack rows from before, not the two of Step 1, and
  PostgreSQL's `require_existing` and `FOR ALL TABLES` beside MySQL and MariaDB.

The whole-branch review, two fix waves (`67e7b83` to `3fbfd39`):
- **DA-SRC-51** (new): a recovery under `re_snapshot` moved a topic the config leaves out to its end.
- **DA-SRC-50** (new, S-M21l.5): a Kafka mirror table replayed without being emptied, its marker past the
  checkpoint, kept old values. `SourceConnector::own_part` (new, with a default) gives a table's part of
  a position.
- **DA-SNAP-30** (new, S-M21l.7): a table switched to `never` with its copy unfinished said nothing.
- A job's copy of a table outside the config starts over after a lost position or a source change.
- **Left open, for a plan of their own:** DA-SNAP-28 (cancelling a job abandons the mode's own unfinished
  copy) and DA-SNAP-29 (cancelling a Kafka table's copy). The first needs a fact not stored today,
  which this milestone's constraints rule out. The runbook says what a cancel leaves.

**The shared build directory.** Worktrees that share `CARGO_TARGET_DIR` overwrite each other's crates:
cargo names them by their path inside the workspace and judges freshness by time. One new scenario first
passed without its fix that way. Every run named above that counts was made after touching the sources.
