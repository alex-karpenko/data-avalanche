---
updated: 2026-12-31
domain: Data Flow
tags: [v1.5, implementation-plan, m21m, snapshots, snapshot-jobs, cancel]
resolves: [DA-SNAP-28, DA-SNAP-29, DA-SNAP-31, DA-SNAP-32]
---

# M21m — Cancelled Copies — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 1.5.2's milestone (Oleksii, 2026-12-31: "ok, go with DA-SNAP-28 and DA-SNAP-29"). Cancelling a
snapshot job can leave a table wrong with nothing said. The rule he approved: **a cancel puts the
table back where it was before the job; if it can't, the table halts and says so.**
- **DA-SNAP-28** (🟡): a job took over a copy the pipeline itself owed the table. The cancel drops that
  copy, and the table streams on with part of its rows.
- **DA-SNAP-29** (🟡): a job replayed part of a Kafka topic over a mirror table. The cancel leaves old
  row versions.
- **DA-SNAP-31** (new, 🟡): under `never`, a job was covering a gap (a lost position). The cancel leaves
  the gap, and nothing tells it.
- **DA-SNAP-32** (new, 🟡): a truncating job emptied a whole table, and a second, plain job took the
  copy over. Both cancelled, the table streams on with part of its rows.

**Architecture:**
- **The start that begins a job's copy notes on the job what a cancel would do** to each table
  (`JobTable.if_cancelled`): the pipeline's own copy goes on, or the table halts. No note: it streams on.
  The start computes it from `decide`, the rule for every table, asked as if there were no job.
- **The start that takes a cancel does what the note says**, instead of working it out from
  `truncate` and `from_halt` alone.
- The API shows the note, and the console's cancel dialog reads it.

**Tech Stack:** Rust 1.101, Svelte 5, no new dependency. Astro Starlight in `docs/`.

**Spec:**
- `doc/specs/Data-Flow.md`: Phase 0 step 2 (‡, §, ¶), On-Demand Snapshot ("Cancel and retry").
- `doc/specs/System-Overview.md`: the management API's job rows.
- **Patched** by S-M21m.1–4 below (approved by Oleksii, 2026-12-31).
- The gap tracker: DA-SNAP-28, DA-SNAP-29 (§121). Evidence: V1–V9 below.

## Global Constraints

- **No new config key, V-rule, halt code, metric or event kind.** One new persisted field, on a job's
  table: `if_cancelled` (`own_copy` or `halts`), absent when there is nothing to note and once the
  table ends. A job without it is written byte for byte as 1.5.1 writes it.
- **Only a table the config replicates halts.** A cancel never halts one outside it.
- **A table that was whole and only written over streams on**, as today: PostgreSQL, MySQL, MariaDB, and
  every changelog.
- **A halt the job had cleared comes back**, as today, whatever else holds.
- The note is written before the table's snapshot document, after `may_write()`, and only when there is
  something to note.
- Never change the lease, the fence or the order of Phase 0's other writes.

## Review Focus

1. **A cancel and a config change taken by one start.** The config takes a table back at the start that
   takes the cancel: going on from the cursor would keep rows changed meanwhile. Pinned:
   `an_own_copy_given_back_after_unread_changes_starts_over`.
2. **Two jobs of one table, cancelled in either order.** The second must know what the first took.
   Pinned: `a_table_a_job_emptied_halts_when_the_job_after_it_is_cancelled`.
3. **A crash between the note and the copy's document.** Pinned:
   `a_start_notes_what_a_cancel_does_before_it_begins_the_copy`.
4. **A cancel must not halt what it needn't.** Pinned: the standing
   `a_cancelled_copy_stops_and_the_table_streams_on`, and
   `a_cancelled_replay_of_a_changelog_table_streams_on`.
5. **A job begun on 1.5.1, cancelled on 1.5.2.** Its truncate and its cleared halt halt the table as
   before, and so does its replay over a mirror. Pinned: `a_job_says_what_a_cancel_does`, and Task 2's
   `a_replay_an_older_release_began_halts_its_mirror_table`.

## Decisions and rulings

- **D-M21m.1 — The rule (Oleksii, 2026-12-31).** A cancel puts the table back where it was, or halts it.
- **D-M21m.2 — The pipeline's own copy goes on (Oleksii)**, from where the job got to, also when the
  job had emptied the table: that halted until now, and needn't, as the copy brings every row. Under
  `never` the gap is told, with a warning and a `table.gap` event.
- **D-M21m.3 — A half-replayed Kafka mirror table halts (Oleksii)**, `COPY_CANCELLED`, until a new job
  copies it. Nothing else reads the messages between the replay's place and the checkpoint again.
- **D-M21m.4 — The answer is noted when the copy begins (Claude).** By the cancel, the job's own copy
  has replaced the document that said the pipeline's was unfinished.
- **D-M21m.5 — A job that takes a copy over answers for it (Claude).** The new job's note starts from
  the old one's: `halts` stays `halts`.
- **D-M21m.6 — A table left out of the config keeps an unfinished snapshot (Claude)**, with no cursor,
  when the cancelled copy left it incomplete and the pipeline had tracked it. The start that takes it
  back then copies it, or tells its gap, by the rules M21l made. No new state. A Kafka topic the
  pipeline never tracked keeps one too (fix wave 1, below; S-M21m.4). Nothing halts out there,
  so the note of a copy that empties the table, or replays a log over a mirror, is `own_copy`: the
  pipeline owes the table a copy once it is back. Only a halt the job had cleared, or a `halts` noted
  before the config left the table out, stays `halts`.
- **D-M21m.7 — Too much rather than too little (Claude).** Accepted, as each errs to a visible side:
  - a Kafka mirror table halts even if the cancel came before the replay's first commit, as a truncating
    job's does today;
  - after a crash between the copy's document and the job's record, a whole table may be copied once
    more, or a gap told that isn't one;
  - a table a job emptied, or replayed over a mirror, outside the config, and that the config takes back,
    is copied once more, or its gap told, where a halt would have waited for a new job;
  - under `never`, a truncating job that begins at the very start that takes a table into the config is
    noted `halts`;
  - a job that emptied a whole table inside the config still halts it when it is cancelled after the
    config left the table out and took it back;
  - a crash of the start that begins a second job's copy, while the first job's finished copy still reads
    running, may note `halts` on a whole table;
  - a truncating job 1.5.1 began on a table outside the config is noted `halts`, so its cancel halts the
    table if the config has taken it;
  - the API and the dialog may say `halts` where nothing will halt: a table outside the config whose
    halt the job had cleared, or that was noted `halts` before the config left it out;
  - a job that cleared a halt has finished its copy but not ended; the position is lost, and the start that
    takes the cancel too fails to write the job's end: the next start halts the table, though the
    pipeline is copying it again;
  - a job had emptied a whole table, and the position is lost under `initial`: a cancel then halts the
    table, though the pipeline owes it a copy anyway;
  - under `never`, a Kafka topic the config never had, whose only copy was a cancelled job's into a
    mirror, has a gap told once the config takes it, though it streams from its oldest message;
  - a dump's own first copy that a job took over starts over after the cancel, instead of going on from
    where the job got to: `dumps.json` doesn't say whether the job read the table outside the config.
- **D-M21m.8 — What can't be known isn't guessed (Claude).** A job begun on 1.5.1 has no note, so a
  cancel on 1.5.2 can't tell that the pipeline owed the table a copy. The upgrade page says so.
- **D-M21m.9 — A rollback needs no step (Claude).** 1.5.1 skips a job whose document it can't decode,
  with a warning (DA-SNAP-20), so a noted job disappears from its lists until the nodes run 1.5.2
  again; the pipeline starts, and the copy goes on as the table's mode has it (V7). **This corrects
  what I said when I asked for the rule**: that such a pipeline wouldn't start on 1.5.1.

**Not included:** a pause of the pipeline instead of a halt; a cancel that waits for a chunk; undoing a
replay by reading the topic again.

## Spec patches (approved by Oleksii, 2026-12-31; applied in the spec commit after the plan's)

- **S-M21m.1 — `Data-Flow.md`, "Cancel and retry".** From "A queued table ends `cancelled`. A running
  table's snapshot state is abandoned" up to "outside the config is only abandoned." becomes:
  > A queued table ends `cancelled`, as it was. A running table ends `cancelled` too, and **a cancel
  > puts it back where it was before the job; where it can't, the table halts**, `COPY_CANCELLED`,
  > naming the job, until a new job copies it:
  > - A table that was whole, and that the copy only wrote over, streams on. Its snapshot state is
  >   abandoned.
  > - A table the pipeline owed a copy of its own is copied on as its snapshot mode has it, from where
  >   the job got to (Phase 0 step 2 ¶), also when the job had emptied it. That is a first copy, or one
  >   after a gap, unfinished when the job took it over, or a table the config took while the job copied
  >   it. Under `never` its gap is told (§).
  > - A table whose copy took what only a whole copy gives back halts: one the job's start had brought
  >   back from a halt (its stream position may predate its rows); one that was whole and that a
  >   truncating job had begun to copy; and, in mirror mode on a source whose log is the table's
  >   history, one that was whole and that the job had begun to replay, which writes a row's past
  >   versions over its newer one. A second job that takes such a copy over answers for it: its cancel
  >   halts the table too.
  >
  > Only a table the pipeline replicates halts. A job's copy of a table outside the config is
  > abandoned; where it left a table the pipeline had tracked incomplete, an unfinished snapshot stays
  > on record, so the start that takes the table back copies it, or, under `never`, tells its gap.
  > The start that begins a job's copy notes on the job what a cancel would do, before the table's
  > snapshot state changes.
- **S-M21m.2 — `Data-Flow.md`, Phase 0 step 2 ¶**, one more sentence at its end:
  > A copy a cancelled job gives back to the pipeline follows the same rule.
- **S-M21m.3 — `System-Overview.md`, the management API.** In "Snapshot job status", "the halt the job
  cleared for it, and what lake readers see of it" becomes "the halt the job cleared for it, what a
  cancel would do to it (`if_cancelled`: `own_copy`, the pipeline's own copy goes on; `halts`; or
  null), and what lake readers see of it". In "Cancel snapshot job", "and a table the job was bringing
  back from a halt, or one a truncating job had begun to copy, halts (`COPY_CANCELLED`); without a
  worker, the next start does" becomes "and each goes back to where it was before the job, or halts
  (`COPY_CANCELLED`) where it can't (Data-Flow, Cancel and retry); without a worker, the next start
  does".

**S-M21m.4** (from fix wave 1; approved by Oleksii, 2026-12-31, and applied). `Data-Flow.md`, "Cancel
and retry". The code keeps the record for a Kafka topic the pipeline never tracked too. From "where it
left a table the pipeline had tracked incomplete" up to "tells its gap." becomes:
> where it left a table the pipeline had tracked, or a Kafka topic, incomplete, an unfinished snapshot
> stays on record, so the start that takes the table into the config copies it, or, under `never`,
> tells its gap.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-state/src/{snapshot,lib}.rs` | 1 | `IfCancelled`, `JobTable.if_cancelled`, `SnapshotJobDoc::if_cancelled` |
| `crates/data-avalanche-api/src/{snapshots,lib}.rs`, `openapi.json` | 1 | `if_cancelled` in a job's JSON; the cancel route's summary |
| `crates/data-avalanche-core/src/{halts,schema}.rs` | 1 | what `COPY_CANCELLED` means |
| `docs/src/content/docs/reference/{api,halt-codes}.md` | 1 | generated |
| `crates/data-avalanche-pipeline/src/decide.rs` | 2 | `if_cancelled`, the rule |
| `crates/data-avalanche-pipeline/src/jobs.rs` | 2 | `Cancelling`, `began`, `held`, `emptied`, `note_if_cancelled` |
| `crates/data-avalanche-pipeline/src/worker.rs` | 2 | `phase_0`: the note, and what a cancel does; the tests |
| `crates/data-avalanche/tests/e2e/{jobs,kafka_source}.rs` | 2 | one scenario each |
| `ui/src/model/{types,fixtures}.ts`, `ui/src/snapshots/actions{,.test}.ts` | 3 | the cancel dialog |
| `docs/src/content/docs/` (four pages) | 3 | below |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md` | 3 | §124, the rows; "For 1.5.2" |

## Verification (where the code came from)

Replayed on 2026-12-31 in a scratch worktree at `origin/main` (`3cd4711`), against test-infra's
PostgreSQL 19, MySQL 9.7, Kafka 4.4 and RustFS. Not run: MariaDB, which takes MySQL's path.

- **V1, without the fix** (the pipeline crate): seven of Task 2's tests fail, each as the task says.
- **V2, end to end without the fix**, on PostgreSQL: both new scenarios fail. The database table never
  gets its 1,000 rows; the Kafka table isn't halted.
- **V3, end to end with it:** both pass on PostgreSQL and on MySQL, and so does the standing
  `a_cancelled_copy_halts_its_table_and_a_retry_copies_it`.
- **V4, random histories** (a throwaway test on the crate's fakes: jobs, cancels, crashes, lost
  positions, the table left out and taken back; a database and a log source, `initial` and `never`),
  counting tables that end wrong with nothing said. Without the fix, 44 of 600. With it, none of 4,000;
  a first version missed 1 of 2,400, which is Review Focus 1. **Its limits:** no history has a topic
  that a job copied and the config never had, where the whole-branch review found a silent loss (B1,
  Deviations); and under `never` any gap told in a history counts as said.
- **V5, the crates' suites with it:** pipeline 455, state 116, API 257 and cluster 224 passed.
- **V6, the console:** `npm run check` clean, 445 tests passed.
- **V7, a rollback:** 1.5.1's code, given a job with the new field, skips it and starts. A whole table a
  truncating job had copied halfway ended whole under `initial`; under `never` its gap was told.
- **V8, the gates:** `cargo fmt --all --check`; clippy on the workspace, with `e2e-hooks` and without the default
  features, no warning in our code; `cargo test --workspace`: 2,606 passed, none failed. Each old text
  of the spec patches occurs once in the spec. Not replayed: Task 1's new text for `COPY_CANCELLED`,
  Task 3's pages, `npm run build`, and the dialog in a browser.
- **V9, parts of the fix taken away** (the note; `held` in it; the left-out table's document; `unread`
  for a cancelled table; `Halts` for a job without a note): at least one test fails for each. The
  first version of Review Focus 1's test didn't, and was rewritten.

## Tasks

### Task 1: A job says what a cancel does

**Files:** `state/src/{snapshot,lib}.rs`, `api/src/{snapshots,lib}.rs`, `api/openapi.json`,
`core/src/{halts,schema}.rs`, the two generated pages.

**Interfaces — Produces:**
```rust
// data-avalanche-state, re-exported at the crate root
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IfCancelled { OwnCopy, Halts }

pub struct JobTable { /* … */ pub if_cancelled: Option<IfCancelled> } // serde: default, skipped when None
impl SnapshotJobDoc { pub fn if_cancelled(&self, t: &JobTable) -> Option<IfCancelled>; }
```

- [ ] **Step 1: Write the failing tests.**
  - `snapshot.rs`, `a_job_says_what_a_cancel_does`. `if_cancelled` is `None` for a queued table, a
    running one, and a truncating job's queued one with no `started_at`; `Halts` for a truncating job's
    table that is running or has `started_at`; the note where there is one, truncating or not; `Halts`
    for any table with `from_halt`; `None` once `end()` was called, which clears the field.
  - `snapshot.rs`, `a_job_table_without_the_note_has_no_field_of_it`: the JSON has no `if_cancelled`
    key; a noted one has `"own_copy"`; both read back equal.
  - `snapshots.rs`, `a_job_says_what_a_cancel_does_to_each_table`: `GET /v1/snapshots/{id}` gives
    `null`, then `"own_copy"` and `"halts"` once noted. The standing test of a new job's whole table
    JSON gains `"if_cancelled": null`.
- [ ] **Step 2: Run them.** `cargo test -p data-avalanche-state -p data-avalanche-api`. Expected: they
  don't compile (no `IfCancelled`).
- [ ] **Step 3: Implement.** `queued()` sets `None`, `end()` clears it. In `job_json`,
  `"if_cancelled": j.if_cancelled(t)` after `from_halt`.
- [ ] **Step 4: The texts.**
  - The cancel route's summary: "Cancel a job: the pipeline's next start ends its unended tables; a
    table goes back to where it was before the job, or halts, COPY_CANCELLED".
  - `halts.rs`, `COPY_CANCELLED`: "a snapshot job of the table was cancelled, and only a whole copy puts
    the table right: the job had brought it back from a halt, emptied it, or replayed part of its Kafka
    topic over a mirror".
  - The doc comments of `HaltReason::CopyCancelled` and of the API's `cancel` say the same.
  - `DATA_AVALANCHE_BLESS=1 cargo test -p data-avalanche-api openapi`, then `cargo xtask docs`.
- [ ] **Step 5: Run** the two crates' tests, and `cargo xtask docs --check`.
- [ ] **Step 6: Gates and commit.** `feat(state): a snapshot job says what a cancel does to each table`

### Task 2: A cancel puts the table back, or halts it

**Files:** `pipeline/src/{decide,jobs,worker}.rs`, `data-avalanche/tests/e2e/{jobs,kafka_source}.rs`.

**Interfaces — Consumes:** `IfCancelled`, `SnapshotJobDoc::if_cancelled` (Task 1).

**Produces:**
```rust
// decide.rs: `own` is decide()'s answer had no job asked; `before`, the job's this one takes over
pub(crate) fn if_cancelled(before: Option<IfCancelled>, from_halt: bool,
    own: &(Decision, Option<String>), harms: bool) -> Option<IfCancelled>;
// jobs.rs
pub(crate) struct Cancelling { pub job: String, pub then: Option<IfCancelled> }
impl Jobs {
    pub fn cancelling(&self) -> BTreeMap<TableRef, Cancelling>;
    pub fn held(&self) -> BTreeMap<TableRef, Option<IfCancelled>>; // cancelled jobs' tables too
    pub fn emptied(&self) -> BTreeSet<TableRef>;
    pub async fn note_if_cancelled(&self, docs: &PipelineDocs,
        tables: &BTreeMap<TableRef, IfCancelled>) -> Result<(), StateError>;
}
```

- [ ] **Step 1: Write the failing tests.** `decide.rs`, `a_cancel_gives_the_table_back_or_halts_it`:

  | `before` | `from_halt` | `own` | `harms` | answer |
  |---|---|---|---|---|
  | any | yes | any | any | `Halts` |
  | `Halts` | no | any | any | `Halts` |
  | none, `OwnCopy` | no | a snapshot | any | `OwnCopy` |
  | none | no | stream | yes | `Halts` |
  | none | no | stream, with a gap's warning | no | `OwnCopy` |
  | none | no | stream | no | none |

  `worker.rs`, on `even_rows` (rows 2, 4, … 12; `cut_halfway` adds row 1 behind the cursor), whole is
  `[1, 2, 4, 6, 8, 10, 12]`:
  - `a_cancelled_job_gives_the_table_s_own_copy_back`: `initial`, `always`, `dump_initial` and
    `dump_always`, the job truncating or not. A copy cut halfway, a job cut halfway, a cancel: whole,
    nothing halted, the job `cancelled`.
  - `a_gap_a_cancelled_job_was_covering_is_told`: `never`, `lose_slot()`, a job cut halfway: no gap
    while the job copies, one after the cancel.
  - `a_table_a_job_emptied_halts_when_the_job_after_it_is_cancelled`: a whole table; a truncating job
    `p~1` cut halfway; a plain `p~2` cut halfway. `p~1` cancelled before `p~2` begins: `COPY_CANCELLED`
    names `p~2`. Both cancelled at once: it names `p~1`.
  - `a_table_taken_from_a_cancelled_job_is_copied_or_its_gap_told`: `a` outside the config, copied
    halfway by a job, then taken in; the cancel at that start or a later one. Whole under `initial` and
    `dump_initial`, one gap under `never`.
  - `an_own_copy_given_back_after_unread_changes_starts_over`: 20 rows; the table left out as the
    job is asked, the job's copy cut halfway outside the config, row 2 updated, the copy cut again
    further on; taken back at the start that takes the cancel: row 2 has its new value. The copy must
    not finish outside, or the test proves nothing.
  - `a_table_left_out_that_a_cancelled_job_emptied_is_copied_once_taken_back`: no halt; taken back,
    whole under `initial` and `dump_initial`, a gap under `never`.

  `worker.rs`, on a log source (`replaying()`), three rows inserted `old` then updated to `new`, a job's
  replay crashed at its first commit:
  - `a_cancelled_replay_halts_its_mirror_table_and_a_new_job_copies_it`: `initial`, `never` and
    `dump_initial`: halted `COPY_CANCELLED` by `p~1`; a new job ends the halt, and every row is `new`.
  - `a_replay_an_older_release_began_halts_its_mirror_table`: the same with `if_cancelled` removed from
    the job before the cancel.
  - `a_cancelled_replay_of_a_table_left_out_is_put_right_once_taken_back`: no halt; every row `new`, or
    a gap under `never`.
  - `a_cancelled_replay_of_a_changelog_table_streams_on`: nothing halted, the document `none`.

  And `a_start_notes_what_a_cancel_does_before_it_begins_the_copy`: a copy cut halfway, a job asked, the
  table's snapshot document failing its writes: the start fails, and the job's table is `queued` with
  `if_cancelled: own_copy`.
- [ ] **Step 2: Write the failing scenarios** (1,000 rows; `chunk_size: 50`, and 15 for the database one
  since the pull request's first CI run, see Deviations; at 10 a copy takes longer than the 60 s a
  scenario waits):
  - `jobs.rs`, `a_table_s_first_copy_outlives_a_cancelled_job`: `initial`; a job asked while the first
    copy runs, truncating and not; once the job shows rows, its table reads `if_cancelled: own_copy`; it
    is cancelled. The table converges, nothing is halted.
  - `kafka_source.rs`, `a_cancelled_replay_halts_a_mirror_table_and_a_retry_copies_it`: every row `old`,
    then `new`, through our own Kafka sink; a job cancelled partway, `if_cancelled: halts`. The table is
    halted `COPY_CANCELLED` and holds `old` rows; a retry of the job brings the source's rows back, and
    no table is halted.
- [ ] **Step 3: Run them.** `cargo test -p data-avalanche-pipeline --lib`. Expected on `main`'s logic:
  `[1, 2, 4, 6, 8]` for the first and the fourth; no gap for the second; no halt for the third and the
  replay; `[2, 4, 6, 8]` for the left-out table under `dump_initial`; `[old, old, new]` for the left-out
  replay. The changelog test and Review Focus 1's pass before the fix too: they guard it.
- [ ] **Step 4: Implement `jobs.rs`.**
  - `began(jobs)`, a free function behind `cancelling()` and `held()`: the tables running, or queued with
    `from_halt`, or queued with `started_at` on a truncating job (today's filter). Of two jobs of one
    table, the one that halts answers; else the one with a note.
  - `cancelling()`: `began` of the cancelled jobs, less the tables a live job asks for or runs.
  - `emptied()`: the unended tables of live truncating jobs.
  - `note_if_cancelled`: writes a live job only when one of its unended tables changes.
- [ ] **Step 5: Implement `phase_0`.**
  - `one_position` moves up, before the halts. `rewinds = !one_position && write_mode == Mirror`. When
    `rewinds`, a cancelled table with no note (1.5.1's) gets `Halts`.
  - The halts: a resolved cancelled table whose `then` is `Halts`.
  - `facts.in_progress` stays true for a cancelled table only when `then` is `OwnCopy`.
  - The note, for each keyed table a job asks for **or runs**, its copy already done too: `if_cancelled`
    of `held`'s answer, the halt cleared now or noted, `decide(mode, plan, own)` and
    `rewinds || emptied`. `own` is `facts` with `in_progress` false when another job's copy, not the
    pipeline's, left the document (`held` with anything but `OwnCopy`).
  - `unread = facts.first_read || (facts.dumped && !dump)`, moved out of the running copy's branch: a
    cancelled table `decide` snapshots gets `resume: false` when it holds.
  - The tables outside the config: the same note; `own` is a snapshot when the document is in progress
    and no job holds it, else a stream. A note `held` already gives stays.
  - The cancelled tables' documents: inside the config with `OwnCopy`, kept; outside it, with a note and
    a cached schema, saved as a request is (in progress, no cursor, a new run); the rest abandoned.
  - Before the loop that saves the requests' documents, and only with something to note:
    `core.may_write()?`, then `note_if_cancelled`.
- [ ] **Step 6: Run** `cargo test -p data-avalanche-pipeline`, then the two scenarios and
  `a_cancelled_copy_halts_its_table_and_a_retry_copies_it` on PostgreSQL and on MySQL
  (`--test-threads=1`).
- [ ] **Step 7: Take the parts away.** One at a time, a test fails for each: the note before
  the documents; `unread` for a cancelled table; `held` in the note; the document of a table left out;
  `Halts` for a job without a note (V9).
- [ ] **Step 8: Gates and commit.** `fix(pipeline): a cancelled job gives the table back as it was, or
  halts it (DA-SNAP-28, DA-SNAP-29, DA-SNAP-31, DA-SNAP-32)`

### Task 3: The console, the docs and the tracker

**Interfaces — Consumes:** a job table's `if_cancelled` (Task 1).

- [ ] **Step 1: The dialog, test first.** `JobTable.if_cancelled: 'own_copy' | 'halts' | null`, `null` in
  `jobTable()`. `actions.test.ts`, "cancel names a table the pipeline goes on copying, and one the job's
  copy left with older rows"; `cancelLines` gives, for one table (`them` and `weren't` for more):
  - `own_copy`: "public.entries wasn't whole before the job: the pipeline goes on copying it, or, under
    snapshot mode never, warns of the gap." Also for a truncating job's table.
  - `halts`, where neither a cleared halt nor a truncate says so already: "public.entries halts
    (COPY_CANCELLED): until a new job copies it, rows may be missing or hold older values."
  - The other lines don't change.
- [ ] **Step 2: Run** `npm run check`, `npm test` and `npm run build` in `ui/`. Look at the dialog at
  1280 px, with three long table names in the new lines.
- [ ] **Step 3: The site.**
  - `runbooks/snapshot-jobs.md`: `if_cancelled` beside `from_halt`. "What the cancelled tables hold" says
    the rule first, then its cases: streams on; the pipeline's own copy goes on, or its gap is told;
    halts (a cleared halt, an emptied table, a Kafka mirror half replayed); outside the config, copied
    again or its gap told once taken back. "In two cases a table that streams on is left wrong" goes,
    with its list.
  - `runbooks/halted-table.md`, `COPY_CANCELLED`: the Kafka mirror too, and what its rows may hold.
  - `deployment/console.md`: the cancel dialog's sentence, with the pipeline's own copy and the replay.
  - `runbooks/upgrade.md`, "From 1.5.1 to 1.5.2: tables a cancelled job left". A table may lack rows, or
    hold old values, if before the upgrade a job was cancelled (a) while the table's own copy was
    unfinished, or just after a lost position under `never`; (b) after another job had emptied it; (c) in
    a mirror of a Kafka topic. A snapshot job that finishes puts it right. A job begun before the
    upgrade and cancelled after it can still leave (a): let it finish. Going back to 1.5.1: a job that
    runs then may disappear from the lists, as 1.5.1 skips it; the table's copy goes on as its mode has
    it, and under `never` a gap is told, so copy the table again.
  - `npm run build` in `docs/`; `cargo xtask docs --check`.
- [ ] **Step 4: The tracker.** §124; DA-SNAP-28 and DA-SNAP-29 ✅, DA-SNAP-31 and DA-SNAP-32 🆕 ✅ (found
  and fixed together), 1.5.2 rows, not counted; `updated:`.
- [ ] **Step 5: `doc/v1.5/README.md`**: "For 1.5.2" (this milestone, then the release), its row, the two
  gaps out of "Carried, not planned", and the notes for 1.5.2: the rule, and the upgrade page's section.
- [ ] **Step 6: Commit.** `docs: what cancelling a snapshot job does to its tables (M21m)`

## Deviations

What the reviews and the rulings changed, by task.

Task 1 (`383d375`, `34ae87e`):
- **`COPY_CANCELLED`'s text says "a job had brought it back…"**, where Step 4 has "the job": a second job
  answers for the first (D-M21m.5).
- `a_job_says_what_a_cancel_does` also has a job 1.5.1 began: a halt cleared, and no note.

Task 2 (`8c0e09e`, `97858ec`):
- **A table the config takes from a job is copied on, or its gap told, not halted** (`8c0e09e`), also when
  the job had emptied it or replayed it over a mirror. Step 5 halted it, against S-M21m.1's second
  bullet: the implementer stopped, and the spec won.
- **`Jobs::emptied` is gone** (`8c0e09e`). What harms a table is a truncating job's queued copy, or a
  replay over a mirror; a running truncating copy answers through `held`.
- **A job's copy that is done holds the table no more** (`8c0e09e`): a later copy the pipeline owes isn't
  halted by that job's cancel.
- **The lost answer on a failed write** (Critical, found by the review, reproduced, fixed in `97858ec`).
  The start that took a cancel together with a table kept "copy it" in memory only. One failed write
  before the job ended, and the next start dropped the copy: rows missing, nothing said. Now the
  cancelled job gets the `own_copy` note too, before the documents, for every table of its that the
  start copies.
- **Outside the config the note is `own_copy`** (`97858ec`), not `halts`: a table taken back halted or was
  copied by the timing of the cancel. D-M21m.6 and D-M21m.7 say so now.
- **A cancelled job's copy of a table `dumps.json` holds starts over** (`97858ec`), under a
  `dump_*` mode too.
- **A halt a first job cleared comes back** when the job after it is cancelled, and **a changelog table
  taken from a cancelled replay under `never` has its gap told** (both `97858ec`).
- **The random histories gained failing writes** (a throwaway test, as V4): one of a start's first 14 store
  writes fails in about half the starts; a `dump_initial` variant; the log's table left out and taken
  back. `8c0e09e`: 2 silent of 400 in one variant, both the lost answer. With the fix: none of 2,000 in
  each of 5 variants. Their limits: no history has a topic that a job copied and the config never had
  (B1, below); the `dump_initial` variant's rows never change; and under `never` any gap told in a
  history counts as said.

Task 3:
- **The dialog's own-copy line** covers a table outside the config, which is copied once it is back:
  "isn't whole without the job's copy", and "A table the config leaves out waits until it is back."
- **The dialog wraps long names** (`Joints`): three long table names in one line ran out of it at 1280 px,
  before this milestone too.
- **The upgrade page names more than Step 3's three cases**: a table left out that a cancelled job had
  emptied, or was bringing back from a halt; and a job begun on 1.5.1 can still leave Step 3's (b), not
  only its (a), when 1.5.2 takes the cancel.

Fix wave 1 (the whole-branch review and Task 3's review):
- **B1: a Kafka topic the config never had** (Important). One job copied it whole into a mirror, which
  moves the topic's position to its end. A second job copied it again, or emptied it first, and was
  cancelled partway. The start that took the cancel dropped the record of the unfinished copy, as the
  pipeline had never tracked the topic. Taken into the config later under `never`, the topic streamed
  on from its end: old values or missing rows, with nothing said. On a log source the record is now kept
  for such a topic too, with no cursor. A later start of a topic the config never takes leaves the
  record alone, and a new job's copy replaces it.
  Test: `a_topic_a_cancelled_job_copied_again_is_copied_or_its_gap_told_once_taken`. On the broker, with a
  throwaway scenario (1,000 rows): 500 rows old with and without the fix, a `table.gap` event only with it.
- **B-m1: a copy of such a topic that halted**, its job cancelled before the owner's poll failed it. The
  record went, and the halt with it, so under `never` no gap was told. It is kept too, a changelog's
  included. Test: `a_halted_copy_of_a_topic_is_kept_when_its_job_is_cancelled`.
- `Jobs::held` is `Jobs::copies`, which gives a `JobCopy` per table (what the job before it does, whether
  the pipeline's own copy is unfinished, whether the job's harms). Behavior unchanged.
- The API's `lake` keeps its words. The runbook says that an ended job shows the table as the job left it.

Fix wave 2 (the re-review): **a job's copy of a Kafka topic outside the config that ran past
`timeouts.snapshot`** into a changelog, then a second job cancelled partway, told no gap once the config
took the topic under `never`: a start read only an `in_progress` document as an unfinished copy there, and
now reads a `broken` one so too (`a_timed_out_copy_of_a_topic_is_owed_after_the_next_job_is_cancelled`).
Inside the config such a copy halts its table, so the cancel halts it again
(`a_timed_out_table_halts_again_when_its_job_is_cancelled`).

The pull request (#143): its first CI run failed three tests, and no product code changed for them.
- **`a_table_s_first_copy_outlives_a_cancelled_job` runs at `chunk_size: 15`.** On a fast runner the 20
  chunks of 50 ended before the restart that takes the cancel.
- **`topics::count` reads a partition without a settled leader as empty** (`NotLeaderForPartition`,
  `LeaderNotAvailable`), as a topic just created has.
- **The testkit's `delete_prefix` tries again twice**: GCS answered 503 to a test's cleanup.

**Found, not fixed: DA-SNAP-33.** A `dump_*` table left out of the config, copied by a job and taken back
while the job runs goes on from its cursor: the changes made meanwhile to rows behind it are missing,
with nothing said. No cancel is in it, and M21l listed it under "Not included". Measured on the crate's
fakes (a throwaway test): letting the job finish first doesn't help a `dump_initial` table, as a copy
outside the config isn't streamed; a new job, once the config has the table, makes it whole. The
snapshot-jobs runbook says so.
