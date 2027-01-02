---
updated: 2027-01-02
domain: Clustering
tags: [v1.5, implementation-plan, m21o, code-review, lease, fencing, panics, alerts]
resolves: [DA-CLUS-16, DA-CLUS-17, DA-CLUS-18, DA-CLUS-19, DA-SINK-28, DA-SCHEMA-11, DA-CFG-13, DA-OPS-18, DA-OPS-19, DA-OPS-20, DA-OPS-21, DA-OBS-12, DA-OBS-13, DA-API-27]
---

# M21o — Ownership and Liveness — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 1.5.3's second milestone. Only the owner of a pipeline writes its state, and a pipeline that stopped
running is started again, or somebody hears of it. It fixes these findings of the code review of 1.5.2:
- **DA-CLUS-16** (C-1, 🟡): a former owner's late write puts the saved position back, so changes are read again
  or, once the source dropped them, lost.
- **DA-OPS-20** (O-15, 🟡): a node whose cluster task died looks alive and ready, and runs nothing.
- **DA-OBS-12** (O-1, 🟡): no alert says that a pipeline runs on no node.
- **DA-OBS-13** (O-2, 🟡): no alert fires once every node is gone.
- **DA-CLUS-17** (C-2, 🟡): a worker that retries through an outage reads no command; a few reloads fill its
  queue, and its controller then hangs, a stop and the node's shutdown with it.
- **DA-SINK-28** (C-4, 🟡): after a worker restarts under one lease, a late upload can replace a change file
  that the marker counts.
- **DA-SCHEMA-11** (C-15, 🟡): a source that is away at a schema change halts the table until an operator acts.
- **DA-CFG-13** (C-14, 🟢): two timers accept `0s`, which panics.
- **DA-CLUS-18** (C-10, 🟢): a panic reads as a clean end or as a protocol error.
- **DA-OPS-18** (O-14, 🟢): a controller that keeps panicking starts again every few seconds, for ever.
- **DA-OPS-19** (C-8, 🟢): a removed pipeline's teardown that panicked is never tried again by that node.
- **DA-API-27** (C-9, 🟢): a fetch of the sign-in keys that died blocks every later one.
- **DA-OPS-21** (A-8, 🟢): a lock poisoned by a panic panics whoever takes it next.
- **DA-CLUS-19** (A-18, 🟢): writers that compete for one document retry without a pause.

**Architecture:**
- **A fence inside the document store.** A worker's documents ask "do I still hold the lease?" right before each
  write, so after the read the write rests on. No caller can forget to ask.
- **What the owner asks a worker is a state, not a queue.** Sending never waits, and every retry's delay ends
  when a drain is asked.
- **A panic has a name of its own** (`WorkerError::Panicked`), and each level above starts again what ended: the
  controller its worker, the reconciler its controller, the supervisor the process.

**Tech Stack:** Rust 1.101. `tokio`'s `time` and `getrandom`, both in the workspace, for
`data-avalanche-state`. Prometheus rules tested with `promtool`. Astro Starlight in `docs/`.

**Spec:**
- `doc/specs/Data-Flow.md` (Phase 5; Object-store realization; Error Paths), `Schema_Change_Detection_and_Evolution.md`
  (§3 C), `Configuration_Specification.md` (§6, §9.2, §13), `System-Overview.md` (metrics). **Patches
  S-M21o.1–7 below are approved and applied.**
- `doc/research/Clustering_Architecture_Research.md` (§5.5, §19), `Pipeline_Lifecycle_State_Machine.md` (§5).
- `doc/reviews/code-review-full-20261231.md` and its triage: the findings. Evidence: V1–V9 below.

## Global Constraints

- **No new config key, halt code, event kind or persisted field.** One new V-rule (V-170), two new metrics
  (`data_avalanche_configured_pipelines`, `data_avalanche_controller_restarts_total`), two new alerts.
- Nothing 1.5.2 recorded changes its form, and a rollback to 1.5.2 needs no step.
- 1.5.2 and 1.5.3 nodes run in one cluster during the upgrade: the lease document and its rules stay.
- A table halts alone. Only what the source can't serve at all ends the pipeline.
- A test that waits runs on paused time, and bounds its wait: a hang must fail, not hang the suite.
- Code comments name gap ids (`DA-…`), not the review's finding ids.
- Every fix has a test that fails without it.

## Review Focus

1. **The lease lapses between a write's read and the write.** The former owner writes nothing, and its worker
   ends as `LeaseLost`, not as a storage error. Pinned: `a_former_owner_s_write_ends_with_its_lease`.
2. **A stop during an outage.** The worker ends within one delay's wake-up, as drained, and the lease is
   released. Pinned: `a_worker_in_an_outage_holds_up_neither_reloads_nor_a_stop`, `a_drain_ends_a_start_that_retries`.
3. **A panic now and then, in a pipeline that gets on.** It never ends in `ERROR`: a run that saved a position
   starts the count again. Pinned: `panics_in_a_row_end_in_an_error`.
4. **Another node takes the lease while a restart raises its epoch.** This node gives up, and no second worker
   runs. Pinned: `a_restart_that_can_t_raise_the_epoch_gives_the_lease_up`.
5. **A paused, stopped or failed pipeline keeps its lease**, so the new alert stays silent for it, and for another
   release's pipelines under the same Prometheus. Pinned: `alerts.test.yaml`, `DataAvalanchePipelineUnowned`.

## Decisions and rulings

Marked **(approved)**: a rule an operator sees, which Oleksii approved with this plan, 2027-01-02.

- **D-M21o.1 — The fence is in the document store (Claude).** The worker asked before each write already, but
  `modify` reads again after a lost race, and so replaced the new owner's document with the old one's. Asked
  inside, after the read, the question covers the retry too. What remains is the time between the question and the
  storage's answer: a write that left before the lease lapsed is conditional on what was read, and fails once the
  new owner has written.
- **D-M21o.2 — Each worker of a change-file pipeline gets an epoch of its own (Oleksii agreed, 2027-01-01).** A
  file's name holds the append's number and the epoch. The controller raises the lease's epoch before every
  worker after a term's first. Delta and Kafka fence a former worker by themselves (read in the code, V6), so
  only `sink.type: object_store` pays for the extra lease write. If the epoch can't be raised, the node gives the
  lease up and claims it again.
- **D-M21o.3 — A source that doesn't answer halts nothing (Oleksii agreed, 2027-01-01; a spec change).** After
  `augment_attempts` tries the pipeline reconnects, and reads the schema change again once the source answers.
  Only an answer halts the table: the source refuses the read, or the change is unsafe. The cost: a catalog that
  never answers, while the stream does, keeps the whole pipeline reconnecting, and visible as such, where one
  table would have halted.
- **D-M21o.4 — A panic is run again, and three in a row end in `ERROR` (approved).** 1.5.2 stops the pipeline at
  the worker's first panic, and takes a panic in the sink's writer for a clean end or a protocol error. A panic
  may be a passing one, so the worker starts again from the saved position, after the restart backoff. After
  three in a row, none with a position saved since its start, the pipeline is in `ERROR` with the panic's message.
- **D-M21o.5 — A node that lost a part it can't do without stops itself (approved).** Those parts are the gossip, the
  reconciler, the config watch and the API server. The process hands its pipelines off as on a shutdown and exits
  with `1`; Kubernetes, systemd or Docker's restart policy starts it again. The alternative, a failing liveness
  probe, helps only under Kubernetes, and only where the API server still runs.
- **D-M21o.6 — A controller that ends on its own starts at once, then ever later (Claude)**: after the restart
  backoff, 60 s at most. Ten minutes of running start the count again. It never gives up, and
  `data_avalanche_controller_restarts_total` counts it.
- **D-M21o.7 — Only zero is refused (approved).** V-073 refuses a zero `lease_renewal_interval`, and the new V-170
  a zero `source.postgres.heartbeat`. The review asked for a second at least; but a config with `500ms` runs
  today, and an upgrade shouldn't refuse it. A zero one runs nothing today: the heartbeat's ends its pipeline, the
  renewal's the whole node. `lease_duration: 0s` is refused through V-073's upper limit. The cost: a 1.5.3 node
  doesn't start on a cluster config with such a zero, where 1.5.2 lost only the one pipeline to a heartbeat's. The
  upgrade page says to change it first.
- **D-M21o.8 — Two new critical alerts (approved).** `DataAvalancheAbsent`: no node scraped for 5 minutes.
  `DataAvalanchePipelineUnowned`: fewer pipelines owned than configured for 5 minutes, per release.
  `DataAvalancheNodeDown` stays as it is.
- **D-M21o.9 — A lock survives a panic (Claude).** The locks in `data-avalanche-kafka`'s registry client, the
  chart history and the controller guard plain values that are whole between two statements, so they are taken
  poisoned or not, as the rest of the code does already.

**Accepted:**
- During a sink outage a stop still waits for the flush in hand, up to `drain_timeout`: cutting a commit is
  the lease's work, not a drain's.
- A task that hangs without ending isn't found. Only its end is.
- The races of one document wait up to 1 s each, 16 tries at most, so a status write that keeps losing takes
  up to 12 s before it fails.

**Not included:** a limit on a controller's restarts; a liveness probe that looks into the tasks; an epoch in the
state documents; an alert on `data_avalanche_controller_restarts_total` (its log line is an error already).

## Spec patches (approved 2027-01-02, applied)

- **S-M21o.1 — `Data-Flow.md`, Phase 5, after "Idempotent sink commits (and the Phase 4 position guard) absorb
  the resulting duplicates."** A new paragraph:
  > **Only the owner writes the state.** Right before every state write, and after the read a conditional write
  > rests on, the worker asks whether it still holds the lease; once it doesn't, it writes nothing and stops. So a
  > former owner never replaces what its successor wrote, neither directly nor by trying a lost race again
  > (DA-CLUS-16).
- **S-M21o.2 — `Data-Flow.md`, Object-store realization, item 2.** "A file's name carries the writer's epoch, so a
  fenced writer's file never replaces the owner's." becomes:
  > A file's name carries the writer's epoch, so a fenced writer's file never replaces the owner's. Each worker of a
  > lease term has an epoch of its own: the controller raises the lease's before it starts another, so what a
  > worker that was cut off still uploads never replaces a later one's file either (DA-SINK-28).
- **S-M21o.3 — `Data-Flow.md`, Error Paths & Recovery, at the end of the first paragraph.**
  > A pause between two tries ends once the worker is asked to drain: the worker then stops as drained, with what it
  > saved.
- **S-M21o.4 — `Data-Flow.md`, Worker Failure, before "**Desired-state survives failover.**"** A new paragraph:
  > **A panic** in a worker, or in a task of it, ends the worker. Its controller starts it again from the
  > checkpoint, after the restart backoff; the third such end in a row, none with a durable checkpoint past its
  > start, puts the pipeline in `ERROR` with the panic's message. A controller that ends on its own is started
  > again on its node: at once, then after a delay that grows to 60 s. A node whose gossip, reconciler, config
  > watch or API server ends on its own hands off its pipelines as on a shutdown and exits with `1`, for its
  > supervisor to start it again (DA-OPS-20).
- **S-M21o.5 — `Schema_Change_Detection_and_Evolution.md`.** §3 C: "**Query failure → halt the implicated table
  (fail-safe)**, never guess." becomes:
  > **Never guess.** A query the source refuses halts the implicated table (fail-safe). While the source doesn't
  > answer, nothing halts: after a few tries the session ends, and the next one reads the trigger again
  > (DA-SCHEMA-11).

  And in the configuration section, "(query failure → halt table fail-safe)" becomes "(a refused query → halt
  table fail-safe)".
- **S-M21o.6 — `Configuration_Specification.md`.**
  - `lease_renewal_interval`'s row: "Must be ≤ `lease_duration / 3` (V-073, hard error)." becomes "Must be above
    zero and ≤ `lease_duration / 3` (V-073, hard error)."
  - V-073: "Must be ≤ `lease_duration / 3`" becomes "Must be above zero and ≤ `lease_duration / 3`".
  - `source.postgres.heartbeat`'s row, after "StandbyStatusUpdate interval": ", above zero (V-170)".
  - After V-169:
    > | V-170 | `source.postgres.heartbeat` | Must be above zero. | error | pipeline |
  - §15, a new item 42:
    > 42. **M21o planning (2027-01-02, S-M21o.6)** — a timer of zero is refused where it would end the task that
    >     waits on it: V-073 extended to zero, and the new **V-170**.
- **S-M21o.7 — `System-Overview.md`, the metrics' Clustering row.** After "`data_avalanche_cluster_members`, ":
  > `data_avalanche_configured_pipelines` (the pipelines of the config the node runs, whoever owns them: minus the
  > sum of `data_avalanche_owned_pipelines`, the pipelines no node runs; no labels),

  and after "`data_avalanche_owned_pipelines`, ":
  > `data_avalanche_controller_restarts_total` (pipeline controllers started again after they ended on their own; no
  > labels),

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-state/src/{doc,pipeline,lifecycle}.rs`, `Cargo.toml` | 1 | the fence, the wait between lost races |
| `crates/data-avalanche-pipeline/src/control.rs` (new), `lib.rs`, `status.rs` | 2 | `Control`, `Commands`, `Stopping`, `Retries` |
| `crates/data-avalanche-pipeline/src/{worker,session,schema_change,error,jobs}.rs`, `session/snapshot.rs` | 1, 2, 3, 4 | the fenced documents; the retries; `plan`'s two errors; `Panicked`, `Stopped` |
| `crates/data-avalanche-cluster/src/controller.rs` | 1, 2, 4, 5 | the jobs' fenced documents; sends that don't wait; the panics' count; `raise` |
| `crates/data-avalanche-sink-object/src/layout.rs` | 5 | its comment |
| `crates/data-avalanche-cluster/src/{reconciler,gossip,coordinator,lib,node}.rs` | 6 | `keep_running`, the orphans, `ended()` |
| `crates/data-avalanche/src/{run,crash}.rs`, `tests/e2e/smoke.rs` | 6 | `Fatal::Ended`, the E2E hook and its scenario |
| `crates/data-avalanche-api/src/auth.rs`, `data-avalanche-kafka/src/registry.rs`, `data-avalanche-state/src/charts.rs` | 6 | a dead fetch; poisoned locks |
| `crates/data-avalanche-config/src/{registry,field_docs}.rs`, `src/rules/{cross,domain}.rs`, `tests/rules/` | 7 | V-073, V-170 |
| `crates/data-avalanche-telemetry/src/lib.rs`, `tests/`; `deploy/prometheus/` | 6, 8 | two metrics, two alerts |
| `deploy/grafana/`, `deploy/helm/data-avalanche/files/` | 6, 8 | the Cluster dashboard's panels; the chart's copies |
| `crates/data-avalanche-testkit/src/{memory_sink,fake_source}.rs` | 4, 5, 6 | `of_kind`, an error that panics, `panic_in` |
| `docs/src/content/docs/` | 1, 3, 5, 6, 7, 8 | the pages of what each task changes |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md`, `doc/research/` | 9 | §127, the index, the two research docs |

## Verification (where the code came from)

Claude built every task in a scratch worktree at `d89537b` (`main` with M21n), 2027-01-02, on macOS with
`test-infra`'s servers. The code of the tasks is that worktree's, described here, not copied.

- **V1 — Each test fails without its fix.** With 14 fixes taken out and the tests left in, 17 unit tests and both
  config cases fail, at least one for each of C-1, C-2, C-4, C-8, C-9, C-10, C-14, C-15, O-14, O-15 and A-18. Not
  shown this way: A-8 (no test of its own), the two alerts (they don't exist without the change), and the E2E
  scenario, whose hook is new. `a_lease_lost_while_a_write_is_retried_stops_the_retry` passes either way: the
  retry asks for the lease itself.
- **V2 — C-2 on `main`'s own code.** The controller's outage test, put into an unchanged tree, fails: the stop never
  comes.
- **V3 — The alerts.** `promtool test rules` (v3.17.0) passes with the new tests. The dashboard's two panels are checked
  by the catalogue's tests alone, not looked at in Grafana.
- **V4 — E2E**, PostgreSQL 19 and RustFS: `smoke::` (2, the new one included), and `cluster::`, `crashes::`,
  `lifecycle::`, `reload::`, `schema::`, `files::`, `changelog::`, `guards::` and `jobs::` (33): all pass.
- **V5 — One worker never reuses a change file's name**, read in the code: a session that ends waits for its writer,
  and a session's failure that the worker survives comes from a state read before its writer exists. So an epoch
  per worker is enough.
- **V6 — Delta and Kafka need no epoch per worker**, read in the code: Delta's owner transaction conflicts with a
  late commit, which then reads the table again; Kafka's `init_transactions` fences the earlier producer.
- **V7 — The whole workspace**, hermetic: 81 test binaries, 2,699 tests, no failure. `cargo fmt --check`; clippy on the workspace, with `e2e-hooks`,
  and without default features.
- **V8 — The docs**: the generated pages are current, and the site builds.
- **V9 — A node given a zero timer by the cluster's config doesn't start**, read in the code (`startup.rs` loads the
  generation by the same rules as the file); so the upgrade page says to change it first.

**Not run:** E2E from MySQL, MariaDB and Kafka, k3s and the chart, a real upgrade from 1.5.2, and the process under a
real supervisor. Task 9 runs the E2E and k3s, the release's verification the upgrade.

## Tasks

### Task 1: A state write ends with the lease (C-1, A-18)

**Needs:** S-M21o.1 approved.

**Interfaces — Produces:**
```rust
// data-avalanche-state
StateError::Fenced { key: String }   // "{key}: not written: the lease is no longer held"
impl DocStore { pub fn fenced(self, may_write: impl Fn() -> bool + Send + Sync + 'static) -> Self }
impl PipelineDocs { pub fn fenced(self, may_write: impl Fn() -> bool + Send + Sync + 'static) -> Self }
pub(crate) fn race_wait(attempt: usize) -> Duration   // random, below 50 ms doubling to 1 s
```
`impl From<StateError> for WorkerError`, written by hand: `Fenced` is `WorkerError::LeaseLost`.

- [ ] **Step 1: Write the failing tests.**
  - `state/src/pipeline.rs`, `a_former_owner_s_write_ends_with_its_lease`. For each document a worker writes (slot,
    position, table snapshot, table schema, dumps, a halt, a cleared halt, a job): a store that lets the lease
    lapse inside the write, once at the read and once with the new owner's document written first, so that the
    conditional write loses. Each ends in `Fenced` with the document's key, and the stored bytes are the new
    owner's, or untouched. The fake store goes in `state/src/test_support.rs`.
  - `state/src/doc.rs`, `modify_waits_between_lost_races_and_gives_up`. A store whose writes end in `Conflict` or
    `Contention` is written `MODIFY_ATTEMPTS` times, with time passing; one that ends in `Transient`, once. Fifty
    draws of `race_wait(n)` stay below 50, 100, 800, 1000 and 1000 ms for `n` = 1, 2, 5, 6 and `usize::MAX`.
  - Standing, and pinning the worker's fence once its own checks are gone:
    `a_lease_lost_before_any_phase_0_write_stops_it_there`.
- [ ] **Step 2: Run them.** `cargo test -p data-avalanche-state`. Expected: they don't compile; with `fenced` a no-op,
  the new owner's document is replaced.
- [ ] **Step 3: Implement the fence.** `DocStore::{create, put, update}` ask right before they call the store, so
  `modify`'s every attempt asks after its read. Raw access through `store()` isn't fenced; its doc says so.
- [ ] **Step 4: Implement the wait** in `modify` and in `lifecycle.rs`'s own loop.
- [ ] **Step 5: Use it.** `PipelineWorker::new` fences `deps.docs` with its commit guard, and the 17 checks of
  `may_write` right before a state write go; the one before the timeline's gap stays (an event, not a
  document). The controller polls its jobs with documents fenced by the run's guard.
- [ ] **Step 6: The page.** `architecture/cluster.md`: the pipeline's own state has no epoch. A node asks whether it
  still holds the lease right before each write there, after it has read what it is about to change, and a write
  conditional on what was read fails once the new owner has written.
- [ ] **Step 7: Run** the state, pipeline and cluster suites. **Gates and commit.**
  `fix(state): a former owner's state write ends with its lease (DA-CLUS-16, DA-CLUS-19)`

### Task 2: A worker in an outage hears its owner (C-2)

**Needs:** S-M21o.3 approved.

**Interfaces — Produces:**
```rust
// data-avalanche-pipeline, control.rs
pub struct Control;                       // Clone, Debug; replaces mpsc::Sender<Command> in WorkerHandle.control
impl Control { pub fn send(&self, command: Command) }     // never waits
pub(crate) struct Commands;
pub(crate) fn control() -> (Control, Commands);
impl Commands { pub async fn recv(&mut self) -> Option<Command>; pub fn stopping(&self) -> Stopping }
impl Stopping { pub fn asked(&self) -> impl Future<Output = ()> + Send + 'static }
// status.rs
pub(crate) struct Retries { pub tuning: Tuning, pub status: watch::Sender<WorkerStatus>, pub stop: Stopping }
impl Retries { pub async fn wait(&self, delay: Duration) -> Result<(), WorkerError> }   // Err: WorkerError::Stopped
```

- [ ] **Step 1: Write the failing tests.**
  - `control.rs`, `what_is_asked_never_queues`: a thousand flushes, pauses and reconfigures, then a drain, none
    read: `recv` gives the last reconfigure, one pause, one flush, one drain, then nothing. A resume and a pause
    before the worker looks are nothing. `None` once the control is dropped.
  - `control.rs`, `a_drain_and_a_dropped_control_end_the_wait`: a flush doesn't end `stopping().asked()`.
  - `worker.rs`, `a_drain_ends_a_start_that_retries` and `a_drain_ends_an_evolve_that_retries`: a source, then a
    sink, that stays away, with delays of hours: a drain ends the run at once, `Ok(Exit::Drained)`.
  - `controller.rs`, `a_worker_in_an_outage_holds_up_neither_reloads_nor_a_stop`: the source is away at the start,
    the delay 10 hours; 40 reloads, then `desired_state: stopped`. The pipeline is `stopped` within one renewal
    interval and a second.
- [ ] **Step 2: Run them.** Expected, for the controller's test on today's code: it isn't stopped in time (V2).
- [ ] **Step 3: Implement `control.rs`** over a `watch` channel that holds what is asked: the last settings with a
  count, the wanted pause, the flushes' count, the drain, which stands once asked. `recv` compares it with what it
  gave out already, in the order settings, pause or resume, flush, drain. It must be cancel-safe: nothing counts
  as given out before it is returned.
- [ ] **Step 4: Implement `Retries`** and give it to `retry`, `write_retry`, `sink_retry` and `Evolver`, in the
  place of the tuning and the status. `PipelineWorker::run` answers `Err(Stopped)` with `Ok(Exit::Drained)`.
- [ ] **Step 5: The tests that send commands**: `control.send(…)` without `.await`. Two session tests ask the pause
  before the worker starts.
- [ ] **Step 6: Run** the pipeline and cluster suites and `cargo check` of `--test pg`. **Gates and commit.**
  `fix(pipeline): a worker that retries hears its owner (DA-CLUS-17)`

### Task 3: A source that is away at a schema change halts nothing (C-15)

**Needs:** S-M21o.5 approved. **Interfaces — Consumes:** `Retries` (Task 2). **Produces:** `Evolver::plan(&self, cached:
&TableSchema, hint: &SchemaHint) -> Result<Result<Planned, HaltReason>, SourceError>`.

- [ ] **Step 1: Write the failing test.** `worker.rs`, `a_catalog_outage_at_a_schema_change_halts_nothing`: a column
  is added, and the catalog read fails transiently more often than `augment_attempts`. In the stream: no halt, a
  reconnect, then the new column's row in the sink. At a fresh start's baseline: no halt, and the start goes on
  once the source answers.
- [ ] **Step 2: Run it.** Expected: the table is halted, `UNSAFE_DDL`.
- [ ] **Step 3: Implement.** `TableHalt` and `Permanent` are the inner `Err`, a halt; every other failure, once the tries
  are used up, the outer. `session.rs`'s `schema_signal` ends the session with `End::Source(e)`. Phase 0
  wraps `plan` in `retry`.
- [ ] **Step 4: The page.** `architecture/schema-changes.md`, a paragraph: to learn what changed, the pipeline asks
  the source's catalog. While the source doesn't answer, nothing halts: the pipeline reconnects and reads the
  change again once it does. A catalog read the source refuses halts the table (`UNSAFE_DDL`).
- [ ] **Step 5: Run, gates, commit.** `fix(pipeline): a catalog that doesn't answer halts no table (DA-SCHEMA-11)`

### Task 4: A panic is named and run again, and the third in a row is an error (C-10)

**Needs:** S-M21o.4 approved. **Interfaces — Produces:** `WorkerError::Panicked { task: String, message: String }` ("{task} panicked: {message}",
`Recovery::Retry`); `pub fn WorkerError::panicked(task: &str, e: JoinError) -> Self`; in the controller, `const
PANICS_IN_A_ROW: u32 = 3`. In the testkit: `MemorySink`'s `error` closure may panic, its locks taken poisoned or not.

- [ ] **Step 1: Write the failing tests.**
  - `worker.rs`, `a_panicked_task_ends_the_worker_as_a_panic`: a commit that panics while streaming, and one that
    panics in the flush of a drain, end the run with "the sink writer panicked: boom", never with `Drained`; a
    chunk read that panics with "a chunk read panicked: …".
  - `controller.rs`, `panics_in_a_row_end_in_an_error`: four panics, each followed by a row that lands, leave the
    pipeline `running` after five builds. Panics at every commit end in `ERROR`, "the sink writer panicked: boom,
    3 runs in a row", and no worker is built for the next minute.
- [ ] **Step 2: Run them.** Expected: a protocol error, and `Drained` for the drain.
- [ ] **Step 3: Implement.** `Session::finish` and `writer_event(None)` join the writer and look at its end. The
  controller counts: a panic after a run with a durable checkpoint past its start counts one, any other adds one, and
  any other end, or a changed desired state, starts again from zero.
- [ ] **Step 4: Run, gates, commit.** `fix(pipeline): a panic is told as one, and run again (DA-CLUS-18)`

### Task 5: Each worker of a change-file pipeline has its own epoch (C-4)

**Needs:** S-M21o.2 approved. **Interfaces — Produces:** in `controller.rs`, `fn epoch_per_worker(sink: SinkType) -> bool`;
`async fn raise(&self, run: LeaseRun) -> Result<LeaseRun, String>`. In the testkit: `MemorySink::of_kind(self, kind: SinkKind) -> Self`.

- [ ] **Step 1: Write the failing tests**, `controller.rs`:
  - `each_worker_of_a_change_file_sink_has_its_own_epoch`: two restarts of an `object_store` pipeline run under
    the epochs 2 and 3, the sink's marker holds each, and the lease is still renewed two terms later.
  - `a_restart_that_can_t_raise_the_epoch_gives_the_lease_up`: another node takes the lease first. The restart ends
    in `standby`, with one build.
- [ ] **Step 2: Run them.** Expected: the epoch stays 1.
- [ ] **Step 3: Implement.** Before each worker after the term's first: stop the renewer, `leases.take_over` the
  lease held, and start a `LeaseRun` on the result. A failure is `Left::Lost`. The status's `owner_epoch` follows.
- [ ] **Step 4: The page and the comment.** `configuration/sink.md`: the epoch in a file's name is the owner's that
  wrote the file; it rises with every new owner, and with every start of its worker. `layout.rs`'s comment says why.
- [ ] **Step 5: Run, gates, commit.**
  `fix(cluster): a restarted worker never reuses a change file's name (DA-SINK-28)`

### Task 6: What ended is started again, or the process stops (O-15, O-14, C-8, C-9, A-8)

**Needs:** S-M21o.4 and S-M21o.7 approved. **Interfaces — Produces:** `Gossip::ended`, `ClusterReconciler::ended`,
`ConfigCoordinator::ended`, each `pub fn ended(&self) -> impl Future<Output = ()> + Send + 'static`;
`Metrics::controller_restarted(&self)`; `Fatal::Ended(&'static str)`, exit code 1, "{0} ended on its own: the process
stops, to be started again". In the testkit: `FakeSource::panic_in(Method)`. Under `e2e-hooks`:
`DATA_AVALANCHE_E2E_END=<file>` aborts the API server's task once the file exists.

- [ ] **Step 1: Write the failing tests.**
  - `reconciler.rs`, `a_controller_that_keeps_panicking_is_started_ever_later`: a factory that panics at each build,
    the restart delay 20 to 80 s. The gaps are 0, then 10–20, 20–40, 40–80 and 40–80 s, each plus a resync at most,
    and `data_avalanche_controller_restarts_total` is the builds less one.
  - `reconciler.rs`, `an_orphan_s_teardown_that_panics_is_tried_again`: two sweeps later the removal is done.
  - `reconciler.rs`, `a_reconciler_that_ended_says_so`; `node.rs`, `a_gossip_that_stopped_says_so`;
    `coordinator.rs`, `a_config_watch_that_ended_says_so`: `ended()` waits for a minute while the task runs, and ends
    once it is aborted.
  - `auth.rs`, `a_fetch_that_died_doesn_t_end_the_fetches`: with a dead fetch under way, a token is verified after
    one fetch.
  - E2E `smoke.rs`, `a_node_whose_vital_task_ended_stops`: the exit code is 1, the log has "the API server ended on its
    own", the lease is released; a second start goes on with the next row.
- [ ] **Step 2: Run them.** Expected: starts a resync apart; the removal pending for ever; the token refused; the process
  still running.
- [ ] **Step 3: Implement.** `Controlled::keep_running(&mut self, deps)` holds the restarts' count and the next start's
  time. The orphans' ids are kept by task id (`join_next_with_id`). `run.rs` selects on the stops, the first ended
  cluster task and the server's task, and then leaves and shuts down as for a signal; a `leave` through the API
  stops watching, as it ends these tasks itself.
- [ ] **Step 4: The counter's catalogue row and panel.** `tests/catalogue.rs`: 43 families, the counter in `CATALOGUE`.
  `deploy/grafana/data-avalanche-cluster.json`: a new panel, "Controller restarts", id 23, below "Lease renewal (p99)":
  `sum by (instance) (increase(data_avalanche_controller_restarts_total{job="$job"}[$__rate_interval]))`. Edit the JSON as
  text: a tool's rewrite loses its layout. Copy it to the chart's `files/dashboards/`, which `packaging.rs` compares.
- [ ] **Step 5: The locks.** `registry.rs`, `charts.rs`, the controller's halts:
  `unwrap_or_else(PoisonError::into_inner)`.
- [ ] **Step 6: The pages.** `deployment/container.md`: exit code 1 also for a part of the node that ended.
  `runbooks/failover.md`: what such a node logs and does, and what a restarted controller's counter says.
  `deployment/observability.md`: the counter. `cargo xtask docs`.
- [ ] **Step 7: Run** the crates' suites and `smoke::`; gates; commit.
  `fix: a node that lost a vital task stops, and a controller restarts ever later (DA-OPS-18…21, DA-API-27)`

### Task 7: A timer of zero is refused (C-14)

**Needs:** S-M21o.6 approved.

- [ ] **Step 1: Write the failing tests**, in the rules' tables: V-073, error, for `lease_renewal_interval: 0s`; V-170,
  error for `source.postgres.heartbeat: 0s`, silent for `1s`. `RULES.len()` is 164.
- [ ] **Step 2: Run** `cargo test -p data-avalanche-config`. Expected: both load without a word.
- [ ] **Step 3: Implement** in `cross.rs` ("lease_renewal_interval must be above zero") and `domain.rs` ("heartbeat must
  be above zero"); the registry's and the field docs' texts as in S-M21o.6.
- [ ] **Step 4: The pages.** `configuration/cluster.md`: above zero, and at most a third of `lease_duration`.
  `runbooks/upgrade.md`, under 1.5.2 to 1.5.3: 1.5.3 refuses a config with either timer at zero, and a node that
  finds one in the cluster's config doesn't start. Set it and reload before the upgrade. `cargo xtask docs`.
- [ ] **Step 5: Gates and commit.** `fix(config): a zero heartbeat or renewal interval is refused (DA-CFG-13)`

### Task 8: A pipeline nobody runs, and a cluster that is gone, raise an alert (O-1, O-2)

**Needs:** S-M21o.7 approved. **Interfaces — Produces:** `Metrics::set_configured_pipelines(&self, n: usize)`.

- [ ] **Step 1: Write the failing tests.** `deploy/prometheus/alerts.test.yaml`: `DataAvalancheAbsent` fires 5 minutes
  after the last target went and ends with the next scrape. `DataAvalanchePipelineUnowned`: three pipelines on two
  nodes, one let go at 2 m, fires at 7 m with the value 1 and `job`, `namespace`, `service`; another release's five
  owned ones don't count. In Rust, `tests/catalogue.rs`: 44 families, 26 rules, and the new series in
  `CATALOGUE`, which then asks for its panel; `data_avalanche_configured_pipelines 2` in the reconciler's
  two-pipeline test.
- [ ] **Step 2: Run** `promtool test rules` in `prom/prometheus:v3.17.0`. Expected: no such alert.
- [ ] **Step 3: Implement.** The gauge, set at every turn of the reconciler. The rules, critical, `for: 5m`:
  ```
  absent(up{job="data-avalanche"})
  max by (job, namespace, service) (data_avalanche_configured_pipelines)
    - sum by (job, namespace, service) (data_avalanche_owned_pipelines) > 0
  ```
- [ ] **Step 4: The Cluster dashboard.** "Pipelines owned by node" gets a second query, `max(data_avalanche_configured_pipelines{job="$job"})`,
  "configured", neither stacked nor filled. Copy it and `alerts.yaml` to the chart's `files/`, as in Task 6.
- [ ] **Step 5: The pages.** `runbooks/alerts.md`, a section for each; `runbooks/failover.md` and
  `deployment/observability.md`. `cargo xtask docs`; `npm run build` in `docs/`.
- [ ] **Step 6: Gates and commit.**
  `feat(telemetry): alerts for an unowned pipeline and for no node at all (DA-OBS-12, DA-OBS-13)`

### Task 9: The tracker, the research and the index

- [ ] **Step 1: The full E2E** on PostgreSQL 19, MySQL 9.7 and MariaDB 12.3, Kafka's scenarios included, and k3s;
  the results go in this plan ("Tests run").
- [ ] **Step 2: The tracker.** §127's rows ✅ with a line each; the counts.
- [ ] **Step 3: The research docs**, in place: `Clustering_Architecture_Research.md` §5.5 (the state's fence, the epoch per
  worker) and §19.5; `Pipeline_Lifecycle_State_Machine.md` §5 (what the owner asks is a state; panics).
- [ ] **Step 4: The index**, `doc/v1.5/README.md`. Commit.
  `gap: v1 §127 — M21o, ownership and liveness`

## Deviations

Found while executing (2027-01-02), each fixed in the task's own fix round unless it says otherwise.

- **Task 1.** The finished jobs a poll prunes are deleted through the fence too (`DocStore::delete`). 18 checks went,
  not 17.
- **Task 2.** A drain the session had already read was forgotten when that session then ended with a source error, and
  the next one streamed on. A standing drain now ends the wait between sessions, and is asked before a session opens.
  `re_query`'s pause hears a drain as well. `Exit::Drained` no longer claims that everything read is durable.
- **Task 3.** `augment`'s transient answers rest on each source's classes. MySQL's errors 1203 and 1226 (connection and
  resource limits) and 3032 (offline mode) were permanent, and are transient now. The rescan's catch-up flushes
  before it ends the session, so that round's halts aren't lost. While the catalog is away, the rows buffered before
  the change are read again in each session: a delay, no loss.
- **Task 4.** A panic in any task of the worker ends it as one: the heartbeat's reads and a chunk read nobody had
  joined yet, besides the writer. **A panic after a run that saved a position doesn't count at all**, as the spec says;
  the plan counted it as the first. A restart, a reload's restart and any changed desired state start the count again:
  without that, an operator's restart after `ERROR` would have ended at the next single panic.
- **Task 5.** The write that raises the epoch is bounded by the new lease's deadline: while it hangs, the controller
  hears nothing. A raise that finds another holder records the loss, as a renewal does.
- **Task 6.** A controller that waits for its restart shows as on standby and exports no series of its own; without
  that, its last figures would have stood there as running, and for good if its pipeline was removed meanwhile. A
  gossip whose UDP reader ended stops, and so does an API server whose TLS listener ended. With several
  `bind_addr`s, one dead reader alone isn't seen.
- **Tasks 7 and 8** went to one implementer, in two commits. The upgrade page says that `lease_renewal_interval` needs a
  reload with `restart=accept` and a restart of the nodes.
- **The whole-branch review** found nothing critical and one important point: a panic inside a client library's own
  thread or task (Kafka's blocking calls, PostgreSQL's replication worker, delta-rs's write tasks) came back as an
  error worth another try, and was retried for ever. It is a panic now. The config watch asks a source for its tables
  in a task of its own, so that such a panic can't end the watch, and the node with it. The re-review found two more
  paths in delta-rs, and a second wave closed them. The review's other points were wording.
- **Not fixed, each older than this milestone and a row in the tracker:**
  - **DA-SRC-60** 🟢: in MySQL a catalog read the server refuses inside the stream ends the pipeline, where §3 C halts
    the table. What can still be refused there is about the whole server.
  - **DA-SRC-61** 🟢: a catalog *connection* the source refuses (a rotated password) while the stream still runs halts
    the table whose schema changed.
  - **DA-SRC-62** 🟢: a panic in `tokio-postgres`'s connection driver reads as a closed connection.
  - **DA-SINK-29** 🟢: should `rdkafka`'s polling thread die, a commit to Kafka waits for ever.

## Tests run

All on 2027-01-02, on macOS with `test-infra`'s servers. The last code commit is `0987523`.

- **The workspace**, hermetic, on `0987523`: 81 test binaries, 2,732 tests, no failure. `cargo fmt --check`, clippy (the
  workspace, `e2e-hooks`, without default features), `cargo xtask docs --check`, the docs build and
  `promtool test rules` pass.
- **The whole E2E suite**, with Kafka, its registry, Connect and Jaeger running:

| Source | Code | Result |
|---|---|---|
| MySQL 9.7 | `0987523` | 108 of 108 |
| MariaDB 12.3 | `0987523` | 108 of 108 |
| PostgreSQL 19 | `17fb53f`, before the review's fixes | 108 of 108 |
| PostgreSQL 19, the scenarios those fixes touch | `0987523` | 47 of 47 |

- **Not run:** k3s (left to the pull request's CI), the TLS and Azurite tests (CI), PostgreSQL 15 to 18, a real upgrade
  from 1.5.2, the process under a real supervisor, the two new panels in Grafana, and `cargo xtask bench`: a session
  now also listens for commands at every stream item, and what that costs isn't measured. The release's
  verification covers the upgrade, the older servers and the bench.

## Spec patches found in execution (for approval; nothing is applied)

- **S-M21o.8 — `Data-Flow.md`, Error Paths & Recovery, the first paragraph's last sentence.** It says that every pause
  between two tries ends at a drain. A flush in hand goes on trying, up to the drain timeout, as this plan accepts.
  After "with what it saved.":
  > A flush already handed to the sink is the exception: it goes on trying until the owner's drain timeout.
- **S-M21o.9 — `Data-Flow.md`, Worker Failure, "A panic".** "A node whose gossip, reconciler, config watch or API server
  ends on its own hands off its pipelines as on a shutdown and exits with `1`, for its supervisor to start it again
  (DA-OPS-20)." becomes:
  > A node whose gossip, reconciler, config watch or API server ends on its own stops, as on a shutdown, and exits with
  > `1`, for its supervisor to start it again (DA-OPS-20). It hands off its pipelines where it still can: without its
  > gossip it drains and releases them at once, and without its reconciler their leases expire.
