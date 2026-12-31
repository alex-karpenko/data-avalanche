---
updated: 2026-12-30
domain: Architecture
tags: [v1.5, implementation-plan, m21k, kafka, tests, acceptance, ci, debezium, k3s, cloud]
resolves: []
---

# M21k — Kafka's Test Gaps — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the third milestone of 1.5.1 (Oleksii, 2026-12-30: "five Kafka tests gaps", then "The
S3/GCS/Azure scenario include as well"). 1.5.0 tests Kafka end to end on every PR, but never under
load, never with Debezium's MySQL or MariaDB connector, never in the cloud or k3s jobs, and never
without the `kafka` feature. M21k closes those six gaps, and one M21l left:

| # | Gap | Closed by |
|---|---|---|
| 1 | No load run has a Kafka pipeline: the lag and failover figures are Delta's alone | Task 5: two bench runs and a chaos run |
| 2 | Debezium runs end to end on PostgreSQL alone | Task 1: the three scenarios on MySQL 9.7 and MariaDB 12.3 |
| 3 | The build without `kafka` is documented, and CI never makes it | Task 3: a CI job |
| 4 | Kafka is untried from a pod, in the shipped image | Task 4: a k3s scenario |
| 5 | No cloud scenario uses Kafka | Task 3: a fifth cloud scenario |
| 6 | A failed test leaves its topics and subjects | Task 2: its next run deletes them |
| 7 | M21l's DA-SRC-50 (a mirror table copied again after a crash kept old values) ran on the fakes alone | Task 1: a scenario on the broker (added 2026-12-30, Oleksii) |

**Architecture:** tests, CI and test-infra only; no product code. The load, k3s and cloud runs use
one shape: a pipeline that writes the source's changes to topics, and one that reads the topics, so
each run covers the Kafka sink and the Kafka source at once.

**Tech Stack:** Rust 1.101, no new dependency. GitHub Actions; test-infra's Kafka 4.4, schema
registry 8.4.1, Debezium Connect 3.8 and k3s, all in place already.

**Spec:** D-V1.3's lag targets (`doc/research/V1_Scope_Decisions.md`); D-M20g.8 and D-M21d.9, the
two lists of what was left out. No spec changes.

**Depends on M21j (#138) and M21l (#139), both merged; rebased on `71a4acf`. M21j:** the load, k3s and Kafka-to-Kafka runs start their pipelines before the
topics exist, which only M21j finds without a restart.

## Global Constraints

- **No product code changes.** A failure that is the product's fault stops the task: it is reported
  with its evidence, recorded in the tracker and planned on its own.
- **E2E, bench, chaos and k3s runs never overlap**, on test-infra or in CI. `-- --test-threads=1`.
- **The broker is paused, never restarted**, in a test: `compose.yaml` keeps its log on a `tmpfs`, so
  a stop loses every topic.
- **The bench runs through Avro.** JSON with its schemas at 1,000 changes a second for half an hour
  would fill that `tmpfs`, which is the Docker VM's memory.
- **Targets are D-V1.3's**: each pipeline may add 60 s to the lag's p99 (D-M21k.9), and a failover
  recovers in ≤ 120 s.
- **A PR's CI may grow only by jobs that run beside the others**, and by minutes in `e2e-mysql`.

## Review Focus

1. **A cleanup that deletes another test's topics.** `ksrc` must not match `ksrc_up`'s. Pinned:
   `a_leftover_is_of_the_test_s_own_runs`.
2. **A broker left paused by a failed chaos run** would hang every later test. The guard unpauses on
   every path out (`Drop`); the reviewer checks nothing returns between the pause and the guard.
3. **A Kafka failover where one node holds both pipelines** must wait for both. The run records what
   the killed node held and waits for each.
4. **The Kafka-free build "passing" because the feature came back** through another crate. The job
   reads the dependency tree, not only the build: dev-dependencies link `rdkafka` either way.
5. **A Debezium scenario that silently skips.** Without `DATA_AVALANCHE_E2E_CONNECT=1` it prints
   "skipped" and passes. The `e2e-mysql` job sets it; the task's evidence is the run times, not only
   "ok".

## Decisions and rulings

- **D-M21k.1 — One chain for bench and chaos (Claude).** `tests/load/chain.rs`: pipeline `b`
  (database → Kafka) and the test's (Kafka → Delta). Two runs, one per direction, would take twice
  the time for the same figures. Each side's lag is recorded (its limits: D-M21k.9).
- **D-M21k.2 — The product's defaults, but the source's heartbeat at 5 s (Claude).** The heartbeat
  paces only how soon topics are found at the start of a run, not the lag.
- **D-M21k.3 — A 45 s outage (Claude):** three leases, as the long storage outage. The broker is
  frozen (`docker pause`), so connections hang rather than refuse, the harder case. Both pipelines
  keep their leases, which the object store holds.
- **D-M21k.4 — Bench and chaos stay out of CI (Claude),** as they are today: `cargo xtask bench` and
  `chaos` run them with the others at a release that triggers them.
- **D-M21k.5 — The cloud scenario is `an_upsert_topic_into_an_object_store_changelog` (Claude).** It
  has a Kafka sink, a Kafka source and the object-store sink, which no cloud scenario covers either.
  It needs the broker, not the registry.
- **D-M21k.6 — `weekly.yml` keeps skipping Debezium (Claude).** Its older servers test our own
  sources; the connector's support for them is Debezium's.
- **D-M21k.7 — Leftover topics go at the test's next start (Claude),** as its slot, schema and
  publications already do. Not at the failure: the topics are the evidence. Lake objects a failed
  run leaves stay as they are (their prefix is unique, and nothing lists them).
- **D-M21k.8 — MySQL's special types get no scenario of their own (Claude).** `decode.rs` already
  reads Debezium's captured MySQL messages (`bigint unsigned`, `set`, `time`, …) in JSON and Avro.
- **D-M21k.9 — The reader's lag holds the writer's (Claude; measured).** The lag counts from the
  source's commit to the sink's, and a Debezium message carries the database's commit time, so two
  pipelines at the default 30 s flush add up to about 60 s. The first runs gave a p99 of 59.8 s and
  60.4 s: held to 60 s alone, a healthy chain fails by chance. The writer is held to 60 s, the
  chain to the writer's p99 plus 60 s.
  An upsert message carries no commit time, so there the lag counts from the write to the topic.
  **Users meet it too:** a pipeline reading a data-avalanche changelog's topics at the defaults
  peaks at about its `lag_target`: the console may show its tables stale for moments, and
  `DataAvalancheReplicationLag` (above the target for 5 minutes) has less room to spare. Task 5 adds
  that to the docs' Kafka source page: set `lag_target` to the sum, or shorten a flush. No default
  changes.
- **D-M21k.10 — The crash scenario copies again by `snapshots.mode: always`, not by a job (Claude).**
  The copy has to be asked for before the first start after the crash: that start moves the
  checkpoint past the window. A job can only be asked of a running process. Both reach the same
  reposition; the pipeline crate's tests cover the job. The config is published to `globals.state`
  while no node runs (`E2e::publish_config`): a restart runs the generation stored there and ignores
  a rewritten file.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche/tests/e2e/connect.rs` | 1 | `source(e)`: the connector of the test's source |
| `crates/data-avalanche/tests/e2e/kafka_source.rs` | 1, 4 | the three Debezium scenarios on every source; the crash before a second copy; `PLAINTEXT` and `upstream` public |
| `crates/data-avalanche/tests/e2e/topics.rs` | 1, 2 | `KAFKA_IN_DOCKER`; `of_a_run`, `delete_leftovers`, a unit test |
| `crates/data-avalanche/tests/e2e/harness.rs` | 2, 5 | `E2e::on` calls `delete_leftovers`; a Kafka source's state beside its lake |
| `.github/workflows/ci.yml` | 1, 3, 4 | Connect in `e2e-mysql`; `no-kafka`; Kafka in `e2e-gcs` and `k3s` |
| `.github/workflows/cloud.yml`, `test-infra/cloud-e2e.txt` | 3 | Kafka; the fifth scenario |
| `crates/data-avalanche/tests/e2e/k3s.rs` | 4 | `Release::{install, uninstalled}`; `the_pods_write_and_read_kafka` |
| `crates/data-avalanche/tests/load/{chain,main,bench,chaos}.rs` | 5 | the chain; the runs |
| `docs/src/content/docs/configuration/kafka-source.md` | 5 | a chain's lag (D-M21k.9) |
| `test-infra/README.md`, `doc/v1.0/README.md` (test gates), `CLAUDE.md` if a line drifts | 1, 3, 4 | what each job and list now runs |
| `doc/v1.5/{README,M21k-kafka-test-gaps}.md`, the gap tracker | 6 | the results, the section |

## Verification (where the code came from)

Replayed on 2026-12-30 in a scratch worktree at `origin/main` (`f4dccb7`) with M21j's code, against
test-infra (Docker VM of 7.65 GB). Step 6 of Task 1 was added after, and isn't replayed.

- **V1, Debezium (Task 1):** the three scenarios and the leftover test passed on MySQL 9.7 (62.7 s),
  MariaDB 12.3 (33.2 s) and PostgreSQL 19 (33.0 s). Not run: `mysql-97-nogtid`.
- **V2, leftovers (Task 2):** a planted topic of the test's was deleted, the lookalike left.
- **V3, the build without Kafka (Task 3):** `cargo tree` names no `rdkafka-sys` without the feature
  and does with it; 37 + 1 tests pass. `actionlint` finds nothing in the changed workflows.
- **V4, the cloud list (Task 3):** the five scenarios passed on Azurite (121 s). S3, GCS and Azure
  themselves run only from `cloud.yml` and `e2e-gcs`, so they are first tried on the branch.
- **V5, k3s (Task 4):** both scenarios passed in 31.8 s, on an image built from the
  scratch tree by `deploy/docker/Dockerfile`. (A k3s container that comes back with another address
  exits once: run `k3s.sh` again.)
- **V6, load (Task 5):** short runs on PostgreSQL 19, one at a time (1 minute measured, 5,000 keys a
  table, 991 changes/s of 1,000 asked). The full runs and MySQL are Task 5's.

| Run | Result | Target |
|---|---|---|
| `kafka_sink_lag` p50 / p99 | 15.3 s / 30.3 s | p99 ≤ 60 s |
| `kafka_chain_lag` p50 / p99 | 43.3 s / 60.4 s | p99 ≤ 90.3 s |
| `kafka_failover_recovered`, twice | 24.5 s, 24.7 s | ≤ 120 s |
| `failover_recovered` (Delta's, its body moved) | 51.8 s | ≤ 120 s |
| `broker_outage_landed`: 45 s paused, every row landed | 40.7 s after the load | none lost |


## Tasks

### Task 1: Debezium on MySQL and MariaDB, and a crash before a second copy

- [ ] **Step 1: The scenarios first.** Take `postgres_only!` out of the three `debezium_*` scenarios
  and make their SQL portable: `E2e::insert_series` for `generate_series`, `CONCAT` for `||`,
  `UPDATE items SET n = id / 4.0` after the insert. Run them on `mysql-97` with Connect up.
  Expected: a panic, "Debezium's scenarios read PostgreSQL".
- [ ] **Step 2: `connect.rs`: `fn source(e: &E2e) -> Value`** in place of `host`. PostgreSQL's
  settings as now. MySQL's and MariaDB's: `io.debezium.connector.mysql.MySqlConnector` or
  `io.debezium.connector.mariadb.MariaDbConnector` by `Target::mariadb`; the compose service, port
  3306, `root`; `database.server.id` 5801; `database.include.list` the test's database;
  `include.schema.changes` false; `schema.history.internal.kafka.bootstrap.servers`
  `kafka:19094` and `.topic` `<prefix>_history`, which the topic template doesn't match and the
  cleanup's prefix does. `sweep` and `drop_slot` return at once off PostgreSQL.
- [ ] **Step 3: Run** the three on `mysql-97`, `mysql-97-nogtid`, `mariadb-123` and PostgreSQL 19.
- [ ] **Step 4: CI:** `e2e-mysql` sets `DATA_AVALANCHE_E2E_CONNECT: "1"`, starts Connect (profile
  `connect`), and includes it in its logs and its `down`. The gate's row in `doc/v1.0/README.md`
  loses "and the suite on PostgreSQL".
- [ ] **Step 5: Gates and commit.** `test(e2e): Debezium's MySQL and MariaDB connectors`
- [ ] **Step 6: DA-SRC-50 on the broker**, `a_mirror_copied_again_after_a_crash_keeps_its_newest_rows`
  in `kafka_source.rs`, on every source (our own Kafka sink upstream, no Debezium; a Delta mirror):
  1. Both pipelines run (`initial`); `items` 1–3 at `'old'`, mirrored.
  2. The reader is stopped through the API; `UPDATE items SET doc = 'new'`; the upstream writes it
     (the topic's message count); the process ends.
  3. It starts with `DATA_AVALANCHE_E2E_CRASH=sink_committed:1`, and the reader is resumed: its commit
     is the first, since the upstream has nothing to write. It aborts with the table's marker past
     the checkpoint: assert the lake holds `'new'` and the stored offset stands before the update.
  4. It starts under `snapshots.mode: always` (the config rewritten). Every row stays `'new'`; a
     later change arrives; no halt.

  See it fail with the reposition in `phase_0` switched off (`'old'` for good), then put it back. If
  the state can't be reached as written, say how it was reached. Commit:
  `test(e2e): a Kafka mirror copied again after a crash keeps its newest rows (DA-SRC-50)`

### Task 2: A failed test's topics are deleted by its next run

- [ ] **Step 1: The failing unit test** `a_leftover_is_of_the_test_s_own_runs`: for test `ksrc`,
  `e2e_ksrc_0123456789ab` followed by nothing, `.`, `_` or `-` is a leftover; `e2e_ksrc_up_…`,
  `e2e_ksrcs_…`, a run of 13 or 4 hex digits, `shop.public.orders` and `_schemas` aren't.
- [ ] **Step 2: Implement** `of_a_run(name, test) -> bool` and `pub async fn delete_leftovers(test)`
  (topics, then registry subjects), over `delete_topics_where` and `delete_subjects_where`, which
  `delete_topics` and `delete_subjects` now call too. `E2e::on` calls it when `kafka` is set.
- [ ] **Step 3: See it work:** create `e2e_ksrc_upsert_0123456789ab.e2e_ksrc_upsert.items` and
  `e2e_ksrc_upsertx_0123456789ab.x.y` by hand, run `an_upsert_topic_into_an_object_store_changelog`.
  The first is gone, the second is there; delete it.
- [ ] **Step 4: Gates and commit.** `test(e2e): a failed test's topics and subjects are deleted at its
  next start`

### Task 3: CI builds without Kafka, and the clouds run a Kafka scenario

- [ ] **Step 1: The job `no-kafka`** in `ci.yml`, beside `check`, with main's build cache:
  `cargo tree -p data-avalanche --no-default-features -e normal,build` names no `rdkafka`; then
  clippy (`--no-default-features --all-targets`) and the unit tests (`--lib --bins --test cli`).
  See the tree check fail once, with `--no-default-features` left out.
- [ ] **Step 2: `cloud-e2e.txt`** gains
  `kafka_source::an_upsert_topic_into_an_object_store_changelog`; `cloud.yml`'s `e2e` and `ci.yml`'s
  `e2e-gcs` start `kafka` beside the source. The comments and `test-infra/README.md` that say "four
  scenarios" say five.
- [ ] **Step 3: Run** the five on Azurite, and `rhysd/actionlint:1.7.12` over the workflows.
- [ ] **Step 4: Gates and commit.** `ci: a build without Kafka, and a Kafka scenario on the clouds`

### Task 4: Kafka from the pods

- [ ] **Step 1: The scenario** `the_pods_write_and_read_kafka`: the chart's three pods, a pipeline
  from PostgreSQL 19 to a topic and one from the topic to Delta (`heartbeat: 1s`); `items` mirrored,
  then mirrored again after an insert, an update and a delete; no halt.
- [ ] **Step 2: The pods' way to the broker:** `in_cluster` turns `127.0.0.1:59092` into
  `kafka:19094` (the broker's DOCKER listener), and `addresses` gives `kafka` its address. The
  install and the uninstall of `three_pods_run_a_pipeline_and_a_deleted_pod_hands_it_off` move into
  `Release::install(&E2e) -> Release` and `Release::uninstalled(self)`, which both scenarios use.
- [ ] **Step 3: CI:** the `k3s` job starts `kafka` too. `test-infra/README.md`'s "The smoke deploy".
- [ ] **Step 4: Run** `test-infra/k3s.sh` and the two scenarios. Then the gates and the commit:
  `test(k3s): Kafka pipelines in the chart's pods`

### Task 5: Kafka under load

- [ ] **Step 1: The harness finds a Kafka source's state.** `E2e::state_root` gives every test that
  touches Kafka the explicit `<prefix>/state`, but a pipeline from Kafka into Delta keeps its state
  beside its lake, so `snapshotted` waits its 30 minutes out. A field `kafka_sink`
  (`o.kafka.is_some()`) decides it instead of `kafka`, which stays the cleanup's.
- [ ] **Step 2: `chain.rs`** (`UP = "b"`, a `nodes::SPARES` name; `up()`, `source()`, `options()`,
  `pipelines(&E2e)`), then the runs:
  - `bench::kafka_lag_at_the_defaults`: `steady_state_lag_at_the_defaults`'s workload and knobs,
    both pipelines sampled over the same window. Records `kafka_rate`, `kafka_sink_lag_p50` and
    `_p99` (`<= 60`), `kafka_chain_lag_p50` and `_p99` (`<= the sink's p99 + 60`).
  - `bench::a_kafka_failover_recovers_within_two_minutes`: the standing failover's body becomes
    `failover(test, metric, more, options)`, which waits for every pipeline the killed node held.
    Records `kafka_failover_landed` and `kafka_failover_recovered` (`<= 120`).
  - `chaos::a_broker_outage_loses_nothing`: 30 s of load, the broker paused 45 s, 30 s more. Every
    row lands, both owner epochs are unchanged, nothing halts. Records `broker_outage_landed`.
- [ ] **Step 3: A short run** of each on PostgreSQL (`DATA_AVALANCHE_LOAD_MINUTES=1`,
  `DATA_AVALANCHE_LOAD_KEYS=5000`), then `load_failover` once, unchanged in what it asserts.
- [ ] **Step 4: The full runs**, on PostgreSQL 19 and then on MySQL 9.7, one at a time, nothing else
  running: `cargo xtask bench` and `cargo xtask chaos` with the new runs' names as filters. Their
  figures go into this plan and `test-infra/README.md` says how to run them. **A target missed is a
  finding, not a number to raise:** stop and report it.
- [ ] **Step 5: The docs' sentence** on a chain's lag (D-M21k.9), in the Kafka source page; `npm run
  build` in `docs/`.
- [ ] **Step 6: Gates and commit.** `test(load): Kafka's lag, its failover and a broker outage`

### Task 6: The record

- [ ] The tracker's new section (what is covered now, the figures, anything found), the 1.5 index's
  row and its "Carried" list, `updated:`. `gap: v1 §<n> — Kafka's test gaps closed`

## Exit criteria

- PR CI green, with `e2e-mysql`'s three Debezium scenarios run (not skipped) on each target, and
  `no-kafka` and `k3s` green.
- `cloud.yml` dispatched on the branch (Oleksii's OK first): S3, GCS and Azure green on both sources.
- Task 5's full runs meet their targets on both databases, or their misses are reported.

## Deviations

Task 1 (`279fd5d`, `c6765d6`, `ab675fc`):
- **"No halt" was read from the wrong place** in every scenario from Kafka into Delta or the object
  store, 1.5.0's included: the harness took the state of any Kafka test for the explicit
  `<prefix>/state`, and a missing document reads as no halt. Task 5's Step 1, pulled forward as
  `state_apart`. With the right place read, all the scenarios still pass.
- **Step 6.4 publishes the config** to `globals.state` (D-M21k.10). The scenario also pins what the
  second copy replays (three rows, the old ones): without that it could pass with nothing replayed.
- **The connector's `database.server.id` is the run's own** (10000 to 19999), not 5801: a failed
  run's connector may still hold its session.

Task 2 (`3da046d`, `6f374c6`, `44340a7`):
- **A failed test's connectors go too, and first,** before the test's DDL: they would write to the
  topics being deleted. A Connect that is stopped is passed over at once; one that is starting or
  rebalancing is asked again for 30 s, and never fails a test that doesn't use it.

Task 3 (`24d7b74`, `6f374c6`):
- The tree check captures `cargo tree` before it greps: in a pipe, a `cargo tree` that fails passes.
- The job also runs `cargo check --no-default-features` without the tests, the documented build: with
  them, dev-dependencies add features. `xtask/tests/cloud_e2e.rs` counts five scenarios.

Task 4 (`c196e56`, `68998e2`):
- **Both pipelines' halts are read** (`assert_chain_unhalted`), here and in every chain scenario of
  `kafka_source.rs`: each read only the pipeline from Kafka. A wrong place now fails.
- Each k3s scenario first uninstalls a release a failed run left, before its setup: the old pods hold
  the slot the setup drops.

Task 5 (`6972d1b`, `0b143cb`, `cd71eed`):
- **The failover's test is `load_kafka_handover`:** the ring gives that name and `b` to one node, and
  the run asserts it. Under the first name only the pipeline from Kafka moved, so the Kafka sink's
  takeover wasn't measured.
- `cargo xtask bench` and `chaos` take no filter: a run alone is a `cargo test` filter
  (`test-infra/README.md`).
- The outage run also asserts the writer's lag passed 40 s, so the pause was felt; the writer's copy
  is waited for before each run's load; a lag run records every figure before it asserts any.

The whole-branch review (`34e9cf1`, `cb803f6`):
- **Every "no halt" check requires the pipeline's state document**, the test's own pipeline's too: until
  then only the writer's place was checked. Seen failing with `state_apart` turned round.
- A failed k3s scenario prints its pods' logs before it uninstalls them, and the job prints Kafka's.
- The docs page says from when the lag counts for an upsert topic.

## Results (Task 5, Step 4)

The full runs, 2026-12-30, at `cd71eed`: a release build on the developer's machine (Docker VM of
7.65 GB), one at a time, the other test databases and Connect stopped. The defaults: 1,000 changes a
second asked, 100,000 keys a table, 30 minutes measured (1,801 samples a side).

| Run | PostgreSQL 19 | MySQL 9.7 | Target |
|---|---|---|---|
| `kafka_rate` | 999 changes/s | 999 changes/s | |
| `kafka_sink_lag` p50 / p99 | 15.7 s / 30.3 s | 15.5 s / 30.3 s | p99 ≤ 60 s |
| `kafka_chain_lag` p50 / p99 | 42.2 s / 61.0 s | 44.2 s / 61.0 s | p99 ≤ 90.3 s (the sink's + 60 s) |
| `kafka_failover_landed` / `_recovered`, both pipelines on the killed node | 59.9 s / 59.9 s | 59.6 s / 59.6 s | ≤ 120 s |
| The writer's lag at the end of the broker's 45 s pause | 51.9 s | 75.0 s | ≥ 40 s |
| `broker_outage_landed`, after the load ends | 40.5 s | 47.5 s | every row lands |

Every target is met, the leases stayed, and nothing halted. The broker's container held about 1.1 GiB
at most. The harness changes after `cd71eed` don't touch what these runs measure.
