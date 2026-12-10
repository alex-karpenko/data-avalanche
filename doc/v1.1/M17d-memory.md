---
updated: 2026-12-10
domain: Sink
tags: [v1.1.1, implementation-plan, m17d, memory, jemalloc, merge, merge-concurrency, delta, alerts, dashboards]
resolves: [DA-SINK-13, DA-SINK-14]
---

# M17d — Memory Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A node's memory stays within a small pod's limit while its pipelines MERGE side by side
(DA-SINK-14): the binary allocates with jemalloc, tuned to hand freed memory back, and a node can
limit its MERGEs at once (`globals.sink.merge_concurrency`), by number or by a byte budget of half
its memory. What `merge_memory_limit` bounds is said truly (DA-SINK-13). A day-long run on k3s
under a 1Gi limit shows it.

**Architecture:**

- **The allocator** (Task 1, the binary): `#[global_allocator]` is `tikv-jemallocator`; its
  tuning (`dirty_decay_ms:1000,muzzy_decay_ms:0`, and on Linux `background_thread:true`) is built
  in through `.cargo/config.toml`'s `[env]`, which jemalloc's build reads. A test reads both back
  through `tikv-jemalloc-ctl`.
- **The key** (Task 2, `config`): `globals.sink.merge_concurrency`, `off` (the default), a number
  (1–1024, V-141) or `auto`; class R. Spec patch S-M17d.1.
- **The gate** (Task 3, `sink-delta`, `core`): one `MergeGate` per node admits MERGEs first come
  first served, under `MergeLimit::Off`, `Count(n)` or `Auto` (a budget of half the node's memory,
  its cgroup limit else its RAM, read as delta-rs reads it; each MERGE weighs three times its
  table's bytes on storage; one heavier than the budget runs alone). `DeltaSink::attempt` holds a
  permit over its MERGE alone, and the commit's `CommitCost` says how long it waited (`waited`).
- **The wiring** (Task 4, the binary, `telemetry`, `cluster`, `deploy/grafana`): the worker
  factory owns the node's gate and hands it to every Delta sink it builds; a reload sets its
  limit. The pipeline's observer counts the wait in `data_avalanche_sink_merge_wait_seconds_total`
  (per table with `per_table`, spec patch S-M17d.2), and the Pipeline dashboard shows it.
- **The docs** (Task 5): `merge_memory_limit`'s texts, the sink page's "A node's MERGEs", the
  Memory sections of the site and the chart, the 1.1.1 release notes.
- **The day run** (Task 6): the manual-test setup on k3s at 20,000 rows, three pods at a 1Gi limit,
  `merge_concurrency: auto`, for 24 hours, each pod's memory read every hour.
- **The alert and the node's view** (Task 8, `deploy/`, the docs): `DataAvalancheMergeWait` when a
  pipeline's MERGEs wait over half the time for 15 minutes; the Cluster dashboard's "MERGE wait by
  node"; the runbook's section, and the wait named in the lag's, the slow commits' and the
  memory's.

**Tech Stack:** Rust 1.100.1 (edition 2024). `tikv-jemallocator` 0.7.0 (`tikv-jemalloc-sys`
0.7.1, jemalloc 5.3) and, for the test, `tikv-jemalloc-ctl` 0.7.0 with `stats`; `sysinfo` 0.38
with `system` only (already in `Cargo.lock`: deltalake-core 1.1.5 reads the memory limit with it).
deltalake 1.1 / deltalake-core 1.1.5, as pinned.

**Spec:**
- `doc/specs/Configuration_Specification.md` §6, §6.9 (new), §9.4.3, §13.3, §14: **spec patch
  S-M17d.1**, below (applied).
- `doc/specs/System-Overview.md` §Observability catalogue: **spec patch S-M17d.2**, below (applied).
- `doc/analysis/CDC_Design_Gap_Analysis_v1.md` DA-SINK-13, DA-SINK-14 (§80.1).
- `doc/research/Multi_Sink_Architecture_and_Delta_Lake.md` D-MS.15 (a MERGE's cost follows the
  files it touches; random-key churn rewrites about the whole table).
- `doc/v1.1/v1.1.0-release.md` §2 (the memory finding: 1Gi pods OOMKilled at 200,000-row tables).

### Spec patch S-M17d.1 (approved 2026-12-05, applied `a8f9d5c`): `globals.sink`

**§6**, the skeleton gains a line after `console`, and the opening sentence names it:

> Parameters not tied to any single pipeline: cloud target, application state location,
> management API, logging, cluster membership, tracing, the web console, **what a node's sinks
> share,** and provider-specific settings.

```yaml
  console:  { ... }     # optional (§6.8)
  sink:     { ... }     # optional (§6.9)
```

**§6.9 `globals.sink`** (new, after §6.8):

> What the sinks of every pipeline on a node share.
>
> | Field | Type | Required | Default | Mutability | Notes |
> |---|---|---|---|---|---|
> | `merge_concurrency` | `off` \| integer \| `auto` | no | `off` | R | How many Delta MERGEs a node runs at once, over all its pipelines (a pipeline MERGEs its tables one at a time; a node's pipelines MERGE side by side). `off`: no limit. An integer: at most that many, 1 – 1024 (V-141). `auto`: as many as half the node's memory holds — its cgroup memory limit, else its total memory — each MERGE counted at three times its table's data files' bytes; a MERGE heavier than the whole budget runs alone; when the node's memory can't be read, no limit. MERGEs are admitted in the order they ask. A waiting MERGE delays its pipeline's flush; the time is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies to the MERGEs not yet admitted; those running finish. |

**§9.4.3**, the sentence after the heading's first paragraph:

> `merge_memory_limit` is the exception: it bounds every MERGE.

becomes:

> `merge_memory_limit` is the exception: it applies to every MERGE.

and `merge_memory_limit`'s Notes:

> Memory ceiling of one table's MERGE (DataFusion's memory pool). `null` = no ceiling. …

become:

> Ceiling on the memory DataFusion's pool tracks for one table's MERGE: its joins and sorts, not
> the data files it reads and writes, which take most of a MERGE's memory (a 64 MiB ceiling on a
> million-row table's MERGE peaked at 361 MiB, M17d). `null` = no ceiling. A node's MERGEs are
> bounded by `globals.sink.merge_concurrency` (§6.9). …

(the rest of the Notes unchanged: the permanent failure, `SINK_REJECTED`, V-119).

**§13.3**, a row after V-140:

> | V-141 | `globals.sink.merge_concurrency` | An integer is 1 – 1024 (`0` would admit no MERGE; `off` is no limit). | error | config |

**§14**, the example's `globals` gains, after `console`:

```yaml
  sink:
    merge_concurrency: auto                    # off (default) | 1–1024 | auto: half the node's memory (§6.9)
```

### Spec patch S-M17d.2 (approved 2026-12-05, applied `a8f9d5c`): the MERGE wait

`System-Overview.md` §Observability catalogue, the **Sink** row:

> … Delta MERGE cost and maintenance signals: `data_avalanche_sink_merge_files_rewritten_total`,
> `data_avalanche_sink_merge_rows_copied_total`, **`data_avalanche_sink_merge_wait_seconds_total`
> (the time MERGEs waited for the node's `globals.sink.merge_concurrency`),**
> `data_avalanche_sink_soft_dropped_columns`

and the **Definitions**' last sentence:

> With `sink.metrics.per_table`, `rows_written_total`, `sink_merge_files_rewritten_total`**,**
> `sink_merge_rows_copied_total` **and `sink_merge_wait_seconds_total`** are counted per table
> (their sum over `table` is the pipeline's).

## Global Constraints

- Toolchain `1.100.1`, edition `2024`. `unsafe_code = "forbid"` (so jemalloc's tuning can't be a
  `malloc_conf` symbol, and glibc's can't be set with `mallopt`). Before every commit these pass:
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`.
- **`off` is 1.1.0's behaviour**: with `merge_concurrency` absent, every MERGE runs when its
  pipeline flushes, as before, and `waited` is zero.
- **A MERGE is never refused for its size**: under `auto` one heavier than the whole budget runs
  alone; no MERGE waits for ever behind later ones.
- **Spec values verbatim:** `off`, `auto`, 1 – 1024 (V-141), half the node's memory, three times
  the table's bytes, `data_avalanche_sink_merge_wait_seconds_total`.
- **Test gates:** plain `cargo test` stays hermetic. The sink's store scenarios run against the
  emulators with `DATA_AVALANCHE_IT=1` (`test-infra/up.sh`); the E2E suite with
  `--features e2e-hooks`, `--test-threads=1`, on PostgreSQL and on MySQL
  (`DATA_AVALANCHE_E2E_SOURCE=mysql`).
- **The site follows the behaviour in the same milestone** (`doc/v1.0/README.md`).
- **Code blocks:**
  - They are the verified content (built and run in a scratch workspace before this plan was
    presented; see Verification), already formatted.
  - Every block is a `git apply`-ready diff. A task's diffs apply in the order given, after the
    earlier tasks'; Step 3's diffs apply on top of Step 1's.
  - `Cargo.lock` is written by cargo.
- One commit per task, with the message given. Every commit ends with the session's attribution
  trailer, if one is configured.

## Review Focus

The inputs most likely to hurt someone running 1.1.1. Each is pinned by a test in the task after
the arrow.

1. **A pipeline stopped while its MERGE waits** (a pause, a lease lost, a node leaving): the
   waiting future is dropped; if its place stayed at the head of the line, every later MERGE on
   the node would wait for ever → Task 3 (`a_merge_given_up_while_waiting_leaves_the_line`).
2. **A table heavier than the whole budget** (a large table on a small pod under `auto`): it must
   run, alone, not wait for ever, and nothing may start beside it → Task 3
   (`a_merge_over_the_whole_budget_runs_alone`); and a small MERGE that came later mustn't
   overtake it for ever → Task 3 (`merges_are_admitted_in_arrival_order`).
3. **A reload while MERGEs wait** (raising, lowering, `off`): the waiting ones see the new limit,
   the running ones finish → Task 3 (`a_new_limit_applies_to_the_merges_waiting`), and the reload
   reaches the node's gate → Task 4 (`a_reload_sets_the_merge_limit`).
4. **What YAML makes of the value**: a bare `off` or `auto`, `0`, `Auto`, `false`, `-1`, `1.5`
   → Task 2 (`merge_concurrency_is_off_a_number_or_auto`, V-141's cases).
5. **A node whose memory can't be read** (no cgroup limit and no total from `sysinfo`): `auto`
   must not block every MERGE → Task 3 (`auto_without_the_nodes_memory_admits_every_merge`), and
   the node says so at start (Task 4, `Factory::new`'s warning).

## Decisions and rulings

- **D-M17d.1 No target-file-size key** (Oleksii, 2026-12-05). 1.1.1's memory item began as a
  smaller target file size for small pods (a sink key). Measured first (Verification): a MERGE's
  peak follows its table's size, not its files', since random-key churn rewrites every file; 16 MiB
  files lowered no peak. delta-rs's MERGE also takes its target only from the
  `delta.targetFileSize` table property, which `table_properties` already passes.
- **D-M17d.2 jemalloc, tuned, built in** (Oleksii, 2026-12-05, from the allocator probe). glibc's
  per-thread arenas kept what concurrent MERGEs freed (about 3.1 GiB); `MALLOC_ARENA_MAX=2` held
  less still, but is the environment's to set and slower (161 s against 131–141 s); mimalloc held
  2 GiB. jemalloc with `dirty_decay_ms:1000,muzzy_decay_ms:0` and a background thread held 443–589
  MiB at glibc's speed. The tuning is compiled in: jemalloc's build reads
  `JEMALLOC_SYS_WITH_MALLOC_CONF`, and first its target-prefixed form, so `.cargo/config.toml` gives
  Linux's two targets the background thread and every other target the rest (on macOS jemalloc
  has no background thread, and asking prints a warning at every start). The Dockerfile's
  `COPY . .` takes `.cargo/config.toml` into the build since the final review's fix (before it,
  `.dockerignore` left `.cargo/` out of the context, and the image built without the tuning);
  `the_image_is_built_with_jemalloc_s_tuning` catches that. The release builds from the
  repository's root, where cargo reads it; a build from elsewhere would lose the tuning, which
  `the_allocator_is_jemalloc_with_its_tuning` catches in CI.
- **D-M17d.3 One gate per node, in the Delta sink** (Oleksii, 2026-12-05: "off by default, can
  be off, a number or auto"). The memory is the node's, so the limit is: the worker factory owns
  one `MergeGate` and every sink it builds shares it. The gate holds only the MERGE: a truncate is
  a metadata-only DELETE, a marker-only commit writes no data. Admission is first come first
  served (a line of tickets), so a heavy MERGE is never overtaken for ever; a waiter that gives
  up leaves the line.
- **D-M17d.4 `auto` is a byte budget** (Oleksii, 2026-12-05). The budget is half the node's memory
  limit — its cgroup limit, else its RAM, read once at start as deltalake-core 1.1.5 reads it for
  its upload budget (`sysinfo`'s `cgroup_limits`, else `total_memory`). A MERGE weighs
  `MERGE_WEIGHT` (3) times its table's data files' bytes, summed from the snapshot the attempt
  reads (as `facts` sums them): measured, a MERGE's peak is 2–2.6 times them. A MERGE heavier than
  the whole budget runs alone, when nothing else runs. The factors are documented, not
  configurable. When the memory can't be read, `auto` admits every MERGE, and the node warns at
  start.
- **D-M17d.5 The wait is part of the commit's cost.** `CommitCost.waited` adds up a commit's waits
  over its attempts, zero when the MERGE was let in at once; the observer counts it with the
  MERGE's other cost, so the series has the same labels (`table` with `per_table`) and is counted
  for commits that land (M17b's rule for the MERGE counters).
- **D-M17d.6 Class R.** A reload's limit applies to the MERGEs waiting and the next ones; those
  running finish, so lowering a number lets the running ones finish over it. The budget isn't
  re-read: it is the node's memory, fixed while the process lives.
- **D-M17d.7 `merge_memory_limit` stays** (DA-SINK-13). It bounds what DataFusion's pool tracks (a
  MERGE's joins and sorts), and fails a MERGE that needs more, as before; only its texts change.
  Measured: a 64 MiB limit on a million-row table's MERGE peaked at 361 MiB and succeeded.
- **D-M17d.8 The day run** (Oleksii, 2026-12-05: "k3s, 20k rows"). The manual-test setup
  (`test-infra/manual/`), its loader capped at 20,000 rows (the lakes grow about 1.4 GB an hour,
  a day fits Docker's disk), three pods at a 1Gi limit, `merge_concurrency: auto`, 24 hours; each
  pod's memory, restarts, owned pipelines, lag and MERGE wait read every hour. It passes with no
  pod restarted, and each pod's peak working set in the last 12 hours within 10% of its peak in
  the first 12 (no growth). The manual setup keeps 1Gi and `auto` when it passes.
- **D-M17d.9 The manual setup vacuums its lakes** (Oleksii, 2026-12-08, from the day run: "we
  should use it in our manual test setup"; revised 2026-12-09, after the first day run filled the
  disk). D-M17d.8's 1.4 GB an hour was wrong. Each flush rewrites about a whole table's file, so
  the lakes grow with the tables' size: at the cap of 20,000 rows, from 9 GB an hour in the run's
  first hours to 35 GB an hour by its eleventh, still rising slowly (70% of it from the six tables
  at 40 changes a second, `reviews` and `ledger`, each file about 35 MB). Task 7 makes the vacuum
  the setup's own: a CronJob `vacuum` in `da-manual` runs every table through delta-rs's Python
  bindings every 10 minutes, in Lite mode, with a retention of 0. Lite mode deletes only the files
  a committed version removed, as the vacuum's snapshot lists them. A pipeline's MERGE reads its
  table's latest version, and only its own commits remove files (one writer, the lease), so no
  MERGE reads or writes a file the vacuum deletes. A retention of 0 because the bindings count
  retention in whole hours: an hour's would keep about 70 minutes of removed files (about 40 GB at
  35 GB an hour), 0 keeps about 10 minutes' (6 GB). What it costs: a read from outside (DuckDB) of
  an older version can fail on a deleted file, and is run again. It's the maintenance the spec
  leaves to the operator (System-Overview: VACUUM is external, the app never deletes data files),
  so the product doesn't change and no spec does. Python rather than a Rust tool on the
  workspace's delta-rs: its image builds in seconds, like the loader's, where the Rust one
  compiled for twelve minutes; and it is the "delta-rs tooling" the spec names.
- **D-M17d.10 Task 7, then the day run again** (Oleksii, approved 2026-12-09). The first day run ended in
  its eleventh hour with the node out of disk, under an hourly scratch vacuum (Task 6's
  deviations), so it measured ten hours, not the day's comparison. Task 7 runs next; then Task 6
  runs again from its Step 1, on a setup that vacuums itself. Its sampler also reads the RustFS
  volume's size.
- **D-M17d.11 The MERGE wait alerts, and shows by node** (Oleksii, approved 2026-12-09: "does it worth to
  review and update grafana dashboards and alerts rules"). Task 4 put the wait on the Pipeline
  dashboard only. Task 8 adds the rest. An alert, `DataAvalancheMergeWait` (warning): a pipeline's
  MERGEs waiting over half the time for 15 minutes, by node (`instance`), as the gate is the
  node's. It names the cause where `DataAvalancheReplicationLag` and `DataAvalancheSlowCommits`
  (whose time includes the wait) name only the effect. A pipeline MERGEs one table at a time, so
  its rate is at most 1, and 0.5 is half its time; the bound is a starting point, like the other
  rules' (the day runs never saw a wait: `auto` held no MERGE back). The Cluster dashboard's
  Resources row gains "MERGE wait by node", beside memory: the node short of memory is the one
  waiting. The runbook names the wait in the lag's, the slow commits' and the memory's sections.
  No new series, so no spec change: the rules and the dashboards are examples (DA-OBS-10,
  DA-OBS-11). Task 8 runs after the day run, which it doesn't touch.

## File map

| File | Task | What changes |
|---|---|---|
| `Cargo.toml` | 1, 3 | `tikv-jemallocator`, `tikv-jemalloc-ctl` (1); `sysinfo` (3) |
| `.cargo/config.toml` | 1 | `[env]`: jemalloc's tuning, the background thread on Linux's targets |
| `crates/data-avalanche/src/main.rs`, `Cargo.toml` | 1 | the global allocator and its test |
| `crates/data-avalanche-config/src/*.rs`, `tests/*.rs` | 2 | `globals.sink.merge_concurrency`: its type, leaf, defaults, class, V-141, field docs |
| `xtask/src/config.rs`, `docs/src/content/docs/reference/*.md` | 2 | the reference's block and type; the generated pages |
| `crates/data-avalanche-core/src/sink.rs` | 3 | `CommitCost.waited` |
| `crates/data-avalanche-sink-delta/src/gate.rs` (new), `sink.rs`, `lib.rs`, `Cargo.toml`, `tests/sink/gate.rs` (new) | 3 | the gate; the MERGE through it |
| `crates/data-avalanche-{pipeline,cluster,api}/src/*.rs` | 3 | `CommitCost` literals in tests: `..CommitCost::default()` |
| `crates/data-avalanche/src/wiring.rs`, `run.rs` | 4 | the factory's gate, every Delta sink on it, the reload |
| `crates/data-avalanche-telemetry/src/lib.rs`, `tests/*.rs`, `crates/data-avalanche-cluster/src/controller.rs` | 4 | `data_avalanche_sink_merge_wait_seconds_total` |
| `deploy/grafana/data-avalanche-pipeline.json`, its chart copy | 4 | the panel "MERGE wait" |
| `docs/src/content/docs/deployment/observability.md` | 4 | the series |
| `crates/data-avalanche/tests/e2e/observability.rs` | 4 | the live series include the wait |
| `docs/src/content/docs/configuration/sink.md`, `deployment/kubernetes.md`, `deploy/helm/data-avalanche/README.md`, `crates/data-avalanche-sink-delta/src/config.rs`, `doc/v1.1/README.md` | 5 | the texts |
| `test-infra/manual/values.yaml`, `config.yaml`, the Memory tables of Task 5's pages | 6 | the day run's settings and results |
| `test-infra/manual/vacuum/Dockerfile`, `vacuum.py` (new), `manifests.yaml`, `up.sh`, `README.md` | 7 | the lakes' vacuum, a CronJob, every 10 minutes |
| `deploy/prometheus/alerts.yaml`, `alerts.test.yaml`, `crates/data-avalanche-telemetry/tests/catalogue.rs`, `deploy/grafana/data-avalanche-cluster.json`, the chart's copies | 8 | `DataAvalancheMergeWait`; "MERGE wait by node" |
| `docs/src/content/docs/runbooks/alerts.md`, `deployment/observability.md`, `doc/v1.1/README.md` | 8 | the alert's section, its row, the release note |

## Verification (where the code came from)

**The probes** (scratch crates against deltalake 1.1 / deltalake-core 1.1.5, not kept):

- *A MERGE's peak against the table and the target file size* (macOS, peak RSS by `time -l`;
  loader-shaped rows: a key, a timestamp, two numbers, three strings; three MERGEs of 1,200
  random-key upserts each, deletion vectors off):

  | Rows | Table | Default target | `delta.targetFileSize` 16 MiB |
  |---|---|---|---|
  | 20,000 | 3.5 MB, 1 file | 53 MiB | 55 MiB |
  | 200,000 | 35 MB, 4 files | 135 MiB | 134 MiB (3 files rewritten each time) |
  | 1,000,000 | 175 MB, 20 files | 410 MiB | 478 MiB (11 files rewritten each time) |

  Every MERGE rewrote every file and copied all but the changed rows (D-M17d.1).
- *`merge_memory_limit`* (the same million-row table, two MERGEs each): no limit 402 MiB; 256 MiB
  396; 128 MiB 382; 64 MiB 361, all succeeding (D-M17d.7).
- *The allocator* (Linux, `rust:1.100.1-trixie` in Docker: three pipelines of four 200,000-row
  tables MERGEd side by side, each pipeline its tables one at a time, as a node does; 1,200
  random-key upserts a MERGE; the process's RSS sampled, and `VmHWM`). 20 cycles:

  | Allocator | Unbounded: end / peak | One MERGE at a time: end / peak |
  |---|---|---|
  | glibc | 2,833 / 2,887 MiB | 1,956 / 1,990 MiB |
  | glibc, `MALLOC_ARENA_MAX=2` | 431 / 547 MiB | 282 / 339 MiB |
  | jemalloc | 838 / 1,058 MiB (753 at +10 s) | 692 / 861 MiB (405 at +10 s) |
  | mimalloc | 2,007 / 2,324 MiB | 1,343 / 1,414 MiB |

  One MERGE at a time took 69–73 s against 44–53 s. Then 80 cycles, unbounded:

  | Allocator | RSS while running | Peak | +10 s | Time |
  |---|---|---|---|---|
  | glibc | rising to ~3.1 GiB | 3,207 MiB | 3,052 MiB | 131 s |
  | `MALLOC_ARENA_MAX=2` | 365–471 MiB | 530 MiB | 408 MiB | 161 s |
  | `MALLOC_ARENA_MAX=4` | 518–623 MiB | 710 MiB | 544 MiB | 136 s |
  | jemalloc | 790–930 MiB | 1,154 MiB | 425 MiB | 133 s |
  | jemalloc, tuned (D-M17d.2) | 443–589 MiB | 835 MiB | 265 MiB | 141 s |

- *jemalloc's tuning* (`tikv-jemalloc-sys` 0.7.1's build): it reads
  `<TARGET>_JEMALLOC_SYS_WITH_MALLOC_CONF` before `JEMALLOC_SYS_WITH_MALLOC_CONF`; read back
  through `tikv-jemalloc-ctl` (`config::malloc_conf`, `opt::background_thread`): on macOS
  `dirty_decay_ms:1000,muzzy_decay_ms:0` and no background thread, on Linux x86_64 the background
  thread on. With `background_thread:true` on macOS every start prints
  `<jemalloc>: option background_thread currently supports pthread only`.

**The code.** Every block below was built and run in a scratch workspace on `b089c79`, task by
task:

- after each task: `cargo fmt --all --check`, both clippy runs and `cargo test --workspace`;
  the last run 1,903 passed;
- after Task 1, its test on Linux (`rust:1.100.1-trixie`): `the_allocator_is_jemalloc_with_its_tuning` passed, the background thread on;
- after Task 3, the sink's store scenarios against the emulators (`DATA_AVALANCHE_IT=1`,
  `DATA_AVALANCHE_SKIP_GCS=1`): 109 passed (76 unit, 33 scenarios: the gate's among them);
- after Task 4, the E2E suite on MySQL 8.4: 69/69 (826 s); on PostgreSQL 18: 68/69 (864 s), the
  one failure `streaming::a_large_transaction_lands_at_once` (two commits for the 50,000 rows,
  never seen in part), DA-X-13's flake, seen before on branches that touch no sink code. Alone it
  passed 3 of 3. Under `off` (the E2E's default) the gate admits at once and makes no commit of
  its own: the sink's only change on that path is summing the table's file sizes;
- after Task 5, the site's build (`All internal links are valid.`) and
  `cargo xtask docs --check`.

The blocks were then replayed from this document on the branch's commit before Task 1 (with
`git apply`, task by task, cargo writing `Cargo.lock`), and the result matched the scratch
workspace byte for byte.

Task 6's sampler hasn't run: the manual-test setup wasn't up while planning. Its Step 2 runs it
once by hand before the day starts.

**Task 7** (added 2026-12-08, during Task 6's day run). Its image was built from the blocks below
(`python:3.15-slim`; `deltalake` 1.7.0, `boto3` 1.44.20 at build time):
- against test-infra's RustFS, a scratch bucket with two tables (`a/x/t1`, `a/y/t2`), each written
  four times with `mode="overwrite"`, the script at a retention of 0: the dry run counted 6 files;
  the real run deleted them and committed VACUUM START and END; each table read back its last
  version's rows, one Parquet file left. A second run counted the same 6 again: Lite mode reads
  the log's tombstones, so a run's count isn't the space it freed;
- in k3s, a Job with the CronJob's container and `VACUUM_DRY_RUN=1`, against the day run's lakes:
  `36 tables, 15963 files to delete, 0 skipped`, in 17 s, with `AWS_REGION`, `AWS_ENDPOINT_URL`
  and `AWS_ALLOW_HTTP` as the CronJob gives them. That is the one in-cluster run: the CronJob and
  `up.sh`'s lines first run in Task 7.

Revised 2026-12-09 (D-M17d.9): the bindings take the retention in whole hours
(`retention_hours=0.25` raises `TypeError: 'float' object cannot be interpreted as an integer`;
`0` works), so the retention is 0 and the run every 10 minutes. The S3 test above already ran at a
retention of 0. The revised blocks were built into the image again and replayed as before.

**Task 8** (added 2026-12-09, during Task 6's second day run). Its blocks were applied to a
scratch worktree at `04a9bef` and checked there:
- promtool (`prom/prometheus:v3.16.0`, as CI): without the rule, `FAILED` at 25m, `got:[]`; with
  it, `SUCCESS`, and `promtool check rules` `24 rules found`. The first draft expected the alert at
  16m, as `DataAvalancheSlowCommits`'s case does: promtool's `rate` doesn't extrapolate before a
  series' first sample, so the 15-minute rate climbs 0.053 a minute, passes 0.5 at 10m, and the
  alert fires at 25m. A ratio (`histogram_quantile`) isn't affected;
- `cargo test -p data-avalanche-telemetry --test catalogue`: before the rule, the count's
  `left: 23`, `right: 24`, and the runbook's section without its alert; with it, 8 passed (the
  dashboards' tests included: the new panel's series, labels and id);
- the chart's copies `cmp` equal to the files. `packaging` and the workspace's gates weren't run
  in the scratch tree (the day run was on): Step 6 runs them.

---

## Tasks

### Task 1: jemalloc, tuned

**Files:**
- Modify: `Cargo.toml` (`tikv-jemallocator`, `tikv-jemalloc-ctl`), `crates/data-avalanche/Cargo.toml`
- Modify: `crates/data-avalanche/src/main.rs` (the global allocator, its test)
- Modify: `.cargo/config.toml` (`[env]`: jemalloc's tuning)

**Interfaces:**
- Consumes: nothing.
- Produces: the process allocates through jemalloc; nothing else changes.

- [ ] **Step 1: Write the failing test**

````diff
diff --git a/Cargo.toml b/Cargo.toml
index dac7942..9ca4708 100644
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -72,6 +72,10 @@ arrow-cast = "59"
 deltalake = { version = "=1.1.2", default-features = false, features = ["datafusion", "rustls", "s3", "gcs", "azure"] }
 deltalake-core = { version = "=1.1.5", default-features = false }
 url = "2"
+# The binary's allocator (M17d): jemalloc, its tuning built in (`.cargo/config.toml`), and
+# its control interface for the test that checks both.
+tikv-jemallocator = "0.7"
+tikv-jemalloc-ctl = { version = "0.7", features = ["stats"] }
 # The PostgreSQL source (roadmap §2.1): the replication transport (the pgoutput decoder is ours;
 # the S-PG probes chose it on 0.4.1, the 1.0.1 integration suite verified 0.5), and rustls for the
 # catalog connection.
diff --git a/crates/data-avalanche/Cargo.toml b/crates/data-avalanche/Cargo.toml
index f74ceac..9e6b82e 100644
--- a/crates/data-avalanche/Cargo.toml
+++ b/crates/data-avalanche/Cargo.toml
@@ -46,6 +46,7 @@ jsonwebtoken.workspace = true
 mysql_async.workspace = true
 rcgen.workspace = true
 tempfile.workspace = true
+tikv-jemalloc-ctl.workspace = true
 tokio-postgres.workspace = true
 tokio-rustls.workspace = true
 
diff --git a/crates/data-avalanche/src/main.rs b/crates/data-avalanche/src/main.rs
index 9690767..d817c6f 100644
--- a/crates/data-avalanche/src/main.rs
+++ b/crates/data-avalanche/src/main.rs
@@ -26,3 +26,34 @@ fn main() -> std::process::ExitCode {
         }
     }
 }
+
+#[cfg(test)]
+mod tests {
+    use tikv_jemalloc_ctl::{config, epoch, opt, stats};
+
+    /// The process allocates through jemalloc (its statistics count a fresh 64 MiB), with the
+    /// tuning `.cargo/config.toml` builds in: freed pages go back within a second, and on Linux
+    /// a background thread returns them (M17d: glibc's arenas held ~3 GiB where this holds ~500
+    /// MiB). Elsewhere jemalloc has no background thread, and asking for one only warns.
+    #[test]
+    fn the_allocator_is_jemalloc_with_its_tuning() {
+        let before = {
+            epoch::advance().unwrap();
+            stats::allocated::read().unwrap()
+        };
+        let held = vec![1_u8; 64 << 20];
+        epoch::advance().unwrap();
+        let after = stats::allocated::read().unwrap();
+        assert!(after >= before + (64 << 20), "{before} → {after}");
+        drop(held);
+
+        let conf = config::malloc_conf::read().unwrap();
+        assert!(
+            conf.contains("dirty_decay_ms:1000,muzzy_decay_ms:0"),
+            "{conf:?}"
+        );
+        let linux = cfg!(target_os = "linux");
+        assert_eq!(conf.contains("background_thread:true"), linux, "{conf:?}");
+        assert_eq!(opt::background_thread::read().unwrap(), linux);
+    }
+}
````

- [ ] **Step 2: Run it to see it fail**

Run: `cargo test -p data-avalanche --bin data-avalanche the_allocator_is_jemalloc`
Expected: FAIL at the first assertion, `61440 → 61440` (the figures vary): the system allocator
served the 64 MiB, so jemalloc's statistics didn't move.

- [ ] **Step 3: Allocate through jemalloc, its tuning built in**

````diff
diff --git a/.cargo/config.toml b/.cargo/config.toml
index e06bde7..60e01da 100644
--- a/.cargo/config.toml
+++ b/.cargo/config.toml
@@ -1,3 +1,11 @@
 # `cargo xtask <command>`: the repository's automation (roadmap §2), e.g. `cargo xtask docs`.
 [alias]
 xtask = "run --quiet --package xtask --"
+
+# jemalloc's tuning, built into the binary (M17d): freed pages go back to the system within a
+# second, and on Linux a background thread returns them. Elsewhere jemalloc has no background
+# thread (asking for one prints a warning at every start), so only Linux's targets name it.
+[env]
+JEMALLOC_SYS_WITH_MALLOC_CONF = "dirty_decay_ms:1000,muzzy_decay_ms:0"
+X86_64_UNKNOWN_LINUX_GNU_JEMALLOC_SYS_WITH_MALLOC_CONF = "background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0"
+AARCH64_UNKNOWN_LINUX_GNU_JEMALLOC_SYS_WITH_MALLOC_CONF = "background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0"
diff --git a/crates/data-avalanche/Cargo.toml b/crates/data-avalanche/Cargo.toml
index 9e6b82e..501d0cb 100644
--- a/crates/data-avalanche/Cargo.toml
+++ b/crates/data-avalanche/Cargo.toml
@@ -27,6 +27,7 @@ object_store.workspace = true
 rustls.workspace = true
 serde_json.workspace = true
 thiserror.workspace = true
+tikv-jemallocator.workspace = true
 tokio = { workspace = true, features = ["signal", "net"] }
 tracing.workspace = true
 tracing-subscriber = { workspace = true, features = ["fmt", "json"] }
diff --git a/crates/data-avalanche/src/main.rs b/crates/data-avalanche/src/main.rs
index d817c6f..e51e74c 100644
--- a/crates/data-avalanche/src/main.rs
+++ b/crates/data-avalanche/src/main.rs
@@ -3,6 +3,11 @@
 use clap::Parser;
 use data_avalanche::{Cli, Command};
 
+/// jemalloc, tuned in `.cargo/config.toml`: under concurrent MERGEs glibc's per-thread arenas
+/// kept a node at ~3 GiB where jemalloc holds ~500 MiB (M17d).
+#[global_allocator]
+static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
+
 fn main() -> std::process::ExitCode {
     let cli = Cli::parse();
     // One rustls provider before any TLS (DA-DEP-5): two are linked.
````

- [ ] **Step 4: Run it to see it pass, here and on Linux**

Run: `cargo test -p data-avalanche --bin data-avalanche the_allocator_is_jemalloc`
Expected: PASS, and no `<jemalloc>:` line on stderr. Then on Linux, where the background thread
must be on (the repository mounted, cargo's registry in a volume):

```bash
docker run --rm -v "$PWD":/src -v m17d-cargo:/usr/local/cargo/registry -v m17d-target:/target \
  -e CARGO_TARGET_DIR=/target -w /src rust:1.100.1-trixie \
  cargo test --locked -p data-avalanche --bin data-avalanche the_allocator_is_jemalloc
docker volume rm m17d-cargo m17d-target
```

Expected: PASS. Then the gates:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock .cargo/config.toml crates/data-avalanche/Cargo.toml crates/data-avalanche/src/main.rs
git commit -m "build(data-avalanche): jemalloc, tuned to hand freed memory back (DA-SINK-14)"
```

### Task 2: `globals.sink.merge_concurrency`

**Files:**
- Modify: `crates/data-avalanche-config/src/resolved.rs` (`GlobalSink`, `MergeConcurrency`,
  `Globals.sink`), `coerce.rs` (its leaf), `raw.rs`, `walk.rs`, `build.rs`, `mutability.rs` (class
  R), `registry.rs` and `rules/domain.rs` (V-141), `field_docs.rs`
- Modify: `xtask/src/config.rs` (the block's line, the type's name in the reference)
- Modify: `docs/src/content/docs/reference/configuration.md`, `validation-rules.md` (generated:
  `cargo xtask docs`)
- Test: `crates/data-avalanche-config/tests/load.rs`, `diff.rs`, `rules/domain.rs`; the registry's
  count (`registry.rs`)

**Interfaces:**
- Consumes: nothing.
- Produces: `data_avalanche_config::GlobalSink { pub merge_concurrency: MergeConcurrency }` (`Copy`,
  `Eq`, `Serialize`); `pub enum MergeConcurrency { Off /* default */, Count(u32), Auto }`
  (`Copy`, `Default`, `Eq`; serializes as `"off"`, the number, `"auto"`); `Globals.sink:
  GlobalSink`.

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/crates/data-avalanche-config/src/registry.rs b/crates/data-avalanche-config/src/registry.rs
index 6b2df4d..624bd15 100644
--- a/crates/data-avalanche-config/src/registry.rs
+++ b/crates/data-avalanche-config/src/registry.rs
@@ -1185,7 +1185,7 @@ mod tests {
 
     #[test]
     fn has_every_spec_rule_once_in_order() {
-        assert_eq!(RULES.len(), 134);
+        assert_eq!(RULES.len(), 135);
         assert!(
             RULES.windows(2).all(|w| w[0].id < w[1].id),
             "sorted, no duplicates"
diff --git a/crates/data-avalanche-config/tests/diff.rs b/crates/data-avalanche-config/tests/diff.rs
index 0544162..64972e4 100644
--- a/crates/data-avalanche-config/tests/diff.rs
+++ b/crates/data-avalanche-config/tests/diff.rs
@@ -87,6 +87,24 @@ fn a_threshold_change_applies_in_place() {
     );
 }
 
+/// A node's MERGE limit is class R (§6.9): a reload applies it to the MERGEs not yet started.
+#[test]
+fn a_merge_concurrency_change_applies_in_place() {
+    let new = MINIMAL.replace(
+        "state: { bucket: app-state }",
+        "state: { bucket: app-state }\n  sink: { merge_concurrency: auto }",
+    );
+    let d = diff(&load(MINIMAL), &load(&new), &unknown);
+    assert!(!d.is_rejected());
+    let globals: Vec<(&str, Mutability)> = d
+        .globals
+        .iter()
+        .map(|g| (g.path.as_str(), g.class))
+        .collect();
+    assert_eq!(globals, [("globals.sink.merge_concurrency", Mutability::R)]);
+    assert!(d.pipelines.is_empty(), "{:#?}", d.pipelines);
+}
+
 #[test]
 fn pr_change_restarts_the_pipeline() {
     let new = MINIMAL.replace("db.example.com", "db2.example.com");
diff --git a/crates/data-avalanche-config/tests/load.rs b/crates/data-avalanche-config/tests/load.rs
index e4188f5..9a0f0d5 100644
--- a/crates/data-avalanche-config/tests/load.rs
+++ b/crates/data-avalanche-config/tests/load.rs
@@ -154,6 +154,13 @@ fn applies_spec_defaults() {
         },
         "config §6.8's defaults: the console off, its records kept 24 h and 30 days, the attention thresholds 1.1.0 fixed"
     );
+    assert_eq!(
+        g.sink,
+        GlobalSink {
+            merge_concurrency: MergeConcurrency::Off
+        },
+        "config §6.9's default: no limit on a node's MERGEs"
+    );
     let p = &cfg.pipelines["orders"];
     assert_eq!(p.source.ssl_mode, SslMode::Require);
     assert_eq!(p.source.timeouts.snapshot, Duration::from_secs(6 * 3600));
@@ -285,6 +292,43 @@ fn a_mysql_server_id_and_heartbeat_resolve() {
     assert_eq!(set.heartbeat, Duration::from_secs(5));
 }
 
+/// `globals.sink.merge_concurrency` (§6.9) is `off`, a number or `auto`; anything else is no
+/// value of it, and names the three.
+#[test]
+fn merge_concurrency_is_off_a_number_or_auto() {
+    let with = |v: &str| {
+        MINIMAL.replace(
+            "state: { bucket: app-state }",
+            &format!("state: {{ bucket: app-state }}\n  sink: {{ merge_concurrency: {v} }}"),
+        )
+    };
+    for (written, read) in [
+        ("off", MergeConcurrency::Off),
+        ("1", MergeConcurrency::Count(1)),
+        ("4", MergeConcurrency::Count(4)),
+        ("auto", MergeConcurrency::Auto),
+    ] {
+        let loaded = load_str(&with(written), &env(&[("PW", "pw")]), &fp_key())
+            .unwrap_or_else(|r| panic!("{written}: {r:#?}"));
+        assert_eq!(
+            loaded.config.globals.sink.merge_concurrency, read,
+            "{written}"
+        );
+    }
+    for written in ["Auto", "false", "-1", "two", "1.5"] {
+        let report = load_str(&with(written), &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
+        let d = report
+            .iter()
+            .find(|d| d.path == "globals.sink.merge_concurrency")
+            .unwrap_or_else(|| panic!("{written}: {report:#?}"));
+        assert!(
+            d.message.contains("off, auto or a number of MERGEs"),
+            "{written}: {}",
+            d.message
+        );
+    }
+}
+
 #[test]
 fn a_merge_memory_limit_resolves_to_bytes() {
     let yaml = MINIMAL.replace("delta: {}", "delta: { merge_memory_limit: 256MiB }");
diff --git a/crates/data-avalanche-config/tests/rules/domain.rs b/crates/data-avalanche-config/tests/rules/domain.rs
index 55f7ad3..4e16412 100644
--- a/crates/data-avalanche-config/tests/rules/domain.rs
+++ b/crates/data-avalanche-config/tests/rules/domain.rs
@@ -557,6 +557,24 @@ pub fn cases() -> Vec<Case> {
         case("V-140", Silent, "a lag target of 24 hours", || {
             pg_delta().set("/defaults/lag_target", json!("24h"))
         }),
+        case("V-141", Error, "no MERGE at a time", || {
+            pg_delta().set("/globals/sink/merge_concurrency", json!(0))
+        }),
+        case("V-141", Error, "1025 MERGEs at a time", || {
+            pg_delta().set("/globals/sink/merge_concurrency", json!(1025))
+        }),
+        case("V-141", Silent, "one MERGE at a time", || {
+            pg_delta().set("/globals/sink/merge_concurrency", json!(1))
+        }),
+        case("V-141", Silent, "1024 MERGEs at a time", || {
+            pg_delta().set("/globals/sink/merge_concurrency", json!(1024))
+        }),
+        case("V-141", Silent, "auto", || {
+            pg_delta().set("/globals/sink/merge_concurrency", json!("auto"))
+        }),
+        case("V-141", Silent, "off", || {
+            pg_delta().set("/globals/sink/merge_concurrency", json!("off"))
+        }),
         case("V-132", Silent, "the bounds", || {
             pg_delta().set("/globals/console", json!({"session_ttl": "7d", "history": {"retention": "1h"}, "events": {"retention": "400d"}}))
         }),
````

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p data-avalanche-config`
Expected: FAIL to compile: `cannot find struct, variant or union type GlobalSink`, `cannot find
type MergeConcurrency`, `no field sink on type Globals`.

- [ ] **Step 3: The key, its leaf, its rule and its docs**

````diff
diff --git a/crates/data-avalanche-config/src/build.rs b/crates/data-avalanche-config/src/build.rs
index fdc971f..8cab1bf 100644
--- a/crates/data-avalanche-config/src/build.rs
+++ b/crates/data-avalanche-config/src/build.rs
@@ -471,6 +471,14 @@ fn globals(g: &RawGlobals, ctx: &mut Ctx) -> Option<Globals> {
         &at.key("console"),
         ctx,
     );
+    let sink = g.sink.clone().unwrap_or_default();
+    let merge_concurrency = or(
+        ctx,
+        &sink.merge_concurrency,
+        &at.key("sink"),
+        "merge_concurrency",
+        MergeConcurrency::Off,
+    );
     Some(Globals {
         cloud: cloud?,
         state: GlobalState {
@@ -492,6 +500,9 @@ fn globals(g: &RawGlobals, ctx: &mut Ctx) -> Option<Globals> {
             account_name: account_name?,
         },
         console: console?,
+        sink: GlobalSink {
+            merge_concurrency: merge_concurrency?,
+        },
     })
 }
 
diff --git a/crates/data-avalanche-config/src/coerce.rs b/crates/data-avalanche-config/src/coerce.rs
index 64159b1..98cd351 100644
--- a/crates/data-avalanche-config/src/coerce.rs
+++ b/crates/data-avalanche-config/src/coerce.rs
@@ -95,6 +95,22 @@ impl LeafType for ByteSize {
     }
 }
 
+impl LeafType for crate::MergeConcurrency {
+    const EXPECTED: &'static str = "off, auto or a number of MERGEs";
+
+    fn parse_leaf(text: &str) -> Result<Self, String> {
+        match text {
+            "off" => Ok(Self::Off),
+            "auto" => Ok(Self::Auto),
+            _ if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) => text
+                .parse()
+                .map(Self::Count)
+                .map_err(|_| format!("{text:?} is out of range for a number of MERGEs")),
+            _ => Err(format!("{text:?} is not off, auto or a number of MERGEs")),
+        }
+    }
+}
+
 impl LeafType for HostPort {
     const EXPECTED: &'static str = "a host:port";
 
diff --git a/crates/data-avalanche-config/src/field_docs.rs b/crates/data-avalanche-config/src/field_docs.rs
index 39d96ae..998d5d0 100644
--- a/crates/data-avalanche-config/src/field_docs.rs
+++ b/crates/data-avalanche-config/src/field_docs.rs
@@ -433,6 +433,11 @@ pub const FIELD_DOCS: &[FieldDoc] = &[
         Value("2m"),
         "A removed pipeline whose teardown is still pending this long needs attention; 30 seconds to 1 hour (V-139).",
     ),
+    f(
+        "globals.sink.merge_concurrency",
+        Value("off"),
+        "How many Delta MERGEs this node runs at once, across all its pipelines: `off` (no limit), a number from 1 to 1024 (V-141), or `auto`: as many as half the node's memory limit holds (its cgroup limit, else its RAM), each MERGE counted at three times its table's size on storage; a MERGE larger than that runs alone. A waiting MERGE is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies it.",
+    ),
     // ---- a pipeline (config §9) ----
     f(
         "pipelines.*.id",
diff --git a/crates/data-avalanche-config/src/mutability.rs b/crates/data-avalanche-config/src/mutability.rs
index fc2fadd..0ffefce 100644
--- a/crates/data-avalanche-config/src/mutability.rs
+++ b/crates/data-avalanche-config/src/mutability.rs
@@ -43,6 +43,7 @@ pub(crate) const CLASSES: &[(&str, Mutability)] = &[
     ("globals.tracing", R),
     ("globals.azure", Proc),
     ("globals.console", R),
+    ("globals.sink", R),
     ("pipelines.*.name", R),
     // Diffs match pipelines by `id`, so a field-level `id` change never happens (an `id` change is
     // remove + add, §9.1). This entry exists only so `unclassified_paths` covers the path.
diff --git a/crates/data-avalanche-config/src/raw.rs b/crates/data-avalanche-config/src/raw.rs
index a15eabe..a523b7a 100644
--- a/crates/data-avalanche-config/src/raw.rs
+++ b/crates/data-avalanche-config/src/raw.rs
@@ -39,6 +39,14 @@ pub(crate) struct RawGlobals {
     pub tracing: Option<RawTracing>,
     pub azure: Option<RawAzure>,
     pub console: Option<RawConsole>,
+    pub sink: Option<RawGlobalSink>,
+}
+
+/// `globals.sink` (§6.9).
+#[derive(Debug, Clone, Default, Deserialize)]
+#[serde(deny_unknown_fields)]
+pub(crate) struct RawGlobalSink {
+    pub merge_concurrency: L<crate::MergeConcurrency>,
 }
 
 #[derive(Debug, Clone, Default, Deserialize)]
diff --git a/crates/data-avalanche-config/src/registry.rs b/crates/data-avalanche-config/src/registry.rs
index 624bd15..66b7600 100644
--- a/crates/data-avalanche-config/src/registry.rs
+++ b/crates/data-avalanche-config/src/registry.rs
@@ -1172,6 +1172,14 @@ pub const RULES: &[RuleMeta] = &[
         r#"lag_target"#,
         r#"1 s – 24 h."#,
     ),
+    rule(
+        "V-141",
+        Error,
+        L::Config,
+        Config,
+        r#"globals.sink.merge_concurrency"#,
+        r#"A number of MERGEs is 1 – 1024."#,
+    ),
 ];
 
 /// The registry entry for `id` (`"V-007"`).
diff --git a/crates/data-avalanche-config/src/resolved.rs b/crates/data-avalanche-config/src/resolved.rs
index 609c0b9..378d94d 100644
--- a/crates/data-avalanche-config/src/resolved.rs
+++ b/crates/data-avalanche-config/src/resolved.rs
@@ -44,6 +44,7 @@ pub struct Globals {
     pub tracing: Tracing,
     pub azure: Azure,
     pub console: Console,
+    pub sink: GlobalSink,
 }
 
 #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
@@ -194,6 +195,32 @@ pub struct Azure {
     pub account_name: Option<String>,
 }
 
+/// `globals.sink` (§6.9): what the sinks of every pipeline on a node share.
+#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
+pub struct GlobalSink {
+    pub merge_concurrency: MergeConcurrency,
+}
+
+/// How many Delta MERGEs a node runs at once (§6.9): `off` (no limit), a number, or `auto` (as
+/// many as half the node's memory holds, each MERGE weighed by its table's size).
+#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
+pub enum MergeConcurrency {
+    #[default]
+    Off,
+    Count(u32),
+    Auto,
+}
+
+impl Serialize for MergeConcurrency {
+    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
+        match self {
+            Self::Off => s.serialize_str("off"),
+            Self::Count(n) => s.serialize_u32(*n),
+            Self::Auto => s.serialize_str("auto"),
+        }
+    }
+}
+
 /// `globals.console` (§6.8): the web console under `/ui/`, the retention of the events and the
 /// chart history it reads (recorded whether it is on or off), and its attention thresholds.
 #[derive(Debug, Clone, PartialEq, Serialize)]
diff --git a/crates/data-avalanche-config/src/rules/domain.rs b/crates/data-avalanche-config/src/rules/domain.rs
index 6c70855..8450ee5 100644
--- a/crates/data-avalanche-config/src/rules/domain.rs
+++ b/crates/data-avalanche-config/src/rules/domain.rs
@@ -270,6 +270,20 @@ fn globals(g: &RawGlobals, ctx: &mut Ctx) {
             );
         }
     }
+    // V-141
+    let mc_at = root.key("sink").key("merge_concurrency");
+    if let Some(s) = &g.sink
+        && let Some((crate::MergeConcurrency::Count(n), loc)) =
+            val(ctx, &s.merge_concurrency, &mc_at)
+        && !(1..=1024).contains(&n)
+    {
+        ctx.error(
+            "V-141",
+            &mc_at,
+            loc,
+            format!("merge_concurrency must be 1 to 1024 MERGEs, or off, got {n}"),
+        );
+    }
 }
 
 /// The rules of this module that read one field of a `RawPipeline`-shaped block. Shared by the
diff --git a/crates/data-avalanche-config/src/walk.rs b/crates/data-avalanche-config/src/walk.rs
index e368d3a..abb0934 100644
--- a/crates/data-avalanche-config/src/walk.rs
+++ b/crates/data-avalanche-config/src/walk.rs
@@ -326,7 +326,8 @@ walk_fields!(RawGlobals {
     cluster,
     tracing,
     azure,
-    console
+    console,
+    sink
 });
 walk_fields!(RawGlobalState { bucket, prefix });
 walk_fields!(RawApi {
@@ -394,6 +395,7 @@ walk_fields!(RawTracing {
     headers
 });
 walk_fields!(RawAzure { account_name });
+walk_fields!(RawGlobalSink { merge_concurrency });
 walk_fields!(RawConsole {
     enabled,
     session_key,
diff --git a/docs/src/content/docs/reference/configuration.md b/docs/src/content/docs/reference/configuration.md
index 4638259..6388e41 100644
--- a/docs/src/content/docs/reference/configuration.md
+++ b/docs/src/content/docs/reference/configuration.md
@@ -230,6 +230,14 @@ Rules for the whole block: [V-139](/data-avalanche/reference/validation-rules/#v
 | `unheld_for` | duration | `30s` | applied |  | A lease with no holder, or one that stopped renewing, for this long needs attention; 5 seconds to 10 minutes (V-139). |
 | `removal_pending_for` | duration | `2m` | applied |  | A removed pipeline whose teardown is still pending this long needs attention; 30 seconds to 1 hour (V-139). |
 
+## `globals.sink`
+
+What the sinks of every pipeline on a node share.
+
+| Key | Type | Default | On reload | Rules | Description |
+|---|---|---|---|---|---|
+| `merge_concurrency` | `off` \| `auto` \| integer | `off` | applied | [V-141](/data-avalanche/reference/validation-rules/#v-141) | How many Delta MERGEs this node runs at once, across all its pipelines: `off` (no limit), a number from 1 to 1024 (V-141), or `auto`: as many as half the node's memory limit holds (its cgroup limit, else its RAM), each MERGE counted at three times its table's size on storage; a MERGE larger than that runs alone. A waiting MERGE is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies it. |
+
 ## `pipelines.<name>`
 
 One pipeline: a source database, its tables, and the sink they replicate to. The map's key is the pipeline's name.
diff --git a/docs/src/content/docs/reference/validation-rules.md b/docs/src/content/docs/reference/validation-rules.md
index 405a194..608fba1 100644
--- a/docs/src/content/docs/reference/validation-rules.md
+++ b/docs/src/content/docs/reference/validation-rules.md
@@ -146,3 +146,4 @@ A config with any **error** is rejected whole: at startup the node refuses to st
 | <span id="v-138"></span>V-138 | error | `globals.api.advertise_url` | An absolute http/https URL with a host, without a path, query or fragment, at most 255 characters. |
 | <span id="v-139"></span>V-139 | error | `globals.console.attention` | lag_rising_over 1 min – 1 h; wal_share over 0, at most 1; wal_without_limit ≥ 64 MiB; paused_for 1 min – 7 days; failed_jobs_within 1 h – 30 days; lease_losses_within 1 min – 24 h; unheld_for 5 s – 10 min; removal_pending_for 30 s – 1 h. |
 | <span id="v-140"></span>V-140 | error | `lag_target` | 1 s – 24 h. |
+| <span id="v-141"></span>V-141 | error | `globals.sink.merge_concurrency` | A number of MERGEs is 1 – 1024. |
diff --git a/xtask/src/config.rs b/xtask/src/config.rs
index 2e49758..47061fa 100644
--- a/xtask/src/config.rs
+++ b/xtask/src/config.rs
@@ -71,6 +71,10 @@ const BLOCKS: &[(&str, &str)] = &[
         "globals.console.attention",
         "When the Overview lists something as needing attention. Each pipeline's lag target is its own `lag_target`.",
     ),
+    (
+        "globals.sink",
+        "What the sinks of every pipeline on a node share.",
+    ),
     (
         "pipelines.*",
         "One pipeline: a source database, its tables, and the sink they replicate to. The map's key is the pipeline's name.",
@@ -167,6 +171,7 @@ fn noun(expects: &str) -> String {
         "an IP address" => "IP address".into(),
         "a log filter" => "log filter".into(),
         "a logical type" => "logical type".into(),
+        "off, auto or a number of MERGEs" => "`off` | `auto` | integer".into(),
         other => other.into(),
     }
 }
````

`cargo xtask docs` writes the two reference pages; the diff above shows what it writes.

- [ ] **Step 4: Run them to see them pass**

Run: `cargo test -p data-avalanche-config && cargo xtask docs --check`
Expected: PASS. Then the gates:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche-config xtask/src/config.rs docs/src/content/docs/reference
git commit -m "feat(config): globals.sink.merge_concurrency — off, a number or auto (V-141)"
```

### Task 3: The node's MERGE gate

**Files:**
- Create: `crates/data-avalanche-sink-delta/src/gate.rs` (`MergeGate`, `MergeLimit`,
  `MergePermit`, `MERGE_WEIGHT`, `node_memory`)
- Modify: `crates/data-avalanche-sink-delta/src/sink.rs` (the gate around the MERGE, `waited`),
  `lib.rs`, `Cargo.toml`; `Cargo.toml` (`sysinfo`)
- Modify: `crates/data-avalanche-core/src/sink.rs` (`CommitCost.waited`)
- Modify: the `CommitCost` literals in tests: `crates/data-avalanche-pipeline/src/status.rs`,
  `crates/data-avalanche-cluster/src/history.rs`, `crates/data-avalanche-api/src/live.rs`,
  `tables.rs`
- Test: `crates/data-avalanche-sink-delta/tests/sink/gate.rs` (new), `tests/sink/main.rs`, the
  sink's own tests (`sink.rs`)

**Interfaces:**
- Consumes: nothing from Task 2 (the sink crate doesn't read the config; Task 4 maps it).
- Produces:
  - `data_avalanche_core::CommitCost { …, pub waited: Duration }`;
  - `pub enum MergeLimit { Off /* default */, Count(u32), Auto }`;
  - `MergeGate::new(limit: MergeLimit, memory: Option<u64>) -> MergeGate`,
    `budget(&self) -> Option<u64>`, `limit(&self) -> MergeLimit`, `set(&self, MergeLimit)`,
    `async admit(&self, table_bytes: u64) -> MergePermit<'_>`; `MergePermit::waited(&self) ->
    Duration`; `pub const MERGE_WEIGHT: u64 = 3`; `pub fn node_memory() -> Option<u64>`;
  - `DeltaSink::with_merge_gate(self, Arc<MergeGate>) -> Self`,
    `DeltaSink::merge_gate(&self) -> &Arc<MergeGate>`.

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/crates/data-avalanche-sink-delta/src/sink.rs b/crates/data-avalanche-sink-delta/src/sink.rs
index b59981b..9cfaf22 100644
--- a/crates/data-avalanche-sink-delta/src/sink.rs
+++ b/crates/data-avalanche-sink-delta/src/sink.rs
@@ -555,6 +555,8 @@ impl DeltaSink {
 
 #[cfg(test)]
 mod tests {
+    use std::time::Duration;
+
     use data_avalanche_core::position::Lsn;
 
     use super::*;
@@ -982,7 +984,8 @@ mod tests {
                 cost: CommitCost {
                     files_rewritten: 0,
                     rows_copied: 0,
-                    files: Some(1)
+                    files: Some(1),
+                    waited: Duration::ZERO,
                 }
             }
         );
@@ -1014,7 +1017,8 @@ mod tests {
             CommitCost {
                 files_rewritten: 0,
                 rows_copied: 0,
-                files: Some(1)
+                files: Some(1),
+                waited: Duration::ZERO,
             }
         );
         let update = rows(20, &[1]);
diff --git a/crates/data-avalanche-sink-delta/tests/sink/gate.rs b/crates/data-avalanche-sink-delta/tests/sink/gate.rs
new file mode 100644
index 0000000..77f6097
--- /dev/null
+++ b/crates/data-avalanche-sink-delta/tests/sink/gate.rs
@@ -0,0 +1,225 @@
+//! The node's MERGE gate (config §6.9): `off`, a number of MERGEs, or `auto`'s byte budget, in
+//! arrival order; and a sink's MERGE waits at it and says how long.
+
+use std::sync::Arc;
+use std::time::Duration;
+
+use data_avalanche_core::{CommitOutcome, Sink};
+use data_avalanche_sink_delta::{DeltaLocation, MergeGate, MergeLimit, TableDefaults, node_memory};
+use futures_util::FutureExt;
+
+use crate::common::{commit, cs, items, sink, spec, upserts};
+
+#[test]
+fn off_admits_every_merge_at_once() {
+    let gate = MergeGate::new(MergeLimit::Off, Some(2048));
+    let held: Vec<_> = (0..64)
+        .map(|_| gate.admit(u64::MAX).now_or_never().expect("admitted"))
+        .collect();
+    assert!(held.iter().all(|p| p.waited() == Duration::ZERO));
+}
+
+#[test]
+fn a_number_admits_that_many_and_the_next_when_one_ends() {
+    let gate = MergeGate::new(MergeLimit::Count(2), None);
+    let a = gate.admit(0).now_or_never().expect("the first");
+    let _b = gate.admit(0).now_or_never().expect("the second");
+    let mut c = Box::pin(gate.admit(0));
+    assert!((&mut c).now_or_never().is_none(), "a third waits");
+    drop(a);
+    assert!(c.now_or_never().is_some(), "and goes when one ends");
+}
+
+/// Half the node's memory is the budget; a MERGE weighs three times its table's bytes.
+#[test]
+fn auto_weighs_a_merge_at_three_times_its_table() {
+    let gate = MergeGate::new(MergeLimit::Auto, Some(2048));
+    assert_eq!(gate.budget(), Some(1024));
+    let _a = gate.admit(300).now_or_never().expect("900 of 1024");
+    let b = gate.admit(41).now_or_never().expect("1023 of 1024");
+    let mut c = Box::pin(gate.admit(1));
+    assert!((&mut c).now_or_never().is_none(), "1026 is over");
+    drop(b);
+    assert!(c.now_or_never().is_some());
+}
+
+/// Without the node's memory there is no budget: `auto` admits every MERGE, as `off` does.
+#[test]
+fn auto_without_the_nodes_memory_admits_every_merge() {
+    let gate = MergeGate::new(MergeLimit::Auto, None);
+    assert_eq!(gate.budget(), None);
+    let held: Vec<_> = (0..8)
+        .map(|_| gate.admit(u64::MAX).now_or_never().expect("admitted"))
+        .collect();
+    assert_eq!(held.len(), 8);
+}
+
+#[test]
+fn a_merge_over_the_whole_budget_runs_alone() {
+    let gate = MergeGate::new(MergeLimit::Auto, Some(2048));
+    let big = gate
+        .admit(10_000)
+        .now_or_never()
+        .expect("alone, on an idle node");
+    let mut small = Box::pin(gate.admit(1));
+    assert!((&mut small).now_or_never().is_none(), "nothing beside it");
+    drop(big);
+    let small = small.now_or_never().expect("after it");
+    let mut big = Box::pin(gate.admit(10_000));
+    assert!(
+        (&mut big).now_or_never().is_none(),
+        "it waits for an idle node"
+    );
+    drop(small);
+    assert!(big.now_or_never().is_some());
+}
+
+/// A small MERGE doesn't overtake a big one that waits: the big one would wait for ever.
+#[test]
+fn merges_are_admitted_in_arrival_order() {
+    let gate = MergeGate::new(MergeLimit::Auto, Some(2048));
+    let a = gate.admit(200).now_or_never().expect("600 of 1024");
+    let mut big = Box::pin(gate.admit(200));
+    assert!((&mut big).now_or_never().is_none(), "1200 is over");
+    let mut small = Box::pin(gate.admit(1));
+    assert!(
+        (&mut small).now_or_never().is_none(),
+        "603 fits, but it came later"
+    );
+    drop(a);
+    assert!(
+        (&mut small).now_or_never().is_none(),
+        "still behind the big one"
+    );
+    let _big = big.now_or_never().expect("first in line");
+    assert!(small.now_or_never().is_some(), "then the next");
+}
+
+/// A MERGE given up while it waits (its pipeline stopped) leaves the line.
+#[test]
+fn a_merge_given_up_while_waiting_leaves_the_line() {
+    let gate = MergeGate::new(MergeLimit::Count(1), None);
+    let a = gate.admit(0).now_or_never().expect("the first");
+    let mut gone = Box::pin(gate.admit(0));
+    assert!((&mut gone).now_or_never().is_none());
+    let mut next = Box::pin(gate.admit(0));
+    assert!((&mut next).now_or_never().is_none());
+    drop(gone);
+    drop(a);
+    assert!(
+        next.now_or_never().is_some(),
+        "not stuck behind the one that left"
+    );
+}
+
+/// A reload's new limit applies to the MERGEs waiting; the ones running finish.
+#[test]
+fn a_new_limit_applies_to_the_merges_waiting() {
+    let gate = MergeGate::new(MergeLimit::Count(1), None);
+    let a = gate.admit(0).now_or_never().expect("the first");
+    let mut b = Box::pin(gate.admit(0));
+    assert!((&mut b).now_or_never().is_none());
+    gate.set(MergeLimit::Count(2));
+    let b = b.now_or_never().expect("the reload let it in");
+    gate.set(MergeLimit::Count(1));
+    let mut c = Box::pin(gate.admit(0));
+    drop(a);
+    assert!(
+        (&mut c).now_or_never().is_none(),
+        "one still runs, at the new limit of one"
+    );
+    drop(b);
+    assert!(c.now_or_never().is_some());
+}
+
+#[tokio::test]
+async fn a_permit_says_how_long_its_merge_waited() {
+    let gate = Arc::new(MergeGate::new(MergeLimit::Count(1), None));
+    let a = gate.admit(0).await;
+    assert_eq!(a.waited(), Duration::ZERO, "no wait, no time");
+    let g = Arc::clone(&gate);
+    let b = tokio::spawn(async move { g.admit(0).await.waited() });
+    tokio::time::sleep(Duration::from_millis(200)).await;
+    drop(a);
+    assert!(b.await.unwrap() >= Duration::from_millis(100));
+}
+
+#[test]
+fn the_node_memory_is_read() {
+    assert!(node_memory().is_some_and(|m| m > 0));
+}
+
+fn local() -> (tempfile::TempDir, DeltaLocation) {
+    let dir = tempfile::tempdir().unwrap();
+    let location = DeltaLocation::Local {
+        root: dir.path().to_path_buf(),
+    };
+    (dir, location)
+}
+
+/// A sink's MERGE waits while another holds the node's only place, and its commit says it waited.
+#[tokio::test]
+async fn a_sink_merges_through_the_node_gate() {
+    let (_dir, location) = local();
+    let gate = Arc::new(MergeGate::new(MergeLimit::Count(1), None));
+    let s = Arc::new(sink(location, TableDefaults::default()).with_merge_gate(Arc::clone(&gate)));
+    s.ensure_table(&spec()).await.unwrap();
+    let held = gate.admit(0).await;
+    let task = tokio::spawn(async move {
+        commit(
+            s.as_ref(),
+            cs(10, vec![upserts(&[(1, Some("a"))], None)], vec![]),
+            1,
+        )
+        .await
+    });
+    tokio::time::sleep(Duration::from_millis(200)).await;
+    assert!(
+        !task.is_finished(),
+        "another pipeline's MERGE holds the place"
+    );
+    drop(held);
+    let CommitOutcome::Committed { cost, .. } = task.await.unwrap() else {
+        panic!("committed")
+    };
+    assert!(cost.waited > Duration::ZERO, "{cost:?}");
+}
+
+/// Under `auto` a sink weighs its MERGE at three times its table's bytes on storage.
+#[tokio::test]
+async fn under_auto_a_sink_weighs_its_merge_by_its_table() {
+    let (_dir, location) = local();
+    let plain = sink(location.clone(), TableDefaults::default());
+    plain.ensure_table(&spec()).await.unwrap();
+    commit(
+        &plain,
+        cs(10, vec![upserts(&[(1, Some("a"))], None)], vec![]),
+        1,
+    )
+    .await;
+    for (end, over, waits) in [(20, 0, false), (30, 1, true)] {
+        let bytes = plain.facts(&items()).await.unwrap().unwrap().bytes.unwrap();
+        let budget = 3 * bytes - over;
+        let gate = Arc::new(MergeGate::new(MergeLimit::Auto, Some(2 * budget)));
+        let s = sink(location.clone(), TableDefaults::default()).with_merge_gate(Arc::clone(&gate));
+        let held = gate.admit(0).await;
+        let task = tokio::spawn(async move {
+            commit(
+                &s,
+                cs(end, vec![upserts(&[(end as i64, Some("b"))], None)], vec![]),
+                1,
+            )
+            .await
+        });
+        tokio::time::sleep(Duration::from_millis(100)).await;
+        drop(held);
+        let CommitOutcome::Committed { cost, .. } = task.await.unwrap() else {
+            panic!("committed")
+        };
+        assert_eq!(
+            cost.waited > Duration::ZERO,
+            waits,
+            "a budget of {budget} bytes, a table of {bytes}"
+        );
+    }
+}
diff --git a/crates/data-avalanche-sink-delta/tests/sink/main.rs b/crates/data-avalanche-sink-delta/tests/sink/main.rs
index 1de4c36..f4cb50f 100644
--- a/crates/data-avalanche-sink-delta/tests/sink/main.rs
+++ b/crates/data-avalanche-sink-delta/tests/sink/main.rs
@@ -4,6 +4,7 @@
 
 mod common;
 mod conformance;
+mod gate;
 mod keys;
 mod local;
 mod scenarios;
````

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p data-avalanche-sink-delta`
Expected: FAIL to compile: `struct CommitCost has no field named waited`, and the gate's names
don't resolve.

- [ ] **Step 3: The gate, and the sink's MERGE through it**

The admission is the one algorithm the tests don't pin alone: a line of tickets, the head admitted
when it fits, a `Notify` woken by every admission, release, reload and give-up (each waiter
enables its `Notified` before it checks, so no wake-up is lost), and a drop guard that takes a
waiter that gave up out of the line.

````diff
diff --git a/Cargo.toml b/Cargo.toml
index 9ca4708..0dcd1b9 100644
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -76,6 +76,9 @@ url = "2"
 # its control interface for the test that checks both.
 tikv-jemallocator = "0.7"
 tikv-jemalloc-ctl = { version = "0.7", features = ["stats"] }
+# The node's memory for `merge_concurrency: auto` (M17d): its cgroup limit, else its RAM, as
+# delta-rs reads it.
+sysinfo = { version = "0.38", default-features = false, features = ["system"] }
 # The PostgreSQL source (roadmap §2.1): the replication transport (the pgoutput decoder is ours;
 # the S-PG probes chose it on 0.4.1, the 1.0.1 integration suite verified 0.5), and rustls for the
 # catalog connection.
diff --git a/crates/data-avalanche-api/src/live.rs b/crates/data-avalanche-api/src/live.rs
index e243b23..f7b7a0f 100644
--- a/crates/data-avalanche-api/src/live.rs
+++ b/crates/data-avalanche-api/src/live.rs
@@ -443,6 +443,7 @@ mod tests {
                 files_rewritten: 6,
                 rows_copied: 0,
                 files: Some(820),
+                ..CommitCost::default()
             },
             at: now,
             took: std::time::Duration::ZERO,
diff --git a/crates/data-avalanche-api/src/tables.rs b/crates/data-avalanche-api/src/tables.rs
index 3b85663..62513d9 100644
--- a/crates/data-avalanche-api/src/tables.rs
+++ b/crates/data-avalanche-api/src/tables.rs
@@ -1121,6 +1121,7 @@ mod tests {
                 files_rewritten: rewritten,
                 rows_copied: 0,
                 files: Some(files),
+                ..CommitCost::default()
             },
             at: Timestamp::now(),
             took: std::time::Duration::ZERO,
diff --git a/crates/data-avalanche-cluster/src/history.rs b/crates/data-avalanche-cluster/src/history.rs
index 4869439..9255410 100644
--- a/crates/data-avalanche-cluster/src/history.rs
+++ b/crates/data-avalanche-cluster/src/history.rs
@@ -485,6 +485,7 @@ mod tests {
                     files_rewritten: rows / 10,
                     rows_copied: 0,
                     files: Some(12),
+                    ..CommitCost::default()
                 },
                 at: now - SignedDuration::from_secs(secs),
                 took: Duration::from_millis(millis),
diff --git a/crates/data-avalanche-core/src/sink.rs b/crates/data-avalanche-core/src/sink.rs
index f5ecf18..a6fdfcc 100644
--- a/crates/data-avalanche-core/src/sink.rs
+++ b/crates/data-avalanche-core/src/sink.rs
@@ -4,6 +4,7 @@
 
 use std::collections::BTreeSet;
 use std::fmt;
+use std::time::Duration;
 
 use arrow_schema::SchemaRef;
 use async_trait::async_trait;
@@ -252,6 +253,8 @@ pub struct CommitCost {
     pub rows_copied: u64,
     /// The table's files after the commit; `None` when the sink doesn't count them.
     pub files: Option<u64>,
+    /// How long the commit waited for the node's MERGE limit (config §6.9); zero when it didn't.
+    pub waited: Duration,
 }
 
 /// A table as the sink holds it now, read on request for the table's page. A figure the sink
diff --git a/crates/data-avalanche-pipeline/src/status.rs b/crates/data-avalanche-pipeline/src/status.rs
index b6fc90a..30dedc7 100644
--- a/crates/data-avalanche-pipeline/src/status.rs
+++ b/crates/data-avalanche-pipeline/src/status.rs
@@ -449,6 +449,7 @@ mod tests {
                 files_rewritten: rows,
                 rows_copied: 0,
                 files: Some(10),
+                ..CommitCost::default()
             },
             at: Timestamp::from_second(secs).unwrap(),
             took: Duration::from_millis(rows * 10),
@@ -472,7 +473,8 @@ mod tests {
             Some(CommitCost {
                 files_rewritten: 3,
                 rows_copied: 0,
-                files: Some(10)
+                files: Some(10),
+                ..CommitCost::default()
             })
         );
         let at = |secs| Timestamp::from_second(secs).unwrap();
@@ -525,7 +527,8 @@ mod tests {
             Some(CommitCost {
                 files_rewritten: 3,
                 rows_copied: 0,
-                files: Some(10)
+                files: Some(10),
+                ..CommitCost::default()
             })
         );
     }
diff --git a/crates/data-avalanche-sink-delta/Cargo.toml b/crates/data-avalanche-sink-delta/Cargo.toml
index 5cd6f94..cd9cc3b 100644
--- a/crates/data-avalanche-sink-delta/Cargo.toml
+++ b/crates/data-avalanche-sink-delta/Cargo.toml
@@ -23,6 +23,7 @@ deltalake.workspace = true
 deltalake-core.workspace = true
 futures-util.workspace = true
 serde_json.workspace = true
+sysinfo.workspace = true
 tokio = { workspace = true, features = ["sync"] }
 url.workspace = true
 uuid.workspace = true
diff --git a/crates/data-avalanche-sink-delta/src/gate.rs b/crates/data-avalanche-sink-delta/src/gate.rs
new file mode 100644
index 0000000..cef4d81
--- /dev/null
+++ b/crates/data-avalanche-sink-delta/src/gate.rs
@@ -0,0 +1,192 @@
+//! [`MergeGate`]: how many Delta MERGEs a node runs at once (`globals.sink.merge_concurrency`,
+//! config §6.9), shared by every pipeline's sink on the node.
+//!
+//! A MERGE's memory follows its table's size, not its change set's: random-key churn rewrites
+//! every file (D-MS.15), and DataFusion's memory pool doesn't track the files read and written
+//! (M17d). Under `auto` the gate admits MERGEs while their tables fit half the node's memory.
+
+use std::collections::VecDeque;
+use std::sync::{Mutex, MutexGuard, PoisonError};
+use std::time::{Duration, Instant};
+
+use sysinfo::{MemoryRefreshKind, System};
+use tokio::sync::Notify;
+
+/// Under `auto`, a MERGE is counted at this many times its table's bytes on storage: measured at
+/// 2–2.6 times on loader-shaped tables of 20 k to 1 M rows (M17d).
+pub const MERGE_WEIGHT: u64 = 3;
+
+/// The limit (config §6.9's `merge_concurrency`, mapped by the runtime).
+#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
+pub enum MergeLimit {
+    /// No limit.
+    #[default]
+    Off,
+    /// At most this many at once (config V-141: 1–1024).
+    Count(u32),
+    /// As many as half the node's memory holds, each at [`MERGE_WEIGHT`] times its table; one
+    /// larger than the whole budget runs alone.
+    Auto,
+}
+
+#[derive(Debug, Default)]
+struct State {
+    limit: MergeLimit,
+    running: u32,
+    /// The weight of the MERGEs running, whatever the limit (a reload may switch to `auto`).
+    used: u64,
+    /// The MERGEs waiting, first come first.
+    line: VecDeque<u64>,
+    next: u64,
+}
+
+/// The node's MERGE gate. Admits in arrival order, so a large MERGE isn't overtaken for ever.
+#[derive(Debug)]
+pub struct MergeGate {
+    state: Mutex<State>,
+    wake: Notify,
+    /// Half the node's memory; `None` when it couldn't be read, and `auto` then admits all.
+    budget: Option<u64>,
+}
+
+impl MergeGate {
+    /// `memory`: the node's, from [`node_memory`] (a test gives its own).
+    pub fn new(limit: MergeLimit, memory: Option<u64>) -> Self {
+        Self {
+            state: Mutex::new(State {
+                limit,
+                ..State::default()
+            }),
+            wake: Notify::new(),
+            budget: memory.map(|m| m / 2),
+        }
+    }
+
+    /// `auto`'s budget in bytes: half the node's memory.
+    pub fn budget(&self) -> Option<u64> {
+        self.budget
+    }
+
+    /// The limit in force.
+    pub fn limit(&self) -> MergeLimit {
+        self.lock().limit
+    }
+
+    /// A reload's limit: applies to the MERGEs waiting and the next ones; those running finish.
+    pub fn set(&self, limit: MergeLimit) {
+        self.lock().limit = limit;
+        self.wake.notify_waiters();
+    }
+
+    /// Waits for this MERGE's turn. `table_bytes`: the table's files on storage. The MERGE runs
+    /// while the permit is held.
+    pub async fn admit(&self, table_bytes: u64) -> MergePermit<'_> {
+        let start = Instant::now();
+        let weight = table_bytes.saturating_mul(MERGE_WEIGHT);
+        let mut place = Place {
+            gate: self,
+            id: {
+                let mut s = self.lock();
+                let id = s.next;
+                s.next += 1;
+                s.line.push_back(id);
+                id
+            },
+            admitted: false,
+        };
+        let mut waited = false;
+        loop {
+            let mut wake = std::pin::pin!(self.wake.notified());
+            wake.as_mut().enable();
+            {
+                let mut s = self.lock();
+                if s.line.front() == Some(&place.id) && self.fits(&s, weight) {
+                    s.line.pop_front();
+                    s.running += 1;
+                    s.used = s.used.saturating_add(weight);
+                    place.admitted = true;
+                    drop(s);
+                    // The next in line may fit beside this one.
+                    self.wake.notify_waiters();
+                    return MergePermit {
+                        gate: self,
+                        weight,
+                        waited: if waited {
+                            start.elapsed()
+                        } else {
+                            Duration::ZERO
+                        },
+                    };
+                }
+            }
+            wake.await;
+            waited = true;
+        }
+    }
+
+    fn fits(&self, s: &State, weight: u64) -> bool {
+        match s.limit {
+            MergeLimit::Off => true,
+            MergeLimit::Count(n) => s.running < n.max(1),
+            MergeLimit::Auto => self
+                .budget
+                .is_none_or(|b| s.running == 0 || s.used.saturating_add(weight) <= b),
+        }
+    }
+
+    fn lock(&self) -> MutexGuard<'_, State> {
+        self.state.lock().unwrap_or_else(PoisonError::into_inner)
+    }
+}
+
+/// A MERGE's place in line; one given up (its future dropped) leaves the line.
+struct Place<'a> {
+    gate: &'a MergeGate,
+    id: u64,
+    admitted: bool,
+}
+
+impl Drop for Place<'_> {
+    fn drop(&mut self) {
+        if !self.admitted {
+            self.gate.lock().line.retain(|id| *id != self.id);
+            self.gate.wake.notify_waiters();
+        }
+    }
+}
+
+/// A running MERGE; dropping it lets the next in.
+#[derive(Debug)]
+pub struct MergePermit<'a> {
+    gate: &'a MergeGate,
+    weight: u64,
+    waited: Duration,
+}
+
+impl MergePermit<'_> {
+    /// How long the MERGE waited; zero when it was let in at once.
+    pub fn waited(&self) -> Duration {
+        self.waited
+    }
+}
+
+impl Drop for MergePermit<'_> {
+    fn drop(&mut self) {
+        let mut s = self.gate.lock();
+        s.running -= 1;
+        s.used = s.used.saturating_sub(self.weight);
+        drop(s);
+        self.gate.wake.notify_waiters();
+    }
+}
+
+/// The node's memory: its cgroup limit when one is set, else its RAM; `None` when neither can be
+/// read. Read as delta-rs reads it for its upload budget (deltalake-core 1.1 `writer.rs`).
+pub fn node_memory() -> Option<u64> {
+    let mut system = System::new();
+    system.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());
+    let memory = system
+        .cgroup_limits()
+        .map_or_else(|| system.total_memory(), |l| l.total_memory);
+    (memory > 0).then_some(memory)
+}
diff --git a/crates/data-avalanche-sink-delta/src/lib.rs b/crates/data-avalanche-sink-delta/src/lib.rs
index 5898565..d518f91 100644
--- a/crates/data-avalanche-sink-delta/src/lib.rs
+++ b/crates/data-avalanche-sink-delta/src/lib.rs
@@ -6,12 +6,14 @@
 //! - Hop 3b (Hop 2 Arrow ↔ Delta types and values) is internal; a column's logical type is
 //!   kept in its field metadata under [`TYPE_KEY`], and dates and timestamps are clamped to
 //!   Delta's range ([`DELTA_MIN_DATE`] … [`DELTA_MAX_MICROS`]).
+//! - A node's MERGEs at once are limited by one [`MergeGate`] its sinks share (config §6.9).
 //! - Tables are path-based (no catalog in v1), under the location config §10 names.
 
 mod config;
 mod convert;
 mod error;
 mod evolve;
+mod gate;
 mod marker;
 mod sink;
 mod table;
@@ -22,6 +24,7 @@ mod write;
 
 pub use config::{DeltaLocation, DeltaSinkConfig, NtzAs, TableDefaults};
 pub use convert::{DELTA_MAX_DATE, DELTA_MAX_MICROS, DELTA_MIN_DATE, DELTA_MIN_MICROS};
+pub use gate::{MERGE_WEIGHT, MergeGate, MergeLimit, MergePermit, node_memory};
 pub use marker::{EPOCH_KEY, PIPELINE_KEY, POSITION_KEY, app_id};
 pub use sink::{COMMIT_ATTEMPTS, DeltaSink, DeltaStats};
 pub use table::IDENTIFIER_KEY;
diff --git a/crates/data-avalanche-sink-delta/src/sink.rs b/crates/data-avalanche-sink-delta/src/sink.rs
index 9cfaf22..019766c 100644
--- a/crates/data-avalanche-sink-delta/src/sink.rs
+++ b/crates/data-avalanche-sink-delta/src/sink.rs
@@ -2,6 +2,7 @@
 
 use std::collections::HashMap;
 use std::sync::{Arc, Mutex, Once};
+use std::time::Duration;
 
 use arrow_array::RecordBatch;
 use async_trait::async_trait;
@@ -20,6 +21,7 @@ use crate::DeltaSinkConfig;
 use crate::config::utf8_vars;
 use crate::error::{permanent, sink_error};
 use crate::evolve::evolve;
+use crate::gate::{MergeGate, MergeLimit};
 use crate::marker::{app_id, commit_metadata};
 use crate::table::TableHandle;
 use crate::write::{check_columns, check_keys, marker_only, merge, truncate};
@@ -68,6 +70,9 @@ pub struct DeltaSink {
     options: HashMap<String, String>,
     tables: Mutex<HashMap<TableRef, Slot>>,
     stats: Mutex<DeltaStats>,
+    /// The node's MERGE gate, shared with the other pipelines' sinks; its own, unlimited, until
+    /// [`Self::with_merge_gate`].
+    gate: Arc<MergeGate>,
 }
 
 enum Step {
@@ -124,9 +129,21 @@ impl DeltaSink {
             config,
             tables: Mutex::default(),
             stats: Mutex::default(),
+            gate: Arc::new(MergeGate::new(MergeLimit::Off, None)),
         }
     }
 
+    /// MERGEs through the node's gate (config §6.9).
+    pub fn with_merge_gate(mut self, gate: Arc<MergeGate>) -> Self {
+        self.gate = gate;
+        self
+    }
+
+    /// The gate the sink MERGEs through.
+    pub fn merge_gate(&self) -> &Arc<MergeGate> {
+        &self.gate
+    }
+
     pub fn stats(&self) -> DeltaStats {
         *self.stats.lock().expect("no panic while holding the stats")
     }
@@ -200,13 +217,15 @@ impl DeltaSink {
     }
 
     /// One try at a commit, from the fence to the marker. `refresh` re-reads the table first;
-    /// only a test leaves it stale, to lose a race on purpose.
+    /// only a test leaves it stale, to lose a race on purpose. `waited` adds up the call's waits
+    /// for the node's MERGE gate, over its tries.
     async fn attempt(
         &self,
         h: &mut TableHandle,
         cs: &TableChangeSet,
         marker: &CommitMarker,
         refresh: bool,
+        waited: &mut Duration,
     ) -> Result<Step, SinkError> {
         if refresh && !h.refresh().await? {
             return Err(SinkError::NoTable {
@@ -286,7 +305,18 @@ impl DeltaSink {
         let before = table.version();
         if cs.upsert_rows() + cs.delete_rows() > 0 {
             let props = self.props(marker.owner_epoch, txn_version, Some(&position));
-            match merge(table, cs, &types, props, self.config.merge_memory_limit).await {
+            let bytes = table
+                .snapshot()
+                .map_err(sink_error)?
+                .log_data()
+                .iter()
+                .map(|f| u64::try_from(f.size()).unwrap_or(0))
+                .sum();
+            let permit = self.gate.admit(bytes).await;
+            *waited += permit.waited();
+            let merged = merge(table, cs, &types, props, self.config.merge_memory_limit).await;
+            drop(permit);
+            match merged {
                 Ok((t, metrics)) => {
                     rewritten += metrics.num_target_files_removed as u64;
                     copied += metrics.num_target_rows_copied as u64;
@@ -318,6 +348,7 @@ impl DeltaSink {
                 files_rewritten: rewritten,
                 rows_copied: copied,
                 files,
+                waited: *waited,
             },
         }))
     }
@@ -529,11 +560,12 @@ impl DeltaSink {
     ) -> Result<CommitOutcome, SinkError> {
         self.with_table(&cs.table, async |h| {
             let mut lost = String::new();
+            let mut waited = Duration::ZERO;
             for attempt in 0..COMMIT_ATTEMPTS {
                 if attempt > 0 {
                     self.count(|s| s.retries += 1);
                 }
-                match self.attempt(h, cs, marker, refresh).await? {
+                match self.attempt(h, cs, marker, refresh, &mut waited).await? {
                     Step::Done(outcome) => {
                         self.count(|s| match outcome {
                             CommitOutcome::Committed { .. } => s.commits += 1,
@@ -582,7 +614,9 @@ mod tests {
     async fn stale_attempt(s: &DeltaSink, cs: &TableChangeSet, epoch: u64) -> Step {
         let mut guard = s.lock(&cs.table).await.unwrap();
         let h = guard.as_mut().unwrap();
-        s.attempt(h, cs, &marker(epoch, cs), false).await.unwrap()
+        s.attempt(h, cs, &marker(epoch, cs), false, &mut Duration::default())
+            .await
+            .unwrap()
     }
 
     /// DA-SRC-32: the sink lists every table under its root, escaped names too, and not the
````

- [ ] **Step 4: Run them to see them pass**

Run: `cargo test -p data-avalanche-sink-delta`
Expected: PASS (the gate's 12 tests among them). Then the sink's store scenarios against the
emulators, `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche-sink-delta`,
and the gates:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock crates/data-avalanche-core crates/data-avalanche-sink-delta crates/data-avalanche-pipeline/src/status.rs crates/data-avalanche-cluster/src/history.rs crates/data-avalanche-api/src/live.rs crates/data-avalanche-api/src/tables.rs
git commit -m "feat(sink-delta): the node's MERGE gate, its wait in the commit's cost (DA-SINK-14)"
```

### Task 4: Every sink on the node's gate; the wait counted

**Files:**
- Modify: `crates/data-avalanche/src/wiring.rs` (`Factory`'s gate, `delta_sink`, `reload`),
  `run.rs` (the reload callback)
- Modify: `crates/data-avalanche-telemetry/src/lib.rs` (`Written.merge_wait`, the counter),
  `crates/data-avalanche-cluster/src/controller.rs` (the observer)
- Modify: `deploy/grafana/data-avalanche-pipeline.json` and its copy
  `deploy/helm/data-avalanche/files/dashboards/data-avalanche-pipeline.json` (the panel "MERGE
  wait"); `docs/src/content/docs/deployment/observability.md`
- Test: `crates/data-avalanche-telemetry/tests/metrics.rs`, `catalogue.rs`;
  `crates/data-avalanche/src/wiring.rs`' tests; `crates/data-avalanche/tests/e2e/observability.rs`

**Interfaces:**
- Consumes: Task 2's `Globals.sink.merge_concurrency`; Task 3's `MergeGate`, `MergeLimit`,
  `node_memory`, `DeltaSink::with_merge_gate`, `merge_gate`, `CommitCost.waited`.
- Produces: `Factory::gate(&self) -> Arc<MergeGate>`, `Factory::reload(&self, &Globals)`,
  `Factory::delta_sink(&self, &Pipeline) -> Result<DeltaSink, String>`;
  `data_avalanche_telemetry::Written { …, pub merge_wait: Duration }`; the series
  `data_avalanche_sink_merge_wait_seconds_total` (a float counter, the pipeline's labels, `table`
  with `per_table`).

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/crates/data-avalanche-telemetry/tests/catalogue.rs b/crates/data-avalanche-telemetry/tests/catalogue.rs
index 9bdd68c..b9eee9d 100644
--- a/crates/data-avalanche-telemetry/tests/catalogue.rs
+++ b/crates/data-avalanche-telemetry/tests/catalogue.rs
@@ -47,6 +47,7 @@ const CATALOGUE: &[(&str, Option<&[&str]>)] = &[
     ),
     ("data_avalanche_sink_merge_files_rewritten_total", Some(&[])),
     ("data_avalanche_sink_merge_rows_copied_total", Some(&[])),
+    ("data_avalanche_sink_merge_wait_seconds_total", Some(&[])),
     ("data_avalanche_sink_soft_dropped_columns", Some(&[])),
     // Clustering
     ("data_avalanche_lease_state", Some(&["state"])),
@@ -86,6 +87,7 @@ const PER_TABLE: &[(&str, &[&str])] = &[
         &["table"],
     ),
     ("data_avalanche_sink_merge_rows_copied_total", &["table"]),
+    ("data_avalanche_sink_merge_wait_seconds_total", &["table"]),
 ];
 
 fn labels() -> PipelineLabels {
@@ -143,6 +145,7 @@ fn everything(per_table: bool) -> Metrics {
             rows: 1,
             files_rewritten: 1,
             rows_copied: 1,
+            merge_wait: Duration::from_millis(1),
         },
         Duration::from_millis(1),
     );
diff --git a/crates/data-avalanche-telemetry/tests/metrics.rs b/crates/data-avalanche-telemetry/tests/metrics.rs
index 7b67719..9a5781e 100644
--- a/crates/data-avalanche-telemetry/tests/metrics.rs
+++ b/crates/data-avalanche-telemetry/tests/metrics.rs
@@ -184,7 +184,7 @@ fn a_pipeline_the_node_no_longer_owns_loses_its_series_but_its_renew_failures()
     p.soft_dropped_columns(1);
     p.snapshot_state(&[("public.a".to_owned(), SnapshotState::Running)]);
     p.flushed(1, Duration::from_millis(1));
-    p.committed("public.a", written(1, 1, 1), Duration::from_millis(1));
+    p.committed("public.a", written(1, 1, 1, 1), Duration::from_millis(1));
     p.commit_failed();
     p.chunk_read(Duration::from_millis(1));
     m.owned_by(1);
@@ -286,11 +286,12 @@ fn the_thresholds_sit_beside_what_they_bound() {
     assert!(!m.encode().contains("data_avalanche_lag_target_seconds{"));
 }
 
-fn written(rows: u64, files_rewritten: u64, rows_copied: u64) -> Written {
+fn written(rows: u64, files_rewritten: u64, rows_copied: u64, wait_ms: u64) -> Written {
     Written {
         rows,
         files_rewritten,
         rows_copied,
+        merge_wait: Duration::from_millis(wait_ms),
     }
 }
 
@@ -303,8 +304,16 @@ fn flushes_and_commits_are_timed_and_counted() {
     let p = m.pipeline(labels(), false);
     p.flushed(40, Duration::from_millis(30));
     p.flushed(2, Duration::from_millis(10));
-    p.committed("public.a", written(25, 3, 100), Duration::from_millis(20));
-    p.committed("public.b", written(15, 1, 7), Duration::from_millis(20));
+    p.committed(
+        "public.a",
+        written(25, 3, 100, 1500),
+        Duration::from_millis(20),
+    );
+    p.committed(
+        "public.b",
+        written(15, 1, 7, 500),
+        Duration::from_millis(20),
+    );
     p.commit_failed();
     p.chunk_read(Duration::from_millis(8));
     let text = m.encode();
@@ -316,6 +325,7 @@ fn flushes_and_commits_are_timed_and_counted() {
         format!("data_avalanche_rows_written_total{{{L}}} 40"),
         format!("data_avalanche_sink_merge_files_rewritten_total{{{L}}} 4"),
         format!("data_avalanche_sink_merge_rows_copied_total{{{L}}} 107"),
+        format!("data_avalanche_sink_merge_wait_seconds_total{{{L}}} 2.0"),
         format!("data_avalanche_sink_commit_duration_seconds_count{{{L},{s}}} 2"),
         format!("data_avalanche_sink_commit_failures_total{{{L},{s}}} 1"),
         format!("data_avalanche_snapshot_chunk_duration_seconds_count{{{L}}} 1"),
@@ -524,16 +534,32 @@ fn the_event_counters_count() {
     );
 }
 
-/// With `per_table`, the rows written and the MERGE cost are counted per table, and their sum is
+/// With `per_table`, the rows written, the MERGE cost and its wait are counted per table, and their sum is
 /// the pipeline's; the node losing the pipeline drops every table's series.
 #[test]
 fn per_table_counts_each_tables_writes_and_their_cost() {
     let m = Metrics::new();
     let p = m.pipeline(labels(), true);
-    p.committed("public.a", written(25, 3, 100), Duration::from_millis(20));
-    p.committed("public.b", written(15, 1, 7), Duration::from_millis(20));
-    p.committed("public.a", written(5, 2, 0), Duration::from_millis(20));
+    p.committed(
+        "public.a",
+        written(25, 3, 100, 250),
+        Duration::from_millis(20),
+    );
+    p.committed(
+        "public.b",
+        written(15, 1, 7, 500),
+        Duration::from_millis(20),
+    );
+    p.committed("public.a", written(5, 2, 0, 0), Duration::from_millis(20));
     let text = m.encode();
+    let name = "data_avalanche_sink_merge_wait_seconds_total";
+    assert_eq!(
+        samples(&text, name),
+        [
+            format!(r#"{name}{{{L},table="public.a"}} 0.25"#),
+            format!(r#"{name}{{{L},table="public.b"}} 0.5"#),
+        ]
+    );
     for (name, a, b) in [
         ("data_avalanche_rows_written_total", 30, 15),
         ("data_avalanche_sink_merge_files_rewritten_total", 5, 1),
diff --git a/crates/data-avalanche/src/wiring.rs b/crates/data-avalanche/src/wiring.rs
index 3399af8..1ebd94c 100644
--- a/crates/data-avalanche/src/wiring.rs
+++ b/crates/data-avalanche/src/wiring.rs
@@ -101,6 +101,9 @@ mod tests {
 
     use data_avalanche_storage::Backend;
 
+    use data_avalanche_config::MergeConcurrency;
+    use data_avalanche_sink_delta::{MergeLimit, node_memory};
+
     use super::*;
     use crate::run::tests::config;
 
@@ -161,6 +164,39 @@ pipelines:
             .expect("the PostgreSQL parts");
     }
 
+    /// Every Delta sink the factory builds MERGEs through the node's one gate, at the limit
+    /// `globals.sink.merge_concurrency` sets (config §6.9); `auto`'s budget is half the node's
+    /// memory.
+    #[test]
+    fn the_sinks_of_a_node_share_its_merge_gate() {
+        let mut c = config();
+        c.globals.sink.merge_concurrency = MergeConcurrency::Count(2);
+        let factory = Factory::new(&c.globals).unwrap();
+        assert_eq!(factory.gate().limit(), MergeLimit::Count(2));
+        let p = &c.pipelines["orders"];
+        let (a, b) = (
+            factory.delta_sink(p).unwrap(),
+            factory.delta_sink(p).unwrap(),
+        );
+        assert!(Arc::ptr_eq(a.merge_gate(), &factory.gate()));
+        assert!(Arc::ptr_eq(b.merge_gate(), &factory.gate()));
+        c.globals.sink.merge_concurrency = MergeConcurrency::Auto;
+        let auto = Factory::new(&c.globals).unwrap().gate();
+        assert_eq!(auto.limit(), MergeLimit::Auto);
+        assert_eq!(auto.budget(), node_memory().map(|m| m / 2));
+    }
+
+    /// A reload's `merge_concurrency` reaches the gate the running sinks share.
+    #[test]
+    fn a_reload_sets_the_merge_limit() {
+        let mut c = config();
+        let factory = Factory::new(&c.globals).unwrap();
+        assert_eq!(factory.gate().limit(), MergeLimit::Off, "the default");
+        c.globals.sink.merge_concurrency = MergeConcurrency::Count(1);
+        factory.reload(&c.globals);
+        assert_eq!(factory.gate().limit(), MergeLimit::Count(1));
+    }
+
     #[test]
     fn an_iceberg_pipeline_gets_no_parts() {
         let c = config();
diff --git a/crates/data-avalanche/tests/e2e/observability.rs b/crates/data-avalanche/tests/e2e/observability.rs
index 4ea77c3..f72c692 100644
--- a/crates/data-avalanche/tests/e2e/observability.rs
+++ b/crates/data-avalanche/tests/e2e/observability.rs
@@ -60,6 +60,7 @@ const LIVE: &[(&str, &str)] = &[
     ),
     ("data_avalanche_sink_merge_files_rewritten_total", ""),
     ("data_avalanche_sink_merge_rows_copied_total", ""),
+    ("data_avalanche_sink_merge_wait_seconds_total", ""),
     ("data_avalanche_sink_soft_dropped_columns", ""),
     ("data_avalanche_lease_state", r#",state="held""#),
     ("data_avalanche_lease_renew_latency_seconds_count", ""),
````

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p data-avalanche-telemetry -p data-avalanche`
Expected: FAIL to compile: `struct Written has no field named merge_wait`; `no method named gate`
(`delta_sink`, `reload`) on `Factory`.

- [ ] **Step 3: The factory's gate, the reload, the counter, the panel**

````diff
diff --git a/crates/data-avalanche-cluster/src/controller.rs b/crates/data-avalanche-cluster/src/controller.rs
index 3bac3e4..49c7afa 100644
--- a/crates/data-avalanche-cluster/src/controller.rs
+++ b/crates/data-avalanche-cluster/src/controller.rs
@@ -461,6 +461,7 @@ impl Observer for Observed {
             rows,
             files_rewritten: cost.files_rewritten,
             rows_copied: cost.rows_copied,
+            merge_wait: cost.waited,
         };
         self.metrics.committed(&table.to_string(), written, took);
     }
diff --git a/crates/data-avalanche-telemetry/src/lib.rs b/crates/data-avalanche-telemetry/src/lib.rs
index 2a5fced..7e994b4 100644
--- a/crates/data-avalanche-telemetry/src/lib.rs
+++ b/crates/data-avalanche-telemetry/src/lib.rs
@@ -3,7 +3,8 @@
 //!
 //! Every pipeline series carries `{pipeline, source_host, source_db}`; a `table` label is added
 //! only with `sink.metrics.per_table`, and only to `snapshot_rows_done`, `snapshot_state`,
-//! `rows_written` and the MERGE cost (`sink_merge_files_rewritten`, `sink_merge_rows_copied`).
+//! `rows_written` and the MERGE cost (`sink_merge_files_rewritten`, `sink_merge_rows_copied`,
+//! `sink_merge_wait_seconds`).
 //! The sink's commit series add `sink_type`. Counter families get the OpenMetrics `_total` suffix
 //! on their samples (`data_avalanche_source_reconnects_total`).
 
@@ -253,6 +254,8 @@ pub struct Written {
     pub files_rewritten: u64,
     /// Rows the commit rewrote unchanged because they share a file with a changed row.
     pub rows_copied: u64,
+    /// How long its MERGE waited for the node's `merge_concurrency` (config §6.9).
+    pub merge_wait: Duration,
 }
 
 #[derive(Debug)]
@@ -285,6 +288,7 @@ struct Families {
     reconcile_log_keys: Family<Labels, Gauge>,
     sink_merge_files_rewritten: Family<Labels, Counter>,
     sink_merge_rows_copied: Family<Labels, Counter>,
+    sink_merge_wait_seconds: Family<Labels, Counter<f64, AtomicU64>>,
     replication_lag: Family<Labels, Seconds>,
     lag_target: Family<Labels, Seconds>,
     wal_lag_threshold: Family<Labels, Gauge>,
@@ -365,6 +369,7 @@ impl Metrics {
             reconcile_log_keys: Family::default(),
             sink_merge_files_rewritten: Family::default(),
             sink_merge_rows_copied: Family::default(),
+            sink_merge_wait_seconds: Family::default(),
             replication_lag: Family::default(),
             lag_target: Family::default(),
             wal_lag_threshold: Family::default(),
@@ -507,6 +512,11 @@ impl Metrics {
             "Rows a MERGE rewrote unchanged because they share a file with a changed row",
             f.sink_merge_rows_copied.clone(),
         );
+        r.register(
+            "sink_merge_wait_seconds",
+            "Time MERGEs waited for the node's merge_concurrency limit",
+            f.sink_merge_wait_seconds.clone(),
+        );
         r.register(
             "replication_lag_seconds",
             "Age of the oldest change read and not yet in the sink; 0 when none waits",
@@ -1037,6 +1047,9 @@ impl PipelineMetrics {
         f.sink_merge_rows_copied
             .get_or_create(&counted)
             .inc_by(written.rows_copied);
+        f.sink_merge_wait_seconds
+            .get_or_create(&counted)
+            .inc_by(written.merge_wait.as_secs_f64());
         f.sink_commit_duration
             .get_or_create(&labels.sink())
             .observe(took.as_secs_f64());
@@ -1138,6 +1151,7 @@ impl PipelineMetrics {
         ] {
             family.remove(&base);
         }
+        f.sink_merge_wait_seconds.remove(&base);
         f.sink_commit_failures.remove(&self.labels().sink());
         for op in RowOp::ALL {
             f.rows_read
@@ -1161,6 +1175,7 @@ impl PipelineMetrics {
             ] {
                 family.remove(&labels);
             }
+            f.sink_merge_wait_seconds.remove(&labels);
         }
         for table in std::mem::take(&mut seen.tables) {
             f.snapshot_rows_done
diff --git a/crates/data-avalanche/src/run.rs b/crates/data-avalanche/src/run.rs
index c28feb0..e51fb6d 100644
--- a/crates/data-avalanche/src/run.rs
+++ b/crates/data-avalanche/src/run.rs
@@ -199,6 +199,7 @@ pub async fn run(args: RunArgs) -> Result<(), Fatal> {
     let docs = Arc::clone(&buckets);
     let docs: Arc<DocsFn> = Arc::new(move |p| docs.pipeline_docs(p).map_err(|e| e.to_string()));
     let fingerprints = FingerprintKey::from_bytes(joined.fingerprint_key);
+    let factory = Arc::new(Factory::new(&config.globals).map_err(Fatal::Config)?);
     let deps = ControllerDeps {
         leases: Leases::new(joined.globals.clone()),
         removals: Removals::new(joined.globals.clone()),
@@ -209,7 +210,7 @@ pub async fn run(args: RunArgs) -> Result<(), Fatal> {
             Arc::clone(&docs),
         ),
         holder,
-        factory: Arc::new(Factory::new(&config.globals).map_err(Fatal::Config)?),
+        factory: Arc::clone(&factory) as _,
         metrics: metrics.clone(),
         settings: settings(&config),
         recorder: recorder.clone(),
@@ -309,6 +310,7 @@ pub async fn run(args: RunArgs) -> Result<(), Fatal> {
                 log.apply(&g.log);
                 log.trace(&g.tracing);
                 reloaded_auth.set(&g.api, &g.console);
+                factory.reload(g);
                 retention.send_replace(g.console.events.retention);
                 history_retention.send_replace(g.console.history.retention);
             }),
diff --git a/crates/data-avalanche/src/wiring.rs b/crates/data-avalanche/src/wiring.rs
index 1ebd94c..58e13a4 100644
--- a/crates/data-avalanche/src/wiring.rs
+++ b/crates/data-avalanche/src/wiring.rs
@@ -3,10 +3,15 @@
 use std::sync::Arc;
 
 use data_avalanche_cluster::{Parts, WorkerFactory};
-use data_avalanche_config::{Globals, Pipeline, SinkType, SourceType, TimestampNtzAs};
+use data_avalanche_config::{
+    Globals, MergeConcurrency, Pipeline, SinkType, SourceType, TimestampNtzAs,
+};
 use data_avalanche_core::SourceConnector;
 use data_avalanche_pipeline::{Hooks, NoHooks};
-use data_avalanche_sink_delta::{DeltaLocation, DeltaSink, DeltaSinkConfig, NtzAs, TableDefaults};
+use data_avalanche_sink_delta::{
+    DeltaLocation, DeltaSink, DeltaSinkConfig, MergeGate, MergeLimit, NtzAs, TableDefaults,
+    node_memory,
+};
 use data_avalanche_source_mysql::MySqlConnector;
 use data_avalanche_source_pg::PgConnector;
 
@@ -44,23 +49,65 @@ pub fn delta_config(globals: &Globals, p: &Pipeline) -> Result<DeltaSinkConfig,
     })
 }
 
+/// `globals.sink.merge_concurrency` (config §6.9) as the Delta sink's gate takes it.
+fn merge_limit(c: MergeConcurrency) -> MergeLimit {
+    match c {
+        MergeConcurrency::Off => MergeLimit::Off,
+        MergeConcurrency::Count(n) => MergeLimit::Count(n),
+        MergeConcurrency::Auto => MergeLimit::Auto,
+    }
+}
+
 /// Builds the pipeline's source (`source.type`: PostgreSQL, or MySQL / MariaDB) and the Delta
-/// sink.
+/// sink. Every sink MERGEs through the node's one gate.
 #[derive(Debug)]
 pub struct Factory {
     globals: Globals,
     hooks: Arc<dyn Hooks>,
+    gate: Arc<MergeGate>,
 }
 
 impl Factory {
     /// # Errors
     /// With the `e2e-hooks` feature: a `DATA_AVALANCHE_E2E_CRASH` that names no crash point.
     pub fn new(globals: &Globals) -> Result<Self, String> {
+        let limit = merge_limit(globals.sink.merge_concurrency);
+        let gate = MergeGate::new(limit, node_memory());
+        if limit == MergeLimit::Auto {
+            match gate.budget() {
+                Some(b) => tracing::info!(
+                    budget_bytes = b,
+                    "MERGEs admitted within half the node's memory"
+                ),
+                None => tracing::warn!(
+                    "merge_concurrency: auto, but the node's memory can't be read: MERGEs run unlimited"
+                ),
+            }
+        }
         Ok(Self {
             globals: globals.clone(),
             hooks: hooks()?,
+            gate: Arc::new(gate),
         })
     }
+
+    /// The node's MERGE gate.
+    pub fn gate(&self) -> Arc<MergeGate> {
+        Arc::clone(&self.gate)
+    }
+
+    /// A reload's globals: the MERGE limit applies to the MERGEs waiting and the next ones.
+    pub fn reload(&self, globals: &Globals) {
+        self.gate.set(merge_limit(globals.sink.merge_concurrency));
+    }
+
+    /// The Delta sink of `p`, on the node's gate.
+    ///
+    /// # Errors
+    /// The pipeline's sink isn't Delta.
+    pub fn delta_sink(&self, p: &Pipeline) -> Result<DeltaSink, String> {
+        Ok(DeltaSink::new(delta_config(&self.globals, p)?).with_merge_gate(self.gate()))
+    }
 }
 
 #[cfg(feature = "e2e-hooks")]
@@ -86,7 +133,7 @@ impl WorkerFactory for Factory {
             SourceType::Postgres => Arc::new(PgConnector::new(p).map_err(|e| e.to_string())?),
             SourceType::Mysql => Arc::new(MySqlConnector::new(p).map_err(|e| e.to_string())?),
         };
-        let sink = DeltaSink::new(delta_config(&self.globals, p)?);
+        let sink = self.delta_sink(p)?;
         Ok(Parts {
             source,
             sink: Arc::new(sink),
diff --git a/deploy/grafana/data-avalanche-pipeline.json b/deploy/grafana/data-avalanche-pipeline.json
index 62962e9..f48103b 100644
--- a/deploy/grafana/data-avalanche-pipeline.json
+++ b/deploy/grafana/data-avalanche-pipeline.json
@@ -806,7 +806,7 @@
     },
     {
       "id": 23,
-      "gridPos": {"h": 8, "w": 24, "x": 0, "y": 40},
+      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 40},
       "type": "timeseries",
       "title": "Rows copied per row written",
       "description": "What a MERGE rewrites unchanged for each row it writes, by table with sink.metrics.per_table.",
@@ -836,6 +836,38 @@
         }
       ]
     },
+    {
+      "id": 34,
+      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 40},
+      "type": "timeseries",
+      "title": "MERGE wait",
+      "description": "The share of time the MERGEs waited for the node's globals.sink.merge_concurrency, by table with sink.metrics.per_table: 1 is a MERGE waiting all the time.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "percentunit",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0
+        },
+        "overrides": []
+      },
+      "options": {
+        "legend": {
+          "displayMode": "list",
+          "placement": "bottom",
+          "showLegend": true
+        },
+        "tooltip": {"mode": "multi", "sort": "desc"}
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "label_replace(sum by (table) (rate(data_avalanche_sink_merge_wait_seconds_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])), \"table\", \"all tables\", \"table\", \"\")",
+          "legendFormat": "{{table}}",
+          "refId": "A"
+        }
+      ]
+    },
     {
       "id": 24,
       "gridPos": {"h": 1, "w": 24, "x": 0, "y": 48},
diff --git a/deploy/helm/data-avalanche/files/dashboards/data-avalanche-pipeline.json b/deploy/helm/data-avalanche/files/dashboards/data-avalanche-pipeline.json
index 62962e9..f48103b 100644
--- a/deploy/helm/data-avalanche/files/dashboards/data-avalanche-pipeline.json
+++ b/deploy/helm/data-avalanche/files/dashboards/data-avalanche-pipeline.json
@@ -806,7 +806,7 @@
     },
     {
       "id": 23,
-      "gridPos": {"h": 8, "w": 24, "x": 0, "y": 40},
+      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 40},
       "type": "timeseries",
       "title": "Rows copied per row written",
       "description": "What a MERGE rewrites unchanged for each row it writes, by table with sink.metrics.per_table.",
@@ -836,6 +836,38 @@
         }
       ]
     },
+    {
+      "id": 34,
+      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 40},
+      "type": "timeseries",
+      "title": "MERGE wait",
+      "description": "The share of time the MERGEs waited for the node's globals.sink.merge_concurrency, by table with sink.metrics.per_table: 1 is a MERGE waiting all the time.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "percentunit",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0
+        },
+        "overrides": []
+      },
+      "options": {
+        "legend": {
+          "displayMode": "list",
+          "placement": "bottom",
+          "showLegend": true
+        },
+        "tooltip": {"mode": "multi", "sort": "desc"}
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "label_replace(sum by (table) (rate(data_avalanche_sink_merge_wait_seconds_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])), \"table\", \"all tables\", \"table\", \"\")",
+          "legendFormat": "{{table}}",
+          "refId": "A"
+        }
+      ]
+    },
     {
       "id": 24,
       "gridPos": {"h": 1, "w": 24, "x": 0, "y": 48},
diff --git a/docs/src/content/docs/deployment/observability.md b/docs/src/content/docs/deployment/observability.md
index 980e3f9..6059124 100644
--- a/docs/src/content/docs/deployment/observability.md
+++ b/docs/src/content/docs/deployment/observability.md
@@ -14,14 +14,15 @@ exposes the pipelines it owns. Every pipeline series has the labels `pipeline`,
 `data_avalanche_config_generation`) and its event counters have none. `sink.metrics.per_table: true` adds a `table` label
 to the snapshot gauges, the rows written and the MERGE cost
 (`data_avalanche_rows_written_total`, `data_avalanche_sink_merge_files_rewritten_total`,
-`data_avalanche_sink_merge_rows_copied_total`: their sum over `table` is the pipeline's).
+`data_avalanche_sink_merge_rows_copied_total`, `data_avalanche_sink_merge_wait_seconds_total`:
+their sum over `table` is the pipeline's).
 
 | Family | Metrics |
 |---|---|
 | Replication | `data_avalanche_replication_lag_seconds`, `data_avalanche_rows_read_total{op}`, `data_avalanche_rows_written_total`, `data_avalanche_flush_duration_seconds`, `data_avalanche_flush_rows`, `data_avalanche_transaction_buffer_bytes` |
 | Source | `data_avalanche_wal_lag_bytes` (PostgreSQL), `data_avalanche_binlog_lag_seconds` and `data_avalanche_binlog_expire_seconds` (MySQL, MariaDB: the server's `binlog_expire_logs_seconds`, absent when it never expires its binlogs), `data_avalanche_source_reconnects_total` |
 | Snapshots | `data_avalanche_snapshot_rows_done`, `data_avalanche_snapshot_state`, `data_avalanche_snapshot_chunk_duration_seconds`, `data_avalanche_snapshot_jobs_total{outcome}` (the jobs that ended: `completed`, `failed`, `cancelled`; counted by the node that runs the pipeline, from zero on a new owner), `data_avalanche_reconcile_log_entries`, `data_avalanche_reconcile_log_keys` |
-| Sink | `data_avalanche_sink_commit_duration_seconds{sink_type}`, `data_avalanche_sink_commit_failures_total`, `data_avalanche_sink_merge_files_rewritten_total`, `data_avalanche_sink_merge_rows_copied_total`, `data_avalanche_sink_soft_dropped_columns` |
+| Sink | `data_avalanche_sink_commit_duration_seconds{sink_type}`, `data_avalanche_sink_commit_failures_total`, `data_avalanche_sink_merge_files_rewritten_total`, `data_avalanche_sink_merge_rows_copied_total`, `data_avalanche_sink_merge_wait_seconds_total` (the time MERGEs waited for the node's [`merge_concurrency`](/data-avalanche/configuration/sink/#a-nodes-merges)), `data_avalanche_sink_soft_dropped_columns` |
 | Cluster | `data_avalanche_lease_state`, `data_avalanche_lease_renew_failures_total`, `data_avalanche_lease_renew_latency_seconds`, `data_avalanche_cluster_members`, `data_avalanche_owned_pipelines`, `data_avalanche_config_generation`, `data_avalanche_ring_generation` |
 | Status | `data_avalanche_pipeline_status` (running, paused, stopped, error), `data_avalanche_halted_tables` |
 | Events | `data_avalanche_events_written_total`, `data_avalanche_events_dropped_total`: the node's writes to the cluster's [timeline](/data-avalanche/deployment/events/) |
````

- [ ] **Step 4: Run them to see them pass**

Run: `cargo test -p data-avalanche-telemetry -p data-avalanche`
Expected: PASS (the dashboards' test finds the panel, the packaging test the chart's copy). Then
the gates, and the E2E suite on PostgreSQL and on MySQL (its `LIVE` list now names the wait):

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1
```

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche crates/data-avalanche-telemetry crates/data-avalanche-cluster/src/controller.rs deploy/grafana deploy/helm/data-avalanche/files/dashboards docs/src/content/docs/deployment/observability.md
git commit -m "feat(data-avalanche,telemetry): every sink on the node's MERGE gate; data_avalanche_sink_merge_wait_seconds_total"
```

### Task 5: The docs

**Files:**
- Modify: `docs/src/content/docs/configuration/sink.md` (`merge_memory_limit`; "A node's MERGEs"),
  `docs/src/content/docs/deployment/kubernetes.md` (Memory),
  `deploy/helm/data-avalanche/README.md` (Memory)
- Modify: `crates/data-avalanche-sink-delta/src/config.rs` (`merge_memory_limit`'s doc comment)
- Modify: `doc/v1.1/README.md` (the 1.1.1 release notes)

**Interfaces:** none.

- [ ] **Step 1: The texts**

````diff
diff --git a/crates/data-avalanche-sink-delta/src/config.rs b/crates/data-avalanche-sink-delta/src/config.rs
index 69e1d91..fac855a 100644
--- a/crates/data-avalanche-sink-delta/src/config.rs
+++ b/crates/data-avalanche-sink-delta/src/config.rs
@@ -195,9 +195,11 @@ pub struct DeltaSinkConfig {
     pub pipeline_id: String,
     pub location: DeltaLocation,
     pub table: TableDefaults,
-    /// A DataFusion memory ceiling for one MERGE (R-6, `sink.delta.merge_memory_limit`). A MERGE
-    /// that needs more fails `Permanent` instead of growing the process: the same set fails the
-    /// same way on every replay, so its table halts. `None`: no ceiling.
+    /// A ceiling on the memory DataFusion tracks for one MERGE (R-6,
+    /// `sink.delta.merge_memory_limit`): its joins and sorts, not the files it reads and writes
+    /// (M17d). A MERGE that needs more fails `Permanent`: the same set fails the same way on every
+    /// replay, so its table halts. `None`: no ceiling. A node's MERGEs are bounded by its
+    /// [`crate::MergeGate`].
     pub merge_memory_limit: Option<usize>,
 }
 
diff --git a/deploy/helm/data-avalanche/README.md b/deploy/helm/data-avalanche/README.md
index 80ddb64..a803fdd 100644
--- a/deploy/helm/data-avalanche/README.md
+++ b/deploy/helm/data-avalanche/README.md
@@ -133,9 +133,16 @@ helm install cdc oci://ghcr.io/alex-karpenko/charts/data-avalanche --version 1.1
 A pod's memory follows the size of the tables it writes more than the rate of changes. Each
 flush MERGEs every changed table: delta-rs reads the files the changes touch and writes them
 again, so changes spread over a whole table (random updates, say) rewrite about all of it, and
-the pod's memory rises with the size of those files. Size the limit for the largest tables a pod
+the pod's memory rises with the size of those files: a MERGE takes two to three times its table's
+size on storage. A pod's pipelines MERGE side by side; `globals.sink.merge_concurrency: auto`
+lets in only as many as half the pod's limit holds. Size the limit for the largest tables a pod
 can own, and for more pipelines than its share: when a pod is lost, the others take its pipelines.
 
+The image allocates with jemalloc, which hands freed memory back within a second. Up to 1.1.0 it
+used the C library's allocator, whose per-thread arenas kept what concurrent MERGEs freed: in a
+test of three pipelines of four 200,000-row tables, a process held about 3 GiB with it and 450 to
+600 MiB with jemalloc.
+
 Keep the limit at 2Gi, the default, or more. delta-rs sets aside a quarter of the pod's memory
 limit for files still uploading, and at least 400 MiB (four of its 100 MiB target files). Under
 about 1.6Gi it raises the budget to that floor anyway and logs `target file size is large for the
diff --git a/doc/v1.1/README.md b/doc/v1.1/README.md
index bff5548..857cde0 100644
--- a/doc/v1.1/README.md
+++ b/doc/v1.1/README.md
@@ -107,6 +107,15 @@ Collected as the milestones land, for the release's notes.
 - **Rolling back to 1.1.0 with a duration only 1.1.1 reads** (M17c): a fraction that is whole in
   nanoseconds but not in seconds above an hour (`1.0001h`), or a number of nanoseconds past 2^64,
   doesn't load on 1.1.0; write such durations as 1.1.0 reads them first (e.g. `1h 360ms`).
+- **jemalloc** (M17d): the binary allocates with jemalloc, tuned to hand freed memory back within
+  a second (a background thread does it on Linux). Under concurrent MERGEs the C library's
+  allocator held about 3 GiB where jemalloc holds 450–600 MiB.
+- **`globals.sink.merge_concurrency`** (M17d): `off` (the default), a number, or `auto` limits
+  a node's MERGEs at once; `data_avalanche_sink_merge_wait_seconds_total` counts their waits, and
+  the Pipeline dashboard shows it. Rolling back to 1.1.0: remove `globals.sink` from the config
+  first; 1.1.0 refuses it.
+- **`merge_memory_limit` bounds what DataFusion tracks** (M17d): its joins and sorts, not the
+  files a MERGE reads and writes; the docs said it bounded the MERGE.
 - **An API time past 9999-12-30T22:00Z is refused** (M17c): `until` or `since` at the very end of
   year 9999 is now a 400, where 1.1.0 read it (and the history clamped `until` to now); and a time
   before year 0000 is a 400, as it was.
diff --git a/docs/src/content/docs/configuration/sink.md b/docs/src/content/docs/configuration/sink.md
index 5730e61..2f2b873 100644
--- a/docs/src/content/docs/configuration/sink.md
+++ b/docs/src/content/docs/configuration/sink.md
@@ -56,15 +56,41 @@ is full, stops reading the source until the storage answers.
   clock as a UTC instant at protocol 1/2; `string` writes its text.
 - `checkpoint_interval` (10) and `log_retention` (30 days): Delta's own `delta.checkpointInterval`
   and `delta.logRetentionDuration`.
-- `merge_memory_limit` caps one MERGE's memory. A MERGE that needs more fails on every replay, so
-  the table halts `SINK_REJECTED` naming the key: raise it or lower the flush bounds, then
-  re-snapshot the table.
+- `merge_memory_limit` caps the memory DataFusion tracks for one MERGE: its joins and sorts, not
+  the files it reads and writes, which take most of a MERGE's memory (a 64 MiB limit on a
+  million-row table's MERGE peaked at 361 MiB, and succeeded). A MERGE that needs more than the
+  limit fails on every replay, so the table halts `SINK_REJECTED` naming the key: raise it or
+  lower the flush bounds, then re-snapshot the table. To bound a node's memory, limit its MERGEs
+  instead ([below](#a-nodes-merges)).
 - `table_properties` passes table properties through; `delta.*` keys must be on the allow-list
   (V-093).
 - `column_mapping: name` is refused in v1: delta-rs can't add a column to a column-mapped table.
 
 Partitioning (`tables.partitioning`) takes `identity` fields only on Delta.
 
+## A node's MERGEs
+
+A pipeline MERGEs its tables one at a time, but a node's pipelines MERGE side by side, and a
+MERGE's memory follows its table's size: changes spread over a table rewrite about all of it, so
+a MERGE takes two to three times its table's size on storage. `globals.sink.merge_concurrency`
+limits how many MERGEs a node runs at once, over all its pipelines:
+
+| `merge_concurrency` | |
+|---|---|
+| `off` (the default) | no limit |
+| a number, 1 to 1024 | at most that many at once |
+| `auto` | as many as half the node's memory limit holds (the container's limit, else the machine's memory), each MERGE counted at three times its table's size on storage; a MERGE larger than that runs alone |
+
+MERGEs are let in the order they come, so a large one isn't overtaken for ever. A waiting MERGE
+delays its pipeline's flush, so its lag grows; `data_avalanche_sink_merge_wait_seconds_total`
+counts the time they wait. A reload applies a new value to the MERGEs not yet let in.
+
+```yaml
+globals:
+  sink:
+    merge_concurrency: auto
+```
+
 ## What lands in the table
 
 Each table gets the source's columns, then six lineage columns:
diff --git a/docs/src/content/docs/deployment/kubernetes.md b/docs/src/content/docs/deployment/kubernetes.md
index c7369d4..9c6dc05 100644
--- a/docs/src/content/docs/deployment/kubernetes.md
+++ b/docs/src/content/docs/deployment/kubernetes.md
@@ -75,8 +75,16 @@ The chart's PodDisruptionBudget lets one pod go at a time.
 ## Memory
 
 A pod's memory follows the size of the tables it writes more than the rate of changes: each flush
-MERGEs every changed table, and changes spread over a whole table rewrite about all of it. Size
-the limit for the largest tables a pod can own, with room for a lost pod's pipelines.
+MERGEs every changed table, and changes spread over a whole table rewrite about all of it, so a
+MERGE takes two to three times its table's size on storage. A pod's pipelines MERGE side by side:
+`globals.sink.merge_concurrency: auto` lets in only as many as half the pod's limit holds
+([A node's MERGEs](/data-avalanche/configuration/sink/#a-nodes-merges)). Size the limit for the
+largest tables a pod can own, with room for a lost pod's pipelines.
+
+The image allocates with jemalloc, which hands freed memory back within a second. Up to 1.1.0 it
+used the C library's allocator, whose per-thread arenas kept what concurrent MERGEs freed: in a
+test of three pipelines of four 200,000-row tables, a process held about 3 GiB with it and 450 to
+600 MiB with jemalloc.
 
 Keep the chart's 2Gi limit or more. delta-rs sets aside a quarter of the limit for files still
 uploading, at least 400 MiB; under about 1.6Gi it logs `target file size is large for the memory
````

- [ ] **Step 2: Check them**

Run: the site's build, whose link check covers the new anchor (`#a-nodes-merges`):
`cd docs && npm ci && npm run build`
Expected: `All internal links are valid.` Then `cargo xtask docs --check` and the gates:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

- [ ] **Step 3: Commit**

```bash
git add docs/src/content/docs/configuration/sink.md docs/src/content/docs/deployment/kubernetes.md deploy/helm/data-avalanche/README.md crates/data-avalanche-sink-delta/src/config.rs doc/v1.1/README.md
git commit -m "docs: what merge_memory_limit bounds; a node's MERGEs; jemalloc (DA-SINK-13)"
```

### Task 6: The day run

Run by the controller, not a subagent: it is one long measurement (D-M17d.8). No E2E or other
long run overlaps it.

**Files:**
- Modify: `test-infra/manual/values.yaml` (the limit, its comment), `test-infra/manual/config.yaml`
  (`globals.sink`)
- Modify: the Memory tables of `docs/src/content/docs/deployment/kubernetes.md` and
  `deploy/helm/data-avalanche/README.md` (the result)
- Modify: this plan's "Deviations during execution" (the samples)

- [ ] **Step 1: The settings**

In `test-infra/manual/config.yaml`, under `globals`, after `console`:

```yaml
  sink: { merge_concurrency: auto }
```

In `test-infra/manual/values.yaml`, the limit becomes `1Gi`, and its comment says why:

```yaml
# A pod's MERGEs grow with its tables (random updates rewrite about the whole table):
# `merge_concurrency: auto` (config.yaml) lets in only as many as half the limit holds, and
# jemalloc hands their memory back (M17d's day run, at 20,000-row tables). delta-rs 1.1.5 sizes
# its upload budget from the limit and warns under ~1.6Gi.
resources:
  requests: { cpu: 100m, memory: 256Mi }
  limits: { memory: 1Gi }
```

Then start it from nothing, the image built from the branch (about 20 minutes):

```bash
test-infra/manual/down.sh --keep-k3s   # only if it was up; it deletes the lakes and the state
test-infra/manual/up.sh
```

- [ ] **Step 2: The sampler**

Saved in the session's scratchpad (not the repository) as `day-run.sh`:

```bash
#!/usr/bin/env bash
# M17d's day run: every hour for 24 hours, each pod's memory, restarts, pipelines, lag and MERGE
# wait, and Docker's disk. Usage: day-run.sh <repository> <log>
set -u
export KUBECONFIG="$1/test-infra/.k3s/kubeconfig.yaml"
ns=da-manual
log=$2
for hour in $(seq 0 24); do
  {
    echo "== $(date -u +%FT%TZ) hour $hour"
    kubectl -n "$ns" top pod -l app.kubernetes.io/name=data-avalanche --no-headers
    kubectl -n "$ns" get pod -l app.kubernetes.io/name=data-avalanche -o jsonpath='{range .items[*]}{.metadata.name} restarts={.status.containerStatuses[0].restartCount} last={.status.containerStatuses[0].lastState.terminated.reason}{"\n"}{end}'
    for pod in data-avalanche-0 data-avalanche-1 data-avalanche-2; do
      kubectl get --raw "/api/v1/namespaces/$ns/pods/$pod:8080/proxy/metrics" | awk -v pod="$pod" '
        /^process_resident_memory_bytes / { rss = $2 }
        /^data_avalanche_owned_pipelines / { owned = $2 }
        /^data_avalanche_replication_lag_seconds\{/ { if ($2 > lag) lag = $2 }
        /^data_avalanche_sink_merge_wait_seconds_total\{/ { wait += $2 }
        END { printf "%s rss=%dMiB owned=%d max_lag=%ss merge_wait=%.0fs\n", pod, rss / 1048576, owned, lag, wait }'
    done
    docker run --rm alpine df -h / | tail -1
    docker compose -f "$1/test-infra/compose.yaml" --profile k3s exec -T k3s \
      sh -c 'du -sh /var/lib/rancher/k3s/storage/*rustfs*' | awk '{print "rustfs " $1}'
  } >> "$log" 2>&1
  [ "$hour" = 24 ] || sleep 3600
done
```

Once the three pods are ready and every pipeline streams (the console's Overview, or
`data_avalanche_pipeline_status`), run one sample by hand (`seq 0 0`) and check that every line
has its figures. Then start it in the background for the day:
`day-run.sh "$PWD" <scratchpad>/day-run.log`.

- [ ] **Step 3: The result**

It passes when, over the 25 samples: no pod restarted (`restarts=0`); each pod's highest RSS in
hours 13–24 is within 10% of its highest in hours 0–12; Docker's disk never filled. Read the
loader's log for its tables reaching 20,000 rows (the fast tables in under an hour, the slowest
not within the day: their net growth is a fraction of a row a second).

If it passes, add a row to the Memory table of `kubernetes.md` and the chart's README:

| Tables | Limit | After a day |
|---|---|---|
| Up to 20,000 rows, `merge_concurrency: auto` | 1Gi | *(the pods' RSS range, their MERGE wait)*, no restarts |

If it fails, `values.yaml` goes back to 2Gi and its comment, `config.yaml` keeps `auto`, and the
finding comes back to Oleksii before anything else changes.

Record the samples' summary (per pod: RSS at hours 1, 6, 12, 18, 24, peak, restarts, the
largest lag, the MERGE wait), the disk used, and the loader's table sizes in "Deviations during
execution".

- [ ] **Step 4: Commit**

```bash
git add test-infra/manual/values.yaml test-infra/manual/config.yaml docs/src/content/docs/deployment/kubernetes.md deploy/helm/data-avalanche/README.md doc/v1.1/M17d-memory.md
git commit -m "test(manual): the day run under 1Gi with merge_concurrency auto, and its result"
```

Then `test-infra/manual/down.sh --keep-k3s` (it deletes the run's lakes and state).

### Task 7: The lakes vacuumed

Run by the controller before Task 6's day run runs again (D-M17d.9, D-M17d.10).

**Files:**
- Create: `test-infra/manual/vacuum/Dockerfile`, `test-infra/manual/vacuum/vacuum.py`
- Modify: `test-infra/manual/manifests.yaml` (its header, the CronJob `vacuum`),
  `test-infra/manual/up.sh` (the image), `test-infra/manual/README.md`

**Interfaces:**
- Consumes: the bucket `lake` on `rustfs:9000` and its keys, as the Job `rustfs-bucket` uses them;
  the lakes under `lake/<pipeline>/<schema>/<table>`, each with its `_delta_log/`.
- Produces: nothing the product reads. The image `da-manual-vacuum:dev` and the CronJob `vacuum`.

- [ ] **Step 1: The script and its image**

`test-infra/manual/vacuum/Dockerfile`:

```dockerfile
# The manual-test setup's vacuum (vacuum.py): built by test-infra/manual/up.sh and imported into
# k3s as da-manual-vacuum:dev, run every 10 minutes by the CronJob `vacuum`. Its packages take
# their newest versions at build time.
FROM python:3.15-slim
RUN pip install --no-cache-dir deltalake boto3
COPY vacuum.py /vacuum.py
CMD ["python", "-u", "/vacuum.py"]
```

`test-infra/manual/vacuum/vacuum.py`:

```python
"""The manual-test setup's vacuum: data-avalanche leaves VACUUM to the lake's own maintenance
(System-Overview), so this is that maintenance. It finds every Delta table in the bucket (a
directory holding `_delta_log/`) and vacuums it in delta-rs's Lite mode: only the files that a
committed version removed more than VACUUM_RETENTION_HOURS ago, never a file a running MERGE
reads or has written but not committed. The S3 endpoint and keys come from the AWS_* variables.

  VACUUM_BUCKET            the bucket (lake)
  VACUUM_RETENTION_HOURS   how long a removed file stays, in whole hours (0)
  VACUUM_DRY_RUN=1         count the files, delete nothing
"""
import os

import boto3
from deltalake import DeltaTable

BUCKET = os.environ.get("VACUUM_BUCKET", "lake")
RETENTION_HOURS = int(os.environ.get("VACUUM_RETENTION_HOURS", "0"))
DRY_RUN = os.environ.get("VACUUM_DRY_RUN") == "1"


def tables(s3, prefix=""):
    """The bucket's table roots under `prefix`, without the trailing slash."""
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix=prefix, Delimiter="/"
    )
    dirs = [p["Prefix"] for page in pages for p in page.get("CommonPrefixes", [])]
    if prefix + "_delta_log/" in dirs:
        yield prefix.rstrip("/")
        return
    for d in dirs:
        yield from tables(s3, d)


def main():
    found = list(tables(boto3.client("s3")))
    files = skipped = 0
    for table in found:
        try:
            removed = DeltaTable(f"s3://{BUCKET}/{table}").vacuum(
                retention_hours=RETENTION_HOURS,
                dry_run=DRY_RUN,
                enforce_retention_duration=False,
                full=False,
            )
        except Exception as e:  # its commit lost to a pipeline's MERGE: the next run retries
            skipped += 1
            print(f"{table}: skipped: {str(e).splitlines()[0]}")
            continue
        files += len(removed)
        if removed:
            print(f"{table}: {len(removed)} files")
    verb = "to delete" if DRY_RUN else "deleted"
    print(f"{len(found)} tables, {files} files {verb}, {skipped} skipped")


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: The CronJob**

In `test-infra/manual/manifests.yaml`, the header's third line names it:

```yaml
# RustFS as the S3 store with its bucket `lake`, the loader, and the vacuum that keeps the lakes'
# disk in check. up.sh fills each @…_IMAGE@ from
```

(the rest of the header reflowed to match). At the end of the file, after the loader, with the
comment line replaced by the Job `rustfs-bucket`'s two key lines, as they are:

```yaml
---
# The lakes' maintenance (README.md, "The lakes grow fast"): every 10 minutes, vacuum/vacuum.py
# deletes the files a committed version removed. Never two at once.
apiVersion: batch/v1
kind: CronJob
metadata: { name: vacuum }
spec:
  schedule: "*/10 * * * *"
  concurrencyPolicy: Forbid
  successfulJobsHistoryLimit: 3
  failedJobsHistoryLimit: 3
  jobTemplate:
    spec:
      backoffLimit: 0
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: vacuum
              image: da-manual-vacuum:dev
              imagePullPolicy: Never
              env:
                # (the Job rustfs-bucket's AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY lines)
                - { name: AWS_REGION, value: us-east-1 }
                - { name: AWS_ENDPOINT_URL, value: "http://rustfs:9000" }
                - { name: AWS_ALLOW_HTTP, value: "true" }
                - { name: VACUUM_RETENTION_HOURS, value: "0" }
              resources:
                requests: { cpu: 100m, memory: 128Mi }
```

- [ ] **Step 3: `up.sh` builds and imports it**

```diff
-step "the loader's image"
+step "the loader's and the vacuum's images"
 docker build -q -t da-manual-loader:dev "$here/loader" >/dev/null
 import da-manual-loader:dev
+docker build -q -t da-manual-vacuum:dev "$here/vacuum" >/dev/null
+import da-manual-vacuum:dev
```

```diff
-step "PostgreSQL, MySQL, MariaDB, RustFS and the loader"
+step "PostgreSQL, MySQL, MariaDB, RustFS, the loader and the vacuum"
```

- [ ] **Step 4: The README**

In "What runs", after the loader's row:

```markdown
| The vacuum | CronJob `vacuum`, every 10 minutes | `vacuum/vacuum.py`: every lake, in delta-rs's Lite mode |
```

"The lakes grow fast" becomes:

```markdown
**The lakes grow fast.** Random updates rewrite about a whole table's file each flush, so the
lakes grow with the tables: at the cap of 20,000 rows, from 9 GB an hour at the start to 35 GB an
hour after ten hours (M17d's day run); at a 200,000-row cap they filled Docker's disk in three and
a half hours and the node evicted every pod. data-avalanche leaves VACUUM to the lake's own
maintenance, so the setup runs it: every 10 minutes the CronJob `vacuum` deletes the files that a
committed version removed, with delta-rs's Lite mode, which never touches a file a running MERGE
reads or writes. A read of an older version from outside (DuckDB) can fail on a file it deleted:
run it again. Its commits (VACUUM START and END) can make a pipeline's MERGE retry once ("table
updated during transaction"). Keep the cap of 20,000 rows; raise it only for a short test, and
destroy the setup (`down.sh`) when you're done.
```

And to the commands after it:

```sh
kubectl -n da-manual create job vacuum-now --from=cronjob/vacuum  # vacuum now
kubectl -n da-manual logs job/vacuum-now                          # the tables, the files deleted
```

A run's count is the tombstones past the retention, including those an earlier run already
deleted (Lite mode reads them from the log): the volume's size, not the count, is the space
freed.

- [ ] **Step 5: Run it**

The first day run left the setup evicted (Task 6's deviations), so it starts from nothing:

```bash
test-infra/manual/down.sh --keep-k3s
test-infra/manual/up.sh --no-build
export KUBECONFIG=$PWD/test-infra/.k3s/kubeconfig.yaml
kubectl -n da-manual get cronjob vacuum
```

Expected: the CronJob, schedule `*/10 * * * *`. Once every pipeline streams (the console's
Overview), run one by hand:

```bash
kubectl -n da-manual create job vacuum-now --from=cronjob/vacuum
kubectl -n da-manual wait --for=condition=complete job/vacuum-now --timeout=10m
kubectl -n da-manual logs job/vacuum-now | tail -1
```

Expected: `36 tables, N files deleted, M skipped`, N above 0 (each flush since the start removed a
file), M a few at most. Leave it an hour, then read the CronJob's runs, the volume and the pods:

```bash
kubectl -n da-manual get jobs | grep vacuum-
kubectl -n da-manual logs job/$(kubectl -n da-manual get jobs -o name | grep -o 'vacuum-[0-9]*' | sort | tail -1) | tail -1
docker compose -f test-infra/compose.yaml --profile k3s exec -T k3s sh -c 'du -sh /var/lib/rancher/k3s/storage/*rustfs*'
kubectl -n da-manual get pods -l app.kubernetes.io/name=data-avalanche
```

Expected: a run every 10 minutes, each complete, the last `36 tables`; the volume under 10 GB; no
data-avalanche pod restarted. Then `test-infra/manual/down.sh --keep-k3s`: Task 6's day run starts
from nothing.

- [ ] **Step 6: Commit**

```bash
git add test-infra/manual/vacuum/Dockerfile test-infra/manual/vacuum/vacuum.py test-infra/manual/manifests.yaml test-infra/manual/up.sh test-infra/manual/README.md
git commit -m "test(manual): the lakes vacuumed every 10 minutes, with delta-rs's Python bindings"
```

### Task 8: The MERGE wait's alert, by node, in the runbook

Run after Task 6's day run (D-M17d.11). No E2E, no manual setup.

**Files:**
- Modify: `deploy/prometheus/alerts.yaml`, `alerts.test.yaml`; the chart's copy
  `deploy/helm/data-avalanche/files/alerts.yaml`
- Modify: `crates/data-avalanche-telemetry/tests/catalogue.rs` (the count of rules)
- Modify: `deploy/grafana/data-avalanche-cluster.json`; the chart's copy
  `deploy/helm/data-avalanche/files/dashboards/data-avalanche-cluster.json`
- Modify: `docs/src/content/docs/runbooks/alerts.md`, `docs/src/content/docs/deployment/observability.md`,
  `doc/v1.1/README.md` (the 1.1.1 release notes)

**Interfaces:**
- Consumes: `data_avalanche_sink_merge_wait_seconds_total{pipeline, source_host, source_db[, table]}`
  (Task 4), the seconds a pipeline's MERGEs waited for the node's gate. A pipeline MERGEs one table
  at a time, so its rate is at most 1. The commit's duration includes the wait (the gate is inside
  `Sink::commit`, which the writer times).
- Produces: the alert `DataAvalancheMergeWait`; the Cluster dashboard's panel "MERGE wait by node"
  (id 22).

- [ ] **Step 1: The rule's test**

In `deploy/prometheus/alerts.test.yaml`, the sink's group (the one with
`data_avalanche_sink_commit_failures_total`): after its `data_avalanche_rows_written_total` series,

```yaml
  # orders's MERGEs wait 48 s a minute (80% of the time), audit's 24 s (40%: under the bound).
  - series: 'data_avalanche_sink_merge_wait_seconds_total{instance="node-a:8080",job="data-avalanche",pipeline="orders",source_host="db1",source_db="shop"}'
    values: 0+48x40
  - series: 'data_avalanche_sink_merge_wait_seconds_total{instance="node-a:8080",job="data-avalanche",pipeline="audit",source_host="db1",source_db="shop"}'
    values: 0+24x40
```

and after `DataAvalancheSlowCommits`'s firing case,

```yaml
  # The 15-minute rate climbs from the series' start: past 0.5 at 10m, then 15 minutes pending.
  - eval_time: 24m
    alertname: DataAvalancheMergeWait
    exp_alerts: []
  - eval_time: 25m
    alertname: DataAvalancheMergeWait
    exp_alerts:
    - exp_labels:
        severity: warning
        instance: node-a:8080
        pipeline: orders
        source_host: db1
        source_db: shop
      exp_annotations:
        summary: orders's MERGEs wait for node-a:8080 80% of the time
        description: 'Over half the time for 15 minutes: the node''s merge_concurrency lets in fewer MERGEs at once than its pipelines need.'
        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchemergewait'
```

In `crates/data-avalanche-telemetry/tests/catalogue.rs`, the rules now number 24:

```rust
    assert_eq!(count, 24, "the rules alerts.test.yaml tests");
```

- [ ] **Step 2: Run them to see them fail**

```bash
docker run --rm -v "$PWD/deploy/prometheus:/rules:ro" --entrypoint promtool prom/prometheus:v3.16.0 test rules /rules/alerts.test.yaml
cargo test -p data-avalanche-telemetry --test catalogue
```

Expected: promtool `FAILED`, `alertname: DataAvalancheMergeWait, time: 25m`, `got:[]`; the
catalogue's `the_alert_rules_name_only_catalogued_series_and_have_a_runbook` fails with `left: 23`,
`right: 24`.

- [ ] **Step 3: The rule and its runbook**

In `deploy/prometheus/alerts.yaml`, the group `data-avalanche-sink`, after
`DataAvalancheSlowCommits`:

```yaml
      # The share of time a pipeline's MERGEs waited for their node's
      # globals.sink.merge_concurrency (a pipeline MERGEs one table at a time, so 1 is waiting all
      # the time): the node's pipelines need more MERGEs at once than it lets in, and each wait
      # delays a flush.
      - alert: DataAvalancheMergeWait
        expr: sum by (instance, pipeline, source_host, source_db) (rate(data_avalanche_sink_merge_wait_seconds_total[15m])) > 0.5
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "{{ $labels.pipeline }}'s MERGEs wait for {{ $labels.instance }} {{ $value | humanizePercentage }} of the time"
          description: "Over half the time for 15 minutes: the node's merge_concurrency lets in fewer MERGEs at once than its pipelines need."
          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchemergewait
```

Then copy the file over the chart's:
`cp deploy/prometheus/alerts.yaml deploy/helm/data-avalanche/files/alerts.yaml`.

In `docs/src/content/docs/runbooks/alerts.md`, after `### DataAvalancheSlowCommits`'s paragraph,
which also changes (the wait is in the commit's time; the new alert is its next cause):

```markdown
### DataAvalancheSlowCommits

The slowest 1% of a pipeline's commits have taken over a minute for 15 minutes, retries, their
backoff and the MERGE's wait for its node included. A commit slower than the flush interval holds
the next flush back, and the lag grows. The usual cause is a MERGE that rewrites much of a large
table ([DataAvalancheMergeAmplification](#dataavalanchemergeamplification)); then a MERGE waiting
for its node ([DataAvalancheMergeWait](#dataavalanchemergewait)), and the store's latency.

### DataAvalancheMergeWait

For 15 minutes, a pipeline's MERGEs have waited over half the time for their node's
`globals.sink.merge_concurrency`: the node's pipelines need more MERGEs at once than it lets in
([A node's MERGEs](/data-avalanche/configuration/sink/#a-nodes-merges)). Each wait delays a flush,
so the lag grows next. With `auto`, the node's memory limit is small for the tables it writes, or
one MERGE larger than half of it runs alone: raise the limit, or spread the pipelines over more
nodes ([Memory](/data-avalanche/deployment/kubernetes/#memory)). With a number, raise it if the
node's memory allows. The Cluster dashboard's MERGE wait by node shows which nodes wait.
```

`### DataAvalancheReplicationLag`'s list of what to look at gains the wait:

```markdown
keep up: look at the commit time, the MERGEs' wait for their node and the rows copied per row
written ([DataAvalancheSlowCommits](#dataavalancheslowcommits),
[DataAvalancheMergeWait](#dataavalanchemergewait),
[DataAvalancheMergeAmplification](#dataavalanchemergeamplification)), at reconnects, and at a
```

and `### DataAvalancheMemoryNearLimit` says what `merge_concurrency` trades (its last sentence
stays after it):

```markdown
([Memory](/data-avalanche/deployment/kubernetes/#memory)). Without
`globals.sink.merge_concurrency`, the node's pipelines MERGE all at once: `auto` makes them take
turns within half the limit, and they wait instead
([DataAvalancheMergeWait](#dataavalanchemergewait)). Linux only: the figures come from the
cgroup.
```

- [ ] **Step 4: Run them to see them pass**

The two commands of Step 2. Expected: promtool `SUCCESS`; the catalogue's 8 tests pass (the
runbook's section is the one `every_alert_has_its_section_in_the_runbook` wants).

- [ ] **Step 5: The Cluster dashboard and the pages**

In `deploy/grafana/data-avalanche-cluster.json`, the Resources row holds three panels a third wide:
Memory (id 13) becomes `"gridPos": {"h": 8, "w": 8, "x": 0, "y": 14}`, CPU (id 14)
`"gridPos": {"h": 8, "w": 8, "x": 8, "y": 14}`, and after CPU:

```json
    {
      "id": 22,
      "gridPos": {"h": 8, "w": 8, "x": 16, "y": 14},
      "type": "timeseries",
      "title": "MERGE wait by node",
      "description": "The share of time each node's MERGEs waited for its globals.sink.merge_concurrency, over all its pipelines: 1 is one MERGE waiting all the time, and the waits of several add up.",
      "datasource": {"type": "prometheus", "uid": "${datasource}"},
      "fieldConfig": {
        "defaults": {
          "unit": "percentunit",
          "custom": {"fillOpacity": 10, "showPoints": "never"},
          "min": 0
        },
        "overrides": []
      },
      "options": {
        "legend": {
          "displayMode": "list",
          "placement": "bottom",
          "showLegend": true
        },
        "tooltip": {"mode": "multi", "sort": "desc"}
      },
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "${datasource}"},
          "expr": "sum by (instance) (rate(data_avalanche_sink_merge_wait_seconds_total{job=\"$job\"}[$__rate_interval]))",
          "legendFormat": "{{instance}}",
          "refId": "A"
        }
      ]
    },
```

Then `cp deploy/grafana/data-avalanche-cluster.json deploy/helm/data-avalanche/files/dashboards/`.

In `docs/src/content/docs/deployment/observability.md`, the alerts' table, after
`DataAvalancheSlowCommits`:

```markdown
| `DataAvalancheMergeWait` | warning | a pipeline's MERGEs waiting for their node's `merge_concurrency` over half the time, for 15 minutes |
```

and in the Cluster dashboard's line, after "memory and CPU against the limits,":
``the MERGEs' wait for `merge_concurrency`,``.

In `doc/v1.1/README.md`, the 1.1.1 notes' `globals.sink.merge_concurrency` item:

```markdown
  a node's MERGEs at once; `data_avalanche_sink_merge_wait_seconds_total` counts their waits, the
  Pipeline dashboard shows them by table and the Cluster dashboard by node, and the alert
  `DataAvalancheMergeWait` fires when a pipeline's MERGEs wait over half the time. Rolling back
  to 1.1.0: remove `globals.sink` from the config first; 1.1.0 refuses it.
```

- [ ] **Step 6: The gates**

```bash
cargo test -p data-avalanche-telemetry --test catalogue
cargo test -p data-avalanche --test packaging
cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace
```

Expected: all pass. The catalogue's dashboard tests check the new panel (catalogued series, its
labels, a unique id); `packaging` checks the chart's copies are the files'.

- [ ] **Step 7: Commit**

```bash
git add deploy/prometheus/alerts.yaml deploy/prometheus/alerts.test.yaml deploy/helm/data-avalanche/files/alerts.yaml crates/data-avalanche-telemetry/tests/catalogue.rs deploy/grafana/data-avalanche-cluster.json deploy/helm/data-avalanche/files/dashboards/data-avalanche-cluster.json docs/src/content/docs/runbooks/alerts.md docs/src/content/docs/deployment/observability.md doc/v1.1/README.md
git commit -m "feat(deploy): the MERGE wait's alert, by node on the Cluster dashboard, in the runbook"
```

## After the last task

Pause for the whole-branch review (on request). Then push `feat/claude/m17d-memory` and open its
PR against `main`. When it merges: DA-SINK-13 and DA-SINK-14 ✅ in the gap tracker, M17d's index
row merged.

## Deviations during execution

**Task 2: V-141's registry text.** It became the spec's ("An integer is 1 – 1024 (`0` would admit
no MERGE; `off` is no limit)."), and `validation-rules.md` was regenerated: the plan's text
differed from the spec's, which is binding (the ledger's "Task 2: Ruling:").

**Task 3's fix round.** Under `off` an admit doesn't wait for the line's head (the spec's "no
limit" outranks the plan's code), with a deterministic test. `node_memory` returns `None` when
the total memory reads 0, where sysinfo's cgroup limits assert on it. The gate gained
`MergeGate::waiting()` (the MERGEs in line), and the two sink tests poll it before they drop the
permit they hold, in place of sleeping (the ledger's "Task 3: Ruling:" lines).

**The final review's fixes.**
- The image built without jemalloc's tuning. `.dockerignore` admits only what it names, and
  `.cargo/` wasn't named, so the Dockerfile's build never read `.cargo/config.toml`'s `[env]`: the
  image printed `config.malloc_conf: ""`, no background thread and `dirty_decay_ms` 10000. Both
  day runs therefore ran jemalloc at its defaults (dirty pages decaying over 10 s, not 1 s, and no
  background thread), and the 1Gi result held untuned. `.dockerignore` now admits
  `!.cargo/config.toml`, and `packaging.rs` has a test for it; D-M17d.2's sentence that the
  Dockerfile copies `.cargo/` is corrected in place;
- under `auto` with no readable node memory, the gate admits as `off` does (no waiting for the
  line's head), as the spec's "no limit" says, with a test;
- V-141's message names `auto` ("must be 1 to 1024 MERGEs, off or auto, got {n}").

**Task 6, the first day run (2026-12-08 13:33Z to 2026-12-09 00:17Z): stopped in its eleventh
hour.** The image from Task 5's commit, 1Gi, `auto`, 20,000-row tables, sampled hourly:
- per pod (data-avalanche-0 / -1 / -2), RSS at hour 1: 180 / 216 / 247 MiB; hour 6: 291 / 251 /
  220; hour 10: 212 / 277 / 309; the peak over hours 0 to 10: 295 / 277 / 309 MiB. No restarts;
  the largest lag 37 s; the MERGE wait 0 throughout (`auto` never held a MERGE back);
- Docker's free disk fell from 63.9 GB to 23.7 GB by hour 4 (D-M17d.8's 1.4 GB an hour was
  wrong). From 17:58Z a scratch vacuum (a Rust example on the workspace's delta-rs 1.1, Lite, a
  30-minute retention, run hourly from the host through a port-forward; Oleksii's go) kept 50 to
  37 GB free until 23:16Z; each pass lost 1 to 8 tables' commits to the pipelines' MERGEs;
- by then the lakes grew 35 GB an hour (the files written 23:17Z to 00:17Z: about 4 GB an hour
  for each of the six `reviews` and `ledger` tables, 70% of it). At 00:17Z the node fell under its
  disk-eviction threshold (8.6 GB free): the kubelet evicted every pod in `da-manual` and the node
  kept its `disk-pressure` taint. The 00:19Z vacuum found RustFS gone;
- gossip declared a pod down and it rejoined at 14:36Z and 14:45Z (data-avalanche-0 at 14:45Z),
  while the controller built M17e on the same machine: no ring change, no lease moved.

Result: memory within the limit for ten hours, levelled after the first; the day's comparison
not made. D-M17d.9 (revised) and D-M17d.10.

**Task 7, its run (2026-12-09 01:41Z to 02:41Z).** From nothing (`down.sh --keep-k3s`, `up.sh
--no-build`): the CronJob every 10 minutes, each run complete in 16–17 s, the hour's last `36
tables, 4049 files deleted, 2 skipped` (two tables' vacuum commits lost to MERGEs, done the next
run); the RustFS volume 259 MB; no restarts. Its review's minor, a run that skips every table
exiting 0, became a follow-up commit (Oleksii: "as its own"): such a run now fails its Job.

**Task 6, the second day run (2026-12-09 03:08Z to 2026-12-10 03:10Z).** The image from 04a9bef,
1Gi, `auto`, the vacuum CronJob beside it, sampled hourly. As in the first run, this k3s has no
metrics-server: the sampler reads each pod's working set from the kubelet
(`/api/v1/nodes/k3s/proxy/stats/summary`) in place of `kubectl top`, and adds the RustFS volume
(D-M17d.10).
- per pod (data-avalanche-0 / -1 / -2), RSS at hour 1: 230 / 167 / 200 MiB; hour 6: 151 / 220 /
  250; hour 12: 305 / 372 / 342; hour 18: 311 / 351 / 276; hour 24: 213 / 361 / 289. The highest
  in hours 0–12: 305 / 372 / 367; in hours 13–24: 391 (hour 15) / 366 / 382. The kubelet's working
  set, page cache included, peaked at 568 MiB. No restarts;
- the largest lag 93 s (hour 23), under 41 s otherwise. The MERGE wait 0 until hour 22, then
  data-avalanche-2's pipelines 70 s, and 7 s at hour 24 (the counters restarted with the
  pipelines, below);
- Docker's free disk 57.9 GB to 25.0 GB; the lakes' volume 11 GB at the end (12 GB at hour 23),
  growing about 0.5 GB an hour; the MySQL and MariaDB volumes 3.8 GB each at hour 17 (binlogs);
- the loader's tables did not hold at `LOADER_MAX_ROWS` (20,000): past it a table deletes random
  ids between its lowest and highest, and more and more of them are gone, so inserts still win.
  At the end, per kind across the nine sources: accounts, products, customers 17,500–17,800 rows;
  invoices, orders, warehouses 40,900–41,600; order_items, stock, payments 145,600–146,500;
  movements, ledger, reviews 474,500–477,200 (Postgres `shop.reviews` 477,558 rows over ids
  611–1,112,350), the largest still growing;
- the vacuum runs grew from 25 s (hour 3) to 62–75 s (hour 11), 3.5–5 minutes (hour 15), and 12–16
  minutes from about 02:18Z, back to back. Each reported about 50,000 files deleted: Lite mode
  deletes every tombstone the log still carries, already-deleted files included, so its work grows
  with the logs. Up to 16 of the 36 tables a run lost their vacuum commit to MERGEs;
- from 03:00Z, under that load on RustFS, every pod lost leases (`lease lost: the renewal was still
  unanswered at the safety deadline`; renewal failures over the day 234 / 449 / 370) and took them
  back, no pod restarting: the hour-23 lag and the reset wait counters;
- at 1Gi delta-rs logs `target file size is large for the memory available` on every commit
  (450–640 lines a pod in 15 minutes): the pods' logs rotated, and nothing before about 02:55Z was
  left to date the earlier lease losses by.

Result: the check's letter fails for data-avalanche-0 (391 MiB in hours 13–24 against 305 in
hours 0–12, 28% above; the others −2% and +4%). Ruling (Oleksii, 2026-12-10: option 1): a pass,
with this deviation. Hourly samples of a pod swing by 150 MiB, none climbs over the day, and the
highest, 391 MiB, is 38% of the limit, while the tables grew far past the 20,000 rows the run was
planned at. Open, not fixed here: the vacuum's growing runs (not yet measured: the tombstones stay
in the log until `delta.deletedFileRetentionDuration`, a week by default) and the loader's leaking
cap, both test-infra; the warning's volume at limits under ~1.6Gi.

**After the review, the open items (Oleksii, 2026-12-10).** The loader's cap is fixed on this
branch: an update or a delete takes the first row at or after its random id, and the table re-reads
its lowest and highest id every 50 changes (deletes eat the lowest). Measured with one table's
writer against throwaway PostgreSQL 18, MySQL 8.4 and MariaDB 11.4 servers, 6,000 changes at a cap
of 300 rows: before, 877 rows, 53% of the updates and 50% of the deletes hitting a row; after, 302
rows, every one hitting, under 1% aimed below the lowest row. The vacuum's growing runs go to a
test-infra follow-up of their own, with a measured fix; delta-rs's warning to M17e (logging), as
an addition to its plan.
