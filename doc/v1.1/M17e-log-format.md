---
updated: 2026-12-10
domain: Architecture
tags: [v1.1.1, implementation-plan, m17e, logs, json, observability, e2e, jaeger, flaky-test, delta-rs, upload-budget, merge-concurrency]
---

# M17e — The JSON Log Line Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A JSON log line reads as people scan it (Oleksii, 2026-12-08): `timestamp` first,
then `level`, in lower case, then `message`, then everything else, with the event's fields at
the top level rather than under `fields`. And the E2E test that reads those lines stops failing
when it runs right after itself (Task 2). And delta-rs's warning that it raised its upload
budget, which comes on every commit under a memory limit of about 1.6Gi, is logged once a node
(Task 3, added 2026-12-10). And M17d's limit on a node's MERGEs moves to
`globals.sink.delta.merge_concurrency` and is `auto` by default (Task 4, added 2026-12-10). And
the E2E harness stops taking a PostgreSQL slot being made for the pipeline's stream, which failed
#50's CI once (Task 5, added 2026-12-10).

**Architecture:** One function changes. `correlated()` in `crates/data-avalanche/src/logging.rs`
already parses each line `tracing-subscriber`'s JSON format writes, to add the trace ids and the
spans' `pipeline`. It now also writes the line again, key by key, in a fixed order:

1. `timestamp`;
2. `level`, in lower case;
3. `message`;
4. the event's other fields, by name (the spans' `pipeline` among them);
5. `target`, `span`, `spans`, `trace_id` and `span_id`;
6. anything else the format writes, by name (nothing today).

Each value is written as `serde_json` writes it. `compact` and `pretty` are unchanged.

Task 2 is a test fix. The tracing E2E test asks Jaeger for the flushes from 5 s before the run's
start, and its pipeline has the same name in every run. So a run that starts within 5 s of the
last one can take that run's flush for its own. The test now leaves out every span that started
before the run.

Task 3 adds a filter beside the log level's. deltalake-core 1.1 warns `target file size is large
for the memory available` on every commit when a quarter of the memory limit is under four of its
100 MiB target files (M17d's day run, at 1Gi: 450 to 640 lines a pod in 15 minutes, enough that
the pods' logs rotated). The format layer now writes the first of those warnings and drops the
rest; the module's other warnings (a failed multipart upload, a failed abort) are unchanged.

Task 4 moves a config key and changes its default. `globals.sink` holds a block per sink type, as
a pipeline's `sink` does, and `merge_concurrency` goes in `delta`; the old path is an unknown
field. Its default goes from `off` to `auto`: as many MERGEs as half the node's memory holds.

Task 5 is a test fix. The harness's `stream_open` took PostgreSQL's slot being `active` for the
pipeline's stream, but creating a slot holds it too, while it waits for the transactions running,
and the pipeline makes its tables only after. It now asks for a walsender holding the slot.

**Tech Stack:** Rust 1.100.1 (edition 2024); `tracing-subscriber` 0.3's JSON format and
`serde_json` (with `arbitrary_precision`, as the workspace has it), already dependencies; for Task 3,
`tracing-subscriber`'s per-layer `Filter::event_enabled`, which its `And` and `Or` pass on. Nothing
is added.

**Spec:**
- `doc/specs/Configuration_Specification.md` §6.4 (`globals.log.format`: `json`, "Output format
  on stderr") and §6.6 ("`trace_id` / `span_id` are injected into JSON log records"). Neither
  describes the line's shape, and both stay true: no spec change for Tasks 1 and 2.
- §6.4's `level` row says how a bare level caps the Delta libraries' logs. Task 3 adds a sentence:
  **spec patch S-M17e.1** (D-M17e.9), approved with Task 3 and applied (`2419dc2`).
- §6.9 (`globals.sink`), V-141 and §9.4.3's `merge_memory_limit` row name the key and its
  default, and so does System-Overview's metrics table. Task 4 changes them: **spec patch
  S-M17e.2** (D-M17e.12), approved with Task 4 and applied (`7d7a3c5`).
- `doc/research/Observability_Metrics_and_Tracing.md` §4 (the correlation as built in M10): its
  `fields.pipeline` becomes `pipeline`, and it records the line's shape.

## Global Constraints

- Toolchain `1.100.1`, edition `2024`. `unsafe_code = "forbid"`. Before every commit these pass:
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`.
- **The key order:** `timestamp`, `level`, `message`, the event's fields by name, `target`,
  `span`, `spans`, `trace_id`, `span_id`. A key with no value on a line is left out, not written
  `null`.
- **The level** is `trace`, `debug`, `info`, `warn` or `error`.
- **What M10 built stays:** the ids only in a sampled span; the spans' `pipeline` unless the
  event names its own; a line that isn't a JSON object written as the format wrote it.
- **One line per event**, ending in a newline. A value is never reformatted: a `u64` past 2^53
  and a float keep the format's digits.
- **Test gates:** plain `cargo test` stays hermetic. The E2E suite runs with
  `--features e2e-hooks` and `--test-threads=1`, on PostgreSQL and on MySQL
  (`DATA_AVALANCHE_E2E_SOURCE=mysql`). It logs in `compact`, except
  `observability::the_flushes_commits_and_chunks_are_traced_to_the_collector`, which logs in
  JSON and reads the lines.
- **The site follows the behaviour in the same milestone** (`doc/v1.0/README.md`).
- **Code blocks:**
  - They are the verified content (built and run in a scratch workspace before this plan was
    presented; see Verification), already formatted.
  - Every block is a `git apply`-ready diff, applied in the order given: Task 1's Step 3 on top
    of its Step 1, Task 2's on top of Task 1's.
- One commit per task, with the message given. Every commit ends with the session's attribution
  trailer, if one is configured.

## Review Focus

The inputs most likely to hurt someone reading 1.1.1's logs. Each is pinned by a test in the
task after the arrow.

1. **A field named like one of the line's keys** (`target`, `level`, `span`, …), whether a log
   call names it or a library does. Written as is, the line would hold the key twice, and a
   parser keeps one of them silently → `a_json_line_reads_timestamp_level_message_then_its_fields`
   (`field.target`, `field.span`).
2. **A message with quotes, a newline or non-ASCII text** (an error from a database or a cloud
   API). It must stay one valid JSON line → the same test.
3. **Large and fractional numbers** (byte counts past 2^53, ratios). Rewriting them must not
   round them → the same test (`18446744073709551615`, `0.1`).
4. **An event with no message, outside every span, untraced.** There's no `message` key and no
   empty one; no `pipeline`, no ids → `a_json_line_without_a_message_or_spans_has_neither`.
5. **The level as a log query matches it.** It must be lower case at every level, including
   above INFO where the format layer's own filter applies →
   `a_warn_level_line_keeps_its_ids_and_its_pipeline` (`"warn"`).
6. **Another warning from delta-rs's writer module** (a failed multipart upload or abort), and a
   generation's change of the log. The first must show every time, and the change must not bring
   the budget warning back → `delta_rs_s_upload_budget_warning_is_logged_once`.
7. **A config written for `main` since M17d** (`globals.sink.merge_concurrency`, as the manual
   setup's was). It must be refused with a message that names `delta`, not ignored →
   `the_merge_limit_is_under_delta`.
8. **A config with no `globals.sink`**, which is every 1.1.0 config. Its nodes MERGE under
   `auto`, and a reload can still set `off` → `applies_spec_defaults`,
   `a_reload_sets_the_merge_limit`; and the E2E suite, which runs under the default.

## Decisions and rulings

- **D-M17e.1 Fields by name** (Oleksii, 2026-12-08: "Alphabetical"). After `message`, the
  event's fields come in the order of their names: a stable order whatever the call site wrote.
  `serde_json`'s map is ordered by key, so that order needs no work.
- **D-M17e.2 Lower case, in the rewrite** (Oleksii, 2026-12-08: "only if possible without severe
  changes"). `tracing-subscriber` writes the level in upper case and has no option for it. The
  rewrite that orders the keys lowers it too.
- **D-M17e.3 The line is written key by key.** `serde_json`'s map sorts its keys, and its
  `preserve_order` feature would change the map type for the whole workspace (the config, the
  API's answers, the state documents). So the line is written as text: each key and value as
  `serde_json` writes it, joined in the order above. `tracing-subscriber`'s `flatten_event`
  isn't used: it would still sort the keys once parsed, and it writes a clashing field twice.
- **D-M17e.4 A clash is written `field.<name>`** (my call). An event's field named like one of
  the line's own keys (`timestamp`, `level`, `target`, `span`, `spans`, `trace_id`, `span_id`) is
  written as `field.<name>`, in its place among the fields. The line keeps one value per key,
  and nothing is lost. None of our log calls uses such a name today. A field named `fields` is
  just a field now.
- **D-M17e.5 Its own milestone** (Oleksii, 2026-12-08: "Own milestone M17e"). M17e is built on
  its own branch from `main`, beside M17d, and goes into 1.1.1. Its plan, its index row and its
  release note touch the same lines of `doc/v1.1/README.md` as M17d's, and Task 3 the Memory
  passages of `kubernetes.md` and the chart's README that M17d rewrites, so whichever merges
  second is rebased on the other.
- **D-M17e.6 No gap.** M17e is Oleksii's request, not a gap in the design, so the tracker gets no
  row. Neither does Task 2's flake: a test's bug, fixed here.
- **D-M17e.7 The tracing E2E test's flake, in M17e** (Oleksii, 2026-12-08: "can we include
  flacky tests fix to the same logs fix milestone?"). Found while verifying Task 1, its cause
  measured (see Verification). The spans are cut by their own start time, which Jaeger keeps to
  the nanosecond: the query's 5 s margin stays, because its bounds are whole seconds. A unique
  pipeline name per run would fix it too, but it changes the harness every E2E test shares.
- **D-M17e.8 delta-rs's upload-budget warning, once a node** (Oleksii, 2026-12-10: "Yes", to M17d's
  open items, then "Approved"; the mechanism my call). deltalake-core 1.1 sizes its upload budget at a quarter of
  the memory limit, at least four 100 MiB target files, and warns on every commit it raises the
  budget to that floor. Its module, `deltalake_core::datafile::writer`, also warns of failed
  multipart uploads and aborts, so a cap on the target (as `QUIET` caps the MERGE's) would hide
  those: the filter matches the target and the start of the message. A smaller target file size,
  which would keep the floor under a quarter, was dropped in M17d (D-M17d.1). The text is
  deltalake-core 1.1.5's (`datafile/writer.rs`): a delta-rs that rewords it brings back a line a
  commit, as before this task. Once a process: the warning says the same each time, and the Memory
  docs say what it means.
- **D-M17e.9 Spec patch S-M17e.1** (Oleksii, 2026-12-10: "Approved"; applied in `2419dc2`). In
  `doc/specs/Configuration_Specification.md` §6.4, the `level` row, after "a filter that names one
  of them is taken as written.":
  > deltalake-core's warning that it raised its upload budget (`target file size is large for the
  > memory available`, on every commit under a memory limit of about 1.6Gi) is written once a
  > process.
- **D-M17e.10 The key under `delta`** (Oleksii, 2026-12-10: "move globals.sink.merge_concurency
  config option to delta subsection like globals.sink.delta.merge_concurency, just to be
  consistent with possible future changes in allowed sink types", then "yes, write both into
  Task 4"). `globals.sink` holds a block per sink type, as a pipeline's `sink` holds `delta`; an
  Iceberg sink (v2) would get `globals.sink.iceberg` beside it. The old path is refused, not read
  as an alias (my call): no release has it (1.1.0 refuses `globals.sink`, and 1.1.1 isn't
  tagged), so only a config written for `main` since M17d carries it, like the manual setup's,
  which this task changes.
- **D-M17e.11 `auto` by default** (Oleksii, 2026-12-10: "can we change defult value to "auto"
  instead of "off" in the same fix?"). M17d's day run held at a 1Gi limit under `auto` (150–390
  MiB a pod, no restarts), where 1.1.0's unlimited MERGEs were OOMKilled within about 15 minutes.
  `auto` never stops a node: when its memory can't be read, it is no limit and the node warns at
  start (M17d). An upgrade from 1.1.0 changes every node: its MERGEs take turns once half its
  memory is spoken for, and `data_avalanche_sink_merge_wait_seconds_total` and
  `DataAvalancheMergeWait` show the wait. `off` brings back 1.1.0's behaviour; the release note
  says so.
- **D-M17e.12 Spec patch S-M17e.2** (Oleksii, 2026-12-10: "approve", with Tasks 4 and 5; applied in
  `7d7a3c5`, its own `spec:` commit before the task). Config §6.9: the block per sink type, the row
  `delta.merge_concurrency` with default `auto` (its values in the order auto, a number, off);
  §9.4.3's `merge_memory_limit` row and V-141: the new path; the full example: the `delta` block,
  set to `4`. System-Overview's metrics table: the new path. Replayed with `git apply` on `920de3e`:

````diff
diff --git a/doc/specs/Configuration_Specification.md b/doc/specs/Configuration_Specification.md
index c2f06d7..0060cc8 100644
--- a/doc/specs/Configuration_Specification.md
+++ b/doc/specs/Configuration_Specification.md
@@ -582,11 +582,12 @@ console:
 
 ### 6.9 `globals.sink`
 
-What the sinks of every pipeline on a node share.
+What the sinks of every pipeline on a node share, in a block per sink type: `delta`, the only
+one in v1.
 
 | Field | Type | Required | Default | Mutability | Notes |
 |---|---|---|---|---|---|
-| `merge_concurrency` | `off` \| integer \| `auto` | no | `off` | R | How many Delta MERGEs a node runs at once, over all its pipelines (a pipeline MERGEs its tables one at a time; a node's pipelines MERGE side by side). `off`: no limit. An integer: at most that many, 1 – 1024 (V-141). `auto`: as many as half the node's memory holds — its cgroup memory limit, else its total memory — each MERGE counted at three times its table's data files' bytes; a MERGE heavier than the whole budget runs alone; when the node's memory can't be read, no limit. MERGEs are admitted in the order they ask. A waiting MERGE delays its pipeline's flush; the time is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies to the MERGEs not yet admitted; those running finish. |
+| `delta.merge_concurrency` | `auto` \| integer \| `off` | no | `auto` | R | How many Delta MERGEs a node runs at once, over all its pipelines (a pipeline MERGEs its tables one at a time; a node's pipelines MERGE side by side). `auto`: as many as half the node's memory holds — its cgroup memory limit, else its total memory — each MERGE counted at three times its table's data files' bytes; a MERGE heavier than the whole budget runs alone; when the node's memory can't be read, no limit. An integer: at most that many, 1 – 1024 (V-141). `off`: no limit. MERGEs are admitted in the order they ask. A waiting MERGE delays its pipeline's flush; the time is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies to the MERGEs not yet admitted; those running finish. |
 
 ---
 
@@ -908,7 +909,7 @@ Settings apply when the sink **creates** a table; existing tables keep their pro
 | `checkpoint_interval` | integer | no | `10` | PR (new tables) | → `delta.checkpointInterval`. ≥ 1. |
 | `log_retention` | Duration | no | `30d` | PR (new tables) | → `delta.logRetentionDuration`. Expired-log cleanup runs as a post-commit hook (format metadata housekeeping). |
 | `timestamp_ntz_as` | enum `timestamp_ntz`\|`timestamp`\|`string` | no | `timestamp_ntz` | PR (new tables) | Delta type for source `timestamp without time zone` columns (DA-MS-8). `timestamp_ntz`: exact semantics, but the table is created at **reader v3 / writer v7** (`timestampNtz` table feature) — engines without table-feature support cannot read it. `timestamp`: the wall-clock value stored as a UTC instant; keeps the protocol at reader 1 / writer 2, loses the no-time-zone marker. `string`: `YYYY-MM-DD HH:MM:SS.ffffff`. A per-column `tables.column_type_overrides` entry takes precedence. Existing tables keep their column type. V-114. |
-| `merge_memory_limit` | ByteSize \| null | no | `null` | PR | Ceiling on the memory DataFusion's pool tracks for one table's MERGE: its joins and sorts, not the data files it reads and writes, which take most of a MERGE's memory (a 64 MiB ceiling on a million-row table's MERGE peaked at 361 MiB, M17d). `null` = no ceiling. A node's MERGEs are bounded by `globals.sink.merge_concurrency` (§6.9). A MERGE that needs more fails the same way on every replay, so the failure is permanent: the table halts `SINK_REJECTED`, its reason naming this key; raise it, or lower the `flush` bounds, then re-snapshot the table. ≥ 16 MiB when set (V-119). |
+| `merge_memory_limit` | ByteSize \| null | no | `null` | PR | Ceiling on the memory DataFusion's pool tracks for one table's MERGE: its joins and sorts, not the data files it reads and writes, which take most of a MERGE's memory (a 64 MiB ceiling on a million-row table's MERGE peaked at 361 MiB, M17d). `null` = no ceiling. A node's MERGEs are bounded by `globals.sink.delta.merge_concurrency` (§6.9). A MERGE that needs more fails the same way on every replay, so the failure is permanent: the table halts `SINK_REJECTED`, its reason naming this key; raise it, or lower the `flush` bounds, then re-snapshot the table. ≥ 16 MiB when set (V-119). |
 | `table_properties` | map<string,string> | no | `{}` | PR (new tables) | Passthrough of table properties. `delta.*` keys must be on the allow-list (V-093): `delta.dataSkippingNumIndexedCols`, `delta.dataSkippingStatsColumns`, `delta.deletedFileRetentionDuration`, `delta.targetFileSize`, `delta.tuneFileSizesForRewrites`, `delta.checkpoint.writeStatsAsJson`, `delta.checkpoint.writeStatsAsStruct`. Keys without the `delta.` prefix pass through unchanged. |
 | `catalog.type` | enum `none`\|`glue`\|`unity`\|`hive` | no | `none` | PR | Catalog **registration** of Delta tables. v1 implements `none` (path-based tables); other values are reserved (V-088). |
 
@@ -1395,7 +1396,7 @@ errors.
 | V-122 | `globals.cluster.memberlist` gossip timers | `gossip_interval`, `probe_interval`, `probe_timeout` and `push_pull_interval` above zero; `gossip_nodes` and `retransmit_factor` at least 1; `probe_timeout` below `probe_interval`. | error | config |
 | V-123 | `source.postgres.source_change_action` | ∈ {error, re_snapshot}. | error | pipeline |
 | V-140 | `lag_target` | 1 s – 24 h. | error | pipeline |
-| V-141 | `globals.sink.merge_concurrency` | An integer is 1 – 1024 (`0` would admit no MERGE; `off` is no limit). | error | config |
+| V-141 | `globals.sink.delta.merge_concurrency` | An integer is 1 – 1024 (`0` would admit no MERGE; `off` is no limit). | error | config |
 
 ### 13.4 Cross-field / conditional
 
@@ -1564,7 +1565,8 @@ globals:
       extra_labels: { cluster: prod-eu }
     attention: { wal_share: 0.6, paused_for: 2h }  # the rest at their defaults (§6.8)
   sink:
-    merge_concurrency: auto                    # off (default) | 1–1024 | auto: half the node's memory (§6.9)
+    delta:
+      merge_concurrency: 4                     # auto (default): half the node's memory | 1–1024 | off (§6.9)
 
 defaults:
   lag_target: 60s                              # each pipeline's; a pipeline may set its own (§9.8)
diff --git a/doc/specs/System-Overview.md b/doc/specs/System-Overview.md
index 7574f43..4d20c01 100644
--- a/doc/specs/System-Overview.md
+++ b/doc/specs/System-Overview.md
@@ -1,5 +1,5 @@
 ---
-updated: 2026-12-05
+updated: 2026-12-10
 domain: Architecture
 tags: [architecture, design, system, multi-sink, iceberg, delta-lake, v1-scope]
 sources: []
@@ -173,7 +173,7 @@ Names are the exposed sample names (OpenMetrics): a counter's name ends in `_tot
 | Replication | `data_avalanche_replication_lag_seconds` (headline — see the lag targets in Scope), `data_avalanche_rows_read_total{op}`, `data_avalanche_rows_written_total`, `data_avalanche_flush_duration_seconds`, `data_avalanche_flush_rows`, `data_avalanche_transaction_buffer_bytes` |
 | Source health | `data_avalanche_wal_lag_bytes` (PG) / `data_avalanche_binlog_lag_seconds` (MySQL/MariaDB), `data_avalanche_binlog_expire_seconds` (MySQL/MariaDB: the server's `binlog_expire_logs_seconds`, read every heartbeat; absent when the server never expires its binlogs, and until first read), `data_avalanche_source_reconnects_total` |
 | Snapshot | `data_avalanche_snapshot_rows_done`, `data_avalanche_snapshot_state`, `data_avalanche_snapshot_chunk_duration_seconds`, `data_avalanche_snapshot_jobs_total{outcome}` (the pipeline's snapshot jobs that ended: `completed`, `failed`, `cancelled`), `data_avalanche_reconcile_log_entries`, `data_avalanche_reconcile_log_keys` (the snapshot reconciler's log, DA-SNAP-11) |
-| Sink | `data_avalanche_sink_commit_duration_seconds{sink_type}`, `data_avalanche_sink_commit_failures_total`; Delta MERGE cost and maintenance signals: `data_avalanche_sink_merge_files_rewritten_total`, `data_avalanche_sink_merge_rows_copied_total`, `data_avalanche_sink_merge_wait_seconds_total` (the time MERGEs waited for the node's `globals.sink.merge_concurrency`), `data_avalanche_sink_soft_dropped_columns` |
+| Sink | `data_avalanche_sink_commit_duration_seconds{sink_type}`, `data_avalanche_sink_commit_failures_total`; Delta MERGE cost and maintenance signals: `data_avalanche_sink_merge_files_rewritten_total`, `data_avalanche_sink_merge_rows_copied_total`, `data_avalanche_sink_merge_wait_seconds_total` (the time MERGEs waited for the node's `globals.sink.delta.merge_concurrency`), `data_avalanche_sink_soft_dropped_columns` |
 | Clustering | `data_avalanche_lease_state`, `data_avalanche_lease_renew_failures_total`, `data_avalanche_lease_renew_latency_seconds`, `data_avalanche_cluster_members`, `data_avalanche_owned_pipelines`, `data_avalanche_config_generation` (the config generation the node runs; no labels), `data_avalanche_ring_generation` |
 | Status | `data_avalanche_pipeline_status` (running / paused / stopped / error), `data_avalanche_halted_tables` |
 | Events | `data_avalanche_events_written_total`, `data_avalanche_events_dropped_total` (the node's writes to the cluster's timeline; no labels) |
````

- **D-M17e.13 The example's fixture, the spec's again** (Oleksii, 2026-12-10: "spec example should
  be extended as well"). `tests/fixtures/spec_example.yaml` is the spec's full example from
  `config_version` on, S-M17e.2's `delta` block included, and `spec_example_resolves` reads what
  M17a, M17d and this task added to it. No test compares the two files (my call): the fixture
  is kept in step by hand, in the milestone that changes the spec's example.
- **D-M17e.14 The harness's stream, in M17e** (Oleksii, 2026-12-10: "1", to fixing it in M17e as a
  task rather than re-running CI). #50's CI failed `streaming::a_large_transaction_lands_at_once`
  on PostgreSQL (`left: 2`, `right: 1`: the commits counted before the insert were 0, before the
  table was made). Its first failure in CI; the code under test is unchanged by M17e. The fix is
  the harness's, so every scenario that waits for `streaming()` gains it; the pipeline is right
  to make its tables after the slot.

## File map

| File | Task | What changes |
|---|---|---|
| `crates/data-avalanche/src/logging.rs` | 1 | `correlated()` writes the line in order; `LINE_KEYS`; its tests |
| `crates/data-avalanche/tests/e2e/observability.rs` | 1 | the flush's lines read `message` and `pipeline` at the top level |
| `docs/src/content/docs/deployment/observability.md` | 1 | "The log": the line's shape, an example |
| `doc/research/Observability_Metrics_and_Tracing.md` | 1 | §4: `pipeline` at the top level, the line's shape |
| `doc/v1.1/README.md` | 1 | the 1.1.1 release note |
| `crates/data-avalanche/tests/e2e/observability.rs` | 2 | `traced()` leaves out the spans that started before the run |
| `crates/data-avalanche/src/logging.rs` | 3 | `ONCE`, `OnceAProcess`, `Message`; the format layer's filter; a test |
| `docs/src/content/docs/deployment/kubernetes.md`, `deploy/helm/data-avalanche/README.md` | 3 | Memory: the warning, once a node |
| `doc/v1.1/README.md` | 3 | the release note |
| `doc/specs/Configuration_Specification.md`, `doc/specs/System-Overview.md` | S-M17e.2 | §6.9, V-141, §9.4.3's `merge_memory_limit`, the full example; the metrics table |
| `crates/data-avalanche-config/src/` (`raw`, `resolved`, `build`, `walk`, `rules/domain`, `registry`, `field_docs`) and `tests/` | 4 | the key under `delta`, `auto` by default; the old path refused |
| `crates/data-avalanche/src/wiring.rs`, `crates/data-avalanche-sink-delta/src/gate.rs`, `xtask/src/config.rs`, `docs/src/content/docs/reference/` | 4 | the new path; the reference regenerated |
| `docs/src/content/docs/` (`configuration/sink.md`, `deployment/kubernetes.md`, `runbooks/alerts.md`), `deploy/`, `test-infra/manual/`, `doc/v1.1/README.md` | 4 | the new path; `auto` the default, `off` 1.1.0's behaviour |
| `crates/data-avalanche/tests/e2e/harness.rs`, `crates/data-avalanche/tests/e2e/streaming.rs` | 5 | `stream_open` asks for a walsender; `a_slot_being_created_is_no_stream` |

## Verification (where the code came from)

**The line as 1.1.0 writes it**, read from a pod of the manual-test setup (M17d's day run,
2026-12-08): `tracing-subscriber`'s JSON format, parsed and written again by `correlated()`
through `serde_json`'s map, so every key is in alphabetical order and the event's fields are
nested:

```json
{"fields":{"message":"lease acquired","owner_epoch":1,"pipeline":"maria-billing"},"level":"INFO","target":"data_avalanche_cluster::controller","timestamp":"2026-12-08T13:32:25.015111Z"}
```

The site's example is the same event as M17e writes it.

**What reads the line** (searched on `b089c79`):
- `logging.rs`'s tests (`fields.message`, `fields.pipeline`);
- the E2E test that logs in JSON (`observability.rs`, its flush filter).

Nothing else parses it. The rest of the E2E suite logs in `compact`, so the smoke test's
`!log.contains("ERROR")` still sees the upper-case level. No script under `test-infra/`,
`deploy/` or `xtask/`, and no page of the site, reads `fields` or an upper-case level. The
runbooks' "a WARN" is prose.

**The code.** Every block below was built and run in a scratch workspace on `b089c79`:
- Step 2: `test result: FAILED. 8 passed; 6 failed`, the six named in the step, each failing as
  it says;
- Step 4: `test result: ok. 14 passed`;
- then `cargo fmt --all --check`, both clippy runs, and `cargo test --workspace`: 1,888 passed;
- the E2E test that reads the lines, with the test containers up: on PostgreSQL 18, 1 passed; on
  MySQL 8.4, 4 of 7 runs passed. The other three failed on
  `a logged flush's ids are a traced flush's`. The two whose message was kept had three logged
  flushes, their ids read from the new keys, and one or two traced flushes, none of them
  logged. Unchanged
  `b089c79` fails the same way, 1 of 5 runs, so the flake predates M17e. Both ran while M17d's
  day run loaded the machine.

**The flake** (Task 2). Each failing run's "traced" flush, looked up in Jaeger, started before
that run did, during the run just before it:

| Failing run (ran) | The flush it saw started | The run before ended |
|---|---|---|
| M17e, run 2 (16:43:27–40) | 16:43:23 | 16:43:24 |
| M17e, run 4 (16:43:58–44:11) | 16:43:54 | 16:43:57 |
| `b089c79`, run 4 (16:46:27–40) | 16:46:22 | 16:46:24 |

The query asks from 5 s before `since`, and the pipeline is `traced` in every run. A flush of
the run before met the wait at once, before this run's flushes reached Jaeger: the failing runs
were the short ones (about 13 s, against 14–19 s). Jaeger keeps a span's
`startTimeUnixNano` as a decimal string. With Task 2's fix, the test ran fifteen times back to
back, ten on MySQL and then five on PostgreSQL: 15 passed. Then `cargo fmt --all --check` and
the E2E clippy run passed.

The diffs were then replayed from this document on `b089c79` (`git apply`, in the task's order),
and the result matched the scratch workspace byte for byte.

**Task 3** (added 2026-12-10). The warning's frequency comes from M17d's second day run (1Gi, three
pods): 450 to 640 lines a pod in the 15 minutes before 03:10Z on 2026-12-10, and the pods' logs
rotated, losing what came before 02:55Z. Its condition and text are deltalake-core 1.1.5's
`datafile/writer.rs` (`share < floor`, the floor four `DEFAULT_TARGET_FILE_SIZE` files); the
module's seven other `warn!` calls are failed multipart uploads and aborts. Built in the scratch
workspace on top of Tasks 1 and 2:
- Step 2: `test result: FAILED. 14 passed; 1 failed`, `left: 3`, `right: 1`;
- Step 4: `test result: ok. 15 passed`;
- then `cargo fmt --all --check`, both clippy runs and `cargo test --workspace`: 1,889 passed.

Its diffs were replayed with `git apply` on Task 2's files, in order, and matched the scratch
workspace byte for byte. No E2E test reads the warning.

**Rebased on M17d** (2026-12-10, D-M17e.5). M17d merged first (#49, `e9fd3b5`), and this branch
was rebased on it; the index's rows were the only conflict. Every diff in this plan was replayed
from the document on the rebased branch, in order: Tasks 1 and 2 and Task 3's code applied as
they were (at new offsets); Task 3's docs did not, M17d having rewritten the lines around the two
Memory passages, so its Step 5 was made again on M17d's text, the same edits. With all three tasks
applied: `cargo fmt --all --check`, both clippy runs and `cargo test --workspace`, 1,909 passed;
`cargo test -p data-avalanche --lib logging`, 15 passed. The counts measured on `b089c79` above
(1,888 and 1,889) are from before M17d's tests.

**Task 4** (added 2026-12-10). Searched on `920de3e`: every file that names
`globals.sink.merge_concurrency`, or calls `off` the default, is in the task's file list; the
pages that name only `merge_concurrency` (the observability page, the alert's test, the metric's
help) still read true. M17d's plan, its index row and the tracker's §81 keep the old name, as
history. The spec's full example gets the `delta` block. Its fixture,
`tests/fixtures/spec_example.yaml`, had drifted from it before this task (no `console`,
`lag_target` or `sink`, M17a's and M17d's; the OTLP port `4317` where the spec has `4318`): it is
the spec's block again, and loads with no warning.
Built in a scratch workspace on `920de3e` (Tasks 1–3 and the review's fixes):
- Step 2: the tests don't build, the four errors in the step;
- Step 4: 191 passed in the config crate, 5 in the wiring's tests;
- then `cargo fmt --all --check`, both clippy runs and `cargo test --workspace`: 1,911 passed (with
  Task 5's files in the tree, which the workspace's tests don't build); `cargo xtask docs --check`
  clean; the packaging test, 12 passed (the chart's copies of the alerts and dashboards); promtool
  `check rules` (`SUCCESS: 24 rules found`) and `test rules` (`SUCCESS`);
- the E2E suite with the test containers up: 69 passed on PostgreSQL 18, 69 on MySQL 8.4, every
  pipeline under `auto`.
The diffs (the spec patch, then Steps 1, 3 and 5) were replayed from this document on `920de3e`
with `git apply`, in order, and matched the scratch workspace byte for byte.

**Task 5** (added 2026-12-10). #50's CI run (`ci`, the integration job's Slice-1 E2E, 68 passed, 1
failed): `a_large_transaction_lands_at_once` saw two commits where it expected one more than it
counted at the start, while every read saw 0 or 50,000 rows; the pipeline's log ended at
`worker started`, and the test took 4 s. The slot is made by `pg_create_logical_replication_slot`
(`source-pg/src/slot.rs`), which holds it, `active`, while it waits for the transactions running,
and `start()` makes the tables after the slot. Built in a scratch workspace on `920de3e`:
- Step 2: `test result: FAILED. 0 passed; 1 failed`, at `the slot waits for the open transaction`:
  today's harness calls a slot being made a stream, the race #50's CI met;
- Step 4: `streaming::`, 4 passed, three runs in a row;
- with Task 4, the E2E suite: 70 passed on PostgreSQL 18 and 70 on MySQL 8.4.

Its two diffs were replayed after Task 4's, in order, and matched the scratch workspace byte for
byte.

## Tasks

### Task 1: The JSON line in order

**Files:**
- Modify: `crates/data-avalanche/src/logging.rs` (`Correlated`'s doc, `correlated()`, a new
  `LINE_KEYS`, the tests)
- Modify: `crates/data-avalanche/tests/e2e/observability.rs`
- Modify: `docs/src/content/docs/deployment/observability.md`,
  `doc/research/Observability_Metrics_and_Tracing.md`, `doc/v1.1/README.md`

**Interfaces:**
- Consumes: `correlated(line: &str, ids: Option<(String, String)>) -> Option<String>`, called by
  `Correlated::format_event` with the line `tracing-subscriber`'s JSON format wrote and the
  span's ids. Its signature and its caller don't change.
- Produces: the line's shape, which the E2E suite and the docs read.

- [ ] **Step 1: The tests**

The tests that read `fields.message` and `fields.pipeline` read them at the top level. The WARN
line's level is `"warn"`. Two tests call `correlated()` directly on lines in the format's own
shape and compare the whole output, which pins the order, the clash and the values. The E2E
filter reads the top level too.

````diff
diff --git a/crates/data-avalanche/src/logging.rs b/crates/data-avalanche/src/logging.rs
index 04ee609..48863c6 100644
--- a/crates/data-avalanche/src/logging.rs
+++ b/crates/data-avalanche/src/logging.rs
@@ -461,7 +461,7 @@ mod tests {
         let after = buf.lines("after");
         assert_eq!(after.len(), 1, "{after:?}");
         let line: serde_json::Value = serde_json::from_str(&after[0]).unwrap();
-        assert_eq!(line["fields"]["message"], "after");
+        assert_eq!(line["message"], "after");
     }
 
     #[test]
@@ -589,8 +589,9 @@ mod tests {
             Some(16),
             "{inside}"
         );
-        assert_eq!(inside["fields"]["pipeline"], "orders");
+        assert_eq!(inside["pipeline"], "orders");
         assert!(buf.lines("informed in the commit").is_empty());
+        assert_eq!(inside["level"], "warn");
     }
 
     fn line(buf: &Buf, what: &str) -> serde_json::Value {
@@ -611,14 +612,14 @@ mod tests {
         let (trace, span) = (inside["trace_id"].as_str(), inside["span_id"].as_str());
         assert_eq!(trace.map(str::len), Some(32), "{inside}");
         assert_eq!(span.map(str::len), Some(16), "{inside}");
-        assert_eq!(inside["fields"]["pipeline"], "orders");
+        assert_eq!(inside["pipeline"], "orders");
         let named = line(&buf, "naming its own");
-        assert_eq!(named["fields"]["pipeline"], "named");
+        assert_eq!(named["pipeline"], "named");
         assert_eq!(named["trace_id"].as_str(), trace, "the same trace");
         assert_ne!(named["span_id"].as_str(), span, "the flush, not the commit");
         let outside = line(&buf, "outside");
         assert!(outside.get("trace_id").is_none(), "{outside}");
-        assert!(outside["fields"].get("pipeline").is_none(), "{outside}");
+        assert!(outside.get("pipeline").is_none(), "{outside}");
     }
 
     /// Without an endpoint nothing is sampled: no ids, but the `pipeline` still.
@@ -628,7 +629,7 @@ mod tests {
         let inside = line(&buf, "in the commit");
         assert!(inside.get("trace_id").is_none(), "{inside}");
         assert!(inside.get("span_id").is_none(), "{inside}");
-        assert_eq!(inside["fields"]["pipeline"], "orders");
+        assert_eq!(inside["pipeline"], "orders");
     }
 
     /// DA-OBS-6: the text logs carry no escape sequences unless they are in colour.
@@ -656,6 +657,35 @@ mod tests {
         }
     }
 
+    /// Observability research §4: a JSON line reads `timestamp`, `level` (in lower case),
+    /// `message`, the event's own fields by name (the spans' `pipeline` among them, a field named
+    /// like a key of the line's own as `field.<name>`), then `target`, `span`, `spans` and the
+    /// ids; values as the format wrote them.
+    #[test]
+    fn a_json_line_reads_timestamp_level_message_then_its_fields() {
+        let line = r#"{"timestamp":"2026-12-08T10:00:00.000000Z","level":"WARN","fields":{"message":"a \"quoted\"\nline ü","zeta":1,"alpha":"a","target":"t","span":"x","big":18446744073709551615,"ratio":0.1},"target":"data_avalanche_sink_delta::sink","span":{"table":"public.a","name":"sink.commit"},"spans":[{"pipeline":"orders","name":"pipeline.flush"},{"table":"public.a","name":"sink.commit"}]}"#;
+        let ids = (
+            "0af7651916cd43dd8448eb211c80319c".to_owned(),
+            "b7ad6b7169203331".to_owned(),
+        );
+        assert_eq!(
+            correlated(line, Some(ids)).unwrap(),
+            r#"{"timestamp":"2026-12-08T10:00:00.000000Z","level":"warn","message":"a \"quoted\"\nline ü","alpha":"a","big":18446744073709551615,"pipeline":"orders","ratio":0.1,"field.span":"x","field.target":"t","zeta":1,"target":"data_avalanche_sink_delta::sink","span":{"name":"sink.commit","table":"public.a"},"spans":[{"name":"pipeline.flush","pipeline":"orders"},{"name":"sink.commit","table":"public.a"}],"trace_id":"0af7651916cd43dd8448eb211c80319c","span_id":"b7ad6b7169203331"}"#
+        );
+    }
+
+    /// An event without a message, outside every span, untraced: no `message`, no `pipeline`,
+    /// no ids; and a line that isn't an object is left to the caller.
+    #[test]
+    fn a_json_line_without_a_message_or_spans_has_neither() {
+        let line = r#"{"timestamp":"t","level":"INFO","fields":{"rows":3},"target":"x"}"#;
+        assert_eq!(
+            correlated(line, None).unwrap(),
+            r#"{"timestamp":"t","level":"info","rows":3,"target":"x"}"#
+        );
+        assert_eq!(correlated("[1]", None), None);
+    }
+
     #[test]
     fn colour_needs_a_terminal_and_no_no_color() {
         use std::ffi::OsStr;
diff --git a/crates/data-avalanche/tests/e2e/observability.rs b/crates/data-avalanche/tests/e2e/observability.rs
index 4ea77c3..dce08bb 100644
--- a/crates/data-avalanche/tests/e2e/observability.rs
+++ b/crates/data-avalanche/tests/e2e/observability.rs
@@ -352,7 +352,7 @@ async fn the_flushes_commits_and_chunks_are_traced_to_the_collector() {
         .log()
         .lines()
         .filter_map(|l| serde_json::from_str::<Value>(l).ok())
-        .filter(|v| v["fields"]["message"] == "flush durable" && v["fields"]["pipeline"] == e.test)
+        .filter(|v| v["message"] == "flush durable" && v["pipeline"] == e.test)
         .filter_map(|v| {
             Some((
                 v["trace_id"].as_str()?.to_ascii_lowercase(),
````

- [ ] **Step 2: Run them to see them fail**

```bash
cargo test -p data-avalanche --lib logging
```

Expected: `test result: FAILED. 8 passed; 6 failed`. The six:
- `a_json_line_reads_timestamp_level_message_then_its_fields` and
  `a_json_line_without_a_message_or_spans_has_neither`: the line comes back as 1.1.0 wrote it
  (`{"fields":{…},"level":"WARN",…}`);
- `a_generation_changes_the_level_and_the_format`: `message` is `Null`;
- `a_warn_level_line_keeps_its_ids_and_its_pipeline`,
  `a_json_line_in_a_sampled_span_carries_its_ids_and_its_pipeline` and
  `without_traces_a_json_line_carries_its_pipeline_but_no_ids`: `pipeline` is `Null`.

- [ ] **Step 3: The line in order**

`correlated()` takes the event's fields out of `fields`, adds the spans' `pipeline` among them
and the ids to the line, and lowers the level. Then it writes the keys in `LINE_KEYS`' order
around the fields, each as `serde_json` writes it.

````diff
diff --git a/crates/data-avalanche/src/logging.rs b/crates/data-avalanche/src/logging.rs
index 48863c6..e0cd5fc 100644
--- a/crates/data-avalanche/src/logging.rs
+++ b/crates/data-avalanche/src/logging.rs
@@ -197,7 +197,8 @@ fn coloured(terminal: bool, no_color: Option<&std::ffi::OsStr>) -> bool {
 
 /// The JSON format, correlated (config §6.6, Observability research §4): a line logged in a
 /// sampled span carries the span's `trace_id` and `span_id`, and one logged in a span with a
-/// `pipeline` field carries it as `fields.pipeline` unless it names its own.
+/// `pipeline` field carries it as `pipeline` unless it names its own; in the order
+/// [`correlated`] writes.
 struct Correlated {
     json: EventFormat<Json>,
     process: Process,
@@ -227,24 +228,65 @@ where
     }
 }
 
-/// `line`, a JSON log line, with the ids and the spans' `pipeline` added; `None` when it isn't
-/// an object.
+/// A JSON line's own keys, in its order: `timestamp` and `level` before the event's fields, the
+/// rest after them. An event's field of one of these names is written `field.<name>`.
+const LINE_KEYS: [&str; 7] = [
+    "timestamp",
+    "level",
+    "target",
+    "span",
+    "spans",
+    "trace_id",
+    "span_id",
+];
+
+/// `line`, a JSON log line as the format writes it, written again: `timestamp`, `level` in lower
+/// case, `message`, the event's other fields by name (the spans' `pipeline` among them), then
+/// `target`, `span`, `spans`, and the ids; `None` when it isn't an object.
 fn correlated(line: &str, ids: Option<(String, String)>) -> Option<String> {
     let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(line) else {
         return None;
     };
+    let mut fields = match map.remove("fields") {
+        Some(Value::Object(fields)) => fields,
+        _ => serde_json::Map::new(),
+    };
     let pipeline = map
         .get("spans")
         .and_then(Value::as_array)
         .and_then(|spans| spans.iter().rev().find_map(|s| s.get("pipeline")).cloned());
-    if let (Some(pipeline), Some(Value::Object(fields))) = (pipeline, map.get_mut("fields")) {
+    if let Some(pipeline) = pipeline {
         fields.entry("pipeline").or_insert(pipeline);
     }
     if let Some((trace, span)) = ids {
         map.insert("trace_id".to_owned(), trace.into());
         map.insert("span_id".to_owned(), span.into());
     }
-    Some(Value::Object(map).to_string())
+    if let Some(Value::String(level)) = map.get_mut("level") {
+        level.make_ascii_lowercase();
+    }
+    let mut out: Vec<(String, Value)> = Vec::new();
+    for key in &LINE_KEYS[..2] {
+        out.extend(map.remove(*key).map(|v| ((*key).to_owned(), v)));
+    }
+    out.extend(fields.remove("message").map(|v| ("message".to_owned(), v)));
+    for (name, value) in fields {
+        let key = if LINE_KEYS.contains(&name.as_str()) {
+            format!("field.{name}")
+        } else {
+            name
+        };
+        out.push((key, value));
+    }
+    for key in &LINE_KEYS[2..] {
+        out.extend(map.remove(*key).map(|v| ((*key).to_owned(), v)));
+    }
+    out.extend(map);
+    let entries: Vec<String> = out
+        .into_iter()
+        .map(|(key, value)| format!("{}:{value}", Value::String(key)))
+        .collect();
+    Some(format!("{{{}}}", entries.join(",")))
 }
 
 /// Installs the process's dispatch; logs go to stderr, in colour on a terminal.
````

- [ ] **Step 4: Run them to see them pass**

```bash
cargo test -p data-avalanche --lib logging
```

Expected: `test result: ok. 14 passed; 0 failed`.

- [ ] **Step 5: The docs**

The site's "The log" gets the line's shape and an example (a real line from the manual-test
setup, as M17e writes it). Research §4's `fields.pipeline` becomes `pipeline`, and §4 records the
shape and what 1.1.0 wrote. The release note goes in `doc/v1.1/README.md`'s "For the 1.1.1
release notes".

````diff
diff --git a/doc/research/Observability_Metrics_and_Tracing.md b/doc/research/Observability_Metrics_and_Tracing.md
index 795be31..6151dca 100644
--- a/doc/research/Observability_Metrics_and_Tracing.md
+++ b/doc/research/Observability_Metrics_and_Tracing.md
@@ -1,5 +1,5 @@
 ---
-updated: 2026-11-19
+updated: 2026-12-08
 domain: Architecture
 tags: [observability, metrics, prometheus, tracing, otlp, logs, correlation, cardinality, cdc, chart-history, console]
 resolves: [G-33, G-32]
@@ -159,9 +159,14 @@ trace backend.
 **As built (M10, D-M10.13, D-M10.14):**
 - A JSON line logged in a sampled span carries `trace_id` (32 hex digits) and `span_id` (16) at the
   top level. A span that wasn't sampled gives no ids.
-- A line logged in a span with a `pipeline` field carries it as `fields.pipeline`, unless the event
+- A line logged in a span with a `pipeline` field carries it as `pipeline`, unless the event
   names its own. The controller's lines name the pipeline already; a library's line inside a
   commit gets it from the span.
+- **The line's shape (M17e, 1.1.1):** `timestamp`, `level` in lower case, `message`, the event's
+  own fields by name, then `target`, `span`, `spans`, `trace_id`, `span_id`; the fields are no
+  longer nested under `fields`. A field named like one of the line's own keys is written
+  `field.<name>`. 1.1.0 wrote `{"fields":{"message":…},"level":"INFO",…}`, its keys in
+  alphabetical order.
 - The formatter reads the ids through the process's dispatch, held weakly, because inside an event
   a scoped dispatch isn't the current one.
 - The text formats are in colour only when stderr is a terminal and `NO_COLOR` is unset or empty
diff --git a/doc/v1.1/README.md b/doc/v1.1/README.md
index bff5548..fcf78c6 100644
--- a/doc/v1.1/README.md
+++ b/doc/v1.1/README.md
@@ -110,3 +110,7 @@ Collected as the milestones land, for the release's notes.
 - **An API time past 9999-12-30T22:00Z is refused** (M17c): `until` or `since` at the very end of
   year 9999 is now a 400, where 1.1.0 read it (and the history clamped `until` to now); and a time
   before year 0000 is a 400, as it was.
+- **A JSON log line has its fields at the top level** (M17e): `timestamp`, `level`, `message`,
+  the event's fields by name, then `target`, the spans and the trace ids; the level in lower case.
+  A log query on `fields.message`, `fields.pipeline` or `"level":"INFO"` reads `message`,
+  `pipeline` and `"level":"info"` instead. `compact` and `pretty` are unchanged.
diff --git a/docs/src/content/docs/deployment/observability.md b/docs/src/content/docs/deployment/observability.md
index 980e3f9..072cffb 100644
--- a/docs/src/content/docs/deployment/observability.md
+++ b/docs/src/content/docs/deployment/observability.md
@@ -221,6 +221,16 @@ To stderr, as `globals.log.format`: `json` (one object a line), `compact` or `pr
 `globals.log.level`, a level or a filter such as `info,data_avalanche_pipeline=debug`. Both apply
 on reload, and `--log-level` / `--log-format` override them. A log line never carries a secret.
 
+A JSON line reads `timestamp`, `level` (`trace`, `debug`, `info`, `warn` or `error`), `message`,
+then the event's own fields by name, then `target` (the module that logged it), `span` and
+`spans` (the span it was logged in and those around it, when there are any) and the trace ids
+(below). A line logged inside a pipeline's work carries `pipeline`. A field named like one of the
+line's own keys is written `field.<name>`.
+
+```json
+{"timestamp":"2026-12-08T13:32:25.015111Z","level":"info","message":"lease acquired","owner_epoch":1,"pipeline":"maria-billing","target":"data_avalanche_cluster::controller"}
+```
+
 ## Traces
 
 With `globals.tracing.otlp_endpoint` set, a node sends spans over OTLP/HTTP (protobuf) to
````

- [ ] **Step 6: The gates and the E2E test that reads the lines**

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

Then, with the test containers up (`test-infra/up.sh`), on both sources:

```bash
DATA_AVALANCHE_IT=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 observability::the_flushes_commits_and_chunks_are_traced_to_the_collector
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 observability::the_flushes_commits_and_chunks_are_traced_to_the_collector
```

Expected: everything passes; the E2E test `1 passed` on each. Run within a few seconds of an
earlier run, it can fail on `a logged flush's ids are a traced flush's`: that is Task 2's flake,
so rerun it after a pause.

- [ ] **Step 7: Commit**

```bash
git add crates/data-avalanche/src/logging.rs crates/data-avalanche/tests/e2e/observability.rs docs/src/content/docs/deployment/observability.md doc/research/Observability_Metrics_and_Tracing.md doc/v1.1/README.md
git commit -m "feat(data-avalanche): a JSON log line in order: timestamp, level, message, its fields"
```

### Task 2: The tracing E2E test takes only its own run's spans

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/observability.rs` (`traced()`)

**Interfaces:**
- Consumes: `traced(operation: &str, since: Timestamp) -> Vec<Span>`, whose two callers in
  `the_flushes_commits_and_chunks_are_traced_to_the_collector` (the flush's wait, the chunk's
  wait) pass the time taken just before the binary starts. Neither signature changes.
- Produces: nothing new.

- [ ] **Step 1: See it fail**

Run the test back to back, so that each run starts within 5 s of the last one's flushes:

```bash
for i in 1 2 3 4 5; do DATA_AVALANCHE_IT=1 DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 observability::the_flushes_commits_and_chunks_are_traced_to_the_collector 2>&1 | grep -E 'test result|traced \['; done
```

Expected: some runs fail on `a logged flush's ids are a traced flush's` (measured: 3 of 7 on
MySQL, see Verification). It's a race, so a set of five can also pass; the test is the fix's
reason, not its proof.

- [ ] **Step 2: The fix**

`traced()` skips each span whose `startTimeUnixNano` is before `since`. A span with no start
time, or one that doesn't parse, is skipped too.

````diff
diff --git a/crates/data-avalanche/tests/e2e/observability.rs b/crates/data-avalanche/tests/e2e/observability.rs
index dce08bb..74a04f1 100644
--- a/crates/data-avalanche/tests/e2e/observability.rs
+++ b/crates/data-avalanche/tests/e2e/observability.rs
@@ -228,7 +228,9 @@ async fn get(path: &str) -> Option<String> {
 }
 
 /// The spans of the traces of `operation` that started since `since` (`GET /api/v3/traces`);
-/// none when Jaeger has none, or doesn't answer within 5 s.
+/// none when Jaeger has none, or doesn't answer within 5 s. Jaeger outlives a run, and its query
+/// counts whole seconds (so it's asked from 5 s before): a span that started before `since`, an
+/// earlier run's of the same pipeline, is left out.
 async fn traced(operation: &str, since: Timestamp) -> Vec<Span> {
     let at = |t: Timestamp| t.strftime("%Y-%m-%dT%H:%M:%SZ").to_string();
     let path = format!(
@@ -254,6 +256,12 @@ async fn traced(operation: &str, since: Timestamp) -> Vec<Span> {
         let resource = attributes(&rs["resource"]["attributes"]);
         for ss in rs["scopeSpans"].as_array().into_iter().flatten() {
             for s in ss["spans"].as_array().into_iter().flatten() {
+                let started = s["startTimeUnixNano"]
+                    .as_str()
+                    .and_then(|n| n.parse::<i128>().ok());
+                if started.is_none_or(|n| n < since.as_nanosecond()) {
+                    continue;
+                }
                 spans.push(Span {
                     trace: s["traceId"].as_str().unwrap_or_default().to_owned(),
                     id: s["spanId"].as_str().unwrap_or_default().to_owned(),
````

- [ ] **Step 3: Run it back to back**

```bash
for src in mysql mysql mysql mysql mysql mysql mysql mysql mysql mysql postgres postgres postgres postgres postgres; do
  if [ $src = mysql ]; then export DATA_AVALANCHE_E2E_SOURCE=mysql; else unset DATA_AVALANCHE_E2E_SOURCE; fi
  DATA_AVALANCHE_IT=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1 observability::the_flushes_commits_and_chunks_are_traced_to_the_collector 2>&1 | grep 'test result'
done
```

Expected: `test result: ok. 1 passed` fifteen times.

- [ ] **Step 4: The gates**

```bash
cargo fmt --all --check
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
```

Expected: both pass. The file is in the E2E target only, so the workspace's own clippy and tests
don't build it.

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche/tests/e2e/observability.rs
git commit -m "test(e2e): the tracing test takes only the spans of its own run"
```

### Task 3: delta-rs's upload-budget warning, once a node

**Files:**
- Modify: `crates/data-avalanche/src/logging.rs` (`ONCE`, `OnceAProcess`, `Message`; the format
  layer's filter in `build()`; a test)
- Modify: `docs/src/content/docs/deployment/kubernetes.md` and `deploy/helm/data-avalanche/README.md`
  (Memory: the warning once), `doc/v1.1/README.md` (the release note)

**Interfaces:**
- Consumes: `build(log, node, args, writer, ansi) -> Result<(Dispatch, Logger), String>`, whose
  format layer is filtered by `spans_kept().or(filter_layer)`; the tests' `Buf`, `log()` and
  `args()`; `Logger::apply`.
- Produces: nothing public. The format layer's filter becomes
  `spans_kept().or(filter_layer).and(OnceAProcess::default())`; the traces' layer is unchanged.

- [ ] **Step 1: The test**

The warning twice, a generation's change, then once more; and another warning of the same module,
before and after. The log keeps the first budget warning and both others.

````diff
diff --git a/crates/data-avalanche/src/logging.rs b/crates/data-avalanche/src/logging.rs
index e0cd5fc..1ba546e 100644
--- a/crates/data-avalanche/src/logging.rs
+++ b/crates/data-avalanche/src/logging.rs
@@ -532,6 +532,46 @@ mod tests {
         );
     }
 
+    /// deltalake-core 1.1 warns that it raised its upload budget on every commit under a ~1.6Gi
+    /// memory limit (D-M17e.8): the log keeps the first, through a generation's change too, and
+    /// the module's other warnings every time.
+    #[test]
+    fn delta_rs_s_upload_budget_warning_is_logged_once() {
+        let buf = Buf::default();
+        let (dispatch, logger) = build(
+            &log("info", LogFormat::Json),
+            "n1",
+            &args(None, None),
+            buf.clone(),
+            false,
+        )
+        .unwrap();
+        let budget = || {
+            tracing::warn!(
+                target: "deltalake_core::datafile::writer",
+                "target file size is large for the memory available; raising the upload budget \
+                 to {} bytes so more than one upload can be in flight",
+                419_430_400
+            );
+        };
+        let abort = || {
+            tracing::warn!(
+                target: "deltalake_core::datafile::writer",
+                "failed to abort an in-progress multipart upload: gone"
+            );
+        };
+        tracing::dispatcher::with_default(&dispatch, || {
+            budget();
+            budget();
+            abort();
+            logger.apply(&log("info", LogFormat::Compact));
+            budget();
+            abort();
+        });
+        assert_eq!(buf.lines("raising the upload budget").len(), 1);
+        assert_eq!(buf.lines("multipart upload").len(), 2);
+    }
+
     /// The traces take the pipeline's spans once an endpoint is set, whatever the log level:
     /// none before it, and none of the libraries'.
     #[test]
````

- [ ] **Step 2: Run it to see it fail**

```bash
cargo test -p data-avalanche --lib logging
```

Expected: `test result: FAILED. 14 passed; 1 failed`, the new test on its first assert
(`left: 3`, `right: 1`): every budget warning is written.

- [ ] **Step 3: The filter**

`OnceAProcess` is a per-layer filter beside the level's: it passes every metadata, and of the
events from `deltalake_core::datafile::writer` whose message starts with `ONCE`'s text, only the
first. Its flag lives in the format layer's filter, which a generation's change doesn't replace
(it reloads the `EnvFilter` inside), so "once" holds for the process. A level that hides warnings
doesn't spend the one: `tracing-subscriber`'s `Filtered` asks a filter's `event_enabled` only for an
event its `enabled` let through, so a hidden event never reaches `OnceAProcess`.

````diff
diff --git a/crates/data-avalanche/src/logging.rs b/crates/data-avalanche/src/logging.rs
index 1ba546e..22c5f89 100644
--- a/crates/data-avalanche/src/logging.rs
+++ b/crates/data-avalanche/src/logging.rs
@@ -3,17 +3,19 @@
 //! (D-M10.6). The log level filters the log alone: the traces' layer has a filter of its own,
 //! which passes the pipeline's spans while an endpoint is set and nothing otherwise.
 
+use std::sync::atomic::{AtomicBool, Ordering};
 use std::sync::{Arc, Mutex, OnceLock, PoisonError};
 
 use data_avalanche_config::{Log, LogFormat, Tracing};
 use data_avalanche_telemetry::{Traces, shown, trace_ids};
 use serde_json::Value;
 use tracing::dispatcher::WeakDispatch;
-use tracing::{Dispatch, Event, Level, Subscriber};
+use tracing::field::{Field, Visit};
+use tracing::{Dispatch, Event, Level, Metadata, Subscriber};
 use tracing_subscriber::filter::{FilterExt as _, LevelFilter, Targets, filter_fn};
 use tracing_subscriber::fmt::format::{Format as EventFormat, Json, Writer};
 use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields, MakeWriter};
-use tracing_subscriber::layer::SubscriberExt;
+use tracing_subscriber::layer::{Context, Filter, SubscriberExt};
 use tracing_subscriber::registry::LookupSpan;
 use tracing_subscriber::{EnvFilter, Layer, Registry, reload};
 
@@ -119,6 +121,51 @@ fn spans_kept<S>() -> impl tracing_subscriber::layer::Filter<S> {
     })
 }
 
+/// deltalake-core 1.1's warning that it raised its upload budget: it comes on every commit when
+/// a quarter of the memory limit is under four of its 100 MiB files (about 1.6Gi), and the log
+/// keeps the first of them (D-M17e.8). Its target and the start of its message.
+const ONCE: (&str, &str) = (
+    "deltalake_core::datafile::writer",
+    "target file size is large for the memory available",
+);
+
+/// [`ONCE`]'s warning written once a process, every other event as the level says.
+#[derive(Debug, Default)]
+struct OnceAProcess(AtomicBool);
+
+impl<S> Filter<S> for OnceAProcess {
+    fn enabled(&self, _: &Metadata<'_>, _: &Context<'_, S>) -> bool {
+        true
+    }
+
+    fn event_enabled(&self, event: &Event<'_>, _: &Context<'_, S>) -> bool {
+        if event.metadata().target() != ONCE.0 {
+            return true;
+        }
+        let mut message = Message::default();
+        event.record(&mut message);
+        !message.0.starts_with(ONCE.1) || !self.0.swap(true, Ordering::Relaxed)
+    }
+}
+
+/// An event's `message`, as text.
+#[derive(Default)]
+struct Message(String);
+
+impl Visit for Message {
+    fn record_str(&mut self, field: &Field, value: &str) {
+        if field.name() == "message" {
+            value.clone_into(&mut self.0);
+        }
+    }
+
+    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
+        if field.name() == "message" {
+            self.0 = format!("{value:?}");
+        }
+    }
+}
+
 /// The process's dispatch, once built: the JSON format reads a span's trace ids through it.
 /// Inside an event a scoped dispatch isn't the current one any more, so it is held, weakly.
 type Process = Arc<OnceLock<WeakDispatch>>;
@@ -167,7 +214,9 @@ where
     let traces = Arc::new(Traces::new(node));
     let (spans_filter, spans) = reload::Layer::new(Targets::new());
     let layers: Vec<Format> = vec![
-        Box::new(format_layer.with_filter(spans_kept().or(filter_layer))),
+        Box::new(
+            format_layer.with_filter(spans_kept().or(filter_layer).and(OnceAProcess::default())),
+        ),
         Box::new(traces.layer().with_filter(spans_filter)),
     ];
     let dispatch = Dispatch::new(tracing_subscriber::registry().with(layers));
````

- [ ] **Step 4: Run it to see it pass**

```bash
cargo test -p data-avalanche --lib logging
```

Expected: `test result: ok. 15 passed`.

- [ ] **Step 5: The docs**

````diff
diff --git a/deploy/helm/data-avalanche/README.md b/deploy/helm/data-avalanche/README.md
index 5de047b..c810924 100644
--- a/deploy/helm/data-avalanche/README.md
+++ b/deploy/helm/data-avalanche/README.md
@@ -145,8 +145,8 @@ test of three pipelines of four 200,000-row tables, a process held about 3 GiB w
 
 Keep the limit at 2Gi, the default, or more. delta-rs sets aside a quarter of the pod's memory
 limit for files still uploading, and at least 400 MiB (four of its 100 MiB target files). Under
-about 1.6Gi it raises the budget to that floor anyway and logs `target file size is large for the
-memory available` on every commit.
+about 1.6Gi it raises the budget to that floor anyway, on every commit, and warns `target file size
+is large for the memory available`, which a node logs once.
 
 Measured on the manual-test setup (`test-infra/manual/`: k3s, three pods, nine pipelines of four
 tables each, about 500 changes a second):
diff --git a/doc/v1.1/README.md b/doc/v1.1/README.md
index 75af773..2b42821 100644
--- a/doc/v1.1/README.md
+++ b/doc/v1.1/README.md
@@ -129,3 +129,7 @@ Collected as the milestones land, for the release's notes.
   the event's fields by name, then `target`, the spans and the trace ids; the level in lower case.
   A log query on `fields.message`, `fields.pipeline` or `"level":"INFO"` reads `message`,
   `pipeline` and `"level":"info"` instead. `compact` and `pretty` are unchanged.
+- **delta-rs's upload-budget warning, once a node** (M17e): under a memory limit of about 1.6Gi,
+  `target file size is large for the memory available` came on every commit (450 to 640 lines a
+  pod in 15 minutes at 1Gi); a node now logs the first, in every format and at every level that
+  shows warnings. delta-rs's other warnings are unchanged.
diff --git a/docs/src/content/docs/deployment/kubernetes.md b/docs/src/content/docs/deployment/kubernetes.md
index 4799d7a..eb5bcb3 100644
--- a/docs/src/content/docs/deployment/kubernetes.md
+++ b/docs/src/content/docs/deployment/kubernetes.md
@@ -87,8 +87,9 @@ test of three pipelines of four 200,000-row tables, a process held about 3 GiB w
 600 MiB with jemalloc.
 
 Keep the chart's 2Gi limit or more. delta-rs sets aside a quarter of the limit for files still
-uploading, at least 400 MiB; under about 1.6Gi it logs `target file size is large for the memory
-available` on every commit. On a test cluster with 200,000-row tables, pods at a 1Gi limit were
+uploading, at least 400 MiB; under about 1.6Gi it raises the budget to that floor on every commit
+and warns `target file size is large for the memory available`, which a node logs once. On a test
+cluster with 200,000-row tables, pods at a 1Gi limit were
 OOMKilled within about 15 minutes, and each kill moved its pipelines onto pods that then ran out
 in turn; with 20,000-row tables and 2Gi they held 250–370 MiB. With jemalloc and
 `merge_concurrency: auto`, pods at a 1Gi limit ran a day without a restart, at 150–390 MiB resident
````

- [ ] **Step 6: The gates**

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

Expected: all pass (measured: 1,909 passed, on M17d's `main`).

- [ ] **Step 7: Commit**

```bash
git add crates/data-avalanche/src/logging.rs docs/src/content/docs/deployment/kubernetes.md deploy/helm/data-avalanche/README.md doc/v1.1/README.md
git commit -m "fix(data-avalanche): delta-rs's upload-budget warning, once a node"
```

### Task 4: `globals.sink.delta.merge_concurrency`, `auto` by default

**Files:**
- Modify: `crates/data-avalanche-config/src/raw.rs`, `resolved.rs`, `build.rs`, `walk.rs`,
  `rules/domain.rs`, `registry.rs`, `field_docs.rs` (the key under `delta`, its default)
- Modify: `crates/data-avalanche/src/wiring.rs` (the new path; the reload test starts from
  `auto` and also sets `off`), `crates/data-avalanche-sink-delta/src/gate.rs` (its doc comment),
  `xtask/src/config.rs` (the reference's block is `globals.sink.delta`)
- Regenerate (`cargo xtask docs`): `docs/src/content/docs/reference/configuration.md`,
  `docs/src/content/docs/reference/validation-rules.md`
- Test: `crates/data-avalanche-config/tests/load.rs`, `tests/diff.rs`, `tests/rules/domain.rs`;
  `tests/fixtures/spec_example.yaml` (the spec's full example again, as S-M17e.2 leaves it)
- Modify (docs): `docs/src/content/docs/configuration/sink.md`, `deployment/kubernetes.md`,
  `runbooks/alerts.md`; `deploy/helm/data-avalanche/README.md`; `deploy/prometheus/alerts.yaml`
  and the chart's copy (a comment); the four dashboards (the wait panels' descriptions);
  `doc/v1.1/README.md` (the release note); `test-infra/manual/config.yaml` (its
  `merge_concurrency: auto` line goes, the default now) and `values.yaml` (a comment)

**Interfaces:**
- Consumes: M17d's `MergeConcurrency { Off, Count(u32), Auto }`, `GlobalSink`,
  `Factory::new(&Globals)`, `Factory::reload(&Globals)`, `merge_limit(MergeConcurrency) -> MergeLimit`.
- Produces: `GlobalSink { pub delta: GlobalDelta }` and `GlobalDelta { pub merge_concurrency:
  MergeConcurrency }` (exported at the crate root through `pub use resolved::*`);
  `MergeConcurrency::default()` is `Auto`. The key's path is
  `globals.sink.delta.merge_concurrency`, a reload applies it (`globals.sink` is R in
  `mutability.rs`, unchanged); `globals.sink.merge_concurrency` is refused as an unknown field.

- [ ] **Step 1: The tests**

The default is `auto`; the key's paths are under `delta`; `globals.sink.merge_concurrency` is
refused (`the_merge_limit_is_under_delta`). The diff test sets `2`, since `auto` is no change now.
The fixture of the spec's full example is the spec's again, from `config_version` on (Oleksii,
2026-12-10: "spec example should be extended as well"): it gains the lines M17a and M17d gave the
spec (`console`, `lag_target`, `sink`) and the OTLP port the spec has, `4318`; and
`spec_example_resolves` reads them.

````diff
diff --git a/crates/data-avalanche-config/tests/diff.rs b/crates/data-avalanche-config/tests/diff.rs
index 64972e4..28ed1e9 100644
--- a/crates/data-avalanche-config/tests/diff.rs
+++ b/crates/data-avalanche-config/tests/diff.rs
@@ -92,7 +92,7 @@ fn a_threshold_change_applies_in_place() {
 fn a_merge_concurrency_change_applies_in_place() {
     let new = MINIMAL.replace(
         "state: { bucket: app-state }",
-        "state: { bucket: app-state }\n  sink: { merge_concurrency: auto }",
+        "state: { bucket: app-state }\n  sink: { delta: { merge_concurrency: 2 } }",
     );
     let d = diff(&load(MINIMAL), &load(&new), &unknown);
     assert!(!d.is_rejected());
@@ -101,7 +101,10 @@ fn a_merge_concurrency_change_applies_in_place() {
         .iter()
         .map(|g| (g.path.as_str(), g.class))
         .collect();
-    assert_eq!(globals, [("globals.sink.merge_concurrency", Mutability::R)]);
+    assert_eq!(
+        globals,
+        [("globals.sink.delta.merge_concurrency", Mutability::R)]
+    );
     assert!(d.pipelines.is_empty(), "{:#?}", d.pipelines);
 }
 
diff --git a/crates/data-avalanche-config/tests/fixtures/spec_example.yaml b/crates/data-avalanche-config/tests/fixtures/spec_example.yaml
index b758451..6b8d533 100644
--- a/crates/data-avalanche-config/tests/fixtures/spec_example.yaml
+++ b/crates/data-avalanche-config/tests/fixtures/spec_example.yaml
@@ -36,10 +36,21 @@ globals:
       probe_timeout: 500ms
       push_pull_interval: 30s
   tracing:
-    otlp_endpoint: http://otel-collector.observability:4317
+    otlp_endpoint: http://otel-collector.observability:4318
     sample_ratio: 0.05
+  console:
+    enabled: true                              # off by default; served under /ui/
+    # no session_key: with auth jwt the console has no sessions (the proxy sends a token on every request)
+    prometheus:
+      url: https://prometheus.observability:9090
+      extra_labels: { cluster: prod-eu }
+    attention: { wal_share: 0.6, paused_for: 2h }  # the rest at their defaults (§6.8)
+  sink:
+    delta:
+      merge_concurrency: 4                     # auto (default): half the node's memory | 1–1024 | off (§6.9)
 
 defaults:
+  lag_target: 60s                              # each pipeline's; a pipeline may set its own (§9.8)
   source:
     type: postgres
     port: 5432
diff --git a/crates/data-avalanche-config/tests/load.rs b/crates/data-avalanche-config/tests/load.rs
index 9a0f0d5..00b049a 100644
--- a/crates/data-avalanche-config/tests/load.rs
+++ b/crates/data-avalanche-config/tests/load.rs
@@ -26,6 +26,20 @@ fn spec_example_resolves() {
     assert_eq!(cluster.discovery, Discovery::Dns);
     assert_eq!(cluster.memberlist.join_members.len(), 1);
     assert_eq!(cfg.globals.tracing.sample_ratio, 0.05);
+    let console = &cfg.globals.console;
+    assert!(console.enabled);
+    assert!(console.prometheus.is_some());
+    assert_eq!(console.attention.wal_share, 0.6);
+    assert_eq!(console.attention.paused_for, Duration::from_secs(2 * 3600));
+    assert_eq!(
+        cfg.globals.sink.delta.merge_concurrency,
+        MergeConcurrency::Count(4)
+    );
+    assert!(
+        cfg.pipelines
+            .values()
+            .all(|p| p.lag_target == Duration::from_secs(60))
+    );
     assert_eq!(
         cfg.pipelines.keys().collect::<Vec<_>>(),
         ["events_mysql", "orders_pg"]
@@ -157,9 +171,11 @@ fn applies_spec_defaults() {
     assert_eq!(
         g.sink,
         GlobalSink {
-            merge_concurrency: MergeConcurrency::Off
+            delta: GlobalDelta {
+                merge_concurrency: MergeConcurrency::Auto
+            }
         },
-        "config §6.9's default: no limit on a node's MERGEs"
+        "config §6.9's default: a node's MERGEs as many as half its memory holds"
     );
     let p = &cfg.pipelines["orders"];
     assert_eq!(p.source.ssl_mode, SslMode::Require);
@@ -292,14 +308,16 @@ fn a_mysql_server_id_and_heartbeat_resolve() {
     assert_eq!(set.heartbeat, Duration::from_secs(5));
 }
 
-/// `globals.sink.merge_concurrency` (§6.9) is `off`, a number or `auto`; anything else is no
-/// value of it, and names the three.
+/// `globals.sink.delta.merge_concurrency` (§6.9) is `off`, a number or `auto`; anything else is
+/// no value of it, and names the three.
 #[test]
 fn merge_concurrency_is_off_a_number_or_auto() {
     let with = |v: &str| {
         MINIMAL.replace(
             "state: { bucket: app-state }",
-            &format!("state: {{ bucket: app-state }}\n  sink: {{ merge_concurrency: {v} }}"),
+            &format!(
+                "state: {{ bucket: app-state }}\n  sink: {{ delta: {{ merge_concurrency: {v} }} }}"
+            ),
         )
     };
     for (written, read) in [
@@ -311,7 +329,7 @@ fn merge_concurrency_is_off_a_number_or_auto() {
         let loaded = load_str(&with(written), &env(&[("PW", "pw")]), &fp_key())
             .unwrap_or_else(|r| panic!("{written}: {r:#?}"));
         assert_eq!(
-            loaded.config.globals.sink.merge_concurrency, read,
+            loaded.config.globals.sink.delta.merge_concurrency, read,
             "{written}"
         );
     }
@@ -319,7 +337,7 @@ fn merge_concurrency_is_off_a_number_or_auto() {
         let report = load_str(&with(written), &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
         let d = report
             .iter()
-            .find(|d| d.path == "globals.sink.merge_concurrency")
+            .find(|d| d.path == "globals.sink.delta.merge_concurrency")
             .unwrap_or_else(|| panic!("{written}: {report:#?}"));
         assert!(
             d.message.contains("off, auto or a number of MERGEs"),
@@ -329,6 +347,23 @@ fn merge_concurrency_is_off_a_number_or_auto() {
     }
 }
 
+/// A node's MERGE limit is Delta's (§6.9): `globals.sink.merge_concurrency`, beside `delta`, is no
+/// key.
+#[test]
+fn the_merge_limit_is_under_delta() {
+    let yaml = MINIMAL.replace(
+        "state: { bucket: app-state }",
+        "state: { bucket: app-state }\n  sink: { merge_concurrency: 2 }",
+    );
+    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
+    assert!(
+        report.iter().any(|d| d.rule == "PARSE"
+            && d.message
+                .contains("unknown field `merge_concurrency`, expected one of delta")),
+        "{report:#?}"
+    );
+}
+
 #[test]
 fn a_merge_memory_limit_resolves_to_bytes() {
     let yaml = MINIMAL.replace("delta: {}", "delta: { merge_memory_limit: 256MiB }");
diff --git a/crates/data-avalanche-config/tests/rules/domain.rs b/crates/data-avalanche-config/tests/rules/domain.rs
index 4e16412..5aab892 100644
--- a/crates/data-avalanche-config/tests/rules/domain.rs
+++ b/crates/data-avalanche-config/tests/rules/domain.rs
@@ -558,22 +558,22 @@ pub fn cases() -> Vec<Case> {
             pg_delta().set("/defaults/lag_target", json!("24h"))
         }),
         case("V-141", Error, "no MERGE at a time", || {
-            pg_delta().set("/globals/sink/merge_concurrency", json!(0))
+            pg_delta().set("/globals/sink/delta/merge_concurrency", json!(0))
         }),
         case("V-141", Error, "1025 MERGEs at a time", || {
-            pg_delta().set("/globals/sink/merge_concurrency", json!(1025))
+            pg_delta().set("/globals/sink/delta/merge_concurrency", json!(1025))
         }),
         case("V-141", Silent, "one MERGE at a time", || {
-            pg_delta().set("/globals/sink/merge_concurrency", json!(1))
+            pg_delta().set("/globals/sink/delta/merge_concurrency", json!(1))
         }),
         case("V-141", Silent, "1024 MERGEs at a time", || {
-            pg_delta().set("/globals/sink/merge_concurrency", json!(1024))
+            pg_delta().set("/globals/sink/delta/merge_concurrency", json!(1024))
         }),
         case("V-141", Silent, "auto", || {
-            pg_delta().set("/globals/sink/merge_concurrency", json!("auto"))
+            pg_delta().set("/globals/sink/delta/merge_concurrency", json!("auto"))
         }),
         case("V-141", Silent, "off", || {
-            pg_delta().set("/globals/sink/merge_concurrency", json!("off"))
+            pg_delta().set("/globals/sink/delta/merge_concurrency", json!("off"))
         }),
         case("V-132", Silent, "the bounds", || {
             pg_delta().set("/globals/console", json!({"session_ttl": "7d", "history": {"retention": "1h"}, "events": {"retention": "400d"}}))
````

- [ ] **Step 2: Run them to see them fail**

```bash
cargo test -p data-avalanche-config
```

Expected: the tests don't build: `` error[E0422]: cannot find struct, variant or union type `GlobalDelta` ``, `` error[E0560]: struct `GlobalSink` has no field named `delta` `` and, twice, `` error[E0609]: no field `delta` on type `GlobalSink` ``, in `tests/load.rs`.

- [ ] **Step 3: The key under `delta`**

`RawGlobalSink` holds `delta: Option<RawGlobalDelta>`, and `RawGlobalDelta` the key, both
`deny_unknown_fields`, so a key beside `delta` is a parse error. `build.rs` defaults the key to
`Auto` at `globals.sink.delta`; V-141's path follows. The wiring's reload test starts from the
new default and sets `off` too, which nothing else maps now. Then `cargo xtask docs` writes the
two reference pages from `field_docs.rs` and the renamed block.

````diff
diff --git a/crates/data-avalanche-config/src/build.rs b/crates/data-avalanche-config/src/build.rs
index 8cab1bf..8f67d89 100644
--- a/crates/data-avalanche-config/src/build.rs
+++ b/crates/data-avalanche-config/src/build.rs
@@ -471,13 +471,13 @@ fn globals(g: &RawGlobals, ctx: &mut Ctx) -> Option<Globals> {
         &at.key("console"),
         ctx,
     );
-    let sink = g.sink.clone().unwrap_or_default();
+    let delta = g.sink.clone().unwrap_or_default().delta.unwrap_or_default();
     let merge_concurrency = or(
         ctx,
-        &sink.merge_concurrency,
-        &at.key("sink"),
+        &delta.merge_concurrency,
+        &at.key("sink").key("delta"),
         "merge_concurrency",
-        MergeConcurrency::Off,
+        MergeConcurrency::Auto,
     );
     Some(Globals {
         cloud: cloud?,
@@ -501,7 +501,9 @@ fn globals(g: &RawGlobals, ctx: &mut Ctx) -> Option<Globals> {
         },
         console: console?,
         sink: GlobalSink {
-            merge_concurrency: merge_concurrency?,
+            delta: GlobalDelta {
+                merge_concurrency: merge_concurrency?,
+            },
         },
     })
 }
diff --git a/crates/data-avalanche-config/src/field_docs.rs b/crates/data-avalanche-config/src/field_docs.rs
index 03fe800..bf9e7a8 100644
--- a/crates/data-avalanche-config/src/field_docs.rs
+++ b/crates/data-avalanche-config/src/field_docs.rs
@@ -434,9 +434,9 @@ pub const FIELD_DOCS: &[FieldDoc] = &[
         "A removed pipeline whose teardown is still pending this long needs attention; 30 seconds to 1 hour (V-139).",
     ),
     f(
-        "globals.sink.merge_concurrency",
-        Value("off"),
-        "How many Delta MERGEs this node runs at once, across all its pipelines: `off` (no limit), a number from 1 to 1024 (V-141), or `auto`: as many as half the node's memory limit holds (its cgroup limit, else its RAM), each MERGE counted at three times its table's size on storage; a MERGE larger than that runs alone. When the node's memory can't be read, `auto` is no limit and the node warns at start. A waiting MERGE is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies it.",
+        "globals.sink.delta.merge_concurrency",
+        Value("auto"),
+        "How many Delta MERGEs this node runs at once, across all its pipelines: `auto`, as many as half the node's memory limit holds (its cgroup limit, else its RAM), each MERGE counted at three times its table's size on storage, a MERGE larger than that alone; a number from 1 to 1024 (V-141); or `off`, no limit. When the node's memory can't be read, `auto` is no limit and the node warns at start. A waiting MERGE is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies it.",
     ),
     // ---- a pipeline (config §9) ----
     f(
diff --git a/crates/data-avalanche-config/src/raw.rs b/crates/data-avalanche-config/src/raw.rs
index a523b7a..e05694a 100644
--- a/crates/data-avalanche-config/src/raw.rs
+++ b/crates/data-avalanche-config/src/raw.rs
@@ -42,10 +42,17 @@ pub(crate) struct RawGlobals {
     pub sink: Option<RawGlobalSink>,
 }
 
-/// `globals.sink` (§6.9).
+/// `globals.sink` (§6.9): a block per sink type.
 #[derive(Debug, Clone, Default, Deserialize)]
 #[serde(deny_unknown_fields)]
 pub(crate) struct RawGlobalSink {
+    pub delta: Option<RawGlobalDelta>,
+}
+
+/// `globals.sink.delta` (§6.9).
+#[derive(Debug, Clone, Default, Deserialize)]
+#[serde(deny_unknown_fields)]
+pub(crate) struct RawGlobalDelta {
     pub merge_concurrency: L<crate::MergeConcurrency>,
 }
 
diff --git a/crates/data-avalanche-config/src/registry.rs b/crates/data-avalanche-config/src/registry.rs
index ff0d414..a01c7ef 100644
--- a/crates/data-avalanche-config/src/registry.rs
+++ b/crates/data-avalanche-config/src/registry.rs
@@ -1177,7 +1177,7 @@ pub const RULES: &[RuleMeta] = &[
         Error,
         L::Config,
         Config,
-        r#"globals.sink.merge_concurrency"#,
+        r#"globals.sink.delta.merge_concurrency"#,
         r#"An integer is 1 – 1024 (0 would admit no MERGE; off is no limit)."#,
     ),
 ];
diff --git a/crates/data-avalanche-config/src/resolved.rs b/crates/data-avalanche-config/src/resolved.rs
index 378d94d..63ec58e 100644
--- a/crates/data-avalanche-config/src/resolved.rs
+++ b/crates/data-avalanche-config/src/resolved.rs
@@ -195,19 +195,25 @@ pub struct Azure {
     pub account_name: Option<String>,
 }
 
-/// `globals.sink` (§6.9): what the sinks of every pipeline on a node share.
+/// `globals.sink` (§6.9): what the sinks of every pipeline on a node share, by sink type.
 #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
 pub struct GlobalSink {
+    pub delta: GlobalDelta,
+}
+
+/// `globals.sink.delta` (§6.9): what the Delta sinks on a node share.
+#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
+pub struct GlobalDelta {
     pub merge_concurrency: MergeConcurrency,
 }
 
-/// How many Delta MERGEs a node runs at once (§6.9): `off` (no limit), a number, or `auto` (as
-/// many as half the node's memory holds, each MERGE weighed by its table's size).
+/// How many Delta MERGEs a node runs at once (§6.9): `auto` (as many as half the node's memory
+/// holds, each MERGE weighed by its table's size; the default), a number, or `off` (no limit).
 #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
 pub enum MergeConcurrency {
-    #[default]
     Off,
     Count(u32),
+    #[default]
     Auto,
 }
 
diff --git a/crates/data-avalanche-config/src/rules/domain.rs b/crates/data-avalanche-config/src/rules/domain.rs
index cc94bb5..3bddf56 100644
--- a/crates/data-avalanche-config/src/rules/domain.rs
+++ b/crates/data-avalanche-config/src/rules/domain.rs
@@ -271,10 +271,10 @@ fn globals(g: &RawGlobals, ctx: &mut Ctx) {
         }
     }
     // V-141
-    let mc_at = root.key("sink").key("merge_concurrency");
-    if let Some(s) = &g.sink
+    let mc_at = root.key("sink").key("delta").key("merge_concurrency");
+    if let Some(d) = g.sink.as_ref().and_then(|s| s.delta.as_ref())
         && let Some((crate::MergeConcurrency::Count(n), loc)) =
-            val(ctx, &s.merge_concurrency, &mc_at)
+            val(ctx, &d.merge_concurrency, &mc_at)
         && !(1..=1024).contains(&n)
     {
         ctx.error(
diff --git a/crates/data-avalanche-config/src/walk.rs b/crates/data-avalanche-config/src/walk.rs
index abb0934..3c8b710 100644
--- a/crates/data-avalanche-config/src/walk.rs
+++ b/crates/data-avalanche-config/src/walk.rs
@@ -395,7 +395,8 @@ walk_fields!(RawTracing {
     headers
 });
 walk_fields!(RawAzure { account_name });
-walk_fields!(RawGlobalSink { merge_concurrency });
+walk_fields!(RawGlobalSink { delta });
+walk_fields!(RawGlobalDelta { merge_concurrency });
 walk_fields!(RawConsole {
     enabled,
     session_key,
diff --git a/crates/data-avalanche-sink-delta/src/gate.rs b/crates/data-avalanche-sink-delta/src/gate.rs
index 52b5482..911547e 100644
--- a/crates/data-avalanche-sink-delta/src/gate.rs
+++ b/crates/data-avalanche-sink-delta/src/gate.rs
@@ -1,4 +1,4 @@
-//! [`MergeGate`]: how many Delta MERGEs a node runs at once (`globals.sink.merge_concurrency`,
+//! [`MergeGate`]: how many Delta MERGEs a node runs at once (`globals.sink.delta.merge_concurrency`,
 //! config §6.9), shared by every pipeline's sink on the node.
 //!
 //! A MERGE's memory follows its table's size, not its change set's: random-key churn rewrites
diff --git a/crates/data-avalanche/src/wiring.rs b/crates/data-avalanche/src/wiring.rs
index 58e13a4..fb2db70 100644
--- a/crates/data-avalanche/src/wiring.rs
+++ b/crates/data-avalanche/src/wiring.rs
@@ -49,7 +49,7 @@ pub fn delta_config(globals: &Globals, p: &Pipeline) -> Result<DeltaSinkConfig,
     })
 }
 
-/// `globals.sink.merge_concurrency` (config §6.9) as the Delta sink's gate takes it.
+/// `globals.sink.delta.merge_concurrency` (config §6.9) as the Delta sink's gate takes it.
 fn merge_limit(c: MergeConcurrency) -> MergeLimit {
     match c {
         MergeConcurrency::Off => MergeLimit::Off,
@@ -71,7 +71,7 @@ impl Factory {
     /// # Errors
     /// With the `e2e-hooks` feature: a `DATA_AVALANCHE_E2E_CRASH` that names no crash point.
     pub fn new(globals: &Globals) -> Result<Self, String> {
-        let limit = merge_limit(globals.sink.merge_concurrency);
+        let limit = merge_limit(globals.sink.delta.merge_concurrency);
         let gate = MergeGate::new(limit, node_memory());
         if limit == MergeLimit::Auto {
             match gate.budget() {
@@ -98,7 +98,8 @@ impl Factory {
 
     /// A reload's globals: the MERGE limit applies to the MERGEs waiting and the next ones.
     pub fn reload(&self, globals: &Globals) {
-        self.gate.set(merge_limit(globals.sink.merge_concurrency));
+        self.gate
+            .set(merge_limit(globals.sink.delta.merge_concurrency));
     }
 
     /// The Delta sink of `p`, on the node's gate.
@@ -212,12 +213,12 @@ pipelines:
     }
 
     /// Every Delta sink the factory builds MERGEs through the node's one gate, at the limit
-    /// `globals.sink.merge_concurrency` sets (config §6.9); `auto`'s budget is half the node's
+    /// `globals.sink.delta.merge_concurrency` sets (config §6.9); `auto`'s budget is half the node's
     /// memory.
     #[test]
     fn the_sinks_of_a_node_share_its_merge_gate() {
         let mut c = config();
-        c.globals.sink.merge_concurrency = MergeConcurrency::Count(2);
+        c.globals.sink.delta.merge_concurrency = MergeConcurrency::Count(2);
         let factory = Factory::new(&c.globals).unwrap();
         assert_eq!(factory.gate().limit(), MergeLimit::Count(2));
         let p = &c.pipelines["orders"];
@@ -227,7 +228,7 @@ pipelines:
         );
         assert!(Arc::ptr_eq(a.merge_gate(), &factory.gate()));
         assert!(Arc::ptr_eq(b.merge_gate(), &factory.gate()));
-        c.globals.sink.merge_concurrency = MergeConcurrency::Auto;
+        c.globals.sink.delta.merge_concurrency = MergeConcurrency::Auto;
         let auto = Factory::new(&c.globals).unwrap().gate();
         assert_eq!(auto.limit(), MergeLimit::Auto);
         assert_eq!(auto.budget(), node_memory().map(|m| m / 2));
@@ -238,10 +239,13 @@ pipelines:
     fn a_reload_sets_the_merge_limit() {
         let mut c = config();
         let factory = Factory::new(&c.globals).unwrap();
-        assert_eq!(factory.gate().limit(), MergeLimit::Off, "the default");
-        c.globals.sink.merge_concurrency = MergeConcurrency::Count(1);
+        assert_eq!(factory.gate().limit(), MergeLimit::Auto, "the default");
+        c.globals.sink.delta.merge_concurrency = MergeConcurrency::Count(1);
         factory.reload(&c.globals);
         assert_eq!(factory.gate().limit(), MergeLimit::Count(1));
+        c.globals.sink.delta.merge_concurrency = MergeConcurrency::Off;
+        factory.reload(&c.globals);
+        assert_eq!(factory.gate().limit(), MergeLimit::Off);
     }
 
     #[test]
diff --git a/docs/src/content/docs/reference/configuration.md b/docs/src/content/docs/reference/configuration.md
index 3802c3d..d958904 100644
--- a/docs/src/content/docs/reference/configuration.md
+++ b/docs/src/content/docs/reference/configuration.md
@@ -230,13 +230,13 @@ Rules for the whole block: [V-139](/data-avalanche/reference/validation-rules/#v
 | `unheld_for` | duration | `30s` | applied |  | A lease with no holder, or one that stopped renewing, for this long needs attention; 5 seconds to 10 minutes (V-139). |
 | `removal_pending_for` | duration | `2m` | applied |  | A removed pipeline whose teardown is still pending this long needs attention; 30 seconds to 1 hour (V-139). |
 
-## `globals.sink`
+## `globals.sink.delta`
 
-What the sinks of every pipeline on a node share.
+What the Delta sinks of every pipeline on a node share.
 
 | Key | Type | Default | On reload | Rules | Description |
 |---|---|---|---|---|---|
-| `merge_concurrency` | `off` \| `auto` \| integer | `off` | applied | [V-141](/data-avalanche/reference/validation-rules/#v-141) | How many Delta MERGEs this node runs at once, across all its pipelines: `off` (no limit), a number from 1 to 1024 (V-141), or `auto`: as many as half the node's memory limit holds (its cgroup limit, else its RAM), each MERGE counted at three times its table's size on storage; a MERGE larger than that runs alone. When the node's memory can't be read, `auto` is no limit and the node warns at start. A waiting MERGE is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies it. |
+| `merge_concurrency` | `off` \| `auto` \| integer | `auto` | applied | [V-141](/data-avalanche/reference/validation-rules/#v-141) | How many Delta MERGEs this node runs at once, across all its pipelines: `auto`, as many as half the node's memory limit holds (its cgroup limit, else its RAM), each MERGE counted at three times its table's size on storage, a MERGE larger than that alone; a number from 1 to 1024 (V-141); or `off`, no limit. When the node's memory can't be read, `auto` is no limit and the node warns at start. A waiting MERGE is counted in `data_avalanche_sink_merge_wait_seconds_total`. A reload applies it. |
 
 ## `pipelines.<name>`
 
diff --git a/docs/src/content/docs/reference/validation-rules.md b/docs/src/content/docs/reference/validation-rules.md
index 4522e1e..1b76b9d 100644
--- a/docs/src/content/docs/reference/validation-rules.md
+++ b/docs/src/content/docs/reference/validation-rules.md
@@ -146,4 +146,4 @@ A config with any **error** is rejected whole: at startup the node refuses to st
 | <span id="v-138"></span>V-138 | error | `globals.api.advertise_url` | An absolute http/https URL with a host, without a path, query or fragment, at most 255 characters. |
 | <span id="v-139"></span>V-139 | error | `globals.console.attention` | lag_rising_over 1 min – 1 h; wal_share over 0, at most 1; wal_without_limit ≥ 64 MiB; paused_for 1 min – 7 days; failed_jobs_within 1 h – 30 days; lease_losses_within 1 min – 24 h; unheld_for 5 s – 10 min; removal_pending_for 30 s – 1 h. |
 | <span id="v-140"></span>V-140 | error | `lag_target` | 1 s – 24 h. |
-| <span id="v-141"></span>V-141 | error | `globals.sink.merge_concurrency` | An integer is 1 – 1024 (0 would admit no MERGE; off is no limit). |
+| <span id="v-141"></span>V-141 | error | `globals.sink.delta.merge_concurrency` | An integer is 1 – 1024 (0 would admit no MERGE; off is no limit). |
diff --git a/xtask/src/config.rs b/xtask/src/config.rs
index 47061fa..e8253a2 100644
--- a/xtask/src/config.rs
+++ b/xtask/src/config.rs
@@ -72,8 +72,8 @@ const BLOCKS: &[(&str, &str)] = &[
         "When the Overview lists something as needing attention. Each pipeline's lag target is its own `lag_target`.",
     ),
     (
-        "globals.sink",
-        "What the sinks of every pipeline on a node share.",
+        "globals.sink.delta",
+        "What the Delta sinks of every pipeline on a node share.",
     ),
     (
         "pipelines.*",
````

- [ ] **Step 4: Run them to see them pass**

```bash
cargo test -p data-avalanche-config
cargo test -p data-avalanche --lib wiring
```

Expected: every test binary `ok`, 191 passed in all; then `test result: ok. 5 passed` (the wiring's).

- [ ] **Step 5: The docs**

Every page that names the key gets the new path, and those that call `auto` the setting to choose
say it's the default; `off` is how to get 1.1.0's behaviour back. The manual setup drops its
`merge_concurrency: auto` line.

````diff
diff --git a/deploy/grafana/data-avalanche-cluster.json b/deploy/grafana/data-avalanche-cluster.json
index f2e903c..f6d3840 100644
--- a/deploy/grafana/data-avalanche-cluster.json
+++ b/deploy/grafana/data-avalanche-cluster.json
@@ -547,7 +547,7 @@
       "gridPos": {"h": 8, "w": 8, "x": 16, "y": 14},
       "type": "timeseries",
       "title": "MERGE wait by node",
-      "description": "The share of time each node's MERGEs waited for its globals.sink.merge_concurrency, over all its pipelines: 1 is one MERGE waiting all the time, and the waits of several add up.",
+      "description": "The share of time each node's MERGEs waited for its globals.sink.delta.merge_concurrency, over all its pipelines: 1 is one MERGE waiting all the time, and the waits of several add up.",
       "datasource": {"type": "prometheus", "uid": "${datasource}"},
       "fieldConfig": {
         "defaults": {
diff --git a/deploy/grafana/data-avalanche-pipeline.json b/deploy/grafana/data-avalanche-pipeline.json
index f48103b..a6453e4 100644
--- a/deploy/grafana/data-avalanche-pipeline.json
+++ b/deploy/grafana/data-avalanche-pipeline.json
@@ -841,7 +841,7 @@
       "gridPos": {"h": 8, "w": 12, "x": 12, "y": 40},
       "type": "timeseries",
       "title": "MERGE wait",
-      "description": "The share of time the MERGEs waited for the node's globals.sink.merge_concurrency, by table with sink.metrics.per_table: 1 is a MERGE waiting all the time.",
+      "description": "The share of time the MERGEs waited for the node's globals.sink.delta.merge_concurrency, by table with sink.metrics.per_table: 1 is a MERGE waiting all the time.",
       "datasource": {"type": "prometheus", "uid": "${datasource}"},
       "fieldConfig": {
         "defaults": {
diff --git a/deploy/helm/data-avalanche/README.md b/deploy/helm/data-avalanche/README.md
index c810924..6f22b1b 100644
--- a/deploy/helm/data-avalanche/README.md
+++ b/deploy/helm/data-avalanche/README.md
@@ -134,9 +134,10 @@ A pod's memory follows the size of the tables it writes more than the rate of ch
 flush MERGEs every changed table: delta-rs reads the files the changes touch and writes them
 again, so changes spread over a whole table (random updates, say) rewrite about all of it, and
 the pod's memory rises with the size of those files: a MERGE takes two to three times its table's
-size on storage. A pod's pipelines MERGE side by side; `globals.sink.merge_concurrency: auto`
-lets in only as many as half the pod's limit holds. Size the limit for the largest tables a pod
-can own, and for more pipelines than its share: when a pod is lost, the others take its pipelines.
+size on storage. A pod's pipelines MERGE side by side; `globals.sink.delta.merge_concurrency`,
+`auto` by default, lets in only as many as half the pod's limit holds. Size the limit for the
+largest tables a pod can own, and for more pipelines than its share: when a pod is lost, the others
+take its pipelines.
 
 The image allocates with jemalloc, which hands freed memory back within a second. Up to 1.1.0 it
 used the C library's allocator, whose per-thread arenas kept what concurrent MERGEs freed: in a
diff --git a/deploy/helm/data-avalanche/files/alerts.yaml b/deploy/helm/data-avalanche/files/alerts.yaml
index 92f24d1..06ccc0e 100644
--- a/deploy/helm/data-avalanche/files/alerts.yaml
+++ b/deploy/helm/data-avalanche/files/alerts.yaml
@@ -220,8 +220,8 @@ groups:
           runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheslowcommits
 
       # The share of time a pipeline's MERGEs waited for their node's
-      # globals.sink.merge_concurrency (a pipeline MERGEs one table at a time, so 1 is waiting all
-      # the time): the node's pipelines need more MERGEs at once than it lets in, and each wait
+      # globals.sink.delta.merge_concurrency (a pipeline MERGEs one table at a time, so 1 is waiting
+      # all the time): the node's pipelines need more MERGEs at once than it lets in, and each wait
       # delays a flush.
       - alert: DataAvalancheMergeWait
         expr: sum by (instance, pipeline, source_host, source_db) (rate(data_avalanche_sink_merge_wait_seconds_total[15m])) > 0.5
diff --git a/deploy/helm/data-avalanche/files/dashboards/data-avalanche-cluster.json b/deploy/helm/data-avalanche/files/dashboards/data-avalanche-cluster.json
index f2e903c..f6d3840 100644
--- a/deploy/helm/data-avalanche/files/dashboards/data-avalanche-cluster.json
+++ b/deploy/helm/data-avalanche/files/dashboards/data-avalanche-cluster.json
@@ -547,7 +547,7 @@
       "gridPos": {"h": 8, "w": 8, "x": 16, "y": 14},
       "type": "timeseries",
       "title": "MERGE wait by node",
-      "description": "The share of time each node's MERGEs waited for its globals.sink.merge_concurrency, over all its pipelines: 1 is one MERGE waiting all the time, and the waits of several add up.",
+      "description": "The share of time each node's MERGEs waited for its globals.sink.delta.merge_concurrency, over all its pipelines: 1 is one MERGE waiting all the time, and the waits of several add up.",
       "datasource": {"type": "prometheus", "uid": "${datasource}"},
       "fieldConfig": {
         "defaults": {
diff --git a/deploy/helm/data-avalanche/files/dashboards/data-avalanche-pipeline.json b/deploy/helm/data-avalanche/files/dashboards/data-avalanche-pipeline.json
index f48103b..a6453e4 100644
--- a/deploy/helm/data-avalanche/files/dashboards/data-avalanche-pipeline.json
+++ b/deploy/helm/data-avalanche/files/dashboards/data-avalanche-pipeline.json
@@ -841,7 +841,7 @@
       "gridPos": {"h": 8, "w": 12, "x": 12, "y": 40},
       "type": "timeseries",
       "title": "MERGE wait",
-      "description": "The share of time the MERGEs waited for the node's globals.sink.merge_concurrency, by table with sink.metrics.per_table: 1 is a MERGE waiting all the time.",
+      "description": "The share of time the MERGEs waited for the node's globals.sink.delta.merge_concurrency, by table with sink.metrics.per_table: 1 is a MERGE waiting all the time.",
       "datasource": {"type": "prometheus", "uid": "${datasource}"},
       "fieldConfig": {
         "defaults": {
diff --git a/deploy/prometheus/alerts.yaml b/deploy/prometheus/alerts.yaml
index 92f24d1..06ccc0e 100644
--- a/deploy/prometheus/alerts.yaml
+++ b/deploy/prometheus/alerts.yaml
@@ -220,8 +220,8 @@ groups:
           runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheslowcommits
 
       # The share of time a pipeline's MERGEs waited for their node's
-      # globals.sink.merge_concurrency (a pipeline MERGEs one table at a time, so 1 is waiting all
-      # the time): the node's pipelines need more MERGEs at once than it lets in, and each wait
+      # globals.sink.delta.merge_concurrency (a pipeline MERGEs one table at a time, so 1 is waiting
+      # all the time): the node's pipelines need more MERGEs at once than it lets in, and each wait
       # delays a flush.
       - alert: DataAvalancheMergeWait
         expr: sum by (instance, pipeline, source_host, source_db) (rate(data_avalanche_sink_merge_wait_seconds_total[15m])) > 0.5
diff --git a/doc/v1.1/README.md b/doc/v1.1/README.md
index b0d4a7c..bc006c0 100644
--- a/doc/v1.1/README.md
+++ b/doc/v1.1/README.md
@@ -115,8 +115,9 @@ Collected as the milestones land, for the release's notes.
 - **jemalloc** (M17d): the binary allocates with jemalloc, tuned to hand freed memory back within
   a second (a background thread does it on Linux). Under concurrent MERGEs the C library's
   allocator held about 3 GiB where jemalloc holds 450–600 MiB.
-- **`globals.sink.merge_concurrency`** (M17d): `off` (the default), a number, or `auto` limits
-  a node's MERGEs at once; `data_avalanche_sink_merge_wait_seconds_total` counts their waits, the
+- **`globals.sink.delta.merge_concurrency`** (M17d, M17e): `auto` (the default: as many MERGEs as
+  half the node's memory limit holds), a number, or `off` (no limit, as 1.1.0) limits a node's
+  MERGEs at once; `data_avalanche_sink_merge_wait_seconds_total` counts their waits, the
   Pipeline dashboard shows them by table and the Cluster dashboard by node, and the alert
   `DataAvalancheMergeWait` fires when a pipeline's MERGEs wait over half the time. Rolling back
   to 1.1.0: remove `globals.sink` from the config first; 1.1.0 refuses it.
diff --git a/docs/src/content/docs/configuration/sink.md b/docs/src/content/docs/configuration/sink.md
index f707fd8..f36d7ae 100644
--- a/docs/src/content/docs/configuration/sink.md
+++ b/docs/src/content/docs/configuration/sink.md
@@ -72,14 +72,14 @@ Partitioning (`tables.partitioning`) takes `identity` fields only on Delta.
 
 A pipeline MERGEs its tables one at a time, but a node's pipelines MERGE side by side, and a
 MERGE's memory follows its table's size: changes spread over a table rewrite about all of it, so
-a MERGE takes two to three times its table's size on storage. `globals.sink.merge_concurrency`
+a MERGE takes two to three times its table's size on storage. `globals.sink.delta.merge_concurrency`
 limits how many MERGEs a node runs at once, over all its pipelines:
 
 | `merge_concurrency` | |
 |---|---|
-| `off` (the default) | no limit |
+| `auto` (the default) | as many as half the node's memory limit holds (the container's limit, else the machine's memory), each MERGE counted at three times its table's size on storage; a MERGE larger than that runs alone; when the node's memory can't be read, no limit, and the node warns at start |
 | a number, 1 to 1024 | at most that many at once |
-| `auto` | as many as half the node's memory limit holds (the container's limit, else the machine's memory), each MERGE counted at three times its table's size on storage; a MERGE larger than that runs alone; when the node's memory can't be read, no limit, and the node warns at start |
+| `off` | no limit |
 
 MERGEs are let in the order they come, so a large one isn't overtaken for ever. A waiting MERGE
 delays its pipeline's flush, so its lag grows; `data_avalanche_sink_merge_wait_seconds_total`
@@ -88,7 +88,8 @@ counts the time they wait. A reload applies a new value to the MERGEs not yet le
 ```yaml
 globals:
   sink:
-    merge_concurrency: auto
+    delta:
+      merge_concurrency: 2   # or off, for no limit
 ```
 
 ## What lands in the table
diff --git a/docs/src/content/docs/deployment/kubernetes.md b/docs/src/content/docs/deployment/kubernetes.md
index eb5bcb3..d5f683a 100644
--- a/docs/src/content/docs/deployment/kubernetes.md
+++ b/docs/src/content/docs/deployment/kubernetes.md
@@ -77,9 +77,9 @@ The chart's PodDisruptionBudget lets one pod go at a time.
 A pod's memory follows the size of the tables it writes more than the rate of changes: each flush
 MERGEs every changed table, and changes spread over a whole table rewrite about all of it, so a
 MERGE takes two to three times its table's size on storage. A pod's pipelines MERGE side by side:
-`globals.sink.merge_concurrency: auto` lets in only as many as half the pod's limit holds
-([A node's MERGEs](/data-avalanche/configuration/sink/#a-nodes-merges)). Size the limit for the
-largest tables a pod can own, with room for a lost pod's pipelines.
+`globals.sink.delta.merge_concurrency`, `auto` by default, lets in only as many as half the pod's
+limit holds ([A node's MERGEs](/data-avalanche/configuration/sink/#a-nodes-merges)). Size the limit
+for the largest tables a pod can own, with room for a lost pod's pipelines.
 
 The image allocates with jemalloc, which hands freed memory back within a second. Up to 1.1.0 it
 used the C library's allocator, whose per-thread arenas kept what concurrent MERGEs freed: in a
diff --git a/docs/src/content/docs/runbooks/alerts.md b/docs/src/content/docs/runbooks/alerts.md
index 31bafb7..2db2c6f 100644
--- a/docs/src/content/docs/runbooks/alerts.md
+++ b/docs/src/content/docs/runbooks/alerts.md
@@ -55,11 +55,10 @@ kept failing, or events came faster than it writes them. The timeline has gaps
 A node has used over 90% of its container's memory limit for 10 minutes, and the next OOM kill is
 close. A node's memory follows the size of the tables it writes more than the rate of changes:
 raise the limit, or spread the pipelines over more nodes
-([Memory](/data-avalanche/deployment/kubernetes/#memory)). Without
-`globals.sink.merge_concurrency`, the node's pipelines MERGE all at once: `auto` makes them take
-turns within half the limit, and they wait instead
-([DataAvalancheMergeWait](#dataavalanchemergewait)). Linux only: the figures come from the
-cgroup.
+([Memory](/data-avalanche/deployment/kubernetes/#memory)). With
+`globals.sink.delta.merge_concurrency` set to `off` or a large number, the node's pipelines MERGE
+all at once: `auto`, the default, makes them take turns within half the limit, and they wait instead
+([DataAvalancheMergeWait](#dataavalanchemergewait)). Linux only: the figures come from the cgroup.
 
 ### DataAvalancheGossipSuspicions
 
@@ -160,7 +159,7 @@ for its node ([DataAvalancheMergeWait](#dataavalanchemergewait)), and the store'
 ### DataAvalancheMergeWait
 
 For 15 minutes, a pipeline's MERGEs have waited over half the time for their node's
-`globals.sink.merge_concurrency`: the node's pipelines need more MERGEs at once than it lets in
+`globals.sink.delta.merge_concurrency`: the node's pipelines need more MERGEs at once than it lets in
 ([A node's MERGEs](/data-avalanche/configuration/sink/#a-nodes-merges)). Each wait delays a flush,
 so the lag grows next. With `auto`, the node's memory limit is small for the tables it writes, or
 one MERGE larger than half of it runs alone: raise the limit, or spread the pipelines over more
diff --git a/test-infra/manual/config.yaml b/test-infra/manual/config.yaml
index f4d0c39..371fe18 100644
--- a/test-infra/manual/config.yaml
+++ b/test-infra/manual/config.yaml
@@ -17,7 +17,6 @@ globals:
   console:
     enabled: true
     session_key: ${CONSOLE_SESSION_KEY}
-  sink: { merge_concurrency: auto }
   cluster:
     discovery: dns
     discovery_dns_name: ${DATA_AVALANCHE_DISCOVERY_DNS_NAME}
diff --git a/test-infra/manual/values.yaml b/test-infra/manual/values.yaml
index d3144f2..8c652e0 100644
--- a/test-infra/manual/values.yaml
+++ b/test-infra/manual/values.yaml
@@ -18,7 +18,7 @@ env:
   - { name: AWS_ENDPOINT_URL, value: "http://rustfs:9000" }
   - { name: AWS_ALLOW_HTTP, value: "true" }
 # A pod's MERGEs grow with its tables (random updates rewrite about the whole table):
-# `merge_concurrency: auto` (config.yaml) lets in only as many as half the limit holds, and
+# `merge_concurrency`'s default, `auto`, lets in only as many as half the limit holds, and
 # jemalloc hands their memory back (M17d's day run: under 400 MiB a pod, with tables growing to
 # 17,000-480,000 rows). delta-rs 1.1.5 sizes its upload budget from the limit and warns under
 # ~1.6Gi, on every commit.
````

- [ ] **Step 6: The gates**

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
cargo xtask docs --check
docker run --rm -v "$PWD/deploy/prometheus:/rules:ro" --entrypoint promtool prom/prometheus:v3.16.0 check rules /rules/alerts.yaml
docker run --rm -v "$PWD/deploy/prometheus:/rules:ro" --entrypoint promtool prom/prometheus:v3.16.0 test rules /rules/alerts.test.yaml
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1
```

Expected: all pass (measured: 1,911 passed in the workspace; the reference unchanged; promtool `SUCCESS: 24 rules found` and its tests `SUCCESS`; the E2E suite, 69 passed on PostgreSQL 18 and 69 on MySQL 8.4). The E2E suite runs every pipeline under `auto` now, the default.

- [ ] **Step 7: Commit**

```bash
git add crates/data-avalanche-config crates/data-avalanche/src/wiring.rs crates/data-avalanche-sink-delta/src/gate.rs xtask/src/config.rs docs/src/content/docs deploy doc/v1.1/README.md test-infra/manual/config.yaml test-infra/manual/values.yaml
git commit -m "feat(config): globals.sink.delta.merge_concurrency, auto by default"
```

### Task 5: The E2E harness waits for the stream, not the slot

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/harness.rs` (`stream_open`: PostgreSQL's slot held by
  a walsender)
- Test: `crates/data-avalanche/tests/e2e/streaming.rs` (`a_slot_being_created_is_no_stream`)

**Interfaces:**
- Consumes: the harness's `E2e::new`, `start`, `slot_exists`, `stream_open`, `streaming`,
  `commits`, `cleanup`; `Db::connect`, `eventually`, `postgres_only!`.
- Produces: nothing new. `stream_open` keeps its signature; on PostgreSQL it is true only while a
  walsender holds the pipeline's slot. MySQL's check is unchanged.

- [ ] **Step 1: The test**

A transaction held open keeps the pipeline's slot in its creation, which holds the slot. The
harness must not call that a stream; once the transaction ends, the stream opens, and the
pipeline has made its table by then.

````diff
diff --git a/crates/data-avalanche/tests/e2e/streaming.rs b/crates/data-avalanche/tests/e2e/streaming.rs
index 9e4c3f8..3c859f8 100644
--- a/crates/data-avalanche/tests/e2e/streaming.rs
+++ b/crates/data-avalanche/tests/e2e/streaming.rs
@@ -5,7 +5,7 @@ use std::time::{Duration, Instant};
 
 use data_avalanche_testkit::require_it;
 
-use crate::harness::{Doc, E2e, Options};
+use crate::harness::{Db, Doc, E2e, Options, eventually};
 
 const COLS: &[&str] = &["id", "doc"];
 
@@ -99,6 +99,49 @@ async fn a_large_transaction_lands_at_once() {
     e.cleanup().await;
 }
 
+/// "The source streams" is the pipeline's stream, not its slot: creating the slot holds it
+/// (`active`) while it waits for the transactions running, and the pipeline makes its tables
+/// after that. A test that took the slot for the stream counted the table's commits before the
+/// table was made (`a_large_transaction_lands_at_once`, once in CI).
+#[tokio::test]
+async fn a_slot_being_created_is_no_stream() {
+    require_it!();
+    crate::postgres_only!();
+    let e = E2e::new(
+        "stream_slot",
+        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);",
+        Options {
+            tables: ", snapshots: { mode: never }",
+            ..Options::default()
+        },
+    )
+    .await;
+    let held = Db::connect(e.source).await;
+    held.exec(&format!(
+        "BEGIN; INSERT INTO {}.items VALUES (1, 'held')",
+        e.schema
+    ))
+    .await
+    .expect("an open transaction");
+    let mut p = e.start(&[]);
+    p.ready().await;
+    eventually(
+        "the slot is being made",
+        Duration::from_secs(60),
+        async || e.slot_exists("").await == Some(true),
+    )
+    .await;
+    assert!(
+        !e.stream_open().await,
+        "the slot waits for the open transaction"
+    );
+    held.exec("ROLLBACK").await.expect("rolled back");
+    e.streaming().await;
+    assert_eq!(e.commits("items").await, 1, "the table is made first");
+    assert!(p.terminate().await.success());
+    e.cleanup().await;
+}
+
 /// With `max_transaction_batch_rows`, a larger transaction is committed in slices; a crash after
 /// the second slice leaves it in part, and the restart replays it to the whole, once.
 #[tokio::test]
````

- [ ] **Step 2: Run it to see it fail**

```bash
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche --features e2e-hooks --test e2e streaming::a_slot_being_created_is_no_stream -- --test-threads=1
```

Expected: `test result: FAILED. 0 passed; 1 failed`, at `the slot waits for the open transaction`:
the slot is `active` while it is being created.

- [ ] **Step 3: A walsender holds the slot**

`pg_stat_replication` lists walsenders only, so joining it on the slot's `active_pid` leaves out
the backend that creates the slot. The doc comment already said "has a walsender".

````diff
diff --git a/crates/data-avalanche/tests/e2e/harness.rs b/crates/data-avalanche/tests/e2e/harness.rs
index 21675ab..ba713a0 100644
--- a/crates/data-avalanche/tests/e2e/harness.rs
+++ b/crates/data-avalanche/tests/e2e/harness.rs
@@ -566,11 +566,15 @@ pipelines:
     }
 
     /// Whether the source streams to the pipeline now: PostgreSQL's slot has a walsender,
-    /// MySQL runs a binlog dump for the pipeline's user.
+    /// MySQL runs a binlog dump for the pipeline's user. A slot being created is `active` too,
+    /// held by the session that creates it, so the holder must be a walsender
+    /// (`pg_stat_replication` lists only those).
     pub async fn stream_open(&self) -> bool {
         let sql = match self.source {
             Source::Postgres { .. } => format!(
-                "SELECT 1 FROM pg_replication_slots WHERE slot_name = '{}' AND active",
+                "SELECT 1 FROM pg_replication_slots s
+                 JOIN pg_stat_replication r ON r.pid = s.active_pid
+                 WHERE s.slot_name = '{}'",
                 self.schema
             ),
             Source::Mysql(_) => format!(
````

- [ ] **Step 4: Run it to see it pass**

```bash
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche --features e2e-hooks --test e2e streaming:: -- --test-threads=1
```

Expected: `test result: ok. 4 passed` (measured three times in a row).

- [ ] **Step 5: The gates and the E2E suite**

```bash
cargo fmt --all --check
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1
DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1
```

Expected: all pass (measured with Task 4: 70 passed on PostgreSQL 18 and 70 on MySQL 8.4, where the new test skips). Every scenario that waits for `streaming()` waits for the
walsender now.

- [ ] **Step 6: Commit**

```bash
git add crates/data-avalanche/tests/e2e/harness.rs crates/data-avalanche/tests/e2e/streaming.rs
git commit -m "test(e2e): the harness waits for PostgreSQL's walsender, not a slot being made"
```

## After the last task

After Task 3: the whole-branch review (on request) and its fixes, then `feat/claude/m17e-log-format`
pushed and its PR opened against `main` (#50), rebased on M17d's (D-M17e.5). After Task 4, and
after Task 5: pause; its task review. Then a push, which #50 takes, and its description gains
Tasks 4 and 5. When it merges, M17e's index row reads merged.

## Deviations during execution

Tasks 1–3 were executed as planned (the rebase on M17d is in Verification).

The whole-branch review found 0 Critical, 0 Important and 6 Minor. This wave fixed five:

- `OnceAProcess` passes every callsite, so it now says `Interest::always()` from
  `callsite_enabled` and the format layer keeps tracing's callsite caching.
- A test: a level that hides the budget warning drops it without spending the one line. The
  fix brief's check, that the test fails with the `.and(...)` operands swapped, didn't hold: it
  passes either way, because `Filtered` asks `event_enabled` only for what `enabled` let through
  (tracing-subscriber 0.3.23, `layer_filters/mod.rs`), whatever the operands' order. Task 3's
  Step 3 said `And` asked the level first; it now gives that reason. The test pins the behaviour,
  not the order.
- The plan's spec-patch commit is `2419dc2` (it read `8aa45b0`, from before the rebase).
- The index row names S-M17e.1 and reads Done, and the tracker's DA-SINK-13 and DA-SINK-14
  closing notes have their full stop.
- The site's log section says which lines carry `pipeline` (a line logged inside a pipeline's
  flush, chunk or schema-change span, or one that names its own `pipeline`).

Left: `correlated()` builds a string per key (polish).

Tasks 4 and 5 (added 2026-12-10) were executed as planned: each commit's tree is the plan's diffs
applied on the task's base, and both reviews were clean (0 Critical, 0 Important). Left as Minor:
the release note's rollback line could add that 1.1.0 has no `auto` default (the note already says
`off` is 1.1.0's behaviour); and if a slot's creation timed out while
`a_slot_being_created_is_no_stream` holds its transaction, the pipeline would make the slot
again, which the test's check still meets.
