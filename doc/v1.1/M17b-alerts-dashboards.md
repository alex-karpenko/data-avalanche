---
updated: 2026-12-04
domain: Architecture
tags: [v1.1.1, implementation-plan, m17b, metrics, alerts, dashboards, prometheus, grafana, helm]
resolves: [DA-OBS-10, DA-OBS-11]
---

# M17b — Alerts and Dashboards Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 1.1.1's alert rules and Grafana dashboards (DA-OBS-11, DA-OBS-10), with the metrics
they need (spec patch S-M17b): the server's binlog expiry, the snapshot jobs' outcomes, the
config generation catalogued, and the rows written and the MERGE cost per table; shipped as files
in `deploy/`, and as chart options off by default.

**Architecture:**

- **The commit's cost reaches the observer** (Task 1, `core`, `sink-delta`, `pipeline`): a
  commit's `CommitCost` gains `rows_copied`; the worker's `Observer::committed` hears the table,
  its rows and its cost, as the writer has them for each commit that landed.
- **The new series** (Task 2, `telemetry`, `cluster`): `data_avalanche_binlog_expire_seconds`
  (from the MySQL detail the worker reads every heartbeat), `data_avalanche_snapshot_jobs_total
  {outcome}` (counted where the lease holder sees a job end, every outcome at zero from the
  holder's first status), and `rows_written_total` and the MERGE cost counted at each commit, per
  table with `sink.metrics.per_table`. The MERGE cost no longer comes from the sink's running
  totals: `Sink::stats` and `SinkStats` go. A live node exports them all on PostgreSQL and MySQL.
- **The alert rules** (Task 3, `deploy/prometheus`): 23 rules under 21 alerts, in five groups
  (cluster, leases, pipelines, sink, snapshots), each with a severity, a summary, a description
  and its runbook's address; a `promtool` test of each just before it fires and when it does;
  the catalogue test parses them.
- **The dashboards** (Task 4, `deploy/grafana`): Cluster, Pipelines and Pipeline, over a
  `datasource` and a `job` variable; the catalogue test checks every query and that together they
  show every catalogued series.
- **The chart** (Task 5, `deploy/helm`): a ServiceMonitor (job `data-avalanche`), a
  PrometheusRule and the dashboards' ConfigMap, each off by default, rendered from the chart's
  copies of the files (a test keeps them the same); CI validates them against the Prometheus
  Operator's CRD schemas.
- **The site** (Task 6, `docs/`): a runbook section per alert, the observability page's series,
  alerts and dashboards, the Kubernetes page's options, `sink.metrics.per_table`'s reference.

**Tech Stack:** Rust 1.100.1 (edition 2024), no new crate (`serde-saphyr` and `serde_json`, both
workspace dependencies, become the telemetry crate's dev-dependencies). Prometheus v3.16.0
(`promtool`, as CI runs it). Grafana 13.3.2 (the dashboards' check). Helm v4.3.2, kubeconform
v0.8.0 with the CRD schemas of `datreeio/CRDs-catalog` at `a156431` (pinned). The site's Astro and
Starlight as they are.

**Spec:**
- `doc/specs/System-Overview.md`, Observability catalogue: the cardinality paragraph, the Source
  health, Snapshot and Clustering rows, the definitions: **spec patch S-M17b.1**, approved and
  applied 2026-12-04 (`19b5f67`).
- `doc/specs/Configuration_Specification.md` §9.4 `sink.metrics.per_table`: **spec patch
  S-M17b.2**, approved and applied 2026-12-04 (`19b5f67`).
- `doc/analysis/CDC_Design_Gap_Analysis_v1.md` DA-OBS-10, DA-OBS-11 (§76.1, §77).
- `doc/v1.1/M17a-thresholds.md`: the thresholds the alerts compare with
  (`data_avalanche_lag_target_seconds`, `data_avalanche_wal_lag_threshold_bytes`).

### Spec patch S-M17b (approved and applied 2026-12-04)

- **S-M17b.1, System-Overview:** `data_avalanche_binlog_expire_seconds` (MySQL/MariaDB: the
  server's `binlog_expire_logs_seconds`, read every heartbeat; absent when the server never
  expires its binlogs, and until first read); `data_avalanche_snapshot_jobs_total{outcome}`
  (`completed`, `failed`, `cancelled`); `data_avalanche_config_generation` catalogued (exported
  since 1.1.0); with `per_table`, `rows_written_total`, `sink_merge_files_rewritten_total` and
  `sink_merge_rows_copied_total` per table (their sum over `table` the pipeline's); the
  definitions say how each is counted.
- **S-M17b.2, Configuration §9.4:** `metrics.per_table` names the series it adds `table` to.

## Global Constraints

- Toolchain `1.100.1`, edition `2024`. `unsafe_code = "forbid"`. Before every commit these pass:
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`.
- **Every series is the spec's** (System-Overview §Observability catalogue): the names, the
  labels, `table` only with `sink.metrics.per_table` and only on the per-table series. A sum over
  `table` is the pipeline's figure.
- **The rules and the dashboards name only catalogued series**, on the labels those carry and the
  scrape's `job` and `instance` (the catalogue test, Tasks 3 and 4); every rule carries
  `severity` (`critical`, `warning` or `info`), `summary`, `description` and `runbook_url`
  (`https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#<alert in lower case>`).
- **The per-pipeline thresholds are the exported ones** (D-M17a.2): the lag against
  `lag_target_seconds`, the WAL against `wal_lag_threshold_bytes`, the binlog lag against
  `binlog_expire_seconds`; no fixed number for what the config sets.
- **The scrape job is `data-avalanche`**: the rules and the dashboards select it; the chart's
  ServiceMonitor names it so (`jobLabel: app.kubernetes.io/name`).
- **The chart's monitoring objects are off by default**; on, they render from
  `deploy/helm/data-avalanche/files/`, the same bytes as `deploy/prometheus/alerts.yaml` and
  `deploy/grafana/*.json` (`packaging.rs`).
- **Test gates:** plain `cargo test` stays hermetic. The E2E test (Task 2) needs
  `DATA_AVALANCHE_IT=1` and `test-infra/up.sh`, `--features e2e-hooks`, `--test-threads=1`; it
  runs on PostgreSQL and on MySQL (`DATA_AVALANCHE_E2E_SOURCE=mysql`). `promtool` and the chart's
  checks run in Docker as CI runs them.
- **The site follows the behaviour in the same milestone** (`doc/v1.0/README.md`).
- **Code blocks:**
  - They are the verified content (built and run in a scratch workspace before this plan was
    presented; see Verification), already formatted.
  - Every block is a `git apply`-ready diff. A task's diffs apply in the order given, after the
    earlier tasks'; Step 3's diffs apply on top of Step 1's (a source file with inline tests gets
    its test in Step 1 and the rest in Step 3).
  - Files the plan doesn't spell out are written by their commands: `Cargo.lock` by cargo;
    `docs/src/content/docs/reference/configuration.md` by `cargo xtask docs`; the chart's
    `files/` by copying `deploy/` (Task 5, Step 3).
- One commit per task, with the message given. Every commit ends with the session's attribution
  trailer, if one is configured.

## Review Focus

The inputs most likely to hurt someone running 1.1.1. Each is pinned by a test in the task after
the arrow.

1. **A first failure that an `increase()` can't see**: a counter whose series is born at 1 (a
   new owner's first failed job) reads as no increase, and the alert never fires → Task 2
   (`snapshot_jobs_count_by_outcome_from_zero`: every outcome is at 0 once the holder sets its
   status; `the_worker_s_reads_flushes_and_lag_reach_the_metrics` sees `failed` at 0 on a live
   controller), Task 3 (`DataAvalancheSnapshotJobFailed` from 0 to 1).
2. **`per_table` turned on or off by a reload**: the old series must go, the new ones count from
   there, and no table's series outlives the node's ownership → Task 2
   (`per_table_counts_each_tables_writes_and_their_cost`: the sum is the pipeline's, `remove`
   drops every table; `per_table_counts_each_table_s_writes` on a reloaded controller), the
   catalogue's `per_table_adds_the_table_label_to_the_per_table_series_only`.
3. **A source without the bound an alert compares with**: PostgreSQL has no binlog expiry, a
   MySQL server that never expires its binlogs exports none, and an unread detail none; the rule
   must then stay silent, not fire against 0 → Task 2
   (`the_binlog_s_expiry_is_exported_beside_its_lag`; the E2E's live check on both sources),
   Task 3 (`DataAvalancheBinlogExpiring` and `DataAvalancheWalLag` compare two series, so a
   missing bound matches nothing).
4. **An alert that fires on a healthy cluster**: a small table under random updates copies many
   rows per row written at no real cost; a snapshot whose first chunk is slow has copied nothing
   yet → Task 3 (`DataAvalancheMergeAmplification` also needs 10,000 rows copied a second;
   `DataAvalancheSnapshotStalled` needs snapshots running through the whole 30 minutes; each rule
   is tested just before it fires). Both were seen against a live node (Verification).
5. **A chart whose rules or dashboards drift from the files CI tests**, or that renders the
   Operator's objects for a cluster without the CRDs → Task 5
   (`the_chart_s_monitoring_files_are_deploy_s`; CI's kinds check: none of them by default;
   kubeconform against the CRD schemas).

## Decisions and rulings

Settled with Oleksii (2026-12-04): add the metrics the alerts and dashboards need (binlog
expiry, snapshot jobs by outcome, the config generation) rather than leave those alerts out; add
the per-table series (rows written, MERGE cost) under `per_table`; spec patch S-M17b as written;
one milestone. Earlier (§77): the files in `deploy/` and the chart's options off by default. The
rest are Claude's calls.

- **D-M17b.1 The MERGE cost is counted at each commit** (Tasks 1, 2). Per table needs the cost of
  each table's commit, which the writer has (`CommitCost`), not the sink's running totals: the
  counters now add each landed commit's `files_rewritten` and `rows_copied` (`CommitCost` gains
  the latter). A truncate's removals count, as before; a commit attempt that lost a race and was
  repeated counts once, its landed attempt (the running totals counted the first attempt's
  truncate too, a figure no table owned). `Sink::stats` and `SinkStats` lose their only reader and
  go; `DeltaStats` stays for the sink's tests and the load bench. `Running.sink`, kept only for
  the totals, goes too.
- **D-M17b.2 The snapshot jobs' outcomes start at zero** (Task 2). `PipelineMetrics::status`,
  which the lease holder calls at every turn of its loop, creates the three `outcome` series at
  0, so a first failure is an increase; `remove` drops them with the rest when the node stops
  holding the pipeline (the spec: a new owner counts from zero).
- **D-M17b.3 The alert set** (Task 3). The six rules stay under their names; two compare with the
  exported thresholds now (`DataAvalancheReplicationLag` against `lag_target_seconds`,
  `DataAvalancheWalLag` against `wal_lag_threshold_bytes`), a change of behaviour for 1.1.0's
  rules: the release's notes say so. A second severity shares the alert's name (the lag at ten
  times its target, the binlog lag at 80% of the expiry), so one runbook section serves both. Not
  made: "reads but writes nothing" (the lag alert fires first, since the lag is what isn't
  committed), "fewer pipelines owned than an hour ago" (a scale-down does it), a separate "lease
  flapping" (`DataAvalancheLeaseLost` over 15 minutes, and its runbook's "again and again").
- **D-M17b.4 The thresholds in the rules** (Task 3): commit failures > 5 in 15 min, reconnects >
  3 in 15 min, suspicions received > 3 in 15 min, p99 commit > 60 s for 15 min, memory > 90% of
  the limit for 10 min, MERGE amplification > 100 copied per written and > 10,000 copied a second
  for 30 min, a snapshot without a row for 30 + 15 min, waiting for 1 h, paused or stopped for
  1 h. Each is a starting point, said so in the file and on the site.
- **D-M17b.5 The job `data-avalanche`** (Tasks 3, 4, 5). `up` and the members' comparison need
  one job per cluster; the chart names the job from the pods' `app.kubernetes.io/name`. The
  dashboards' `job` variable lets another name be picked; the rules say what they assume.
- **D-M17b.6 The dashboards** (Task 4). Three, linked by a dashboard link on the tag
  `data-avalanche` (variables kept); the Pipelines one opens a pipeline's from its lines. Every
  panel's data source is the `datasource` variable, so a sidecar or an import works without
  `__inputs`. With `per_table` off, the by-table panels name their one series "all tables"
  (`label_replace`). A bound far above its figure (a 30-day binlog expiry, a GiB WAL threshold) is
  drawn as the figure's share on a right axis. The JSON keeps short objects on one line, to stay
  readable in review.
- **D-M17b.7 The chart** (Task 5). Helm reads no file outside the chart, so the chart holds
  copies, kept the same by `packaging.rs`. The ServiceMonitor selects the pods' Services by the
  chart's selector labels and scrapes the port `api` (the headless Service has none), over HTTPS
  when the API's TLS is on, with `tlsConfig` from values. CI pins the CRD schemas' commit.
- **D-M17b.8 The runbook** (Task 6). One page, `runbooks/alerts.md`, a `###` section per alert
  under its group; each says what the alert means and what to look at first, and links the
  runbook that goes further.

## File map

| File | Task | What changes |
|---|---|---|
| `crates/data-avalanche-core/src/sink.rs` | 1, 2 | `CommitCost.rows_copied`; `SinkStats` and `Sink::stats` go |
| `crates/data-avalanche-core/src/lib.rs` | 2 | no `SinkStats` |
| `crates/data-avalanche-sink-delta/src/sink.rs`, `tests/sink/scenarios.rs` | 1, 2 | the commit's rows copied; no `Sink::stats` |
| `crates/data-avalanche-pipeline/src/{observe,writer,test_support}.rs` | 1 | `Observer::committed(table, rows, cost, took)` |
| `crates/data-avalanche-pipeline/src/status.rs`, `crates/data-avalanche-api/src/{tables,live}.rs`, `crates/data-avalanche-cluster/src/history.rs` | 1 | test fixtures' `rows_copied` |
| `crates/data-avalanche-telemetry/src/lib.rs` | 2 | `JobOutcome`, `Written`, the binlog expiry, the jobs, per-table commits; `Totals` without the MERGE cost |
| `crates/data-avalanche-telemetry/tests/{metrics,catalogue}.rs`, `Cargo.toml` | 2, 3, 4, 6 | the series; the rules, the dashboards and the runbook checked |
| `crates/data-avalanche-cluster/src/controller.rs` | 1, 2 | `Observed`, `observe`, `job_ended`; no `Running.sink` |
| `crates/data-avalanche/tests/e2e/observability.rs` | 2 | the live check |
| `deploy/prometheus/alerts.yaml`, `alerts.test.yaml` | 3 | the rules and their tests |
| `deploy/grafana/data-avalanche-{cluster,pipelines,pipeline}.json` | 4 | the dashboards |
| `deploy/helm/data-avalanche/{values.yaml,README.md}`, `templates/{servicemonitor,prometheusrule,dashboards}.yaml`, `files/`, `ci/monitoring-values.yaml` | 5 | the options |
| `crates/data-avalanche/tests/packaging.rs`, `.github/workflows/ci.yml` | 5 | the copies checked; the CRD schemas, the kinds rendered |
| `docs/src/content/docs/runbooks/alerts.md`, `deployment/{observability,kubernetes}.md` | 6 | the site |
| `crates/data-avalanche-config/src/field_docs.rs`, `docs/src/content/docs/reference/configuration.md` | 6 | `per_table`'s text; regenerated |

## Verification (where the code came from)

Built and run in a scratch worktree from this branch's spec commit (`19b5f67`, on `origin/main`
`1cda234`), 2026-12-04, one commit per step, then split into the diffs below and replayed on a
second fresh worktree: every diff applied in order (with the chart's copies, `Cargo.lock` and
`cargo xtask docs` as the steps say), and the result matched the verified tree byte for byte.
`cargo fmt --all --check` passes at every step's end.

| Run | Result |
|---|---|
| `cargo fmt --all --check`; both clippy runs | clean |
| `cargo test --workspace` | 1875 passed, 0 failed (1867 before: 8 new tests, 2 renamed) |
| The observability E2E (`test-infra`), PostgreSQL 18 and MySQL 8.4 | 3/3 on each; the MySQL scrape's binlog expiry is the live figures' (2 592 000 s) |
| `promtool check rules`, `promtool test rules` (prom/prometheus:v3.16.0) | `SUCCESS: 23 rules found`; the tests `SUCCESS` |
| CI's `Helm chart` step, run locally (Helm v4.3.0, kubeconform v0.8.0 with the pinned CRD schemas); `actionlint` 1.7.12 | every values file lints and validates (monitoring: 9 resources, all valid, none skipped); the kinds checks pass; actionlint clean |
| The site's build (`npm ci`, `npm run build`) | built, `All internal links are valid.` |
| A live check: one node of the scratch tree (PostgreSQL pipeline with `per_table`, MySQL pipeline without; a write every second), Prometheus v3.16.0 scraping it under the job `data-avalanche` with the rules loaded, Grafana 13.3.2 with the three dashboards provisioned | every panel's query ran without an error and drew, but failures that never happened, the tables' snapshot series once copied (`per_table` drops them) and the process figures (macOS); the dashboards looked through in a browser; every rule `ok`. Two fixes came from it: the by-table panels named "Value" without `per_table` (now "all tables"), and `DataAvalancheMergeAmplification` would fire on a 5 000-row table copying ~250 rows per row written (now also needs 10 000 rows copied a second) |

---

### Task 1: The commit's cost reaches the observer

**Files:**
- Modify: `crates/data-avalanche-core/src/sink.rs`, `crates/data-avalanche-sink-delta/src/sink.rs`,
  `crates/data-avalanche-pipeline/src/observe.rs`, `writer.rs`,
  `crates/data-avalanche-cluster/src/controller.rs`; the fixtures in
  `crates/data-avalanche-pipeline/src/status.rs`, `crates/data-avalanche-api/src/{tables,live}.rs`,
  `crates/data-avalanche-cluster/src/history.rs`
- Test: `crates/data-avalanche-sink-delta/src/sink.rs`, `crates/data-avalanche-pipeline/src/writer.rs`
  (their `mod tests`), `crates/data-avalanche-pipeline/src/test_support.rs`

**Interfaces:**
- Consumes: nothing new.
- Produces:
  - `CommitCost { files_rewritten: u64, rows_copied: u64, files: Option<u64> }`;
  - `Observer::committed(&self, table: &TableRef, rows: u64, cost: CommitCost, took: Duration)`
    (default: nothing), called by the writer for each commit that landed. Until Task 2 the
    controller's `Observed` passes only `rows` and `took` on.

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/crates/data-avalanche-pipeline/src/test_support.rs b/crates/data-avalanche-pipeline/src/test_support.rs
index 00b31e8..f3e2a98 100644
--- a/crates/data-avalanche-pipeline/src/test_support.rs
+++ b/crates/data-avalanche-pipeline/src/test_support.rs
@@ -11,8 +11,8 @@ use bytes::Bytes;
 use data_avalanche_config::{FingerprintKey, Pipeline, load_str};
 use data_avalanche_core::position::Lsn;
 use data_avalanche_core::{
-    CdcEvent, ColumnSchema, ColumnValue, ColumnValueType as V, Op, Row, SchemaChange, Sink,
-    SourcePosition, SourceSeq, TableRef, TableSchema, TableSpec, TransactionBoundary,
+    CdcEvent, ColumnSchema, ColumnValue, ColumnValueType as V, CommitCost, Op, Row, SchemaChange,
+    Sink, SourcePosition, SourceSeq, TableRef, TableSchema, TableSpec, TransactionBoundary,
 };
 use data_avalanche_state::{DocStore, PipelineDocs, SlotDoc, SnapshotStatus, TableSnapshotDoc};
 use data_avalanche_storage::{ObjectStoreVersioned, ObjectVersion, StoreError, VersionedStore};
@@ -147,10 +147,10 @@ where
 }
 
 /// What an [`Ears`] observer heard.
-#[derive(Debug, Clone, Copy, PartialEq, Eq)]
+#[derive(Debug, Clone, PartialEq, Eq)]
 pub(crate) enum Heard {
     Flushed { rows: u64 },
-    Committed { rows: u64 },
+    Committed { table: String, rows: u64 },
     CommitFailed,
     ChunkRead,
 }
@@ -183,9 +183,12 @@ impl Observer for Ears {
         self.0.lock().unwrap().push(Heard::Flushed { rows });
     }
 
-    fn committed(&self, rows: u64, took: Duration) {
+    fn committed(&self, table: &TableRef, rows: u64, _: CommitCost, took: Duration) {
         self.1.lock().unwrap().push(took);
-        self.0.lock().unwrap().push(Heard::Committed { rows });
+        self.0.lock().unwrap().push(Heard::Committed {
+            table: table.to_string(),
+            rows,
+        });
     }
 
     fn commit_failed(&self) {
diff --git a/crates/data-avalanche-pipeline/src/writer.rs b/crates/data-avalanche-pipeline/src/writer.rs
index 010a6b3..2c78ac8 100644
--- a/crates/data-avalanche-pipeline/src/writer.rs
+++ b/crates/data-avalanche-pipeline/src/writer.rs
@@ -660,8 +660,14 @@ mod tests {
         assert_eq!(
             r.ears.heard(),
             [
-                Heard::Committed { rows: 2 },
-                Heard::Committed { rows: 1 },
+                Heard::Committed {
+                    table: "public.a".into(),
+                    rows: 2
+                },
+                Heard::Committed {
+                    table: "public.b".into(),
+                    rows: 1
+                },
                 Heard::Flushed { rows: 3 },
                 Heard::Flushed { rows: 3 },
             ]
@@ -773,7 +779,10 @@ mod tests {
             [
                 Heard::CommitFailed,
                 Heard::CommitFailed,
-                Heard::Committed { rows: 1 },
+                Heard::Committed {
+                    table: "public.a".into(),
+                    rows: 1
+                },
                 Heard::CommitFailed,
                 Heard::Flushed { rows: 2 },
             ]
diff --git a/crates/data-avalanche-sink-delta/src/sink.rs b/crates/data-avalanche-sink-delta/src/sink.rs
index 4882573..00faf76 100644
--- a/crates/data-avalanche-sink-delta/src/sink.rs
+++ b/crates/data-avalanche-sink-delta/src/sink.rs
@@ -986,6 +986,7 @@ mod tests {
                 version: 1,
                 cost: CommitCost {
                     files_rewritten: 0,
+                    rows_copied: 0,
                     files: Some(1)
                 }
             }
@@ -1017,6 +1018,7 @@ mod tests {
             cost,
             CommitCost {
                 files_rewritten: 0,
+                rows_copied: 0,
                 files: Some(1)
             }
         );
@@ -1026,7 +1028,12 @@ mod tests {
         else {
             panic!("committed")
         };
-        assert_eq!(cost.files_rewritten, 1, "the MERGE rewrote the seed's file");
+        assert_eq!(
+            (cost.files_rewritten, cost.rows_copied),
+            (1, 1),
+            "the MERGE rewrote the seed's file, row 2 copied unchanged"
+        );
+
         let facts = s.facts(orders().table()).await.unwrap().expect("a table");
         let url = local(&dir).table_url(orders().table()).unwrap();
         assert_eq!(facts.location, Some(url.to_string()));
````

- [ ] **Step 2: Run them to see them fail**

```bash
export PATH="$HOME/.cargo/bin:$PATH"
unset OTEL_EXPORTER_OTLP_ENDPOINT DATA_AVALANCHE_CLOUD DATA_AVALANCHE_BLESS DATA_AVALANCHE_SKIP_GCS \
  DATA_AVALANCHE_E2E_SOURCE DATA_AVALANCHE_MYSQL DATA_AVALANCHE_IT DATA_AVALANCHE_GCS_BUCKET \
  GOOGLE_SERVICE_ACCOUNT_PATH
cargo test -p data-avalanche-pipeline --lib writer
cargo test -p data-avalanche-sink-delta --lib cost
```

Expected: neither compiles: `method committed has 5 parameters but the declaration in trait
Observer::committed has 3`; `struct CommitCost has no field named rows_copied`.

- [ ] **Step 3: Carry the table and the cost to the observer**

````diff
diff --git a/crates/data-avalanche-api/src/live.rs b/crates/data-avalanche-api/src/live.rs
index 6cb4013..905610c 100644
--- a/crates/data-avalanche-api/src/live.rs
+++ b/crates/data-avalanche-api/src/live.rs
@@ -441,6 +441,7 @@ mod tests {
             version: 18,
             cost: CommitCost {
                 files_rewritten: 6,
+                rows_copied: 0,
                 files: Some(820),
             },
             at: now,
diff --git a/crates/data-avalanche-api/src/tables.rs b/crates/data-avalanche-api/src/tables.rs
index b5d98ae..f520af9 100644
--- a/crates/data-avalanche-api/src/tables.rs
+++ b/crates/data-avalanche-api/src/tables.rs
@@ -1118,6 +1118,7 @@ mod tests {
             version: 3,
             cost: CommitCost {
                 files_rewritten: rewritten,
+                rows_copied: 0,
                 files: Some(files),
             },
             at: Utc::now(),
diff --git a/crates/data-avalanche-cluster/src/controller.rs b/crates/data-avalanche-cluster/src/controller.rs
index ded6c54..ef20efb 100644
--- a/crates/data-avalanche-cluster/src/controller.rs
+++ b/crates/data-avalanche-cluster/src/controller.rs
@@ -15,8 +15,10 @@ use std::time::{Duration, SystemTime, UNIX_EPOCH};
 use chrono::{DateTime, Utc};
 use data_avalanche_config::{Attention, Pipeline};
 use data_avalanche_core::{
-    SchemaChange, Sink, SourceConnector, SourceDetail, SourceError, SourcePosition, TableRef,
+    CommitCost, SchemaChange, Sink, SourceConnector, SourceDetail, SourceError, SourcePosition,
+    TableRef,
 };
+
 use data_avalanche_pipeline::{
     Backoff, Command, CommitGuard, Exit, Hooks, Observer, Phase, PipelineWorker, Recovery, Tuning,
     WorkerDeps, WorkerError, WorkerHandle, WorkerStatus,
@@ -454,7 +456,7 @@ impl Observer for Observed {
         self.metrics.flushed(rows, took);
     }
 
-    fn committed(&self, rows: u64, took: Duration) {
+    fn committed(&self, _: &TableRef, rows: u64, _: CommitCost, took: Duration) {
         self.metrics.committed(rows, took);
     }
 
diff --git a/crates/data-avalanche-cluster/src/history.rs b/crates/data-avalanche-cluster/src/history.rs
index b448e2f..8992a7c 100644
--- a/crates/data-avalanche-cluster/src/history.rs
+++ b/crates/data-avalanche-cluster/src/history.rs
@@ -486,6 +486,7 @@ mod tests {
                 version: 3,
                 cost: CommitCost {
                     files_rewritten: rows / 10,
+                    rows_copied: 0,
                     files: Some(12),
                 },
                 at: now - TimeDelta::seconds(secs),
diff --git a/crates/data-avalanche-core/src/sink.rs b/crates/data-avalanche-core/src/sink.rs
index 480b3f2..3a5c8c5 100644
--- a/crates/data-avalanche-core/src/sink.rs
+++ b/crates/data-avalanche-core/src/sink.rs
@@ -258,6 +258,9 @@ pub struct SinkStats {
 pub struct CommitCost {
     /// Files the commit replaced or removed.
     pub files_rewritten: u64,
+    /// Rows the commit rewrote unchanged because they share a file with a changed row.
+    pub rows_copied: u64,
+
     /// The table's files after the commit; `None` when the sink doesn't count them.
     pub files: Option<u64>,
 }
diff --git a/crates/data-avalanche-pipeline/src/observe.rs b/crates/data-avalanche-pipeline/src/observe.rs
index 4d0c37c..75e0b2f 100644
--- a/crates/data-avalanche-pipeline/src/observe.rs
+++ b/crates/data-avalanche-pipeline/src/observe.rs
@@ -5,7 +5,7 @@
 use std::fmt::Debug;
 use std::time::Duration;
 
-use data_avalanche_core::{SchemaChange, TableRef};
+use data_avalanche_core::{CommitCost, SchemaChange, TableRef};
 
 /// The owner's ears; every method defaults to nothing, and none may block.
 pub trait Observer: Send + Sync + Debug {
@@ -15,11 +15,11 @@ pub trait Observer: Send + Sync + Debug {
         let _ = (rows, took);
     }
 
-    /// A table's change set was committed: the rows it wrote, and how long its commit took,
-    /// retries and their backoff included. A set the sink skipped as already covered wrote
-    /// nothing and isn't reported.
-    fn committed(&self, rows: u64, took: Duration) {
-        let _ = (rows, took);
+    /// `table`'s change set was committed: the rows it wrote, what the commit cost the sink, and
+    /// how long it took, retries and their backoff included. A set the sink skipped as already
+    /// covered wrote nothing and isn't reported.
+    fn committed(&self, table: &TableRef, rows: u64, cost: CommitCost, took: Duration) {
+        let _ = (table, rows, cost, took);
     }
 
     /// A commit attempt failed: a transient failure that is retried, or the sink's refusal.
diff --git a/crates/data-avalanche-pipeline/src/status.rs b/crates/data-avalanche-pipeline/src/status.rs
index 1f08c72..6da21b0 100644
--- a/crates/data-avalanche-pipeline/src/status.rs
+++ b/crates/data-avalanche-pipeline/src/status.rs
@@ -447,6 +447,7 @@ mod tests {
             version: secs as u64,
             cost: CommitCost {
                 files_rewritten: rows,
+                rows_copied: 0,
                 files: Some(10),
             },
             at: DateTime::from_timestamp(secs, 0).unwrap(),
@@ -470,6 +471,7 @@ mod tests {
             f.cost,
             Some(CommitCost {
                 files_rewritten: 3,
+                rows_copied: 0,
                 files: Some(10)
             })
         );
@@ -522,6 +524,7 @@ mod tests {
             f.cost,
             Some(CommitCost {
                 files_rewritten: 3,
+                rows_copied: 0,
                 files: Some(10)
             })
         );
diff --git a/crates/data-avalanche-pipeline/src/writer.rs b/crates/data-avalanche-pipeline/src/writer.rs
index 2c78ac8..d693032 100644
--- a/crates/data-avalanche-pipeline/src/writer.rs
+++ b/crates/data-avalanche-pipeline/src/writer.rs
@@ -260,7 +260,8 @@ impl Writer {
                         at: chrono::Utc::now(),
                         took: at.elapsed(),
                     }));
-                    observer.committed(rows, at.elapsed());
+                    observer.committed(&cs.table, rows, cost, at.elapsed());
+
                     span.record("outcome", "committed");
                     self.degraded(None);
                     return Ok(None);
diff --git a/crates/data-avalanche-sink-delta/src/sink.rs b/crates/data-avalanche-sink-delta/src/sink.rs
index 00faf76..e3e47f9 100644
--- a/crates/data-avalanche-sink-delta/src/sink.rs
+++ b/crates/data-avalanche-sink-delta/src/sink.rs
@@ -252,6 +252,7 @@ impl DeltaSink {
             .map_err(|_| permanent(format!("owner epoch {}", marker.owner_epoch)))?;
         let mut table = h.table().clone();
         let mut rewritten = 0;
+        let mut copied = 0;
         if cs.truncate {
             // The clear carries the fence but no position: a crash before the MERGE replays both.
             table = match truncate(table, self.props(marker.owner_epoch, txn_version, None)).await {
@@ -288,6 +289,7 @@ impl DeltaSink {
             match merge(table, cs, &types, props, self.config.merge_memory_limit).await {
                 Ok((t, metrics)) => {
                     rewritten += metrics.num_target_files_removed as u64;
+                    copied += metrics.num_target_rows_copied as u64;
                     self.count(|s| s.add(&metrics));
                     table = t;
                 }
@@ -314,6 +316,7 @@ impl DeltaSink {
             version,
             cost: CommitCost {
                 files_rewritten: rewritten,
+                rows_copied: copied,
                 files,
             },
         }))
````

- [ ] **Step 4: Run the tests and the gates**

```bash
cargo test -p data-avalanche-pipeline --lib writer
cargo test -p data-avalanche-sink-delta --lib cost
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Expected: `writer` 22 passed; `cost` 2 passed (`a_commit_reports_its_cost_and_the_facts_follow`
sees the seed's file rewritten and row 2 copied); the gates clean.

- [ ] **Step 5: Commit**

```bash
git add crates
git commit -m "feat(core,sink-delta,pipeline): a commit's rows copied, and its table and cost to the observer (DA-OBS-10)"
```

### Task 2: The new series, per table, and a live node exporting them

**Files:**
- Modify: `crates/data-avalanche-telemetry/src/lib.rs`, `crates/data-avalanche-cluster/src/controller.rs`,
  `crates/data-avalanche-core/src/{sink,lib}.rs`, `crates/data-avalanche-sink-delta/src/sink.rs`,
  `tests/sink/scenarios.rs`
- Test: `crates/data-avalanche-telemetry/tests/metrics.rs`, `tests/catalogue.rs`; `controller.rs`
  (its `mod tests`); `crates/data-avalanche/tests/e2e/observability.rs`

**Interfaces:**
- Consumes: Task 1's `Observer::committed(table, rows, cost, took)` and `CommitCost.rows_copied`.
- Produces (re-exported at the telemetry crate's root):
  - `pub enum JobOutcome { Completed, Failed, Cancelled }`;
  - `pub struct Written { pub rows: u64, pub files_rewritten: u64, pub rows_copied: u64 }`
    (`Clone, Copy, Default, PartialEq, Eq, Debug`);
  - `PipelineMetrics::committed(&self, table: &str, written: Written, took: Duration)` (replaces
    `committed(rows, took)`), `binlog_expire_seconds(&self, Option<u64>)` (`None` drops the
    series), `snapshot_job_ended(&self, JobOutcome)`; `status` also creates the outcomes at 0;
  - `Totals { source_reconnects, rows_read }` (the MERGE cost fields go);
  - the series `data_avalanche_binlog_expire_seconds`, `data_avalanche_snapshot_jobs_total
    {outcome}`; `table` on `rows_written_total` and the MERGE cost with `per_table`.
  - `Sink::stats` and `SinkStats` are gone.

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/crates/data-avalanche-cluster/src/controller.rs b/crates/data-avalanche-cluster/src/controller.rs
index ef20efb..b013aa5 100644
--- a/crates/data-avalanche-cluster/src/controller.rs
+++ b/crates/data-avalanche-cluster/src/controller.rs
@@ -2010,6 +2010,10 @@ mod tests {
             format!("data_avalanche_transaction_buffer_bytes{{{P}}} 0"),
             format!("data_avalanche_sink_soft_dropped_columns{{{P}}} 0"),
             format!(r#"data_avalanche_snapshot_state{{{P},state="running"}} 0"#),
+            // The reference sink measures no cost: the commits count none.
+            format!("data_avalanche_sink_merge_files_rewritten_total{{{P}}} 0"),
+            format!("data_avalanche_sink_merge_rows_copied_total{{{P}}} 0"),
+            format!(r#"data_avalanche_snapshot_jobs_total{{{P},outcome="failed"}} 0"#),
         ] {
             assert!(line(&text, &metric), "{metric}\n{text}");
         }
@@ -2024,10 +2028,81 @@ mod tests {
                 "{family}\n{text}"
             );
         }
-        assert!(
-            !text.contains("data_avalanche_binlog_lag_seconds{"),
-            "a PostgreSQL source has no binlog: {text}"
+        for binlog in [
+            "data_avalanche_binlog_lag_seconds{",
+            "data_avalanche_binlog_expire_seconds{",
+        ] {
+            assert!(
+                !text.contains(binlog),
+                "a PostgreSQL source has no binlog: {text}"
+            );
+        }
+    }
+
+    /// With `per_table`, a reload away, each table's writes are counted under its name.
+    #[tokio::test(start_paused = true)]
+    async fn per_table_counts_each_table_s_writes() {
+        let store = ScriptedStore::new();
+        let docs = pipeline_docs();
+        let f = TestFactory::new(&["a", "b"]);
+        let mut n = node("n1", &store, &docs, &f);
+        until(&mut n.status, "running", is(Actual::Running)).await;
+        // Renamed as well: the new name says the reload was taken.
+        let mut per_table = pipeline();
+        per_table.name = "q".into();
+        per_table.sink.metrics.per_table = true;
+        n.updates
+            .send(Update::Reconfigure(Box::new(per_table)))
+            .unwrap();
+        eventually("the reload is taken", || {
+            n.metrics.encode().contains(r#"pipeline="q""#)
+        })
+        .await;
+        f.source.commit(
+            FakeTxn::new()
+                .insert(&t("a"), row(1))
+                .insert(&t("a"), row(2))
+                .insert(&t("b"), row(1)),
         );
+        let q = P.replace(r#"pipeline="p""#, r#"pipeline="q""#);
+        let written = |table: &str, n: u64| {
+            format!(r#"data_avalanche_rows_written_total{{{q},table="public.{table}"}} {n}"#)
+        };
+
+        eventually("each table's rows", || {
+            let text = n.metrics.encode();
+            line(&text, &written("a", 2)) && line(&text, &written("b", 1))
+        })
+        .await;
+    }
+
+    /// A MySQL or MariaDB source's binlog expiry is exported beside its lag; a server that never
+    /// expires its binlogs, or one not read yet, has none.
+    #[tokio::test(start_paused = true)]
+    async fn the_binlog_s_expiry_is_exported_beside_its_lag() {
+        let store = ScriptedStore::new();
+        let docs = pipeline_docs();
+        let f = TestFactory::new(&["a"]);
+        let detail = |expire: Option<u64>| {
+            SourceDetail::Mysql(data_avalanche_core::MySqlDetail {
+                head: f.source.wal_end(),
+                binlog_expire_seconds: expire,
+            })
+        };
+        f.source.set_detail(Some(detail(Some(604_800))));
+        let mut n = node("n1", &store, &docs, &f);
+        until(&mut n.status, "running", is(Actual::Running)).await;
+        let expire = format!("data_avalanche_binlog_expire_seconds{{{P}}} 604800");
+        eventually("the server's expiry", || line(&n.metrics.encode(), &expire)).await;
+        let gone = || {
+            !n.metrics
+                .encode()
+                .contains("data_avalanche_binlog_expire_seconds{")
+        };
+        f.source.set_detail(Some(detail(None)));
+        eventually("never expired, no series", gone).await;
+        f.source.set_detail(None);
+        eventually("unread, no series", gone).await;
     }
 
     /// A session that follows one which left a change pending keeps that start until its stream
@@ -2756,6 +2831,9 @@ mod tests {
         assert!(done.finished_at.is_some());
         assert_eq!(f.ids("a"), [1, 2, 3]);
         assert_eq!(f.builds(), 2, "the job's restart");
+        let completed =
+            format!(r#"data_avalanche_snapshot_jobs_total{{{P},outcome="completed"}} 1"#);
+        eventually("the job counted", || line(&n.metrics.encode(), &completed)).await;
     }
 
     /// The owner records its lease, its tables' halts and its jobs' ends, each about its object
@@ -2842,6 +2920,8 @@ mod tests {
             done.error.as_deref(),
             Some(format!("1 of 1 tables failed: public.a ({error})").as_str())
         );
+        let failed = format!(r#"data_avalanche_snapshot_jobs_total{{{P},outcome="failed"}} 1"#);
+        eventually("the job counted", || line(&n.metrics.encode(), &failed)).await;
     }
 
     /// A job left by an earlier owner is followed by the next: its term's first worker takes
diff --git a/crates/data-avalanche-telemetry/tests/catalogue.rs b/crates/data-avalanche-telemetry/tests/catalogue.rs
index 51bd642..9d480be 100644
--- a/crates/data-avalanche-telemetry/tests/catalogue.rs
+++ b/crates/data-avalanche-telemetry/tests/catalogue.rs
@@ -5,8 +5,8 @@ use std::collections::BTreeSet;
 use std::time::Duration;
 
 use data_avalanche_telemetry::{
-    LeaseState, Metrics, PipelineLabels, PipelineStatus, RenewFailure, RowsRead, SnapshotState,
-    Totals,
+    JobOutcome, LeaseState, Metrics, PipelineLabels, PipelineStatus, RenewFailure, RowsRead,
+    SnapshotState, Totals, Written,
 };
 
 const PIPELINE: &[&str] = &["pipeline", "source_host", "source_db"];
@@ -24,6 +24,7 @@ const CATALOGUE: &[(&str, Option<&[&str]>)] = &[
     // Source health
     ("data_avalanche_wal_lag_bytes", Some(&[])),
     ("data_avalanche_binlog_lag_seconds", Some(&[])),
+    ("data_avalanche_binlog_expire_seconds", Some(&[])),
     ("data_avalanche_source_reconnects_total", Some(&[])),
     // Snapshot
     ("data_avalanche_snapshot_rows_done", Some(&[])),
@@ -32,6 +33,7 @@ const CATALOGUE: &[(&str, Option<&[&str]>)] = &[
         "data_avalanche_snapshot_chunk_duration_seconds_count",
         Some(&[]),
     ),
+    ("data_avalanche_snapshot_jobs_total", Some(&["outcome"])),
     ("data_avalanche_reconcile_log_entries", Some(&[])),
     ("data_avalanche_reconcile_log_keys", Some(&[])),
     // Sink
@@ -58,6 +60,7 @@ const CATALOGUE: &[(&str, Option<&[&str]>)] = &[
     ),
     ("data_avalanche_cluster_members", None),
     ("data_avalanche_owned_pipelines", None),
+    ("data_avalanche_config_generation", None),
     ("data_avalanche_ring_generation", None),
     // Status
     ("data_avalanche_pipeline_status", Some(&["status"])),
@@ -77,6 +80,12 @@ const CATALOGUE: &[(&str, Option<&[&str]>)] = &[
 const PER_TABLE: &[(&str, &[&str])] = &[
     ("data_avalanche_snapshot_rows_done", &["table"]),
     ("data_avalanche_snapshot_state", &["table", "state"]),
+    ("data_avalanche_rows_written_total", &["table"]),
+    (
+        "data_avalanche_sink_merge_files_rewritten_total",
+        &["table"],
+    ),
+    ("data_avalanche_sink_merge_rows_copied_total", &["table"]),
 ];
 
 fn labels() -> PipelineLabels {
@@ -116,6 +125,8 @@ fn everything(per_table: bool) -> Metrics {
     p.renewed(Duration::from_millis(5));
     p.wal_lag_bytes(Some(1));
     p.binlog_lag(Some(Duration::from_secs(1)));
+    p.binlog_expire_seconds(Some(1));
+    p.snapshot_job_ended(JobOutcome::Failed);
     p.snapshot_rows_done(&[("public.a".to_owned(), 5)]);
     p.snapshot_state(&[("public.a".to_owned(), SnapshotState::Running)]);
     p.halted_tables(0);
@@ -126,13 +137,19 @@ fn everything(per_table: bool) -> Metrics {
     p.transaction_buffer_bytes(0);
     p.soft_dropped_columns(0);
     p.flushed(1, Duration::from_millis(1));
-    p.committed(1, Duration::from_millis(1));
+    p.committed(
+        "public.a",
+        Written {
+            rows: 1,
+            files_rewritten: 1,
+            rows_copied: 1,
+        },
+        Duration::from_millis(1),
+    );
     p.commit_failed();
     p.chunk_read(Duration::from_millis(1));
     p.totals(Totals {
         source_reconnects: 1,
-        sink_merge_files_rewritten: 1,
-        sink_merge_rows_copied: 1,
         rows_read: RowsRead {
             insert: 1,
             ..RowsRead::default()
@@ -140,6 +157,7 @@ fn everything(per_table: bool) -> Metrics {
     });
     m.owned_by(1);
     m.set_cluster_members(1);
+    m.set_config_generation(1);
     m.set_ring_generation(1);
     m.gossip_probe_rtt(Duration::from_millis(1));
     m
@@ -166,7 +184,7 @@ fn every_mandatory_series_is_exported_with_its_labels() {
 }
 
 #[test]
-fn per_table_adds_the_table_label_to_the_snapshot_series_only() {
+fn per_table_adds_the_table_label_to_the_per_table_series_only() {
     let found = samples(&everything(true).encode());
     for (name, extra) in PER_TABLE {
         let want: BTreeSet<String> = PIPELINE
diff --git a/crates/data-avalanche-telemetry/tests/metrics.rs b/crates/data-avalanche-telemetry/tests/metrics.rs
index 45300a7..70332e4 100644
--- a/crates/data-avalanche-telemetry/tests/metrics.rs
+++ b/crates/data-avalanche-telemetry/tests/metrics.rs
@@ -1,8 +1,8 @@
 use std::time::Duration;
 
 use data_avalanche_telemetry::{
-    LeaseState, Metrics, PipelineLabels, PipelineStatus, Reading, RenewFailure, RowsRead,
-    SnapshotState, Suspicion, Totals,
+    JobOutcome, LeaseState, Metrics, PipelineLabels, PipelineStatus, Reading, RenewFailure,
+    RowsRead, SnapshotState, Suspicion, Totals, Written,
 };
 
 const L: &str = r#"pipeline="orders",source_host="db1",source_db="shop""#;
@@ -106,8 +106,6 @@ fn counters_keep_counting_across_workers() {
     let p = m.pipeline(labels(), false);
     let totals = |n| Totals {
         source_reconnects: n,
-        sink_merge_files_rewritten: 10 * n,
-        sink_merge_rows_copied: 100 * n,
         rows_read: RowsRead {
             insert: n,
             update: 2 * n,
@@ -124,18 +122,6 @@ fn counters_keep_counting_across_workers() {
         samples(&text, "data_avalanche_source_reconnects_total"),
         [format!("data_avalanche_source_reconnects_total{{{L}}} 4")]
     );
-    assert_eq!(
-        samples(&text, "data_avalanche_sink_merge_files_rewritten_total"),
-        [format!(
-            "data_avalanche_sink_merge_files_rewritten_total{{{L}}} 40"
-        )]
-    );
-    assert_eq!(
-        samples(&text, "data_avalanche_sink_merge_rows_copied_total"),
-        [format!(
-            "data_avalanche_sink_merge_rows_copied_total{{{L}}} 400"
-        )]
-    );
     assert_eq!(
         samples(&text, "data_avalanche_rows_read_total"),
         [
@@ -189,15 +175,16 @@ fn a_pipeline_the_node_no_longer_owns_loses_its_series_but_its_renew_failures()
             insert: 1,
             ..RowsRead::default()
         },
-        ..Totals::default()
     });
     p.replication_lag(Duration::from_secs(1));
     p.binlog_lag(Some(Duration::from_secs(1)));
+    p.binlog_expire_seconds(Some(86_400));
+    p.snapshot_job_ended(JobOutcome::Failed);
     p.transaction_buffer_bytes(1);
     p.soft_dropped_columns(1);
     p.snapshot_state(&[("public.a".to_owned(), SnapshotState::Running)]);
     p.flushed(1, Duration::from_millis(1));
-    p.committed(1, Duration::from_millis(1));
+    p.committed("public.a", written(1, 1, 1), Duration::from_millis(1));
     p.commit_failed();
     p.chunk_read(Duration::from_millis(1));
     m.owned_by(1);
@@ -298,16 +285,25 @@ fn the_thresholds_sit_beside_what_they_bound() {
     assert!(!m.encode().contains("data_avalanche_lag_target_seconds{"));
 }
 
+fn written(rows: u64, files_rewritten: u64, rows_copied: u64) -> Written {
+    Written {
+        rows,
+        files_rewritten,
+        rows_copied,
+    }
+}
+
 /// A flush and a commit are observed when they happen: the histograms count each one, the
-/// commit's series carry the sink type, and a failed attempt counts once.
+/// commit's series carry the sink type, a commit's rows and cost add up over the pipeline's
+/// tables, and a failed attempt counts once.
 #[test]
 fn flushes_and_commits_are_timed_and_counted() {
     let m = Metrics::new();
     let p = m.pipeline(labels(), false);
     p.flushed(40, Duration::from_millis(30));
     p.flushed(2, Duration::from_millis(10));
-    p.committed(25, Duration::from_millis(20));
-    p.committed(15, Duration::from_millis(20));
+    p.committed("public.a", written(25, 3, 100), Duration::from_millis(20));
+    p.committed("public.b", written(15, 1, 7), Duration::from_millis(20));
     p.commit_failed();
     p.chunk_read(Duration::from_millis(8));
     let text = m.encode();
@@ -317,6 +313,8 @@ fn flushes_and_commits_are_timed_and_counted() {
         format!("data_avalanche_flush_rows_count{{{L}}} 2"),
         format!("data_avalanche_flush_rows_sum{{{L}}} 42.0"),
         format!("data_avalanche_rows_written_total{{{L}}} 40"),
+        format!("data_avalanche_sink_merge_files_rewritten_total{{{L}}} 4"),
+        format!("data_avalanche_sink_merge_rows_copied_total{{{L}}} 107"),
         format!("data_avalanche_sink_commit_duration_seconds_count{{{L},{s}}} 2"),
         format!("data_avalanche_sink_commit_failures_total{{{L},{s}}} 1"),
         format!("data_avalanche_snapshot_chunk_duration_seconds_count{{{L}}} 1"),
@@ -522,3 +520,80 @@ fn the_event_counters_count() {
         ["data_avalanche_events_dropped_total 1"]
     );
 }
+
+/// With `per_table`, the rows written and the MERGE cost are counted per table, and their sum is
+/// the pipeline's; the node losing the pipeline drops every table's series.
+#[test]
+fn per_table_counts_each_tables_writes_and_their_cost() {
+    let m = Metrics::new();
+    let p = m.pipeline(labels(), true);
+    p.committed("public.a", written(25, 3, 100), Duration::from_millis(20));
+    p.committed("public.b", written(15, 1, 7), Duration::from_millis(20));
+    p.committed("public.a", written(5, 2, 0), Duration::from_millis(20));
+    let text = m.encode();
+    for (name, a, b) in [
+        ("data_avalanche_rows_written_total", 30, 15),
+        ("data_avalanche_sink_merge_files_rewritten_total", 5, 1),
+        ("data_avalanche_sink_merge_rows_copied_total", 100, 7),
+    ] {
+        assert_eq!(
+            samples(&text, name),
+            [
+                format!(r#"{name}{{{L},table="public.a"}} {a}"#),
+                format!(r#"{name}{{{L},table="public.b"}} {b}"#),
+            ]
+        );
+    }
+    p.remove();
+    let text = m.encode();
+    assert!(!text.contains(r#"table="public."#), "{text}");
+}
+
+/// The binlog's expiry, in seconds, beside the lag it bounds; unknown, or never expiring, it has
+/// no series.
+#[test]
+fn the_binlog_expiry_sits_beside_the_binlog_lag() {
+    let m = Metrics::new();
+    let p = m.pipeline(labels(), false);
+    p.binlog_expire_seconds(Some(604_800));
+    assert_eq!(
+        samples(&m.encode(), "data_avalanche_binlog_expire_seconds"),
+        [format!(
+            "data_avalanche_binlog_expire_seconds{{{L}}} 604800"
+        )]
+    );
+    p.binlog_expire_seconds(None);
+    assert!(!m.encode().contains("data_avalanche_binlog_expire_seconds{"));
+}
+
+/// The snapshot jobs that ended, by outcome: every outcome is at zero once the node holds the
+/// pipeline, so a first failure is an increase; a new owner counts from zero again.
+#[test]
+fn snapshot_jobs_count_by_outcome_from_zero() {
+    let m = Metrics::new();
+    let p = m.pipeline(labels(), false);
+    p.status(PipelineStatus::Running);
+    let jobs = "data_avalanche_snapshot_jobs_total";
+    assert_eq!(
+        samples(&m.encode(), jobs),
+        [
+            format!(r#"{jobs}{{{L},outcome="cancelled"}} 0"#),
+            format!(r#"{jobs}{{{L},outcome="completed"}} 0"#),
+            format!(r#"{jobs}{{{L},outcome="failed"}} 0"#),
+        ]
+    );
+    p.snapshot_job_ended(JobOutcome::Completed);
+    p.snapshot_job_ended(JobOutcome::Failed);
+    p.snapshot_job_ended(JobOutcome::Failed);
+    p.status(PipelineStatus::Paused);
+    assert_eq!(
+        samples(&m.encode(), jobs),
+        [
+            format!(r#"{jobs}{{{L},outcome="cancelled"}} 0"#),
+            format!(r#"{jobs}{{{L},outcome="completed"}} 1"#),
+            format!(r#"{jobs}{{{L},outcome="failed"}} 2"#),
+        ]
+    );
+    p.remove();
+    assert!(samples(&m.encode(), jobs).is_empty());
+}
diff --git a/crates/data-avalanche/tests/e2e/observability.rs b/crates/data-avalanche/tests/e2e/observability.rs
index ed80ed3..363cb7d 100644
--- a/crates/data-avalanche/tests/e2e/observability.rs
+++ b/crates/data-avalanche/tests/e2e/observability.rs
@@ -43,6 +43,15 @@ const LIVE: &[(&str, &str)] = &[
     ("data_avalanche_snapshot_state", r#",state="running""#),
     ("data_avalanche_snapshot_state", r#",state="waiting""#),
     ("data_avalanche_snapshot_chunk_duration_seconds_count", ""),
+    (
+        "data_avalanche_snapshot_jobs_total",
+        r#",outcome="completed""#,
+    ),
+    ("data_avalanche_snapshot_jobs_total", r#",outcome="failed""#),
+    (
+        "data_avalanche_snapshot_jobs_total",
+        r#",outcome="cancelled""#,
+    ),
     ("data_avalanche_reconcile_log_entries", ""),
     ("data_avalanche_reconcile_log_keys", ""),
     (
@@ -137,10 +146,23 @@ async fn a_running_pipeline_exports_the_catalogue() {
     for node in [
         "data_avalanche_cluster_members",
         "data_avalanche_owned_pipelines",
+        "data_avalanche_config_generation",
         "data_avalanche_ring_generation",
     ] {
         assert!(sample(&text, node, "", "").is_some(), "{node}:\n{text}");
     }
+    // The server's binlog expiry, as the pipeline's live figures read it; PostgreSQL has none.
+    let expire = sample(&text, "data_avalanche_binlog_expire_seconds", &labels, "");
+    if e.source.is_postgres() {
+        assert_eq!(expire, None, "{text}");
+    } else {
+        let live = format!("/v1/pipelines/{}/live", e.test);
+        let (code, v) = p.call("GET", &live).await;
+        assert_eq!(code, 200, "{v}");
+        let read = v["source"]["detail"]["binlog_expire_seconds"].as_f64();
+        assert_eq!(expire, read, "{v}\n{text}");
+    }
+
     assert!(
         !text
             .lines()
````

- [ ] **Step 2: Run them to see them fail**

```bash
cargo test -p data-avalanche-telemetry
cargo test -p data-avalanche-cluster --lib controller
```

Expected: the telemetry tests don't compile (`unresolved imports
data_avalanche_telemetry::JobOutcome, data_avalanche_telemetry::Written`, `no method named
binlog_expire_seconds`, `missing fields sink_merge_files_rewritten and sink_merge_rows_copied`);
the controller's compile and 5 fail: `timed out waiting until the server's expiry`, `… each
table's rows`, `… the job counted` (twice), and the reads test without the MERGE cost and the
jobs' series.


- [ ] **Step 3: Implement the series and wire them**

````diff
diff --git a/crates/data-avalanche-cluster/src/controller.rs b/crates/data-avalanche-cluster/src/controller.rs
index b013aa5..da6f0ac 100644
--- a/crates/data-avalanche-cluster/src/controller.rs
+++ b/crates/data-avalanche-cluster/src/controller.rs
@@ -28,7 +28,8 @@ use data_avalanche_state::{
     PipelineDocs, RemovalDoc, Removals, RequestsDoc, SnapshotJobDoc, StatusDoc,
 };
 use data_avalanche_telemetry::{
-    Metrics, PipelineLabels, PipelineMetrics, PipelineStatus, RowsRead, SnapshotState, Totals,
+    JobOutcome, Metrics, PipelineLabels, PipelineMetrics, PipelineStatus, RowsRead, SnapshotState,
+    Totals, Written,
 };
 use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
 use tokio::task::JoinHandle;
@@ -456,8 +457,13 @@ impl Observer for Observed {
         self.metrics.flushed(rows, took);
     }
 
-    fn committed(&self, _: &TableRef, rows: u64, _: CommitCost, took: Duration) {
-        self.metrics.committed(rows, took);
+    fn committed(&self, table: &TableRef, rows: u64, cost: CommitCost, took: Duration) {
+        let written = Written {
+            rows,
+            files_rewritten: cost.files_rewritten,
+            rows_copied: cost.rows_copied,
+        };
+        self.metrics.committed(&table.to_string(), written, took);
     }
 
     fn commit_failed(&self) {
@@ -594,7 +600,6 @@ fn now_micros() -> i64 {
 struct Running {
     handle: WorkerHandle,
     task: JoinHandle<Result<Exit, WorkerError>>,
-    sink: Arc<dyn Sink>,
     /// Held while the worker is in Phase 0.
     permit: Option<OwnedSemaphorePermit>,
     /// A pause was sent and not yet undone.
@@ -1350,7 +1355,7 @@ impl PipelineController {
         let parts = self.factory.build(&self.pipeline)?;
         let deps = WorkerDeps {
             source: parts.source,
-            sink: Arc::clone(&parts.sink),
+            sink: parts.sink,
             docs: self.docs.clone(),
             owner_epoch: run.owner_epoch,
             guard: run.guard.clone(),
@@ -1372,7 +1377,6 @@ impl PipelineController {
                 tokio::time::sleep(jitter).await;
                 worker.run().await
             }),
-            sink: parts.sink,
             permit: Some(permit),
             paused: false,
             logged: HashSet::new(),
@@ -1722,8 +1726,17 @@ impl PipelineController {
         );
     }
 
-    /// A snapshot job that ended, completed or failed.
+    /// A snapshot job that ended, completed or failed: counted, and recorded.
     fn job_ended(&self, job: &SnapshotJobDoc) {
+        let outcome = match job.status {
+            JobStatus::Queued | JobStatus::Running => None,
+            JobStatus::Completed => Some(JobOutcome::Completed),
+            JobStatus::Failed => Some(JobOutcome::Failed),
+            JobStatus::Cancelled => Some(JobOutcome::Cancelled),
+        };
+        if let Some(outcome) = outcome {
+            self.metrics.snapshot_job_ended(outcome);
+        }
         let Some((kind, severity, text)) = job_event(&self.pipeline.name, job) else {
             return;
         };
@@ -1769,6 +1782,10 @@ impl PipelineController {
             _ => None,
         });
         m.binlog_lag(st.source_behind);
+        m.binlog_expire_seconds(match &st.source {
+            Some(SourceDetail::Mysql(my)) => my.binlog_expire_seconds,
+            _ => None,
+        });
         pending.carry(&mut w.lag_session, &st);
         m.replication_lag(lag(pending.since(), now_micros()));
         m.transaction_buffer_bytes(st.buffer_bytes);
@@ -1794,12 +1811,9 @@ impl PipelineController {
             })
             .collect();
         m.snapshot_state(&states);
-        let sink = w.sink.stats();
         let read = st.rows_read;
         m.totals(Totals {
             source_reconnects: st.reconnects,
-            sink_merge_files_rewritten: sink.files_rewritten,
-            sink_merge_rows_copied: sink.rows_copied,
             rows_read: RowsRead {
                 insert: read.insert,
                 update: read.update,
diff --git a/crates/data-avalanche-core/src/lib.rs b/crates/data-avalanche-core/src/lib.rs
index 40a50d0..1270c5d 100644
--- a/crates/data-avalanche-core/src/lib.rs
+++ b/crates/data-avalanche-core/src/lib.rs
@@ -34,8 +34,8 @@ pub use position::{PositionError, SourcePosition};
 pub use schema::{ColumnSchema, HaltReason, TableSchema, canonical_logical, hop2_compatible};
 pub use sink::{
     CommitCost, CommitMarker, CommitOutcome, EvolveOutcome, PartitionField, PartitionTransform,
-    SchemaOp, Sink, SinkCapabilities, SinkError, SinkKind, SinkStats, SinkTableState, TableFacts,
-    TableSpec, TransformKind, WriteMode,
+    SchemaOp, Sink, SinkCapabilities, SinkError, SinkKind, SinkTableState, TableFacts, TableSpec,
+    TransformKind, WriteMode,
 };
 pub use source::{
     ChangeStream, Checkpoint, Chunk, ChunkVisibility, InFlightTxn, KeysetCursor, MySqlDetail,
diff --git a/crates/data-avalanche-core/src/sink.rs b/crates/data-avalanche-core/src/sink.rs
index 3a5c8c5..42531a7 100644
--- a/crates/data-avalanche-core/src/sink.rs
+++ b/crates/data-avalanche-core/src/sink.rs
@@ -241,19 +241,9 @@ pub enum EvolveOutcome {
     },
 }
 
-/// What a sink has done since it was built, for the metrics (System-Overview §Observability: the
-/// MERGE cost signals, D-MS.15). A sink that doesn't measure them reports zeros.
-#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
-pub struct SinkStats {
-    /// Files a commit replaced or removed (`data_avalanche_sink_merge_files_rewritten`).
-    pub files_rewritten: u64,
-    /// Rows rewritten unchanged because they share a file with a changed row
-    /// (`data_avalanche_sink_merge_rows_copied`).
-    pub rows_copied: u64,
-}
-
-/// What one commit cost, for the table's figures on the pipeline's page (D-MS.15: a MERGE that
-/// rewrites most of the table's files is the cost driver).
+/// What one commit cost, for the table's figures on the pipeline's page and the MERGE cost
+/// metrics (D-MS.15: a MERGE that rewrites most of the table's files is the cost driver). A sink
+/// that doesn't measure it reports zeros.
 #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
 pub struct CommitCost {
     /// Files the commit replaced or removed.
@@ -330,10 +320,7 @@ impl SinkError {
 pub trait Sink: Send + Sync {
     fn kind(&self) -> SinkKind;
     fn capabilities(&self) -> &SinkCapabilities;
-    /// Totals since the sink was built.
-    fn stats(&self) -> SinkStats {
-        SinkStats::default()
-    }
+
     async fn table_state(&self, table: &TableRef) -> Result<SinkTableState, SinkError>;
     /// The table as the sink holds it now, for the table's page; `None` when the table is absent
     /// or the sink says nothing. Any node may ask: it reads the table, not the writer's memory.
diff --git a/crates/data-avalanche-sink-delta/src/sink.rs b/crates/data-avalanche-sink-delta/src/sink.rs
index e3e47f9..f5abb3b 100644
--- a/crates/data-avalanche-sink-delta/src/sink.rs
+++ b/crates/data-avalanche-sink-delta/src/sink.rs
@@ -7,8 +7,8 @@ use arrow_array::RecordBatch;
 use async_trait::async_trait;
 use data_avalanche_core::{
     CommitCost, CommitMarker, CommitOutcome, EvolveOutcome, SchemaDelta, SchemaOp, Sink,
-    SinkCapabilities, SinkError, SinkKind, SinkStats, SinkTableState, SourcePosition,
-    TableChangeSet, TableFacts, TableRef, TableSpec, TransformKind, WriteMode,
+    SinkCapabilities, SinkError, SinkKind, SinkTableState, SourcePosition, TableChangeSet,
+    TableFacts, TableRef, TableSpec, TransformKind, WriteMode,
 };
 use deltalake::DeltaTableError;
 use deltalake::kernel::Transaction;
@@ -28,7 +28,8 @@ use crate::write::{check_columns, check_keys, marker_only, merge, truncate};
 pub const COMMIT_ATTEMPTS: usize = 3;
 
 /// What the sink has done since it was built (the merge metrics of Data-Flow §Delta Lake
-/// realization, item 4; M10 exports them).
+/// realization, item 4), for its tests and the load bench. The node's metrics count each
+/// commit's [`CommitCost`] instead.
 #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
 pub struct DeltaStats {
     pub commits: u64,
@@ -39,11 +40,10 @@ pub struct DeltaStats {
     pub rows_inserted: u64,
     pub rows_updated: u64,
     pub rows_deleted: u64,
-    /// Rows rewritten unchanged because they share a file with a changed row
-    /// (`data_avalanche_sink_merge_rows_copied`).
+    /// Rows rewritten unchanged because they share a file with a changed row.
     pub rows_copied: u64,
     pub files_added: u64,
-    /// Files a MERGE replaced or a truncate removed (`data_avalanche_sink_merge_files_rewritten`).
+    /// Files a MERGE replaced or a truncate removed.
     pub files_removed: u64,
 }
 
@@ -333,14 +333,6 @@ impl Sink for DeltaSink {
         &self.capabilities
     }
 
-    fn stats(&self) -> SinkStats {
-        let s = DeltaSink::stats(self);
-        SinkStats {
-            files_rewritten: s.files_removed,
-            rows_copied: s.rows_copied,
-        }
-    }
-
     async fn table_state(&self, table: &TableRef) -> Result<SinkTableState, SinkError> {
         self.with_table(table, async |h| {
             if !h.refresh().await? {
diff --git a/crates/data-avalanche-sink-delta/tests/sink/scenarios.rs b/crates/data-avalanche-sink-delta/tests/sink/scenarios.rs
index 46d1034..c259a71 100644
--- a/crates/data-avalanche-sink-delta/tests/sink/scenarios.rs
+++ b/crates/data-avalanche-sink-delta/tests/sink/scenarios.rs
@@ -2,7 +2,7 @@
 
 use data_avalanche_core::{
     ColumnSchema, ColumnValueType, CommitOutcome, EvolveOutcome, SchemaChange, SchemaDelta, Sink,
-    SinkStats, TableRef, TableSchema, TableSpec,
+    TableRef, TableSchema, TableSpec,
 };
 use data_avalanche_sink_delta::{DeltaLocation, TableDefaults};
 use deltalake::DeltaTable;
@@ -144,14 +144,7 @@ pub async fn truncate_then_rows(location: DeltaLocation) {
         ),
         (1, 2, 1)
     );
-    // The sink-neutral totals the metrics read.
-    assert_eq!(
-        Sink::stats(&s),
-        SinkStats {
-            files_rewritten: after.files_removed,
-            rows_copied: after.rows_copied,
-        }
-    );
+
     let mut clear = cs(30, vec![], vec![]);
     clear.truncate = true;
     commit(&s, clear, 1).await;
diff --git a/crates/data-avalanche-telemetry/src/lib.rs b/crates/data-avalanche-telemetry/src/lib.rs
index 1d897a5..33387cb 100644
--- a/crates/data-avalanche-telemetry/src/lib.rs
+++ b/crates/data-avalanche-telemetry/src/lib.rs
@@ -2,9 +2,10 @@
 //! node's gauges, and a handle per pipeline that sets that pipeline's series.
 //!
 //! Every pipeline series carries `{pipeline, source_host, source_db}`; a `table` label is added
-//! only with `sink.metrics.per_table`, and only to `snapshot_rows_done` and `snapshot_state`. The
-//! sink's commit series add `sink_type`. Counter families get the OpenMetrics `_total` suffix on
-//! their samples (`data_avalanche_source_reconnects_total`).
+//! only with `sink.metrics.per_table`, and only to `snapshot_rows_done`, `snapshot_state`,
+//! `rows_written` and the MERGE cost (`sink_merge_files_rewritten`, `sink_merge_rows_copied`).
+//! The sink's commit series add `sink_type`. Counter families get the OpenMetrics `_total` suffix
+//! on their samples (`data_avalanche_source_reconnects_total`).
 
 use std::collections::BTreeSet;
 use std::sync::atomic::AtomicU64;
@@ -167,6 +168,26 @@ impl SnapshotState {
     }
 }
 
+/// `data_avalanche_snapshot_jobs_total{outcome}`: how a snapshot job ended.
+#[derive(Debug, Clone, Copy, PartialEq, Eq)]
+pub enum JobOutcome {
+    Completed,
+    Failed,
+    Cancelled,
+}
+
+impl JobOutcome {
+    const ALL: [Self; 3] = [Self::Completed, Self::Failed, Self::Cancelled];
+
+    fn label(self) -> &'static str {
+        match self {
+            Self::Completed => "completed",
+            Self::Failed => "failed",
+            Self::Cancelled => "cancelled",
+        }
+    }
+}
+
 /// The labels every series of a pipeline carries, and the sink type its commit series add.
 #[derive(Debug, Clone, PartialEq, Eq)]
 pub struct PipelineLabels {
@@ -218,11 +239,20 @@ impl RowsRead {
 #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
 pub struct Totals {
     pub source_reconnects: u64,
-    pub sink_merge_files_rewritten: u64,
-    pub sink_merge_rows_copied: u64,
     pub rows_read: RowsRead,
 }
 
+/// What a table's commit wrote, and what it cost the sink.
+#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
+pub struct Written {
+    /// Upserts and deletes.
+    pub rows: u64,
+    /// Files the commit replaced or removed.
+    pub files_rewritten: u64,
+    /// Rows the commit rewrote unchanged because they share a file with a changed row.
+    pub rows_copied: u64,
+}
+
 #[derive(Debug)]
 struct Families {
     pipeline_status: Family<Labels, Gauge>,
@@ -262,7 +292,9 @@ struct Families {
     flush_rows: HistogramFamily,
     transaction_buffer_bytes: Family<Labels, Gauge>,
     binlog_lag: Family<Labels, Seconds>,
+    binlog_expire: Family<Labels, Gauge>,
     snapshot_state: Family<Labels, Gauge>,
+    snapshot_jobs: Family<Labels, Counter>,
     snapshot_chunk_duration: HistogramFamily,
     sink_commit_duration: HistogramFamily,
     sink_commit_failures: Family<Labels, Counter>,
@@ -340,7 +372,9 @@ impl Metrics {
             flush_rows: Family::new_with_constructor(rows),
             transaction_buffer_bytes: Family::default(),
             binlog_lag: Family::default(),
+            binlog_expire: Family::default(),
             snapshot_state: Family::default(),
+            snapshot_jobs: Family::default(),
             snapshot_chunk_duration: Family::new_with_constructor(duration),
             sink_commit_duration: Family::new_with_constructor(duration),
             sink_commit_failures: Family::default(),
@@ -512,11 +546,21 @@ impl Metrics {
             "How far the binlog stream reads behind the server's newest event; 0 once at it",
             f.binlog_lag.clone(),
         );
+        r.register(
+            "binlog_expire_seconds",
+            "How long the source server keeps its binlogs (binlog_expire_logs_seconds)",
+            f.binlog_expire.clone(),
+        );
         r.register(
             "snapshot_state",
             "Running table snapshots, by state",
             f.snapshot_state.clone(),
         );
+        r.register(
+            "snapshot_jobs",
+            "The pipeline's snapshot jobs that ended, by outcome",
+            f.snapshot_jobs.clone(),
+        );
         r.register(
             "snapshot_chunk_duration_seconds",
             "How long a snapshot chunk's read took",
@@ -658,6 +702,8 @@ struct Seen {
     tables: BTreeSet<String>,
     /// The tables `snapshot_state` has series of (with `per_table`).
     state_tables: BTreeSet<String>,
+    /// The tables `rows_written` and the MERGE cost have series of (with `per_table`).
+    written_tables: BTreeSet<String>,
 }
 
 /// One pipeline's series. The controller that owns the pipeline sets them; [`Self::remove`]
@@ -712,6 +758,8 @@ impl PipelineMetrics {
         }
     }
 
+    /// The pipeline's state, set while this node holds it. The snapshot jobs' outcomes start
+    /// here, at zero: the first job that fails is then an increase.
     pub fn status(&self, status: PipelineStatus) {
         for s in PipelineStatus::ALL {
             let labels = self.labels().with(&[("status", s.label())]);
@@ -720,6 +768,20 @@ impl PipelineMetrics {
                 .get_or_create(&labels)
                 .set(i64::from(s == status));
         }
+        for o in JobOutcome::ALL {
+            self.families
+                .snapshot_jobs
+                .get_or_create(&self.labels().with(&[("outcome", o.label())]))
+                .inc_by(0);
+        }
+    }
+
+    /// A snapshot job of the pipeline ended.
+    pub fn snapshot_job_ended(&self, outcome: JobOutcome) {
+        self.families
+            .snapshot_jobs
+            .get_or_create(&self.labels().with(&[("outcome", outcome.label())]))
+            .inc();
     }
 
     pub fn lease(&self, state: LeaseState) {
@@ -860,6 +922,22 @@ impl PipelineMetrics {
         }
     }
 
+    /// `None` drops the series: the source isn't a binlog, the server never expires its binlogs,
+    /// or it hasn't been read yet.
+    pub fn binlog_expire_seconds(&self, seconds: Option<u64>) {
+        match seconds {
+            Some(s) => {
+                self.families
+                    .binlog_expire
+                    .get_or_create(&self.base())
+                    .set(gauge(s));
+            }
+            None => {
+                self.families.binlog_expire.remove(&self.base());
+            }
+        }
+    }
+
     /// The running snapshots' states: with `per_table`, each table's series is 1 on its state; else
     /// each state counts its tables. A table whose snapshot ended loses its series.
     pub fn snapshot_state(&self, tables: &[(String, SnapshotState)]) {
@@ -911,12 +989,34 @@ impl PipelineMetrics {
             .observe(took.as_secs_f64());
     }
 
-    /// A table's commit landed: the rows it wrote, and how long it took.
-    pub fn committed(&self, rows: u64, took: Duration) {
+    /// `table`'s commit landed: what it wrote and cost, counted for the table with `per_table`,
+    /// else for the pipeline; and how long it took.
+    pub fn committed(&self, table: &str, written: Written, took: Duration) {
         let f = &self.families;
-        f.rows_written.get_or_create(&self.base()).inc_by(rows);
+        let (labels, per_table) = self
+            .labels
+            .lock()
+            .unwrap_or_else(PoisonError::into_inner)
+            .clone();
+        let counted = if per_table {
+            self.seen
+                .lock()
+                .unwrap_or_else(PoisonError::into_inner)
+                .written_tables
+                .insert(table.to_owned());
+            labels.with(&[("table", table)])
+        } else {
+            labels.with(&[])
+        };
+        f.rows_written.get_or_create(&counted).inc_by(written.rows);
+        f.sink_merge_files_rewritten
+            .get_or_create(&counted)
+            .inc_by(written.files_rewritten);
+        f.sink_merge_rows_copied
+            .get_or_create(&counted)
+            .inc_by(written.rows_copied);
         f.sink_commit_duration
-            .get_or_create(&self.labels().sink())
+            .get_or_create(&labels.sink())
             .observe(took.as_secs_f64());
     }
 
@@ -951,16 +1051,6 @@ impl PipelineMetrics {
             now.source_reconnects,
             last.source_reconnects,
         );
-        add(
-            &f.sink_merge_files_rewritten,
-            now.sink_merge_files_rewritten,
-            last.sink_merge_files_rewritten,
-        );
-        add(
-            &f.sink_merge_rows_copied,
-            now.sink_merge_rows_copied,
-            last.sink_merge_rows_copied,
-        );
         for op in RowOp::ALL {
             let (now, last) = (now.rows_read.get(op), last.rows_read.get(op));
             let by = if now >= last { now - last } else { now };
@@ -1005,6 +1095,7 @@ impl PipelineMetrics {
         for family in [
             &f.wal_lag_bytes,
             &f.wal_lag_threshold,
+            &f.binlog_expire,
             &f.halted_tables,
             &f.reconcile_log_entries,
             &f.reconcile_log_keys,
@@ -1034,7 +1125,22 @@ impl PipelineMetrics {
             f.snapshot_state
                 .remove(&self.labels().with(&[("state", s.label())]));
         }
+        for o in JobOutcome::ALL {
+            f.snapshot_jobs
+                .remove(&self.labels().with(&[("outcome", o.label())]));
+        }
         let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
+        for table in std::mem::take(&mut seen.written_tables) {
+            let labels = self.labels().with(&[("table", &table)]);
+            for family in [
+                &f.rows_written,
+                &f.sink_merge_files_rewritten,
+                &f.sink_merge_rows_copied,
+            ] {
+                family.remove(&labels);
+            }
+        }
+
         for table in std::mem::take(&mut seen.tables) {
             f.snapshot_rows_done
                 .remove(&self.labels().with(&[("table", &table)]));
````

- [ ] **Step 4: Run the tests, the gates and the E2E**

```bash
cargo test -p data-avalanche-telemetry
cargo test -p data-avalanche-cluster --lib controller
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
test-infra/up.sh
export DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1
cargo test -p data-avalanche --features e2e-hooks --test e2e observability -- --test-threads=1
DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e observability -- --test-threads=1
unset DATA_AVALANCHE_IT DATA_AVALANCHE_SKIP_GCS
```

Expected: the telemetry tests pass (`metrics` 21, `catalogue` 3); the controller's 66 pass; the
gates clean; the observability E2E 3/3 on each source (MySQL 8.4's default expiry, 30 days, is
the scrape's and the live figures').

- [ ] **Step 5: Commit**

```bash
git add crates
git commit -m "feat(telemetry,cluster): the binlog expiry, the snapshot jobs by outcome, the rows written and the MERGE cost per table (DA-OBS-10, DA-OBS-11)"
```

### Task 3: The alert rules

**Files:**
- Modify: `deploy/prometheus/alerts.yaml`, `deploy/prometheus/alerts.test.yaml`
- Test: `crates/data-avalanche-telemetry/tests/catalogue.rs`, `Cargo.toml` (dev-dependencies)

**Interfaces:**
- Consumes: Task 2's series; M17a's `lag_target_seconds` and `wal_lag_threshold_bytes`.
- Produces: the alerts by name (Task 6's runbook has a section for each), the job
  `data-avalanche` (Task 5's ServiceMonitor names it), `RUNBOOKS`, `carried(name)` and
  `NODE_LABELLED` in the catalogue test (Task 4 uses them).

- [ ] **Step 1: Write the failing test**

````diff
diff --git a/crates/data-avalanche-telemetry/Cargo.toml b/crates/data-avalanche-telemetry/Cargo.toml
index fe0ccc9..1ea4e51 100644
--- a/crates/data-avalanche-telemetry/Cargo.toml
+++ b/crates/data-avalanche-telemetry/Cargo.toml
@@ -23,6 +23,9 @@ tracing-subscriber = { workspace = true, features = ["registry"] }
 [dev-dependencies]
 data-avalanche-testkit.workspace = true
 rcgen.workspace = true
+serde-saphyr.workspace = true
+serde_json.workspace = true
 tempfile.workspace = true
+
 reqwest = { workspace = true, features = ["blocking"] }
 tokio = { workspace = true, features = ["rt", "macros", "net", "io-util", "time"] }
diff --git a/crates/data-avalanche-telemetry/tests/catalogue.rs b/crates/data-avalanche-telemetry/tests/catalogue.rs
index 9d480be..6362e6e 100644
--- a/crates/data-avalanche-telemetry/tests/catalogue.rs
+++ b/crates/data-avalanche-telemetry/tests/catalogue.rs
@@ -234,28 +234,72 @@ fn selectors(text: &str) -> Vec<(String, Vec<String>)> {
     found
 }
 
-/// The example alert rules (`deploy/prometheus/alerts.yaml`, roadmap M10) name only series of
-/// the catalogue, and match only on the labels those carry; promtool runs them in CI.
+/// The node series of the catalogue with labels of their own, which `CATALOGUE` can't say: the
+/// alert rules match on them.
+const NODE_LABELLED: &[(&str, &[&str])] = &[
+    ("data_avalanche_gossip_suspicions_total", &["direction"]),
+    ("data_avalanche_process_memory_limit_bytes", &[]),
+];
+
+/// The labels a catalogued series carries; a histogram's bucket, named by its `_count`, adds `le`.
+fn carried(name: &str) -> Vec<&'static str> {
+    if let Some(histogram) = name.strip_suffix("_bucket") {
+        let mut labels = carried(&format!("{histogram}_count"));
+        labels.push("le");
+        return labels;
+    }
+    if let Some((_, extra)) = CATALOGUE.iter().find(|(n, _)| *n == name) {
+        return match extra {
+            Some(extra) => PIPELINE.iter().chain(*extra).copied().collect(),
+            None => Vec::new(),
+        };
+    }
+    let (_, labels) = NODE_LABELLED
+        .iter()
+        .find(|(n, _)| *n == name)
+        .unwrap_or_else(|| panic!("{name} isn't in the catalogue"));
+    labels.to_vec()
+}
+
+const RUNBOOKS: &str = "https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/";
+
+/// The alert rules (`deploy/prometheus/alerts.yaml`, DA-OBS-11) name only series of the
+/// catalogue and match only on the labels those carry; each has a severity, a summary and a
+/// description, and a runbook: the section of the site's Alerts runbook named after it. promtool
+/// runs them in CI.
 #[test]
-fn the_alert_rules_name_only_catalogued_series_and_labels() {
-    let rules = include_str!(concat!(
+fn the_alert_rules_name_only_catalogued_series_and_have_a_runbook() {
+    let text = include_str!(concat!(
         env!("CARGO_MANIFEST_DIR"),
         "/../../deploy/prometheus/alerts.yaml"
     ));
-    let named = selectors(rules);
-    assert_eq!(named.len(), 6, "{named:?}");
-    for (name, labels) in named {
-        let (_, extra) = CATALOGUE
-            .iter()
-            .find(|(n, _)| *n == name)
-            .unwrap_or_else(|| panic!("{name} isn't in the catalogue"));
-        let carried: Vec<&str> = PIPELINE
-            .iter()
-            .chain(extra.unwrap_or_default())
-            .copied()
-            .collect();
-        for label in labels {
-            assert!(carried.contains(&label.as_str()), "{name} has no {label}");
+    let rules: serde_json::Value = serde_saphyr::from_str(text).expect("the rules parse");
+    let mut count = 0;
+    for group in rules["groups"].as_array().expect("groups") {
+        for rule in group["rules"].as_array().expect("a group's rules") {
+            count += 1;
+            let alert = rule["alert"].as_str().expect("an alert");
+            let severity = rule["labels"]["severity"].as_str();
+            assert!(
+                matches!(severity, Some("critical" | "warning" | "info")),
+                "{alert}: {severity:?}"
+            );
+            let runbook = format!("{RUNBOOKS}#{}", alert.to_lowercase());
+            assert_eq!(
+                rule["annotations"]["runbook_url"].as_str(),
+                Some(runbook.as_str()),
+                "{alert}"
+            );
+            for key in ["summary", "description"] {
+                assert!(rule["annotations"][key].is_string(), "{alert}: {key}");
+            }
+            for (name, labels) in selectors(rule["expr"].as_str().expect("an expr")) {
+                let carried = carried(&name);
+                for label in labels {
+                    assert!(carried.contains(&label.as_str()), "{name} has no {label}");
+                }
+            }
         }
     }
+    assert_eq!(count, 23, "the rules alerts.test.yaml tests");
 }
````

- [ ] **Step 2: Run it to see it fail**

```bash
cargo test -p data-avalanche-telemetry --test catalogue
```

Expected: `the_alert_rules_name_only_catalogued_series_and_have_a_runbook` fails:
`DataAvalancheReplicationLag`, `left: None`, `right: Some(".../runbooks/alerts/#dataavalanchereplicationlag")`.

- [ ] **Step 3: Write the rules and their tests**

`alerts.test.yaml` checks each rule just before it fires and when it does; its values are what
`promtool` computes (an `increase` over a full window is exact; a `rate` over a window the series
doesn't yet fill grows with it, hence `DataAvalancheMergeAmplification` firing at 49 minutes).

````diff
diff --git a/deploy/prometheus/alerts.test.yaml b/deploy/prometheus/alerts.test.yaml
index b97afa8..8372fa3 100644
--- a/deploy/prometheus/alerts.test.yaml
+++ b/deploy/prometheus/alerts.test.yaml
@@ -1,95 +1,477 @@
-# promtool test rules deploy/prometheus/alerts.test.yaml (CI: the check job).
+# promtool test rules deploy/prometheus/alerts.test.yaml (CI: the check job). One group of
+# tests per group of rules; each rule is checked just before it fires and when it does.
 rule_files:
-  - alerts.yaml
+- alerts.yaml
 evaluation_interval: 1m
 tests:
-  - interval: 1m
-    input_series:
-      - series: 'data_avalanche_replication_lag_seconds{pipeline="orders",source_host="db1",source_db="shop"}'
-        values: "30 90x10"
-      - series: 'data_avalanche_lease_state{pipeline="orders",source_host="db1",source_db="shop",state="degraded"}'
-        values: "0 1x5"
-      - series: 'data_avalanche_halted_tables{pipeline="orders",source_host="db1",source_db="shop"}'
-        values: "0 2"
-      - series: 'data_avalanche_pipeline_status{pipeline="orders",source_host="db1",source_db="shop",status="error"}'
-        values: "0 1"
-      - series: 'data_avalanche_wal_lag_bytes{pipeline="orders",source_host="db1",source_db="shop"}'
-        values: "1073741824 21474836480x15"
-      - series: 'data_avalanche_events_dropped_total{instance="node-a:8080"}'
-        values: "0x20 3x20"
-    alert_rule_test:
-      - eval_time: 5m
-        alertname: DataAvalancheReplicationLag
-        exp_alerts: []
-      - eval_time: 6m
-        alertname: DataAvalancheReplicationLag
-        exp_alerts:
-          - exp_labels:
-              severity: warning
-              pipeline: orders
-              source_host: db1
-              source_db: shop
-            exp_annotations:
-              summary: "orders is 1m 30s behind its source"
-      - eval_time: 2m
-        alertname: DataAvalancheLeaseDegraded
-        exp_alerts: []
-      - eval_time: 3m
-        alertname: DataAvalancheLeaseDegraded
-        exp_alerts:
-          - exp_labels:
-              severity: warning
-              pipeline: orders
-              source_host: db1
-              source_db: shop
-              state: degraded
-            exp_annotations:
-              summary: "orders's lease isn't renewed"
-      - eval_time: 0m
-        alertname: DataAvalancheTablesHalted
-        exp_alerts: []
-      - eval_time: 1m
-        alertname: DataAvalancheTablesHalted
-        exp_alerts:
-          - exp_labels:
-              severity: warning
-              pipeline: orders
-              source_host: db1
-              source_db: shop
-            exp_annotations:
-              summary: "orders has 2 halted tables"
-      - eval_time: 1m
-        alertname: DataAvalanchePipelineError
-        exp_alerts:
-          - exp_labels:
-              severity: critical
-              pipeline: orders
-              source_host: db1
-              source_db: shop
-              status: error
-            exp_annotations:
-              summary: "orders is in ERROR"
-      - eval_time: 10m
-        alertname: DataAvalancheWalLag
-        exp_alerts: []
-      - eval_time: 11m
-        alertname: DataAvalancheWalLag
-        exp_alerts:
-          - exp_labels:
-              severity: warning
-              pipeline: orders
-              source_host: db1
-              source_db: shop
-            exp_annotations:
-              summary: "orders's slot retains 20GiB of WAL"
-      - eval_time: 15m
-        alertname: DataAvalancheEventsDropped
-        exp_alerts: []
-      - eval_time: 22m
-        alertname: DataAvalancheEventsDropped
-        exp_alerts:
-          - exp_labels:
-              severity: warning
-              instance: "node-a:8080"
-            exp_annotations:
-              summary: "node-a:8080 dropped events from the cluster's timeline"
+- interval: 1m
+  input_series:
+  - series: 'up{instance="node-a:8080",job="data-avalanche"}'
+    values: 1x20
+  - series: 'up{instance="node-b:8080",job="data-avalanche"}'
+    values: 1 0x10
+  - series: 'data_avalanche_events_dropped_total{instance="node-a:8080",job="data-avalanche"}'
+    values: 0x20 3x20
+  - series: 'process_resident_memory_bytes{instance="node-a:8080",job="data-avalanche"}'
+    values: 500 950x15
+  - series: 'data_avalanche_process_memory_limit_bytes{instance="node-a:8080",job="data-avalanche"}'
+    values: 1000x16
+  - series: 'data_avalanche_gossip_suspicions_total{direction="received",instance="node-a:8080",job="data-avalanche"}'
+    values: 0x5 10x20
+  - series: 'data_avalanche_gossip_suspicions_total{direction="raised",instance="node-a:8080",job="data-avalanche"}'
+    values: 0x5 10x20
+  alert_rule_test:
+  - eval_time: 2m
+    alertname: DataAvalancheNodeDown
+    exp_alerts: []
+  - eval_time: 3m
+    alertname: DataAvalancheNodeDown
+    exp_alerts:
+    - exp_labels:
+        severity: critical
+        instance: 'node-b:8080'
+        job: data-avalanche
+      exp_annotations:
+        summary: 'node-b:8080 is down'
+        description: Prometheus hasn't scraped the node for 2 minutes. Its pipelines move to the other nodes once their leases expire.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchenodedown'
+  - eval_time: 15m
+    alertname: DataAvalancheEventsDropped
+    exp_alerts: []
+  - eval_time: 22m
+    alertname: DataAvalancheEventsDropped
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        instance: 'node-a:8080'
+        job: data-avalanche
+      exp_annotations:
+        summary: 'node-a:8080 dropped events from the cluster''s timeline'
+        description: 'The timeline has gaps: the state store kept failing, or events came faster than the node writes them.'
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheeventsdropped'
+  - eval_time: 10m
+    alertname: DataAvalancheMemoryNearLimit
+    exp_alerts: []
+  - eval_time: 11m
+    alertname: DataAvalancheMemoryNearLimit
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        instance: 'node-a:8080'
+        job: data-avalanche
+      exp_annotations:
+        summary: 'node-a:8080 uses 95% of its memory limit'
+        description: Over 90% of the container's memory limit for 10 minutes.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchememorynearlimit'
+  - eval_time: 5m
+    alertname: DataAvalancheGossipSuspicions
+    exp_alerts: []
+  - eval_time: 6m
+    alertname: DataAvalancheGossipSuspicions
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        instance: 'node-a:8080'
+        job: data-avalanche
+        direction: received
+      exp_annotations:
+        summary: 'node-a:8080 was suspected 10 times in 15 minutes'
+        description: Other members' probes of the node keep failing; it refutes each, but its leases may move.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchegossipsuspicions'
+- interval: 1m
+  input_series:
+  - series: 'up{instance="node-a:8080",job="data-avalanche"}'
+    values: 1x20
+  - series: 'up{instance="node-b:8080",job="data-avalanche"}'
+    values: 1x20
+  - series: 'up{instance="node-c:8080",job="data-avalanche"}'
+    values: 1x20
+  - series: 'data_avalanche_cluster_members{instance="node-a:8080",job="data-avalanche"}'
+    values: 3x20
+  - series: 'data_avalanche_cluster_members{instance="node-b:8080",job="data-avalanche"}'
+    values: 3x20
+  - series: 'data_avalanche_cluster_members{instance="node-c:8080",job="data-avalanche"}'
+    values: 3 2x20
+  - series: 'data_avalanche_config_generation{instance="node-a:8080",job="data-avalanche"}'
+    values: 4x20
+  - series: 'data_avalanche_config_generation{instance="node-b:8080",job="data-avalanche"}'
+    values: 4 5x20
+  - series: 'data_avalanche_config_generation{instance="node-c:8080",job="data-avalanche"}'
+    values: 4 5x20
+  alert_rule_test:
+  - eval_time: 5m
+    alertname: DataAvalancheMembersMissing
+    exp_alerts: []
+  - eval_time: 6m
+    alertname: DataAvalancheMembersMissing
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        instance: 'node-c:8080'
+        job: data-avalanche
+      exp_annotations:
+        summary: 'node-c:8080 sees 2 members, fewer than the nodes up'
+        description: 'The node''s gossip doesn''t reach every running node: the cluster may be split into groups.'
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchemembersmissing'
+  - eval_time: 10m
+    alertname: DataAvalancheConfigGenerationsDiffer
+    exp_alerts: []
+  - eval_time: 11m
+    alertname: DataAvalancheConfigGenerationsDiffer
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        job: data-avalanche
+      exp_annotations:
+        summary: The nodes run different config generations
+        description: For 10 minutes, a node hasn't applied the newest config generation (the newest is 5).
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheconfiggenerationsdiffer'
+- interval: 1m
+  input_series:
+  - series: 'data_avalanche_lease_state{pipeline="orders",source_host="db1",source_db="shop",state="degraded"}'
+    values: 0 1x5
+  - series: 'data_avalanche_lease_renew_failures_total{pipeline="orders",source_host="db1",source_db="shop",class="lost",instance="node-a:8080",job="data-avalanche"}'
+    values: 0x5 1x20
+  - series: 'data_avalanche_lease_renew_failures_total{pipeline="orders",source_host="db1",source_db="shop",class="transient",instance="node-a:8080",job="data-avalanche"}'
+    values: 0x5 9x20
+  alert_rule_test:
+  - eval_time: 2m
+    alertname: DataAvalancheLeaseDegraded
+    exp_alerts: []
+  - eval_time: 3m
+    alertname: DataAvalancheLeaseDegraded
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+        state: degraded
+      exp_annotations:
+        summary: orders's lease isn't renewed
+        description: The node's renewals of the pipeline's lease fail; it stops the pipeline at the lease's safety deadline.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheleasedegraded'
+  - eval_time: 5m
+    alertname: DataAvalancheLeaseLost
+    exp_alerts: []
+  - eval_time: 6m
+    alertname: DataAvalancheLeaseLost
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+        instance: 'node-a:8080'
+        job: data-avalanche
+        class: lost
+      exp_annotations:
+        summary: 'node-a:8080 lost orders''s lease'
+        description: The pipeline stopped on this node and runs again on whichever node takes its lease.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheleaselost'
+- interval: 1m
+  input_series:
+  - series: 'data_avalanche_replication_lag_seconds{pipeline="orders",source_host="db1",source_db="shop"}'
+    values: 30 90x10 700x30
+  - series: 'data_avalanche_lag_target_seconds{pipeline="orders",source_host="db1",source_db="shop"}'
+    values: 60x45
+  - series: 'data_avalanche_pipeline_status{pipeline="orders",source_host="db1",source_db="shop",status="error"}'
+    values: 0 1
+  - series: 'data_avalanche_pipeline_status{pipeline="audit",source_host="db1",source_db="shop",status="paused"}'
+    values: 1x70
+  - series: 'data_avalanche_pipeline_status{pipeline="audit",source_host="db1",source_db="shop",status="running"}'
+    values: '0x70'
+  - series: 'data_avalanche_halted_tables{pipeline="orders",source_host="db1",source_db="shop"}'
+    values: 0 2
+  - series: 'data_avalanche_source_reconnects_total{pipeline="orders",source_host="db1",source_db="shop"}'
+    values: 0x5 10x20
+  alert_rule_test:
+  - eval_time: 5m
+    alertname: DataAvalancheReplicationLag
+    exp_alerts: []
+  - eval_time: 6m
+    alertname: DataAvalancheReplicationLag
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+      exp_annotations:
+        summary: orders is 1m 30s behind its source
+        description: Above its lag_target for 5 minutes.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchereplicationlag'
+  - eval_time: 27m
+    alertname: DataAvalancheReplicationLag
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+      exp_annotations:
+        summary: orders is 11m 40s behind its source
+        description: Above its lag_target for 5 minutes.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchereplicationlag'
+    - exp_labels:
+        severity: critical
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+      exp_annotations:
+        summary: orders is 11m 40s behind its source
+        description: Above ten times its lag_target for 15 minutes.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchereplicationlag'
+  - eval_time: 0m
+    alertname: DataAvalanchePipelineError
+    exp_alerts: []
+  - eval_time: 1m
+    alertname: DataAvalanchePipelineError
+    exp_alerts:
+    - exp_labels:
+        severity: critical
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+        status: error
+      exp_annotations:
+        summary: orders is in ERROR
+        description: The pipeline stopped on an error an operator must act on.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchepipelineerror'
+  - eval_time: 59m
+    alertname: DataAvalanchePipelineNotRunning
+    exp_alerts: []
+  - eval_time: 60m
+    alertname: DataAvalanchePipelineNotRunning
+    exp_alerts:
+    - exp_labels:
+        severity: info
+        pipeline: audit
+        source_host: db1
+        source_db: shop
+        status: paused
+      exp_annotations:
+        summary: audit has been paused for an hour
+        description: 'Its source keeps its changes meanwhile: a PostgreSQL slot holds WAL, a MySQL binlog may expire.'
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchepipelinenotrunning'
+  - eval_time: 0m
+    alertname: DataAvalancheTablesHalted
+    exp_alerts: []
+  - eval_time: 1m
+    alertname: DataAvalancheTablesHalted
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+      exp_annotations:
+        summary: orders has 2 halted tables
+        description: The pipeline goes on without them until an operator copies them again.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchetableshalted'
+  - eval_time: 5m
+    alertname: DataAvalancheSourceReconnects
+    exp_alerts: []
+  - eval_time: 6m
+    alertname: DataAvalancheSourceReconnects
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+      exp_annotations:
+        summary: orders reconnected to db1 10 times in 15 minutes
+        description: The stream keeps failing and reopening; the pipeline's log says why.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchesourcereconnects'
+- interval: 1m
+  input_series:
+  - series: 'data_avalanche_wal_lag_bytes{pipeline="orders",source_host="db1",source_db="shop"}'
+    values: 1073741824 21474836480x15
+  - series: 'data_avalanche_wal_lag_threshold_bytes{pipeline="orders",source_host="db1",source_db="shop"}'
+    values: 5368709120x16
+  - series: 'data_avalanche_binlog_lag_seconds{pipeline="audit",source_host="db2",source_db="shop"}'
+    values: 60 4000x10 6000x10
+  - series: 'data_avalanche_binlog_expire_seconds{pipeline="audit",source_host="db2",source_db="shop"}'
+    values: 7200x25
+  alert_rule_test:
+  - eval_time: 10m
+    alertname: DataAvalancheWalLag
+    exp_alerts: []
+  - eval_time: 11m
+    alertname: DataAvalancheWalLag
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+      exp_annotations:
+        summary: orders's slot retains 20GiB of WAL
+        description: Above its threshold for 10 minutes.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchewallag'
+  - eval_time: 5m
+    alertname: DataAvalancheBinlogExpiring
+    exp_alerts: []
+  - eval_time: 6m
+    alertname: DataAvalancheBinlogExpiring
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: audit
+        source_host: db2
+        source_db: shop
+      exp_annotations:
+        summary: audit reads 1h 6m 40s behind, past half its binlogs' expiry
+        description: The server purges the binlogs the stream still needs once the lag reaches binlog_expire_logs_seconds.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchebinlogexpiring'
+  - eval_time: 13m
+    alertname: DataAvalancheBinlogExpiring
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: audit
+        source_host: db2
+        source_db: shop
+      exp_annotations:
+        summary: audit reads 1h 40m 0s behind, past half its binlogs' expiry
+        description: The server purges the binlogs the stream still needs once the lag reaches binlog_expire_logs_seconds.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchebinlogexpiring'
+    - exp_labels:
+        severity: critical
+        pipeline: audit
+        source_host: db2
+        source_db: shop
+      exp_annotations:
+        summary: audit reads 1h 40m 0s behind, past 80% of its binlogs' expiry
+        description: The server purges the binlogs the stream still needs once the lag reaches binlog_expire_logs_seconds.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchebinlogexpiring'
+- interval: 1m
+  input_series:
+  - series: 'data_avalanche_sink_commit_failures_total{pipeline="orders",source_host="db1",source_db="shop",sink_type="delta"}'
+    values: 0x5 20x20
+  - series: 'data_avalanche_sink_commit_duration_seconds_bucket{pipeline="orders",source_host="db1",source_db="shop",sink_type="delta",le="30"}'
+    values: '0x40'
+  - series: 'data_avalanche_sink_commit_duration_seconds_bucket{pipeline="orders",source_host="db1",source_db="shop",sink_type="delta",le="60"}'
+    values: '0x40'
+  - series: 'data_avalanche_sink_commit_duration_seconds_bucket{pipeline="orders",source_host="db1",source_db="shop",sink_type="delta",le="120"}'
+    values: 0+1x40
+  - series: 'data_avalanche_sink_commit_duration_seconds_bucket{pipeline="orders",source_host="db1",source_db="shop",sink_type="delta",le="+Inf"}'
+    values: 0+1x40
+  - series: 'data_avalanche_sink_merge_rows_copied_total{pipeline="orders",source_host="db1",source_db="shop"}'
+    values: 0+1000000x60
+  - series: 'data_avalanche_rows_written_total{pipeline="orders",source_host="db1",source_db="shop"}'
+    values: 0+5000x60
+  alert_rule_test:
+  - eval_time: 5m
+    alertname: DataAvalancheCommitFailures
+    exp_alerts: []
+  - eval_time: 6m
+    alertname: DataAvalancheCommitFailures
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+        sink_type: delta
+      exp_annotations:
+        summary: orders's commits failed 20 times in 15 minutes
+        description: The sink's store throttles or refuses; the pipeline's log says why.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchecommitfailures'
+  - eval_time: 15m
+    alertname: DataAvalancheSlowCommits
+    exp_alerts: []
+  - eval_time: 16m
+    alertname: DataAvalancheSlowCommits
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+        sink_type: delta
+      exp_annotations:
+        summary: orders's slowest commits take 1m 59s
+        description: The 99th percentile of its commits is above a minute for 15 minutes.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheslowcommits'
+  - eval_time: 48m
+    alertname: DataAvalancheMergeAmplification
+    exp_alerts: []
+  - eval_time: 49m
+    alertname: DataAvalancheMergeAmplification
+    exp_alerts:
+    - exp_labels:
+        severity: info
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+      exp_annotations:
+        summary: orders's MERGEs copy 200 rows for each row they write
+        description: 'Each flush rewrites much more of its tables than it changes: over 10,000 rows copied a second.'
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchemergeamplification'
+- interval: 1m
+  input_series:
+  - series: 'data_avalanche_snapshot_jobs_total{pipeline="orders",source_host="db1",source_db="shop",outcome="failed"}'
+    values: 0x5 1x20
+  - series: 'data_avalanche_snapshot_jobs_total{pipeline="orders",source_host="db1",source_db="shop",outcome="completed"}'
+    values: 0x5 3x20
+  - series: 'data_avalanche_snapshot_state{pipeline="orders",source_host="db1",source_db="shop",state="running"}'
+    values: 1x80
+  - series: 'data_avalanche_snapshot_state{pipeline="orders",source_host="db1",source_db="shop",state="waiting"}'
+    values: '0x80'
+  - series: 'data_avalanche_snapshot_rows_done{pipeline="orders",source_host="db1",source_db="shop"}'
+    values: 0+100x10 1000x70
+  - series: 'data_avalanche_snapshot_state{pipeline="audit",source_host="db1",source_db="shop",state="running"}'
+    values: '0x80'
+  - series: 'data_avalanche_snapshot_state{pipeline="audit",source_host="db1",source_db="shop",state="waiting"}'
+    values: 0 2x80
+  - series: 'data_avalanche_snapshot_rows_done{pipeline="audit",source_host="db1",source_db="shop"}'
+    values: '0x80'
+  alert_rule_test:
+  - eval_time: 5m
+    alertname: DataAvalancheSnapshotJobFailed
+    exp_alerts: []
+  - eval_time: 6m
+    alertname: DataAvalancheSnapshotJobFailed
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+        outcome: failed
+      exp_annotations:
+        summary: A snapshot job of orders failed
+        description: The job's tables that failed say why; a job is retried by asking for it again.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchesnapshotjobfailed'
+  - eval_time: 53m
+    alertname: DataAvalancheSnapshotStalled
+    exp_alerts: []
+  - eval_time: 54m
+    alertname: DataAvalancheSnapshotStalled
+    exp_alerts:
+    - exp_labels:
+        severity: warning
+        pipeline: orders
+        source_host: db1
+        source_db: shop
+      exp_annotations:
+        summary: orders's snapshots copied nothing for 30 minutes
+        description: Its running table snapshots read no rows; the source may hold them, or a chunk keeps failing.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchesnapshotstalled'
+  - eval_time: 60m
+    alertname: DataAvalancheSnapshotWaiting
+    exp_alerts: []
+  - eval_time: 61m
+    alertname: DataAvalancheSnapshotWaiting
+    exp_alerts:
+    - exp_labels:
+        severity: info
+        pipeline: audit
+        source_host: db1
+        source_db: shop
+      exp_annotations:
+        summary: audit has 2 table snapshots waiting for an hour
+        description: They read nothing until the transactions or the schema change they wait on end.
+        runbook_url: 'https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchesnapshotwaiting'
diff --git a/deploy/prometheus/alerts.yaml b/deploy/prometheus/alerts.yaml
index 6fccb0b..9db451f 100644
--- a/deploy/prometheus/alerts.yaml
+++ b/deploy/prometheus/alerts.yaml
@@ -1,19 +1,83 @@
-# Example Prometheus alert rules for data-avalanche (roadmap M10): a starting point, to be tuned
-# to each deployment's thresholds. Every series is in the mandatory catalogue (System-Overview
-# §Observability catalogue); alerts.test.yaml exercises each rule:
+# Prometheus alert rules for data-avalanche (1.1.1, DA-OBS-11): a starting set, to be tuned to
+# each deployment. Every data_avalanche_* series is in the mandatory catalogue (System-Overview
+# §Observability catalogue); the per-pipeline thresholds are the ones the nodes export
+# (lag_target, globals.console.attention), so a reload moves the alerts with the console.
+# Assumes the scrape job is named data-avalanche (the chart's ServiceMonitor names it so).
+# alerts.test.yaml exercises each rule:
 #   promtool test rules deploy/prometheus/alerts.test.yaml
+# Each rule's runbook is a section of the site's Alerts runbook.
 groups:
-  - name: data-avalanche
+  - name: data-avalanche-cluster
     rules:
-      # The oldest change read but not yet durable in the sink (D-M10.3).
-      - alert: DataAvalancheReplicationLag
-        expr: data_avalanche_replication_lag_seconds > 60
+      - alert: DataAvalancheNodeDown
+        expr: up{job="data-avalanche"} == 0
+        for: 2m
+        labels:
+          severity: critical
+        annotations:
+          summary: "{{ $labels.instance }} is down"
+          description: "Prometheus hasn't scraped the node for 2 minutes. Its pipelines move to the other nodes once their leases expire."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchenodedown
+
+      # A node that sees fewer members than the nodes up: the cluster split, or gossip can't
+      # reach it.
+      - alert: DataAvalancheMembersMissing
+        expr: data_avalanche_cluster_members < scalar(count(up{job="data-avalanche"} == 1))
         for: 5m
         labels:
           severity: warning
         annotations:
-          summary: "{{ $labels.pipeline }} is {{ $value | humanizeDuration }} behind its source"
+          summary: "{{ $labels.instance }} sees {{ $value }} members, fewer than the nodes up"
+          description: "The node's gossip doesn't reach every running node: the cluster may be split into groups."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchemembersmissing
+
+      # Nodes running different config generations: a reload that didn't reach every node.
+      - alert: DataAvalancheConfigGenerationsDiffer
+        expr: max by (job) (data_avalanche_config_generation) != min by (job) (data_avalanche_config_generation)
+        for: 10m
+        labels:
+          severity: warning
+        annotations:
+          summary: "The nodes run different config generations"
+          description: "For 10 minutes, a node hasn't applied the newest config generation (the newest is {{ $value }})."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheconfiggenerationsdiffer
+
+      # Events the node couldn't write to the cluster's timeline (Admin_Console §6): the store
+      # kept failing, or more came than the writer keeps up with. The trail has gaps.
+      - alert: DataAvalancheEventsDropped
+        expr: increase(data_avalanche_events_dropped_total[15m]) > 0
+        labels:
+          severity: warning
+        annotations:
+          summary: "{{ $labels.instance }} dropped events from the cluster's timeline"
+          description: "The timeline has gaps: the state store kept failing, or events came faster than the node writes them."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheeventsdropped
+
+      # Resident memory near the container's limit (absent without one): the next OOM kill is
+      # close.
+      - alert: DataAvalancheMemoryNearLimit
+        expr: process_resident_memory_bytes / data_avalanche_process_memory_limit_bytes > 0.9
+        for: 10m
+        labels:
+          severity: warning
+        annotations:
+          summary: "{{ $labels.instance }} uses {{ $value | humanizePercentage }} of its memory limit"
+          description: "Over 90% of the container's memory limit for 10 minutes."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchememorynearlimit
 
+      # Other members suspected this node again and again: it pauses, or its network drops
+      # gossip.
+      - alert: DataAvalancheGossipSuspicions
+        expr: increase(data_avalanche_gossip_suspicions_total{direction="received"}[15m]) > 3
+        labels:
+          severity: warning
+        annotations:
+          summary: "{{ $labels.instance }} was suspected {{ $value | humanize }} times in 15 minutes"
+          description: "Other members' probes of the node keep failing; it refutes each, but its leases may move."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchegossipsuspicions
+
+  - name: data-avalanche-leases
+    rules:
       # A renewal failed and the lease runs on its safety deadline (Clustering §6).
       - alert: DataAvalancheLeaseDegraded
         expr: data_avalanche_lease_state{state="degraded"} == 1
@@ -22,15 +86,41 @@ groups:
           severity: warning
         annotations:
           summary: "{{ $labels.pipeline }}'s lease isn't renewed"
+          description: "The node's renewals of the pipeline's lease fail; it stops the pipeline at the lease's safety deadline."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheleasedegraded
 
-      # A table stopped by an unsupported schema change or an unknown type; the pipeline goes on
-      # without it (Data-Flow §halt).
-      - alert: DataAvalancheTablesHalted
-        expr: data_avalanche_halted_tables > 0
+      # A live node lost a pipeline's lease: taken over, or its store refused it.
+      - alert: DataAvalancheLeaseLost
+        expr: increase(data_avalanche_lease_renew_failures_total{class="lost"}[15m]) > 0
         labels:
           severity: warning
         annotations:
-          summary: "{{ $labels.pipeline }} has {{ $value }} halted tables"
+          summary: "{{ $labels.instance }} lost {{ $labels.pipeline }}'s lease"
+          description: "The pipeline stopped on this node and runs again on whichever node takes its lease."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheleaselost
+
+  - name: data-avalanche-pipelines
+    rules:
+      # The oldest change read but not yet durable in the sink, against the pipeline's
+      # lag_target (D-M10.3, DA-OPS-15).
+      - alert: DataAvalancheReplicationLag
+        expr: data_avalanche_replication_lag_seconds > data_avalanche_lag_target_seconds
+        for: 5m
+        labels:
+          severity: warning
+        annotations:
+          summary: "{{ $labels.pipeline }} is {{ $value | humanizeDuration }} behind its source"
+          description: "Above its lag_target for 5 minutes."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchereplicationlag
+      - alert: DataAvalancheReplicationLag
+        expr: data_avalanche_replication_lag_seconds > 10 * data_avalanche_lag_target_seconds
+        for: 15m
+        labels:
+          severity: critical
+        annotations:
+          summary: "{{ $labels.pipeline }} is {{ $value | humanizeDuration }} behind its source"
+          description: "Above ten times its lag_target for 15 minutes."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchereplicationlag
 
       - alert: DataAvalanchePipelineError
         expr: data_avalanche_pipeline_status{status="error"} == 1
@@ -38,21 +128,143 @@ groups:
           severity: critical
         annotations:
           summary: "{{ $labels.pipeline }} is in ERROR"
+          description: "The pipeline stopped on an error an operator must act on."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchepipelineerror
 
-      # Events the node couldn't write to the cluster's timeline (Admin_Console §6): the store
-      # kept failing, or more came than the writer keeps up with. The trail has gaps.
-      - alert: DataAvalancheEventsDropped
-        expr: increase(data_avalanche_events_dropped_total[15m]) > 0
+      # Paused or stopped by an operator, and left so.
+      - alert: DataAvalanchePipelineNotRunning
+        expr: data_avalanche_pipeline_status{status=~"paused|stopped"} == 1
+        for: 1h
+        labels:
+          severity: info
+        annotations:
+          summary: "{{ $labels.pipeline }} has been {{ $labels.status }} for an hour"
+          description: "Its source keeps its changes meanwhile: a PostgreSQL slot holds WAL, a MySQL binlog may expire."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchepipelinenotrunning
+
+      # A table stopped by an unsupported schema change or an unknown type; the pipeline goes on
+      # without it (Data-Flow §halt).
+      - alert: DataAvalancheTablesHalted
+        expr: data_avalanche_halted_tables > 0
         labels:
           severity: warning
         annotations:
-          summary: "{{ $labels.instance }} dropped events from the cluster's timeline"
+          summary: "{{ $labels.pipeline }} has {{ $value }} halted tables"
+          description: "The pipeline goes on without them until an operator copies them again."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchetableshalted
 
-      # The WAL a PostgreSQL slot retains for the pipeline: it fills the server's disk.
+      - alert: DataAvalancheSourceReconnects
+        expr: increase(data_avalanche_source_reconnects_total[15m]) > 3
+        labels:
+          severity: warning
+        annotations:
+          summary: "{{ $labels.pipeline }} reconnected to {{ $labels.source_host }} {{ $value | humanize }} times in 15 minutes"
+          description: "The stream keeps failing and reopening; the pipeline's log says why."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchesourcereconnects
+
+      # The WAL a PostgreSQL slot retains for the pipeline, against what the console allows it
+      # (globals.console.attention): it fills the server's disk, or the server invalidates the slot.
       - alert: DataAvalancheWalLag
-        expr: data_avalanche_wal_lag_bytes > 10 * 1024 * 1024 * 1024
+        expr: data_avalanche_wal_lag_bytes > data_avalanche_wal_lag_threshold_bytes
         for: 10m
         labels:
           severity: warning
         annotations:
           summary: "{{ $labels.pipeline }}'s slot retains {{ $value | humanize1024 }}B of WAL"
+          description: "Above its threshold for 10 minutes."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchewallag
+
+      # A binlog stream far behind, against how long the server keeps its binlogs: past it, the
+      # position is purged and the pipeline must copy its tables again.
+      - alert: DataAvalancheBinlogExpiring
+        expr: data_avalanche_binlog_lag_seconds > 0.5 * data_avalanche_binlog_expire_seconds
+        for: 5m
+        labels:
+          severity: warning
+        annotations:
+          summary: "{{ $labels.pipeline }} reads {{ $value | humanizeDuration }} behind, past half its binlogs' expiry"
+          description: "The server purges the binlogs the stream still needs once the lag reaches binlog_expire_logs_seconds."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchebinlogexpiring
+      - alert: DataAvalancheBinlogExpiring
+        expr: data_avalanche_binlog_lag_seconds > 0.8 * data_avalanche_binlog_expire_seconds
+        for: 1m
+        labels:
+          severity: critical
+        annotations:
+          summary: "{{ $labels.pipeline }} reads {{ $value | humanizeDuration }} behind, past 80% of its binlogs' expiry"
+          description: "The server purges the binlogs the stream still needs once the lag reaches binlog_expire_logs_seconds."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchebinlogexpiring
+
+  - name: data-avalanche-sink
+    rules:
+      # Every failed attempt counts, retried ones included.
+      - alert: DataAvalancheCommitFailures
+        expr: increase(data_avalanche_sink_commit_failures_total[15m]) > 5
+        labels:
+          severity: warning
+        annotations:
+          summary: "{{ $labels.pipeline }}'s commits failed {{ $value | humanize }} times in 15 minutes"
+          description: "The sink's store throttles or refuses; the pipeline's log says why."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchecommitfailures
+
+      # The slowest commits, retries and their backoff included: a commit slower than the flush
+      # interval holds the next flush back.
+      - alert: DataAvalancheSlowCommits
+        expr: histogram_quantile(0.99, sum by (pipeline, source_host, source_db, sink_type, le) (rate(data_avalanche_sink_commit_duration_seconds_bucket[15m]))) > 60
+        for: 15m
+        labels:
+          severity: warning
+        annotations:
+          summary: "{{ $labels.pipeline }}'s slowest commits take {{ $value | humanizeDuration }}"
+          description: "The 99th percentile of its commits is above a minute for 15 minutes."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalancheslowcommits
+
+      # Rows a MERGE copied unchanged for each row it wrote (D-MS.15): random keys over large
+      # tables rewrite most of their files. A small table copies many rows per row too, at no
+      # real cost: the rows copied must also be many.
+      - alert: DataAvalancheMergeAmplification
+        expr: sum by (pipeline, source_host, source_db) (rate(data_avalanche_sink_merge_rows_copied_total[30m])) / sum by (pipeline, source_host, source_db) (rate(data_avalanche_rows_written_total[30m])) > 100 and sum by (pipeline, source_host, source_db) (rate(data_avalanche_sink_merge_rows_copied_total[30m])) > 10000
+        for: 30m
+        labels:
+          severity: info
+        annotations:
+          summary: "{{ $labels.pipeline }}'s MERGEs copy {{ $value | humanize }} rows for each row they write"
+          description: "Each flush rewrites much more of its tables than it changes: over 10,000 rows copied a second."
+
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchemergeamplification
+
+  - name: data-avalanche-snapshots
+    rules:
+      - alert: DataAvalancheSnapshotJobFailed
+        expr: increase(data_avalanche_snapshot_jobs_total{outcome="failed"}[15m]) > 0
+        labels:
+          severity: warning
+        annotations:
+          summary: "A snapshot job of {{ $labels.pipeline }} failed"
+          description: "The job's tables that failed say why; a job is retried by asking for it again."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchesnapshotjobfailed
+
+      # Snapshots running throughout the last 30 minutes, and no row copied meanwhile. The wait
+      # covers a table's first chunk with sink.metrics.per_table, whose series start with it.
+      - alert: DataAvalancheSnapshotStalled
+        expr: sum by (pipeline, source_host, source_db) (min_over_time(data_avalanche_snapshot_state{state="running"}[30m])) > 0 and sum by (pipeline, source_host, source_db) (changes(data_avalanche_snapshot_rows_done[30m])) == 0
+        for: 15m
+        labels:
+
+          severity: warning
+        annotations:
+          summary: "{{ $labels.pipeline }}'s snapshots copied nothing for 30 minutes"
+          description: "Its running table snapshots read no rows; the source may hold them, or a chunk keeps failing."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchesnapshotstalled
+
+      # A snapshot that waits on transactions in flight at its start, or on a schema change a
+      # rescan found.
+      - alert: DataAvalancheSnapshotWaiting
+        expr: sum by (pipeline, source_host, source_db) (data_avalanche_snapshot_state{state="waiting"}) > 0
+        for: 1h
+        labels:
+          severity: info
+        annotations:
+          summary: "{{ $labels.pipeline }} has {{ $value }} table snapshots waiting for an hour"
+          description: "They read nothing until the transactions or the schema change they wait on end."
+          runbook_url: https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/#dataavalanchesnapshotwaiting
````

- [ ] **Step 4: Run the tests and promtool**

```bash
cargo test -p data-avalanche-telemetry --test catalogue
docker run --rm -v "$PWD/deploy/prometheus:/rules:ro" --entrypoint promtool prom/prometheus:v3.16.0 check rules /rules/alerts.yaml
docker run --rm -v "$PWD/deploy/prometheus:/rules:ro" --entrypoint promtool prom/prometheus:v3.16.0 test rules /rules/alerts.test.yaml
```

Expected: `catalogue` 3 passed; `SUCCESS: 23 rules found`; the tests `SUCCESS`.

- [ ] **Step 5: Commit**

```bash
git add Cargo.lock crates/data-avalanche-telemetry deploy/prometheus
git commit -m "feat(deploy): the alert rules: 21 alerts over the catalogue, each with its runbook and promtool tests (DA-OBS-11)"
```

### Task 4: The Grafana dashboards

**Files:**
- Create: `deploy/grafana/data-avalanche-cluster.json`, `data-avalanche-pipelines.json`,
  `data-avalanche-pipeline.json`
- Test: `crates/data-avalanche-telemetry/tests/catalogue.rs`

**Interfaces:**
- Consumes: Task 3's `carried`, `NODE_LABELLED`.
- Produces: the dashboards' uids `data-avalanche-cluster`, `data-avalanche-pipelines`,
  `data-avalanche-pipeline` (the Pipelines one links to the last), the files Task 5 copies.

- [ ] **Step 1: Write the failing test**

````diff
diff --git a/crates/data-avalanche-telemetry/tests/catalogue.rs b/crates/data-avalanche-telemetry/tests/catalogue.rs
index 6362e6e..141b2ed 100644
--- a/crates/data-avalanche-telemetry/tests/catalogue.rs
+++ b/crates/data-avalanche-telemetry/tests/catalogue.rs
@@ -234,11 +234,13 @@ fn selectors(text: &str) -> Vec<(String, Vec<String>)> {
     found
 }
 
-/// The node series of the catalogue with labels of their own, which `CATALOGUE` can't say: the
-/// alert rules match on them.
+/// The node series of the catalogue `CATALOGUE` leaves to `metrics.rs`, with their labels: one
+/// with a label of its own, and the container's limits, which only a process reading sets. The
+/// alert rules and the dashboards use them.
 const NODE_LABELLED: &[(&str, &[&str])] = &[
     ("data_avalanche_gossip_suspicions_total", &["direction"]),
     ("data_avalanche_process_memory_limit_bytes", &[]),
+    ("data_avalanche_process_cpu_limit_cores", &[]),
 ];
 
 /// The labels a catalogued series carries; a histogram's bucket, named by its `_count`, adds `le`.
@@ -303,3 +305,91 @@ fn the_alert_rules_name_only_catalogued_series_and_have_a_runbook() {
     }
     assert_eq!(count, 23, "the rules alerts.test.yaml tests");
 }
+
+/// The labels Prometheus adds to every series it scrapes.
+const SCRAPED: &[&str] = &["job", "instance"];
+
+/// The Grafana dashboards (`deploy/grafana`, DA-OBS-10), by uid.
+const DASHBOARDS: &[(&str, &str)] = &[
+    (
+        "data-avalanche-cluster",
+        include_str!(concat!(
+            env!("CARGO_MANIFEST_DIR"),
+            "/../../deploy/grafana/data-avalanche-cluster.json"
+        )),
+    ),
+    (
+        "data-avalanche-pipelines",
+        include_str!(concat!(
+            env!("CARGO_MANIFEST_DIR"),
+            "/../../deploy/grafana/data-avalanche-pipelines.json"
+        )),
+    ),
+    (
+        "data-avalanche-pipeline",
+        include_str!(concat!(
+            env!("CARGO_MANIFEST_DIR"),
+            "/../../deploy/grafana/data-avalanche-pipeline.json"
+        )),
+    ),
+];
+
+/// The dashboards query only series of the catalogue, on the labels those carry and the ones a
+/// scrape adds, through the data source their variable picks; together they show every series
+/// of the catalogue.
+#[test]
+fn the_dashboards_show_every_catalogued_series_and_only_those() {
+    let source = serde_json::json!({"type": "prometheus", "uid": "${datasource}"});
+    let mut shown = BTreeSet::new();
+    let mut check = |at: &str, expr: &str| {
+        for (name, labels) in selectors(expr) {
+            let carried = carried(&name);
+            for label in labels {
+                assert!(
+                    carried.contains(&label.as_str()) || SCRAPED.contains(&label.as_str()),
+                    "{at}: {name} has no {label}"
+                );
+            }
+            let name = name
+                .strip_suffix("_bucket")
+                .map_or(name.clone(), |h| format!("{h}_count"));
+            shown.insert(name);
+        }
+    };
+    for (uid, text) in DASHBOARDS {
+        let d: serde_json::Value =
+            serde_json::from_str(text).unwrap_or_else(|e| panic!("{uid}: {e}"));
+        assert_eq!(d["uid"], *uid);
+        let variables = d["templating"]["list"].as_array().expect("variables");
+        assert!(
+            variables.iter().any(|v| v["name"] == "datasource"
+                && v["type"] == "datasource"
+                && v["query"] == "prometheus"),
+            "{uid}: no data source variable"
+        );
+        for v in variables.iter().filter(|v| v["type"] == "query") {
+            assert_eq!(v["datasource"], source, "{uid}: {}", v["name"]);
+            check(uid, v["definition"].as_str().expect("a definition"));
+        }
+        for p in d["panels"].as_array().expect("panels") {
+            if p["type"] == "row" {
+                continue;
+            }
+            let title = p["title"].as_str().expect("a title");
+            let at = format!("{uid}: {title}");
+            assert_eq!(p["datasource"], source, "{at}");
+            assert!(p["description"].is_string(), "{at}: no description");
+            for t in p["targets"].as_array().expect("targets") {
+                assert_eq!(t["datasource"], source, "{at}");
+                check(&at, t["expr"].as_str().expect("an expr"));
+            }
+        }
+    }
+    let catalogued = CATALOGUE
+        .iter()
+        .map(|(n, _)| *n)
+        .chain(NODE_LABELLED.iter().map(|(n, _)| *n));
+    for name in catalogued {
+        assert!(shown.contains(name), "no panel shows {name}");
+    }
+}
````

- [ ] **Step 2: Run it to see it fail**

```bash
cargo test -p data-avalanche-telemetry --test catalogue
```

Expected: it doesn't compile: `couldn't read .../deploy/grafana/data-avalanche-cluster.json`.

- [ ] **Step 3: Write the dashboards**

````diff
diff --git a/deploy/grafana/data-avalanche-cluster.json b/deploy/grafana/data-avalanche-cluster.json
new file mode 100644
index 0000000..b610401
--- /dev/null
+++ b/deploy/grafana/data-avalanche-cluster.json
@@ -0,0 +1,759 @@
+{
+  "uid": "data-avalanche-cluster",
+  "title": "data-avalanche / Cluster",
+  "description": "The nodes of a data-avalanche cluster: membership, ownership, resources, gossip and leases.",
+  "tags": ["data-avalanche"],
+  "editable": true,
+  "graphTooltip": 1,
+  "time": {"from": "now-6h", "to": "now"},
+  "refresh": "30s",
+  "schemaVersion": 41,
+  "version": 1,
+  "links": [
+    {
+      "type": "dashboards",
+      "tags": ["data-avalanche"],
+      "asDropdown": true,
+      "title": "data-avalanche",
+      "includeVars": true,
+      "keepTime": true
+    }
+  ],
+  "templating": {
+    "list": [
+      {
+        "name": "datasource",
+        "label": "Data source",
+        "type": "datasource",
+        "query": "prometheus",
+        "current": {},
+        "hide": 0
+      },
+      {
+        "name": "job",
+        "label": "Job",
+        "type": "query",
+        "datasource": {"type": "prometheus", "uid": "${datasource}"},
+        "query": {
+          "query": "label_values(data_avalanche_cluster_members, job)",
+          "refId": "job"
+        },
+        "definition": "label_values(data_avalanche_cluster_members, job)",
+        "refresh": 2,
+        "sort": 1,
+        "current": {},
+        "hide": 0
+      }
+    ]
+  },
+  "annotations": {"list": []},
+  "panels": [
+    {
+      "id": 1,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 0},
+      "type": "row",
+      "title": "Nodes",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 2,
+      "gridPos": {"h": 4, "w": 4, "x": 0, "y": 1},
+      "type": "stat",
+      "title": "Nodes up",
+      "description": "Nodes Prometheus scrapes.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "count(up{job=\"$job\"} == 1)",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 3,
+      "gridPos": {"h": 4, "w": 4, "x": 4, "y": 1},
+      "type": "stat",
+      "title": "Fewest members seen",
+      "description": "The fewest members any node sees: below the nodes up, the cluster is split, or gossip can't reach a node.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "min(data_avalanche_cluster_members{job=\"$job\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 4,
+      "gridPos": {"h": 4, "w": 4, "x": 8, "y": 1},
+      "type": "stat",
+      "title": "Pipelines owned",
+      "description": "Pipelines whose lease a node holds.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "sum(data_avalanche_owned_pipelines{job=\"$job\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 5,
+      "gridPos": {"h": 4, "w": 4, "x": 12, "y": 1},
+      "type": "stat",
+      "title": "Config generations",
+      "description": "How many config generations the nodes run: more than one after a reload that didn't reach every node.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "thresholds": {
+            "mode": "absolute",
+            "steps": [
+              {
+                "color": "green",
+                "value": null
+              },
+              {
+                "color": "red",
+                "value": 2
+              }
+            ]
+          }
+        },
+        "overrides": []
+      },
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "background",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "count(count_values(\"generation\", data_avalanche_config_generation{job=\"$job\"}))",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 6,
+      "gridPos": {"h": 4, "w": 4, "x": 16, "y": 1},
+      "type": "stat",
+      "title": "Events dropped",
+      "description": "Events the nodes couldn't write to the cluster's timeline over the range shown.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "thresholds": {
+            "mode": "absolute",
+            "steps": [
+              {
+                "color": "green",
+                "value": null
+              },
+              {
+                "color": "red",
+                "value": 1
+              }
+            ]
+          }
+        },
+        "overrides": []
+      },
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "background",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "sum(increase(data_avalanche_events_dropped_total{job=\"$job\"}[$__range]))",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 7,
+      "gridPos": {"h": 4, "w": 4, "x": 20, "y": 1},
+      "type": "stat",
+      "title": "Lease renewal failures",
+      "description": "Failed lease renewals over the range shown.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "thresholds": {
+            "mode": "absolute",
+            "steps": [
+              {
+                "color": "green",
+                "value": null
+              },
+              {
+                "color": "red",
+                "value": 1
+              }
+            ]
+          }
+        },
+        "overrides": []
+      },
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "background",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "sum(increase(data_avalanche_lease_renew_failures_total{job=\"$job\"}[$__range])) or vector(0)",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 8,
+      "gridPos": {"h": 8, "w": 6, "x": 0, "y": 5},
+      "type": "timeseries",
+      "title": "Pipelines owned by node",
+      "description": "The pipelines each node holds the lease of.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {
+            "fillOpacity": 10,
+            "showPoints": "never",
+            "stacking": {
+              "mode": "normal",
+              "group": "A"
+            }
+          },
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
+          "expr": "data_avalanche_owned_pipelines{job=\"$job\"}",
+          "legendFormat": "{{instance}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 9,
+      "gridPos": {"h": 8, "w": 6, "x": 6, "y": 5},
+      "type": "timeseries",
+      "title": "Members seen by node",
+      "description": "The members each node's gossip sees.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "data_avalanche_cluster_members{job=\"$job\"}",
+          "legendFormat": "{{instance}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 10,
+      "gridPos": {"h": 8, "w": 6, "x": 12, "y": 5},
+      "type": "timeseries",
+      "title": "Config generation by node",
+      "description": "The config generation each node runs.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {"fillOpacity": 10, "showPoints": "never"}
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
+          "expr": "data_avalanche_config_generation{job=\"$job\"}",
+          "legendFormat": "{{instance}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 11,
+      "gridPos": {"h": 8, "w": 6, "x": 18, "y": 5},
+      "type": "timeseries",
+      "title": "Ring changes by node",
+      "description": "Changes of the ring's nodes each node saw since it started.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "data_avalanche_ring_generation{job=\"$job\"}",
+          "legendFormat": "{{instance}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 12,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 13},
+      "type": "row",
+      "title": "Resources",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 13,
+      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 14},
+      "type": "timeseries",
+      "title": "Memory",
+      "description": "Resident memory, and the container's limit (dashed). Linux only.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "bytes",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0
+        },
+        "overrides": [
+          {
+            "matcher": {
+              "id": "byRegexp",
+              "options": ".* limit"
+            },
+            "properties": [
+              {
+                "id": "custom.lineStyle",
+                "value": {
+                  "fill": "dash",
+                  "dash": [10, 10]
+                }
+              },
+              {
+                "id": "custom.fillOpacity",
+                "value": 0
+              }
+            ]
+          }
+        ]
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
+          "expr": "process_resident_memory_bytes{job=\"$job\"}",
+          "legendFormat": "{{instance}}",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "data_avalanche_process_memory_limit_bytes{job=\"$job\"}",
+          "legendFormat": "{{instance}} limit",
+          "refId": "B"
+        }
+      ]
+    },
+    {
+      "id": 14,
+      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 14},
+      "type": "timeseries",
+      "title": "CPU",
+      "description": "CPU cores used, and the container's limit (dashed). Linux only.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0
+        },
+        "overrides": [
+          {
+            "matcher": {
+              "id": "byRegexp",
+              "options": ".* limit"
+            },
+            "properties": [
+              {
+                "id": "custom.lineStyle",
+                "value": {
+                  "fill": "dash",
+                  "dash": [10, 10]
+                }
+              },
+              {
+                "id": "custom.fillOpacity",
+                "value": 0
+              }
+            ]
+          }
+        ]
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
+          "expr": "rate(process_cpu_seconds_total{job=\"$job\"}[$__rate_interval])",
+          "legendFormat": "{{instance}}",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "data_avalanche_process_cpu_limit_cores{job=\"$job\"}",
+          "legendFormat": "{{instance}} limit",
+          "refId": "B"
+        }
+      ]
+    },
+    {
+      "id": 15,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 22},
+      "type": "row",
+      "title": "Gossip, leases and events",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 16,
+      "gridPos": {"h": 8, "w": 8, "x": 0, "y": 23},
+      "type": "timeseries",
+      "title": "Gossip probe round trip (p99)",
+      "description": "The slowest gossip probes, from ping to ack.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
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
+          "expr": "histogram_quantile(0.99, sum by (instance, le) (rate(data_avalanche_gossip_probe_rtt_seconds_bucket{job=\"$job\"}[$__rate_interval])))",
+          "legendFormat": "{{instance}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 17,
+      "gridPos": {"h": 8, "w": 8, "x": 8, "y": 23},
+      "type": "timeseries",
+      "title": "Gossip suspicions",
+      "description": "Suspicions a node raised of another, or received of itself.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "ops",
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
+          "expr": "sum by (instance, direction) (rate(data_avalanche_gossip_suspicions_total{job=\"$job\"}[$__rate_interval]))",
+          "legendFormat": "{{instance}} {{direction}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 18,
+      "gridPos": {"h": 8, "w": 8, "x": 16, "y": 23},
+      "type": "timeseries",
+      "title": "Leases by state",
+      "description": "The pipelines' leases, held, degraded (a renewal failed) or lost.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {
+            "fillOpacity": 10,
+            "showPoints": "never",
+            "stacking": {
+              "mode": "normal",
+              "group": "A"
+            }
+          },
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
+          "expr": "sum by (state) (data_avalanche_lease_state{job=\"$job\"})",
+          "legendFormat": "{{state}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 19,
+      "gridPos": {"h": 8, "w": 8, "x": 0, "y": 31},
+      "type": "timeseries",
+      "title": "Lease renewal (p99)",
+      "description": "The slowest lease renewals by node.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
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
+          "expr": "histogram_quantile(0.99, sum by (instance, le) (rate(data_avalanche_lease_renew_latency_seconds_bucket{job=\"$job\"}[$__rate_interval])))",
+          "legendFormat": "{{instance}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 20,
+      "gridPos": {"h": 8, "w": 8, "x": 8, "y": 31},
+      "type": "timeseries",
+      "title": "Lease renewal failures",
+      "description": "Failed renewals by node and class.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "ops",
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
+          "expr": "sum by (instance, class) (rate(data_avalanche_lease_renew_failures_total{job=\"$job\"}[$__rate_interval]))",
+          "legendFormat": "{{instance}} {{class}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 21,
+      "gridPos": {"h": 8, "w": 8, "x": 16, "y": 31},
+      "type": "timeseries",
+      "title": "Events",
+      "description": "Events each node wrote to the cluster's timeline, and dropped.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "ops",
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
+          "expr": "sum by (instance) (rate(data_avalanche_events_written_total{job=\"$job\"}[$__rate_interval]))",
+          "legendFormat": "{{instance}} written",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "sum by (instance) (rate(data_avalanche_events_dropped_total{job=\"$job\"}[$__rate_interval]))",
+          "legendFormat": "{{instance}} dropped",
+          "refId": "B"
+        }
+      ]
+    }
+  ]
+}
diff --git a/deploy/grafana/data-avalanche-pipeline.json b/deploy/grafana/data-avalanche-pipeline.json
new file mode 100644
index 0000000..62962e9
--- /dev/null
+++ b/deploy/grafana/data-avalanche-pipeline.json
@@ -0,0 +1,1132 @@
+{
+  "uid": "data-avalanche-pipeline",
+  "title": "data-avalanche / Pipeline",
+  "description": "One data-avalanche pipeline: its lag, reads and writes, source, sink, snapshots and lease.",
+  "tags": ["data-avalanche"],
+  "editable": true,
+  "graphTooltip": 1,
+  "time": {"from": "now-6h", "to": "now"},
+  "refresh": "30s",
+  "schemaVersion": 41,
+  "version": 1,
+  "links": [
+    {
+      "type": "dashboards",
+      "tags": ["data-avalanche"],
+      "asDropdown": true,
+      "title": "data-avalanche",
+      "includeVars": true,
+      "keepTime": true
+    }
+  ],
+  "templating": {
+    "list": [
+      {
+        "name": "datasource",
+        "label": "Data source",
+        "type": "datasource",
+        "query": "prometheus",
+        "current": {},
+        "hide": 0
+      },
+      {
+        "name": "job",
+        "label": "Job",
+        "type": "query",
+        "datasource": {"type": "prometheus", "uid": "${datasource}"},
+        "query": {
+          "query": "label_values(data_avalanche_cluster_members, job)",
+          "refId": "job"
+        },
+        "definition": "label_values(data_avalanche_cluster_members, job)",
+        "refresh": 2,
+        "sort": 1,
+        "current": {},
+        "hide": 0
+      },
+      {
+        "name": "pipeline",
+        "label": "Pipeline",
+        "type": "query",
+        "datasource": {"type": "prometheus", "uid": "${datasource}"},
+        "query": {
+          "query": "label_values(data_avalanche_pipeline_status{job=\"$job\"}, pipeline)",
+          "refId": "pipeline"
+        },
+        "definition": "label_values(data_avalanche_pipeline_status{job=\"$job\"}, pipeline)",
+        "refresh": 2,
+        "sort": 1,
+        "current": {},
+        "hide": 0
+      }
+    ]
+  },
+  "annotations": {"list": []},
+  "panels": [
+    {
+      "id": 1,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 0},
+      "type": "row",
+      "title": "State",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 2,
+      "gridPos": {"h": 4, "w": 4, "x": 0, "y": 1},
+      "type": "stat",
+      "title": "Status",
+      "description": "The pipeline's state.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "name",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max by (status) (data_avalanche_pipeline_status{job=\"$job\",pipeline=\"$pipeline\"}) == 1",
+          "legendFormat": "{{status}}",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 3,
+      "gridPos": {"h": 4, "w": 6, "x": 4, "y": 1},
+      "type": "stat",
+      "title": "Runs on",
+      "description": "The node that holds the pipeline's lease.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "name",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max by (instance) (data_avalanche_lease_state{job=\"$job\",pipeline=\"$pipeline\",state=\"held\"}) == 1",
+          "legendFormat": "{{instance}}",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 4,
+      "gridPos": {"h": 4, "w": 4, "x": 10, "y": 1},
+      "type": "stat",
+      "title": "Lag",
+      "description": "The oldest change read and not yet in the sink.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "s"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max(data_avalanche_replication_lag_seconds{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 5,
+      "gridPos": {"h": 4, "w": 4, "x": 14, "y": 1},
+      "type": "stat",
+      "title": "Lag target",
+      "description": "The pipeline's lag_target.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "s"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max(data_avalanche_lag_target_seconds{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 6,
+      "gridPos": {"h": 4, "w": 3, "x": 18, "y": 1},
+      "type": "stat",
+      "title": "Halted tables",
+      "description": "Tables the pipeline halted.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "thresholds": {
+            "mode": "absolute",
+            "steps": [
+              {
+                "color": "green",
+                "value": null
+              },
+              {
+                "color": "red",
+                "value": 1
+              }
+            ]
+          }
+        },
+        "overrides": []
+      },
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "background",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max(data_avalanche_halted_tables{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 7,
+      "gridPos": {"h": 4, "w": 3, "x": 21, "y": 1},
+      "type": "stat",
+      "title": "Soft-dropped columns",
+      "description": "Sink columns the source no longer has, kept and written NULL.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max(data_avalanche_sink_soft_dropped_columns{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 8,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 5},
+      "type": "row",
+      "title": "Replication",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 9,
+      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 6},
+      "type": "timeseries",
+      "title": "Lag and its target",
+      "description": "The oldest change read and not yet in the sink, and the pipeline's lag_target (dashed).",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0
+        },
+        "overrides": [
+          {
+            "matcher": {
+              "id": "byName",
+              "options": "lag target"
+            },
+            "properties": [
+              {
+                "id": "custom.lineStyle",
+                "value": {
+                  "fill": "dash",
+                  "dash": [10, 10]
+                }
+              },
+              {
+                "id": "custom.fillOpacity",
+                "value": 0
+              }
+            ]
+          }
+        ]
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
+          "expr": "max(data_avalanche_replication_lag_seconds{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "lag",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max(data_avalanche_lag_target_seconds{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "lag target",
+          "refId": "B"
+        }
+      ]
+    },
+    {
+      "id": 10,
+      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 6},
+      "type": "timeseries",
+      "title": "Rows read",
+      "description": "Changes read by operation, and snapshot rows.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {
+            "fillOpacity": 10,
+            "showPoints": "never",
+            "stacking": {
+              "mode": "normal",
+              "group": "A"
+            }
+          },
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
+          "expr": "sum by (op) (rate(data_avalanche_rows_read_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval]))",
+          "legendFormat": "{{op}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 11,
+      "gridPos": {"h": 8, "w": 6, "x": 0, "y": 14},
+      "type": "timeseries",
+      "title": "Rows written",
+      "description": "Rows the sink's commits wrote, by table with sink.metrics.per_table.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {
+            "fillOpacity": 10,
+            "showPoints": "never",
+            "stacking": {
+              "mode": "normal",
+              "group": "A"
+            }
+          },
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
+          "expr": "label_replace(sum by (table) (rate(data_avalanche_rows_written_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])), \"table\", \"all tables\", \"table\", \"\")",
+          "legendFormat": "{{table}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 12,
+      "gridPos": {"h": 8, "w": 6, "x": 6, "y": 14},
+      "type": "timeseries",
+      "title": "Flush time",
+      "description": "From when the writer took a flush up until it was durable.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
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
+          "expr": "histogram_quantile(0.5, sum by (le) (rate(data_avalanche_flush_duration_seconds_bucket{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])))",
+          "legendFormat": "p50",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "histogram_quantile(0.99, sum by (le) (rate(data_avalanche_flush_duration_seconds_bucket{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])))",
+          "legendFormat": "p99",
+          "refId": "B"
+        }
+      ]
+    },
+    {
+      "id": 13,
+      "gridPos": {"h": 8, "w": 6, "x": 12, "y": 14},
+      "type": "timeseries",
+      "title": "Flush size",
+      "description": "The rows a flush carried.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "histogram_quantile(0.5, sum by (le) (rate(data_avalanche_flush_rows_bucket{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])))",
+          "legendFormat": "p50",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "histogram_quantile(0.99, sum by (le) (rate(data_avalanche_flush_rows_bucket{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])))",
+          "legendFormat": "p99",
+          "refId": "B"
+        }
+      ]
+    },
+    {
+      "id": 14,
+      "gridPos": {"h": 8, "w": 6, "x": 18, "y": 14},
+      "type": "timeseries",
+      "title": "Buffered",
+      "description": "Bytes the accumulator holds and hasn't handed to the writer yet.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "bytes",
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
+          "expr": "max(data_avalanche_transaction_buffer_bytes{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "buffer",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 15,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 22},
+      "type": "row",
+      "title": "Source",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 16,
+      "gridPos": {"h": 8, "w": 8, "x": 0, "y": 23},
+      "type": "timeseries",
+      "title": "WAL held (PostgreSQL)",
+      "description": "The WAL the pipeline's slot holds, and its share of the threshold (dashed, right axis: globals.console.attention).",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "bytes",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0
+        },
+        "overrides": [
+          {
+            "matcher": {
+              "id": "byName",
+              "options": "of threshold"
+            },
+            "properties": [
+              {
+                "id": "unit",
+                "value": "percentunit"
+              },
+              {
+                "id": "custom.axisPlacement",
+                "value": "right"
+              },
+              {
+                "id": "custom.fillOpacity",
+                "value": 0
+              },
+              {
+                "id": "custom.lineStyle",
+                "value": {
+                  "fill": "dash",
+                  "dash": [10, 10]
+                }
+              }
+            ]
+          }
+        ]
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
+          "expr": "max(data_avalanche_wal_lag_bytes{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "held",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max(data_avalanche_wal_lag_bytes{job=\"$job\",pipeline=\"$pipeline\"} / data_avalanche_wal_lag_threshold_bytes{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "of threshold",
+          "refId": "B"
+        }
+      ]
+    },
+    {
+      "id": 17,
+      "gridPos": {"h": 8, "w": 8, "x": 8, "y": 23},
+      "type": "timeseries",
+      "title": "Binlog lag (MySQL, MariaDB)",
+      "description": "How far the stream reads behind the server's newest event, and its share of how long the server keeps its binlogs (dashed, right axis).",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0
+        },
+        "overrides": [
+          {
+            "matcher": {
+              "id": "byName",
+              "options": "of expiry"
+            },
+            "properties": [
+              {
+                "id": "unit",
+                "value": "percentunit"
+              },
+              {
+                "id": "custom.axisPlacement",
+                "value": "right"
+              },
+              {
+                "id": "custom.fillOpacity",
+                "value": 0
+              },
+              {
+                "id": "custom.lineStyle",
+                "value": {
+                  "fill": "dash",
+                  "dash": [10, 10]
+                }
+              }
+            ]
+          }
+        ]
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
+          "expr": "max(data_avalanche_binlog_lag_seconds{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "lag",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max(data_avalanche_binlog_lag_seconds{job=\"$job\",pipeline=\"$pipeline\"} / data_avalanche_binlog_expire_seconds{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "of expiry",
+          "refId": "B"
+        }
+      ]
+    },
+    {
+      "id": 18,
+      "gridPos": {"h": 8, "w": 8, "x": 16, "y": 23},
+      "type": "timeseries",
+      "title": "Reconnects",
+      "description": "Stream sessions reopened after a source failure.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "sum(increase(data_avalanche_source_reconnects_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])) or vector(0)",
+          "legendFormat": "reconnects",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 19,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 31},
+      "type": "row",
+      "title": "Sink",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 20,
+      "gridPos": {"h": 8, "w": 8, "x": 0, "y": 32},
+      "type": "timeseries",
+      "title": "Commit time",
+      "description": "A table's commit, retries and their backoff included.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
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
+          "expr": "histogram_quantile(0.5, sum by (le) (rate(data_avalanche_sink_commit_duration_seconds_bucket{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])))",
+          "legendFormat": "p50",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "histogram_quantile(0.99, sum by (le) (rate(data_avalanche_sink_commit_duration_seconds_bucket{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])))",
+          "legendFormat": "p99",
+          "refId": "B"
+        }
+      ]
+    },
+    {
+      "id": 21,
+      "gridPos": {"h": 8, "w": 8, "x": 8, "y": 32},
+      "type": "timeseries",
+      "title": "Commit failures",
+      "description": "Failed commit attempts, retried ones included.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "sum(increase(data_avalanche_sink_commit_failures_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])) or vector(0)",
+          "legendFormat": "failures",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 22,
+      "gridPos": {"h": 8, "w": 8, "x": 16, "y": 32},
+      "type": "timeseries",
+      "title": "Files rewritten",
+      "description": "Files the MERGEs replaced or a truncate removed, by table with sink.metrics.per_table.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {
+            "fillOpacity": 10,
+            "showPoints": "never",
+            "stacking": {
+              "mode": "normal",
+              "group": "A"
+            }
+          },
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
+          "expr": "label_replace(sum by (table) (rate(data_avalanche_sink_merge_files_rewritten_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])), \"table\", \"all tables\", \"table\", \"\")",
+          "legendFormat": "{{table}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 23,
+      "gridPos": {"h": 8, "w": 24, "x": 0, "y": 40},
+      "type": "timeseries",
+      "title": "Rows copied per row written",
+      "description": "What a MERGE rewrites unchanged for each row it writes, by table with sink.metrics.per_table.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "label_replace(sum by (table) (rate(data_avalanche_sink_merge_rows_copied_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])) / sum by (table) (rate(data_avalanche_rows_written_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])), \"table\", \"all tables\", \"table\", \"\")",
+          "legendFormat": "{{table}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 24,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 48},
+      "type": "row",
+      "title": "Snapshots",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 25,
+      "gridPos": {"h": 8, "w": 8, "x": 0, "y": 49},
+      "type": "timeseries",
+      "title": "Snapshot rows",
+      "description": "Rows the running snapshots copied, by table with sink.metrics.per_table.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {
+            "fillOpacity": 10,
+            "showPoints": "never",
+            "stacking": {
+              "mode": "normal",
+              "group": "A"
+            }
+          },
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
+          "expr": "label_replace(sum by (table) (data_avalanche_snapshot_rows_done{job=\"$job\",pipeline=\"$pipeline\"}), \"table\", \"all tables\", \"table\", \"\")",
+          "legendFormat": "{{table}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 26,
+      "gridPos": {"h": 8, "w": 8, "x": 8, "y": 49},
+      "type": "timeseries",
+      "title": "Table snapshots",
+      "description": "Running table snapshots, reading or waiting.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {
+            "fillOpacity": 10,
+            "showPoints": "never",
+            "stacking": {
+              "mode": "normal",
+              "group": "A"
+            }
+          },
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
+          "expr": "sum by (state) (data_avalanche_snapshot_state{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "{{state}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 27,
+      "gridPos": {"h": 8, "w": 8, "x": 16, "y": 49},
+      "type": "timeseries",
+      "title": "Chunk read time (p99)",
+      "description": "How long a snapshot chunk's read took.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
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
+          "expr": "histogram_quantile(0.99, sum by (le) (rate(data_avalanche_snapshot_chunk_duration_seconds_bucket{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])))",
+          "legendFormat": "p99",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 28,
+      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 57},
+      "type": "timeseries",
+      "title": "Snapshot jobs ended",
+      "description": "The pipeline's snapshot jobs that ended, by outcome; a new owner counts from zero.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "sum by (outcome) (increase(data_avalanche_snapshot_jobs_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval]))",
+          "legendFormat": "{{outcome}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 29,
+      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 57},
+      "type": "timeseries",
+      "title": "Reconciler log",
+      "description": "The stream transactions the snapshot reconciler keeps, and the keys they wrote.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "max(data_avalanche_reconcile_log_entries{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "transactions",
+          "refId": "A"
+        },
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "max(data_avalanche_reconcile_log_keys{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "keys",
+          "refId": "B"
+        }
+      ]
+    },
+    {
+      "id": 30,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 65},
+      "type": "row",
+      "title": "Lease",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 31,
+      "gridPos": {"h": 8, "w": 8, "x": 0, "y": 66},
+      "type": "timeseries",
+      "title": "Lease",
+      "description": "The pipeline's lease on the node that runs it: held, degraded or lost.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "max by (instance, state) (data_avalanche_lease_state{job=\"$job\",pipeline=\"$pipeline\"})",
+          "legendFormat": "{{instance}} {{state}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 32,
+      "gridPos": {"h": 8, "w": 8, "x": 8, "y": 66},
+      "type": "timeseries",
+      "title": "Lease renewal",
+      "description": "How long renewals of the pipeline's lease took.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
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
+          "expr": "histogram_quantile(0.99, sum by (le) (rate(data_avalanche_lease_renew_latency_seconds_bucket{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval])))",
+          "legendFormat": "p99",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 33,
+      "gridPos": {"h": 8, "w": 8, "x": 16, "y": 66},
+      "type": "timeseries",
+      "title": "Lease renewal failures",
+      "description": "Failed renewals by class.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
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
+          "expr": "sum by (class) (increase(data_avalanche_lease_renew_failures_total{job=\"$job\",pipeline=\"$pipeline\"}[$__rate_interval]))",
+          "legendFormat": "{{class}}",
+          "refId": "A"
+        }
+      ]
+    }
+  ]
+}
diff --git a/deploy/grafana/data-avalanche-pipelines.json b/deploy/grafana/data-avalanche-pipelines.json
new file mode 100644
index 0000000..5ea252e
--- /dev/null
+++ b/deploy/grafana/data-avalanche-pipelines.json
@@ -0,0 +1,702 @@
+{
+  "uid": "data-avalanche-pipelines",
+  "title": "data-avalanche / Pipelines",
+  "description": "Every pipeline of a data-avalanche cluster: state, lag, throughput, sources and sink.",
+  "tags": ["data-avalanche"],
+  "editable": true,
+  "graphTooltip": 1,
+  "time": {"from": "now-6h", "to": "now"},
+  "refresh": "30s",
+  "schemaVersion": 41,
+  "version": 1,
+  "links": [
+    {
+      "type": "dashboards",
+      "tags": ["data-avalanche"],
+      "asDropdown": true,
+      "title": "data-avalanche",
+      "includeVars": true,
+      "keepTime": true
+    }
+  ],
+  "templating": {
+    "list": [
+      {
+        "name": "datasource",
+        "label": "Data source",
+        "type": "datasource",
+        "query": "prometheus",
+        "current": {},
+        "hide": 0
+      },
+      {
+        "name": "job",
+        "label": "Job",
+        "type": "query",
+        "datasource": {"type": "prometheus", "uid": "${datasource}"},
+        "query": {
+          "query": "label_values(data_avalanche_cluster_members, job)",
+          "refId": "job"
+        },
+        "definition": "label_values(data_avalanche_cluster_members, job)",
+        "refresh": 2,
+        "sort": 1,
+        "current": {},
+        "hide": 0
+      }
+    ]
+  },
+  "annotations": {"list": []},
+  "panels": [
+    {
+      "id": 1,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 0},
+      "type": "row",
+      "title": "Pipelines",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 2,
+      "gridPos": {"h": 4, "w": 4, "x": 0, "y": 1},
+      "type": "stat",
+      "title": "Running",
+      "description": "Pipelines running.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "sum(data_avalanche_pipeline_status{job=\"$job\",status=\"running\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 3,
+      "gridPos": {"h": 4, "w": 4, "x": 4, "y": 1},
+      "type": "stat",
+      "title": "Paused or stopped",
+      "description": "Pipelines an operator paused or stopped.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "none",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "sum(data_avalanche_pipeline_status{job=\"$job\",status=~\"paused|stopped\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 4,
+      "gridPos": {"h": 4, "w": 4, "x": 8, "y": 1},
+      "type": "stat",
+      "title": "In error",
+      "description": "Pipelines stopped on an error an operator must act on.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "thresholds": {
+            "mode": "absolute",
+            "steps": [
+              {
+                "color": "green",
+                "value": null
+              },
+              {
+                "color": "red",
+                "value": 1
+              }
+            ]
+          }
+        },
+        "overrides": []
+      },
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "background",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "sum(data_avalanche_pipeline_status{job=\"$job\",status=\"error\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 5,
+      "gridPos": {"h": 4, "w": 4, "x": 12, "y": 1},
+      "type": "stat",
+      "title": "Over lag target",
+      "description": "Pipelines whose lag is above their lag_target.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "thresholds": {
+            "mode": "absolute",
+            "steps": [
+              {
+                "color": "green",
+                "value": null
+              },
+              {
+                "color": "red",
+                "value": 1
+              }
+            ]
+          }
+        },
+        "overrides": []
+      },
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "background",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "count(data_avalanche_replication_lag_seconds{job=\"$job\"} > data_avalanche_lag_target_seconds{job=\"$job\"}) or vector(0)",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 6,
+      "gridPos": {"h": 4, "w": 4, "x": 16, "y": 1},
+      "type": "stat",
+      "title": "Halted tables",
+      "description": "Tables the pipelines halted.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "thresholds": {
+            "mode": "absolute",
+            "steps": [
+              {
+                "color": "green",
+                "value": null
+              },
+              {
+                "color": "red",
+                "value": 1
+              }
+            ]
+          }
+        },
+        "overrides": []
+      },
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "background",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "sum(data_avalanche_halted_tables{job=\"$job\"})",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 7,
+      "gridPos": {"h": 4, "w": 4, "x": 20, "y": 1},
+      "type": "stat",
+      "title": "Snapshot jobs failed",
+      "description": "Snapshot jobs that failed over the range shown.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "thresholds": {
+            "mode": "absolute",
+            "steps": [
+              {
+                "color": "green",
+                "value": null
+              },
+              {
+                "color": "red",
+                "value": 1
+              }
+            ]
+          }
+        },
+        "overrides": []
+      },
+      "options": {
+        "reduceOptions": {
+          "calcs": ["lastNotNull"],
+          "fields": "",
+          "values": false
+        },
+        "textMode": "value",
+        "colorMode": "background",
+        "graphMode": "none"
+      },
+      "targets": [
+        {
+          "datasource": {"type": "prometheus", "uid": "${datasource}"},
+          "expr": "sum(increase(data_avalanche_snapshot_jobs_total{job=\"$job\",outcome=\"failed\"}[$__range])) or vector(0)",
+          "legendFormat": "",
+          "refId": "A",
+          "instant": true,
+          "range": false
+        }
+      ]
+    },
+    {
+      "id": 8,
+      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 5},
+      "type": "timeseries",
+      "title": "Replication lag",
+      "description": "Each pipeline's oldest change read and not yet in the sink. Click a line for the pipeline's dashboard.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "max by (pipeline) (data_avalanche_replication_lag_seconds{job=\"$job\"})",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 9,
+      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 5},
+      "type": "timeseries",
+      "title": "Lag over target",
+      "description": "Each pipeline's lag as a share of its lag_target: above 100%, it is late.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "percentunit",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "max by (pipeline) (data_avalanche_replication_lag_seconds{job=\"$job\"} / data_avalanche_lag_target_seconds{job=\"$job\"})",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 10,
+      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 13},
+      "type": "timeseries",
+      "title": "Rows read",
+      "description": "Rows read from the sources, changes and snapshot rows.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "sum by (pipeline) (rate(data_avalanche_rows_read_total{job=\"$job\"}[$__rate_interval]))",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 11,
+      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 13},
+      "type": "timeseries",
+      "title": "Rows written",
+      "description": "Rows the sink's commits wrote.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "sum by (pipeline) (rate(data_avalanche_rows_written_total{job=\"$job\"}[$__rate_interval]))",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 12,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 21},
+      "type": "row",
+      "title": "Sources",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 13,
+      "gridPos": {"h": 8, "w": 8, "x": 0, "y": 22},
+      "type": "timeseries",
+      "title": "WAL held over threshold (PostgreSQL)",
+      "description": "The WAL each slot holds as a share of its threshold (globals.console.attention).",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "percentunit",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "max by (pipeline) (data_avalanche_wal_lag_bytes{job=\"$job\"} / data_avalanche_wal_lag_threshold_bytes{job=\"$job\"})",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 14,
+      "gridPos": {"h": 8, "w": 8, "x": 8, "y": 22},
+      "type": "timeseries",
+      "title": "Binlog lag over expiry (MySQL, MariaDB)",
+      "description": "How far each binlog stream reads behind, as a share of how long the server keeps its binlogs.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "percentunit",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "max by (pipeline) (data_avalanche_binlog_lag_seconds{job=\"$job\"} / data_avalanche_binlog_expire_seconds{job=\"$job\"})",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 15,
+      "gridPos": {"h": 8, "w": 8, "x": 16, "y": 22},
+      "type": "timeseries",
+      "title": "Source reconnects",
+      "description": "Stream sessions reopened after a source failure.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "sum by (pipeline) (increase(data_avalanche_source_reconnects_total{job=\"$job\"}[$__rate_interval]))",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 16,
+      "gridPos": {"h": 1, "w": 24, "x": 0, "y": 30},
+      "type": "row",
+      "title": "Sink",
+      "collapsed": false,
+      "panels": []
+    },
+    {
+      "id": 17,
+      "gridPos": {"h": 8, "w": 8, "x": 0, "y": 31},
+      "type": "timeseries",
+      "title": "Commit time (p99)",
+      "description": "The slowest commits of each pipeline, retries included.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "s",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "histogram_quantile(0.99, sum by (pipeline, le) (rate(data_avalanche_sink_commit_duration_seconds_bucket{job=\"$job\"}[$__rate_interval])))",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 18,
+      "gridPos": {"h": 8, "w": 8, "x": 8, "y": 31},
+      "type": "timeseries",
+      "title": "Commit failures",
+      "description": "Failed commit attempts, retried ones included.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "sum by (pipeline) (increase(data_avalanche_sink_commit_failures_total{job=\"$job\"}[$__rate_interval]))",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    },
+    {
+      "id": 19,
+      "gridPos": {"h": 8, "w": 8, "x": 16, "y": 31},
+      "type": "timeseries",
+      "title": "Rows copied per row written",
+      "description": "What a MERGE rewrites unchanged for each row it writes: high with random keys over large tables.",
+      "datasource": {"type": "prometheus", "uid": "${datasource}"},
+      "fieldConfig": {
+        "defaults": {
+          "unit": "short",
+          "custom": {"fillOpacity": 10, "showPoints": "never"},
+          "min": 0,
+          "links": [
+            {
+              "title": "${__field.labels.pipeline}",
+              "url": "/d/data-avalanche-pipeline/data-avalanche-pipeline?var-pipeline=${__field.labels.pipeline}&${datasource:queryparam}&${job:queryparam}&${__url_time_range}"
+            }
+          ]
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
+          "expr": "sum by (pipeline) (rate(data_avalanche_sink_merge_rows_copied_total{job=\"$job\"}[$__rate_interval])) / sum by (pipeline) (rate(data_avalanche_rows_written_total{job=\"$job\"}[$__rate_interval]))",
+          "legendFormat": "{{pipeline}}",
+          "refId": "A"
+        }
+      ]
+    }
+  ]
+}
````

- [ ] **Step 4: Run the test, and look at them**

```bash
cargo test -p data-avalanche-telemetry --test catalogue
```

Expected: `catalogue` 4 passed. Then import the three into a Grafana with a Prometheus that
scrapes a node (Verification has the setup): every panel's query runs without an error, and each
draws on a node with PostgreSQL and MySQL pipelines, but those of what didn't happen (failures,
a paused pipeline) and, off Linux, the process figures.

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche-telemetry deploy/grafana
git commit -m "feat(deploy): Grafana dashboards of the cluster, the pipelines and a pipeline (DA-OBS-10)"
```

### Task 5: The chart's ServiceMonitor, PrometheusRule and dashboards

**Files:**
- Create: `deploy/helm/data-avalanche/templates/servicemonitor.yaml`, `prometheusrule.yaml`,
  `dashboards.yaml`; `ci/monitoring-values.yaml`; `files/alerts.yaml` and
  `files/dashboards/*.json` (copies)
- Modify: `deploy/helm/data-avalanche/values.yaml`, `README.md`; `.github/workflows/ci.yml`
- Test: `crates/data-avalanche/tests/packaging.rs`

**Interfaces:**
- Consumes: Tasks 3 and 4's files.
- Produces: `monitoring.serviceMonitor.{enabled,labels,interval,tlsConfig}`,
  `monitoring.prometheusRule.{enabled,labels}`, `monitoring.dashboards.{enabled,labels,annotations}`
  (Task 6's pages name them).

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/crates/data-avalanche/tests/packaging.rs b/crates/data-avalanche/tests/packaging.rs
index 69d78a6..c44c032 100644
--- a/crates/data-avalanche/tests/packaging.rs
+++ b/crates/data-avalanche/tests/packaging.rs
@@ -135,6 +135,7 @@ fn the_examples_configs_validate_with_the_pod_s_environment() {
         "ci/example-values.yaml",
         "ci/tls-values.yaml",
         "ci/console-values.yaml",
+        "ci/monitoring-values.yaml",
     ] {
         let config = block(&chart(example), "config");
         let report = validate_str(&config, &pod_env());
@@ -142,6 +143,47 @@ fn the_examples_configs_validate_with_the_pod_s_environment() {
     }
 }
 
+/// The chart renders the alert rules and the dashboards from its own copies (Helm reads no file
+/// outside the chart): each the same as the one in `deploy/` that CI tests.
+#[test]
+fn the_chart_s_monitoring_files_are_deploy_s() {
+    assert_eq!(
+        chart("files/alerts.yaml"),
+        repo("deploy/prometheus/alerts.yaml"),
+        "files/alerts.yaml"
+    );
+    let names = |dir: &str| -> Vec<String> {
+        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
+            .join("../..")
+            .join(dir);
+        let mut names: Vec<String> = std::fs::read_dir(&path)
+            .unwrap_or_else(|e| panic!("{}: {e}", path.display()))
+            .map(|e| {
+                e.expect("an entry")
+                    .file_name()
+                    .into_string()
+                    .expect("UTF-8")
+            })
+            .filter(|n| n.ends_with(".json"))
+            .collect();
+        names.sort();
+        names
+    };
+    let dashboards = names("deploy/grafana");
+    assert_eq!(dashboards.len(), 3, "{dashboards:?}");
+    assert_eq!(
+        names("deploy/helm/data-avalanche/files/dashboards"),
+        dashboards
+    );
+    for name in dashboards {
+        assert_eq!(
+            chart(&format!("files/dashboards/{name}")),
+            repo(&format!("deploy/grafana/{name}")),
+            "{name}"
+        );
+    }
+}
+
 #[test]
 fn the_chart_sets_the_environment_its_values_document() {
     let statefulset = chart("templates/statefulset.yaml");
````

- [ ] **Step 2: Run them to see them fail**

```bash
cargo test -p data-avalanche --test packaging
```

Expected: `the_chart_s_monitoring_files_are_deploy_s` and
`the_examples_configs_validate_with_the_pod_s_environment` fail: `files/alerts.yaml: No such
file or directory`, `ci/monitoring-values.yaml: No such file or directory`.

- [ ] **Step 3: Add the objects, the copies and the CI checks**

The chart's copies first:

```bash
mkdir -p deploy/helm/data-avalanche/files/dashboards
cp deploy/prometheus/alerts.yaml deploy/helm/data-avalanche/files/alerts.yaml
cp deploy/grafana/*.json deploy/helm/data-avalanche/files/dashboards/
```

Then:

````diff
diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml
index bf9ccc6..99062d4 100644
--- a/.github/workflows/ci.yml
+++ b/.github/workflows/ci.yml
@@ -56,18 +56,27 @@ jobs:
           docker run --rm -v "$PWD/deploy/prometheus:/rules:ro" --entrypoint promtool
           prom/prometheus:v3.16.0 test rules /rules/alerts.test.yaml
       # The Helm chart (M11a): lint, render with its example values, and validate the objects
-      # against the Kubernetes API's schemas; packaging.rs validates the example's config.
+      # against the Kubernetes API's schemas, the Prometheus Operator's from the CRDs catalog
+      # (pinned); packaging.rs validates the example's config.
       - uses: azure/setup-helm@v5
         with:
           version: v4.3.2
       - name: Helm chart
         run: |
           chart=deploy/helm/data-avalanche
+          crds='https://raw.githubusercontent.com/datreeio/CRDs-catalog/a156431e79b70bc42c4a280a90abc1d5f1045e69/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'
           for values in "$chart"/ci/*-values.yaml; do
+
             helm lint --strict "$chart" -f "$values"
             helm template ci "$chart" -f "$values" \
-              | docker run --rm -i ghcr.io/yannh/kubeconform:v0.8.0 -strict -summary -kubernetes-version 1.37.0 -
+              | docker run --rm -i ghcr.io/yannh/kubeconform:v0.8.0 -strict -summary -kubernetes-version 1.37.0 \
+                  -schema-location default -schema-location "$crds" -
           done
+          # The monitoring objects only when asked (1.1.1).
+          kinds() { helm template ci "$chart" -f "$chart/ci/$1-values.yaml" | sed -n 's/^kind: //p' | sort | tr '\n' ' '; }
+          [ "$(kinds monitoring)" = "ConfigMap ConfigMap PodDisruptionBudget PrometheusRule Service Service ServiceAccount ServiceMonitor StatefulSet " ]
+          [ "$(kinds example)" = "ConfigMap PodDisruptionBudget Service Service ServiceAccount StatefulSet " ]
+
           # The API's TLS turns the probes to HTTPS.
           [ "$(helm template ci "$chart" -f "$chart/ci/tls-values.yaml" | grep -c 'scheme: HTTPS')" = 3 ]
           # The console on: the notes give its address.
diff --git a/deploy/helm/data-avalanche/README.md b/deploy/helm/data-avalanche/README.md
index d3d33bf..0a1ca03 100644
--- a/deploy/helm/data-avalanche/README.md
+++ b/deploy/helm/data-avalanche/README.md
@@ -71,6 +71,33 @@ between pods' counters; scrape the pods instead. With the API's TLS on, tell the
 reach the pods over HTTPS through `ingress.annotations` (ingress-nginx:
 `nginx.ingress.kubernetes.io/backend-protocol: HTTPS`).
 
+### Prometheus and Grafana
+
+With the [Prometheus Operator](https://prometheus-operator.dev/) (kube-prometheus-stack, say),
+the chart can add what scrapes the pods and what watches them; each is off by default:
+
+| Value | Adds |
+|---|---|
+| `monitoring.serviceMonitor.enabled` | A ServiceMonitor of every pod's `/metrics`, under the job `data-avalanche` |
+| `monitoring.prometheusRule.enabled` | A PrometheusRule of the alert rules ([`deploy/prometheus/alerts.yaml`](https://github.com/alex-karpenko/data-avalanche/blob/main/deploy/prometheus/alerts.yaml)) |
+| `monitoring.dashboards.enabled` | A ConfigMap of the three Grafana dashboards ([`deploy/grafana`](https://github.com/alex-karpenko/data-avalanche/tree/main/deploy/grafana)), labelled for Grafana's dashboard sidecar |
+
+The rules and the dashboards select the job `data-avalanche`: scraped another way, name the
+job so. Give each object the labels your Prometheus and Grafana select by
+(`monitoring.*.labels`, e.g. `release: kube-prometheus-stack`). With the API's TLS on, the
+ServiceMonitor scrapes over HTTPS: give it the CA in `monitoring.serviceMonitor.tlsConfig`.
+
+```sh
+helm install cdc oci://ghcr.io/alex-karpenko/charts/data-avalanche --version 1.1.1 \
+  --set-file config=config.yaml -f values.yaml \
+
+  --set monitoring.serviceMonitor.enabled=true,monitoring.prometheusRule.enabled=true \
+
+  --set monitoring.dashboards.enabled=true \
+  --set-string monitoring.serviceMonitor.labels.release=kube-prometheus-stack \
+  --set-string monitoring.prometheusRule.labels.release=kube-prometheus-stack
+```
+
 ## Values
 
 | Key | Default | |
@@ -94,6 +121,10 @@ reach the pods over HTTPS through `ingress.annotations` (ingress-nginx:
 | `podSecurityContext`, `securityContext` | non-root (65532), read-only root, no capabilities | `/tmp` is an `emptyDir` |
 | `hostAliases` | `[]` | Names the pods resolve beside the cluster's DNS |
 | `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`, `affinity`, `topologySpreadConstraints`, `extraVolumes`, `extraVolumeMounts`, `imagePullSecrets` | empty | |
+| `monitoring.serviceMonitor.enabled`, `.labels`, `.interval`, `.tlsConfig` | `false`, `{}`, `30s`, `{}` | See [Prometheus and Grafana](#prometheus-and-grafana) |
+| `monitoring.prometheusRule.enabled`, `.labels` | `false`, `{}` | |
+| `monitoring.dashboards.enabled`, `.labels`, `.annotations` | `false`, `{grafana_dashboard: "1"}`, `{}` | |
+
 
 ## Memory
 
diff --git a/deploy/helm/data-avalanche/ci/monitoring-values.yaml b/deploy/helm/data-avalanche/ci/monitoring-values.yaml
new file mode 100644
index 0000000..acb3253
--- /dev/null
+++ b/deploy/helm/data-avalanche/ci/monitoring-values.yaml
@@ -0,0 +1,50 @@
+# The example cluster (example-values.yaml) with the Prometheus Operator objects and the
+# Grafana dashboards on. Checked by `helm lint`, `helm template` and kubeconform (with the
+# operator's CRD schemas) in CI; packaging.rs validates its config.
+replicaCount: 3
+env:
+  - name: ORDERS_DB_PASSWORD
+    valueFrom:
+      secretKeyRef: { name: orders-db, key: password }
+serviceAccount:
+  annotations:
+    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/data-avalanche
+config:
+  config_version: 1
+  globals:
+    cloud: aws
+    state: { bucket: example-cdc-state, prefix: cdc }
+    api: { address: "0.0.0.0:8080" }
+    log: { level: info, format: json }
+    cluster:
+      discovery: dns
+      discovery_dns_name: ${DATA_AVALANCHE_DISCOVERY_DNS_NAME}
+      memberlist:
+        node_name: ${POD_NAME}
+        advertise_addr: ${POD_IP}
+        bind_port: 7946
+        advertise_port: 7946
+  pipelines:
+    orders:
+      id: orders
+      source:
+        host: orders-db.example.internal
+        db: orders
+        user: cdc
+        password: ${ORDERS_DB_PASSWORD}
+        postgres: { publication: orders_pub, slot: orders_slot }
+      tables: { include: [public.*] }
+      sink:
+        type: delta
+        bucket: example-lake
+        prefix: orders
+monitoring:
+  serviceMonitor:
+    enabled: true
+    labels: { release: kube-prometheus-stack }
+  prometheusRule:
+    enabled: true
+    labels: { release: kube-prometheus-stack }
+  dashboards:
+    enabled: true
+    annotations: { grafana_folder: data-avalanche }
diff --git a/deploy/helm/data-avalanche/templates/dashboards.yaml b/deploy/helm/data-avalanche/templates/dashboards.yaml
new file mode 100644
index 0000000..d691a7e
--- /dev/null
+++ b/deploy/helm/data-avalanche/templates/dashboards.yaml
@@ -0,0 +1,22 @@
+{{- if .Values.monitoring.dashboards.enabled }}
+# The Grafana dashboards of deploy/grafana (files/dashboards holds their copies), for Grafana's
+# dashboard sidecar.
+apiVersion: v1
+kind: ConfigMap
+metadata:
+  name: {{ include "data-avalanche.fullname" . }}-dashboards
+  labels:
+    {{- include "data-avalanche.labels" . | nindent 4 }}
+    {{- with .Values.monitoring.dashboards.labels }}
+    {{- toYaml . | nindent 4 }}
+    {{- end }}
+  {{- with .Values.monitoring.dashboards.annotations }}
+  annotations:
+    {{- toYaml . | nindent 4 }}
+  {{- end }}
+data:
+  {{- range $path, $_ := .Files.Glob "files/dashboards/*.json" }}
+  {{ base $path }}: |-
+    {{- $.Files.Get $path | nindent 4 }}
+  {{- end }}
+{{- end }}
diff --git a/deploy/helm/data-avalanche/templates/prometheusrule.yaml b/deploy/helm/data-avalanche/templates/prometheusrule.yaml
new file mode 100644
index 0000000..9ef55f4
--- /dev/null
+++ b/deploy/helm/data-avalanche/templates/prometheusrule.yaml
@@ -0,0 +1,14 @@
+{{- if .Values.monitoring.prometheusRule.enabled }}
+# The alert rules of deploy/prometheus/alerts.yaml (files/alerts.yaml is its copy).
+apiVersion: monitoring.coreos.com/v1
+kind: PrometheusRule
+metadata:
+  name: {{ include "data-avalanche.fullname" . }}
+  labels:
+    {{- include "data-avalanche.labels" . | nindent 4 }}
+    {{- with .Values.monitoring.prometheusRule.labels }}
+    {{- toYaml . | nindent 4 }}
+    {{- end }}
+spec:
+  {{- .Files.Get "files/alerts.yaml" | nindent 2 }}
+{{- end }}
diff --git a/deploy/helm/data-avalanche/templates/servicemonitor.yaml b/deploy/helm/data-avalanche/templates/servicemonitor.yaml
new file mode 100644
index 0000000..3d707ed
--- /dev/null
+++ b/deploy/helm/data-avalanche/templates/servicemonitor.yaml
@@ -0,0 +1,27 @@
+{{- if .Values.monitoring.serviceMonitor.enabled }}
+# Every pod's /metrics, under the job data-avalanche the alert rules and the dashboards select
+# (the pods' app.kubernetes.io/name).
+apiVersion: monitoring.coreos.com/v1
+kind: ServiceMonitor
+metadata:
+  name: {{ include "data-avalanche.fullname" . }}
+  labels:
+    {{- include "data-avalanche.labels" . | nindent 4 }}
+    {{- with .Values.monitoring.serviceMonitor.labels }}
+    {{- toYaml . | nindent 4 }}
+    {{- end }}
+spec:
+  jobLabel: app.kubernetes.io/name
+  selector:
+    matchLabels:
+      {{- include "data-avalanche.selectorLabels" . | nindent 6 }}
+  endpoints:
+    - port: api
+      path: /metrics
+      scheme: {{ include "data-avalanche.scheme" . | lower }}
+      interval: {{ .Values.monitoring.serviceMonitor.interval }}
+      {{- with .Values.monitoring.serviceMonitor.tlsConfig }}
+      tlsConfig:
+        {{- toYaml . | nindent 8 }}
+      {{- end }}
+{{- end }}
diff --git a/deploy/helm/data-avalanche/values.yaml b/deploy/helm/data-avalanche/values.yaml
index c1213a3..79bb1cb 100644
--- a/deploy/helm/data-avalanche/values.yaml
+++ b/deploy/helm/data-avalanche/values.yaml
@@ -153,3 +153,28 @@ affinity: {}
 topologySpreadConstraints: []
 extraVolumes: []
 extraVolumeMounts: []
+
+# Prometheus Operator and Grafana objects (1.1.1), each off by default. The ServiceMonitor and the
+# PrometheusRule need the operator's CRDs (monitoring.coreos.com/v1). The rules and the dashboards
+# are the ones in the repository's deploy/prometheus and deploy/grafana, which name the scrape job
+# data-avalanche: the ServiceMonitor names it so.
+monitoring:
+  serviceMonitor:
+    enabled: false
+    # Labels the Prometheus selects its ServiceMonitors by, e.g. { release: kube-prometheus-stack }.
+    labels: {}
+    interval: 30s
+    # The scrape's TLS when the API's TLS is on (the ServiceMonitor's tlsConfig), e.g.
+    # { ca: { secret: { name: cdc-ca, key: ca.crt } }, serverName: data-avalanche }.
+    tlsConfig: {}
+  prometheusRule:
+    enabled: false
+    # Labels the Prometheus selects its rules by.
+    labels: {}
+  dashboards:
+    enabled: false
+    # The label Grafana's dashboard sidecar looks for (kube-prometheus-stack's default).
+    labels:
+      grafana_dashboard: "1"
+    # E.g. { grafana_folder: data-avalanche } for the sidecar's folder annotation.
+    annotations: {}
````

- [ ] **Step 4: Run the tests and CI's chart step**

```bash
cargo test -p data-avalanche --test packaging
```

and the workflow's `Helm chart` step as written (Helm v4.3, Docker): every values file lints
and its objects validate (the monitoring one: 9 resources, `Valid: 9`, the ServiceMonitor and the
PrometheusRule against the CRD schemas), and the kinds checks pass. `actionlint` (the
`Workflows` step) is clean.

Expected: `packaging` 11 passed; the step exits 0.

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche/tests/packaging.rs deploy/helm .github/workflows/ci.yml
git commit -m "feat(chart): a ServiceMonitor, the alert rules and the dashboards, each off by default (DA-OBS-10, DA-OBS-11)"
```

### Task 6: The site

**Files:**
- Create: `docs/src/content/docs/runbooks/alerts.md`
- Modify: `docs/src/content/docs/deployment/observability.md`, `deployment/kubernetes.md`;
  `crates/data-avalanche-config/src/field_docs.rs`
- Regenerated: `docs/src/content/docs/reference/configuration.md` (`cargo xtask docs`)
- Test: `crates/data-avalanche-telemetry/tests/catalogue.rs`

**Interfaces:**
- Consumes: Task 3's alerts (one section each, at the anchor its `runbook_url` names), Task 4's
  dashboards, Task 5's values.
- Produces: nothing later tasks use.

- [ ] **Step 1: Write the failing test**

````diff
diff --git a/crates/data-avalanche-telemetry/tests/catalogue.rs b/crates/data-avalanche-telemetry/tests/catalogue.rs
index 141b2ed..4bc075f 100644
--- a/crates/data-avalanche-telemetry/tests/catalogue.rs
+++ b/crates/data-avalanche-telemetry/tests/catalogue.rs
@@ -306,6 +306,34 @@ fn the_alert_rules_name_only_catalogued_series_and_have_a_runbook() {
     assert_eq!(count, 23, "the rules alerts.test.yaml tests");
 }
 
+/// The site's Alerts runbook has a section for each alert, the one its `runbook_url` names, and
+/// none for an alert that isn't.
+#[test]
+fn every_alert_has_its_section_in_the_runbook() {
+    let rules: serde_json::Value = serde_saphyr::from_str(include_str!(concat!(
+        env!("CARGO_MANIFEST_DIR"),
+        "/../../deploy/prometheus/alerts.yaml"
+    )))
+    .expect("the rules parse");
+    let alerts: BTreeSet<&str> = rules["groups"]
+        .as_array()
+        .expect("groups")
+        .iter()
+        .flat_map(|g| g["rules"].as_array().expect("a group's rules"))
+        .map(|r| r["alert"].as_str().expect("an alert"))
+        .collect();
+    let runbook = include_str!(concat!(
+        env!("CARGO_MANIFEST_DIR"),
+        "/../../docs/src/content/docs/runbooks/alerts.md"
+    ));
+    let sections: BTreeSet<&str> = runbook
+        .lines()
+        .filter_map(|l| l.strip_prefix("### "))
+        .filter(|h| h.starts_with("DataAvalanche"))
+        .collect();
+    assert_eq!(sections, alerts);
+}
+
 /// The labels Prometheus adds to every series it scrapes.
 const SCRAPED: &[&str] = &["job", "instance"];
 
````

- [ ] **Step 2: Run it to see it fail**

```bash
cargo test -p data-avalanche-telemetry --test catalogue
```

Expected: it doesn't compile: `couldn't read .../docs/src/content/docs/runbooks/alerts.md`.

- [ ] **Step 3: Write the pages**

````diff
diff --git a/crates/data-avalanche-config/src/field_docs.rs b/crates/data-avalanche-config/src/field_docs.rs
index bc86325..00adb9e 100644
--- a/crates/data-avalanche-config/src/field_docs.rs
+++ b/crates/data-avalanche-config/src/field_docs.rs
@@ -702,7 +702,7 @@ pub const FIELD_DOCS: &[FieldDoc] = &[
     f(
         "pipelines.*.sink.metrics.per_table",
         Value("false"),
-        "Add the `table` label to the per-table metrics; it multiplies the series.",
+        "Add the `table` label to the per-table metrics: snapshot progress and state, the rows written and the MERGE cost (files rewritten, rows copied); it multiplies the series.",
     ),
     f(
         "pipelines.*.sink.iceberg.strategy",
diff --git a/docs/src/content/docs/deployment/kubernetes.md b/docs/src/content/docs/deployment/kubernetes.md
index b55aa5e..95622d5 100644
--- a/docs/src/content/docs/deployment/kubernetes.md
+++ b/docs/src/content/docs/deployment/kubernetes.md
@@ -179,3 +179,26 @@ authentication, and because each scrape through the Ingress lands on a random po
 see one series jump between pods' counters. Scrape the pods instead. With the API's TLS on, the
 controller must reach the pods over HTTPS: set its annotation in `ingress.annotations` (ingress-nginx:
 `nginx.ingress.kubernetes.io/backend-protocol: HTTPS`). The health probes aren't routed.
+
+## Prometheus and Grafana
+
+With the Prometheus Operator, the chart can add a ServiceMonitor of every pod's `/metrics`, a
+PrometheusRule of the [alert rules](/data-avalanche/deployment/observability/#alerts) and a
+ConfigMap of the [dashboards](/data-avalanche/deployment/observability/#dashboards) for Grafana's
+sidecar. Each is off by default; give each the labels your Prometheus and Grafana select by:
+
+```yaml
+monitoring:
+  serviceMonitor:
+    enabled: true
+    labels: { release: kube-prometheus-stack }
+  prometheusRule:
+    enabled: true
+    labels: { release: kube-prometheus-stack }
+  dashboards:
+    enabled: true
+```
+
+With the API's TLS on, the ServiceMonitor scrapes over HTTPS: give it the CA in
+`monitoring.serviceMonitor.tlsConfig`.
+
diff --git a/docs/src/content/docs/deployment/observability.md b/docs/src/content/docs/deployment/observability.md
index f766a11..c072dfe 100644
--- a/docs/src/content/docs/deployment/observability.md
+++ b/docs/src/content/docs/deployment/observability.md
@@ -12,15 +12,18 @@ exposes the pipelines it owns. Every pipeline series has the labels `pipeline`,
 `source_db`; the node's own gauges (`data_avalanche_cluster_members`,
 `data_avalanche_owned_pipelines`, `data_avalanche_ring_generation`,
 `data_avalanche_config_generation`) and its event counters have none. `sink.metrics.per_table: true` adds a `table` label
-to the snapshot gauges.
+to the snapshot gauges, the rows written and the MERGE cost
+(`data_avalanche_rows_written_total`, `data_avalanche_sink_merge_files_rewritten_total`,
+`data_avalanche_sink_merge_rows_copied_total`: their sum over `table` is the pipeline's).
 
 | Family | Metrics |
 |---|---|
 | Replication | `data_avalanche_replication_lag_seconds`, `data_avalanche_rows_read_total{op}`, `data_avalanche_rows_written_total`, `data_avalanche_flush_duration_seconds`, `data_avalanche_flush_rows`, `data_avalanche_transaction_buffer_bytes` |
-| Source | `data_avalanche_wal_lag_bytes` (PostgreSQL), `data_avalanche_binlog_lag_seconds` (MySQL, MariaDB), `data_avalanche_source_reconnects_total` |
-| Snapshots | `data_avalanche_snapshot_rows_done`, `data_avalanche_snapshot_state`, `data_avalanche_snapshot_chunk_duration_seconds`, `data_avalanche_reconcile_log_entries`, `data_avalanche_reconcile_log_keys` |
+| Source | `data_avalanche_wal_lag_bytes` (PostgreSQL), `data_avalanche_binlog_lag_seconds` and `data_avalanche_binlog_expire_seconds` (MySQL, MariaDB: the server's `binlog_expire_logs_seconds`, absent when it never expires its binlogs), `data_avalanche_source_reconnects_total` |
+| Snapshots | `data_avalanche_snapshot_rows_done`, `data_avalanche_snapshot_state`, `data_avalanche_snapshot_chunk_duration_seconds`, `data_avalanche_snapshot_jobs_total{outcome}` (the jobs that ended: `completed`, `failed`, `cancelled`; counted by the node that runs the pipeline, from zero on a new owner), `data_avalanche_reconcile_log_entries`, `data_avalanche_reconcile_log_keys` |
 | Sink | `data_avalanche_sink_commit_duration_seconds{sink_type}`, `data_avalanche_sink_commit_failures_total`, `data_avalanche_sink_merge_files_rewritten_total`, `data_avalanche_sink_merge_rows_copied_total`, `data_avalanche_sink_soft_dropped_columns` |
-| Cluster | `data_avalanche_lease_state`, `data_avalanche_lease_renew_failures_total`, `data_avalanche_lease_renew_latency_seconds`, `data_avalanche_cluster_members`, `data_avalanche_owned_pipelines`, `data_avalanche_ring_generation` |
+| Cluster | `data_avalanche_lease_state`, `data_avalanche_lease_renew_failures_total`, `data_avalanche_lease_renew_latency_seconds`, `data_avalanche_cluster_members`, `data_avalanche_owned_pipelines`, `data_avalanche_config_generation`, `data_avalanche_ring_generation` |
+
 | Status | `data_avalanche_pipeline_status` (running, paused, stopped, error), `data_avalanche_halted_tables` |
 | Events | `data_avalanche_events_written_total`, `data_avalanche_events_dropped_total`: the node's writes to the cluster's [timeline](/data-avalanche/deployment/events/) |
 | Process | `process_resident_memory_bytes`, `process_cpu_seconds_total` (Linux, the usual names), `data_avalanche_process_memory_limit_bytes`, `data_avalanche_process_cpu_limit_cores`: the container's limits, absent when there is none (a limit set on the pod alone, above its containers', isn't read: set it on the container) |
@@ -49,16 +52,53 @@ The ones to watch first:
 ## Alerts
 
 [`deploy/prometheus/alerts.yaml`](https://github.com/alex-karpenko/data-avalanche/blob/main/deploy/prometheus/alerts.yaml)
-is a starting set of Prometheus rules, with `promtool` tests beside it:
-
-| Alert | When | Runbook |
+holds the alert rules, with `promtool` tests beside it; the chart installs them as a
+PrometheusRule (`monitoring.prometheusRule.enabled`). The lag and the WAL are compared with each
+pipeline's own thresholds (`lag_target`, `globals.console.attention`), which the nodes export; the
+other bounds are in the rules, a starting point to tune. The rules select the scrape job
+`data-avalanche`, as the chart's ServiceMonitor names it. Each alert's `runbook_url` is its
+section of the [Alerts runbook](/data-avalanche/runbooks/alerts/).
+
+| Alert | Severity | When |
 |---|---|---|
-| `DataAvalancheReplicationLag` | lag above 60 s for 5 minutes | [Failover](/data-avalanche/runbooks/failover/), [Sink and flushing](/data-avalanche/configuration/sink/) |
-| `DataAvalancheLeaseDegraded` | a lease `degraded` (a renewal failed, it runs on its safety deadline) for 2 minutes | [Failover](/data-avalanche/runbooks/failover/) |
-| `DataAvalancheTablesHalted` | a halted table | [A halted table](/data-avalanche/runbooks/halted-table/) |
-| `DataAvalanchePipelineError` | a pipeline in `error` | [A halted table](/data-avalanche/runbooks/halted-table/#a-pipeline-in-error) |
-| `DataAvalancheWalLag` | a slot holds more than 10 GiB of WAL for 10 minutes | [A lost position](/data-avalanche/runbooks/position-lost/) |
-| `DataAvalancheEventsDropped` | a node dropped events from the cluster's timeline in the last 15 minutes | [Events](/data-avalanche/deployment/events/#when-the-timeline-has-gaps) |
+| `DataAvalancheNodeDown` | critical | a node unscraped for 2 minutes |
+| `DataAvalancheMembersMissing` | warning | a node sees fewer members than the nodes up, for 5 minutes |
+| `DataAvalancheConfigGenerationsDiffer` | warning | the nodes run different config generations for 10 minutes |
+| `DataAvalancheEventsDropped` | warning | a node dropped events from the cluster's timeline in the last 15 minutes |
+| `DataAvalancheMemoryNearLimit` | warning | a node above 90% of its memory limit for 10 minutes |
+| `DataAvalancheGossipSuspicions` | warning | a node suspected more than 3 times in 15 minutes |
+| `DataAvalancheLeaseDegraded` | warning | a lease `degraded` (a renewal failed, it runs on its safety deadline) for 2 minutes |
+| `DataAvalancheLeaseLost` | warning | a node lost a lease in the last 15 minutes |
+| `DataAvalancheReplicationLag` | warning, critical | lag above `lag_target` for 5 minutes; above ten times it for 15 |
+| `DataAvalanchePipelineError` | critical | a pipeline in `error` |
+| `DataAvalanchePipelineNotRunning` | info | a pipeline paused or stopped for an hour |
+| `DataAvalancheTablesHalted` | warning | a halted table |
+| `DataAvalancheSourceReconnects` | warning | more than 3 reconnects to the source in 15 minutes |
+| `DataAvalancheWalLag` | warning | a slot's WAL above its threshold for 10 minutes |
+| `DataAvalancheBinlogExpiring` | warning, critical | the binlog lag past half the server's binlog expiry for 5 minutes; past 80% |
+| `DataAvalancheCommitFailures` | warning | more than 5 failed commit attempts in 15 minutes |
+| `DataAvalancheSlowCommits` | warning | the p99 commit above a minute for 15 minutes |
+| `DataAvalancheMergeAmplification` | info | over 100 rows copied per row written, and over 10,000 a second, for 30 minutes |
+| `DataAvalancheSnapshotJobFailed` | warning | a snapshot job failed in the last 15 minutes |
+| `DataAvalancheSnapshotStalled` | warning | snapshots running 30 minutes without copying a row, for 15 more |
+| `DataAvalancheSnapshotWaiting` | info | snapshots waiting for an hour |
+
+## Dashboards
+
+[`deploy/grafana`](https://github.com/alex-karpenko/data-avalanche/tree/main/deploy/grafana)
+holds three Grafana dashboards (checked with Grafana 13.3), linked to each other:
+
+
+| Dashboard | Shows |
+|---|---|
+| data-avalanche / Cluster | the nodes up, the members each sees, the config and ring generations, the pipelines each owns, memory and CPU against the limits, gossip, leases and the timeline's events |
+| data-avalanche / Pipelines | every pipeline: its state, lag against its target, rows read and written, the WAL and the binlog against their bounds, commit time and failures, the MERGE cost; a line opens its pipeline |
+| data-avalanche / Pipeline | one pipeline: its state and the node that runs it, lag, reads by operation, writes, flushes, its source, its sink, its snapshots and its lease; by table with `sink.metrics.per_table` |
+
+Import them into Grafana (Dashboards → New → Import), picking the Prometheus data source; or let
+the chart install them as a ConfigMap for Grafana's dashboard sidecar
+(`monitoring.dashboards.enabled`). Each has a `job` variable, `data-avalanche` as the chart's
+ServiceMonitor names it.
 
 ## Chart history
 
diff --git a/docs/src/content/docs/runbooks/alerts.md b/docs/src/content/docs/runbooks/alerts.md
new file mode 100644
index 0000000..ebd1488
--- /dev/null
+++ b/docs/src/content/docs/runbooks/alerts.md
@@ -0,0 +1,177 @@
+---
+title: Alerts
+description: What each of the Prometheus alerts means, and what to look at first.
+sidebar:
+  order: 10
+---
+
+The rules are in
+[`deploy/prometheus/alerts.yaml`](https://github.com/alex-karpenko/data-avalanche/blob/main/deploy/prometheus/alerts.yaml),
+and the chart can install them ([Observability](/data-avalanche/deployment/observability/#alerts)).
+Each alert's `runbook_url` points at its section here. `critical` wants someone now, `warning`
+today, `info` when convenient. The lag and the WAL are compared with the thresholds the
+pipelines' config sets (`lag_target`, `globals.console.attention`), so a reload moves the alerts
+with the console; the other bounds are written in the rules, a starting point to tune.
+
+The [Pipeline dashboard](/data-avalanche/deployment/observability/#dashboards) shows most of what
+these sections ask you to look at, and the pipeline's log says why something failed.
+
+## The cluster and its nodes
+
+### DataAvalancheNodeDown
+
+Prometheus hasn't scraped a node for 2 minutes. Its pipelines stop being renewed: once their
+leases expire, the other nodes take them over ([A node died](/data-avalanche/runbooks/failover/#a-node-died)).
+Look at the pod first (its status, its last log lines, an OOM kill). If the node runs and only the
+scrape fails, the scrape's address, port or TLS is wrong.
+
+### DataAvalancheMembersMissing
+
+A node has seen fewer members than the nodes Prometheus scrapes, for 5 minutes: its gossip doesn't
+reach every node, and the cluster may be split into groups
+([The nodes split into groups](/data-avalanche/runbooks/failover/#the-nodes-split-into-groups)).
+Check that the gossip port (UDP, `memberlist.bind_port`) is open between the pods, and compare
+`GET /v1/cluster/status` on the nodes. The rule counts the nodes up in one scrape job: scrape one
+cluster per job.
+
+### DataAvalancheConfigGenerationsDiffer
+
+For 10 minutes, a node hasn't run the newest config generation. A reload reaches every node
+through the cluster's state and gossip; a node that stays behind logs why (a config it can't
+apply, a state location it can't read). See
+[Change the config](/data-avalanche/runbooks/config-changes/#change-the-config).
+
+### DataAvalancheEventsDropped
+
+A node couldn't write events to the cluster's timeline in the last 15 minutes: the state store
+kept failing, or events came faster than it writes them. The timeline has gaps
+([When the timeline has gaps](/data-avalanche/deployment/events/#when-the-timeline-has-gaps)).
+
+### DataAvalancheMemoryNearLimit
+
+A node has used over 90% of its container's memory limit for 10 minutes, and the next OOM kill is
+close. A node's memory follows the size of the tables it writes more than the rate of changes:
+raise the limit, or spread the pipelines over more nodes
+([Memory](/data-avalanche/deployment/kubernetes/#memory)). Linux only: the figures come from the
+cgroup.
+
+### DataAvalancheGossipSuspicions
+
+The other members suspected a node more than 3 times in 15 minutes: their probes of it went
+unanswered. It refutes each, but its pipelines may move to other nodes. A node that pauses (CPU
+throttled at its limit, `data_avalanche_process_cpu_limit_cores`) or drops packets does this;
+look at its CPU and its network.
+
+## Leases
+
+### DataAvalancheLeaseDegraded
+
+A pipeline's lease renewals have failed for 2 minutes, and the lease runs on its safety deadline:
+the node stops the pipeline when the deadline passes
+([A lease isn't renewed](/data-avalanche/runbooks/failover/#a-lease-isnt-renewed)). The state
+store is slow or refuses the node's writes.
+
+### DataAvalancheLeaseLost
+
+A node that runs lost a pipeline's lease in the last 15 minutes: another node took it over after
+its renewals failed, or the store refused it for good. The pipeline stopped on this node and runs
+on the node that took the lease. Once is a failover; again and again, look at the store's latency
+and at the node's pauses ([Nodes, leases and failover](/data-avalanche/runbooks/failover/)).
+
+## Pipelines
+
+### DataAvalancheReplicationLag
+
+A pipeline's lag (the oldest change read and not yet in the sink) has been above its `lag_target`
+for 5 minutes (`warning`), or above ten times it for 15 minutes (`critical`). The flushes don't
+keep up: look at the commit time and the rows copied per row written
+([DataAvalancheSlowCommits](#dataavalancheslowcommits),
+[DataAvalancheMergeAmplification](#dataavalanchemergeamplification)), at reconnects, and at a
+transaction larger than the flush bounds. After a failover the lag counts from the oldest change
+the earlier node left uncommitted, and comes back once the new node has read that far again. See
+[Flushing](/data-avalanche/configuration/sink/#flushing) and
+[The pipeline's figures](/data-avalanche/runbooks/pipeline-figures/).
+
+### DataAvalanchePipelineError
+
+A pipeline stopped on an error an operator must act on: its status says which
+([A pipeline in error](/data-avalanche/runbooks/halted-table/#a-pipeline-in-error)).
+
+### DataAvalanchePipelineNotRunning
+
+A pipeline has been paused or stopped for an hour. Its source keeps the changes meanwhile: a
+PostgreSQL slot holds WAL on the server's disk, a MySQL or MariaDB binlog may expire. Resume it,
+or remove it ([Pipeline commands](/data-avalanche/runbooks/pipeline-commands/)).
+
+### DataAvalancheTablesHalted
+
+A pipeline halted a table (an unsupported schema change, an unknown type, a table dropped) and
+goes on without it ([A halted table](/data-avalanche/runbooks/halted-table/)).
+
+### DataAvalancheSourceReconnects
+
+A pipeline's stream reopened more than 3 times in 15 minutes. Its log says why each session
+ended: the server restarted or failed over, the network dropped it, or the server refused the
+connection (its connection limit, a password changed, a privilege taken away:
+[Source privileges](/data-avalanche/runbooks/source-privileges/)).
+
+### DataAvalancheWalLag
+
+A PostgreSQL slot has held more WAL than its threshold (`globals.console.attention`) for 10
+minutes. The WAL fills the server's disk, or the server invalidates the slot past
+`max_slot_wal_keep_size`
+([The WAL a slot holds grows](/data-avalanche/runbooks/position-lost/#the-wal-a-slot-holds-grows)).
+
+### DataAvalancheBinlogExpiring
+
+A MySQL or MariaDB stream reads further behind than half (`warning`) or 80% (`critical`) of how
+long the server keeps its binlogs (`binlog_expire_logs_seconds`). Once the lag reaches it, the
+server purges binlogs the stream still needs, and the pipeline must copy its tables again
+([The binlog was purged](/data-avalanche/runbooks/position-lost/#the-binlog-was-purged)). Find why
+it is behind ([DataAvalancheReplicationLag](#dataavalanchereplicationlag)); to buy time, raise
+`binlog_expire_logs_seconds` on the server.
+
+## The sink
+
+### DataAvalancheCommitFailures
+
+A pipeline's commits failed more than 5 times in 15 minutes, retried attempts included. A
+transient failure (the store throttling, a commit that lost a race) is retried; a refusal halts
+the table. The pipeline's log says which, and why.
+
+
+### DataAvalancheSlowCommits
+
+The slowest 1% of a pipeline's commits have taken over a minute for 15 minutes, retries and their
+backoff included. A commit slower than the flush interval holds the next flush back, and the lag
+grows. The usual cause is a MERGE that rewrites much of a large table
+([DataAvalancheMergeAmplification](#dataavalanchemergeamplification)); then the store's latency.
+
+### DataAvalancheMergeAmplification
+
+For 30 minutes, a pipeline's MERGEs have copied over 100 unchanged rows for each row they wrote,
+and over 10,000 rows a second: changes spread over large tables (random keys) rewrite most of
+their files at each flush. A longer flush interval makes fewer, larger MERGEs, which rewrite the
+same files once for more changes ([Flushing](/data-avalanche/configuration/sink/#flushing)); the
+table's page shows which table costs most
+([A table's page](/data-avalanche/runbooks/pipeline-figures/#a-tables-page)).
+
+## Snapshots
+
+### DataAvalancheSnapshotJobFailed
+
+A snapshot job of a pipeline failed in the last 15 minutes. Its failed tables say why; retry it
+once the cause is fixed ([Retry a job](/data-avalanche/runbooks/snapshot-jobs/#retry-a-job)).
+
+### DataAvalancheSnapshotStalled
+
+A pipeline's table snapshots have run for 30 minutes and more without copying a row. A chunk read
+that keeps failing logs why; a source that holds the read (a lock, a long query) shows in the
+server's own activity ([Follow it](/data-avalanche/runbooks/snapshot-jobs/#follow-it)).
+
+### DataAvalancheSnapshotWaiting
+
+A pipeline has had table snapshots waiting for an hour: they read nothing until the transactions
+open on the source when they started end, or until a schema change a rescan found is applied.
+Look for a long-open transaction on the server (PostgreSQL's `pg_stat_activity`, MySQL's
+`information_schema.innodb_trx`) ([Snapshots](/data-avalanche/architecture/snapshots/)).
````

Then regenerate the reference:

```bash
cargo xtask docs
```

- [ ] **Step 4: Run the test, the gates and the site's build**

```bash
cargo test -p data-avalanche-telemetry --test catalogue
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
(cd docs && npm ci && npm run build)
```

Expected: `catalogue` 5 passed; the gates clean; the site builds, `All internal links are
valid.`

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche-config docs
git commit -m "docs(site): the alerts' runbook, the dashboards, the chart's monitoring options (DA-OBS-10, DA-OBS-11)"
```

## After the last task

Pause for the whole-branch review (on request). Then push `feat/claude/m17b-alerts-dashboards`
and open its PR against `main`. When it merges: DA-OBS-10 and DA-OBS-11 ✅ in the gap tracker,
M17b's index row merged, and 1.1.1's release notes say that `DataAvalancheReplicationLag` and
`DataAvalancheWalLag` now compare with each pipeline's configured thresholds.

## Deviations during execution

- Task 3 (the task review's two Important findings, both in the plan's own blocks; ruled by
  Oleksii 2026-12-04):
  - The catalogue test checks the labels of a `{…}` selector only: a `by (…)` label and a series
    outside `data_avalanche_*` (`up`, `process_*`) go unchecked. After Task 4's commit (whose
    block of `catalogue.rs` takes Task 3's as context) a fix commit extends the check to the
    `by`/`without` labels, so it covers the rules and the dashboards.
  - `DataAvalancheReplicationLag` and `DataAvalancheBinlogExpiring` fire at `warning` and at
    `critical` together once the critical threshold is crossed. The rules stay; Task 6's runbook
    adds the Alertmanager `inhibit_rules` entry (a `critical` alert inhibits the `warning` of the
    same `alertname`, `pipeline`, `source_host` and `source_db`).
- After Task 4: the fix commit `test(telemetry): the catalogue checks the rules' and the dashboards'
  grouping labels` adds `grouped` (the labels of `by`, `without`, `on`, `ignoring`, `group_left`
  and `group_right`): each must be one a series of the same expression carries (`table` and
  `state` of the per-table series included) or one a scrape adds.
- Task 5 (the task review's Important finding): Step 3's block of the chart's README puts blank
  lines inside the `helm install` example, after its `\` continuations, so pasted it ends at the
  first; it also leaves a double blank line before `## Memory`, and two blank lines in CI's
  `Helm chart` script. A fix commit (`fix(chart): the README's monitoring install runs as one
  command; …`) removes the five.
- Task 6:
  - Step 1's block of `catalogue.rs` takes as context the `SCRAPED` lines the grouping-labels fix
    moved above the rules' test: its test goes in by hand, after that test, unchanged.
  - Oleksii's ruling on Task 3: `observability.md`'s Alerts section ends with the Alertmanager
    `inhibit_rules` entry (`amtool check-config`: `SUCCESS`, one inhibit rule), and the runbook's
    first paragraph links to it.
  - The task review's Important finding: Step 3's block puts a blank line after the Cluster row
    of `observability.md`'s table of series, which ends the table there; it also leaves a double
    blank line in the Dashboards section and before `### DataAvalancheSlowCommits`, and one at
    the end of `kubernetes.md`. The commit leaves out the one in Dashboards; a fix commit
    (`fix(site): the observability page's series table in one piece; …`) removes the other three.
- The whole-branch review (one fix commit, `fix(telemetry,deploy,site): the whole-branch review —
  …`):
  - A counter created by its first event is born at 1, and the client exports no `_created`, so
    `increase()` never saw a node's first lease loss (`DataAvalancheLeaseLost`): the renew
    failures by class and the commit failures are created at 0 by `status()`, the gossip
    suspicions by direction at 0 by `Metrics::new()`, as D-M17b.2 does for the snapshot jobs.
  - D-M17b.5 assumed one job per cluster, but the chart names every release's job
    `data-avalanche`: `DataAvalancheMembersMissing` and `DataAvalancheConfigGenerationsDiffer`
    compare a release's nodes within `(job, namespace, service)`, the target labels the
    Prometheus Operator adds (absent elsewhere, where the grouping changes nothing); the pages
    say the dashboards show every release under the job.
  - `DataAvalancheSnapshotStalled` counts a running snapshot with no `snapshot_rows_done` yet (a
    per-table one before its first chunk) as one that copied nothing.
  - The catalogue test also checks the dashboards' panel ids and the Pipelines dashboard's link,
    a runbook section per alert exactly once, and a promtool test per alert.
  - The site: the import picks no data source (the variable does), the sidecar's
    `searchNamespace`, a failed job counted before a new owner's first scrape, the binlog expiry
    on servers that keep it elsewhere. The 1.1.1 release notes are collected in
    `doc/v1.1/README.md`.
  - Not done: a reload's relabel racing a commit (or any other setter) can leave a series under
    the old labels. Holding the labels in `committed()` would invert the lock order of the
    setters that hold `seen`; a fix shares one lock between the relabel and every setter.
