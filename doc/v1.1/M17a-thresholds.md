---
updated: 2026-12-04
domain: Configuration
tags: [v1.1.1, implementation-plan, m17a, console, attention, thresholds, metrics, config]
resolves: [DA-OPS-15]
---

# M17a — Configurable Attention Thresholds Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The console's attention thresholds become config (DA-OPS-15): each pipeline's
`lag_target` and the cluster's `globals.console.attention`, applied by a reload without a
restart; the node that runs a pipeline exports its lag target and its slot's WAL threshold, so
1.1.1's alerts (M17b) compare with the same values the console does.

**Architecture:**

- **The config** (Task 1, `crates/data-avalanche-config`): `pipelines.<name>.lag_target` (a
  pipeline key, so `defaults.lag_target` sets it for every pipeline) and
  `globals.console.attention` (eight thresholds), both class R; V-139 and V-140 bound them;
  `Attention::wal_threshold` is the one place the WAL rule is computed in Rust.
- **The metrics** (Task 2, `data-avalanche-telemetry`, `data-avalanche-cluster`): two gauges,
  `data_avalanche_lag_target_seconds` and `data_avalanche_wal_lag_threshold_bytes`, set where the
  controller turns the worker's status into metrics. `attention` reaches every controller as
  `drain_timeout` does: in `ControllerSettings` at start, in each `Reload`, as
  `Update::Attention` to the running controllers.
- **The API** (Task 3, `data-avalanche-api`): `GET /v1/cluster/status`'s `settings.attention`
  and each pipeline's `lag_target_seconds` in `GET /v1/pipelines` (and `/v1/pipelines/{id}`, which
  builds on the same summary).
- **The console** (Task 4, `ui/`): `thresholds(facts)` and `lagTarget(facts, id)` replace the
  nine constants of `overview/attention.ts` on every page that used them; the defaults hold until
  the cluster's status is read, and for a node before 1.1.1 that sends none; a published
  generation reads the cluster, the pipelines and the lease losses again.
- **End to end and the site** (Task 5): a live node exports both gauges and a reload moves them
  without a restart, on PostgreSQL and MySQL; the console's and the observability pages;
  `Admin_Console.md` §4.1.

**Tech Stack:** Rust 1.100.1 (edition 2024), no new crate. Svelte 5.60.2, TypeScript 6.0.3,
Vite 8.4.1, Vitest 5.1.2 with jsdom 31.0.1, svelte-check 4.7.9; no new package.

**Spec:**
- `doc/specs/Configuration_Specification.md` §6.8 (`globals.console.attention`), §9.8
  (`lag_target`), §13.3 (V-140), §13.6 (V-139), §14 (the example): **spec patch S-M17a.1**,
  approved and applied 2026-12-04.
- `doc/specs/System-Overview.md`, Management API endpoints (Cluster status, Pipelines status)
  and the Observability catalogue's Thresholds row: **spec patch S-M17a.2**, approved and applied
  2026-12-04.
- `doc/research/Admin_Console.md` §4.1 (the attention rules and their defaults), §8 (now first:
  the defaults until the cluster is read).
- `doc/analysis/CDC_Design_Gap_Analysis_v1.md` DA-OPS-15 (§70.1, §76, §77).

### Spec patch S-M17a (approved and applied 2026-12-04)

- **S-M17a.1, Configuration:** §6.8 gains `attention` (its YAML and eight rows: `lag_rising_over`
  5m, `wal_share` 0.5, `wal_without_limit` 16GiB, `paused_for` 1h, `failed_jobs_within` 24h,
  `lease_losses_within` 1h, `unheld_for` 30s, `removal_pending_for` 2m; all R); a new §9.8
  `lag_target` (duration, `60s`, R, 1 s – 24 h); V-139 (the attention bounds, `config`) and V-140
  (`lag_target`, `pipeline`); §14's example sets `globals.console.attention` and
  `defaults.lag_target`.
- **S-M17a.2, System-Overview:** Cluster status's settings name the attention thresholds;
  Pipelines status names each pipeline's `lag_target`; the catalogue gains the Thresholds family
  (`data_avalanche_lag_target_seconds`, `data_avalanche_wal_lag_threshold_bytes`).

## Global Constraints

- Toolchain `1.100.1`, edition `2024`. `unsafe_code = "forbid"`. Before every commit these pass:
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`;
  - in `ui/`: `npm run check` (svelte-check, warnings fail it), `npm test`, `npm run build`
    (not alongside clippy).
- **The defaults are 1.1.0's values** (config §6.8, §9.8): a cluster that sets nothing sees the
  same pages and the same copy as before ("Lag target 60 s, rising over 5 min …").
- **Every threshold is class R** (config §1.2): a reload applies it without restarting any
  pipeline; the console reads it again when a generation is published.
- **Only the two per-series thresholds are exported** (D-M17a.2): the lag target and the WAL
  threshold, with the pipeline's three labels, beside `replication_lag_seconds` and
  `wal_lag_bytes`; none of the time windows.
- **A rolling upgrade mixes nodes** (Admin_Console §8): a 1.1.0 node sends no `attention` and no
  `lag_target_seconds`; the console uses the defaults for what it doesn't get.
- **Test gates:** plain `cargo test` and `npm test` stay hermetic. The E2E test (Task 5) needs
  `DATA_AVALANCHE_IT=1` and `test-infra/up.sh`, `--features e2e-hooks`, `--test-threads=1`; it
  runs on PostgreSQL and on MySQL (`DATA_AVALANCHE_E2E_SOURCE=mysql`).
- **The site follows the behaviour in the same milestone** (`doc/v1.0/README.md`).
- **Code blocks:**
  - They are the verified content (`doc/v1.1/M17a` was built and run in a scratch workspace
    before this plan was presented; see Verification), already formatted.
  - Every block is a `git apply`-ready diff. A task's diffs apply in the order given, after the
    earlier tasks'; Step 3's diffs apply on top of Step 1's (a source file with inline tests gets
    its test in Step 1 and the rest in Step 3).
  - Regenerated files are written by their commands, not by hand:
    `crates/data-avalanche-api/openapi.json` by
    `DATA_AVALANCHE_BLESS=1 cargo test -p data-avalanche-api --lib openapi`, and
    `docs/src/content/docs/reference/{configuration,validation-rules,api}.md` and
    `docs/public/openapi.json` by `cargo xtask docs`.
- One commit per task, with the message given. Every commit ends with the session's attribution
  trailer, if one is configured.

## Review Focus

The inputs most likely to hurt someone running 1.1.1. Each is pinned by a test in the task after
the arrow.

1. **A rolling upgrade, a 1.1.0 node answering the console**: no `attention` in its status, no
   `lag_target_seconds` in its pipelines; the pages must keep the defaults, not break or show
   `undefined` → Task 4 (`keeps to the defaults until the cluster says, or when a node before
   1.1.1 says nothing`; `PipelineItem.lag_target_seconds` and `ClusterSettings.attention` are
   optional).
2. **A reload of a threshold that restarts a pipeline, or never reaches the metrics or the
   pages**: it is class R, the running controllers take it, and the console reads it again →
   Task 1 (`a_threshold_change_applies_in_place`), Task 2
   (`the_thresholds_are_exported_and_follow_a_reload`,
   `a_reloaded_attention_reaches_the_running_pipelines`), Task 4 (`lists an event once, and reads
   again what it changed, a burst at once`: a published generation reads the cluster, the
   pipelines and the lease losses), Task 5 (`the_thresholds_are_exported_and_a_reload_moves_them`,
   no "restarted for a reload" in the log).
3. **A WAL threshold where there is no slot**: a MySQL pipeline, or a PostgreSQL one whose slot
   hasn't been read yet, must export no threshold rather than a wrong one → Task 2 (the series is
   dropped once the detail is gone), Task 5 (MySQL has none; PostgreSQL's appears once the slot
   is read).
4. **Pipelines with different lag targets**: each row and chart against its own target, and the
   page's stated rules not claiming one target for all → Task 4 (`keeps to the cluster's
   thresholds and each pipeline's own lag target`: `60 s to 5 min`; `states each pipeline's lag
   against its own target`).
5. **A threshold at or past its bound, in a pipeline or in `defaults`**: the bounds accepted,
   past them refused, `defaults.lag_target` checked like a pipeline's → Task 1 (the V-139 and
   V-140 cases, `the low bounds`, `the high bounds`, `defaults lag target 500ms`).

## Decisions and rulings

Settled with Oleksii (2026-12-04): 1.1.1 is five plans, M17a first (its spec patch, which M17b's
alerts build on); the nodes export the thresholds as metrics so the alerts compare with the
configured values; spec patch S-M17a as written. The rest are Claude's calls.

- **D-M17a.1 The shape** (Task 1, S-M17a). `lag_target` is a top-level pipeline key, not under
  `console`: the exported gauge (and so an alert) needs it whether the console is on or off, and
  `defaults` already gives every pipeline a value without a second global key. The other eight
  are the cluster's, `globals.console.attention`, beside the retentions that also apply with the
  console off. `wal_share` is a float like `tracing.sample_ratio`; `Console` loses `Eq` for it
  (nothing compared it with `Eq` only).
- **D-M17a.2 What is exported** (Task 2). The two thresholds a series is compared against: the
  lag target and the WAL threshold (`Attention::wal_threshold`: `wal_share` × the server's
  `max_slot_wal_keep_size`, or `wal_without_limit` with none). A Prometheus `for:` can't come from
  a metric, so the windows (`paused_for`, `failed_jobs_within`, …) stay the console's; M17b's
  alerts use their defaults and say so. `source.postgres.max_wal_lag_bytes`, the halt, stays
  separate: the threshold warns before it.
- **D-M17a.3 Where the gauges are set** (Task 2). In `PipelineController::observe`, beside
  `wal_lag_bytes`, from the worker's status (`st.source`'s `PgDetail.max_slot_wal_keep_size`), so
  only the node that runs the pipeline exports them and they go with its other series. The lag
  target comes from the controller's pipeline (a reload's `Update::Reconfigure` replaces it); the
  attention from `ControllerSettings.attention`, replaced by `Update::Attention`, which the
  reconciler sends when a `Reload`'s `attention` differs (as `DrainTimeout`). `lag_target` joins
  the families removed with the pipeline's.
- **D-M17a.4 The API's shape** (Task 3). `settings.attention` with each duration in seconds as a
  number (a fraction kept: `1500ms` is `1.5`) and the WAL size in bytes:
  `lag_rising_over_seconds`, `wal_share`, `wal_without_limit_bytes`, `paused_for_seconds`,
  `failed_jobs_within_seconds`, `lease_losses_within_seconds`, `unheld_for_seconds`,
  `removal_pending_for_seconds`; `lag_target_seconds` in the pipeline summary. The OpenAPI
  document models no bodies; the two routes' summaries name the new fields.
- **D-M17a.5 The console** (Task 4). `overview/attention.ts` keeps one `Thresholds` object
  (`DEFAULT_THRESHOLDS`, config §6.8's defaults) and `DEFAULT_LAG_TARGET_S`; `thresholds(f)` maps
  the cluster's settings, `lagTarget(f, id)` a pipeline's own; `lagTargets(f)` states them (`60
  s`, or `15 s to 2 min`). Every page that drew or tested against a constant now asks these:
  the Overview's rules, tiles and rows, the pipeline list and page (chart, sparkline, WAL line),
  a node's page, a job's lag chart, the Cluster's lease and removal lines. `span(s)` (lib/format)
  writes a threshold in one unit (`60 s`, `5 min`, `1 h`, `7 d`), so the copy at the defaults is
  unchanged; one line changes: a pipeline's repeated lease losses say `· 2 within 1 h` instead of
  `· 2 in the last hour`. A published generation (`config.*`) now reads `cluster`, `pipelines`
  and `leases` again too; the lease losses' read waits for the cluster's, whose window it asks.
- **D-M17a.6 V-132's range check** (Task 1). The closure becomes `duration_within(ctx, rule, …)`,
  shared by V-132, V-139 and V-140; it shows a `${VAR}` value as written, not resolved, as V-118
  and V-121 do (V-132's message used to show the resolved value).

## File map

| File | Task | What changes |
|---|---|---|
| `crates/data-avalanche-config/src/{raw,walk,merge,mutability,resolved,build,registry,field_docs}.rs`, `src/rules/domain.rs` | 1 | the keys, their defaults and classes, `Attention`, V-139, V-140 |
| `crates/data-avalanche-config/tests/{load,diff}.rs`, `tests/rules/domain.rs` | 1 | defaults, `defaults.lag_target`, the WAL threshold, class R, the rule cases |
| `xtask/src/config.rs` | 1 | the reference's `globals.console.attention` block |
| `docs/src/content/docs/reference/{configuration,validation-rules}.md` | 1 | regenerated (`cargo xtask docs`) |
| `crates/data-avalanche-telemetry/src/lib.rs`, `tests/{metrics,catalogue}.rs` | 2 | the two gauges |
| `crates/data-avalanche-cluster/src/{controller,reconciler,coordinator,test_support}.rs` | 2 | `ControllerSettings.attention`, `Reload.attention`, `Update::Attention`, `observe` |
| `crates/data-avalanche/src/run.rs`, `crates/data-avalanche-api/src/test_support.rs` | 2 | the settings' `attention` |
| `crates/data-avalanche-api/src/{cluster,pipelines,lib}.rs` | 3 | `settings.attention`, `lag_target_seconds`, the routes' summaries |
| `crates/data-avalanche-api/openapi.json`, `docs/public/openapi.json`, `docs/src/content/docs/reference/api.md` | 3 | regenerated |
| `ui/src/overview/{attention,derive}.ts`, `Overview.svelte`, `ui/src/lib/format.ts`, `ui/src/model/{types.ts,model.svelte.ts}`, `ui/src/cluster/{derive.ts,Cluster.svelte}`, `ui/src/pipelines/{detail.ts,Pipeline.svelte,List.svelte}`, `ui/src/nodes/Node.svelte`, `ui/src/snapshots/Job.svelte` | 4 | the thresholds read, not fixed |
| `ui/src/{overview/attention,lib/format,model/model,pipelines/List}.test.ts`, `ui/src/model/fixtures.ts` | 4 | the tests and the fixture's `attention` |
| `crates/data-avalanche/tests/e2e/observability.rs` | 5 | the live check |
| `docs/src/content/docs/deployment/{console,observability}.md`, `doc/research/Admin_Console.md` | 5 | the site and the design |

## Verification (where the code came from)

Built and run in a scratch worktree from `origin/main` (`c669f22`), 2026-12-04, then split into
the diffs below and replayed on a second fresh worktree: every diff applied in order and the
result matched the verified tree byte for byte.

| Run | Result |
|---|---|
| `cargo fmt --all --check`; both clippy runs | clean |
| `cargo test --workspace` | 1865 passed, 0 failed (1859 before) |
| `npm run check`; `npm test` (UTC and `TZ=Australia/Brisbane`); `npm run build` | 0 errors, 0 warnings; 379 passed in each zone (375 before); built |
| `the_thresholds_are_exported_and_a_reload_moves_them` on PostgreSQL 18 and MySQL 8.4 (`test-infra`) | passed on each (MySQL's first run stopped before its test: RustFS refused a PUT while the node started; the rerun passed) |
| The reconciler test with its send disabled | fails ("a quarter of 1 GiB" never comes): it tests the send |

---

### Task 1: The keys, their bounds and the reference

**Files:**
- Modify: `crates/data-avalanche-config/src/raw.rs`, `walk.rs`, `merge.rs`, `mutability.rs`,
  `resolved.rs`, `build.rs`, `rules/domain.rs`, `registry.rs`, `field_docs.rs`;
  `xtask/src/config.rs`
- Test: `crates/data-avalanche-config/tests/load.rs`, `tests/diff.rs`, `tests/rules/domain.rs`
- Regenerated: `docs/src/content/docs/reference/configuration.md`, `validation-rules.md`

**Interfaces:**
- Consumes: nothing new.
- Produces (re-exported at the crate root, `pub use resolved::*`):
  - `pub struct Attention { lag_rising_over: Duration, wal_share: f64, wal_without_limit: u64,
    paused_for: Duration, failed_jobs_within: Duration, lease_losses_within: Duration,
    unheld_for: Duration, removal_pending_for: Duration }` (`Clone, Copy, PartialEq, Debug,
    Serialize`);
  - `impl Attention { pub fn wal_threshold(&self, max_slot_wal_keep_size: Option<u64>) -> u64 }`;
  - `Console.attention: Attention` (`Console` is `PartialEq`, no longer `Eq`);
  - `Pipeline.lag_target: Duration`.

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/crates/data-avalanche-config/tests/load.rs b/crates/data-avalanche-config/tests/load.rs
index f29dbbc..e4188f5 100644
--- a/crates/data-avalanche-config/tests/load.rs
+++ b/crates/data-avalanche-config/tests/load.rs
@@ -141,8 +141,18 @@ fn applies_spec_defaults() {
                 retention: Duration::from_secs(30 * 24 * 3600)
             },
             prometheus: None,
+            attention: Attention {
+                lag_rising_over: Duration::from_secs(5 * 60),
+                wal_share: 0.5,
+                wal_without_limit: 16 << 30,
+                paused_for: Duration::from_secs(3600),
+                failed_jobs_within: Duration::from_secs(24 * 3600),
+                lease_losses_within: Duration::from_secs(3600),
+                unheld_for: Duration::from_secs(30),
+                removal_pending_for: Duration::from_secs(2 * 60),
+            },
         },
-        "config §6.8's defaults: the console off, its records kept 24 h and 30 days"
+        "config §6.8's defaults: the console off, its records kept 24 h and 30 days, the attention thresholds 1.1.0 fixed"
     );
     let p = &cfg.pipelines["orders"];
     assert_eq!(p.source.ssl_mode, SslMode::Require);
@@ -175,6 +185,42 @@ fn applies_spec_defaults() {
     assert_eq!(delta.timestamp_ntz_as, TimestampNtzAs::TimestampNtz);
     assert_eq!(delta.catalog_type, DeltaCatalogType::None);
     assert!(p.schema_evolution.enabled);
+    assert_eq!(p.lag_target, Duration::from_secs(60), "config §9.8");
+}
+
+#[test]
+fn a_lag_target_comes_from_the_pipeline_then_defaults() {
+    let two = MINIMAL.replace(
+        "pipelines:\n  orders:",
+        "defaults:\n  lag_target: 2m\npipelines:\n  orders:",
+    ) + "  refunds:\n    id: refunds\n    lag_target: 15s\n    source: { host: db.example.com, db: shop, user: cdc, password: \"${PW}\", postgres: { publication: refunds_pub, slot: refunds_slot } }\n    tables: { include: [public.refunds] }\n    sink: { type: delta, bucket: lake, delta: {} }\n";
+    let cfg = load_str(&two, &env(&[("PW", "pw")]), &fp_key())
+        .unwrap_or_else(|r| panic!("{r:#?}"))
+        .config;
+    assert_eq!(
+        (
+            cfg.pipelines["orders"].lag_target,
+            cfg.pipelines["refunds"].lag_target
+        ),
+        (Duration::from_secs(120), Duration::from_secs(15))
+    );
+}
+
+#[test]
+fn the_wal_threshold_is_a_share_of_the_server_s_limit_or_the_fixed_size() {
+    let a = load_str(MINIMAL, &env(&[("PW", "pw")]), &fp_key())
+        .unwrap()
+        .config
+        .globals
+        .console
+        .attention;
+    assert_eq!(a.wal_threshold(Some(10 << 30)), 5 << 30);
+    assert_eq!(a.wal_threshold(None), 16 << 30);
+    let tight = Attention {
+        wal_share: 1.0,
+        ..a
+    };
+    assert_eq!(tight.wal_threshold(Some(64 << 20)), 64 << 20);
 }
 
 #[test]
diff --git a/crates/data-avalanche-config/tests/diff.rs b/crates/data-avalanche-config/tests/diff.rs
index 898058d..8dc7aa9 100644
--- a/crates/data-avalanche-config/tests/diff.rs
+++ b/crates/data-avalanche-config/tests/diff.rs
@@ -60,6 +60,24 @@ fn r_change_applies_in_place() {
     );
 }
 
+#[test]
+fn a_threshold_change_applies_in_place() {
+    let new = MINIMAL
+        .replace(
+            "state: { bucket: app-state }",
+            "state: { bucket: app-state }\n  console: { attention: { wal_share: 0.8 } }",
+        )
+        .replace("    id: orders\n", "    id: orders\n    lag_target: 2m\n");
+    let d = diff(&load(MINIMAL), &load(&new), &unknown);
+    assert!(!d.is_rejected());
+    let (restart, fields, _) = modified(&d);
+    assert!(!restart);
+    assert_eq!(
+        fields,
+        [("pipelines.orders.lag_target".to_string(), Mutability::R)]
+    );
+}
+
 #[test]
 fn pr_change_restarts_the_pipeline() {
     let new = MINIMAL.replace("db.example.com", "db2.example.com");
diff --git a/crates/data-avalanche-config/tests/rules/domain.rs b/crates/data-avalanche-config/tests/rules/domain.rs
index 4d48e0f..55f7ad3 100644
--- a/crates/data-avalanche-config/tests/rules/domain.rs
+++ b/crates/data-avalanche-config/tests/rules/domain.rs
@@ -509,6 +509,54 @@ pub fn cases() -> Vec<Case> {
         case("V-132", Error, "events kept 12 hours", || {
             pg_delta().set("/globals/console/events", json!({"retention": "12h"}))
         }),
+        case("V-139", Error, "lag rising over 30 seconds", || {
+            pg_delta().set(
+                "/globals/console/attention",
+                json!({"lag_rising_over": "30s"}),
+            )
+        }),
+        case("V-139", Error, "a WAL share of 0", || {
+            pg_delta().set("/globals/console/attention", json!({"wal_share": 0}))
+        }),
+        case("V-139", Error, "a WAL share over 1", || {
+            pg_delta().set("/globals/console/attention", json!({"wal_share": 1.5}))
+        }),
+        case("V-139", Error, "16 MiB without a limit", || {
+            pg_delta().set(
+                "/globals/console/attention",
+                json!({"wal_without_limit": "16MiB"}),
+            )
+        }),
+        case("V-139", Error, "a lease unheld for a second", || {
+            pg_delta().set("/globals/console/attention", json!({"unheld_for": "1s"}))
+        }),
+        case("V-139", Error, "lease losses over two days", || {
+            pg_delta().set(
+                "/globals/console/attention",
+                json!({"lease_losses_within": "2d"}),
+            )
+        }),
+        case("V-139", Silent, "the low bounds", || {
+            pg_delta().set("/globals/console/attention", json!({"lag_rising_over": "1m", "wal_share": 0.01, "wal_without_limit": "64MiB", "paused_for": "1m", "failed_jobs_within": "1h", "lease_losses_within": "1m", "unheld_for": "5s", "removal_pending_for": "30s"}))
+        }),
+        case("V-139", Silent, "the high bounds", || {
+            pg_delta().set("/globals/console/attention", json!({"lag_rising_over": "1h", "wal_share": 1, "paused_for": "7d", "failed_jobs_within": "30d", "lease_losses_within": "24h", "unheld_for": "10m", "removal_pending_for": "1h"}))
+        }),
+        case("V-140", Error, "a lag target of 0s", || {
+            pg_delta().set("/pipelines/p/lag_target", json!("0s"))
+        }),
+        case("V-140", Error, "a lag target of 25 hours", || {
+            pg_delta().set("/pipelines/p/lag_target", json!("25h"))
+        }),
+        case("V-140", Error, "defaults lag target 500ms", || {
+            pg_delta().set("/defaults/lag_target", json!("500ms"))
+        }),
+        case("V-140", Silent, "a lag target of 1s", || {
+            pg_delta().set("/pipelines/p/lag_target", json!("1s"))
+        }),
+        case("V-140", Silent, "a lag target of 24 hours", || {
+            pg_delta().set("/defaults/lag_target", json!("24h"))
+        }),
         case("V-132", Silent, "the bounds", || {
             pg_delta().set("/globals/console", json!({"session_ttl": "7d", "history": {"retention": "1h"}, "events": {"retention": "400d"}}))
         }),
````

- [ ] **Step 2: Run them to see them fail**

```bash
export PATH="$HOME/.cargo/bin:$PATH"
unset OTEL_EXPORTER_OTLP_ENDPOINT DATA_AVALANCHE_CLOUD DATA_AVALANCHE_BLESS DATA_AVALANCHE_SKIP_GCS \
  DATA_AVALANCHE_E2E_SOURCE DATA_AVALANCHE_MYSQL DATA_AVALANCHE_IT DATA_AVALANCHE_GCS_BUCKET \
  GOOGLE_SERVICE_ACCOUNT_PATH
cargo test -p data-avalanche-config
```

Expected: the tests don't compile: `cannot find struct ... Attention`, `no field lag_target on
type Pipeline`.

- [ ] **Step 3: Implement the keys, V-139, V-140 and the reference's block**

````diff
diff --git a/crates/data-avalanche-config/src/raw.rs b/crates/data-avalanche-config/src/raw.rs
index fef2dcd..a15eabe 100644
--- a/crates/data-avalanche-config/src/raw.rs
+++ b/crates/data-avalanche-config/src/raw.rs
@@ -160,6 +160,21 @@ pub(crate) struct RawConsole {
     pub history: Option<RawRetention>,
     pub events: Option<RawRetention>,
     pub prometheus: Option<RawPrometheus>,
+    pub attention: Option<RawAttention>,
+}
+
+/// `globals.console.attention` (§6.8): the Overview's attention thresholds.
+#[derive(Debug, Clone, Default, Deserialize)]
+#[serde(deny_unknown_fields)]
+pub(crate) struct RawAttention {
+    pub lag_rising_over: L<Duration>,
+    pub wal_share: L<f64>,
+    pub wal_without_limit: L<ByteSize>,
+    pub paused_for: L<Duration>,
+    pub failed_jobs_within: L<Duration>,
+    pub lease_losses_within: L<Duration>,
+    pub unheld_for: L<Duration>,
+    pub removal_pending_for: L<Duration>,
 }
 
 /// `globals.console.history` and `globals.console.events`.
@@ -205,6 +220,7 @@ pub(crate) struct RawPipeline {
     pub sink: Option<RawSink>,
     pub state: Option<RawPipelineState>,
     pub schema_evolution: Option<RawSchemaEvolution>,
+    pub lag_target: L<Duration>,
 }
 
 #[derive(Debug, Clone, Default, Deserialize)]
diff --git a/crates/data-avalanche-config/src/walk.rs b/crates/data-avalanche-config/src/walk.rs
index 38051b6..e368d3a 100644
--- a/crates/data-avalanche-config/src/walk.rs
+++ b/crates/data-avalanche-config/src/walk.rs
@@ -402,9 +402,20 @@ walk_fields!(RawConsole {
     username_claim,
     history,
     events,
-    prometheus
+    prometheus,
+    attention
 });
 walk_fields!(RawRetention { retention });
+walk_fields!(RawAttention {
+    lag_rising_over,
+    wal_share,
+    wal_without_limit,
+    paused_for,
+    failed_jobs_within,
+    lease_losses_within,
+    unheld_for,
+    removal_pending_for
+});
 walk_fields!(RawPrometheus {
     url,
     basic,
diff --git a/crates/data-avalanche-config/src/merge.rs b/crates/data-avalanche-config/src/merge.rs
index 9d3699b..a4089b2 100644
--- a/crates/data-avalanche-config/src/merge.rs
+++ b/crates/data-avalanche-config/src/merge.rs
@@ -81,7 +81,8 @@ merge_struct!(RawPipeline {
     tables,
     sink,
     state,
-    schema_evolution
+    schema_evolution,
+    lag_target
 });
 merge_struct!(RawTimeouts {
     connect,
diff --git a/crates/data-avalanche-config/src/mutability.rs b/crates/data-avalanche-config/src/mutability.rs
index 68ef934..fc2fadd 100644
--- a/crates/data-avalanche-config/src/mutability.rs
+++ b/crates/data-avalanche-config/src/mutability.rs
@@ -74,6 +74,7 @@ pub(crate) const CLASSES: &[(&str, Mutability)] = &[
     ("pipelines.*.sink.iceberg.catalog.rest.sigv4", R),
     ("pipelines.*.state", Pr),
     ("pipelines.*.schema_evolution", R),
+    ("pipelines.*.lag_target", R),
 ];
 
 fn matches(pattern: &str, path: &[&str]) -> Option<usize> {
diff --git a/crates/data-avalanche-config/src/resolved.rs b/crates/data-avalanche-config/src/resolved.rs
index 9b3ee9c..609c0b9 100644
--- a/crates/data-avalanche-config/src/resolved.rs
+++ b/crates/data-avalanche-config/src/resolved.rs
@@ -194,9 +194,9 @@ pub struct Azure {
     pub account_name: Option<String>,
 }
 
-/// `globals.console` (§6.8): the web console under `/ui/`, and the retention of the events and
-/// the chart history it reads (recorded whether it is on or off).
-#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
+/// `globals.console` (§6.8): the web console under `/ui/`, the retention of the events and the
+/// chart history it reads (recorded whether it is on or off), and its attention thresholds.
+#[derive(Debug, Clone, PartialEq, Serialize)]
 pub struct Console {
     pub enabled: bool,
     /// Encrypts and signs the session cookie (`basic`, `oauth2`).
@@ -209,6 +209,41 @@ pub struct Console {
     pub events: Retention,
     /// `None`: the built-in history only.
     pub prometheus: Option<Prometheus>,
+    pub attention: Attention,
+}
+
+/// `globals.console.attention` (§6.8): when the Overview lists a pipeline, a slot, a lease, a
+/// job or a removal as needing attention. Each pipeline's lag target is its own `lag_target`.
+#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
+pub struct Attention {
+    #[serde(serialize_with = "ser_duration")]
+    pub lag_rising_over: Duration,
+    /// Of the server's `max_slot_wal_keep_size`: over 0, at most 1.
+    pub wal_share: f64,
+    /// Bytes, for a server that sets no `max_slot_wal_keep_size`.
+    pub wal_without_limit: u64,
+    #[serde(serialize_with = "ser_duration")]
+    pub paused_for: Duration,
+    #[serde(serialize_with = "ser_duration")]
+    pub failed_jobs_within: Duration,
+    #[serde(serialize_with = "ser_duration")]
+    pub lease_losses_within: Duration,
+    #[serde(serialize_with = "ser_duration")]
+    pub unheld_for: Duration,
+    #[serde(serialize_with = "ser_duration")]
+    pub removal_pending_for: Duration,
+}
+
+impl Attention {
+    /// The WAL a PostgreSQL slot may hold before it needs attention: `wal_share` of the server's
+    /// `max_slot_wal_keep_size`, or `wal_without_limit` when the server sets none.
+    pub fn wal_threshold(&self, max_slot_wal_keep_size: Option<u64>) -> u64 {
+        match max_slot_wal_keep_size {
+            // Exact below 2^53 bytes (8 PiB); the product is at most the limit.
+            Some(limit) => (limit as f64 * self.wal_share) as u64,
+            None => self.wal_without_limit,
+        }
+    }
 }
 
 #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
@@ -251,6 +286,10 @@ pub struct Pipeline {
     pub sink: Sink,
     pub state: StateLocation,
     pub schema_evolution: SchemaEvolution,
+    /// The lag the pipeline should stay under (§9.8): the console marks it against it and the
+    /// node that runs it exports it.
+    #[serde(serialize_with = "ser_duration")]
+    pub lag_target: Duration,
 }
 
 #[derive(Debug, Clone, PartialEq, Serialize)]
diff --git a/crates/data-avalanche-config/src/build.rs b/crates/data-avalanche-config/src/build.rs
index f408a5b..fdc971f 100644
--- a/crates/data-avalanche-config/src/build.rs
+++ b/crates/data-avalanche-config/src/build.rs
@@ -326,6 +326,11 @@ fn console(c: &RawConsole, at: &At, ctx: &mut Ctx) -> Option<Console> {
         None => Some(None),
         Some(p) => prometheus(p, &at.key("prometheus"), ctx).map(Some),
     };
+    let attention = attention(
+        &c.attention.clone().unwrap_or_default(),
+        &at.key("attention"),
+        ctx,
+    );
     Some(Console {
         enabled: enabled?,
         session_key: session_key?,
@@ -335,6 +340,60 @@ fn console(c: &RawConsole, at: &At, ctx: &mut Ctx) -> Option<Console> {
         history: history?,
         events: events?,
         prometheus: prometheus?,
+        attention: attention?,
+    })
+}
+
+/// `globals.console.attention` (§6.8); the defaults are the thresholds 1.1.0 fixed.
+fn attention(a: &RawAttention, at: &At, ctx: &mut Ctx) -> Option<Attention> {
+    let mins = |m: u64| Duration::from_secs(m * 60);
+    let lag_rising_over = or(ctx, &a.lag_rising_over, at, "lag_rising_over", mins(5));
+    let wal_share = or(ctx, &a.wal_share, at, "wal_share", 0.5);
+    let wal_without_limit = or(
+        ctx,
+        &a.wal_without_limit,
+        at,
+        "wal_without_limit",
+        ByteSize(16 * ByteSize::GIB),
+    );
+    let paused_for = or(ctx, &a.paused_for, at, "paused_for", mins(60));
+    let failed_jobs_within = or(
+        ctx,
+        &a.failed_jobs_within,
+        at,
+        "failed_jobs_within",
+        mins(24 * 60),
+    );
+    let lease_losses_within = or(
+        ctx,
+        &a.lease_losses_within,
+        at,
+        "lease_losses_within",
+        mins(60),
+    );
+    let unheld_for = or(
+        ctx,
+        &a.unheld_for,
+        at,
+        "unheld_for",
+        Duration::from_secs(30),
+    );
+    let removal_pending_for = or(
+        ctx,
+        &a.removal_pending_for,
+        at,
+        "removal_pending_for",
+        mins(2),
+    );
+    Some(Attention {
+        lag_rising_over: lag_rising_over?,
+        wal_share: wal_share?,
+        wal_without_limit: wal_without_limit?.bytes(),
+        paused_for: paused_for?,
+        failed_jobs_within: failed_jobs_within?,
+        lease_losses_within: lease_losses_within?,
+        unheld_for: unheld_for?,
+        removal_pending_for: removal_pending_for?,
     })
 }
 
@@ -750,6 +809,13 @@ fn pipeline(
         "rescan_interval",
         Duration::from_secs(3600),
     );
+    let lag_target = or(
+        ctx,
+        &p.lag_target,
+        &at,
+        "lag_target",
+        Duration::from_secs(60),
+    );
     let id = id?;
     let state = match state_bucket? {
         None => StateLocation::CoLocated,
@@ -770,6 +836,7 @@ fn pipeline(
             enabled: enabled?,
             rescan_interval: rescan_interval?,
         },
+        lag_target: lag_target?,
     })
 }
 
diff --git a/crates/data-avalanche-config/src/rules/domain.rs b/crates/data-avalanche-config/src/rules/domain.rs
index 13f1e71..915ec5f 100644
--- a/crates/data-avalanche-config/src/rules/domain.rs
+++ b/crates/data-avalanche-config/src/rules/domain.rs
@@ -277,6 +277,15 @@ fn globals(g: &RawGlobals, ctx: &mut Ctx) {
 /// (`cross_field: false`, which skips V-107 — a partition's `n`/`width` against its `transform` —
 /// and V-112's backoff-order half — `base_backoff` against `max_backoff`).
 fn pipeline_fields(at: &At, p: &RawPipeline, ctx: &mut Ctx, cross_field: bool) {
+    // V-140
+    duration_within(
+        ctx,
+        "V-140",
+        &p.lag_target,
+        &at.key("lag_target"),
+        (1, DAY),
+        "lag_target",
+    );
     // V-118
     if let Some(t) = p.source.as_ref().and_then(|s| s.timeouts.as_ref()) {
         let snap_at = at.key("source").key("timeouts").key("snapshot");
@@ -706,6 +715,83 @@ fn has_path(text: &str) -> bool {
 
 /// §6.8: V-128…V-132, and V-126 on the Prometheus headers. URLs aren't echoed: they may come
 /// from a variable.
+const MINUTE: u64 = 60;
+const HOUR: u64 = 3600;
+const DAY: u64 = 24 * HOUR;
+
+/// `rule` when `leaf` is outside `low..=high` seconds; `what` names it in the message. A templated
+/// value is shown as written, not resolved.
+fn duration_within(
+    ctx: &mut Ctx,
+    rule: &str,
+    leaf: &Option<Leaf<Duration>>,
+    at: &At,
+    (low, high): (u64, u64),
+    what: &str,
+) {
+    if let Some((d, loc)) = val(ctx, leaf, at)
+        && !(Duration::from_secs(low)..=Duration::from_secs(high)).contains(&d)
+    {
+        let l = leaf.as_ref().expect("val returned Some");
+        let shown = if is_templated(l) {
+            format!("{:?} (resolved value hidden)", l.text())
+        } else {
+            crate::units::format_duration(d)
+        };
+        ctx.error(
+            rule,
+            at,
+            loc,
+            format!(
+                "{what} must be {} to {}, got {shown}",
+                crate::units::format_duration(Duration::from_secs(low)),
+                crate::units::format_duration(Duration::from_secs(high)),
+            ),
+        );
+    }
+}
+
+/// V-139: `globals.console.attention`'s bounds.
+fn attention(a: &RawAttention, at: &At, ctx: &mut Ctx) {
+    for (leaf, key, bounds) in [
+        (&a.lag_rising_over, "lag_rising_over", (MINUTE, HOUR)),
+        (&a.paused_for, "paused_for", (MINUTE, 7 * DAY)),
+        (
+            &a.failed_jobs_within,
+            "failed_jobs_within",
+            (HOUR, 30 * DAY),
+        ),
+        (&a.lease_losses_within, "lease_losses_within", (MINUTE, DAY)),
+        (&a.unheld_for, "unheld_for", (5, 10 * MINUTE)),
+        (&a.removal_pending_for, "removal_pending_for", (30, HOUR)),
+    ] {
+        duration_within(ctx, "V-139", leaf, &at.key(key), bounds, key);
+    }
+    let share_at = at.key("wal_share");
+    if let Some((v, loc)) = val(ctx, &a.wal_share, &share_at)
+        && !(v > 0.0 && v <= 1.0)
+    {
+        let l = a.wal_share.as_ref().expect("val returned Some");
+        ctx.error(
+            "V-139",
+            &share_at,
+            loc,
+            format!(
+                "wal_share must be over 0 and at most 1, got {}",
+                shown_value(l, &v)
+            ),
+        );
+    }
+    at_least(
+        ctx,
+        "V-139",
+        &a.wal_without_limit,
+        &at.key("wal_without_limit"),
+        ByteSize(64 * ByteSize::MIB),
+        "wal_without_limit",
+    );
+}
+
 fn console(c: &RawConsole, at: &At, ctx: &mut Ctx) {
     // V-128
     if let Some(l) = &c.session_key
@@ -738,26 +824,9 @@ fn console(c: &RawConsole, at: &At, ctx: &mut Ctx) {
         );
     }
     // V-132
-    let range =
-        |ctx: &mut Ctx, leaf: &Option<Leaf<Duration>>, at: &At, low: u64, high: u64, what: &str| {
-            if let Some((d, loc)) = val(ctx, leaf, at)
-                && !(Duration::from_secs(low)..=Duration::from_secs(high)).contains(&d)
-            {
-                ctx.error(
-                    "V-132",
-                    at,
-                    loc,
-                    format!(
-                        "{what} must be {} to {}, got {}",
-                        crate::units::format_duration(Duration::from_secs(low)),
-                        crate::units::format_duration(Duration::from_secs(high)),
-                        crate::units::format_duration(d)
-                    ),
-                );
-            }
-        };
-    const HOUR: u64 = 3600;
-    const DAY: u64 = 24 * HOUR;
+    let range = |ctx: &mut Ctx, leaf: &Option<Leaf<Duration>>, at: &At, low, high, what: &str| {
+        duration_within(ctx, "V-132", leaf, at, (low, high), what);
+    };
     range(
         ctx,
         &c.session_ttl,
@@ -786,6 +855,9 @@ fn console(c: &RawConsole, at: &At, ctx: &mut Ctx) {
             "events.retention",
         );
     }
+    if let Some(a) = &c.attention {
+        attention(a, &at.key("attention"), ctx);
+    }
     let Some(p) = &c.prometheus else {
         return;
     };
diff --git a/crates/data-avalanche-config/src/registry.rs b/crates/data-avalanche-config/src/registry.rs
index 7886982..6b2df4d 100644
--- a/crates/data-avalanche-config/src/registry.rs
+++ b/crates/data-avalanche-config/src/registry.rs
@@ -1156,6 +1156,22 @@ pub const RULES: &[RuleMeta] = &[
         r#"globals.api.advertise_url"#,
         r#"An absolute http/https URL with a host, without a path, query or fragment, at most 255 characters."#,
     ),
+    rule(
+        "V-139",
+        Error,
+        L::Config,
+        Config,
+        r#"globals.console.attention"#,
+        r#"lag_rising_over 1 min – 1 h; wal_share over 0, at most 1; wal_without_limit ≥ 64 MiB; paused_for 1 min – 7 days; failed_jobs_within 1 h – 30 days; lease_losses_within 1 min – 24 h; unheld_for 5 s – 10 min; removal_pending_for 30 s – 1 h."#,
+    ),
+    rule(
+        "V-140",
+        Error,
+        L::Pipeline,
+        Config,
+        r#"lag_target"#,
+        r#"1 s – 24 h."#,
+    ),
 ];
 
 /// The registry entry for `id` (`"V-007"`).
@@ -1169,7 +1185,7 @@ mod tests {
 
     #[test]
     fn has_every_spec_rule_once_in_order() {
-        assert_eq!(RULES.len(), 132);
+        assert_eq!(RULES.len(), 134);
         assert!(
             RULES.windows(2).all(|w| w[0].id < w[1].id),
             "sorted, no duplicates"
diff --git a/crates/data-avalanche-config/src/field_docs.rs b/crates/data-avalanche-config/src/field_docs.rs
index 2cfc556..bc86325 100644
--- a/crates/data-avalanche-config/src/field_docs.rs
+++ b/crates/data-avalanche-config/src/field_docs.rs
@@ -393,6 +393,46 @@ pub const FIELD_DOCS: &[FieldDoc] = &[
         Note("5s"),
         "How long one query may take.",
     ),
+    f(
+        "globals.console.attention.lag_rising_over",
+        Value("5m"),
+        "A pipeline over its `lag_target` needs attention when its lag is higher now than this long ago; 1 minute to 1 hour (V-139).",
+    ),
+    f(
+        "globals.console.attention.wal_share",
+        Value("0.5"),
+        "A PostgreSQL slot needs attention when the WAL it holds passes this share of the server's `max_slot_wal_keep_size`; over 0, at most 1 (V-139). Exported as `data_avalanche_wal_lag_threshold_bytes`.",
+    ),
+    f(
+        "globals.console.attention.wal_without_limit",
+        Value("16GiB"),
+        "The same, for a server that sets no `max_slot_wal_keep_size`; at least `64MiB` (V-139).",
+    ),
+    f(
+        "globals.console.attention.paused_for",
+        Value("1h"),
+        "A pipeline a person paused or stopped this long ago needs attention; 1 minute to 7 days (V-139).",
+    ),
+    f(
+        "globals.console.attention.failed_jobs_within",
+        Value("24h"),
+        "A snapshot job that failed this recently needs attention; 1 hour to 30 days (V-139).",
+    ),
+    f(
+        "globals.console.attention.lease_losses_within",
+        Value("1h"),
+        "A lease lost or taken over this recently needs attention; 1 minute to 24 hours (V-139).",
+    ),
+    f(
+        "globals.console.attention.unheld_for",
+        Value("30s"),
+        "A lease with no holder, or one that stopped renewing, for this long needs attention; 5 seconds to 10 minutes (V-139).",
+    ),
+    f(
+        "globals.console.attention.removal_pending_for",
+        Value("2m"),
+        "A removed pipeline whose teardown is still pending this long needs attention; 30 seconds to 1 hour (V-139).",
+    ),
     // ---- a pipeline (config §9) ----
     f(
         "pipelines.*.id",
@@ -884,6 +924,11 @@ pub const FIELD_DOCS: &[FieldDoc] = &[
         Value("60m"),
         "How often an idle table's schema is read again; `0` turns the rescan off.",
     ),
+    f(
+        "pipelines.*.lag_target",
+        Value("60s"),
+        "The replication lag the pipeline should stay under: the console marks the pipeline against it and the node that runs it exports it as `data_avalanche_lag_target_seconds`, for an alert to compare the lag with. `defaults.lag_target` sets it for every pipeline; 1 second to 24 hours (V-140).",
+    ),
 ];
 
 #[cfg(test)]
diff --git a/xtask/src/config.rs b/xtask/src/config.rs
index 4b7aa84..2e49758 100644
--- a/xtask/src/config.rs
+++ b/xtask/src/config.rs
@@ -67,6 +67,10 @@ const BLOCKS: &[(&str, &str)] = &[
         "Basic authentication to Prometheus.",
     ),
     ("globals.console.prometheus.tls", "TLS to Prometheus."),
+    (
+        "globals.console.attention",
+        "When the Overview lists something as needing attention. Each pipeline's lag target is its own `lag_target`.",
+    ),
     (
         "pipelines.*",
         "One pipeline: a source database, its tables, and the sink they replicate to. The map's key is the pipeline's name.",
````

Then regenerate the reference:

```bash
cargo xtask docs
```

Expected: `wrote docs/src/content/docs/reference/configuration.md` (the eight
`globals.console.attention.*` rows under their block, `pipelines.<name>.lag_target`) and
`validation-rules.md` (V-139, V-140).

- [ ] **Step 4: Run the tests and the gates**

```bash
cargo test -p data-avalanche-config
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Expected: the config crate passes, the spec's §14 example among them (`spec_example_resolves`
reads the patched spec); `every_config_rule_has_a_passing_and_a_failing_case` covers V-139 and
V-140; the registry holds 134 rules.

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche-config xtask/src/config.rs docs/src/content/docs/reference
git commit -m "feat(config): lag_target and globals.console.attention, V-139 and V-140 (DA-OPS-15)"
```

### Task 2: The thresholds in the metrics, and their reload

**Files:**
- Modify: `crates/data-avalanche-telemetry/src/lib.rs`;
  `crates/data-avalanche-cluster/src/controller.rs`, `reconciler.rs`, `coordinator.rs`,
  `test_support.rs`; `crates/data-avalanche/src/run.rs`;
  `crates/data-avalanche-api/src/test_support.rs`
- Test: `crates/data-avalanche-telemetry/tests/metrics.rs`, `tests/catalogue.rs`;
  `controller.rs` and `reconciler.rs` (their `mod tests`)

**Interfaces:**
- Consumes: Task 1's `Attention`, `Attention::wal_threshold`, `Pipeline.lag_target`,
  `Console.attention`.
- Produces:
  - `PipelineMetrics::lag_target(&self, target: Duration)` and
    `PipelineMetrics::wal_lag_threshold_bytes(&self, bytes: Option<u64>)` (`None` drops the
    series), exposed as `data_avalanche_lag_target_seconds` and
    `data_avalanche_wal_lag_threshold_bytes`;
  - `ControllerSettings.attention: Attention`, `Reload.attention: Attention`,
    `Update::Attention(Attention)`.

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/crates/data-avalanche-telemetry/tests/metrics.rs b/crates/data-avalanche-telemetry/tests/metrics.rs
index f5fb03f..45300a7 100644
--- a/crates/data-avalanche-telemetry/tests/metrics.rs
+++ b/crates/data-avalanche-telemetry/tests/metrics.rs
@@ -273,6 +273,31 @@ fn the_lag_gauges_are_seconds_and_a_binlog_lag_unknown_has_no_series() {
     assert!(!m.encode().contains("data_avalanche_binlog_lag_seconds{"));
 }
 
+/// The thresholds an alert compares the lag and the WAL with (DA-OPS-15): the lag target in
+/// seconds; the WAL threshold in bytes, gone while the slot's limit is unknown; both gone with the
+/// pipeline.
+#[test]
+fn the_thresholds_sit_beside_what_they_bound() {
+    let m = Metrics::new();
+    let p = m.pipeline(labels(), false);
+    p.lag_target(Duration::from_secs(90));
+    p.wal_lag_threshold_bytes(Some(8 << 30));
+    let text = m.encode();
+    for line in [
+        format!("data_avalanche_lag_target_seconds{{{L}}} 90.0"),
+        format!("data_avalanche_wal_lag_threshold_bytes{{{L}}} 8589934592"),
+    ] {
+        assert!(text.lines().any(|l| l == line), "{line}\n{text}");
+    }
+    p.wal_lag_threshold_bytes(None);
+    assert!(
+        !m.encode()
+            .contains("data_avalanche_wal_lag_threshold_bytes{")
+    );
+    p.forget();
+    assert!(!m.encode().contains("data_avalanche_lag_target_seconds{"));
+}
+
 /// A flush and a commit are observed when they happen: the histograms count each one, the
 /// commit's series carry the sink type, and a failed attempt counts once.
 #[test]
diff --git a/crates/data-avalanche-telemetry/tests/catalogue.rs b/crates/data-avalanche-telemetry/tests/catalogue.rs
index aaa1dc9..51bd642 100644
--- a/crates/data-avalanche-telemetry/tests/catalogue.rs
+++ b/crates/data-avalanche-telemetry/tests/catalogue.rs
@@ -65,6 +65,9 @@ const CATALOGUE: &[(&str, Option<&[&str]>)] = &[
     // Events (Admin_Console §6)
     ("data_avalanche_events_written_total", None),
     ("data_avalanche_events_dropped_total", None),
+    // Thresholds (1.1.1, DA-OPS-15)
+    ("data_avalanche_lag_target_seconds", Some(&[])),
+    ("data_avalanche_wal_lag_threshold_bytes", Some(&[])),
     // Gossip (D-M13b.8); `gossip_suspicions_total{direction}`, a node series with a label of
     // its own, is checked in `metrics.rs`.
     ("data_avalanche_gossip_probe_rtt_seconds_count", None),
@@ -118,6 +121,8 @@ fn everything(per_table: bool) -> Metrics {
     p.halted_tables(0);
     p.reconcile_log(0, 0);
     p.replication_lag(Duration::ZERO);
+    p.lag_target(Duration::from_secs(60));
+    p.wal_lag_threshold_bytes(Some(1));
     p.transaction_buffer_bytes(0);
     p.soft_dropped_columns(0);
     p.flushed(1, Duration::from_millis(1));
diff --git a/crates/data-avalanche-cluster/src/controller.rs b/crates/data-avalanche-cluster/src/controller.rs
index 6797da2..8019ea2 100644
--- a/crates/data-avalanche-cluster/src/controller.rs
+++ b/crates/data-avalanche-cluster/src/controller.rs
@@ -3300,6 +3300,60 @@ mod tests {
         );
     }
 
+    /// DA-OPS-15: the node that runs a pipeline exports its lag target and, for a PostgreSQL slot,
+    /// the WAL it may hold (`wal_share` of the server's `max_slot_wal_keep_size`), beside the lag
+    /// and the WAL they bound; a reloaded threshold or target is the next one exported.
+    #[tokio::test(start_paused = true)]
+    async fn the_thresholds_are_exported_and_follow_a_reload() {
+        let store = ScriptedStore::new();
+        let docs = pipeline_docs();
+        let f = TestFactory::new(&["a"]);
+        f.source.set_detail(Some(SourceDetail::Postgres(
+            data_avalanche_core::PgDetail {
+                head: f.source.wal_end(),
+                slot: None,
+                max_slot_wal_keep_size: Some(10 << 30),
+                publication: None,
+            },
+        )));
+        let mut n = node("n1", &store, &docs, &f);
+        until(&mut n.status, "running", is(Actual::Running)).await;
+        let target = |s: &str| format!("data_avalanche_lag_target_seconds{{{P}}} {s}");
+        let wal = |b: u64| format!("data_avalanche_wal_lag_threshold_bytes{{{P}}} {b}");
+        eventually("the defaults: 60 s, half of 10 GiB", || {
+            let text = n.metrics.encode();
+            line(&text, &target("60.0")) && line(&text, &wal(5 << 30))
+        })
+        .await;
+        let attention = crate::test_support::config(&["p"])
+            .globals
+            .console
+            .attention;
+        n.updates
+            .send(Update::Attention(Attention {
+                wal_share: 0.8,
+                ..attention
+            }))
+            .unwrap();
+        let mut slower = pipeline();
+        slower.lag_target = Duration::from_secs(90);
+        n.updates
+            .send(Update::Reconfigure(Box::new(slower)))
+            .unwrap();
+        eventually("the reloaded share and target", || {
+            let text = n.metrics.encode();
+            line(&text, &target("90.0")) && line(&text, &wal(8 << 30))
+        })
+        .await;
+        f.source.set_detail(None);
+        eventually("no slot read, no threshold", || {
+            !n.metrics
+                .encode()
+                .contains("data_avalanche_wal_lag_threshold_bytes{")
+        })
+        .await;
+    }
+
     /// A restart-only change discards the worker and runs a new one from the checkpoint, under
     /// the same lease.
     #[tokio::test(start_paused = true)]
diff --git a/crates/data-avalanche-cluster/src/reconciler.rs b/crates/data-avalanche-cluster/src/reconciler.rs
index bb16598..8ef3fee 100644
--- a/crates/data-avalanche-cluster/src/reconciler.rs
+++ b/crates/data-avalanche-cluster/src/reconciler.rs
@@ -1037,6 +1037,50 @@ mod tests {
         c
     }
 
+    /// DA-OPS-15: a reloaded `globals.console.attention` reaches every running controller: the
+    /// WAL threshold its pipeline exports follows the new share; an unchanged one sends nothing.
+    #[tokio::test(start_paused = true)]
+    async fn a_reloaded_attention_reaches_the_running_pipelines() {
+        let store = ScriptedStore::new();
+        let (fs, d) = factories(&store, &["p"]);
+        fs["p"]
+            .source
+            .set_detail(Some(data_avalanche_core::SourceDetail::Postgres(
+                data_avalanche_core::PgDetail {
+                    head: fs["p"].source.wal_end(),
+                    slot: None,
+                    max_slot_wal_keep_size: Some(1 << 30),
+                    publication: None,
+                },
+            )));
+        let (_, view) = watch::channel(alone("n1"));
+        let r = ClusterReconciler::start(pipelines(&["p"]), &d, view, reconciler_settings());
+        let mut st = r.statuses();
+        until(st.get_mut("p").unwrap(), "running", running).await;
+        let threshold = |b: u64| {
+            move |text: &str| {
+                text.lines().any(|l| {
+                    l.starts_with("data_avalanche_wal_lag_threshold_bytes{")
+                        && l.ends_with(&format!("}} {b}"))
+                })
+            }
+        };
+        eventually("half of 1 GiB", || threshold(1 << 29)(&d.metrics.encode())).await;
+        assert!(r.reloader().apply(Reload {
+            pipelines: vec![],
+            cluster: cluster(),
+            attention: Attention {
+                wal_share: 0.25,
+                ..attention()
+            },
+        }));
+        eventually("a quarter of 1 GiB", || {
+            threshold(1 << 28)(&d.metrics.encode())
+        })
+        .await;
+        r.shutdown().await;
+    }
+
     /// A reload adds a pipeline, which runs here (the ring places everything on a lone node),
     /// and removes one, which is drained, cleaned up and released, before a shutdown ends; the
     /// third runs on.
````

- [ ] **Step 2: Run them to see them fail**

```bash
cargo test -p data-avalanche-telemetry
cargo test -p data-avalanche-cluster --lib -- the_thresholds_are_exported a_reloaded_attention
```

Expected: they don't compile: `no method named lag_target found for … PipelineMetrics`,
`cannot find type Attention`, `struct Reload has no field named attention`.

- [ ] **Step 3: Implement the gauges and carry `attention` to the controllers**

````diff
diff --git a/crates/data-avalanche-telemetry/src/lib.rs b/crates/data-avalanche-telemetry/src/lib.rs
index cc0a0bb..1d897a5 100644
--- a/crates/data-avalanche-telemetry/src/lib.rs
+++ b/crates/data-avalanche-telemetry/src/lib.rs
@@ -254,6 +254,8 @@ struct Families {
     sink_merge_files_rewritten: Family<Labels, Counter>,
     sink_merge_rows_copied: Family<Labels, Counter>,
     replication_lag: Family<Labels, Seconds>,
+    lag_target: Family<Labels, Seconds>,
+    wal_lag_threshold: Family<Labels, Gauge>,
     rows_read: Family<Labels, Counter>,
     rows_written: Family<Labels, Counter>,
     flush_duration: HistogramFamily,
@@ -330,6 +332,8 @@ impl Metrics {
             sink_merge_files_rewritten: Family::default(),
             sink_merge_rows_copied: Family::default(),
             replication_lag: Family::default(),
+            lag_target: Family::default(),
+            wal_lag_threshold: Family::default(),
             rows_read: Family::default(),
             rows_written: Family::default(),
             flush_duration: Family::new_with_constructor(duration),
@@ -472,6 +476,16 @@ impl Metrics {
             "Age of the oldest change read and not yet in the sink; 0 when none waits",
             f.replication_lag.clone(),
         );
+        r.register(
+            "lag_target_seconds",
+            "The pipeline's lag_target: the lag it should stay under",
+            f.lag_target.clone(),
+        );
+        r.register(
+            "wal_lag_threshold_bytes",
+            "The WAL the pipeline's slot may hold before it needs attention (globals.console.attention)",
+            f.wal_lag_threshold.clone(),
+        );
         r.register(
             "rows_read",
             "Rows read from the source: the stream's changes by operation, and snapshot rows",
@@ -801,6 +815,29 @@ impl PipelineMetrics {
             .set(lag.as_secs_f64());
     }
 
+    /// The pipeline's `lag_target` (config §9.8).
+    pub fn lag_target(&self, target: Duration) {
+        self.families
+            .lag_target
+            .get_or_create(&self.base())
+            .set(target.as_secs_f64());
+    }
+
+    /// `None` drops the series: the source has no slot, or it hasn't been read yet.
+    pub fn wal_lag_threshold_bytes(&self, bytes: Option<u64>) {
+        match bytes {
+            Some(b) => {
+                self.families
+                    .wal_lag_threshold
+                    .get_or_create(&self.base())
+                    .set(gauge(b));
+            }
+            None => {
+                self.families.wal_lag_threshold.remove(&self.base());
+            }
+        }
+    }
+
     pub fn transaction_buffer_bytes(&self, bytes: u64) {
         self.families
             .transaction_buffer_bytes
@@ -967,6 +1004,7 @@ impl PipelineMetrics {
         f.sink_commit_duration.remove(&self.labels().sink());
         for family in [
             &f.wal_lag_bytes,
+            &f.wal_lag_threshold,
             &f.halted_tables,
             &f.reconcile_log_entries,
             &f.reconcile_log_keys,
@@ -976,7 +1014,7 @@ impl PipelineMetrics {
         ] {
             family.remove(&base);
         }
-        for family in [&f.replication_lag, &f.binlog_lag] {
+        for family in [&f.replication_lag, &f.binlog_lag, &f.lag_target] {
             family.remove(&base);
         }
         for family in [
diff --git a/crates/data-avalanche-cluster/src/controller.rs b/crates/data-avalanche-cluster/src/controller.rs
index 8019ea2..20479f7 100644
--- a/crates/data-avalanche-cluster/src/controller.rs
+++ b/crates/data-avalanche-cluster/src/controller.rs
@@ -13,9 +13,9 @@ use std::sync::atomic::AtomicBool;
 use std::time::{Duration, SystemTime, UNIX_EPOCH};
 
 use chrono::{DateTime, Utc};
-use data_avalanche_config::Pipeline;
+use data_avalanche_config::{Attention, Pipeline};
 use data_avalanche_core::{
-    SchemaChange, Sink, SourceConnector, SourceError, SourcePosition, TableRef,
+    SchemaChange, Sink, SourceConnector, SourceDetail, SourceError, SourcePosition, TableRef,
 };
 use data_avalanche_pipeline::{
     Backoff, Command, CommitGuard, Exit, Hooks, Observer, Phase, PipelineWorker, Recovery, Tuning,
@@ -74,6 +74,8 @@ pub enum Update {
     Remove,
     /// `globals.cluster.drain_timeout`, reloaded.
     DrainTimeout(Duration),
+    /// `globals.console.attention`, reloaded: the WAL threshold the pipeline exports.
+    Attention(Attention),
 }
 
 /// What the reconciler wants of a controller.
@@ -169,6 +171,8 @@ pub struct ControllerSettings {
     /// together don't reconnect together (Clustering §20.2).
     pub start_jitter: Duration,
     pub tuning: Tuning,
+    /// `globals.console.attention`: the WAL threshold each pipeline exports (DA-OPS-15).
+    pub attention: Attention,
 }
 
 /// The runs in a row that may find another server than the one before without a durable
@@ -869,6 +873,7 @@ impl PipelineController {
                 return true;
             }
             Update::DrainTimeout(d) => self.settings.drain_timeout = d,
+            Update::Attention(a) => self.settings.attention = a,
         }
         false
     }
@@ -1255,6 +1260,7 @@ impl PipelineController {
                     return Left::Removed;
                 }
                 Event::Update(Update::DrainTimeout(d)) => self.settings.drain_timeout = d,
+                Event::Update(Update::Attention(a)) => self.settings.attention = a,
             }
         }
     }
@@ -1750,6 +1756,15 @@ impl PipelineController {
         }
         let m = &self.metrics;
         m.wal_lag_bytes(st.retained_bytes);
+        m.lag_target(self.pipeline.lag_target);
+        m.wal_lag_threshold_bytes(match &st.source {
+            Some(SourceDetail::Postgres(pg)) => Some(
+                self.settings
+                    .attention
+                    .wal_threshold(pg.max_slot_wal_keep_size),
+            ),
+            _ => None,
+        });
         m.binlog_lag(st.source_behind);
         pending.carry(&mut w.lag_session, &st);
         m.replication_lag(lag(pending.since(), now_micros()));
diff --git a/crates/data-avalanche-cluster/src/reconciler.rs b/crates/data-avalanche-cluster/src/reconciler.rs
index 8ef3fee..baf685c 100644
--- a/crates/data-avalanche-cluster/src/reconciler.rs
+++ b/crates/data-avalanche-cluster/src/reconciler.rs
@@ -6,7 +6,7 @@ use std::collections::BTreeMap;
 use std::sync::Arc;
 use std::time::{Duration, SystemTime, UNIX_EPOCH};
 
-use data_avalanche_config::{Cluster, Pipeline, StateLocation};
+use data_avalanche_config::{Attention, Cluster, Pipeline, StateLocation};
 use data_avalanche_state::{Holder, PipelineDocs, RemovalDoc, StateError};
 use data_avalanche_storage::{Location, colocated_state, explicit_state, join};
 use data_avalanche_telemetry::Metrics;
@@ -89,6 +89,8 @@ pub enum PipelineReload {
 pub struct Reload {
     pub pipelines: Vec<PipelineReload>,
     pub cluster: Cluster,
+    /// `globals.console.attention`: each controller's WAL threshold.
+    pub attention: Attention,
 }
 
 /// Hands a reload to a running reconciler, from a task that outlives a borrow of it (the
@@ -387,6 +389,12 @@ impl Loop {
                     .send(Update::DrainTimeout(c.drain_timeout));
             }
         }
+        if self.deps.settings.attention != reload.attention {
+            self.deps.settings.attention = reload.attention;
+            for controlled in self.controllers.values() {
+                let _ = controlled.updates.send(Update::Attention(reload.attention));
+            }
+        }
         for change in reload.pipelines {
             match change {
                 PipelineReload::Add(pipeline, docs) => {
@@ -1029,6 +1037,11 @@ mod tests {
         r.shutdown().await;
     }
 
+    /// `globals.console.attention` of the test config: its defaults.
+    fn attention() -> Attention {
+        config(&["p"]).globals.console.attention
+    }
+
     /// `globals.cluster` of the test config, with the drain timeout the tests' controllers
     /// start with (5 s).
     fn cluster() -> Cluster {
@@ -1100,6 +1113,7 @@ mod tests {
                 PipelineReload::Remove("q".into()),
             ],
             cluster: cluster(),
+            attention: attention(),
         }));
         eventually("r in, q out", || {
             let st = r.statuses();
@@ -1142,6 +1156,7 @@ mod tests {
             r.reloader().apply(Reload {
                 pipelines: vec![change],
                 cluster: cluster(),
+                attention: attention(),
             });
         }
         tokio::time::sleep(Duration::from_secs(2)).await;
@@ -1281,6 +1296,7 @@ mod tests {
                 PipelineReload::Remove("x".into()),
             ],
             cluster: c,
+            attention: attention(),
         }));
     }
 
@@ -1344,12 +1360,14 @@ mod tests {
         assert!(r.reloader().apply(Reload {
             pipelines: vec![PipelineReload::Remove("x".into())],
             cluster: c.clone(),
+            attention: attention(),
         }));
         let (mut y, docs) = pipelines(&["y"]).remove(0);
         y.source.postgres.as_mut().unwrap().slot = "x_slot".into();
         assert!(r.reloader().apply(Reload {
             pipelines: vec![PipelineReload::Add(y, docs)],
             cluster: c,
+            attention: attention(),
         }));
         eventually("y in", || r.statuses().contains_key("y")).await;
         tokio::time::sleep(Duration::from_secs(30)).await;
@@ -1414,6 +1432,7 @@ mod tests {
         assert!(r.reloader().apply(Reload {
             pipelines: vec![PipelineReload::Add(p, docs)],
             cluster: cluster(),
+            attention: attention(),
         }));
         eventually("a new worker", || f.builds() >= 2).await;
         assert_eq!(f.source.teardowns(), 0, "nothing torn down");
@@ -1451,6 +1470,7 @@ mod tests {
                 PipelineReload::Restart(cfg.remove("q").unwrap(), q_docs),
             ],
             cluster: cluster(),
+            attention: attention(),
         });
         eventually("p reconfigured, q rebuilt", || {
             fp.source.reconfigures() == 1 && fq.builds() == 2
@@ -1481,6 +1501,7 @@ mod tests {
             r.reloader().apply(Reload {
                 pipelines: vec![],
                 cluster: c,
+                attention: attention(),
             });
             for (i, f) in (1..).zip(fs.values()) {
                 f.sink.hold_commits();
@@ -1523,6 +1544,7 @@ mod tests {
         r.reloader().apply(Reload {
             pipelines: vec![],
             cluster: c,
+            attention: attention(),
         });
         tokio::time::sleep(Duration::from_millis(100)).await;
         let two = Ring::new(["n1", "n2"], 128);
diff --git a/crates/data-avalanche-cluster/src/coordinator.rs b/crates/data-avalanche-cluster/src/coordinator.rs
index f408b4c..5a5464a 100644
--- a/crates/data-avalanche-cluster/src/coordinator.rs
+++ b/crates/data-avalanche-cluster/src/coordinator.rs
@@ -648,6 +648,7 @@ impl Inner {
         d.reloader.apply(Reload {
             pipelines,
             cluster: new.globals.cluster.clone(),
+            attention: new.globals.console.attention,
         });
         (d.globals)(&new.globals);
         d.advertiser.set_config_generation(n);
diff --git a/crates/data-avalanche-cluster/src/test_support.rs b/crates/data-avalanche-cluster/src/test_support.rs
index ad4d3c5..1881aea 100644
--- a/crates/data-avalanche-cluster/src/test_support.rs
+++ b/crates/data-avalanche-cluster/src/test_support.rs
@@ -459,6 +459,7 @@ pub(crate) fn settings() -> crate::ControllerSettings {
             tick: Duration::from_millis(10),
             augment_attempts: 3,
         },
+        attention: config(&["p"]).globals.console.attention,
     }
 }
 
diff --git a/crates/data-avalanche-api/src/test_support.rs b/crates/data-avalanche-api/src/test_support.rs
index c9155f8..5a34884 100644
--- a/crates/data-avalanche-api/src/test_support.rs
+++ b/crates/data-avalanche-api/src/test_support.rs
@@ -335,6 +335,7 @@ pub(crate) async fn lone_with(file: PathBuf, text: &str, env: Arc<dyn Env + Send
             restart: Backoff::default(),
             start_jitter: Duration::ZERO,
             tuning: Tuning::default(),
+            attention: config.globals.console.attention,
         },
         starts: Arc::new(Semaphore::new(1)),
         handoffs: Arc::new(Semaphore::new(1)),
diff --git a/crates/data-avalanche/src/run.rs b/crates/data-avalanche/src/run.rs
index e9af2c8..c28feb0 100644
--- a/crates/data-avalanche/src/run.rs
+++ b/crates/data-avalanche/src/run.rs
@@ -78,6 +78,7 @@ pub(crate) fn settings(config: &ResolvedConfig) -> ControllerSettings {
         restart: Backoff::default(),
         start_jitter: Duration::from_millis(500),
         tuning: Tuning::default(),
+        attention: config.globals.console.attention,
     }
 }
 
````

- [ ] **Step 4: Run the tests and the gates**

```bash
cargo test -p data-avalanche-telemetry
cargo test -p data-avalanche-cluster --lib
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
```

Expected: all pass; `the_thresholds_sit_beside_what_they_bound`, the catalogue with its
Thresholds rows, `the_thresholds_are_exported_and_follow_a_reload` and
`a_reloaded_attention_reaches_the_running_pipelines` among them.

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche-telemetry crates/data-avalanche-cluster crates/data-avalanche/src/run.rs crates/data-avalanche-api/src/test_support.rs
git commit -m "feat(cluster): the lag target and the WAL threshold exported beside what they bound, reloaded in place (DA-OPS-15)"
```

### Task 3: The thresholds in the API

**Files:**
- Modify: `crates/data-avalanche-api/src/cluster.rs`, `pipelines.rs`, `lib.rs`
- Test: `cluster.rs` and `pipelines.rs` (their `mod tests`)
- Regenerated: `crates/data-avalanche-api/openapi.json`, `docs/public/openapi.json`,
  `docs/src/content/docs/reference/api.md`

**Interfaces:**
- Consumes: Task 1's `Console.attention`, `Pipeline.lag_target`.
- Produces (read by Task 4): `GET /v1/cluster/status` → `settings.attention: {
  lag_rising_over_seconds, wal_share, wal_without_limit_bytes, paused_for_seconds,
  failed_jobs_within_seconds, lease_losses_within_seconds, unheld_for_seconds,
  removal_pending_for_seconds }`; `GET /v1/pipelines` (and `/v1/pipelines/{id}`) → each
  pipeline's `lag_target_seconds`.

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/crates/data-avalanche-api/src/cluster.rs b/crates/data-avalanche-api/src/cluster.rs
index 73d719e..160f9d2 100644
--- a/crates/data-avalanche-api/src/cluster.rs
+++ b/crates/data-avalanche-api/src/cluster.rs
@@ -285,8 +285,14 @@ mod tests {
                 "rebalance_stabilization_seconds": 15, "max_concurrent_handoffs": 2,
                 "drain_timeout_seconds": 45, "history_retention_seconds": 86_400,
                 "events_retention_seconds": 2_592_000,
+                "attention": {
+                    "lag_rising_over_seconds": 300.0, "wal_share": 0.5,
+                    "wal_without_limit_bytes": 17_179_869_184_u64, "paused_for_seconds": 3600.0,
+                    "failed_jobs_within_seconds": 86_400.0, "lease_losses_within_seconds": 3600.0,
+                    "unheld_for_seconds": 30.0, "removal_pending_for_seconds": 120.0,
+                },
             }),
-            "the cluster's settings the console states"
+            "the cluster's settings the console states, its attention thresholds among them"
         );
         let holder = Holder {
             node_id: "node-b".into(),
diff --git a/crates/data-avalanche-api/src/pipelines.rs b/crates/data-avalanche-api/src/pipelines.rs
index 25867a5..2b9ed68 100644
--- a/crates/data-avalanche-api/src/pipelines.rs
+++ b/crates/data-avalanche-api/src/pipelines.rs
@@ -674,7 +674,7 @@ mod tests {
             v,
             json!({ "pipelines": [{
                 "id": "orders", "name": "orders", "desired_state": "running",
-                "actual_state": "paused", "holder": "node-b", "holder_stale": true,
+                "actual_state": "paused", "lag_target_seconds": 60.0, "holder": "node-b", "holder_stale": true,
                 "source": { "type": "postgres", "host": "db.example.com", "port": 5432, "db": "shop" },
                 "sink": { "type": "delta", "bucket": "lake", "prefix": "shop" },
             }] })
````

- [ ] **Step 2: Run them to see them fail**

```bash
cargo test -p data-avalanche-api --lib -- the_cluster_status_names_the_members_and_the_holders the_list_has_every_pipeline_s_summary
```

Expected: both fail on their `assert_eq!`: the settings have no `attention`, the summary no
`lag_target_seconds`.

- [ ] **Step 3: Implement**

````diff
diff --git a/crates/data-avalanche-api/src/cluster.rs b/crates/data-avalanche-api/src/cluster.rs
index 160f9d2..f43a66e 100644
--- a/crates/data-avalanche-api/src/cluster.rs
+++ b/crates/data-avalanche-api/src/cluster.rs
@@ -136,6 +136,7 @@ pub(crate) async fn status(State(api): State<Api>) -> Response {
         "drain_timeout_seconds": secs(c.drain_timeout),
         "history_retention_seconds": secs(config.globals.console.history.retention),
         "events_retention_seconds": secs(config.globals.console.events.retention),
+        "attention": attention(&config.globals.console.attention),
     });
     body(
         StatusCode::OK,
@@ -223,6 +224,21 @@ pub(crate) async fn shutdown(
     }
 }
 
+/// `globals.console.attention` as the console reads it (DA-OPS-15): durations in seconds (a
+/// fraction where one is set), the WAL without a server limit in bytes.
+fn attention(a: &data_avalanche_config::Attention) -> Value {
+    json!({
+        "lag_rising_over_seconds": a.lag_rising_over.as_secs_f64(),
+        "wal_share": a.wal_share,
+        "wal_without_limit_bytes": a.wal_without_limit,
+        "paused_for_seconds": a.paused_for.as_secs_f64(),
+        "failed_jobs_within_seconds": a.failed_jobs_within.as_secs_f64(),
+        "lease_losses_within_seconds": a.lease_losses_within.as_secs_f64(),
+        "unheld_for_seconds": a.unheld_for.as_secs_f64(),
+        "removal_pending_for_seconds": a.removal_pending_for.as_secs_f64(),
+    })
+}
+
 #[cfg(test)]
 mod tests {
     use std::time::Duration;
diff --git a/crates/data-avalanche-api/src/pipelines.rs b/crates/data-avalanche-api/src/pipelines.rs
index 2b9ed68..248e523 100644
--- a/crates/data-avalanche-api/src/pipelines.rs
+++ b/crates/data-avalanche-api/src/pipelines.rs
@@ -139,6 +139,7 @@ fn summary(p: &Pipeline, r: &Read, members: &Members) -> Value {
         "name": p.name,
         "desired_state": desired_name(r.desired),
         "actual_state": actual,
+        "lag_target_seconds": p.lag_target.as_secs_f64(),
         "holder": held.map(|l| l.holder_node_id.clone()),
         "holder_stale": held.map(|l| liveness(members, l) == Liveness::Stale),
         "source": {
diff --git a/crates/data-avalanche-api/src/lib.rs b/crates/data-avalanche-api/src/lib.rs
index 009d744..fe67480 100644
--- a/crates/data-avalanche-api/src/lib.rs
+++ b/crates/data-avalanche-api/src/lib.rs
@@ -372,7 +372,7 @@ fn v1() -> Vec<(Route, MethodRouter<Api>)> {
                 "The members this node sees, and each pipeline's lease holder",
                 &[(
                     200,
-                    "the members and the holders, and the cluster's settings a console states (`settings`: its tokens, lock, lease and hand-off settings and the history's and the events' retention); a member's `file_hash` is its file's keyed fingerprint (first 16 hex), comparable across nodes of one cluster only",
+                    "the members and the holders, and the cluster's settings a console states (`settings`: its tokens, lock, lease and hand-off settings, the history's and the events' retention, and the console's attention thresholds); a member's `file_hash` is its file's keyed fingerprint (first 16 hex), comparable across nodes of one cluster only",
                 )],
             ),
             get(cluster::status),
@@ -392,7 +392,7 @@ fn v1() -> Vec<(Route, MethodRouter<Api>)> {
                 "GET",
                 "/v1/pipelines",
                 Viewer,
-                "Every pipeline: its desired and actual states, its holder, and its source and sink",
+                "Every pipeline: its desired and actual states, its lag target, its holder, and its source and sink",
                 &[(200, "the pipelines")],
             ),
             get(pipelines::list),
````

Then regenerate what the routes' summaries feed:

```bash
DATA_AVALANCHE_BLESS=1 cargo test -p data-avalanche-api --lib openapi
cargo xtask docs
```

Expected: `crates/data-avalanche-api/openapi.json`, `docs/public/openapi.json` and
`docs/src/content/docs/reference/api.md` change in the two summaries only.

- [ ] **Step 4: Run the tests and the gates**

```bash
cargo test -p data-avalanche-api --lib
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Expected: all pass (`the_document_is_the_one_checked_in` with the blessed document).

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche-api docs/public/openapi.json docs/src/content/docs/reference/api.md
git commit -m "feat(api): the cluster's attention thresholds and each pipeline's lag target (DA-OPS-15)"
```

### Task 4: The console reads its thresholds

**Files:**
- Modify: `ui/src/lib/format.ts`, `ui/src/model/types.ts`, `ui/src/overview/attention.ts`,
  `ui/src/overview/derive.ts`, `ui/src/overview/Overview.svelte`, `ui/src/cluster/derive.ts`,
  `ui/src/cluster/Cluster.svelte`, `ui/src/model/model.svelte.ts`, `ui/src/pipelines/detail.ts`,
  `ui/src/pipelines/Pipeline.svelte`, `ui/src/pipelines/List.svelte`, `ui/src/nodes/Node.svelte`,
  `ui/src/snapshots/Job.svelte`
- Test: `ui/src/model/fixtures.ts` (the status's `attention`), `ui/src/lib/format.test.ts`,
  `ui/src/overview/attention.test.ts`, `ui/src/model/model.test.ts`,
  `ui/src/pipelines/List.test.ts`

**Interfaces:**
- Consumes: Task 3's `settings.attention` and `lag_target_seconds`.
- Produces (`overview/attention.ts`): `interface Thresholds { risingOverS, walShare,
  walUnlimitedBytes, pausedForS, failedWithinS, leaseLossWithinS, unheldForS, removalPendingS }`,
  `DEFAULT_THRESHOLDS`, `DEFAULT_LAG_TARGET_S`, `thresholds(f: Facts): Thresholds`,
  `lagTarget(f: Facts, id: string): number`, `lagTargets(f: Facts): string`,
  `walPast(held, limit, t: Thresholds)`; `lib/format.ts`'s `span(seconds: number): string`;
  `overview/derive.ts`'s `Row.target`.

- [ ] **Step 1: Write the failing tests**

````diff
diff --git a/ui/src/model/fixtures.ts b/ui/src/model/fixtures.ts
index 631d72a..77189df 100644
--- a/ui/src/model/fixtures.ts
+++ b/ui/src/model/fixtures.ts
@@ -187,6 +187,16 @@ export function facts(): Facts {
         drain_timeout_seconds: 60,
         history_retention_seconds: 86_400,
         events_retention_seconds: 2_592_000,
+        attention: {
+          lag_rising_over_seconds: 300,
+          wal_share: 0.5,
+          wal_without_limit_bytes: 16 * 1024 ** 3,
+          paused_for_seconds: 3600,
+          failed_jobs_within_seconds: 86_400,
+          lease_losses_within_seconds: 3600,
+          unheld_for_seconds: 30,
+          removal_pending_for_seconds: 120,
+        },
       },
     },
     config: {
diff --git a/ui/src/lib/format.test.ts b/ui/src/lib/format.test.ts
index 58d203d..4054a8a 100644
--- a/ui/src/lib/format.test.ts
+++ b/ui/src/lib/format.test.ts
@@ -1,7 +1,22 @@
 import { describe, expect, it } from 'vitest';
-import { ago, bytes, clock, duration, stamp } from './format';
+import { ago, bytes, clock, duration, span, stamp } from './format';
 
 describe('the console writes', () => {
+  it("a threshold's span in one unit", () => {
+    expect([30, 60, 90, 120, 300, 3600, 5400, 86_400, 172_800, 604_800].map(span)).toEqual([
+      '30 s',
+      '60 s',
+      '90 s',
+      '2 min',
+      '5 min',
+      '1 h',
+      '1.5 h',
+      '24 h',
+      '48 h',
+      '7 d',
+    ]);
+  });
+
   it('a duration in its two largest units', () => {
     expect(duration(0)).toBe('0 s');
     expect(duration(21.4)).toBe('21 s');
diff --git a/ui/src/overview/attention.test.ts b/ui/src/overview/attention.test.ts
index 674c98e..be06b76 100644
--- a/ui/src/overview/attention.test.ts
+++ b/ui/src/overview/attention.test.ts
@@ -1,5 +1,5 @@
 import { describe, expect, it } from 'vitest';
-import { attention, LAG_TARGET_S, REMOVAL_PENDING_S, shortJob } from './attention';
+import { attention, DEFAULT_THRESHOLDS, lagTarget, lagTargets, shortJob, thresholds } from './attention';
 import { event, facts, figures, iso, NOW } from '../model/fixtures';
 
 const MIN = 60_000;
@@ -10,7 +10,7 @@ describe('needs attention', () => {
   it("lists mockup 01's cluster red, then orange, then yellow, the newest first", () => {
     expect(lines()).toEqual([
       "red orders-pg › public.refunds halted: amount changed int → text, which can't be applied in place",
-      `orange billing-mysql lag 4m 12s: and rising (target ${LAG_TARGET_S} s)`,
+      'orange billing-mysql lag 4m 12s: and rising (target 60 s)',
       'orange Snapshot f9a8b7c6 of billing-mysql failed: the source connection was lost',
       'orange Slot da_inventory holds 3.2 GB of WAL: 80% of max_slot_wal_keep_size · pipeline inventory',
       'yellow inventory paused: by Oleksii',
@@ -38,7 +38,7 @@ describe('needs attention', () => {
       "red n3 is down: the other nodes' probes get no answer",
       "orange n2 doesn't answer the console: its pipelines show as last known",
       'orange customers failed over: customers taken over from n1 by n3',
-      `orange billing-mysql lag 4m 12s: and rising (target ${LAG_TARGET_S} s)`,
+      'orange billing-mysql lag 4m 12s: and rising (target 60 s)',
       'orange Snapshot f9a8b7c6 of billing-mysql failed: the source connection was lost',
       'orange Slot da_inventory holds 3.2 GB of WAL: 80% of max_slot_wal_keep_size · pipeline inventory',
       "orange orders-pg can't commit: a commit failed: 503 from the store",
@@ -105,7 +105,7 @@ describe('needs attention', () => {
     expect(orange).toEqual([
       expect.objectContaining({
         what: 'customers failed over',
-        why: 'customers taken over from n1 by n3 · 2 in the last hour',
+        why: 'customers taken over from n1 by n3 · 2 within 1 h',
         since: NOW - 5 * MIN,
         href: '/ui/pipelines/customers',
       }),
@@ -153,10 +153,54 @@ describe('needs attention', () => {
     f.actions = {};
     expect(attention(f, NOW)).toEqual([]);
   });
+  it("keeps to the cluster's thresholds and each pipeline's own lag target (DA-OPS-15)", () => {
+    const f = facts();
+    f.cluster!.settings!.attention = {
+      ...f.cluster!.settings!.attention!,
+      wal_share: 0.9,
+      lease_losses_within_seconds: 7200,
+      removal_pending_for_seconds: 600,
+      paused_for_seconds: 86_400,
+    };
+    f.pipelines.find((p) => p.id === 'billing-mysql')!.lag_target_seconds = 300;
+    f.removals = [{ id: 'payments', generation: 41, removed_at: iso(NOW - 5 * MIN) }];
+    f.leaseLosses.unshift(event({ kind: 'lease.lost', at: iso(NOW - 90 * MIN), pipeline: 'customers', text: 'customers lost its lease' }));
+    expect(lines(f)).toEqual([
+      "red orders-pg › public.refunds halted: amount changed int → text, which can't be applied in place",
+      'orange customers lost its lease: customers lost its lease',
+      'orange Snapshot f9a8b7c6 of billing-mysql failed: the source connection was lost',
+      'yellow Restart-only change waiting on n2: globals.api.address',
+      'yellow n3 runs config generation 41: the cluster is on 42',
+    ]);
+    expect(lagTarget(f, 'billing-mysql')).toBe(300);
+    expect(lagTarget(f, 'orders-pg')).toBe(60);
+    expect(lagTargets(f)).toBe('60 s to 5 min');
+  });
+
+  it('keeps to the defaults until the cluster says, or when a node before 1.1.1 says nothing', () => {
+    const f = facts();
+    expect(thresholds(f)).toEqual(DEFAULT_THRESHOLDS);
+    delete f.cluster!.settings!.attention;
+    expect(thresholds(f)).toEqual(DEFAULT_THRESHOLDS);
+    f.cluster = null;
+    expect(thresholds(f)).toEqual(DEFAULT_THRESHOLDS);
+    expect(lagTargets(f)).toBe('60 s');
+    expect(DEFAULT_THRESHOLDS).toEqual({
+      risingOverS: 300,
+      walShare: 0.5,
+      walUnlimitedBytes: 16 * 1024 ** 3,
+      pausedForS: 3600,
+      failedWithinS: 86_400,
+      leaseLossWithinS: 3600,
+      unheldForS: 30,
+      removalPendingS: 120,
+    });
+  });
+
   it('says when a removal has waited past its threshold for its teardown, and links the cluster', () => {
     const f = facts();
     f.removals = [
-      { id: 'payments', generation: 41, removed_at: iso(NOW - REMOVAL_PENDING_S * 1000 - 1_000) },
+      { id: 'payments', generation: 41, removed_at: iso(NOW - DEFAULT_THRESHOLDS.removalPendingS * 1000 - 1_000) },
       { id: 'audit', generation: 42, removed_at: iso(NOW - 30_000) },
     ];
     const pending = attention(f, NOW).filter((a) => a.what.startsWith('Removal'));
@@ -165,12 +209,12 @@ describe('needs attention', () => {
         severity: 'yellow',
         what: 'Removal of payments pending',
         why: 'its teardown hasn\'t finished since generation 41 removed it',
-        since: NOW - REMOVAL_PENDING_S * 1000 - 1_000,
+        since: NOW - DEFAULT_THRESHOLDS.removalPendingS * 1000 - 1_000,
         href: '/ui/cluster',
         link: 'Cluster',
       },
     ]);
-    expect(REMOVAL_PENDING_S).toBe(120);
+    expect(DEFAULT_THRESHOLDS.removalPendingS).toBe(120);
   });
 
   it("names a job by its uuid's last 8 characters: jobs asked in the same minute differ there", () => {
diff --git a/ui/src/model/model.test.ts b/ui/src/model/model.test.ts
index cc739f7..c47c943 100644
--- a/ui/src/model/model.test.ts
+++ b/ui/src/model/model.test.ts
@@ -259,7 +259,15 @@ describe("the console's model", () => {
     expect(client.asked).toEqual([]);
     await vi.advanceTimersByTimeAsync(REREAD_AFTER_MS);
     // A person's pause, stop or resume changes the pipeline's desired state: its row reads again.
-    expect(client.asked.sort()).toEqual(['/v1/cluster/removals', '/v1/config/nodes', '/v1/pipelines', '/v1/snapshots']);
+    // A published generation may change the thresholds, the lag targets and the lease window.
+    expect(client.asked.sort()).toEqual([
+      '/v1/cluster/removals',
+      '/v1/cluster/status',
+      '/v1/config/nodes',
+      expect.stringMatching(/^\/v1\/events\?kind=lease\./),
+      '/v1/pipelines',
+      '/v1/snapshots',
+    ]);
   });
   it("keeps each member's own figures, the newest a node sent, and drops a node no longer a member", async () => {
     const o = new Model(api(READS));
diff --git a/ui/src/pipelines/List.test.ts b/ui/src/pipelines/List.test.ts
index bf5a9e1..2ab29b5 100644
--- a/ui/src/pipelines/List.test.ts
+++ b/ui/src/pipelines/List.test.ts
@@ -32,13 +32,23 @@ function api(fail: Record<string, HttpError> = {}): Client & { sent: unknown[][]
 const session = (role: Role): Session => ({ name: 'Oleksii', role, auth: 'basic', expires: null, signed_in: null, csrf: 't' });
 
 function render(
-  over: { role?: Role; path?: string; client?: Client; offline?: boolean; read?: Partial<Model['read']>; stale?: boolean; last?: number | null } = {},
+  over: {
+    role?: Role;
+    path?: string;
+    client?: Client;
+    offline?: boolean;
+    read?: Partial<Model['read']>;
+    stale?: boolean;
+    last?: number | null;
+    prepare?: (m: Model) => void;
+  } = {},
 ) {
   history.replaceState(null, '', over.path ?? '/ui/pipelines');
   const router = new Router();
   const client = over.client ?? api();
   const model = new Model(client);
   model.facts = facts();
+  over.prepare?.(model);
   Object.assign(model.read, over.read ?? {});
   const target = document.createElement('div');
   document.body.replaceChildren(target);
@@ -88,6 +98,14 @@ describe('the pipeline list', () => {
     expect(t.querySelector('.chips [aria-current="true"]')?.textContent).toContain('All 4');
   });
 
+  it("states each pipeline's lag against its own target (lag_target, DA-OPS-15)", () => {
+    const { t } = render({
+      prepare: (m) => (m.facts.pipelines.find((p) => p.id === 'orders-pg')!.lag_target_seconds = 15),
+    });
+    const row = [...t.querySelectorAll('tbody tr')].find((r) => r.querySelector('a.open')?.textContent === 'orders-pg')!;
+    expect(row.textContent).toContain('21 s / 15 s');
+  });
+
   it('shows the view its address names, and changes the address in place', () => {
     const { t, router } = render({ path: '/ui/pipelines?show=attention&sort=pipeline' });
     expect(ids(t)).toEqual(['billing-mysql', 'inventory', 'orders-pg']);
````

- [ ] **Step 2: Run them to see them fail**

```bash
cd ui && npm run check; npm test
```

Expected: svelte-check names `DEFAULT_THRESHOLDS`, `lagTarget`, `lagTargets`, `thresholds` (not
exported by `./attention`), `span` (not by `./format`) and `attention` (not in
`ClusterSettings`); the model's reread test fails (no `/v1/cluster/status` after a
`config.published`).

- [ ] **Step 3: Implement**

````diff
diff --git a/ui/src/lib/format.ts b/ui/src/lib/format.ts
index dc6e910..32f0e6e 100644
--- a/ui/src/lib/format.ts
+++ b/ui/src/lib/format.ts
@@ -9,6 +9,15 @@ export function duration(seconds: number): string {
   return `${Math.floor(s / 86_400)}d ${Math.floor((s % 86_400) / 3600)}h`;
 }
 
+/** A threshold's span: `30 s`, `90 s`, `5 min`, `1 h`, `24 h`, `7 d`. */
+export function span(seconds: number): string {
+  const n = (v: number) => (Number.isInteger(v) ? String(v) : v.toFixed(1));
+  if (seconds < 120) return `${n(seconds)} s`;
+  if (seconds < 3600) return `${n(seconds / 60)} min`;
+  if (seconds <= 48 * 3600) return `${n(seconds / 3600)} h`;
+  return `${n(seconds / 86_400)} d`;
+}
+
 /** How long before `now` (both in ms) `then` was: `8 s ago`, `3 min ago`, `2 h ago`. */
 export function ago(then: number, now: number): string {
   const s = Math.max(0, Math.floor((now - then) / 1000));
diff --git a/ui/src/model/types.ts b/ui/src/model/types.ts
index bd222a2..be98350 100644
--- a/ui/src/model/types.ts
+++ b/ui/src/model/types.ts
@@ -25,6 +25,8 @@ export interface PipelineItem {
   name: string;
   desired_state: Desired;
   actual_state: Actual | null;
+  /** Its `lag_target`; absent from a node before 1.1.1. */
+  lag_target_seconds?: number;
   holder: string | null;
   holder_stale: boolean;
   source: SourceAt;
@@ -55,6 +57,20 @@ export interface ClusterSettings {
   drain_timeout_seconds: number;
   history_retention_seconds: number;
   events_retention_seconds: number;
+  /** `globals.console.attention`; absent from a node before 1.1.1. */
+  attention?: AttentionSettings;
+}
+
+/** `globals.console.attention` as `GET /v1/cluster/status` sends it (DA-OPS-15). */
+export interface AttentionSettings {
+  lag_rising_over_seconds: number;
+  wal_share: number;
+  wal_without_limit_bytes: number;
+  paused_for_seconds: number;
+  failed_jobs_within_seconds: number;
+  lease_losses_within_seconds: number;
+  unheld_for_seconds: number;
+  removal_pending_for_seconds: number;
 }
 
 /** `GET /v1/cluster/status`. */
diff --git a/ui/src/overview/attention.ts b/ui/src/overview/attention.ts
index d28e9bf..428dc91 100644
--- a/ui/src/overview/attention.ts
+++ b/ui/src/overview/attention.ts
@@ -1,29 +1,67 @@
 // Needs attention (Admin_Console §4.1): what is wrong now, red → orange → yellow, each linking
-// to where it's fixed. The thresholds are config-free defaults, stated on the page (Oleksii,
-// 2026-11-25: a later release makes them configurable).
+// to where it's fixed. The thresholds are the cluster's (`globals.console.attention`, sent in
+// `GET /v1/cluster/status`'s settings) and each pipeline's `lag_target` (`GET /v1/pipelines`),
+// stated on the page; until they are read, or from a node before 1.1.1, the defaults (DA-OPS-15).
 
-import { bytes, duration } from '../lib/format';
+import { bytes, duration, span } from '../lib/format';
 import { at, lagOf, tablesOf, type Facts } from '../model/facts';
 import type { EventItem } from '../model/types';
 
-/** The lag a pipeline is expected to stay under. */
-export const LAG_TARGET_S = 60;
-/** "Rising": higher now than this long ago. */
-export const RISING_OVER_S = 300;
-/** A slot holding more than this share of `max_slot_wal_keep_size`… */
-export const WAL_SHARE = 0.5;
-/** …or more than this, when the server sets no limit. */
-export const WAL_UNLIMITED_BYTES = 16 * 1024 ** 3;
-/** A pipeline paused or stopped by a person for longer than this. */
-export const PAUSED_FOR_S = 3600;
-/** A snapshot job that failed within this. */
-export const FAILED_WITHIN_S = 86_400;
-/** A lease lost or taken over within this. */
-export const LEASE_LOSS_WITHIN_S = 3600;
-/** A lease with no holder for longer than this: a rebalance hands leases over within it. */
-export const UNHELD_FOR_S = 30;
-/** A removal is torn down at once by its owner, else within the ring's next sweeps (every 30 s). */
-export const REMOVAL_PENDING_S = 120;
+/** The cluster's attention thresholds, in seconds and bytes. */
+export interface Thresholds {
+  /** "Rising": higher now than this long ago. */
+  risingOverS: number;
+  /** A slot holding more than this share of `max_slot_wal_keep_size`… */
+  walShare: number;
+  /** …or more than this, when the server sets no limit. */
+  walUnlimitedBytes: number;
+  /** A pipeline paused or stopped by a person for longer than this. */
+  pausedForS: number;
+  /** A snapshot job that failed within this. */
+  failedWithinS: number;
+  /** A lease lost or taken over within this. */
+  leaseLossWithinS: number;
+  /** A lease with no holder for longer than this: a rebalance hands leases over within it. */
+  unheldForS: number;
+  /** A removal is torn down at once by its owner, else within the ring's next sweeps (every 30 s). */
+  removalPendingS: number;
+}
+
+/** `lag_target`'s default: a pipeline's target until its own is read. */
+export const DEFAULT_LAG_TARGET_S = 60;
+
+/** `globals.console.attention`'s defaults (config §6.8). */
+export const DEFAULT_THRESHOLDS: Thresholds = {
+  risingOverS: 300,
+  walShare: 0.5,
+  walUnlimitedBytes: 16 * 1024 ** 3,
+  pausedForS: 3600,
+  failedWithinS: 86_400,
+  leaseLossWithinS: 3600,
+  unheldForS: 30,
+  removalPendingS: 120,
+};
+
+/** The cluster's thresholds, as its status last said; the defaults until then. */
+export function thresholds(f: Facts): Thresholds {
+  const a = f.cluster?.settings?.attention;
+  if (a === undefined) return DEFAULT_THRESHOLDS;
+  return {
+    risingOverS: a.lag_rising_over_seconds,
+    walShare: a.wal_share,
+    walUnlimitedBytes: a.wal_without_limit_bytes,
+    pausedForS: a.paused_for_seconds,
+    failedWithinS: a.failed_jobs_within_seconds,
+    leaseLossWithinS: a.lease_losses_within_seconds,
+    unheldForS: a.unheld_for_seconds,
+    removalPendingS: a.removal_pending_for_seconds,
+  };
+}
+
+/** A pipeline's lag target in seconds: its own `lag_target`, else the default. */
+export function lagTarget(f: Facts, id: string): number {
+  return f.pipelines.find((p) => p.id === id)?.lag_target_seconds ?? DEFAULT_LAG_TARGET_S;
+}
 
 export type Severity = 'red' | 'orange' | 'yellow';
 
@@ -52,13 +90,21 @@ export function shortJob(id: string): string {
   return id.slice(id.lastIndexOf('~') + 1).slice(-8);
 }
 
+/** The pipelines' lag targets as the page states them: `60 s`, or `15 s to 2 min` when they differ. */
+export function lagTargets(f: Facts): string {
+  const all = [...new Set(f.pipelines.map((p) => lagTarget(f, p.id)))].sort((a, b) => a - b);
+  if (all.length === 0) return span(DEFAULT_LAG_TARGET_S);
+  return all.length === 1 ? span(all[0]) : `${span(all[0])} to ${span(all[all.length - 1])}`;
+}
+
 /** Whether a slot's WAL held is past its threshold. */
-export function walPast(held: number, limit: number | null | undefined): boolean {
-  return limit === null || limit === undefined ? held > WAL_UNLIMITED_BYTES : held > WAL_SHARE * limit;
+export function walPast(held: number, limit: number | null | undefined, t: Thresholds): boolean {
+  return limit === null || limit === undefined ? held > t.walUnlimitedBytes : held > t.walShare * limit;
 }
 
 /** Everything that needs attention at `now` (ms), the worst first, then the newest. */
 export function attention(f: Facts, now: number): Attention[] {
+  const t = thresholds(f);
   const out: Attention[] = [];
   const add = (a: Attention) => out.push(a);
 
@@ -89,7 +135,7 @@ export function attention(f: Facts, now: number): Attention[] {
   }
   for (const l of f.cluster?.pipelines ?? []) {
     const since = f.unheld[l.id];
-    if ((l.holder === null || l.holder_stale) && since !== undefined && now - since >= UNHELD_FOR_S * 1000) {
+    if ((l.holder === null || l.holder_stale) && since !== undefined && now - since >= t.unheldForS * 1000) {
       add({
         severity: 'red',
         what: `${l.id} has no node running it`,
@@ -117,16 +163,17 @@ export function attention(f: Facts, now: number): Attention[] {
   // snapshot job; sink commits failing; a node the console can't reach.
   for (const p of f.pipelines) {
     const lag = lagOf(f, p.id);
+    const target = lagTarget(f, p.id);
     const points = f.lag[p.id] ?? [];
-    if (lag === null || lag <= LAG_TARGET_S || points.length === 0) continue;
-    const before = points.find(([t]) => t >= now / 1000 - RISING_OVER_S);
+    if (lag === null || lag <= target || points.length === 0) continue;
+    const before = points.find(([when]) => when >= now / 1000 - t.risingOverS);
     if (before === undefined || lag <= before[1]) continue;
     let since = points[points.length - 1][0];
-    for (let i = points.length - 1; i >= 0 && points[i][1] > LAG_TARGET_S; i--) since = points[i][0];
+    for (let i = points.length - 1; i >= 0 && points[i][1] > target; i--) since = points[i][0];
     add({
       severity: 'orange',
       what: `${p.id} lag ${duration(lag)}`,
-      why: `and rising (target ${LAG_TARGET_S} s)`,
+      why: `and rising (target ${span(target)})`,
       since: since * 1000,
       href: pipelineHref(p.id),
       link: 'Open',
@@ -135,7 +182,7 @@ export function attention(f: Facts, now: number): Attention[] {
   for (const fig of Object.values(f.figures)) {
     const d = fig.source?.detail;
     const held = d?.slot?.wal_held_bytes;
-    if (d?.slot && held !== null && held !== undefined && walPast(held, d.max_slot_wal_keep_size)) {
+    if (d?.slot && held !== null && held !== undefined && walPast(held, d.max_slot_wal_keep_size, t)) {
       const limit = d.max_slot_wal_keep_size;
       add({
         severity: 'orange',
@@ -160,7 +207,7 @@ export function attention(f: Facts, now: number): Attention[] {
       });
     }
   }
-  // One line per pipeline: its newest lease loss within the hour, counted when there were more.
+  // One line per pipeline: its newest lease loss within the window, counted when there were more.
   const lost = new Map<string, { e: EventItem; when: number; n: number }>();
   for (const e of f.leaseLosses) {
     const when = at(e.at);
@@ -168,7 +215,7 @@ export function attention(f: Facts, now: number): Attention[] {
       (e.kind === 'lease.lost' || e.kind === 'lease.takeover') &&
       e.pipeline !== undefined &&
       when !== null &&
-      now - when <= LEASE_LOSS_WITHIN_S * 1000
+      now - when <= t.leaseLossWithinS * 1000
     ) {
       const seen = lost.get(e.pipeline);
       if (seen === undefined) lost.set(e.pipeline, { e, when, n: 1 });
@@ -182,7 +229,7 @@ export function attention(f: Facts, now: number): Attention[] {
     add({
       severity: 'orange',
       what: e.kind === 'lease.lost' ? `${pipeline} lost its lease` : `${pipeline} failed over`,
-      why: n > 1 ? `${e.text} · ${n} in the last hour` : e.text,
+      why: n > 1 ? `${e.text} · ${n} within ${span(t.leaseLossWithinS)}` : e.text,
       since: when,
       href: pipelineHref(pipeline),
       link: 'Open',
@@ -190,7 +237,7 @@ export function attention(f: Facts, now: number): Attention[] {
   }
   for (const j of f.jobs) {
     const ended = at(j.finished_at);
-    if (j.status === 'failed' && ended !== null && now - ended <= FAILED_WITHIN_S * 1000) {
+    if (j.status === 'failed' && ended !== null && now - ended <= t.failedWithinS * 1000) {
       add({
         severity: 'orange',
         what: `Snapshot ${shortJob(j.job_id)} of ${j.pipeline} failed`,
@@ -239,7 +286,7 @@ export function attention(f: Facts, now: number): Attention[] {
   }
   for (const r of f.removals) {
     const since = at(r.removed_at);
-    if (since !== null && now - since > REMOVAL_PENDING_S * 1000) {
+    if (since !== null && now - since > t.removalPendingS * 1000) {
       add({
         severity: 'yellow',
         what: `Removal of ${r.id} pending`,
@@ -258,7 +305,7 @@ export function attention(f: Facts, now: number): Attention[] {
       a !== undefined &&
       a.actor !== undefined &&
       when !== null &&
-      now - when > PAUSED_FOR_S * 1000
+      now - when > t.pausedForS * 1000
     ) {
       add({
         severity: 'yellow',
diff --git a/ui/src/overview/derive.ts b/ui/src/overview/derive.ts
index 196212e..54a11e1 100644
--- a/ui/src/overview/derive.ts
+++ b/ui/src/overview/derive.ts
@@ -1,7 +1,7 @@
 // The Overview's tiles and its pipelines' rows (mockup 01), from what it knows.
 
-import { ago, bytes, duration } from '../lib/format';
-import { FAILED_WITHIN_S, LAG_TARGET_S, walPast } from './attention';
+import { ago, bytes, duration, span } from '../lib/format';
+import { lagTarget, lagTargets, thresholds, walPast } from './attention';
 import { at, lagOf, tablesOf, type Facts } from '../model/facts';
 
 /** A state's colour; `blue` is a snapshot job's running. */
@@ -18,6 +18,7 @@ const ACTUALS = ['running', 'paused', 'stopped', 'retrying', 'starting', 'dumped
 
 /** The five headline tiles: pipelines, worst lag, nodes, snapshots, WAL held by slots. */
 export function tiles(f: Facts, now: number): Tile[] {
+  const t = thresholds(f);
   const halted = tablesOf(f).filter((t) => t.halt !== null).length;
   const actual = (id: string) =>
     f.figures[id]?.actual ?? f.pipelines.find((p) => p.id === id)?.actual_state;
@@ -40,8 +41,11 @@ export function tiles(f: Facts, now: number): Tile[] {
   const lag: Tile = {
     key: 'Worst lag',
     value: worst === null ? '—' : duration(worst.lag),
-    detail: `${worst === null ? 'no pipeline reports one' : worst.id} · target ${LAG_TARGET_S} s`,
-    tone: worst !== null && worst.lag > LAG_TARGET_S ? 'orange' : 'normal',
+    detail:
+      worst === null
+        ? `no pipeline reports one · target ${lagTargets(f)}`
+        : `${worst.id} · target ${span(lagTarget(f, worst.id))}`,
+    tone: worst !== null && worst.lag > lagTarget(f, worst.id) ? 'orange' : 'normal',
   };
 
   const members = f.cluster?.members ?? [];
@@ -63,7 +67,7 @@ export function tiles(f: Facts, now: number): Tile[] {
   const running = f.jobs.filter((j) => ['queued', 'running', 'cancelling'].includes(j.status)).length;
   const failed = f.jobs.filter((j) => {
     const ended = at(j.finished_at);
-    return j.status === 'failed' && ended !== null && now - ended <= FAILED_WITHIN_S * 1000;
+    return j.status === 'failed' && ended !== null && now - ended <= t.failedWithinS * 1000;
   }).length;
   const snapshots: Tile = {
     key: 'Snapshots',
@@ -84,7 +88,7 @@ export function tiles(f: Facts, now: number): Tile[] {
     key: 'WAL held by slots',
     value: slots.length === 0 ? '—' : bytes(slots.reduce((n, s) => n + s.held, 0)),
     detail: largest === null ? 'no PostgreSQL slot reported' : `largest: ${largest.name} ${bytes(largest.held)}`,
-    tone: slots.some((s) => walPast(s.held, s.limit)) ? 'orange' : 'normal',
+    tone: slots.some((s) => walPast(s.held, s.limit, t)) ? 'orange' : 'normal',
   };
 
   return [pipelines, lag, nodes, snapshots, wal];
@@ -98,6 +102,8 @@ export interface Row {
   node: string | null;
   lag: number | null;
   points: [number, number][];
+  /** Its lag target (s): the line its sparkline draws. */
+  target: number;
   lastCommit: number | null;
 }
 
@@ -132,7 +138,7 @@ export function rows(f: Facts, now: number): Row[] {
     } else if (actual === 'error') {
       state = { label: 'error', tone: 'red', note: fig?.error ?? null };
       rank = 0;
-    } else if (lag !== null && lag > LAG_TARGET_S) {
+    } else if (lag !== null && lag > lagTarget(f, p.id)) {
       state = { label: 'lagging', tone: 'orange', note: null };
       rank = 1;
     } else if (job !== undefined) {
@@ -157,6 +163,7 @@ export function rows(f: Facts, now: number): Row[] {
       node,
       lag,
       points: f.lag[p.id] ?? [],
+      target: lagTarget(f, p.id),
       lastCommit: commits.length > 0 ? Math.max(...commits) : null,
       rank,
     };
diff --git a/ui/src/overview/Overview.svelte b/ui/src/overview/Overview.svelte
index eda8674..ae136aa 100644
--- a/ui/src/overview/Overview.svelte
+++ b/ui/src/overview/Overview.svelte
@@ -1,20 +1,8 @@
 <script lang="ts">
   // The Overview (Admin_Console §4, mockup 01): is anything wrong? The headline tiles, what needs
   // attention, the pipelines worst first with their lag over the last hour, the newest events.
-  import { ago, bytes, clock, duration } from '../lib/format';
-  import {
-    FAILED_WITHIN_S,
-    LAG_TARGET_S,
-    LEASE_LOSS_WITHIN_S,
-    PAUSED_FOR_S,
-    REMOVAL_PENDING_S,
-    RISING_OVER_S,
-    UNHELD_FOR_S,
-    WAL_SHARE,
-    WAL_UNLIMITED_BYTES,
-    attention,
-    nodeHref,
-  } from './attention';
+  import { ago, bytes, clock, duration, span } from '../lib/format';
+  import { attention, lagTargets as targetsOf, nodeHref, thresholds } from './attention';
   import { failingNotice, failures, staleNotice } from '../lib/notices';
   import { rows, tiles } from './derive';
   import { EVENTS_SHOWN, PART_NAMES, PARTS, type Model } from '../model/model.svelte';
@@ -31,6 +19,8 @@
   let { model, now, stale, last }: Props = $props();
 
   const list = $derived(attention(model.facts, now));
+  const rules = $derived(thresholds(model.facts));
+  const lagTargets = $derived(targetsOf(model.facts));
   const shown = $derived(tiles(model.facts, now));
   const table = $derived(rows(model.facts, now));
   const events = $derived(model.facts.events.slice(0, EVENTS_SHOWN));
@@ -64,11 +54,11 @@
   </ul>
 {/if}
 <p class="rules muted">
-  Lag target {LAG_TARGET_S} s, rising over {RISING_OVER_S / 60} min · a slot's WAL past
-  {WAL_SHARE * 100}% of max_slot_wal_keep_size, or {bytes(WAL_UNLIMITED_BYTES)} without one ·
-  paused or stopped by a person for over {PAUSED_FOR_S / 3600} h · snapshot jobs failed in the last
-  {FAILED_WITHIN_S / 3600} h · leases lost in the last {LEASE_LOSS_WITHIN_S / 3600} h, or with no
-  holder for over {UNHELD_FOR_S} s · a removal pending for over {REMOVAL_PENDING_S / 60} min
+  Lag target {lagTargets}, rising over {span(rules.risingOverS)} · a slot's WAL past {Math.round(rules.walShare * 100)}% of max_slot_wal_keep_size, or
+  {bytes(rules.walUnlimitedBytes)} without one · paused or stopped by a person for over
+  {span(rules.pausedForS)} · snapshot jobs failed in the last {span(rules.failedWithinS)} · leases
+  lost in the last {span(rules.leaseLossWithinS)}, or with no holder for over
+  {span(rules.unheldForS)} · a removal pending for over {span(rules.removalPendingS)}
 </p>
 
 <div class="two">
@@ -88,7 +78,7 @@
             </td>
             <td>{#if r.node !== null}<a href={nodeHref(r.node)}>{r.node}</a>{/if}</td>
             <td class="tick">
-              <Sparkline points={r.points} target={LAG_TARGET_S} />
+              <Sparkline points={r.points} target={r.target} />
               {r.lag === null ? '' : duration(r.lag)}
             </td>
             <td class="tick">{r.lastCommit === null ? '—' : ago(r.lastCommit, now)}</td>
diff --git a/ui/src/cluster/derive.ts b/ui/src/cluster/derive.ts
index 2f8e581..a614e5c 100644
--- a/ui/src/cluster/derive.ts
+++ b/ui/src/cluster/derive.ts
@@ -1,10 +1,10 @@
 // The Cluster page (Admin_Console §4, mockup 03), worked out from what the console knows: the
 // tiles, the members, the pipelines held away from their owner, the leases, the pending removals.
 
-import { ago, clock, duration } from '../lib/format';
+import { ago, clock, duration, span } from '../lib/format';
 import { formatValue } from '../lib/series';
 import { at, type Facts } from '../model/facts';
-import { LEASE_LOSS_WITHIN_S, nodeHref, REMOVAL_PENDING_S } from '../overview/attention';
+import { nodeHref, thresholds } from '../overview/attention';
 import type { Tile, Tone } from '../overview/derive';
 
 /** A pipeline away from its owner for longer than this, with no hand-off to say why, is red. */
@@ -62,8 +62,8 @@ export function clusterTiles(f: Facts, _now: number): Tile[] {
       value: String(away),
       detail:
         lastAt === null
-          ? `no lease lost or taken over in ${LEASE_LOSS_WITHIN_S / 3600} h`
-          : `last taken over at ${clock(lastAt)} · ${f.leaseLosses.length} lost or taken over in ${LEASE_LOSS_WITHIN_S / 3600} h`,
+          ? `no lease lost or taken over in ${span(thresholds(f).leaseLossWithinS)}`
+          : `last taken over at ${clock(lastAt)} · ${f.leaseLosses.length} lost or taken over in ${span(thresholds(f).leaseLossWithinS)}`,
       tone: away === 0 ? 'normal' : 'orange',
     },
     {
@@ -235,7 +235,7 @@ export function removalRows(f: Facts, now: number): RemovalRow[] {
         id: r.id,
         generation: r.generation,
         since: ago(since, now),
-        tone: now - since > REMOVAL_PENDING_S * 1000 ? 'orange' : 'normal',
+        tone: now - since > thresholds(f).removalPendingS * 1000 ? 'orange' : 'normal',
       };
     });
 }
diff --git a/ui/src/cluster/Cluster.svelte b/ui/src/cluster/Cluster.svelte
index eb8999f..faf060f 100644
--- a/ui/src/cluster/Cluster.svelte
+++ b/ui/src/cluster/Cluster.svelte
@@ -2,11 +2,11 @@
   // The Cluster page (Admin_Console §4, mockup 03): its members, the pipelines held away from
   // their ring owner, every lease, and the removals waiting for their teardown (DA-API-21).
   import { onMount } from 'svelte';
-  import { clock } from '../lib/format';
+  import { clock, span } from '../lib/format';
   import { failingNotice, failures, staleNotice, type PartRead } from '../lib/notices';
   import Tiles from '../lib/Tiles.svelte';
   import { CLUSTER_REREAD_MS, PART_NAMES, type Model, type Part } from '../model/model.svelte';
-  import { REMOVAL_PENDING_S } from '../overview/attention';
+  import { thresholds } from '../overview/attention';
   import { awayRows, clusterTiles, leaseRows, memberRows, removalRows } from './derive';
   import type { Renewals } from './renewals.svelte';
 
@@ -155,7 +155,7 @@
     <p class="muted">
       Its owner tears a removed pipeline down; one no node owns, the node the ring places it on
       within a sweep (every 30 s). Needs attention lists one still pending after
-      {REMOVAL_PENDING_S / 60} min.
+      {span(thresholds(model.facts).removalPendingS)}.
     </p>
   </section>
 {/if}
diff --git a/ui/src/model/model.svelte.ts b/ui/src/model/model.svelte.ts
index 06b8bc5..9ded5d0 100644
--- a/ui/src/model/model.svelte.ts
+++ b/ui/src/model/model.svelte.ts
@@ -4,7 +4,7 @@
 
 import type { Client } from '../lib/api';
 import type { Live } from '../lib/live.svelte';
-import { LEASE_LOSS_WITHIN_S } from '../overview/attention';
+import { thresholds } from '../overview/attention';
 import { at, empty, type Facts } from './facts';
 import type {
   Actual,
@@ -110,7 +110,9 @@ function only<T>(r: Record<string, T>, keep: Set<string>): Record<string, T> {
 /** The parts an event's kind changes. */
 function partsOf(kind: string): Part[] {
   if (kind.startsWith('job.')) return ['jobs'];
-  if (kind.startsWith('config.')) return ['config', 'removals'];
+  // A reload may change the thresholds (`cluster`), a pipeline's lag target (`pipelines`) and the
+  // lease losses' window (`leases`).
+  if (kind.startsWith('config.')) return ['config', 'removals', 'cluster', 'pipelines', 'leases'];
   if (kind === 'pipeline.removed') return ['pipelines', 'removals'];
   if (kind.startsWith('lease.')) return ['cluster', 'pipelines', 'leases', 'tables'];
   if (kind.startsWith('member.')) return ['cluster', 'pipelines', 'tables'];
@@ -132,6 +134,8 @@ export class Model {
   #timer: ReturnType<typeof setTimeout> | undefined;
   /** The pipelines' read under way, which the actions' read waits for before reading on. */
   #pipelines: Promise<void> | null = null;
+  /** The cluster's read under way, whose thresholds the lease losses' read waits for. */
+  #cluster: Promise<void> | null = null;
 
   constructor(api: Client) {
     this.#api = api;
@@ -143,6 +147,7 @@ export class Model {
       parts.map((p) => {
         const read = this.#loadPart(p);
         if (p === 'pipelines') this.#pipelines = read;
+        if (p === 'cluster') this.#cluster = read;
         return read;
       }),
     );
@@ -305,7 +310,8 @@ export class Model {
           break;
         }
         case 'leases': {
-          const since = new Date(Date.now() - LEASE_LOSS_WITHIN_S * 1000).toISOString();
+          await this.#cluster;
+          const since = new Date(Date.now() - thresholds(f).leaseLossWithinS * 1000).toISOString();
           const { events } = await this.#api.get<{ events: EventItem[] }>(
             `/v1/events?kind=${LEASES}&since=${since}&limit=1000`,
           );
diff --git a/ui/src/pipelines/detail.ts b/ui/src/pipelines/detail.ts
index 7adbaa3..e2d625a 100644
--- a/ui/src/pipelines/detail.ts
+++ b/ui/src/pipelines/detail.ts
@@ -6,7 +6,7 @@ import type { PartRead } from '../lib/notices';
 import { compact, formatValue, type Mark } from '../lib/series';
 import { at, route } from '../model/facts';
 import type { ClusterStatus, EventItem, Figures, Job, PipelineDetail, PipelineItem } from '../model/types';
-import { shortJob, walPast } from '../overview/attention';
+import { DEFAULT_THRESHOLDS, shortJob, walPast, type Thresholds } from '../overview/attention';
 import type { Tone } from '../overview/derive';
 import { jobHref } from '../snapshots/rows';
 
@@ -158,7 +158,7 @@ export interface SourceLine {
 }
 
 /** What the source keeps for the pipeline: its slot and publication, or its binlog position. */
-export function sourceLines(fig: Figures | null): SourceLine[] {
+export function sourceLines(fig: Figures | null, t: Thresholds = DEFAULT_THRESHOLDS): SourceLine[] {
   const s = fig?.source;
   const d = s?.detail;
   if (s === null || s === undefined || d === null || d === undefined) return [];
@@ -174,7 +174,7 @@ export function sourceLines(fig: Figures | null): SourceLine[] {
       line(
         'WAL held',
         held === null ? '—' : max === null ? `${bytes(held)} · no max_slot_wal_keep_size` : `${bytes(held)} of max_slot_wal_keep_size ${bytes(max)}`,
-        held !== null && walPast(held, max) ? 'orange' : 'normal',
+        held !== null && walPast(held, max, t) ? 'orange' : 'normal',
       ),
       line('Confirmed LSN', position(slot?.confirmed_flush) ?? '—'),
       d.publication == null
diff --git a/ui/src/pipelines/Pipeline.svelte b/ui/src/pipelines/Pipeline.svelte
index 81835b9..29e5eba 100644
--- a/ui/src/pipelines/Pipeline.svelte
+++ b/ui/src/pipelines/Pipeline.svelte
@@ -13,7 +13,7 @@
   import type { Session } from '../lib/session';
   import { at } from '../model/facts';
   import { CLUSTER_REREAD_MS, PART_NAMES as MODEL_PART_NAMES, type Model } from '../model/model.svelte';
-  import { LAG_TARGET_S } from '../overview/attention';
+  import { lagTarget, thresholds } from '../overview/attention';
   import { activity, header, marks, snapshotPanel, sourceLines, tableLines } from './detail';
   import { SPAN_S } from './lag.svelte';
   import { PAGE_PARTS, PART_NAMES, type PipelinePage } from './page.svelte';
@@ -35,7 +35,7 @@
   const lease = $derived(model.facts.cluster?.pipelines.find((l) => l.id === id));
   const head = $derived(header(page.detail, item, page.figures, lease, now, model.read.cluster));
   const tables = $derived(tableLines(id, page.figures, page.detail, page.events, now));
-  const source = $derived(sourceLines(page.figures));
+  const source = $derived(sourceLines(page.figures, thresholds(model.facts)));
   const snap = $derived(snapshotPanel(page.jobs, now));
   const lines = $derived(activity(page.events, now));
   const since = $derived(now / 1000 - SPAN_S);
@@ -154,7 +154,7 @@
       points={page.lag.lines[id] ?? []}
       {since}
       until={now / 1000}
-      target={LAG_TARGET_S}
+      target={lagTarget(model.facts, id)}
       marks={drawn}
       {hovered}
       onHover={(k) => (hovered = k)}
diff --git a/ui/src/pipelines/List.svelte b/ui/src/pipelines/List.svelte
index bd45a60..e1b4b9a 100644
--- a/ui/src/pipelines/List.svelte
+++ b/ui/src/pipelines/List.svelte
@@ -15,14 +15,13 @@
     type Verb,
   } from '../lib/actions';
   import Dialog from '../lib/Dialog.svelte';
-  import { ago } from '../lib/format';
+  import { ago, span } from '../lib/format';
   import { rowsNav } from '../lib/lists';
   import { failingNotice, failures, staleNotice } from '../lib/notices';
   import type { Router } from '../lib/router.svelte';
   import { formatValue } from '../lib/series';
   import type { Session } from '../lib/session';
   import { PART_NAMES, type Model, type Part } from '../model/model.svelte';
-  import { LAG_TARGET_S } from '../overview/attention';
   import Sparkline from '../overview/Sparkline.svelte';
   import type { LagHistory } from './lag.svelte';
   import {
@@ -249,8 +248,8 @@
         <td class="muted">{r.route}</td>
         <td>{r.node ?? '—'}{#if r.away}{' '}<span class="away" title="held away from its ring owner">away</span>{/if}</td>
         <td class="lag tick">
-          <Sparkline points={r.points} target={LAG_TARGET_S} />
-          {r.lag === null ? '—' : `${formatValue('seconds', r.lag)} / ${LAG_TARGET_S} s`}
+          <Sparkline points={r.points} target={r.target} />
+          {r.lag === null ? '—' : `${formatValue('seconds', r.lag)} / ${span(r.target)}`}
         </td>
         <td class="tick">{r.changes === null ? '—' : r.changes}</td>
         <td class="tick">{r.lastCommit === null ? '—' : ago(r.lastCommit, now)}</td>
diff --git a/ui/src/nodes/Node.svelte b/ui/src/nodes/Node.svelte
index a65b098..f9e679d 100644
--- a/ui/src/nodes/Node.svelte
+++ b/ui/src/nodes/Node.svelte
@@ -9,7 +9,7 @@
   import { failingNotice, failures, staleNotice, type PartRead } from '../lib/notices';
   import type { Session } from '../lib/session';
   import { CLUSTER_REREAD_MS, type Model } from '../model/model.svelte';
-  import { LAG_TARGET_S } from '../overview/attention';
+  import { lagTarget } from '../overview/attention';
   import Sparkline from '../overview/Sparkline.svelte';
   import { activity } from '../pipelines/detail';
   import type { LagHistory } from '../pipelines/lag.svelte';
@@ -125,7 +125,7 @@
             <td><a href={p.href}>{p.id}</a></td>
             <td><span class="chip {p.state.tone}">{p.state.label}</span></td>
             <td class="lag tick">
-              <Sparkline points={lag.lines[p.id] ?? []} target={LAG_TARGET_S} />
+              <Sparkline points={lag.lines[p.id] ?? []} target={lagTarget(model.facts, p.id)} />
               {p.lag}
             </td>
             <td>{p.lease}</td>
diff --git a/ui/src/snapshots/Job.svelte b/ui/src/snapshots/Job.svelte
index 307bb3f..b41190d 100644
--- a/ui/src/snapshots/Job.svelte
+++ b/ui/src/snapshots/Job.svelte
@@ -11,7 +11,8 @@
   import type { Session } from '../lib/session';
   import { at } from '../model/facts';
   import type { Model } from '../model/model.svelte';
-  import { LAG_TARGET_S, shortJob } from '../overview/attention';
+  import { lagTarget, shortJob } from '../overview/attention';
+  import { span } from '../lib/format';
   import { activity, marks } from '../pipelines/detail';
   import { cancelLines, canCancel, canRetry, retried, retryLines, retryTables, type JobVerb, type Which } from './actions';
   import { EFFECT_LEAD_S, JOB_PART_NAMES, JOB_PARTS, type JobPage } from './page.svelte';
@@ -160,12 +161,12 @@
         height={140}
       />
       <Chart
-        label="{j.pipeline} lag (target {LAG_TARGET_S} s)"
+        label="{j.pipeline} lag (target {span(lagTarget(model.facts, j.pipeline))})"
         unit="seconds"
         points={series('lag_seconds')}
         {since}
         {until}
-        target={LAG_TARGET_S}
+        target={lagTarget(model.facts, j.pipeline)}
         marks={drawn}
         {hovered}
         onHover={(k) => (hovered = k)}
````

- [ ] **Step 4: Run the tests and the gates**

```bash
cd ui && npm run check && npm test && TZ=Australia/Brisbane npm test && npm run build
```

Expected: 0 errors, 0 warnings; 379 passed in each zone; built.

- [ ] **Step 5: Commit**

```bash
git add ui/src
git commit -m "feat(console): the attention thresholds and each pipeline's lag target as the cluster sets them (DA-OPS-15)"
```

### Task 5: End to end, the site and the design

**Files:**
- Test: `crates/data-avalanche/tests/e2e/observability.rs`
- Modify: `docs/src/content/docs/deployment/console.md`,
  `docs/src/content/docs/deployment/observability.md`, `doc/research/Admin_Console.md`

**Interfaces:**
- Consumes: Tasks 1–3 (the keys, the gauges, the reload); Task 4 for the page the site
  describes.
- Produces: nothing later tasks use.

- [ ] **Step 1: Write the test**

````diff
diff --git a/crates/data-avalanche/tests/e2e/observability.rs b/crates/data-avalanche/tests/e2e/observability.rs
index a339372..a7bb2e6 100644
--- a/crates/data-avalanche/tests/e2e/observability.rs
+++ b/crates/data-avalanche/tests/e2e/observability.rs
@@ -371,3 +371,76 @@ async fn the_flushes_commits_and_chunks_are_traced_to_the_collector() {
     assert!(p.terminate().await.success());
     e.cleanup().await;
 }
+
+/// DA-OPS-15: the node that runs a pipeline exports its `lag_target` and, on PostgreSQL, its
+/// slot's WAL threshold (`globals.console.attention`) beside the lag and the WAL they bound; a
+/// reload of either (class R) reaches the scrape without restarting the pipeline.
+#[tokio::test]
+async fn the_thresholds_are_exported_and_a_reload_moves_them() {
+    require_it!();
+    let e = E2e::new(
+        "thresholds",
+        ITEMS,
+        Options {
+            tables: ", snapshots: { mode: never }",
+            postgres: ", heartbeat: 2s",
+            mysql: ", heartbeat: 2s",
+            pipeline: "lag_target: 30s",
+            globals: "console: { attention: { wal_share: 0.5 } }",
+            ..Options::default()
+        },
+    )
+    .await;
+    let mut p = e.start(&[]);
+    p.ready().await;
+    e.streaming().await;
+    let labels = e.labels();
+    let wal = "data_avalanche_wal_lag_threshold_bytes";
+    p.metric(&format!(
+        "data_avalanche_lag_target_seconds{{{labels}}} 30.0"
+    ))
+    .await;
+    let before = if e.source.is_postgres() {
+        eventually(
+            "the slot's threshold, once the slot is read",
+            Duration::from_secs(60),
+            async || sample(&p.metrics().await, wal, &labels, "").is_some(),
+        )
+        .await;
+        sample(&p.metrics().await, wal, &labels, "")
+    } else {
+        None
+    };
+    assert_eq!(
+        before.is_some(),
+        e.source.is_postgres(),
+        "a binlog has no slot to bound"
+    );
+
+    let first = e.config();
+    let reloaded = first
+        .replace("lag_target: 30s", "lag_target: 45s")
+        .replace("wal_share: 0.5", "wal_share: 0.25, wal_without_limit: 1GiB");
+    assert_ne!(reloaded, first);
+    e.write_config(&reloaded);
+    let (code, v) = p.reload().await;
+    assert_eq!(code, 202, "{v}");
+    p.metric(&format!(
+        "data_avalanche_lag_target_seconds{{{labels}}} 45.0"
+    ))
+    .await;
+    if let Some(b) = before {
+        // The server's `max_slot_wal_keep_size` decides which: none ⇒ 16 GiB, then 1 GiB; one ⇒
+        // half of it, then a quarter.
+        let after = if b == (16u64 << 30) as f64 {
+            1u64 << 30
+        } else {
+            (b / 2.0) as u64
+        };
+        p.metric(&format!("{wal}{{{labels}}} {after}")).await;
+    }
+    assert!(
+        !p.log().contains("restarted for a reload"),
+        "a threshold restarts nothing"
+    );
+}
````

- [ ] **Step 2: Run it**

```bash
test-infra/up.sh
export DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1
cargo test -p data-avalanche --features e2e-hooks --test e2e the_thresholds -- --test-threads=1
DATA_AVALANCHE_E2E_SOURCE=mysql cargo test -p data-avalanche --features e2e-hooks --test e2e the_thresholds -- --test-threads=1
```

Expected: it passes on arrival, on each source: Tasks 1–3 built what it checks (before Task 2 the
lag target's line never comes). Without GCS credentials, `DATA_AVALANCHE_SKIP_GCS=1`.

- [ ] **Step 3: The site and the design**

````diff
diff --git a/docs/src/content/docs/deployment/console.md b/docs/src/content/docs/deployment/console.md
index 5b293dc..64cccfa 100644
--- a/docs/src/content/docs/deployment/console.md
+++ b/docs/src/content/docs/deployment/console.md
@@ -50,15 +50,42 @@ The **Overview** answers "is anything wrong?":
   and last commit;
 - the newest events.
 
-What needs attention, and the thresholds (fixed in this release, and stated at the foot of the
-page; a later release makes them configurable):
+What needs attention, at the default thresholds (the foot of the page states the ones in force):
 
 | | |
 |---|---|
 | Red | A table halted; a pipeline stopped by an error; a pipeline no node has held for over 30 s; a node the others' probes get no answer from |
-| Orange | A pipeline's lag over 60 s and higher than 5 min ago; a slot holding WAL past 50% of `max_slot_wal_keep_size` (16 GB when the server sets none); a lease lost or taken over in the last hour; a snapshot job failed in the last 24 h; a node the console can't follow; a pipeline that can't commit |
+| Orange | A pipeline's lag over its target (60 s) and higher than 5 min ago; a slot holding WAL past 50% of `max_slot_wal_keep_size` (16 GB when the server sets none); a lease lost or taken over in the last hour; a snapshot job failed in the last 24 h; a node the console can't follow; a pipeline that can't commit |
 | Yellow | A node on another config generation; a restart-only change waiting on a node; a pipeline paused or stopped by a person over 1 h ago; a removed pipeline whose teardown hasn't finished after 2 min |
 
+### Thresholds
+
+Each pipeline's lag target is its `lag_target` (60 s by default; `defaults.lag_target` sets it for
+every pipeline). The others are the cluster's, in `globals.console.attention`:
+
+```yaml
+globals:
+  console:
+    attention:
+      lag_rising_over: 5m        # over its target and higher than this long ago
+      wal_share: 0.5             # of the server's max_slot_wal_keep_size…
+      wal_without_limit: 16GiB   # …or this, when the server sets none
+      paused_for: 1h
+      failed_jobs_within: 24h
+      lease_losses_within: 1h
+      unheld_for: 30s
+      removal_pending_for: 2m
+defaults:
+  lag_target: 60s
+```
+
+A reload applies them without a restart, and the console reads them again when a generation is
+published. The node that runs a pipeline exports its lag target and its slot's WAL threshold
+(`data_avalanche_lag_target_seconds`, `data_avalanche_wal_lag_threshold_bytes`), so an alert can
+compare with the same values ([Observability](/data-avalanche/deployment/observability/#metrics)).
+The bounds are in the [configuration reference](/data-avalanche/reference/configuration/) (V-139,
+V-140).
+
 A node the console can't follow shows its pipelines as last known, marked with how long it has been
 out of reach.
 
@@ -124,7 +151,7 @@ The user menu (a click on your name) shows the console's own state:
 
 **Pipelines** lists every pipeline, the worst first: its state, source and sink, the node that runs
 it (`away` when that isn't its owner on the ring, after a failover), its lag over 6 hours against
-the 60 s target, its changes a minute, its last commit, its tables (how many are halted), and its
+its target, its changes a minute, its last commit, its tables (how many are halted), and its
 snapshot (the running job's progress and ETA, else the last job's outcome). The filters (by state,
 node, source and name) and the sort (a column's heading) are kept in the page's address, so a link
 shows the same view and Back returns to it. A click anywhere on a row opens it; ↑ and ↓ move
diff --git a/docs/src/content/docs/deployment/observability.md b/docs/src/content/docs/deployment/observability.md
index e9ead5d..f766a11 100644
--- a/docs/src/content/docs/deployment/observability.md
+++ b/docs/src/content/docs/deployment/observability.md
@@ -25,6 +25,7 @@ to the snapshot gauges.
 | Events | `data_avalanche_events_written_total`, `data_avalanche_events_dropped_total`: the node's writes to the cluster's [timeline](/data-avalanche/deployment/events/) |
 | Process | `process_resident_memory_bytes`, `process_cpu_seconds_total` (Linux, the usual names), `data_avalanche_process_memory_limit_bytes`, `data_avalanche_process_cpu_limit_cores`: the container's limits, absent when there is none (a limit set on the pod alone, above its containers', isn't read: set it on the container) |
 | Gossip | `data_avalanche_gossip_probe_rtt_seconds`: a probe's round trip; `data_avalanche_gossip_suspicions_total{direction}`: suspicions this node `raised` of another, and `received` of itself |
+| Thresholds | `data_avalanche_lag_target_seconds`: the pipeline's `lag_target`; `data_avalanche_wal_lag_threshold_bytes` (PostgreSQL): the WAL its slot may hold before the console lists it, `globals.console.attention.wal_share` of the server's `max_slot_wal_keep_size` or `wal_without_limit` without one, absent until the slot is first read. Beside the lag and the WAL, so an alert compares each with its configured value |
 
 The ones to watch first:
 
@@ -38,7 +39,8 @@ The ones to watch first:
   a second over four tables, on both PostgreSQL 18 and MySQL 8.4; and in a three-node cluster,
   the lag back under 60 s 52 to 54 s after the lease holder was killed. At steady state the lag follows the flush
   interval.
-- **`data_avalanche_wal_lag_bytes`**: the WAL a PostgreSQL slot holds on the server's disk.
+- **`data_avalanche_wal_lag_bytes`**: the WAL a PostgreSQL slot holds on the server's disk;
+  `data_avalanche_wal_lag_threshold_bytes` is what the console allows it.
 - **`data_avalanche_halted_tables`** and **`data_avalanche_pipeline_status`**: something waits for
   an operator.
 - **`data_avalanche_sink_merge_files_rewritten_total`**: what the flushes cost (see
diff --git a/doc/research/Admin_Console.md b/doc/research/Admin_Console.md
index 50f0ec9..0790b51 100644
--- a/doc/research/Admin_Console.md
+++ b/doc/research/Admin_Console.md
@@ -114,8 +114,11 @@ live stream (Oleksii, 2026-11-25):
 
 A pending removal (tombstone) wasn't in M15's list: the API didn't expose `removals/` (DA-API-21).
 M16b adds `GET /v1/cluster/removals` and the rule: a removal pending over 2 min is yellow (past
-one 30 s round of every node's tombstone check and a teardown), linking the Cluster page. **Later release:** the thresholds become configurable (Oleksii,
-2026-11-25; DA-OPS-15); until then they are the defaults above.
+one 30 s round of every node's tombstone check and a teardown), linking the Cluster page. **1.1.1 (DA-OPS-15, M17a):** the thresholds are configurable, the
+defaults above: each pipeline's `lag_target` (config §9.8) and the cluster's
+`globals.console.attention` (§6.8, V-139, V-140), sent in `GET /v1/pipelines` and
+`GET /v1/cluster/status`; the node that runs a pipeline exports its lag target and its slot's WAL
+threshold beside the lag and the WAL, for the alerts.
 
 ### 4.2 Charts
 
````

- [ ] **Step 4: Run the gates and the console's browser flows**

```bash
cargo fmt --all --check
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run build)
DATA_AVALANCHE_UI=required DATA_AVALANCHE_IT=1 DATA_AVALANCHE_BROWSER=1 DATA_AVALANCHE_SKIP_GCS=1 \
  cargo test -p data-avalanche --features e2e-hooks --test e2e console_app -- --test-threads=1
```

Expected: all pass; the browser flows see the Overview's rules as before ("Lag target 60 s,
rising over 5 min").

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche/tests/e2e/observability.rs docs/src/content/docs/deployment doc/research/Admin_Console.md
git commit -m "test(e2e): the thresholds exported and reloaded in place; the site's console and observability pages (DA-OPS-15)"
```

## After the last task

Pause for the whole-branch review (on request). Then push `feat/claude/m17a-thresholds` and open
its PR against `main`. When it merges: DA-OPS-15 ✅ in the gap tracker, M17a's index row merged,
and M17b (the alerts and the dashboards) is planned on M17a's metrics.

## Deviations during execution

- **Tasks 1–5** ran as written: each task's review approved it with no Critical or Important
  finding. Task 1's first RED run was hidden by a stale build and was taken again from a forced
  rebuild; later tasks touched the changed source before their RED runs. After Task 5: 1 865
  workspace tests, 379 UI tests, the E2E on PostgreSQL (11.0 s) and MySQL (8.9 s), the console's
  9 flows.
- **The whole-branch review** (Opus) found no Critical issue and one Important one, fixed in one
  wave (`8630ae1`) and re-reviewed:
  - a table's `stale` mark (`GET /v1/pipelines/{id}/live`, `GET /v1/tables`) still used a fixed
    60 s (`FRESH_WITHIN`), not its pipeline's `lag_target` as System-Overview, the Tables page and
    the site say: `tables()` takes the pipeline's `lag_target`, and `FRESH_WITHIN` is gone.

  And from the review's minors and the tasks' deferred ones:
  - the WAL threshold is exported only once the slot has been read (`pg.slot` present), as the
    spec's "absent until the slot is first read" says;
  - the Overview's Worst-lag tile takes the pipeline furthest over its own target (lag ÷ target),
    orange when it is over (a ruling during Task 4's review: with per-pipeline targets the
    highest lag is the wrong "worst");
  - the Snapshots tile says "failed within" its `failed_jobs_within` instead of "today";
  - `span()` gives whole minutes (125 s is "2 min");
  - the E2E test reads the server's `max_slot_wal_keep_size` from the live figures instead of
    inferring it from the threshold it saw;
  - the site links V-139 and V-140 to the rules' reference;
  - tests: the attention change asserted class R in `tests/diff.rs`, a reload with the same
    attention asserted to send nothing; a doc comment back on `fn console`; a shadowed name and an
    import tidied in the console.

  Left as ruled: the lag target gauge is set when the worker's status is read, like every gauge
  beside it (settled in M17b, whose alerts read it); the console reads the thresholds once after a
  generation is published; the rollback to 1.1.0 (remove `lag_target` and
  `globals.console.attention` first) goes in the 1.1.1 release notes. After the wave: 1 867
  workspace tests, 380 UI tests, the E2E on PostgreSQL (11.2 s) and MySQL (8.6 s; its first run
  failed once without a captured cause, then passed three times), the console's 9 flows (one
  flake in "the Overview is live", then two clean runs).
