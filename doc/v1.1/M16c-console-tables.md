---
updated: 2026-12-01
domain: Architecture
tags: [v1.1, implementation-plan, m16c, console, web-ui, svelte, tables, snapshots, jobs, job-actions, playwright]
---

# M16c — The Console's Tables, Snapshot Jobs and Their Actions Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The console's Tables and Snapshots sections (Admin_Console §4, §5, §8; mockups 07 and
08): the table list and a table's page with its copy again, the snapshot jobs (running, queued,
the day's timeline, every job) and a job's page, and a job's cancel and retry with their dialogs;
with M16b's carried minors (one row-navigation helper for every list, the pages' shared styles in
one place).

**Architecture:**

- **The server** (Task 1, `crates/data-avalanche-api/src/history.rs`): `GET /v1/history` takes
  `table=*`, every table of the pipelines asked (every pipeline without `pipeline`), so the table
  list draws each table's line from one read.
- **The model** (Task 2, `ui/src/model/`, `ui/src/lib/lists.ts`): the job and the table detail
  as the server sends them, the pipelines whose jobs or tables couldn't be read, and the row
  navigation every list shares.
- **The table list** (Task 3, `ui/src/tables/`): every table worst first, its state, freshness,
  changes over 6 hours, Delta version, MERGE cost and schema; chips, filters and sort in the
  address.
- **A table's page** (Task 4, `ui/src/tables/`): header, halt and how to fix it, three charts over
  a day with their events, columns at the source against Delta's, the jobs that copied it, its
  history; Copy again.
- **The snapshot jobs** (Task 5, `ui/src/snapshots/`): the running jobs, the queued, the last 24
  hours as a timeline (SVG) a lane a pipeline, every job with chips and filters in the address.
- **A job's page** (Task 6, `ui/src/snapshots/`): header, each table's copy and what lake readers
  see, its effect on the pipeline (rows a second, lag), its parameters, its events; read again
  every 5 s while it runs.
- **The job actions** (Task 7, `ui/src/snapshots/actions.ts`): Cancel and Retry, an operator's,
  through M16a's dialog, each saying what becomes of each table.
- **In a browser** (Task 8): a halted table copied again, its job cancelled and retried, on one
  node; three more budget moves; the site's console page.

**Tech Stack:** Svelte 5.59.1, TypeScript 6.0.3, Vite 8.3.8, Vitest 5.1.1 with jsdom 31.0.1,
svelte-check 4.7.8, uPlot 1.6.32, `@playwright/test` 1.65.1 (Chromium), all as M16b left them.
Rust 1.100.0, no new crate. No new package anywhere.

**Spec:**
- `doc/research/Admin_Console.md` §4 (the Tables and Snapshots rows: every table's state,
  changes, last commit, Delta version, files rewritten per MERGE and schema changes, a table's
  page with its charts and events, "how fresh is table X?"; every job with its parameters, who
  started it and their note, progress against the estimate, rate, ETA, outcome, a 24 h timeline
  per pipeline, a job's page with each table's progress and what lake readers see, its effect on
  lag, a job shown by its uuid's first 8 characters and its full id copied), §5 (a job's cancel
  and retry, an operator's; what a cancel does to a table being brought back from a halt), §8
  (now first, age shown, the 300 ms budget).
- The approved mockups `doc/v1.1/mockups/07-tables.html` and `08-snapshots.html`.
- `doc/specs/System-Overview.md`, Management API endpoints (`/v1/tables`,
  `/v1/tables/{pipeline}/{table}`, `/v1/snapshots`, `/v1/snapshots/{job_id}`,
  `/v1/snapshots/{job_id}/cancel|retry`, `/v1/pipelines/{id}/snapshots`, `/v1/history`,
  `/v1/events`, `/v1/stream`): **spec patch S-M16c.1** (below, for approval) adds `table=*` to
  the history's filters.
- `doc/research/Snapshot_Resumability_and_Consistency.md` (what lake readers see during a copy,
  truncate), `doc/v1.1/M13c-console-jobs.md` (the jobs, `COPY_CANCELLED`, retry's `tables` and
  `truncate`), `M13d-console-pipelines.md` (a table's detail, its columns, `copied`),
  `M13e-console-history.md` (a table's series), `M16a-console-pipelines.md` (the model, the
  chart, the dialog, lists), `M16b-console-cluster.md` (the notices, the browser flows).

### Spec patch S-M16c.1 (approved and applied 2026-11-26)

`doc/specs/System-Overview.md`, the Management API endpoints table, the Chart history row. The
filters' part becomes:

> filters `pipeline` (several, or every pipeline), `table` (a table of the one pipeline asked, or
> `*`: every table of the pipelines asked, or of every pipeline without `pipeline`), `node`,
> `series`, `since` and `until` (an hour by default, 31 days at most), `step` (at most 1440
> points; a coarser step keeps a gauge's peak and a rate's mean)

## Global Constraints

- Toolchain `1.100.0`, edition `2024`. `unsafe_code = "forbid"`. Before every commit these pass:
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`;
  - in `ui/`: `npm run check` (svelte-check, warnings fail it), `npm test`, `npm run build`.
- **Job actions and a table's copy are an operator's** (Admin_Console §5; System-Overview:
  `operator`). A viewer sees none; the server checks the role again and records the action.
  Every call that changes something goes through M15's client (`X-CSRF-Token`).
- **Every action opens one dialog** (§5): what it does, to what, its effect; an optional note
  (at most 500 characters); the line it will be recorded as. A cancel is styled destructive: a
  table it stops partway halts.
- **Now first, history second; age always shown** (§8): a page draws what the console knows at
  once; each part is read on its own and keeps what it had when a read fails, saying which and
  how old; while the stream is stale every panel says how old it is; while offline actions wait.
- **A job is shown by the first 8 characters of its id's uuid**, and its page copies the full id
  (§4).
- **Page budgets** (§8), with 50 pipelines on three nodes: the first page within 1 s, moving
  between pages within **300 ms**, the moves to the Tables, to a table and to the Snapshots among
  them (Task 8).
- **Under the console's Content-Security-Policy**: no inline script, no `style` attribute (the
  timeline draws with SVG attributes).
- **No two files whose names differ only by case** (macOS): a component's pure logic lives in a
  file of another name (`tables/rows.ts` beside `Tables.svelte`, `tables/view.ts` beside
  `Table.svelte`, `snapshots/view.ts` beside `Job.svelte`).
- **A Svelte effect reads only what it follows**: a call that reads and writes state of its own
  runs under `untrack`.
- **Test gates:** plain `cargo test` and `npm test` stay hermetic. The browser flows need
  `DATA_AVALANCHE_IT=1`, `DATA_AVALANCHE_BROWSER=1`, the app built into the binary and
  Playwright's Chromium; they run in the E2E suite (`--features e2e-hooks`) with
  `--test-threads=1`.
- **The site follows the behaviour in the same milestone** (`doc/v1.0/README.md`).
- **Code blocks:**
  - They are the verified content, already formatted (`rustfmt`; the TypeScript and Svelte as
    written, checked by svelte-check).
  - Every block is a `git apply`-ready diff, one per file.
  - A step's diffs apply in the order given, after the earlier steps'.
  - The regenerated files are written by their commands, not by hand:
    `crates/data-avalanche-api/openapi.json` by
    `DATA_AVALANCHE_BLESS=1 cargo test -p data-avalanche-api --lib openapi`, and
    `docs/public/openapi.json` and `docs/src/content/docs/reference/api.md` by
    `cargo xtask docs` (Task 1).
- One commit per task, with the message given. Every commit ends with the session's attribution
  trailer, if one is configured.

## Review Focus

These are the inputs most likely to hurt someone running 1.1.0 in production. Each is pinned by a
test in the task after the arrow.

1. **A cancel that leaves a table half copied without saying so**: a table the job emptied first
   (truncate), or was bringing back from a halt, halts again (`COPY_CANCELLED`) and lake readers
   see it partly copied until a new job copies it; the dialog must name each such table, and the
   ones that stay as they were → Task 7 (`cancel says what becomes of each table: copied, halted
   again, or as it was`, `cancels a running job through its dialog, recorded with its note`),
   Task 8 (the dialog's line for the halted table; the halt cleared only by the retry).
2. **A retry or copy that does nothing, or can't start**: a retry of the tables not copied when
   every one was copied is blocked before it is sent; a copy asked while the pipeline is paused or
   stopped is blocked → Task 7 (`keeps the dialog open, saying why, when the server refuses;
   offers a viewer nothing`, with the blocked line), Task 4 (`offers a viewer no copy, and keeps
   one from being asked of a pipeline not running`).
3. **A table whose pipeline can't be read**: its row must not show a stale "streaming" as if
   live; the list names the pipeline and lists only its halted tables (from storage) → Task 2
   (`keeps the pipelines whose tables or jobs couldn't be read, with why`), Task 3 (`says nothing
   of the changes of a pipeline whose holder couldn't be asked: only its halts are listed`,
   `says which pipelines' holders couldn't be asked: only their halted tables are listed`).
4. **A job's progress frozen on the page**: a job's progress comes on no event, so a page that
   only follows the stream shows the same share until the job ends → Task 5 (`reads the jobs
   again every 5 s while one runs or waits, and not once none does`), Task 6 (`reads the job
   again every 5 s until it ends, and what is recorded of it, once`).
5. **A MySQL table matched to the wrong line or events**: MySQL's events name a table `db.table`,
   its rows and series the bare name → Task 3 (`joins each table's sample to its line, a MySQL
   table named without its database`), Task 4 (`names a MySQL table's events by its database, and
   its figures without`).

## Decisions and rulings

Settled with Oleksii before this plan (2026-11-26): M16c is the Tables and a table's page, the
Snapshots and a job's page, and the job actions, per the index row; it carries M16b's minors
that touch these pages. The rest are Claude's calls.

- **D-M16c.1 The server's part** (Task 1). The table list draws each table's changes over 6
  hours. Without help it would read `/v1/history?pipeline=…&table=…` once per table (50
  pipelines, hundreds of tables) on every open. `GET /v1/history` takes `table=*`: every table of
  the pipelines asked (every pipeline without `pipeline`), the table series only, each series
  naming its pipeline and its table as the API names it (its config key: `schema.table` on
  PostgreSQL, the bare name on MySQL). Each pipeline's chunks are read once, `READ_AT_ONCE` at a
  time, as for `pipeline`. `table=*` with `node`, or with a pipeline's series, is refused (400).
  Spec patch S-M16c.1.
- **D-M16c.2 The model** (Task 2). `types.ts` takes the job as `GET /v1/snapshots` sends it
  (`Job` with `tables: JobTable[]`, `rate`, who asked and why, `truncate`, `cancel`, `retry_of`;
  M16a's `JobDetail` folds into it), a table's detail (`TableDetail`: the worker's figures, the
  halt, the Delta table, `Column`s, `TableJob`s) and `Series.table`. `Facts` keeps the pipelines
  whose jobs couldn't be read (`jobsUnreadable`) and those whose tables couldn't be
  (`tablesUnreachable`), from the answers' `unreadable`/`unreachable`. M16b's carried minors: the
  pipeline list's row navigation (a click anywhere on a row, ↑/↓ and Enter) moves to
  `lib/lists.ts`'s `rowsNav(go)` for every list, and the pages' shared styles (tables, chips,
  panels, notices) to `app.css`, out of the Cluster's and a node's pages.
- **D-M16c.3 The table list** (Task 3, mockup 07). Worst first: halted, stale, snapshot, costly,
  streaming, copied, then by pipeline and name. Columns: table, pipeline, state (`halted
  TABLE_DROPPED`, `stale`, `snapshot 41%`, `running` — listed internally as `streaming`), fresh as of (a halted table's says how
  far behind), changes a minute over 6 hours (a sparkline from `table=*`, at a 5 min step, each
  sample the stream sends joining it), Delta version, files rewritten of the table's (orange over
  half: D-MS.15), schema (a halted table's halt detail, else the last day's change, else the
  soft-dropped columns). Chips: All, Halted, Stale, Schema changed 24 h, Costly MERGE, Snapshotting. Filters:
  pipeline, name. The schema changes come from `/v1/events?kind=schema&since=1 d`, then the
  stream. A pipeline whose tables couldn't be read is named at the top; only its halted tables
  are listed.
- **D-M16c.4 A table's page** (Task 4, mockup 07, `/ui/tables/{pipeline}/{table}`). Drawn at once
  from what the console knows (`seedDetail`: the table's figures, its halt, its Delta version and
  files; §8, now first), then from its detail, which reads the Delta log: the columns and jobs say
  they are being read until it comes. Header: the state chip, its pipeline, Delta version and
  files. The halt, while any: since when and how
  long, the code's fix in short (`FIXES`, from the runbook), a link to the runbook, and that its
  changes are dropped, not queued. Three charts over a day (changes, files rewritten, commit
  time) with the table's events on them. Columns: the source's type against Delta's,
  soft-dropped ones marked. Its jobs, newest first. Its history: the pipeline's events (`object`
  is the pipeline, `q` the table's name, 200 at most) whose object names it, then the stream's.
  Copy again (operator): truncate or not; blocked while its pipeline isn't running; posts
  `/v1/pipelines/{id}/snapshots` and opens the new job's page.
- **D-M16c.5 The snapshot jobs** (Task 5, mockup 08). Running now: a card a job, the newest
  first: `7c3a9d5e · customers · 3 tables · truncate · on n1`, `41% · table 2 of 3 · 1.1 M of
  ~2.7 M rows · 18 k rows/s · ETA 22m 0s`, who asked and why, and the tables lake readers see
  empty or partly copied. Queued: a line a job, the oldest first. The last 24 hours: a lane a
  pipeline, a bar a job from its ask to its end (or now, 2 px at least), toned by its state
  (running blue, cancelling orange, completed green, failed red, queued and cancelled grey); each
  bar links its job. Every job, the newest asked first: chips All, Running, Queued, Failed,
  Cancelled, Completed; filters pipeline and who asked. While a job runs or waits the jobs are
  read again every 5 s (its progress comes on no event).
- **D-M16c.6 A job's page** (Task 6, mockup 08, `/ui/snapshots/{job_id}`). Header: `Job
  7c3a9d5e` with its state, `customers · asked by ci-bot (operator) 13:30 · …`. Each table: its
  state, rows against the estimate, and what lake readers see (`complete`, `empty until its copy
  ends`, `partly copied`). Its effect: rows copied a second and the pipeline's lag, from 10 min
  before it was asked to its end. Parameters: who asked and why, options, the job it retries and
  those that retry it, who cancelled it and why, its error, the full id with a copy button. Its
  events (`object` the job's id, 50). Read again every 5 s until it ends; a job the server no
  longer has says so.
- **D-M16c.7 The job actions** (Task 7). Cancel (a queued or running job) and Retry (an ended
  one), an operator's, disabled offline. The cancel's dialog: the pipeline restarts on its node to
  end it (or, with no node, ends it at its next start) and keeps streaming; each table: copied
  stays copied; brought back from a halt halts again (`COPY_CANCELLED`); emptied first (truncate,
  begun) halts, lake readers seeing it partly copied until a new job copies it; the rest stay as
  they were; and that a retry later copies the tables not copied. The retry's dialog: the tables
  not copied (default) or all, truncate (as the job did), the new job named as retrying this one;
  blocked when no table is left to copy. Recorded as `cancelled by Oleksii (operator)` and
  `retried by Oleksii (operator)`. A retry opens the new job's page.
- **D-M16c.8 Where the mockups and the server differ** (rulings):
  - *A table's own rate and ETA* (mockup 08's job tables): the server gives the job's rate and
    ETA only; each table shows its rows against its estimate.
  - *The column type refusal's date* (mockup 07's columns): the detail names a refused type, not
    when; the column says it was refused.
  - *"Schema changed" over 7 days* (mockup 07's chip): the list reads the last day's schema
    events, at most 1000; the chip says `24 h`.
  - *A per-table copy history graph* (mockup 07): the table's jobs are a list, newest first.
- **D-M16c.9 The navigation budget** (Task 8). Three more moves on the budget's cluster: a node
  to the Tables (its 50 rows), the Tables to a table (its header, drawn from what the console
  knows) and a table to the Snapshots (no job: the list's empty row), each under 300 ms.
- **D-M16c.10 Rollback.** Nothing is stored. `GET /v1/history` only gains a value of `table`.

## File Structure

| File | Responsibility |
|---|---|
| `crates/data-avalanche-api/src/history.rs`, `openapi.json`, `docs/public/openapi.json`, `docs/…/reference/api.md` | `table=*` (Task 1) |
| `ui/src/model/{types,facts,fixtures,model.svelte}.ts`, `ui/src/lib/lists.ts` (new), `ui/src/app.css`, `ui/src/pipelines/{List.svelte,detail.ts,fixtures.ts,page.svelte.ts}`, `ui/src/cluster/Cluster.svelte`, `ui/src/nodes/Node.svelte` | The model's job and table, the unreadable pipelines, the shared row navigation and styles (Task 2) |
| `ui/src/tables/{rows.ts,lines.svelte.ts,Tables.svelte,fixtures.ts}` (new), `ui/src/overview/Sparkline.svelte`, `ui/src/model/model.svelte.ts`, `ui/src/App.svelte` | The table list (Task 3) |
| `ui/src/tables/{view.ts,page.svelte.ts,Table.svelte}` (new), `ui/src/App.svelte` | A table's page (Task 4) |
| `ui/src/snapshots/{rows.ts,Timeline.svelte,Snapshots.svelte,fixtures.ts}` (new), `ui/src/lib/{format.ts,router.svelte.ts}`, `ui/src/overview/derive.ts`, `ui/src/app.css`, `ui/src/App.svelte` | The snapshot jobs (Task 5) |
| `ui/src/snapshots/{view.ts,page.svelte.ts,Job.svelte}` (new), `ui/src/App.svelte` | A job's page (Task 6) |
| `ui/src/snapshots/actions.ts` (new), `ui/src/snapshots/Job.svelte`, `ui/src/App.svelte` | The job actions (Task 7) |
| `ui/e2e/{tables.spec.ts (new),budget.spec.ts}`, `crates/data-avalanche/tests/e2e/console_app.rs`, `docs/…/deployment/console.md`, `ui/src/{tables/view.ts,pipelines/detail.ts}` | In a browser; the site; one `jobHref` (Task 8) |

The plan's commit also carries `doc/v1.1/README.md` (M16b merged, #36; this plan's row). Two
more commits go with it: `research: Admin_Console — §4.5 the Tables and Snapshots as M16c builds
them` and `gap: v1 §72 — M16b merged, DA-API-21 ✅; 1.1.0 M16c's plan`.

---

### Task 1: Every table's series at once (`/v1/history?table=*`)

**Files:**
- Regenerate: `crates/data-avalanche-api/openapi.json`
- Modify: `crates/data-avalanche-api/src/history.rs`
- Regenerate: `docs/public/openapi.json`
- Regenerate: `docs/src/content/docs/reference/api.md`

**Interfaces:**
- Consumes: M13e's `history.rs` (`Asked`, `chunks`, `fold`, `READ_AT_ONCE`), M13c's
  `snapshots::{named_table, table_name}` (a table's API name: its config key).
- Produces (D-M16c.1): `GET /v1/history?table=*` (with `pipeline` or without): one series per
  table series and table, each `{"name", "pipeline", "table", "points"}`, `table` its API name;
  `table=*` with `node` or a pipeline series is a 400. Inside: `Asked::Tables(Vec<Pipeline>)`,
  `pipelines_chunks(node, ps, from, until, now)`, `api_name(p, kept)`.

- [ ] **Step 1: Write the failing tests**

In `history.rs`: the query takes `table=*`, with `pipeline` and without, and its
parameters say what `*` means; `node=a&table=*` and
`table=*&series=lag_seconds` are refused (400); `every_table_s_series_are_read_at_once` samples
`orders`' two tables, `public.orders` and `public.items`, and reads
`table=*&series=changes_per_minute` (every pipeline): one series a table, each naming its
pipeline and table, in the tables' order. A MySQL table's API name is `snapshots::table_name`'s,
tested since M13c.

`crates/data-avalanche-api/src/history.rs`:

````diff
diff --git a/crates/data-avalanche-api/src/history.rs b/crates/data-avalanche-api/src/history.rs
index 085da027bcf3e980159e68fe1b973aa6655217a8..dfac6d6f479e8c207f34730a957ad9063043e6bf 100644
--- a/crates/data-avalanche-api/src/history.rs
+++ b/crates/data-avalanche-api/src/history.rs
@@ -594,6 +594,20 @@ mod tests {
             matches!(&q.asked, Asked::Pipelines(p) if p.len() == 1),
             "a pipeline asked twice is answered once"
         );
+        // Every table of every pipeline asked: a table's series.
+        let names = |q: &Query| q.series.iter().map(|s| s.name).collect::<Vec<_>>();
+        let q = query(&params("table=*"), &c, now).unwrap();
+        assert_eq!(
+            names(&q),
+            ["changes_per_minute", "files_rewritten", "commit_seconds"]
+        );
+        let q = query(
+            &params("pipeline=orders&table=*&series=changes_per_minute"),
+            &c,
+            now,
+        )
+        .unwrap();
+        assert_eq!(names(&q), ["changes_per_minute"]);
     }
 
     #[test]
@@ -621,6 +635,12 @@ mod tests {
             ("step=0", 400, "step"),
             ("limit=3", 400, "unknown parameter"),
             ("node=a&node=b", 400, "given twice"),
+            ("node=a&table=*", 400, "node is asked alone"),
+            (
+                "table=*&series=lag_seconds",
+                400,
+                "no series \"lag_seconds\" of a table",
+            ),
         ] {
             let f = query(&params(q), &c, now).unwrap_err();
             assert_eq!(f.code.as_u16(), code, "{q}");
@@ -759,6 +779,52 @@ mod tests {
         assert_eq!(v["series"][0]["points"], json!([]));
     }
 
+    /// `table=*`: each table's series of every pipeline asked, in one read of the pipelines'
+    /// chunks, each named by its pipeline and its table as the API names it.
+    #[tokio::test]
+    async fn every_table_s_series_are_read_at_once() {
+        let (addr, lone, _dir) = served("http://127.0.0.1:1", open()).await;
+        let now = Utc::now();
+        let hour = now.duration_trunc(TimeDelta::hours(1)).unwrap();
+        let t = now - TimeDelta::seconds(30);
+        let hour = if t < hour {
+            hour - TimeDelta::hours(1)
+        } else {
+            hour
+        };
+        let offset = u16::try_from((t - hour).num_seconds()).unwrap();
+        let mut p = chunk(ChartScope::Pipeline("orders".into()), hour, "e1");
+        p.series.insert("lag_seconds".into(), pts(&[(offset, 3.0)]));
+        for (table, n) in [("public.orders", 120.0), ("public.items", 7.0)] {
+            p.tables.insert(
+                table.into(),
+                [("changes_per_minute".to_owned(), pts(&[(offset, n)]))].into(),
+            );
+        }
+        written(&lone.node.charts, vec![p]).await;
+        let (code, v) = json_of(addr, "GET", "/v1/history?table=*&series=changes_per_minute").await;
+        assert_eq!(code, 200, "{v}");
+        let got: Vec<(&str, &str, f64)> = v["series"]
+            .as_array()
+            .unwrap()
+            .iter()
+            .map(|s| {
+                (
+                    s["pipeline"].as_str().unwrap(),
+                    s["table"].as_str().unwrap(),
+                    s["points"][0][1].as_f64().unwrap(),
+                )
+            })
+            .collect();
+        assert_eq!(
+            got,
+            [
+                ("orders", "public.items", 7.0),
+                ("orders", "public.orders", 120.0)
+            ]
+        );
+    }
+
     /// Past the retention nothing is shown, though storage still holds the day: the history's
     /// start is `kept_since`, and the range before it is Prometheus's.
     #[tokio::test]
````

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p data-avalanche-api --lib history`
Expected: 3 failed, 7 passed: `a_query_names_what_it_asks_and_its_step` and
`every_table_s_series_are_read_at_once` (`table is asked of one pipeline`, a 400),
`a_query_that_isn_t_one_is_refused` (`table=*&series=lag_seconds` is refused for the wrong
reason: `table is asked of one pipeline`).

- [ ] **Step 3: Implement**

`Asked::Tables` from `table=*` (before the one-table arm), its scope the table's;
`pipelines_chunks` shared with `Asked::Pipelines`; each pipeline's kept tables folded, named by
`api_name`. Then regenerate the API's documents: `DATA_AVALANCHE_BLESS=1 cargo test -p
data-avalanche-api --lib openapi` and `cargo xtask docs`.

`crates/data-avalanche-api/src/history.rs`:

````diff
diff --git a/crates/data-avalanche-api/src/history.rs b/crates/data-avalanche-api/src/history.rs
index dfac6d6f479e8c207f34730a957ad9063043e6bf..a85e7db027150120f68cdf0acfaaee7e7b8d6abe 100644
--- a/crates/data-avalanche-api/src/history.rs
+++ b/crates/data-avalanche-api/src/history.rs
@@ -8,6 +8,7 @@ use axum::http::StatusCode;
 use axum::response::Response;
 use chrono::{DateTime, TimeDelta, Utc};
 use data_avalanche_config::{Pipeline, Prometheus, ResolvedConfig};
+use data_avalanche_core::TableRef;
 use data_avalanche_state::{
     ChartChunk, ChartScope, Fold, SERIES, Series, SeriesScope, StateError, series_of,
 };
@@ -17,7 +18,7 @@ use std::sync::Arc;
 
 use crate::events::time;
 use crate::prometheus::{Outcome, promql};
-use crate::snapshots::{READ_AT_ONCE, named_table};
+use crate::snapshots::{READ_AT_ONCE, named_table, table_name};
 use crate::{Api, Failure, Node, body, starting};
 
 /// The query's parameters, as a page and `curl` write them.
@@ -28,7 +29,7 @@ pub const PARAMETERS: &[(&str, &str)] = &[
     ),
     (
         "table",
-        "a table of the one pipeline asked, as its config key: the table's series",
+        "a table of the one pipeline asked, as its config key: the table's series; `*`, every table of the pipelines asked (every pipeline without `pipeline`)",
     ),
     ("node", "a node's name: the node's series"),
     (
@@ -58,6 +59,8 @@ enum Asked {
     Pipelines(Vec<Pipeline>),
     /// A pipeline's table: as asked (its config key), and as the history keeps it.
     Table(Box<Pipeline>, String, String),
+    /// Every table of the pipelines, as their history keeps them (`table=*`).
+    Tables(Vec<Pipeline>),
     Node(String),
 }
 
@@ -117,6 +120,21 @@ fn query(
                 )
             })
     };
+    // The pipelines `pipeline` names, each once as first asked; every pipeline without it.
+    let pipelines = |ids: Option<&str>| -> Result<Vec<Pipeline>, Failure> {
+        let Some(ids) = ids else {
+            let mut all: Vec<Pipeline> = config.pipelines.values().cloned().collect();
+            all.sort_by(|a, b| a.id.cmp(&b.id));
+            return Ok(all);
+        };
+        let mut ids = list(ids);
+        if ids.is_empty() {
+            return Err(bad("pipeline names a pipeline's id"));
+        }
+        let mut seen = std::collections::BTreeSet::new();
+        ids.retain(|id| seen.insert(id.clone()));
+        ids.iter().map(|id| pipeline(id)).collect()
+    };
     let asked = match (
         given.get("pipeline").copied(),
         given.get("table").copied(),
@@ -127,6 +145,7 @@ fn query(
         }
         (_, _, Some("")) => return Err(bad("node is a node's name")),
         (_, _, Some(node)) => Asked::Node(node.to_owned()),
+        (ids, Some("*"), None) => Asked::Tables(pipelines(ids)?),
         (Some(ids), Some(table), None) => {
             let ids = list(ids);
             let [id] = ids.as_slice() else {
@@ -137,29 +156,11 @@ fn query(
             Asked::Table(Box::new(p), table.to_owned(), t.to_string())
         }
         (None, Some(_), None) => return Err(bad("table is asked of one pipeline")),
-        (Some(ids), None, None) => {
-            let mut ids = list(ids);
-            if ids.is_empty() {
-                return Err(bad("pipeline names a pipeline's id"));
-            }
-            // Each once, as first asked.
-            let mut seen = std::collections::BTreeSet::new();
-            ids.retain(|id| seen.insert(id.clone()));
-            Asked::Pipelines(
-                ids.iter()
-                    .map(|id| pipeline(id))
-                    .collect::<Result<_, _>>()?,
-            )
-        }
-        (None, None, None) => {
-            let mut all: Vec<Pipeline> = config.pipelines.values().cloned().collect();
-            all.sort_by(|a, b| a.id.cmp(&b.id));
-            Asked::Pipelines(all)
-        }
+        (ids, None, None) => Asked::Pipelines(pipelines(ids)?),
     };
     let scope = match asked {
         Asked::Pipelines(_) => SeriesScope::Pipeline,
-        Asked::Table(..) => SeriesScope::Table,
+        Asked::Table(..) | Asked::Tables(_) => SeriesScope::Table,
         Asked::Node(_) => SeriesScope::Node,
     };
     let series: Vec<&'static Series> = match given.get("series") {
@@ -340,24 +341,59 @@ async fn answer(
             fold(json!({ "pipeline": p.id, "table": key }), &c, Some(kept))
         }
         Asked::Pipelines(ps) => {
-            let scopes: Vec<ChartScope> = ps
-                .iter()
-                .map(|p| ChartScope::Pipeline(p.id.clone()))
-                .collect();
-            let until = q.until;
-            let read: Vec<Vec<Arc<ChartChunk>>> = stream::iter(scopes)
-                .map(|scope| chunks(node, scope, from, until, now))
-                .buffered(READ_AT_ONCE)
-                .try_collect()
-                .await?;
+            let read = pipelines_chunks(node, ps, from, q.until, now).await?;
             ps.iter()
                 .zip(read)
                 .flat_map(|(p, c)| fold(json!({ "pipeline": p.id }), &c, None))
                 .collect()
         }
+        Asked::Tables(ps) => {
+            let read = pipelines_chunks(node, ps, from, q.until, now).await?;
+            ps.iter()
+                .zip(read)
+                .flat_map(|(p, c)| {
+                    let kept: std::collections::BTreeSet<&String> =
+                        c.iter().flat_map(|c| c.tables.keys()).collect();
+                    kept.into_iter()
+                        .flat_map(|kept| {
+                            let who = json!({ "pipeline": p.id, "table": api_name(p, kept) });
+                            fold(who, &c, Some(kept.as_str()))
+                        })
+                        .collect::<Vec<_>>()
+                })
+                .collect()
+        }
     })
 }
 
+/// Each pipeline's chunks over `[from, until)`, read [`READ_AT_ONCE`] at a time, in `ps`' order.
+async fn pipelines_chunks(
+    node: &Node,
+    ps: &[Pipeline],
+    from: DateTime<Utc>,
+    until: DateTime<Utc>,
+    now: DateTime<Utc>,
+) -> Result<Vec<Vec<Arc<ChartChunk>>>, StateError> {
+    let scopes: Vec<ChartScope> = ps
+        .iter()
+        .map(|p| ChartScope::Pipeline(p.id.clone()))
+        .collect();
+    stream::iter(scopes)
+        .map(|scope| chunks(node, scope, from, until, now))
+        .buffered(READ_AT_ONCE)
+        .try_collect()
+        .await
+}
+
+/// A table the history keeps as `schema.table`, named as the API names it: MySQL's without its
+/// database.
+fn api_name(p: &Pipeline, kept: &str) -> String {
+    match kept.split_once('.') {
+        Some((schema, name)) => table_name(p, &TableRef::new(schema, name)),
+        None => kept.to_owned(),
+    }
+}
+
 pub(crate) async fn read(State(api): State<Api>, RawQuery(raw): RawQuery) -> Response {
     let Some(node) = api.node.get() else {
         return starting();
````

- [ ] **Step 4: Run the tests and the gates**

Run `cargo test -p data-avalanche-api --lib`: 241 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

and `cargo xtask docs --check`.

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A crates/data-avalanche-api/openapi.json crates/data-avalanche-api/src/history.rs docs/public/openapi.json docs/src/content/docs/reference/api.md
git commit -m "feat(api): GET /v1/history?table=* reads every table's series of the pipelines asked at once"
```

---

### Task 2: The model's job and table, the pipelines not read; one row navigation and one stylesheet for every list (`ui/src/model`, `ui/src/lib/lists.ts`)

**Files:**
- Modify: `ui/src/app.css`
- Modify: `ui/src/cluster/Cluster.svelte`
- Create: `ui/src/lib/lists.test.ts`
- Create: `ui/src/lib/lists.ts`
- Modify: `ui/src/model/facts.ts`
- Modify: `ui/src/model/fixtures.ts`
- Modify: `ui/src/model/model.svelte.ts`
- Modify: `ui/src/model/model.test.ts`
- Modify: `ui/src/model/types.ts`
- Modify: `ui/src/nodes/Node.svelte`
- Modify: `ui/src/pipelines/List.svelte`
- Modify: `ui/src/pipelines/detail.ts`
- Modify: `ui/src/pipelines/fixtures.ts`
- Modify: `ui/src/pipelines/page.svelte.ts`

**Interfaces:**
- Consumes: M16a's `Model`, `PipelineItem`, the pipeline list's row handling; M13c's and
  M13d's answers (`GET /v1/snapshots`' `unreadable`, `GET /v1/tables`' `unreachable`).
- Produces (D-M16c.2): `types.ts`'s `Unreachable`, `JobStatus`, `JobTable`, `Job` (with `tables`,
  `rate`, `requested_by`, `requested_role`, `note`, `truncate`, `cancel`, `retry_of`; `JobDetail`
  gone), `Series.table?`, `Column`, `TableJob`, `TableDetail`; `Facts.jobsUnreadable`,
  `Facts.tablesUnreachable: Unreachable[]`; `fixtures.ts`'s `jobTable(table, over?)`,
  `job(over?)`; `lib/lists.ts`'s `rowsNav(go: (to: string) => void)` (a Svelte attachment);
  `app.css`'s shared list, chip, panel and notice styles.

- [ ] **Step 1: Write the failing tests**

The model keeps the pipelines whose jobs or tables couldn't be read; `rowsNav` opens a
row from a click anywhere but its links, buttons and fields, and moves with ↑ and ↓.

`ui/src/lib/lists.test.ts`:

````diff
diff --git a/ui/src/lib/lists.test.ts b/ui/src/lib/lists.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..444f83103c4bc79382972c0c623a0f7d7079d074
--- /dev/null
+++ b/ui/src/lib/lists.test.ts
@@ -0,0 +1,41 @@
+import { describe, expect, it } from 'vitest';
+import { rowsNav } from './lists';
+
+/** A list of `ids`, each row's link its first cell's, a button in its last. */
+function list(ids: string[]): HTMLTableElement {
+  const table = document.createElement('table');
+  table.innerHTML = `<tbody>${ids
+    .map((id) => `<tr><td><a class="open" href="/ui/tables/${id}">${id}</a></td><td>text</td><td><button type="button">act</button></td></tr>`)
+    .join('')}</tbody>`;
+  document.body.replaceChildren(table);
+  return table;
+}
+
+describe("a list's rows", () => {
+  it('open from a click anywhere on them but their links, buttons and fields', () => {
+    const table = list(['orders-pg/public.orders', 'crm-pg/crm.contacts']);
+    const went: string[] = [];
+    const stop = rowsNav((to) => went.push(to))(table);
+    (table.querySelectorAll('tbody tr')[1].querySelector('td:nth-child(2)') as HTMLElement).click();
+    (table.querySelector('button') as HTMLButtonElement).click();
+    expect(went).toEqual(['/ui/tables/crm-pg/crm.contacts']);
+    stop();
+    (table.querySelector('td:nth-child(2)') as HTMLElement).click();
+    expect(went).toHaveLength(1);
+  });
+
+  it('move with ↑ and ↓, from the first row when none has the focus', () => {
+    const table = list(['a', 'b', 'c']);
+    rowsNav(() => {})(table);
+    const links = table.querySelectorAll<HTMLAnchorElement>('a.open');
+    table.dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true }));
+    expect(document.activeElement).toBe(links[0]);
+    links[0].dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true }));
+    links[1].dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true }));
+    expect(document.activeElement).toBe(links[2]);
+    links[2].dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true }));
+    expect(document.activeElement).toBe(links[2]);
+    links[2].dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowUp', bubbles: true }));
+    expect(document.activeElement).toBe(links[1]);
+  });
+});
````

`ui/src/model/model.test.ts`:

````diff
diff --git a/ui/src/model/model.test.ts b/ui/src/model/model.test.ts
index 0059bb1ce6df2aef3c8449f4741e6f7180c8ca0c..41615d943f22fa198b41bd03fd1662b6eb047946 100644
--- a/ui/src/model/model.test.ts
+++ b/ui/src/model/model.test.ts
@@ -73,6 +73,26 @@ describe("the console's model", () => {
     expect(later.read.pipelines.error).toBeNull();
   });
 
+  it("keeps the pipelines whose tables or jobs couldn't be read, with why", async () => {
+    const o = new Model(
+      api({
+        ...READS,
+        '/v1/tables': {
+          as_of: iso(NOW),
+          tables: facts().tables,
+          unreachable: [{ pipeline: 'inventory', code: 503, error: "n3 doesn't answer", node: 'n3' }],
+        },
+        '/v1/snapshots': { jobs: facts().jobs, unreadable: [{ pipeline: 'customers', error: 'the state location: down' }] },
+      }),
+    );
+    await o.load(['tables', 'jobs']);
+    expect(o.facts.tablesUnreachable).toEqual([{ pipeline: 'inventory', code: 503, error: "n3 doesn't answer", node: 'n3' }]);
+    expect(o.facts.jobsUnreadable).toEqual([{ pipeline: 'customers', error: 'the state location: down' }]);
+    // Each job as the server lists it: who asked, why, and each table's progress.
+    expect(o.facts.jobs[0].tables[0].lake).toBe('as_before');
+    expect(o.facts.jobs[0].requested_by).toBe('Oleksii');
+  });
+
   it("follows the stream: the newest owner's figures, a state, the lag's last hour", () => {
     const o = new Model(api({}));
     o.facts = facts();
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 1 failed, 212 passed, and `lib/lists.test.ts` can't load (`./lists` isn't there):
`model.test.ts`'s `keeps the pipelines whose tables or jobs couldn't be read, with why`.

- [ ] **Step 3: Implement**

The types and builders; the model's two lists; `rowsNav` (the pipeline list's handler,
moved), which `pipelines/List.svelte` now attaches; the styles the Cluster's and a node's pages
copied go to `app.css`.

`ui/src/app.css`:

````diff
diff --git a/ui/src/app.css b/ui/src/app.css
index 50e3def3db3dcc6b0cb4949791e676ddcc7c8139..cb9eae5e001c75a3f775529bdd5cc9b89a415f99 100644
--- a/ui/src/app.css
+++ b/ui/src/app.css
@@ -79,3 +79,86 @@ button {
   border-radius: 6px;
   background: var(--orange-bg);
 }
+
+/* What every page draws alike: a panel, a notice, a state's chip, a list's filters, and what
+   the live updates stopped for (as of the last one). A page's own rule outranks these. */
+.panel {
+  background: var(--bg-panel);
+  border: 1px solid var(--border);
+  border-radius: 8px;
+  padding: 10px 12px;
+  margin-bottom: 12px;
+}
+
+.panel h3 {
+  margin: 0 0 8px;
+  font-size: 14px;
+}
+
+.notice {
+  padding: 6px 10px;
+  border-radius: 6px;
+  background: var(--grey-bg);
+  margin: 0 0 10px;
+}
+
+.notice.failing {
+  background: var(--orange-bg);
+}
+
+.stale {
+  opacity: 0.55;
+}
+
+.chip {
+  font-size: 12px;
+  font-weight: normal;
+  padding: 1px 8px;
+  border-radius: 10px;
+  background: var(--grey-bg);
+}
+
+.chip.green {
+  background: var(--green-bg);
+}
+
+.chip.orange {
+  background: var(--orange-bg);
+}
+
+.chip.yellow {
+  background: var(--yellow-bg);
+}
+
+.chip.red {
+  background: var(--red-bg);
+}
+
+.chips {
+  display: flex;
+  flex-wrap: wrap;
+  gap: 6px;
+  margin-bottom: 8px;
+}
+
+.chips a {
+  padding: 2px 10px;
+  border: 1px solid var(--border);
+  border-radius: 12px;
+  color: var(--text-2);
+  text-decoration: none;
+}
+
+.chips a[aria-current='true'] {
+  color: var(--text);
+  border-color: var(--accent);
+  font-weight: 600;
+}
+
+.filters {
+  display: flex;
+  gap: 12px;
+  align-items: center;
+  margin-bottom: 8px;
+  color: var(--text-2);
+}
````

`ui/src/cluster/Cluster.svelte`:

````diff
diff --git a/ui/src/cluster/Cluster.svelte b/ui/src/cluster/Cluster.svelte
index 30ce96aa413b1befe6561769c468390ad6fc51c3..63eadebc19b18c39d8cf921f096670c2cdb148db 100644
--- a/ui/src/cluster/Cluster.svelte
+++ b/ui/src/cluster/Cluster.svelte
@@ -161,29 +161,6 @@
 {/if}
 
 <style>
-  .notice {
-    padding: 6px 10px;
-    border-radius: 6px;
-    background: var(--grey-bg);
-    margin: 0 0 10px;
-  }
-  .notice.failing {
-    background: var(--orange-bg);
-  }
-  .stale {
-    opacity: 0.55;
-  }
-  .panel {
-    background: var(--bg-panel);
-    border: 1px solid var(--border);
-    border-radius: 8px;
-    padding: 10px 12px;
-    margin: 12px 0;
-  }
-  .panel h3 {
-    margin: 0 0 8px;
-    font-size: 14px;
-  }
   table {
     width: 100%;
     border-collapse: collapse;
````

`ui/src/lib/lists.ts`:

````diff
diff --git a/ui/src/lib/lists.ts b/ui/src/lib/lists.ts
new file mode 100644
index 0000000000000000000000000000000000000000..b3f0267c650bb4749dac10f49759be64f1b35ba3
--- /dev/null
+++ b/ui/src/lib/lists.ts
@@ -0,0 +1,38 @@
+// A list's rows as links (Admin_Console §4): a click anywhere on a row opens its object's page;
+// ↑ and ↓ move between rows, Enter opens one. Each row's link is its `a.open`.
+
+/**
+ * The attachment that makes a table's rows act as links: `{@attach rowsNav((to) => router.go(to))}`.
+ * A click on a row's own link, button, field or label is left to it.
+ */
+export function rowsNav(go: (to: string) => void): (table: HTMLTableElement) => () => void {
+  return (table) => {
+    const link = (tr: Element | null | undefined) => tr?.querySelector<HTMLAnchorElement>('a.open') ?? null;
+    const click = (e: MouseEvent) => {
+      const t = e.target as Element;
+      if (t.closest('a, button, input, label, select, textarea') !== null) return;
+      const a = link(t.closest('tbody tr'));
+      if (a !== null) go(a.pathname + a.search);
+    };
+    const keys = (e: KeyboardEvent) => {
+      if (e.key !== 'ArrowDown' && e.key !== 'ArrowUp') return;
+      const tr = (document.activeElement as Element | null)?.closest('tbody tr');
+      const next =
+        tr === null || tr === undefined
+          ? table.querySelector('tbody tr')
+          : e.key === 'ArrowDown'
+            ? tr.nextElementSibling
+            : tr.previousElementSibling;
+      const a = link(next);
+      if (a === null) return;
+      e.preventDefault();
+      a.focus();
+    };
+    table.addEventListener('click', click);
+    table.addEventListener('keydown', keys);
+    return () => {
+      table.removeEventListener('click', click);
+      table.removeEventListener('keydown', keys);
+    };
+  };
+}
````

`ui/src/model/facts.ts`:

````diff
diff --git a/ui/src/model/facts.ts b/ui/src/model/facts.ts
index 5b41742389a8999005fdb81a9950eada834e93dd..93133df8a723ce929649f40de2008a4fd49efa89 100644
--- a/ui/src/model/facts.ts
+++ b/ui/src/model/facts.ts
@@ -14,6 +14,7 @@ import type {
   SinkAt,
   SourceAt,
   TableItem,
+  Unreachable,
 } from './types';
 
 export interface Facts {
@@ -21,8 +22,12 @@ export interface Facts {
   cluster: ClusterStatus | null;
   config: ConfigNodes | null;
   jobs: Job[];
+  /** The pipelines whose jobs couldn't be read, and why. */
+  jobsUnreadable: { pipeline: string; error: string }[];
   /** Every pipeline's tables, as `GET /v1/tables` read them. */
   tables: TableItem[];
+  /** The pipelines whose holder couldn't be asked for their tables: only their halts are listed. */
+  tablesUnreachable: Unreachable[];
   /** Each pipeline's live figures, from the node that runs it. */
   figures: Record<string, Figures>;
   /** Each pipeline's lag over the last hour: `[unix seconds, seconds]`, oldest first. */
@@ -53,7 +58,9 @@ export function empty(): Facts {
     cluster: null,
     config: null,
     jobs: [],
+    jobsUnreadable: [],
     tables: [],
+    tablesUnreachable: [],
     figures: {},
     lag: {},
     events: [],
````

`ui/src/model/fixtures.ts`:

````diff
diff --git a/ui/src/model/fixtures.ts b/ui/src/model/fixtures.ts
index c01129cf7b9d1b9cfa51be4223eb459f142a2cc1..a18fa2eaa09154fb19b4b8bd3685d80989bfff69 100644
--- a/ui/src/model/fixtures.ts
+++ b/ui/src/model/fixtures.ts
@@ -1,7 +1,7 @@
 // The tests' cluster: mockup 01's, in the API's shapes.
 
 import type { Facts } from './facts';
-import type { Actual, ClusterStatus, Desired, EventItem, Figures, NodeFigures, PipelineItem, SourceAt, TableItem } from './types';
+import type { Actual, ClusterStatus, Desired, EventItem, Figures, Job, JobTable, NodeFigures, PipelineItem, SourceAt, TableItem } from './types';
 
 export const NOW = Date.UTC(2026, 10, 25, 14, 2, 0);
 const MIN = 60_000;
@@ -21,6 +21,44 @@ export function figures(over: Partial<Figures> & Pick<Figures, 'id' | 'node'>):
   };
 }
 
+/** A job's table: queued, nothing copied, its rows as they were for lake readers. */
+export function jobTable(table: string, over: Partial<JobTable> = {}): JobTable {
+  return {
+    table,
+    status: 'queued',
+    rows_done: 0,
+    estimate: null,
+    started_at: null,
+    ended_at: null,
+    from_halt: null,
+    lake: 'as_before',
+    error: null,
+    ...over,
+  };
+}
+
+/** A job of orders-pg asked an hour ago by Oleksii, one table, nothing more said. */
+export function job(over: Partial<Job> & Pick<Job, 'job_id' | 'status'>): Job {
+  return {
+    pipeline: 'orders-pg',
+    tables: [jobTable('public.order_items')],
+    rows_done: 0,
+    estimate: null,
+    rate: null,
+    eta_seconds: null,
+    requested_at: iso(NOW - 60 * MIN),
+    requested_by: 'Oleksii',
+    requested_role: 'operator',
+    note: null,
+    retry_of: null,
+    truncate: false,
+    cancel: null,
+    finished_at: null,
+    error: null,
+    ...over,
+  };
+}
+
 export function event(over: Partial<EventItem> & Pick<EventItem, 'kind' | 'at'>): EventItem {
   return { key: `${over.at}-${over.kind}`, node: 'n1', severity: 'info', text: over.kind, ...over };
 }
@@ -160,9 +198,38 @@ export function facts(): Facts {
       ],
     },
     jobs: [
-      { job_id: 'customers~019ab5d07c3a7d5e8f0a1b2c3d4e5f60', pipeline: 'customers', status: 'running', rows_done: 62, estimate: 100, eta_seconds: 420, requested_at: iso(NOW - 20 * MIN), finished_at: null, error: null },
-      { job_id: 'billing-mysql~019ab4f25b1e7f40a3c2d1e0f9a8b7c6', pipeline: 'billing-mysql', status: 'failed', rows_done: 10, estimate: 50, eta_seconds: null, requested_at: iso(NOW - 200 * MIN), finished_at: iso(NOW - 180 * MIN), error: 'the source connection was lost' },
+      job({
+        job_id: 'customers~019ab5d07c3a7d5e8f0a1b2c3d4e5f60',
+        pipeline: 'customers',
+        status: 'running',
+        tables: [jobTable('public.customers', { status: 'running', rows_done: 62, estimate: 100, started_at: iso(NOW - 19 * MIN) })],
+        rows_done: 62,
+        estimate: 100,
+        eta_seconds: 420,
+        requested_at: iso(NOW - 20 * MIN),
+      }),
+      job({
+        job_id: 'billing-mysql~019ab4f25b1e7f40a3c2d1e0f9a8b7c6',
+        pipeline: 'billing-mysql',
+        status: 'failed',
+        tables: [
+          jobTable('invoices', {
+            status: 'failed',
+            rows_done: 10,
+            estimate: 50,
+            started_at: iso(NOW - 199 * MIN),
+            ended_at: iso(NOW - 180 * MIN),
+            error: 'the source connection was lost',
+          }),
+        ],
+        rows_done: 10,
+        estimate: 50,
+        requested_at: iso(NOW - 200 * MIN),
+        finished_at: iso(NOW - 180 * MIN),
+        error: 'the source connection was lost',
+      }),
     ],
+    jobsUnreadable: [],
     tables: [
       refunds,
       orders,
@@ -170,6 +237,7 @@ export function facts(): Facts {
       table('inventory', 'public.items', { last_commit: iso(NOW - 120 * MIN) }),
       table('customers', 'public.customers', { state: 'snapshot', snapshot: { rows_done: 62, waiting: false }, last_commit: iso(NOW - 12_000) }),
     ],
+    tablesUnreachable: [],
     figures: {
       'billing-mysql': figures({
         id: 'billing-mysql',
````

`ui/src/model/model.svelte.ts`:

````diff
diff --git a/ui/src/model/model.svelte.ts b/ui/src/model/model.svelte.ts
index 79f024d412f9ee2eb7835ec224fd8e823190eff7..f642c28945a6b771fc6222a84a9ba9a21b7020f5 100644
--- a/ui/src/model/model.svelte.ts
+++ b/ui/src/model/model.svelte.ts
@@ -252,12 +252,18 @@ export class Model {
         case 'config':
           f.config = await this.#api.get<ConfigNodes>('/v1/config/nodes');
           break;
-        case 'jobs':
-          f.jobs = (await this.#api.get<{ jobs: Job[] }>('/v1/snapshots')).jobs;
+        case 'jobs': {
+          const read = await this.#api.get<{ jobs: Job[]; unreadable: Facts['jobsUnreadable'] }>('/v1/snapshots');
+          f.jobs = read.jobs;
+          f.jobsUnreadable = read.unreadable;
           break;
-        case 'tables':
-          f.tables = (await this.#api.get<Tables>('/v1/tables')).tables;
+        }
+        case 'tables': {
+          const read = await this.#api.get<Tables>('/v1/tables');
+          f.tables = read.tables;
+          f.tablesUnreachable = read.unreachable;
           break;
+        }
         case 'events':
           f.events = (
             await this.#api.get<{ events: EventItem[] }>(`/v1/events?limit=${EVENTS_READ}`)
````

`ui/src/model/types.ts`:

````diff
diff --git a/ui/src/model/types.ts b/ui/src/model/types.ts
index 99e84387aa5149fa38dd5eb03ae6a318774ead7c..160c62cbf5f8ec179c858a7224f175021e63bf6c 100644
--- a/ui/src/model/types.ts
+++ b/ui/src/model/types.ts
@@ -116,38 +116,63 @@ export interface TableItem {
   stale: boolean;
 }
 
+/** A pipeline whose holder couldn't be asked for its tables: its halted ones come from storage. */
+export interface Unreachable {
+  pipeline: string;
+  error: string;
+  code?: number;
+  /** The holder asked, `null` when none is known. */
+  node?: string | null;
+}
+
 /** `GET /v1/tables`. */
 export interface Tables {
   as_of: string;
   tables: TableItem[];
-  unreachable: { pipeline: string; error?: string }[];
+  unreachable: Unreachable[];
+}
+
+export type JobStatus = 'queued' | 'running' | 'cancelling' | 'completed' | 'failed' | 'cancelled';
+
+/** A job's table: its copy's progress, and what lake readers see of it. */
+export interface JobTable {
+  table: string;
+  status: 'queued' | 'running' | 'completed' | 'failed' | 'cancelled';
+  rows_done: number;
+  /** The source's row estimate. */
+  estimate: number | null;
+  started_at: string | null;
+  ended_at: string | null;
+  /** The halt the job brings it back from. */
+  from_halt: string | null;
+  lake: 'complete' | 'partial' | 'empty' | 'as_before';
+  error: string | null;
 }
 
-/** A snapshot job, as `GET /v1/snapshots` lists it. */
+/** A snapshot job, as `GET /v1/snapshots` and `GET /v1/snapshots/{job_id}` show it. */
 export interface Job {
   /** `<pipeline>~<uuid>`. */
   job_id: string;
   pipeline: string;
-  status: 'queued' | 'running' | 'cancelling' | 'completed' | 'failed' | 'cancelled';
+  status: JobStatus;
+  tables: JobTable[];
   rows_done: number;
+  /** Every table's estimate summed; `null` while one has none. */
   estimate: number | null;
+  /** Rows a second, observed, once it has run a minute. */
+  rate: number | null;
   /** Seconds left at the observed rate, `null` until there is one. */
   eta_seconds: number | null;
   requested_at: string;
-  finished_at: string | null;
-  error: string | null;
-}
-
-/** A snapshot job as a pipeline's page shows it: who asked, why, and each table's progress. */
-export interface JobDetail extends Job {
-  tables: { table: string; status: string; rows_done: number; estimate: number | null }[];
-  /** Rows a second, observed. */
-  rate: number | null;
   requested_by: string;
   requested_role: string | null;
   note: string | null;
+  /** The job it retries. */
+  retry_of: string | null;
   truncate: boolean;
   cancel: { by: string; role: string | null; at: string; note: string | null } | null;
+  finished_at: string | null;
+  error: string | null;
 }
 
 /** PostgreSQL's source detail; MySQL's has no slot. */
@@ -207,6 +232,8 @@ export interface EventItem {
 export interface Series {
   name: string;
   pipeline?: string;
+  /** A table's series: the table, as its config key. */
+  table?: string;
   node?: string;
   points: [number, number][];
 }
@@ -301,3 +328,56 @@ export interface PrometheusStatus {
   at?: string;
   error?: string | null;
 }
+
+/** A table's column at the source against Delta's. */
+export interface Column {
+  name: string;
+  /** Its type at the source; `null` for a column only Delta has. */
+  source: string | null;
+  /** Its type in Delta; `null` when Delta hasn't it. */
+  delta: string | null;
+  /** A key column. */
+  key: boolean;
+  /** `kept`; `not_in_delta`; `soft_dropped` (gone from the source, kept and written NULL); `lineage`;
+   * `unknown` while Delta's can't be read. */
+  state: 'kept' | 'not_in_delta' | 'soft_dropped' | 'lineage' | 'unknown';
+}
+
+/** A job that copied the table, and how its copy went. */
+export interface TableJob {
+  job_id: string;
+  status: JobStatus;
+  requested_at: string;
+  requested_by: string;
+  note: string | null;
+  truncate: boolean;
+  table: Pick<JobTable, 'status' | 'rows_done' | 'started_at' | 'ended_at' | 'lake'>;
+}
+
+/** `GET /v1/pipelines/{id}/tables/{table}`. */
+export interface TableDetail {
+  pipeline: string;
+  table: string;
+  as_of: string;
+  /** The node that runs the pipeline; `null` when it couldn't be asked. */
+  node: string | null;
+  /** The worker's figures of it; `null` without a worker, or when its node couldn't be asked. */
+  live: Omit<TableItem, 'pipeline'> | null;
+  live_error: { code?: number; error: string; node?: string | null } | null;
+  /** Its recorded halt; `copy` for a halt a job's copy caused. */
+  halt: { code: string; detail: string; at: string; since: string | null; copy: boolean } | null;
+  /** The Delta table, read on request (kept 30 s); `null` when there is none, or it couldn't be read. */
+  delta: {
+    location: string | null;
+    version: number;
+    files: number | null;
+    bytes: number | null;
+    /** `null` unless every data file records its count. */
+    rows: number | null;
+    read_at: string;
+  } | null;
+  delta_error: string | null;
+  columns: Column[];
+  /** The jobs that copied it, newest first. */
+  jobs: TableJob[];
+}
````

`ui/src/nodes/Node.svelte`:

````diff
diff --git a/ui/src/nodes/Node.svelte b/ui/src/nodes/Node.svelte
index 84f6d6a98b4b8224368d727618469fc3d272e0df..c25d1e9e2cea981c5dfdeab6e068eb6e16890347 100644
--- a/ui/src/nodes/Node.svelte
+++ b/ui/src/nodes/Node.svelte
@@ -232,28 +232,6 @@
   .destructive {
     color: var(--red);
   }
-  .notice {
-    padding: 6px 10px;
-    border-radius: 6px;
-    background: var(--grey-bg);
-  }
-  .notice.failing {
-    background: var(--orange-bg);
-  }
-  .stale {
-    opacity: 0.55;
-  }
-  .panel {
-    background: var(--bg-panel);
-    border: 1px solid var(--border);
-    border-radius: 8px;
-    padding: 10px 12px;
-    margin-bottom: 12px;
-  }
-  .panel h3 {
-    margin: 0 0 8px;
-    font-size: 14px;
-  }
   .three {
     display: grid;
     grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
@@ -314,20 +292,4 @@
     min-width: 80px;
     font-variant-numeric: tabular-nums;
   }
-  .chip {
-    font-size: 12px;
-    font-weight: normal;
-    padding: 1px 8px;
-    border-radius: 10px;
-    background: var(--grey-bg);
-  }
-  .chip.green {
-    background: var(--green-bg);
-  }
-  .chip.orange {
-    background: var(--orange-bg);
-  }
-  .chip.red {
-    background: var(--red-bg);
-  }
 </style>
````

`ui/src/pipelines/List.svelte`:

````diff
diff --git a/ui/src/pipelines/List.svelte b/ui/src/pipelines/List.svelte
index 29e47edacd91f0bea11f67c297aa38525d2cef8d..ed9502a058353d38f4cd6a382e96b455443c85d8 100644
--- a/ui/src/pipelines/List.svelte
+++ b/ui/src/pipelines/List.svelte
@@ -16,6 +16,7 @@
   } from '../lib/actions';
   import Dialog from '../lib/Dialog.svelte';
   import { ago } from '../lib/format';
+  import { rowsNav } from '../lib/lists';
   import { failingNotice, failures, staleNotice } from '../lib/notices';
   import type { Router } from '../lib/router.svelte';
   import { formatValue } from '../lib/series';
@@ -87,37 +88,6 @@
       : [...selected, ...ids.filter((id) => !selected.includes(id))];
   }
 
-  /** The rows' keys and clicks: a click anywhere on a row opens it; ↑/↓ move between rows. */
-  function rowsNav(table: HTMLTableElement) {
-    const link = (tr: Element | null | undefined) => tr?.querySelector<HTMLAnchorElement>('a.open') ?? null;
-    const click = (e: MouseEvent) => {
-      const t = e.target as Element;
-      if (t.closest('a, button, input, label') !== null) return;
-      const a = link(t.closest('tbody tr'));
-      if (a !== null) router.go(a.pathname);
-    };
-    const keys = (e: KeyboardEvent) => {
-      if (e.key !== 'ArrowDown' && e.key !== 'ArrowUp') return;
-      const tr = (document.activeElement as Element | null)?.closest('tbody tr');
-      const next =
-        tr === null || tr === undefined
-          ? table.querySelector('tbody tr')
-          : e.key === 'ArrowDown'
-            ? tr.nextElementSibling
-            : tr.previousElementSibling;
-      const a = link(next);
-      if (a === null) return;
-      e.preventDefault();
-      a.focus();
-    };
-    table.addEventListener('click', click);
-    table.addEventListener('keydown', keys);
-    return () => {
-      table.removeEventListener('click', click);
-      table.removeEventListener('keydown', keys);
-    };
-  }
-
   function lines(v: Verb, takes: ListRow[], not: ListRow[]): string[] {
     const out = [takes.map((r) => `${r.id} on ${r.node ?? 'no node'}`).join(' · '), ACTIONS[v].each];
     if (v === 'restart') {
@@ -239,7 +209,7 @@
   </div>
 {/if}
 
-<table class:stale {@attach rowsNav}>
+<table class:stale {@attach rowsNav((to) => router.go(to))}>
   <thead>
     <tr>
       {#if can}
````

`ui/src/pipelines/detail.ts`:

````diff
diff --git a/ui/src/pipelines/detail.ts b/ui/src/pipelines/detail.ts
index 0c969c15fc4e991020ad9c234a4e2112daad0f1f..ecea05e6d32b119e9d0302983371bf449147dd4a 100644
--- a/ui/src/pipelines/detail.ts
+++ b/ui/src/pipelines/detail.ts
@@ -5,7 +5,7 @@ import { ago, bytes, clock, duration } from '../lib/format';
 import type { PartRead } from '../lib/notices';
 import { compact, formatValue, type Mark } from '../lib/series';
 import { at, route } from '../model/facts';
-import type { ClusterStatus, EventItem, Figures, JobDetail, PipelineDetail, PipelineItem } from '../model/types';
+import type { ClusterStatus, EventItem, Figures, Job, PipelineDetail, PipelineItem } from '../model/types';
 import { shortJob, walPast } from '../overview/attention';
 import type { Tone } from '../overview/derive';
 
@@ -196,7 +196,7 @@ export interface Snapshot {
 const jobHref = (id: string) => `/ui/snapshots/${encodeURIComponent(id)}`;
 
 /** The running (or queued) job with its progress, and the three ended last. */
-export function snapshotPanel(jobs: JobDetail[], now: number): Snapshot {
+export function snapshotPanel(jobs: Job[], now: number): Snapshot {
   const newest = [...jobs].sort((a, b) => (at(b.requested_at) ?? 0) - (at(a.requested_at) ?? 0));
   const open = newest.find((j) => j.finished_at === null);
   let current: Snapshot['current'] = null;
````

`ui/src/pipelines/fixtures.ts`:

````diff
diff --git a/ui/src/pipelines/fixtures.ts b/ui/src/pipelines/fixtures.ts
index e08395dac57c9b0a60f391c2f8e11e00ef5a755b..9bb4e4d05bc323f158c4c2ba0f9b0b93231933af 100644
--- a/ui/src/pipelines/fixtures.ts
+++ b/ui/src/pipelines/fixtures.ts
@@ -1,7 +1,9 @@
 // The tests' pipeline page: mockup 06's orders-pg, in the API's shapes.
 
-import { event, facts, iso, NOW } from '../model/fixtures';
-import type { EventItem, Figures, JobDetail, PipelineDetail } from '../model/types';
+import { event, facts, iso, job, NOW } from '../model/fixtures';
+import type { EventItem, Figures, Job, PipelineDetail } from '../model/types';
+
+export { job };
 
 const MIN = 60_000;
 
@@ -41,27 +43,7 @@ export function liveFigures(): Figures {
   };
 }
 
-export function job(over: Partial<JobDetail> & Pick<JobDetail, 'job_id' | 'status'>): JobDetail {
-  return {
-    pipeline: 'orders-pg',
-    rows_done: 0,
-    estimate: null,
-    eta_seconds: null,
-    requested_at: iso(NOW - 60 * MIN),
-    finished_at: null,
-    error: null,
-    tables: [{ table: 'public.order_items', status: 'copying', rows_done: 0, estimate: null }],
-    rate: null,
-    requested_by: 'Oleksii',
-    requested_role: 'operator',
-    note: null,
-    truncate: false,
-    cancel: null,
-    ...over,
-  };
-}
-
-export function jobs(): JobDetail[] {
+export function jobs(): Job[] {
   return [
     job({ job_id: 'orders-pg~019aa0a1b2c37d5e8f0a1b2c3d4e5f60', status: 'completed', requested_at: iso(NOW - 3 * 86_400_000), finished_at: iso(NOW - 2 * 86_400_000) }),
     job({
````

`ui/src/pipelines/page.svelte.ts`:

````diff
diff --git a/ui/src/pipelines/page.svelte.ts b/ui/src/pipelines/page.svelte.ts
index 0c26b1c395d3c9e47e65e096441da18667991762..5a2bb0626dcd8459998dbcae36aed6a8942ae584 100644
--- a/ui/src/pipelines/page.svelte.ts
+++ b/ui/src/pipelines/page.svelte.ts
@@ -5,7 +5,7 @@
 import { HttpError, type Client } from '../lib/api';
 import type { Live } from '../lib/live.svelte';
 import { REREAD_AFTER_MS, type PipelineMsg, type Read } from '../model/model.svelte';
-import type { EventItem, Figures, JobDetail, PipelineDetail } from '../model/types';
+import type { EventItem, Figures, Job, PipelineDetail } from '../model/types';
 import { ACTIVITY_READ } from './detail';
 import { LagHistory } from './lag.svelte';
 
@@ -33,7 +33,7 @@ export class PipelinePage {
   readonly id: string;
   detail = $state<PipelineDetail | null>(null);
   figures = $state<Figures | null>(null);
-  jobs = $state<JobDetail[]>([]);
+  jobs = $state<Job[]>([]);
   /** The newest events about it, newest first. */
   events = $state<EventItem[]>([]);
   read = $state<Record<PagePart, Read>>(
@@ -131,7 +131,7 @@ export class PipelinePage {
           this.figuresMsg(await this.#api.get<Figures>(`${this.#path}/live`));
           break;
         case 'jobs':
-          this.jobs = (await this.#api.get<{ jobs: JobDetail[] }>(`${this.#path}/snapshots`)).jobs;
+          this.jobs = (await this.#api.get<{ jobs: Job[] }>(`${this.#path}/snapshots`)).jobs;
           break;
         case 'events':
           this.events = (
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 215 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/app.css ui/src/cluster/Cluster.svelte ui/src/lib/lists.test.ts ui/src/lib/lists.ts ui/src/model/facts.ts ui/src/model/fixtures.ts ui/src/model/model.svelte.ts ui/src/model/model.test.ts ui/src/model/types.ts ui/src/nodes/Node.svelte ui/src/pipelines/List.svelte ui/src/pipelines/detail.ts ui/src/pipelines/fixtures.ts ui/src/pipelines/page.svelte.ts
git commit -m "feat(ui): the model's job and table detail, the pipelines whose jobs or tables couldn't be read; one row navigation and one stylesheet for every list"
```

---

### Task 3: The table list (`ui/src/tables/{rows.ts,lines.svelte.ts,Tables.svelte}`)

**Files:**
- Modify: `ui/src/App.svelte`
- Modify: `ui/src/App.test.ts`
- Modify: `ui/src/model/model.svelte.ts`
- Modify: `ui/src/overview/Sparkline.svelte`
- Create: `ui/src/tables/Tables.svelte`
- Create: `ui/src/tables/Tables.test.ts`
- Create: `ui/src/tables/fixtures.ts`
- Create: `ui/src/tables/lines.svelte.ts`
- Create: `ui/src/tables/lines.test.ts`
- Create: `ui/src/tables/rows.test.ts`
- Create: `ui/src/tables/rows.ts`

**Interfaces:**
- Consumes: Task 1's `table=*`; Task 2's facts and `rowsNav`; M16a's `Sparkline.svelte`,
  `lib/format.ts`.
- Produces (D-M16c.3): `rows.ts`'s `Listed`, `listedAs(t)`, `SCHEMA_SHOWN_S`, `Show`, `SHOWS`,
  `Column`, `TablesQuery { show; pipeline; text; sort; desc }`, `parseQuery`, `queryString`,
  `sortBy`, `lineKey(pipeline, table)`, `tableHref(pipeline, table)`,
  `names(mysql, object, table)`, `TableRow`, `tableRows(f, schema, lines, now)`, `counts`,
  `view`; `lines.svelte.ts`'s `SPAN_S = 21600`, `STEP_S = 300`, `SCHEMA_SINCE_S = 86400`,
  `TableLines(api, source, now?)` (`ensure`, `load`, `follow(live)`, `sample`, `event`, `lines`,
  `schema`, `read`); the model's `samples` message gains `tables`; `Sparkline`'s `target` optional;
  `/ui/tables` routed.

- [ ] **Step 1: Write the failing tests**

The rows: worst first, freshness, a halt's reason, a schema change of the day, a
pipeline not read, each table's line; the view in the address; the lines: one read of every
table, a sample joining its line (MySQL's bare), the schema changes kept once; the page.

`ui/src/App.test.ts`:

````diff
diff --git a/ui/src/App.test.ts b/ui/src/App.test.ts
index 6d36f08de809af19d53a1c675e4c73f4aab2479f..8b7e74e8bd08b0fb4aa0f36414fc1fda94152f28 100644
--- a/ui/src/App.test.ts
+++ b/ui/src/App.test.ts
@@ -169,6 +169,14 @@ describe('the app', () => {
     expect(renewals).toEqual(['n1', 'n2', 'n3'].map((n) => `/v1/history?node=${n}&series=lease_renew_seconds`));
   });
 
+  it("reads every table's lines and the day's schema changes once as the Tables page opens", async () => {
+    const asked = serve(operator);
+    const t = await open('/ui/tables');
+    expect(t.querySelector('h2')?.textContent).toBe('Tables');
+    expect(asked.filter((p) => p.startsWith('/v1/history?table=*&series=changes_per_minute&'))).toHaveLength(1);
+    expect(asked.filter((p) => p.startsWith('/v1/events?kind=schema&'))).toHaveLength(1);
+  });
+
   it("reads a node's detail, charts and activity once as its page opens", async () => {
     const asked = serve(operator, { members: facts().cluster!.members, pipelines: [] });
     const t = await open('/ui/cluster/nodes/n2');
````

`ui/src/tables/Tables.test.ts`:

````diff
diff --git a/ui/src/tables/Tables.test.ts b/ui/src/tables/Tables.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..47aa09a3819330e142aef8d5daebe7ce5d8b7722
--- /dev/null
+++ b/ui/src/tables/Tables.test.ts
@@ -0,0 +1,96 @@
+import { flushSync, mount, unmount } from 'svelte';
+import { afterEach, describe, expect, it } from 'vitest';
+import type { Client } from '../lib/api';
+import { clock } from '../lib/format';
+import { Router } from '../lib/router.svelte';
+import { NOW } from '../model/fixtures';
+import { Model } from '../model/model.svelte';
+import { schemaEvents, tableFacts } from './fixtures';
+import { TableLines } from './lines.svelte';
+import Tables from './Tables.svelte';
+
+let mounted: ReturnType<typeof mount> | undefined;
+afterEach(() => {
+  if (mounted !== undefined) unmount(mounted);
+  mounted = undefined;
+});
+
+const client: Client = {
+  get: async <T,>() => ({ series: [], events: [] }) as T,
+  send: async <T,>() => ({}) as T,
+};
+
+function render(over: { path?: string; read?: Partial<Model['read']>; unreachable?: boolean; stale?: boolean } = {}) {
+  history.replaceState(null, '', over.path ?? '/ui/tables');
+  const router = new Router();
+  const model = new Model(client);
+  model.facts = tableFacts();
+  if (over.unreachable) model.facts.tablesUnreachable = [{ pipeline: 'inventory', error: "n3 doesn't answer", code: 503, node: 'n3' }];
+  Object.assign(model.read, over.read ?? {});
+  const lines = new TableLines(client, () => 'postgres');
+  lines.schema = schemaEvents();
+  lines.lines = { 'orders-pg/public.orders': [[NOW / 1000 - 600, 1700], [NOW / 1000 - 300, 1840]] };
+  const target = document.createElement('div');
+  document.body.replaceChildren(target);
+  mounted = mount(Tables, { target, props: { model, lines, router, now: NOW, stale: over.stale ?? false, last: NOW - 15_000 } });
+  flushSync();
+  return { t: target, router };
+}
+
+const cells = (tr: Element) => [...tr.querySelectorAll('td')].map((td) => td.textContent?.replace(/\s+/g, ' ').trim());
+
+describe('the Tables page', () => {
+  it('lists every table worst first, each linking its page and its pipeline, with its line', () => {
+    const { t } = render();
+    const rows = [...t.querySelectorAll('tbody tr')];
+    expect(rows.map((r) => r.querySelector('a.open')?.getAttribute('href'))).toEqual([
+      '/ui/tables/orders-pg/public.refunds',
+      '/ui/tables/billing-mysql/invoices',
+      '/ui/tables/customers/public.customers',
+      '/ui/tables/inventory/public.items',
+      '/ui/tables/orders-pg/public.orders',
+    ]);
+    expect(cells(rows[1])).toEqual(['invoices', 'billing-mysql', 'stale', '1 min ago', '1120', '9812', '310 of 340', expect.stringContaining('evolved in part')]);
+    expect(rows[1].querySelector('td.files')?.classList.contains('orange')).toBe(true);
+    expect(rows[0].querySelector('a[href="/ui/pipelines/orders-pg"]')).not.toBeNull();
+    expect(rows[4].querySelector('svg polyline')).not.toBeNull();
+    expect([...t.querySelectorAll('.chips a')].map((a) => a.textContent?.replace(/\s+/g, ' ').trim())).toEqual([
+      'All 5',
+      'Halted 1',
+      'Stale 1',
+      'Schema changed, 24 h 2',
+      'Costly MERGE 2',
+      'Snapshotting 1',
+    ]);
+  });
+
+  it('shows the view its address names, and changes the address in place', () => {
+    const { t, router } = render({ path: '/ui/tables?show=halted' });
+    expect(t.querySelectorAll('tbody tr')).toHaveLength(1);
+    [...t.querySelectorAll<HTMLAnchorElement>('.chips a')].find((a) => a.textContent?.startsWith('Stale'))!.click();
+    flushSync();
+    expect(router.path).toBe('/ui/tables?show=stale');
+    const select = t.querySelector<HTMLSelectElement>('select[name="pipeline"]')!;
+    select.value = 'billing-mysql';
+    select.dispatchEvent(new Event('change', { bubbles: true }));
+    flushSync();
+    expect(router.path).toBe('/ui/tables?show=stale&pipeline=billing-mysql');
+    expect([...t.querySelectorAll('tbody a.open')].map((a) => a.textContent)).toEqual(['invoices']);
+  });
+
+  it("says which pipelines' holders couldn't be asked: only their halted tables are listed", () => {
+    const { t } = render({ unreachable: true });
+    expect(t.querySelector('.unreachable')?.textContent?.replace(/\s+/g, ' ').trim()).toBe(
+      "inventory: n3 doesn't answer. Only its halted tables are listed.",
+    );
+  });
+
+  it("says which parts couldn't be read and how old what it shows is", () => {
+    const { t } = render({ read: { tables: { at: NOW - 60_000, error: 'the server answered 503' } }, stale: true });
+    const notices = [...t.querySelectorAll('.notice')].map((n) => n.textContent?.trim());
+    expect(notices).toEqual([
+      `Not current: as of ${clock(NOW - 15_000, true)} · 15 s old`,
+      "Couldn't be read; showing what was last read: the tables (the server answered 503), last read 1 min ago",
+    ]);
+  });
+});
````

`ui/src/tables/fixtures.ts`:

````diff
diff --git a/ui/src/tables/fixtures.ts b/ui/src/tables/fixtures.ts
new file mode 100644
index 0000000000000000000000000000000000000000..2e7518ee64fa342a210ff3716992fee9fb220fcf
--- /dev/null
+++ b/ui/src/tables/fixtures.ts
@@ -0,0 +1,76 @@
+// The tests' tables: mockup 07's list, in the API's shapes.
+
+import { event, facts, iso, job, jobTable, NOW, table } from '../model/fixtures';
+import type { Facts } from '../model/facts';
+import type { EventItem } from '../model/types';
+
+const MIN = 60_000;
+
+/** The cluster's tables as `GET /v1/tables` listed them, with no live figures streamed. */
+export function tableFacts(): Facts {
+  const f = facts();
+  f.figures = {};
+  f.tables = [
+    table('orders-pg', 'public.orders', {
+      changes_per_minute: 1840,
+      last_commit: iso(NOW - 8_000),
+      version: 18044,
+      files_rewritten: 6,
+      files: 820,
+      fresh_as_of: iso(NOW - 8_000),
+    }),
+    table('orders-pg', 'public.refunds', {
+      state: 'halted',
+      halt: { code: 'UNSAFE_DDL', detail: 'amount changed int → text', since: iso(NOW - 26 * MIN) },
+      version: 2210,
+      fresh_as_of: iso(NOW - 26 * MIN),
+    }),
+    table('customers', 'public.customers', {
+      state: 'snapshot',
+      snapshot: { rows_done: 62, waiting: false },
+      soft_dropped: 1,
+      fresh_as_of: iso(NOW - 4_000),
+    }),
+    table('billing-mysql', 'invoices', {
+      stale: true,
+      changes_per_minute: 1120,
+      version: 9812,
+      files_rewritten: 310,
+      files: 340,
+      fresh_as_of: iso(NOW - 94_000),
+    }),
+    table('inventory', 'public.items', { files_rewritten: 300, files: 400, fresh_as_of: iso(NOW - 8_000) }),
+  ];
+  f.jobs = [
+    job({
+      job_id: 'customers~019ab5d07c3a7d5e8f0a1b2c3d4e5f60',
+      pipeline: 'customers',
+      status: 'running',
+      tables: [jobTable('public.customers', { status: 'running', rows_done: 50, estimate: 100 })],
+    }),
+  ];
+  return f;
+}
+
+/** The schema changes of the last day, and one older. */
+export function schemaEvents(): EventItem[] {
+  return [
+    event({
+      kind: 'schema.applied',
+      at: iso(NOW - 40 * MIN),
+      pipeline: 'orders-pg',
+      object: 'public.orders',
+      text: 'orders-pg: public.orders evolved: column reason added',
+    }),
+    // MySQL's events name the table with its database; its rows, without.
+    event({
+      kind: 'schema.degraded',
+      at: iso(NOW - 120 * MIN),
+      pipeline: 'billing-mysql',
+      object: 'billing.invoices',
+      severity: 'warning',
+      text: 'billing-mysql: billing.invoices evolved in part: column note added; its default is dropped',
+    }),
+    event({ kind: 'schema.applied', at: iso(NOW - 25 * 60 * MIN), pipeline: 'inventory', object: 'public.items', text: 'inventory: public.items evolved: column sku added' }),
+  ];
+}
````

`ui/src/tables/lines.test.ts`:

````diff
diff --git a/ui/src/tables/lines.test.ts b/ui/src/tables/lines.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..4118596a435a75a586a5cec83b61ad58d643d984
--- /dev/null
+++ b/ui/src/tables/lines.test.ts
@@ -0,0 +1,79 @@
+import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
+import { HttpError, type Client } from '../lib/api';
+import { event, iso, NOW } from '../model/fixtures';
+import { schemaEvents } from './fixtures';
+import { SCHEMA_SINCE_S, SPAN_S, STEP_S, TableLines } from './lines.svelte';
+
+const LINES = `/v1/history?table=*&series=changes_per_minute&since=${iso(NOW - SPAN_S * 1000)}&step=${STEP_S}`;
+const SCHEMA = `/v1/events?kind=schema&since=${iso(NOW - SCHEMA_SINCE_S * 1000)}&limit=1000`;
+
+function api(answers: Record<string, unknown>): Client & { asked: string[] } {
+  const asked: string[] = [];
+  return {
+    asked,
+    get: async <T,>(path: string) => {
+      asked.push(path);
+      if (!(path in answers)) throw new HttpError(503, `${path} is unavailable`);
+      return answers[path] as T;
+    },
+    send: async () => {
+      throw new Error('nothing is sent');
+    },
+  };
+}
+
+const sources = (id: string) => (id === 'billing-mysql' ? 'mysql' : 'postgres') as 'mysql' | 'postgres';
+
+describe("the tables' lines and schema changes", () => {
+  beforeEach(() => {
+    vi.useFakeTimers();
+    vi.setSystemTime(NOW);
+  });
+  afterEach(() => vi.useRealTimers());
+
+  it("reads every table's changes over 6 hours at 5 min a point, once, and again after a failure", async () => {
+    expect([SPAN_S, STEP_S, SCHEMA_SINCE_S]).toEqual([6 * 3600, 300, 86_400]);
+    const answers: Record<string, unknown> = {
+      [SCHEMA]: { events: schemaEvents() },
+    };
+    const client = api(answers);
+    const l = new TableLines(client, sources);
+    await l.ensure();
+    expect(l.read.lines.error).toBe(`${LINES} is unavailable`);
+    expect(l.schema).toHaveLength(3);
+    answers[LINES] = {
+      series: [
+        { name: 'changes_per_minute', pipeline: 'orders-pg', table: 'public.orders', points: [[NOW / 1000 - 300, 1800]] },
+        { name: 'changes_per_minute', pipeline: 'billing-mysql', table: 'invoices', points: [[NOW / 1000 - 300, 900]] },
+      ],
+    };
+    await l.ensure();
+    expect(l.read.lines).toEqual({ at: NOW, error: null });
+    expect(l.lines).toEqual({
+      'orders-pg/public.orders': [[NOW / 1000 - 300, 1800]],
+      'billing-mysql/invoices': [[NOW / 1000 - 300, 900]],
+    });
+    await l.ensure();
+    expect(client.asked.filter((p) => p === LINES)).toHaveLength(2);
+  });
+
+  it("joins each table's sample to its line, a MySQL table named without its database", () => {
+    const l = new TableLines(api({}), sources);
+    const at = NOW / 1000;
+    l.sample({ scope: 'pipeline', pipeline: 'billing-mysql', at, series: {}, tables: { 'billing.invoices': { changes_per_minute: 5 } } });
+    l.sample({ scope: 'pipeline', pipeline: 'orders-pg', at, series: {}, tables: { 'public.orders': { files_rewritten: 3 } } });
+    l.sample({ scope: 'node', at, series: {} });
+    expect(l.lines).toEqual({ 'billing-mysql/invoices': [[at, 5]] });
+    l.sample({ scope: 'pipeline', pipeline: 'billing-mysql', at: at + SPAN_S, tables: { 'billing.invoices': { changes_per_minute: 6 } } });
+    expect(l.lines['billing-mysql/invoices']).toEqual([[at + SPAN_S, 6]]);
+  });
+
+  it('keeps each schema change the stream sends, once, and no other event', () => {
+    const l = new TableLines(api({}), sources);
+    const change = schemaEvents()[0];
+    l.event(change);
+    l.event(change);
+    l.event(event({ kind: 'table.halted', at: iso(NOW), pipeline: 'orders-pg', object: 'public.refunds' }));
+    expect(l.schema).toEqual([change]);
+  });
+});
````

`ui/src/tables/rows.test.ts`:

````diff
diff --git a/ui/src/tables/rows.test.ts b/ui/src/tables/rows.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..2e0ee291cf35a452d856c0ae46a8c80a9b22f505
--- /dev/null
+++ b/ui/src/tables/rows.test.ts
@@ -0,0 +1,106 @@
+import { describe, expect, it } from 'vitest';
+import { clock } from '../lib/format';
+import { NOW } from '../model/fixtures';
+import { counts, listedAs, parseQuery, queryString, sortBy, tableRows, view } from './rows';
+import { schemaEvents, tableFacts } from './fixtures';
+
+const MIN = 60_000;
+
+describe('the table list', () => {
+  it('lists every table worst first, as fresh as what lake readers see', () => {
+    const rows = tableRows(tableFacts(), [], {}, NOW);
+    expect(rows.map((r) => [r.key, r.state.label, r.state.tone, r.fresh])).toEqual([
+      ['orders-pg/public.refunds', 'halted UNSAFE_DDL', 'red', `${clock(NOW - 26 * MIN)} · 26m 0s behind`],
+      ['billing-mysql/invoices', 'stale', 'orange', '1 min ago'],
+      // The worker's rows copied, against the job's estimate.
+      ['customers/public.customers', 'snapshot 62%', 'green', '4 s ago'],
+      ['inventory/public.items', 'running', 'green', '8 s ago'],
+      ['orders-pg/public.orders', 'running', 'green', '8 s ago'],
+    ]);
+    expect(rows[0].href).toBe('/ui/tables/orders-pg/public.refunds');
+    expect(rows[0].pipelineHref).toBe('/ui/pipelines/orders-pg');
+    // A MERGE that rewrote over half the table's files is costly, whatever else the table is.
+    expect(rows.map((r) => [r.files, r.costly])).toEqual([
+      [null, false],
+      ['310 of 340', true],
+      [null, false],
+      ['300 of 400', true],
+      ['6 of 820', false],
+    ]);
+    expect(rows.map((r) => r.listed)).toEqual(['halted', 'stale', 'snapshot', 'costly', 'streaming']);
+  });
+
+  it("names a halt's reason, a schema change of the last 24 h and the columns soft-dropped", () => {
+    const rows = tableRows(tableFacts(), schemaEvents(), {}, NOW);
+    expect(rows.map((r) => [r.table, r.schema, r.changed])).toEqual([
+      ['public.refunds', 'amount changed int → text', false],
+      ['invoices', 'billing-mysql: billing.invoices evolved in part: column note added; its default is dropped', true],
+      ['public.customers', '1 soft-dropped column', false],
+      ['public.items', 'unchanged', false],
+      ['public.orders', 'orders-pg: public.orders evolved: column reason added', true],
+    ]);
+  });
+
+  it("says nothing of the changes of a pipeline whose holder couldn't be asked: only its halts are listed", () => {
+    const f = tableFacts();
+    f.tablesUnreachable = [{ pipeline: 'orders-pg', error: "n2 doesn't answer", code: 503, node: 'n2' }];
+    const rows = tableRows(f, [], {}, NOW);
+    expect(rows.filter((r) => r.pipeline === 'orders-pg').map((r) => r.changes)).toEqual([null, null]);
+    expect(rows.find((r) => r.table === 'invoices')?.changes).toBe(1120);
+  });
+
+  it("draws each table's line, the stream's figures over the list's", () => {
+    const f = tableFacts();
+    const line: [number, number][] = [
+      [NOW / 1000 - 600, 10],
+      [NOW / 1000 - 300, 20],
+    ];
+    f.figures['orders-pg'] = {
+      id: 'orders-pg',
+      node: 'n2',
+      owner_epoch: 2,
+      actual: 'running',
+      as_of: new Date(NOW).toISOString(),
+      error: null,
+      source: null,
+      tables: [{ ...f.tables[0], changes_per_minute: 2000 }],
+      worker: { lag_seconds: 1, degraded: null },
+    };
+    const rows = tableRows(f, [], { 'orders-pg/public.orders': line }, NOW);
+    const orders = rows.find((r) => r.key === 'orders-pg/public.orders')!;
+    expect(orders.points).toEqual(line);
+    expect(orders.changes).toBe(2000);
+    // The live figures list the pipeline's tables: a table they don't name isn't its any more.
+    expect(rows.some((r) => r.key === 'orders-pg/public.refunds')).toBe(false);
+  });
+
+  it('keeps its view in the address: a state, a schema change, a pipeline, a name, a sort', () => {
+    const q = parseQuery(new URLSearchParams('show=schema&pipeline=orders-pg&q=ORD&sort=changes&desc'));
+    expect(q).toEqual({ show: 'schema', pipeline: 'orders-pg', text: 'ORD', sort: 'changes', desc: true });
+    expect(queryString(q)).toBe('?show=schema&pipeline=orders-pg&q=ORD&sort=changes&desc');
+    expect(queryString(parseQuery(new URLSearchParams('show=bogus&sort=nope')))).toBe('');
+    const all = tableRows(tableFacts(), schemaEvents(), {}, NOW);
+    expect(counts(all)).toEqual({ all: 5, halted: 1, stale: 1, schema: 2, costly: 2, snapshot: 1 });
+    expect(view(all, q).map((r) => r.key)).toEqual(['orders-pg/public.orders']);
+    const byChanges = sortBy(parseQuery(new URLSearchParams('')), 'changes');
+    expect(byChanges).toMatchObject({ sort: 'changes', desc: true });
+    // Equal ones keep their place worst first.
+    expect(view(all, byChanges).map((r) => r.table)).toEqual([
+      'public.orders',
+      'invoices',
+      'public.refunds',
+      'public.customers',
+      'public.items',
+    ]);
+    expect(view(all, sortBy(byChanges, 'changes')).map((r) => r.table)[0]).toBe('public.refunds');
+    // The most behind first, the fresh last.
+    const behind = view(all, sortBy(parseQuery(new URLSearchParams('')), 'fresh')).map((r) => r.table);
+    expect(behind.slice(0, 2)).toEqual(['public.refunds', 'invoices']);
+    expect(view(all, { ...q, show: 'all', pipeline: null, text: 'invoic', sort: null }).map((r) => r.table)).toEqual(['invoices']);
+  });
+
+  it('ranks a table as the server lists it', () => {
+    const t = tableFacts().tables;
+    expect(t.map(listedAs)).toEqual(['streaming', 'halted', 'snapshot', 'stale', 'costly']);
+  });
+});
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 1 failed, 215 passed, and `tables/{lines,rows,Tables}.test.ts` can't load (`./lines.svelte`,
`./rows` aren't there): `App.test.ts`'s `reads every table's lines and the day's schema changes
once as the Tables page opens`.

- [ ] **Step 3: Implement**

`rows.ts`; `TableLines` (its reads: `/v1/history?table=*&series=changes_per_minute&since=…&step=300`
and `/v1/events?kind=schema&since=…&limit=1000`); `Tables.svelte` with its chips, filters,
headings and notices; `App.svelte` builds one `TableLines`, ensures it on the route and passes
it each sample and event.

`ui/src/App.svelte`:

````diff
diff --git a/ui/src/App.svelte b/ui/src/App.svelte
index 52fd23b7894f34ae4c1ffe2451f602edfa66b735..f63af7e32bc38e7e5a337d6a453ece567171017f 100644
--- a/ui/src/App.svelte
+++ b/ui/src/App.svelte
@@ -18,6 +18,8 @@
   import List from './pipelines/List.svelte';
   import { PipelinePage } from './pipelines/page.svelte';
   import Pipeline from './pipelines/Pipeline.svelte';
+  import { TableLines } from './tables/lines.svelte';
+  import Tables from './tables/Tables.svelte';
 
   // The server says why the session ended: its 401 or 403 page, or the sign-in.
   const ended = () => location.reload();
@@ -37,6 +39,8 @@
   const model = new Model(api);
   /** Every pipeline's lag over 6 hours, read when the list is first shown. */
   const lag = new LagHistory(api);
+  /** Every table's changes over 6 hours and the day's schema changes, read when the Tables page is first shown. */
+  const tableLines = new TableLines(api, (id) => model.facts.pipelines.find((p) => p.id === id)?.source.type);
   /** Each member's lease renewals over the last hour, read each time the Cluster page is shown. */
   const renewals = new Renewals(api);
   const onCluster = $derived(router.section === 'cluster' && router.rest.length === 0);
@@ -97,6 +101,7 @@
       }),
       model.follow(live),
       lag.follow(live),
+      tableLines.follow(live),
     ];
     const read = (s: Session) => {
       session = s;
@@ -176,6 +181,8 @@
         last={live.last}
         offline={live.state === 'offline'}
       />
+    {:else if router.section === 'tables' && router.rest.length === 0}
+      <Tables {model} lines={tableLines} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else}
       <Later section={router.section} />
     {/if}
````

`ui/src/model/model.svelte.ts`:

````diff
diff --git a/ui/src/model/model.svelte.ts b/ui/src/model/model.svelte.ts
index f642c28945a6b771fc6222a84a9ba9a21b7020f5..c5e2ceb1b5f98239d6e3c87aa7d80e59b049461b 100644
--- a/ui/src/model/model.svelte.ts
+++ b/ui/src/model/model.svelte.ts
@@ -322,6 +322,8 @@ export interface SamplesMsg {
   pipeline?: string;
   at: number;
   series?: Record<string, number>;
+  /** A pipeline's tables' values, by table as the history keeps it (`schema.table`). */
+  tables?: Record<string, Record<string, number>>;
 }
 
 /** The stream's `peer` message. */
````

`ui/src/overview/Sparkline.svelte`:

````diff
diff --git a/ui/src/overview/Sparkline.svelte b/ui/src/overview/Sparkline.svelte
index ec21cd642fea0686a1e2e0966e5f291557548876..7f48597b227a137b085bd28218535b53309ff698 100644
--- a/ui/src/overview/Sparkline.svelte
+++ b/ui/src/overview/Sparkline.svelte
@@ -1,6 +1,6 @@
 <script lang="ts">
-  // A pipeline's lag over the last hour, as a line; the target dashed once the lag reached it.
-  let { points, target }: { points: [number, number][]; target: number } = $props();
+  // A line over time: a pipeline's lag, a table's changes; a target dashed once the line reached it.
+  let { points, target = null }: { points: [number, number][]; target?: number | null } = $props();
 
   const W = 120;
   const H = 22;
@@ -12,8 +12,8 @@
     const y = (v: number) => (H - 2 - (v / top) * (H - 4)).toFixed(1);
     return {
       points: points.map(([t, v]) => `${(((t - t0) / span) * W).toFixed(1)},${y(v)}`).join(' '),
-      target: top >= target ? y(target) : null,
-      over: points[points.length - 1][1] > target,
+      target: target !== null && top >= target ? y(target) : null,
+      over: target !== null && points[points.length - 1][1] > target,
     };
   });
 </script>
````

`ui/src/tables/Tables.svelte`:

````diff
diff --git a/ui/src/tables/Tables.svelte b/ui/src/tables/Tables.svelte
new file mode 100644
index 0000000000000000000000000000000000000000..d61906e3eb844789053b0524cea6aace8afc5521
--- /dev/null
+++ b/ui/src/tables/Tables.svelte
@@ -0,0 +1,176 @@
+<script lang="ts">
+  // The Tables section (Admin_Console §4, mockup 07): every table across pipelines, worst first,
+  // with how fresh it is for lake readers; filters by state, schema change, pipeline and name, and
+  // a column's sort, all in the address; ↑/↓ and Enter move and open.
+  import { onMount } from 'svelte';
+  import { rowsNav } from '../lib/lists';
+  import { failingNotice, failures, staleNotice, type PartRead } from '../lib/notices';
+  import type { Router } from '../lib/router.svelte';
+  import { PART_NAMES, type Model } from '../model/model.svelte';
+  import Sparkline from '../overview/Sparkline.svelte';
+  import type { TableLines } from './lines.svelte';
+  import { counts, parseQuery, queryString, SHOWS, sortBy, tableRows, view, type Column, type TablesQuery } from './rows';
+
+  interface Props {
+    model: Model;
+    lines: TableLines;
+    router: Router;
+    now: number;
+    /** The live updates stopped: every number is as of `last`. */
+    stale: boolean;
+    last: number | null;
+  }
+  let { model, lines, router, now, stale, last }: Props = $props();
+
+  const q = $derived(parseQuery(router.query));
+  const all = $derived(tableRows(model.facts, lines.schema, lines.lines, now));
+  const shown = $derived(view(all, q));
+  const n = $derived(counts(all));
+  const pipelines = $derived(model.facts.pipelines.map((p) => p.id).sort());
+  const failing = $derived(
+    failingNotice(
+      failures(
+        [
+          [PART_NAMES.tables, model.read.tables],
+          [PART_NAMES.jobs, model.read.jobs],
+          ["the tables' lines", lines.read.lines],
+          ['the schema changes', lines.read.schema],
+        ] as [string, PartRead][],
+        now,
+      ),
+    ),
+  );
+
+  const at = (l: TablesQuery) => `/ui/tables${queryString(l)}`;
+  const set = (change: Partial<TablesQuery>) => router.replace(at({ ...q, ...change }));
+
+  onMount(() => void lines.ensure());
+
+  const headings: { column: Column | null; label: string }[] = [
+    { column: 'table', label: 'Table' },
+    { column: 'pipeline', label: 'Pipeline' },
+    { column: null, label: 'State' },
+    { column: 'fresh', label: 'Fresh as of' },
+    { column: 'changes', label: 'Changes/min, 6 h' },
+    { column: 'version', label: 'Delta version' },
+    { column: null, label: 'Files rewritten / MERGE' },
+    { column: null, label: 'Schema' },
+  ];
+</script>
+
+<h2>Tables</h2>
+{#if stale}
+  <p class="notice" role="status">{staleNotice(last, now)}</p>
+{/if}
+{#if failing !== null}
+  <p class="notice failing" role="alert">{failing}</p>
+{/if}
+{#each model.facts.tablesUnreachable as u (u.pipeline)}
+  <p class="notice failing unreachable" role="alert">{u.pipeline}: {u.error}. Only its halted tables are listed.</p>
+{/each}
+
+<nav class="chips" aria-label="Show">
+  {#each SHOWS as s (s.id)}
+    <a
+      href={at({ ...q, show: s.id })}
+      aria-current={q.show === s.id ? 'true' : undefined}
+      onclick={(e) => (e.preventDefault(), set({ show: s.id }))}
+    >
+      {s.label} <b>{n[s.id]}</b>
+    </a>
+  {/each}
+</nav>
+<div class="filters">
+  <label>
+    Pipeline
+    <select name="pipeline" value={q.pipeline ?? ''} onchange={(e) => set({ pipeline: e.currentTarget.value || null })}>
+      <option value="">any</option>
+      {#each pipelines as id (id)}<option value={id}>{id}</option>{/each}
+    </select>
+  </label>
+  <input
+    type="search"
+    aria-label="Filter by table or pipeline"
+    placeholder="schema.table or pipeline…"
+    value={q.text}
+    oninput={(e) => set({ text: e.currentTarget.value })}
+  />
+</div>
+
+<table class:stale {@attach rowsNav((to) => router.go(to))}>
+  <thead>
+    <tr>
+      {#each headings as h (h.label)}
+        <th aria-sort={h.column !== null && q.sort === h.column ? (q.desc ? 'descending' : 'ascending') : undefined}>
+          {#if h.column !== null}
+            {@const column = h.column}
+            <a href={at(sortBy(q, column))} onclick={(e) => (e.preventDefault(), set(sortBy(q, column)))}>{h.label}</a>
+          {:else}{h.label}{/if}
+        </th>
+      {/each}
+    </tr>
+  </thead>
+  <tbody>
+    {#each shown as r (r.key)}
+      <tr>
+        <td><a class="open" href={r.href}>{r.table}</a></td>
+        <td><a href={r.pipelineHref}>{r.pipeline}</a></td>
+        <td><span class="chip {r.state.tone}">{r.state.label}</span></td>
+        <td>{r.fresh}</td>
+        <td class="changes">
+          {#if r.points.length > 1}<Sparkline points={r.points} />{/if}
+          {r.changes ?? '—'}
+        </td>
+        <td>{r.version ?? '—'}</td>
+        <td class="files" class:orange={r.costly}>{r.files ?? '—'}</td>
+        <td class="schema" class:red={r.listed === 'halted'}>{r.schema}</td>
+      </tr>
+    {:else}
+      <tr><td colspan="8" class="muted">No table shown: change the filters.</td></tr>
+    {/each}
+  </tbody>
+</table>
+<p class="muted foot">
+  "Fresh as of" is the source time of the newest change committed to the Delta table: what a lake
+  reader sees. Stale: older than its pipeline's lag target while the source changes it. Costly
+  MERGE: the last MERGE rewrote over half the table's files (random-key churn, the cost on the
+  bill). The filters and sort stay in the address, so a link shows the same view.
+</p>
+
+<style>
+  table {
+    width: 100%;
+    border-collapse: collapse;
+    background: var(--bg-panel);
+  }
+  th,
+  td {
+    text-align: left;
+    padding: 6px 8px;
+    border-bottom: 1px solid var(--border);
+    white-space: nowrap;
+  }
+  th a {
+    color: var(--text-2);
+    text-decoration: none;
+  }
+  tbody tr {
+    cursor: pointer;
+  }
+  tbody tr:hover {
+    background: var(--bg);
+  }
+  .orange {
+    color: var(--orange);
+  }
+  .schema {
+    white-space: normal;
+    color: var(--text-2);
+  }
+  .schema.red {
+    color: var(--red);
+  }
+  .foot {
+    margin-top: 8px;
+  }
+</style>
````

`ui/src/tables/lines.svelte.ts`:

````diff
diff --git a/ui/src/tables/lines.svelte.ts b/ui/src/tables/lines.svelte.ts
new file mode 100644
index 0000000000000000000000000000000000000000..8176c37ca2c74d3879acbf2ea72a0098cf5a16e7
--- /dev/null
+++ b/ui/src/tables/lines.svelte.ts
@@ -0,0 +1,105 @@
+// What the table list adds to the model (mockup 07): every table's changes a minute over 6 hours,
+// read at once (`table=*`), each sample the stream sends joining its line; and the schema
+// changes of the last day, read at once and then streamed. A read that fails keeps what it had.
+
+import type { Client } from '../lib/api';
+import type { Live } from '../lib/live.svelte';
+import type { Read, SamplesMsg } from '../model/model.svelte';
+import type { EventItem, Series, SourceAt } from '../model/types';
+import { lineKey } from './rows';
+
+/** The span the lines cover. */
+export const SPAN_S = 6 * 3600;
+/** Seconds between the points read: 72 a line. */
+export const STEP_S = 300;
+/** The schema changes read: the last day's. */
+export const SCHEMA_SINCE_S = 86_400;
+
+type Part = 'lines' | 'schema';
+
+export class TableLines {
+  /** Each table's line, `[unix seconds, changes a minute]`, by `pipeline/table`. */
+  lines = $state<Record<string, [number, number][]>>({});
+  /** The schema changes of the last day, newest first. */
+  schema = $state<EventItem[]>([]);
+  read = $state<Record<Part, Read>>({ lines: { at: null, error: null }, schema: { at: null, error: null } });
+
+  #api: Client;
+  #source: (pipeline: string) => SourceAt['type'] | undefined;
+  #now: () => number;
+  #asked = false;
+
+  /** `source`: a pipeline's source, which names its tables (MySQL's without their database). */
+  constructor(api: Client, source: (pipeline: string) => SourceAt['type'] | undefined, now: () => number = Date.now) {
+    this.#api = api;
+    this.#source = source;
+    this.#now = now;
+  }
+
+  /** Reads both unless they were read already; a read that failed is tried again. */
+  async ensure(): Promise<void> {
+    if (!this.#asked || this.read.lines.error !== null || this.read.schema.error !== null) await this.load();
+  }
+
+  async load(): Promise<void> {
+    this.#asked = true;
+    const since = (s: number) => new Date(this.#now() - s * 1000).toISOString();
+    await Promise.all([
+      this.#part('lines', async () => {
+        const { series } = await this.#api.get<{ series: Series[] }>(
+          `/v1/history?table=*&series=changes_per_minute&since=${since(SPAN_S)}&step=${STEP_S}`,
+        );
+        this.lines = Object.fromEntries(
+          series
+            .filter((s) => s.pipeline !== undefined && s.table !== undefined)
+            .map((s) => [lineKey(s.pipeline!, s.table!), s.points]),
+        );
+      }),
+      this.#part('schema', async () => {
+        const { events } = await this.#api.get<{ events: EventItem[] }>(
+          `/v1/events?kind=schema&since=${since(SCHEMA_SINCE_S)}&limit=1000`,
+        );
+        this.schema = events;
+      }),
+    ]);
+  }
+
+  async #part(part: Part, read: () => Promise<void>): Promise<void> {
+    try {
+      await read();
+      this.read[part] = { at: this.#now(), error: null };
+    } catch (e) {
+      this.read[part] = { at: this.read[part].at, error: e instanceof Error ? e.message : String(e) };
+    }
+  }
+
+  /** Follows `live`'s samples and schema changes, and reads again after a gap; returns the way to stop. */
+  follow(live: Live): () => void {
+    const stops = [
+      live.onResync(() => {
+        if (this.#asked) void this.load();
+      }),
+      live.on('samples', (d) => this.sample(d as SamplesMsg)),
+      live.on('event', (d) => this.event(d as EventItem)),
+    ];
+    return () => stops.forEach((s) => s());
+  }
+
+  sample(m: SamplesMsg): void {
+    if (m.scope !== 'pipeline' || m.pipeline === undefined || m.tables === undefined) return;
+    const mysql = this.#source(m.pipeline) === 'mysql';
+    for (const [kept, values] of Object.entries(m.tables)) {
+      const n = values.changes_per_minute;
+      if (n === undefined) continue;
+      const dot = kept.indexOf('.');
+      const key = lineKey(m.pipeline, mysql && dot !== -1 ? kept.slice(dot + 1) : kept);
+      const line = [...(this.lines[key] ?? []), [m.at, n] as [number, number]];
+      this.lines[key] = line.filter(([t]) => t > m.at - SPAN_S);
+    }
+  }
+
+  event(e: EventItem): void {
+    if (!e.kind.startsWith('schema.') || this.schema.some((x) => x.key === e.key)) return;
+    this.schema = [e, ...this.schema];
+  }
+}
````

`ui/src/tables/rows.ts`:

````diff
diff --git a/ui/src/tables/rows.ts b/ui/src/tables/rows.ts
new file mode 100644
index 0000000000000000000000000000000000000000..65430a7053e2e90cf4b3abf23dd759401f14b22d
--- /dev/null
+++ b/ui/src/tables/rows.ts
@@ -0,0 +1,251 @@
+// The table list (mockup 07): every table across pipelines, worst first, with what a lake reader
+// asks of it: how fresh it is. Its filters and sort live in the address, as the pipeline list's.
+
+import { ago, clock, duration } from '../lib/format';
+import { at, tablesOf, type Facts } from '../model/facts';
+import type { EventItem, TableItem } from '../model/types';
+import type { Tone } from '../overview/derive';
+
+/** A table as the server lists it (`GET /v1/tables`' `listed_as`), worst first. */
+export type Listed = 'halted' | 'stale' | 'snapshot' | 'costly' | 'streaming' | 'copied';
+const LISTED: Listed[] = ['halted', 'stale', 'snapshot', 'costly', 'streaming', 'copied'];
+/** A schema change shows for this long. */
+export const SCHEMA_SHOWN_S = 86_400;
+
+/** Whether the last MERGE rewrote over half the table's files (D-MS.15). */
+const costlyOf = (t: Pick<TableItem, 'files_rewritten' | 'files'>) =>
+  t.files_rewritten !== null && t.files !== null && t.files > 0 && t.files_rewritten * 2 > t.files;
+
+export function listedAs(t: TableItem): Listed {
+  if (t.halt !== null || t.state === 'halted') return 'halted';
+  if (t.stale) return 'stale';
+  if (t.state === 'snapshot') return 'snapshot';
+  if (t.state === 'copied') return 'copied';
+  return costlyOf(t) ? 'costly' : 'streaming';
+}
+
+export type Show = 'all' | 'halted' | 'stale' | 'schema' | 'costly' | 'snapshot';
+export const SHOWS: { id: Show; label: string }[] = [
+  { id: 'all', label: 'All' },
+  { id: 'halted', label: 'Halted' },
+  { id: 'stale', label: 'Stale' },
+  { id: 'schema', label: 'Schema changed, 24 h' },
+  { id: 'costly', label: 'Costly MERGE' },
+  { id: 'snapshot', label: 'Snapshotting' },
+];
+
+export type Column = 'table' | 'pipeline' | 'fresh' | 'changes' | 'version';
+const COLUMNS: Column[] = ['table', 'pipeline', 'fresh', 'changes', 'version'];
+/** The columns sorted biggest first on their first click: the most behind, the busiest. */
+const NUMERIC: Column[] = ['fresh', 'changes', 'version'];
+
+/** The list's view, as its address keeps it. */
+export interface TablesQuery {
+  show: Show;
+  pipeline: string | null;
+  text: string;
+  /** `null`: worst first. */
+  sort: Column | null;
+  desc: boolean;
+}
+
+export function parseQuery(q: URLSearchParams): TablesQuery {
+  const show = q.get('show');
+  const sort = q.get('sort');
+  return {
+    show: SHOWS.some((s) => s.id === show) ? (show as Show) : 'all',
+    pipeline: q.get('pipeline') || null,
+    text: q.get('q') ?? '',
+    sort: COLUMNS.includes(sort as Column) ? (sort as Column) : null,
+    desc: q.has('desc'),
+  };
+}
+
+/** The query of `l`, `''` for the default view. */
+export function queryString(l: TablesQuery): string {
+  const q = new URLSearchParams();
+  if (l.show !== 'all') q.set('show', l.show);
+  if (l.pipeline !== null) q.set('pipeline', l.pipeline);
+  if (l.text !== '') q.set('q', l.text);
+  if (l.sort !== null) q.set('sort', l.sort);
+  if (l.sort !== null && l.desc) q.set('desc', '');
+  const s = q.toString().replace(/desc=(&|$)/, 'desc$1');
+  return s === '' ? '' : `?${s}`;
+}
+
+/** The view after a click on `column`'s heading: sorted by it, the other way on a second click. */
+export function sortBy(l: TablesQuery, column: Column): TablesQuery {
+  if (l.sort === column) return { ...l, desc: !l.desc };
+  return { ...l, sort: column, desc: NUMERIC.includes(column) };
+}
+
+/** A table's key in the lines: its pipeline and its name. */
+export const lineKey = (pipeline: string, table: string) => `${pipeline}/${table}`;
+export const tableHref = (pipeline: string, table: string) =>
+  `/ui/tables/${encodeURIComponent(pipeline)}/${encodeURIComponent(table)}`;
+
+/**
+ * Whether an event's object names `table`: MySQL's events name a table with its database, its
+ * rows without (PostgreSQL's are `schema.table` everywhere).
+ */
+export function names(mysql: boolean, object: string | undefined, table: string): boolean {
+  if (object === undefined) return false;
+  const dot = object.indexOf('.');
+  return (mysql && dot !== -1 ? object.slice(dot + 1) : object) === table;
+}
+
+export interface TableRow {
+  key: string;
+  pipeline: string;
+  table: string;
+  href: string;
+  pipelineHref: string;
+  listed: Listed;
+  /** Its place worst first. */
+  order: number;
+  state: { label: string; tone: Tone };
+  /** What lake readers see: `8 s ago`, or a halted table's `13:41 · 26m 0s behind`. */
+  fresh: string;
+  /** Seconds since what lake readers see; `null` when unknown. */
+  behind: number | null;
+  /** Its changes in the last minute; `null` when its pipeline's holder couldn't be asked. */
+  changes: number | null;
+  /** Its changes a minute over 6 hours. */
+  points: [number, number][];
+  version: number | null;
+  /** The last MERGE's files rewritten, of the table's. */
+  files: string | null;
+  costly: boolean;
+  schema: string;
+  /** Its schema changed in the last 24 h. */
+  changed: boolean;
+}
+
+const plural = (n: number, one: string) => `${n} ${one}${n === 1 ? '' : 's'}`;
+
+function stateOf(t: TableItem, listed: Listed, f: Facts): TableRow['state'] {
+  switch (listed) {
+    case 'halted':
+      return { label: `halted ${t.halt?.code ?? ''}`.trim(), tone: 'red' };
+    case 'stale':
+      return { label: 'stale', tone: 'orange' };
+    case 'snapshot': {
+      const copy = f.jobs
+        .filter((j) => j.pipeline === t.pipeline && j.finished_at === null)
+        .flatMap((j) => j.tables)
+        .find((jt) => jt.table === t.table && jt.estimate);
+      const done = t.snapshot?.rows_done ?? copy?.rows_done ?? 0;
+      const pct = copy?.estimate ? ` ${Math.min(99, Math.floor((done / copy.estimate) * 100))}%` : '';
+      return { label: `snapshot${pct}`, tone: 'green' };
+    }
+    case 'copied':
+      return { label: 'copied', tone: 'grey' };
+    default:
+      return { label: 'running', tone: 'green' };
+  }
+}
+
+/** Every table's row, worst first: from its pipeline's live figures where the stream sent them. */
+export function tableRows(
+  f: Facts,
+  schema: EventItem[],
+  lines: Record<string, [number, number][]>,
+  now: number,
+): TableRow[] {
+  const mysql = new Set(f.pipelines.filter((p) => p.source.type === 'mysql').map((p) => p.id));
+  const unreachable = new Set(f.tablesUnreachable.map((u) => u.pipeline));
+  const recent = schema.filter((e) => e.kind.startsWith('schema.') && now - (at(e.at) ?? 0) < SCHEMA_SHOWN_S * 1000);
+  const rank = (l: Listed) => LISTED.indexOf(l);
+  return tablesOf(f)
+    .map((t) => ({ t, listed: listedAs(t) }))
+    .sort(
+      (a, b) =>
+        rank(a.listed) - rank(b.listed) ||
+        a.t.pipeline.localeCompare(b.t.pipeline) ||
+        a.t.table.localeCompare(b.t.table),
+    )
+    .map(({ t, listed }, order) => {
+      const fresh = at(t.fresh_as_of);
+      const behind = fresh === null ? null : Math.max(0, (now - fresh) / 1000);
+      const change = recent.find((e) => e.pipeline === t.pipeline && names(mysql.has(t.pipeline), e.object, t.table));
+      const schemaText =
+        t.halt !== null
+          ? t.halt.detail
+          : change !== undefined
+            ? change.text
+            : t.soft_dropped > 0
+              ? plural(t.soft_dropped, 'soft-dropped column')
+              : 'unchanged';
+      return {
+        key: lineKey(t.pipeline, t.table),
+        pipeline: t.pipeline,
+        table: t.table,
+        href: tableHref(t.pipeline, t.table),
+        pipelineHref: `/ui/pipelines/${encodeURIComponent(t.pipeline)}`,
+        listed,
+        order,
+        state: stateOf(t, listed, f),
+        fresh:
+          fresh === null
+            ? '—'
+            : listed === 'halted'
+              ? `${clock(fresh)} · ${duration(behind!)} behind`
+              : ago(fresh, now),
+        behind,
+        changes: unreachable.has(t.pipeline) ? null : t.changes_per_minute,
+        points: lines[lineKey(t.pipeline, t.table)] ?? [],
+        version: t.version,
+        files: t.files_rewritten === null ? null : `${t.files_rewritten}${t.files === null ? '' : ` of ${t.files}`}`,
+        costly: costlyOf(t),
+        schema: schemaText,
+        changed: change !== undefined,
+      };
+    });
+}
+
+function shows(r: TableRow, show: Show): boolean {
+  switch (show) {
+    case 'all':
+      return true;
+    case 'halted':
+    case 'stale':
+    case 'snapshot':
+      return r.listed === show;
+    case 'schema':
+      return r.changed;
+    case 'costly':
+      return r.costly;
+  }
+}
+
+/** How many rows each filter shows. */
+export function counts(all: TableRow[]): Record<Show, number> {
+  return Object.fromEntries(SHOWS.map((s) => [s.id, all.filter((r) => shows(r, s.id)).length])) as Record<Show, number>;
+}
+
+const KEY: Record<Column, (r: TableRow) => number | string> = {
+  table: (r) => r.table,
+  pipeline: (r) => r.pipeline,
+  fresh: (r) => r.behind ?? -1,
+  changes: (r) => r.changes ?? -1,
+  version: (r) => r.version ?? -1,
+};
+
+/** The rows `l` shows, in its order: worst first unless sorted by a column. */
+export function view(all: TableRow[], l: TablesQuery): TableRow[] {
+  const text = l.text.trim().toLowerCase();
+  const out = all.filter(
+    (r) =>
+      shows(r, l.show) &&
+      (l.pipeline === null || r.pipeline === l.pipeline) &&
+      (text === '' || r.table.toLowerCase().includes(text) || r.pipeline.toLowerCase().includes(text)),
+  );
+  if (l.sort === null) return out;
+  const key = KEY[l.sort];
+  const sign = l.desc ? -1 : 1;
+  return out.sort((a, b) => {
+    const [x, y] = [key(a), key(b)];
+    const c = typeof x === 'number' && typeof y === 'number' ? x - y : String(x).localeCompare(String(y));
+    return sign * c || a.order - b.order;
+  });
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 229 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/App.svelte ui/src/App.test.ts ui/src/model/model.svelte.ts ui/src/overview/Sparkline.svelte ui/src/tables/Tables.svelte ui/src/tables/Tables.test.ts ui/src/tables/fixtures.ts ui/src/tables/lines.svelte.ts ui/src/tables/lines.test.ts ui/src/tables/rows.test.ts ui/src/tables/rows.ts
git commit -m "feat(ui): the table list — every table worst first, fresh as of, changes over 6 hours, MERGE cost and schema, its view in the address"
```

---

### Task 4: A table's page and its copy again (`ui/src/tables/{view.ts,page.svelte.ts,Table.svelte}`)

**Files:**
- Modify: `ui/src/App.svelte`
- Modify: `ui/src/App.test.ts`
- Create: `ui/src/tables/Table.svelte`
- Create: `ui/src/tables/Table.test.ts`
- Modify: `ui/src/tables/fixtures.ts`
- Create: `ui/src/tables/page.svelte.ts`
- Create: `ui/src/tables/page.test.ts`
- Create: `ui/src/tables/view.test.ts`
- Create: `ui/src/tables/view.ts`

**Interfaces:**
- Consumes: Task 2's `TableDetail`, `Column`, `TableJob`; Task 3's `names`; M16a's `Chart`,
  `Dialog`, `lib/notices.ts`, `pipelines/detail.ts`'s `activity`, `marks`.
- Produces (D-M16c.4): `view.ts`'s `RUNBOOK`, `FIXES`, `TableHeader`, `tableHeader(d)`,
  `seedDetail(f, pipeline, table): TableDetail | null`, `HaltPanel`, `haltPanel(d, now)`, `ColumnRow`, `columnRows(columns)`, `Copy`,
  `copies(jobs, now)`, `jobHref(id)`, `copyLines(d, truncate)`; `page.svelte.ts`'s `TablePart`,
  `TABLE_PARTS`, `TABLE_PART_NAMES`, `HISTORY_SINCE_S = 86400`, `TABLE_SERIES`,
  `TABLE_EVENTS_READ = 200`, `TablePage(api, pipeline, table, seed?, now?)` (`load`, `follow(live)`,
  `figuresMsg`, `event`, `detail`, `series`, `events`, `read`, `missing`); `Table.svelte`;
  `/ui/tables/{pipeline}/{table}` routed.

- [ ] **Step 1: Write the failing tests**

The header, the halt and its fix, the columns, the jobs, the copy's lines; what is
drawn before the detail is read (from the model: state, halt, Delta version; the columns and jobs
"being read"); the reads,
each on its own, MySQL's events by their database; the page, its copy through the dialog (to
the new job), blocked while the pipeline isn't running, none for a viewer.

`ui/src/App.test.ts`:

````diff
diff --git a/ui/src/App.test.ts b/ui/src/App.test.ts
index 8b7e74e8bd08b0fb4aa0f36414fc1fda94152f28..a231ff341784aab779eb352b9b32490cb87fec74 100644
--- a/ui/src/App.test.ts
+++ b/ui/src/App.test.ts
@@ -5,6 +5,7 @@ import { RETRY_MS, type Session } from './lib/session';
 import { facts } from './model/fixtures';
 import { nodeDetail } from './nodes/fixtures';
 import { detail, liveFigures } from './pipelines/fixtures';
+import { tableDetail } from './tables/fixtures';
 
 // The chart's uPlot, as in the pipeline page's tests.
 vi.mock('uplot', () => ({
@@ -69,6 +70,8 @@ describe('the app', () => {
       if (path === '/v1/config/nodes') return json(facts().config);
       if (path === '/v1/nodes/n2') return json(nodeDetail());
       if (path === '/v1/tables') return json({ tables: [], unreachable: [] });
+      const table = /^\/v1\/pipelines\/([^/]+)\/tables\/([^/]+)$/.exec(path);
+      if (table !== null) return json(tableDetail({ pipeline: table[1], table: decodeURIComponent(table[2]) }));
       const one = /^\/v1\/pipelines\/([^/]+)(\/[a-z]+)?$/.exec(path);
       if (one !== null) {
         const id = one[1];
@@ -177,6 +180,15 @@ describe('the app', () => {
     expect(asked.filter((p) => p.startsWith('/v1/events?kind=schema&'))).toHaveLength(1);
   });
 
+  it("reads a table's detail, charts and history once as its page opens", async () => {
+    const asked = serve(operator);
+    const t = await open('/ui/tables/a/public.refunds');
+    expect(t.querySelector('h2')?.textContent).toContain('public.refunds');
+    expect(asked.filter((p) => p === '/v1/pipelines/a/tables/public.refunds')).toHaveLength(1);
+    expect(asked.filter((p) => p.startsWith('/v1/history?pipeline=a&table=public.refunds&'))).toHaveLength(1);
+    expect(asked.filter((p) => p.startsWith('/v1/events?object=a&q=public.refunds&'))).toHaveLength(1);
+  });
+
   it("reads a node's detail, charts and activity once as its page opens", async () => {
     const asked = serve(operator, { members: facts().cluster!.members, pipelines: [] });
     const t = await open('/ui/cluster/nodes/n2');
````

`ui/src/tables/Table.test.ts`:

````diff
diff --git a/ui/src/tables/Table.test.ts b/ui/src/tables/Table.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..5721d7484f8ba3dd417ff37078f2b99882465f98
--- /dev/null
+++ b/ui/src/tables/Table.test.ts
@@ -0,0 +1,160 @@
+import { flushSync, mount, tick, unmount } from 'svelte';
+import { afterEach, describe, expect, it, vi } from 'vitest';
+import type { Client } from '../lib/api';
+import { Router } from '../lib/router.svelte';
+import type { Role, Session } from '../lib/session';
+import { facts, NOW } from '../model/fixtures';
+import { Model } from '../model/model.svelte';
+import { tableDetail, tableEvents, tableFacts } from './fixtures';
+import { TablePage } from './page.svelte';
+import Table from './Table.svelte';
+import { seedDetail } from './view';
+
+vi.mock('uplot', () => ({
+  default: class {
+    bbox = { left: 0, top: 0, width: 600, height: 180 };
+    ctx = { save() {}, restore() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() {}, setLineDash() {}, lineWidth: 0, strokeStyle: '' };
+    cursor = { idx: null, left: -10 };
+    valToPos(v: number) {
+      return v % 600;
+    }
+    setData() {}
+    setScale() {}
+    setSize() {}
+    redraw() {}
+    destroy() {}
+  },
+}));
+
+let mounted: ReturnType<typeof mount> | undefined;
+afterEach(() => {
+  if (mounted !== undefined) unmount(mounted);
+  mounted = undefined;
+});
+
+const session = (role: Role): Session => ({ name: 'Oleksii', role, auth: 'basic', expires: null, signed_in: null, csrf: 't' });
+
+function client(): Client & { sent: unknown[][] } {
+  const sent: unknown[][] = [];
+  return {
+    sent,
+    get: async <T,>() => ({}) as T,
+    send: async <T,>(method: string, path: string, body?: unknown) => {
+      sent.push([method, path, body]);
+      return { job_id: 'orders-pg~019abc0d7d5e7d5e8f0a1b2c3d4e5f60', status: 'queued' } as T;
+    },
+  };
+}
+
+function render(
+  over: {
+    role?: Role;
+    missing?: boolean;
+    read?: Partial<TablePage['read']>;
+    offline?: boolean;
+    desired?: 'running' | 'paused';
+    /** Only what the console knew before the detail was read. */
+    seed?: boolean;
+  } = {},
+) {
+  history.replaceState(null, '', '/ui/tables/orders-pg/public.refunds');
+  const router = new Router();
+  const api = client();
+  const model = new Model(api);
+  model.facts = facts();
+  model.facts.pipelines[0].desired_state = over.desired ?? 'running';
+  const page = new TablePage(api, 'orders-pg', 'public.refunds');
+  page.detail = over.missing ? null : over.seed ? seedDetail(tableFacts(), 'orders-pg', 'public.refunds') : tableDetail();
+  page.missing = over.missing ?? false;
+  page.events = tableEvents();
+  Object.assign(page.read, over.read ?? {});
+  const target = document.createElement('div');
+  document.body.replaceChildren(target);
+  mounted = mount(Table, {
+    target,
+    props: { page, model, session: session(over.role ?? 'operator'), api, router, now: NOW, stale: false, last: NOW, offline: over.offline ?? false },
+  });
+  flushSync();
+  return { t: target, api, router };
+}
+
+const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
+
+describe("a table's page", () => {
+  it('shows its header, its halt, its charts, its columns, its history and the jobs that copied it', () => {
+    const { t } = render();
+    expect(text(t.querySelector('h2'))).toBe('public.refunds halted');
+    expect(text(t.querySelector('.where'))).toContain('in orders-pg (on n2) · Delta s3://lake/orders/public/refunds');
+    expect(t.querySelector('.where a[href="/ui/pipelines/orders-pg"]')).not.toBeNull();
+    expect(text(t.querySelector('.halt h3'))).toMatch(/^Halted at \d\d:\d\d · UNSAFE_DDL · 26m 0s · survives restarts and failovers$/);
+    expect(text(t.querySelector('.halt'))).toContain('To fix: decide whether the Delta table can keep its history');
+    expect(t.querySelector('.halt a[href$="/runbooks/halted-table/"]')).not.toBeNull();
+    expect([...t.querySelectorAll('figure.chart figcaption')].map((c) => c.textContent?.split(' ·')[0].trim())).toEqual([
+      'Changes/min, 24 h',
+      'Files rewritten / MERGE, 24 h',
+      'Commit duration, 24 h',
+    ]);
+    const columns = [...t.querySelectorAll('.columns tbody tr')].map((r) => [...r.querySelectorAll('td')].map((d) => text(d)));
+    expect(columns[0]).toEqual(['id 🔑', 'bigint', 'long', '']);
+    expect(columns[3]).toEqual(['reason', 'varchar(200)', '—', 'not in Delta yet']);
+    expect(text(t.querySelector('.history'))).toContain('public.refunds halted: UNSAFE_DDL');
+    expect([...t.querySelectorAll('.copies a')].map((a) => a.getAttribute('href'))).toEqual([
+      '/ui/snapshots/orders-pg~0192aa527d5e7d5e8f0a1b2c3d4e5f60',
+      '/ui/snapshots/orders-pg~01914c2b7d5e7d5e8f0a1b2c3d4e5f60',
+    ]);
+  });
+
+  it('copies the table again through its dialog, and opens the job', async () => {
+    const { t, api, router } = render();
+    [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === 'Copy again…')!.click();
+    flushSync();
+    const dialog = t.querySelector('[role="dialog"]')!;
+    expect(text(dialog.querySelector('h3'))).toBe('Copy public.refunds again?');
+    expect(text(dialog)).toContain('The job clears the halt');
+    expect(text(dialog)).toContain('Recorded as: snapshot started by Oleksii (operator)');
+    dialog.querySelector<HTMLInputElement>('input[type="checkbox"]')!.click();
+    flushSync();
+    expect(text(dialog)).toContain('Truncate empties the table first');
+    const note = dialog.querySelector('textarea')!;
+    note.value = 'after the type change';
+    note.dispatchEvent(new Event('input', { bubbles: true }));
+    dialog.querySelector<HTMLButtonElement>('button.go')!.click();
+    for (let i = 0; i < 4; i++) await tick();
+    expect(api.sent).toEqual([
+      ['POST', '/v1/pipelines/orders-pg/snapshots', { tables: ['public.refunds'], truncate: true, note: 'after the type change' }],
+    ]);
+    expect(router.path).toBe('/ui/snapshots/orders-pg~019abc0d7d5e7d5e8f0a1b2c3d4e5f60');
+  });
+
+  it('offers a viewer no copy, and keeps one from being asked of a pipeline not running', () => {
+    expect(render({ role: 'viewer' }).t.querySelector('.actions')).toBeNull();
+    unmount(mounted!);
+    mounted = undefined;
+    const { t, api } = render({ desired: 'paused' });
+    [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === 'Copy again…')!.click();
+    flushSync();
+    expect(text(t.querySelector('[role="dialog"]'))).toContain('orders-pg is paused: resume it first, then copy the table.');
+    expect(t.querySelector<HTMLButtonElement>('[role="dialog"] button.go')?.disabled).toBe(true);
+    expect(api.sent).toEqual([]);
+  });
+
+  it('draws its header and halt before its detail is read; its columns and jobs say they are being read', () => {
+    const { t } = render({ seed: true });
+    expect(text(t.querySelector('h2 .chip'))).toBe('halted');
+    expect(text(t.querySelector('.halt h3'))).toContain('UNSAFE_DDL');
+    expect(text(t.querySelector('table.columns tbody'))).toBe('Reading its columns…');
+    expect(text(t.querySelector('.copies'))).toBe('Reading its jobs…');
+  });
+
+  it("says when the pipeline has no trace of the table", () => {
+    const { t } = render({ missing: true });
+    expect(text(t.querySelector('[role="alert"]'))).toBe('orders-pg has no trace of a table public.refunds: none is configured, halted, copied or in the lake.');
+  });
+
+  it("says which parts couldn't be read", () => {
+    const { t } = render({ read: { history: { at: NOW - 60_000, error: 'the server answered 503' } } });
+    expect(text(t.querySelector('.notice.failing'))).toBe(
+      "Couldn't be read; showing what was last read: its charts (the server answered 503), last read 1 min ago",
+    );
+  });
+});
````

`ui/src/tables/fixtures.ts`:

````diff
diff --git a/ui/src/tables/fixtures.ts b/ui/src/tables/fixtures.ts
index 2e7518ee64fa342a210ff3716992fee9fb220fcf..8a3f1ea2433f470317cdb9dda4aa6cf175c5b538 100644
--- a/ui/src/tables/fixtures.ts
+++ b/ui/src/tables/fixtures.ts
@@ -2,7 +2,7 @@
 
 import { event, facts, iso, job, jobTable, NOW, table } from '../model/fixtures';
 import type { Facts } from '../model/facts';
-import type { EventItem } from '../model/types';
+import type { EventItem, TableDetail } from '../model/types';
 
 const MIN = 60_000;
 
@@ -74,3 +74,87 @@ export function schemaEvents(): EventItem[] {
     event({ kind: 'schema.applied', at: iso(NOW - 25 * 60 * MIN), pipeline: 'inventory', object: 'public.items', text: 'inventory: public.items evolved: column sku added' }),
   ];
 }
+
+const GIB = 1024 ** 3;
+const DAY = 86_400_000;
+const REFUSED = "ALTER TABLE public.refunds ALTER COLUMN amount TYPE text: a type change the Delta table can't follow (integer → text)";
+
+/** Mockup 07's halted table, as `GET /v1/pipelines/orders-pg/tables/public.refunds` answers. */
+export function tableDetail(over: Partial<TableDetail> = {}): TableDetail {
+  const since = iso(NOW - 26 * MIN);
+  return {
+    pipeline: 'orders-pg',
+    table: 'public.refunds',
+    as_of: iso(NOW),
+    node: 'n2',
+    live: {
+      table: 'public.refunds',
+      state: 'halted',
+      halt: { code: 'UNSAFE_DDL', detail: REFUSED, since },
+      snapshot: null,
+      changes_per_minute: 0,
+      last_commit: iso(NOW - 27 * MIN),
+      version: 2210,
+      files_rewritten: 3,
+      files: 412,
+      soft_dropped: 1,
+      fresh_as_of: since,
+      stale: false,
+    },
+    live_error: null,
+    halt: { code: 'UNSAFE_DDL', detail: REFUSED, at: 'pg:3/A41C2B10', since, copy: false },
+    delta: {
+      location: 's3://lake/orders/public/refunds',
+      version: 2210,
+      files: 412,
+      bytes: 3.1 * GIB,
+      rows: 1_900_000,
+      read_at: iso(NOW - 5_000),
+    },
+    delta_error: null,
+    columns: [
+      { name: 'id', source: 'bigint', delta: 'long', key: true, state: 'kept' },
+      { name: 'order_id', source: 'bigint', delta: 'long', key: false, state: 'kept' },
+      { name: 'amount', source: 'text', delta: 'integer', key: false, state: 'kept' },
+      { name: 'reason', source: 'varchar(200)', delta: null, key: false, state: 'not_in_delta' },
+      { name: 'legacy_flag', source: null, delta: 'boolean', key: false, state: 'soft_dropped' },
+      { name: '_op', source: null, delta: 'string', key: false, state: 'lineage' },
+    ],
+    jobs: [
+      {
+        job_id: 'orders-pg~0192aa527d5e7d5e8f0a1b2c3d4e5f60',
+        status: 'completed',
+        requested_at: iso(NOW - 58 * DAY),
+        requested_by: 'Oleksii',
+        note: null,
+        truncate: false,
+        table: {
+          status: 'completed',
+          rows_done: 1_700_000,
+          started_at: iso(NOW - 58 * DAY),
+          ended_at: iso(NOW - 58 * DAY + 6 * MIN),
+          lake: 'complete',
+        },
+      },
+      {
+        job_id: 'orders-pg~01914c2b7d5e7d5e8f0a1b2c3d4e5f60',
+        status: 'cancelled',
+        requested_at: iso(NOW - 74 * DAY),
+        requested_by: 'ci-bot',
+        note: 'wrong table',
+        truncate: true,
+        table: { status: 'cancelled', rows_done: 120_000, started_at: iso(NOW - 74 * DAY), ended_at: iso(NOW - 74 * DAY + MIN), lake: 'partial' },
+      },
+    ],
+    ...over,
+  };
+}
+
+/** What the table's history recorded: its halt, a column added, a column soft-dropped. */
+export function tableEvents(): EventItem[] {
+  return [
+    event({ kind: 'table.halted', at: iso(NOW - 26 * MIN), pipeline: 'orders-pg', object: 'public.refunds', severity: 'error', text: 'public.refunds halted: UNSAFE_DDL: amount integer → text' }),
+    event({ kind: 'schema.applied', at: iso(NOW - 55 * DAY), pipeline: 'orders-pg', object: 'public.refunds', text: 'orders-pg: public.refunds evolved: column reason added' }),
+    event({ kind: 'schema.applied', at: iso(NOW - 57 * DAY), pipeline: 'orders-pg', object: 'public.refunds', text: 'orders-pg: public.refunds evolved: column legacy_flag soft-dropped' }),
+  ];
+}
````

`ui/src/tables/page.test.ts`:

````diff
diff --git a/ui/src/tables/page.test.ts b/ui/src/tables/page.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..99ddc50cdd420aaea63622f0612374fc4e2fde37
--- /dev/null
+++ b/ui/src/tables/page.test.ts
@@ -0,0 +1,103 @@
+import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
+import { HttpError, type Client } from '../lib/api';
+import { event, figures, iso, NOW, table } from '../model/fixtures';
+import { REREAD_AFTER_MS } from '../model/model.svelte';
+import { tableDetail, tableEvents } from './fixtures';
+import { HISTORY_SINCE_S, TABLE_EVENTS_READ, TABLE_SERIES, TablePage } from './page.svelte';
+
+const DETAIL = '/v1/pipelines/orders-pg/tables/public.refunds';
+const HISTORY = `/v1/history?pipeline=orders-pg&table=public.refunds&series=changes_per_minute,files_rewritten,commit_seconds&since=${iso(NOW - 86_400_000)}`;
+const EVENTS = '/v1/events?object=orders-pg&q=public.refunds&limit=200';
+
+function api(answers: Record<string, unknown>): Client & { asked: string[] } {
+  const asked: string[] = [];
+  return {
+    asked,
+    get: async <T,>(path: string) => {
+      asked.push(path);
+      const a = answers[path];
+      if (a instanceof HttpError) throw a;
+      if (a === undefined) throw new HttpError(503, `${path} is unavailable`);
+      return a as T;
+    },
+    send: async () => {
+      throw new Error('nothing is sent');
+    },
+  };
+}
+
+const ANSWERS = () => ({
+  [DETAIL]: tableDetail(),
+  [HISTORY]: {
+    series: TABLE_SERIES.map((name) => ({ name, pipeline: 'orders-pg', table: 'public.refunds', points: [[NOW / 1000 - 60, 1]] })),
+  },
+  // The pipeline's events whose text names the table: those about another one are left out.
+  [EVENTS]: {
+    events: [...tableEvents(), event({ kind: 'table.halted', at: iso(NOW), pipeline: 'orders-pg', object: 'public.refunds_2024', text: 'public.refunds_2024 halted' })],
+  },
+});
+
+describe("a table's page's reads", () => {
+  beforeEach(() => {
+    vi.useFakeTimers();
+    vi.setSystemTime(NOW);
+  });
+  afterEach(() => vi.useRealTimers());
+
+  it('reads its detail, its charts over a day and its history, each on its own', async () => {
+    expect([HISTORY_SINCE_S, TABLE_EVENTS_READ, TABLE_SERIES]).toEqual([86_400, 200, ['changes_per_minute', 'files_rewritten', 'commit_seconds']]);
+    const client = api(ANSWERS());
+    const p = new TablePage(client, 'orders-pg', 'public.refunds');
+    await p.load();
+    expect(p.detail?.halt?.code).toBe('UNSAFE_DDL');
+    expect(Object.keys(p.series)).toEqual(['changes_per_minute', 'files_rewritten', 'commit_seconds']);
+    expect(p.events.map((e) => e.text)).toEqual(tableEvents().map((e) => e.text));
+    expect(Object.values(p.read).every((r) => r.at === NOW && r.error === null)).toBe(true);
+    const { [HISTORY]: _, ...without } = ANSWERS();
+    const later = new TablePage(api(without), 'orders-pg', 'public.refunds');
+    later.series = { commit_seconds: [[1, 2]] };
+    await later.load();
+    expect(later.read.history.error).toBe(`${HISTORY} is unavailable`);
+    expect(later.series).toEqual({ commit_seconds: [[1, 2]] });
+  });
+
+  it("says when the pipeline has no trace of the table", async () => {
+    const p = new TablePage(api({ ...ANSWERS(), [DETAIL]: new HttpError(404, 'orders-pg has no table public.nope') }), 'orders-pg', 'public.refunds');
+    await p.load();
+    expect(p.missing).toBe(true);
+  });
+
+  it("names a MySQL table's events by its database, and its figures without", async () => {
+    const answers = {
+      '/v1/events?object=billing-mysql&q=invoices&limit=200': {
+        events: [
+          event({ kind: 'table.halted', at: iso(NOW), pipeline: 'billing-mysql', object: 'billing.invoices', text: 'billing.invoices halted' }),
+          event({ kind: 'table.halted', at: iso(NOW), pipeline: 'billing-mysql', object: 'billing.invoices_old', text: 'billing.invoices_old halted' }),
+        ],
+      },
+    };
+    const p = new TablePage(api(answers), 'billing-mysql', 'invoices');
+    await p.load(['events']);
+    expect(p.events.map((e) => e.text)).toEqual(['billing.invoices halted']);
+  });
+
+  it("follows its pipeline's figures and the events naming it, and reads its detail again after one", async () => {
+    const client = api(ANSWERS());
+    const p = new TablePage(client, 'orders-pg', 'public.refunds');
+    await p.load();
+    const { pipeline: _p, ...live } = table('orders-pg', 'public.refunds', { changes_per_minute: 7 });
+    p.figuresMsg(figures({ id: 'orders-pg', node: 'n2', tables: [live] }));
+    expect(p.detail?.live?.changes_per_minute).toBe(7);
+    p.figuresMsg(figures({ id: 'inventory', node: 'n3', tables: [{ ...live, changes_per_minute: 9 }] }));
+    expect(p.detail?.live?.changes_per_minute).toBe(7);
+    const resumed = event({ kind: 'table.resumed', at: iso(NOW + 1_000), pipeline: 'orders-pg', object: 'public.refunds', text: 'public.refunds runs again' });
+    p.event(resumed);
+    p.event(resumed);
+    p.event(event({ kind: 'table.halted', at: iso(NOW), pipeline: 'customers', object: 'public.refunds', text: 'another pipeline' }));
+    expect(p.events[0]).toEqual(resumed);
+    expect(p.events.filter((e) => e.key === resumed.key)).toHaveLength(1);
+    expect(p.events.some((e) => e.text === 'another pipeline')).toBe(false);
+    await vi.advanceTimersByTimeAsync(REREAD_AFTER_MS);
+    expect(client.asked.filter((a) => a === DETAIL)).toHaveLength(2);
+  });
+});
````

`ui/src/tables/view.test.ts`:

````diff
diff --git a/ui/src/tables/view.test.ts b/ui/src/tables/view.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..bc73660df41777b5759bd10a6d810efaa945e5b9
--- /dev/null
+++ b/ui/src/tables/view.test.ts
@@ -0,0 +1,81 @@
+import { describe, expect, it } from 'vitest';
+import { clock } from '../lib/format';
+import { NOW } from '../model/fixtures';
+import { tableDetail, tableFacts } from './fixtures';
+import { columnRows, copies, copyLines, FIXES, haltPanel, seedDetail, tableHeader } from './view';
+
+const MIN = 60_000;
+/** The table's live figures, streaming again. */
+const streaming = () => ({ ...tableDetail().live!, state: 'streaming', halt: null });
+
+describe("a table's page", () => {
+  it('draws what the console knows of a table before its detail is read: its state, halt and Delta version', () => {
+    const seed = seedDetail(tableFacts(), 'orders-pg', 'public.refunds')!;
+    expect(tableHeader(seed)).toEqual({ state: { label: 'halted', tone: 'red' }, where: 'in orders-pg (on n2) · Delta · version 2210' });
+    expect(haltPanel(seed, NOW)?.title).toBe(`Halted at ${clock(NOW - 26 * MIN)} · UNSAFE_DDL · 26m 0s · survives restarts and failovers`);
+    expect([seed.columns, seed.jobs]).toEqual([[], []]);
+    expect(seedDetail(tableFacts(), 'orders-pg', 'public.nope')).toBeNull();
+  });
+
+  it('says in its header where the table lives and how big it is', () => {
+    expect(tableHeader(tableDetail())).toEqual({
+      state: { label: 'halted', tone: 'red' },
+      where: 'in orders-pg (on n2) · Delta s3://lake/orders/public/refunds · version 2210 · 1.9 M rows · 412 files, 3.1 GB · key id',
+    });
+    expect(tableHeader(tableDetail({ halt: null, live: streaming() })).state).toEqual({ label: 'running', tone: 'green' });
+    // The node couldn't be asked, Delta couldn't be read: the header says what it knows.
+    const unread = tableDetail({ node: null, live: null, delta: null, delta_error: 'the read ran past 2 s' });
+    expect(tableHeader(unread)).toEqual({
+      state: { label: 'halted', tone: 'red' },
+      where: "in orders-pg · Delta couldn't be read: the read ran past 2 s · key id",
+    });
+    const none = tableDetail({ node: null, halt: null, live: null, delta: null, columns: [] });
+    expect(tableHeader(none)).toEqual({ state: { label: 'not streamed now', tone: 'grey' }, where: 'in orders-pg · no Delta table yet' });
+  });
+
+  it('says since when a halted table is halted, why, how to fix it, and what its copy brings back', () => {
+    expect(haltPanel(tableDetail(), NOW)).toEqual({
+      title: `Halted at ${clock(NOW - 26 * MIN)} · UNSAFE_DDL · 26m 0s · survives restarts and failovers`,
+      detail: tableDetail().halt!.detail,
+      fix: FIXES.UNSAFE_DDL,
+      dropped: `Changes to this table since ${clock(NOW - 26 * MIN)} are dropped, not queued: a copy is what brings it back. Rows deleted at the source meanwhile stay in Delta unless the copy truncates first.`,
+    });
+    expect(haltPanel(tableDetail({ halt: null, live: streaming() }), NOW)).toBeNull();
+    // A halt recorded before 1.1.0 has no time; a code the page doesn't know links the runbook alone.
+    const old = haltPanel(tableDetail({ halt: { code: 'SOMETHING_NEW', detail: 'd', at: '', since: null, copy: false } }), NOW)!;
+    expect(old.title).toBe('Halted · SOMETHING_NEW · survives restarts and failovers');
+    expect(old.fix).toBe('See the runbook for this code.');
+    expect(old.dropped).toMatch(/^Changes to this table since its halt are dropped/);
+  });
+
+  it("lists its columns at the source against Delta's, the key marked", () => {
+    expect(columnRows(tableDetail().columns)).toEqual([
+      { name: 'id', key: true, source: 'bigint', delta: 'long', state: { label: '', tone: 'normal' } },
+      { name: 'order_id', key: false, source: 'bigint', delta: 'long', state: { label: '', tone: 'normal' } },
+      { name: 'amount', key: false, source: 'text', delta: 'integer', state: { label: '', tone: 'normal' } },
+      { name: 'reason', key: false, source: 'varchar(200)', delta: '—', state: { label: 'not in Delta yet', tone: 'orange' } },
+      { name: 'legacy_flag', key: false, source: '—', delta: 'boolean', state: { label: 'soft-dropped: kept, written NULL', tone: 'grey' } },
+      { name: '_op', key: false, source: '—', delta: 'string', state: { label: 'lineage', tone: 'grey' } },
+    ]);
+  });
+
+  it('lists the jobs that copied it, the newest first, each linking its page', () => {
+    expect(copies(tableDetail().jobs, NOW)).toEqual([
+      { job: '0192aa52', href: '/ui/snapshots/orders-pg~0192aa527d5e7d5e8f0a1b2c3d4e5f60', text: '✓ 58 d ago · 1.7 M rows · took 6m 0s · by Oleksii' },
+      { job: '01914c2b', href: '/ui/snapshots/orders-pg~01914c2b7d5e7d5e8f0a1b2c3d4e5f60', text: 'cancelled 74 d ago · 120 k rows · truncate · by ci-bot "wrong table"' },
+    ]);
+  });
+
+  it("says what copying it again does: a halted one's halt is cleared", () => {
+    const d = tableDetail();
+    expect(copyLines(d, false)).toEqual([
+      "The job clears the halt, takes public.refunds's schema from the source and copies the table; orders-pg restarts on n2 to take it, then keeps streaming.",
+      'Without truncate, lake readers see the table as it is while it copies; rows deleted at the source meanwhile stay in Delta.',
+    ]);
+    const running = tableDetail({ halt: null, live: streaming(), node: null });
+    expect(copyLines(running, true)).toEqual([
+      'A job copies public.refunds again from the source; orders-pg restarts to take it, then keeps streaming.',
+      'Truncate empties the table first: lake readers see it empty or partly copied until its copy ends.',
+    ]);
+  });
+});
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 1 failed, 229 passed, and `tables/{page,Table,view}.test.ts` can't load (`./page.svelte`,
`./view` aren't there): `App.test.ts`'s `reads a table's detail, charts and history once as its
page opens`.

- [ ] **Step 3: Implement**

`view.ts`; `TablePage` (seeded with `seedDetail`, then its detail from `/v1/tables/{pipeline}/{table}`, its series from
`/v1/history?pipeline=…&table=…&series=…&since=1 d`, its events from
`/v1/events?object={pipeline}&q={name}&limit=200` kept when their object names the table; an
event naming it reads the detail again, debounced); `Table.svelte`; `App.svelte` builds the page
for the route's table, seeded from the model under `untrack`, and passes it the figures and
events.

`ui/src/App.svelte`:

````diff
diff --git a/ui/src/App.svelte b/ui/src/App.svelte
index f63af7e32bc38e7e5a337d6a453ece567171017f..675a1d1ed719db76019ec4df8a619bbd6293728e 100644
--- a/ui/src/App.svelte
+++ b/ui/src/App.svelte
@@ -19,6 +19,9 @@
   import { PipelinePage } from './pipelines/page.svelte';
   import Pipeline from './pipelines/Pipeline.svelte';
   import { TableLines } from './tables/lines.svelte';
+  import { TablePage } from './tables/page.svelte';
+  import { seedDetail } from './tables/view';
+  import Table from './tables/Table.svelte';
   import Tables from './tables/Tables.svelte';
 
   // The server says why the session ended: its 401 or 403 page, or the sign-in.
@@ -62,6 +65,23 @@
     router.section === 'cluster' && router.rest.length === 2 && router.rest[0] === 'nodes' ? router.rest[1] : null,
   );
   let nodePage = $state<NodePage | null>(null);
+  /** The table whose page is shown: `/ui/tables/{pipeline}/{table}`. */
+  const tableAt = $derived(
+    router.section === 'tables' && router.rest.length === 2 ? { pipeline: router.rest[0], table: router.rest[1] } : null,
+  );
+  const tableKey = $derived(tableAt === null ? null : `${tableAt.pipeline}/${tableAt.table}`);
+  let tablePage = $state<TablePage | null>(null);
+  $effect(() => {
+    if (tableKey === null || !signedIn) {
+      tablePage = null;
+      return;
+    }
+    const at = untrack(() => tableAt!);
+    const p = new TablePage(api, at.pipeline, at.table, untrack(() => seedDetail(model.facts, at.pipeline, at.table)));
+    tablePage = p;
+    void p.load();
+    return p.follow(live);
+  });
   $effect(() => {
     if (nodeName === null || !signedIn) {
       nodePage = null;
@@ -181,6 +201,21 @@
         last={live.last}
         offline={live.state === 'offline'}
       />
+    {:else if tablePage !== null && tableKey === `${tablePage.pipeline}/${tablePage.table}`}
+      <!-- Each table's page starts clean: no dialog or choice carries over from the last. -->
+      {#key tablePage}
+        <Table
+          page={tablePage}
+          {model}
+          {session}
+          {api}
+          {router}
+          {now}
+          stale={live.stale(now)}
+          last={live.last}
+          offline={live.state === 'offline'}
+        />
+      {/key}
     {:else if router.section === 'tables' && router.rest.length === 0}
       <Tables {model} lines={tableLines} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else}
````

`ui/src/tables/Table.svelte`:

````diff
diff --git a/ui/src/tables/Table.svelte b/ui/src/tables/Table.svelte
new file mode 100644
index 0000000000000000000000000000000000000000..235feaa148e46cfa75c223375cbe20d1c945382f
--- /dev/null
+++ b/ui/src/tables/Table.svelte
@@ -0,0 +1,305 @@
+<script lang="ts">
+  // A table's page (Admin_Console §4, mockup 07): where it lives and how big it is; its halt, why
+  // and how to fix it; its changes, MERGE cost and commit time over a day; its columns at the
+  // source against Delta's; its history; the jobs that copied it; an operator's "Copy again".
+  import type { Client } from '../lib/api';
+  import { mayAct, noteBody } from '../lib/actions';
+  import Chart from '../lib/Chart.svelte';
+  import Dialog from '../lib/Dialog.svelte';
+  import { failingNotice, failures, staleNotice, type PartRead } from '../lib/notices';
+  import type { Router } from '../lib/router.svelte';
+  import type { Session } from '../lib/session';
+  import type { Model } from '../model/model.svelte';
+  import { activity, marks } from '../pipelines/detail';
+  import { HISTORY_SINCE_S, TABLE_PART_NAMES, TABLE_PARTS, type TablePage } from './page.svelte';
+  import { columnRows, copies, copyLines, haltPanel, jobHref, RUNBOOK, tableHeader } from './view';
+
+  interface Props {
+    page: TablePage;
+    model: Model;
+    session: Session;
+    api: Client;
+    router: Router;
+    now: number;
+    /** The live updates stopped: every number is as of `last`. */
+    stale: boolean;
+    last: number | null;
+    /** Offline: actions wait. */
+    offline: boolean;
+  }
+  let { page, model, session, api, router, now, stale, last, offline }: Props = $props();
+
+  const d = $derived(page.detail);
+  const head = $derived(d === null ? null : tableHeader(d));
+  const halt = $derived(d === null ? null : haltPanel(d, now));
+  const columns = $derived(d === null ? [] : columnRows(d.columns));
+  const jobs = $derived(d === null ? [] : copies(d.jobs, now));
+  /** Its detail not read yet: the columns and jobs aren't known, only being read. */
+  const reading = $derived(page.read.detail.at === null && page.read.detail.error === null);
+  const lines = $derived(activity(page.events, now));
+  const since = $derived(now / 1000 - HISTORY_SINCE_S);
+  const drawn = $derived(marks(page.events, since));
+  const failing = $derived(
+    failingNotice(failures(TABLE_PARTS.map((p): [string, PartRead] => [TABLE_PART_NAMES[p], page.read[p]]), now)),
+  );
+  const series = (s: string) => page.series[s] ?? [];
+  const pipelineHref = $derived(`/ui/pipelines/${encodeURIComponent(page.pipeline)}`);
+  const desired = $derived(model.facts.pipelines.find((p) => p.id === page.pipeline)?.desired_state ?? null);
+
+  let hovered = $state<string | null>(null);
+  let copying = $state(false);
+  let truncate = $state(false);
+  const blocked = $derived(
+    offline
+      ? 'Offline: actions wait until the console is live again.'
+      : desired !== null && desired !== 'running'
+        ? `${page.pipeline} is ${desired}: resume it first, then copy the table.`
+        : null,
+  );
+
+  function openCopy() {
+    truncate = false;
+    copying = true;
+  }
+
+  async function copy(note: string): Promise<string | null> {
+    try {
+      const { job_id } = await api.send<{ job_id: string }>(
+        'POST',
+        `/v1/pipelines/${encodeURIComponent(page.pipeline)}/snapshots`,
+        { tables: [page.table], truncate, ...noteBody(note) },
+      );
+      router.go(jobHref(job_id));
+      return null;
+    } catch (e) {
+      return e instanceof Error ? e.message : String(e);
+    }
+  }
+</script>
+
+{#if page.missing}
+  <h2>{page.table}</h2>
+  <p role="alert">
+    {page.pipeline} has no trace of a table {page.table}: none is configured, halted, copied or in the lake.
+  </p>
+  <a href="/ui/tables">All tables →</a>
+{:else}
+  <h2>
+    {page.table}
+    {#if head !== null}<span class="chip {head.state.tone}">{head.state.label}</span>{/if}
+  </h2>
+  {#if head !== null}
+    <p class="where muted">in <a href={pipelineHref}>{page.pipeline}</a>{head.where.slice(3 + page.pipeline.length)}</p>
+  {/if}
+  {#if mayAct(session.role)}
+    <div class="actions">
+      <button type="button" disabled={offline} onclick={openCopy}>Copy again…</button>
+    </div>
+  {/if}
+  {#if stale}
+    <p class="notice" role="status">{staleNotice(last, now)}</p>
+  {/if}
+  {#if failing !== null}
+    <p class="notice failing" role="alert">{failing}</p>
+  {/if}
+  {#if d?.live_error}
+    <p class="notice failing" role="alert">
+      The node that runs {page.pipeline} couldn't be asked ({d.live_error.error}): its figures of the table are left out.
+    </p>
+  {/if}
+
+  {#if halt !== null}
+    <section class="panel halt">
+      <h3>{halt.title}</h3>
+      <p class="detail">{halt.detail}</p>
+      <p>To fix: {halt.fix} <a href={RUNBOOK} target="_blank" rel="noopener">Runbook: a halted table →</a></p>
+      <p class="muted">{halt.dropped}</p>
+    </section>
+  {/if}
+
+  <section class="panel charts" class:stale>
+    <h3>This table, 24 h</h3>
+    <div class="three">
+      <Chart
+        label="Changes/min, 24 h"
+        unit="changes/min"
+        points={series('changes_per_minute')}
+        {since}
+        until={now / 1000}
+        marks={drawn}
+        {hovered}
+        onHover={(k) => (hovered = k)}
+        height={120}
+      />
+      <Chart
+        label="Files rewritten / MERGE, 24 h"
+        unit="files"
+        points={series('files_rewritten')}
+        {since}
+        until={now / 1000}
+        marks={drawn}
+        {hovered}
+        onHover={(k) => (hovered = k)}
+        height={120}
+      />
+      <Chart
+        label="Commit duration, 24 h"
+        unit="seconds"
+        points={series('commit_seconds')}
+        {since}
+        until={now / 1000}
+        marks={drawn}
+        {hovered}
+        onHover={(k) => (hovered = k)}
+        height={120}
+      />
+    </div>
+  </section>
+
+  <div class="cols">
+    <section class="panel" class:stale>
+      <h3>Schema · source vs Delta</h3>
+      <table class="columns">
+        <thead><tr><th>Column</th><th>Source</th><th>Delta</th><th></th></tr></thead>
+        <tbody>
+          {#each columns as c (c.name)}
+            <tr>
+              <td>{c.name}{c.key ? ' 🔑' : ''}</td>
+              <td>{c.source}</td>
+              <td>{c.delta}</td>
+              <td class={c.state.tone}>{c.state.label}</td>
+            </tr>
+          {:else}
+            <tr>
+              <td colspan="4" class="muted">
+                {reading ? 'Reading its columns…' : "No columns known: the pipeline hasn't read the table's schema yet."}
+              </td>
+            </tr>
+          {/each}
+        </tbody>
+      </table>
+    </section>
+
+    <aside>
+      <section class="panel" class:stale>
+        <h3>History of this table</h3>
+        <ul class="history">
+          {#each lines as e (e.key)}
+            <li
+              class:on={e.key === hovered}
+              class={e.severity}
+              onmouseenter={() => (hovered = e.key)}
+              onmouseleave={() => (hovered = null)}
+            >
+              <span class="when">{e.when}</span>
+              <span>{e.text}{#if e.who !== null}<span class="muted"> · {e.who}</span>{/if}</span>
+            </li>
+          {:else}
+            <li class="muted">Nothing recorded about it yet.</li>
+          {/each}
+        </ul>
+      </section>
+      <section class="panel" class:stale>
+        <h3>Snapshot jobs that copied it</h3>
+        <ul class="copies">
+          {#each jobs as j (j.href)}
+            <li><a href={j.href}>{j.job}</a> {j.text}</li>
+          {:else}
+            <li class="muted">{reading ? 'Reading its jobs…' : 'No job has copied it.'}</li>
+          {/each}
+        </ul>
+      </section>
+    </aside>
+  </div>
+
+  {#if copying && d !== null}
+    <Dialog
+      title="Copy {page.table} again?"
+      lines={copyLines(d, truncate)}
+      recorded="snapshot started by {session.name} ({session.role})"
+      confirm="Copy the table"
+      {blocked}
+      onConfirm={copy}
+      onClose={() => (copying = false)}
+    >
+      <label><input type="checkbox" bind:checked={truncate} /> Truncate the table first</label>
+    </Dialog>
+  {/if}
+{/if}
+
+<style>
+  h2 {
+    display: flex;
+    gap: 10px;
+    align-items: center;
+  }
+  .where {
+    margin: -6px 0 10px;
+  }
+  .actions {
+    display: flex;
+    gap: 6px;
+    margin-bottom: 12px;
+  }
+  .halt {
+    border-color: var(--red);
+  }
+  .halt h3 {
+    color: var(--red);
+  }
+  .detail {
+    font-family: ui-monospace, monospace;
+  }
+  .three {
+    display: grid;
+    grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
+    gap: 12px;
+  }
+  .cols {
+    display: grid;
+    grid-template-columns: 3fr 2fr;
+    gap: 12px;
+  }
+  table {
+    width: 100%;
+    border-collapse: collapse;
+  }
+  th,
+  td {
+    text-align: left;
+    padding: 4px 6px;
+    border-bottom: 1px solid var(--border);
+  }
+  td.orange {
+    color: var(--orange);
+  }
+  td.grey {
+    color: var(--text-2);
+  }
+  ul {
+    list-style: none;
+    padding: 0;
+    margin: 0;
+  }
+  .history li {
+    display: flex;
+    gap: 10px;
+    padding: 3px 4px;
+    border-radius: 4px;
+  }
+  .history li.on {
+    background: var(--bg);
+    outline: 1px solid var(--accent);
+  }
+  .history li.error .when {
+    color: var(--red);
+  }
+  .when {
+    color: var(--text-2);
+    min-width: 80px;
+    font-variant-numeric: tabular-nums;
+  }
+  .copies li {
+    padding: 2px 0;
+  }
+</style>
````

`ui/src/tables/page.svelte.ts`:

````diff
diff --git a/ui/src/tables/page.svelte.ts b/ui/src/tables/page.svelte.ts
new file mode 100644
index 0000000000000000000000000000000000000000..25be605aeb426dedea086875bda0b0c9688334a4
--- /dev/null
+++ b/ui/src/tables/page.svelte.ts
@@ -0,0 +1,133 @@
+// A table's page (Admin_Console §4, mockup 07): its detail (the worker's figures, its halt, the
+// Delta table, its columns, the jobs that copied it), its charts over a day, and its history.
+// Each part is read on its own and keeps what it had when a read fails; its pipeline's figures
+// and the events naming it come on the stream.
+
+import { HttpError, type Client } from '../lib/api';
+import type { Live } from '../lib/live.svelte';
+import type { PartRead } from '../lib/notices';
+import { REREAD_AFTER_MS } from '../model/model.svelte';
+import type { EventItem, Figures, Series, TableDetail } from '../model/types';
+import { names } from './rows';
+
+export type TablePart = 'detail' | 'history' | 'events';
+export const TABLE_PARTS: TablePart[] = ['detail', 'history', 'events'];
+/** Each part as people read it, for the notice that says which couldn't be read. */
+export const TABLE_PART_NAMES: Record<TablePart, string> = {
+  detail: 'the table',
+  history: 'its charts',
+  events: 'its history',
+};
+
+/** The charts cover a day. */
+export const HISTORY_SINCE_S = 86_400;
+export const TABLE_SERIES = ['changes_per_minute', 'files_rewritten', 'commit_seconds'] as const;
+/** The pipeline's events whose text names the table, read at most. */
+export const TABLE_EVENTS_READ = 200;
+
+export class TablePage {
+  readonly pipeline: string;
+  readonly table: string;
+  detail = $state<TableDetail | null>(null);
+  /** Each series' points, `[unix seconds, value]`, oldest first. */
+  series = $state<Record<string, [number, number][]>>({});
+  /** The events naming it, newest first. */
+  events = $state<EventItem[]>([]);
+  read = $state<Record<TablePart, PartRead>>(
+    Object.fromEntries(TABLE_PARTS.map((p) => [p, { at: null, error: null }])) as Record<TablePart, PartRead>,
+  );
+  /** The pipeline has no trace of the table. */
+  missing = $state(false);
+
+  #api: Client;
+  #now: () => number;
+  /** A MySQL table is named without its database (a PostgreSQL one is `schema.table`). */
+  #mysql: boolean;
+  #timer: ReturnType<typeof setTimeout> | undefined;
+
+  /** `seed`: what the console knows of it already, drawn until its detail is read. */
+  constructor(api: Client, pipeline: string, table: string, seed: TableDetail | null = null, now: () => number = Date.now) {
+    this.#api = api;
+    this.pipeline = pipeline;
+    this.table = table;
+    this.detail = seed;
+    this.#now = now;
+    this.#mysql = !table.includes('.');
+  }
+
+  /** Reads `parts` (every part by default), each on its own. */
+  async load(parts: TablePart[] = TABLE_PARTS): Promise<void> {
+    await Promise.all(parts.map((p) => this.#loadPart(p)));
+  }
+
+  /** Follows `live`; returns the way to stop. */
+  follow(live: Live): () => void {
+    const stops = [
+      live.onResync(() => void this.load()),
+      live.on('figures', (d) => this.figuresMsg(d as Figures)),
+      live.on('event', (d) => this.event(d as EventItem)),
+    ];
+    return () => {
+      for (const stop of stops) stop();
+      clearTimeout(this.#timer);
+    };
+  }
+
+  /** Its pipeline's figures: the worker's of this table. */
+  figuresMsg(m: Figures): void {
+    if (m.id !== this.pipeline || this.detail === null) return;
+    const t = m.tables.find((x) => x.table === this.table);
+    if (t === undefined) return;
+    this.detail.live = t;
+    this.detail.node = m.node;
+  }
+
+  /** An event naming it: kept once, at the top; its detail is read again. */
+  event(e: EventItem): void {
+    if (e.pipeline !== this.pipeline || !names(this.#mysql, e.object, this.table)) return;
+    if (this.events.some((x) => x.key === e.key)) return;
+    this.events = [e, ...this.events].slice(0, TABLE_EVENTS_READ);
+    if (this.#timer !== undefined) return;
+    this.#timer = setTimeout(() => {
+      this.#timer = undefined;
+      void this.load(['detail']);
+    }, REREAD_AFTER_MS);
+  }
+
+  async #loadPart(part: TablePart): Promise<void> {
+    const p = encodeURIComponent(this.pipeline);
+    const t = encodeURIComponent(this.table);
+    try {
+      switch (part) {
+        case 'detail':
+          try {
+            this.detail = await this.#api.get<TableDetail>(`/v1/pipelines/${p}/tables/${t}`);
+            this.missing = false;
+          } catch (e) {
+            if (!(e instanceof HttpError) || e.status !== 404) throw e;
+            this.missing = true;
+          }
+          break;
+        case 'history': {
+          const since = new Date(this.#now() - HISTORY_SINCE_S * 1000).toISOString();
+          const { series } = await this.#api.get<{ series: Series[] }>(
+            `/v1/history?pipeline=${p}&table=${t}&series=${TABLE_SERIES.join(',')}&since=${since}`,
+          );
+          this.series = Object.fromEntries(series.map((s) => [s.name, s.points]));
+          break;
+        }
+        case 'events': {
+          // The pipeline's events whose text names the table; those about another one are left.
+          const { events } = await this.#api.get<{ events: EventItem[] }>(
+            `/v1/events?object=${p}&q=${t}&limit=${TABLE_EVENTS_READ}`,
+          );
+          this.events = events.filter((e) => names(this.#mysql, e.object, this.table));
+          break;
+        }
+      }
+      this.read[part] = { at: this.#now(), error: null };
+    } catch (e) {
+      this.read[part] = { at: this.read[part].at, error: e instanceof Error ? e.message : String(e) };
+    }
+  }
+}
````

`ui/src/tables/view.ts`:

````diff
diff --git a/ui/src/tables/view.ts b/ui/src/tables/view.ts
new file mode 100644
index 0000000000000000000000000000000000000000..4e39cd57256b7a1dd5068d1d890bc343a9a20aa8
--- /dev/null
+++ b/ui/src/tables/view.ts
@@ -0,0 +1,190 @@
+// A table's page (mockup 07), worked out from its detail: the header, the halt and how to fix it,
+// its columns at the source against Delta's, the jobs that copied it, and what copying it again
+// does.
+
+import { ago, bytes, clock, duration } from '../lib/format';
+import { compact } from '../lib/series';
+import { at, tablesOf, type Facts } from '../model/facts';
+import type { Column, TableDetail, TableJob } from '../model/types';
+import { shortJob } from '../overview/attention';
+import type { Tone } from '../overview/derive';
+
+/** The site's runbook for a halted table: each code's cause and fix. */
+export const RUNBOOK = 'https://alex-karpenko.github.io/data-avalanche/runbooks/halted-table/';
+
+/** Each halt code's fix, in short (the runbook's "Fix the cause"). */
+export const FIXES: Record<string, string> = {
+  UNSAFE_DDL: 'decide whether the Delta table can keep its history; if not, drop or move it. Then copy the table again.',
+  EVOLUTION_UNSUPPORTED:
+    "as for UNSAFE_DDL; for a column whose name differs from a Delta column's by case alone, rename it at the source, or drop the Delta table. Then copy the table again.",
+  EVOLUTION_DISABLED: 'enable schema_evolution, or accept the change by hand; then copy the table again.',
+  TABLE_DROPPED:
+    'on MySQL and MariaDB check the grants first (SHOW GRANTS); remove the table from the config, or, if it was created again, copy it again.',
+  RESERVED_COLUMN_COLLISION: 'rename the column at the source, then copy the table again.',
+  NO_IDENTIFIER: 'add a primary key, or a tables.primary_key entry (reload); then copy the table again.',
+  IDENTIFIER_NOT_USABLE: 'choose other columns in tables.primary_key, or read the key column as text; then copy the table again.',
+  IDENTIFIER_NOT_IN_REPLICA_IDENTITY: 'ALTER TABLE … REPLICA IDENTITY … to cover the key; then copy the table again.',
+  NULL_IDENTIFIER: 'fix the source rows, or the key; then copy the table again.',
+  TABLE_NOT_REPLICABLE:
+    'make the table logged and published whole, or drop it from the config; for a failed read, fix what the detail names. Then copy it again.',
+  NUMERIC_OVERFLOW: 'widen the type with tables.column_type_overrides, or numeric_overflow_action: string; then copy the table again.',
+  INVALID_DATE_VALUE: 'override the column to string, or fix the rows; then copy the table again.',
+  SCHEMA_MISMATCH: 'correct the column_type_overrides entry, or drop the Delta table; then copy the table again.',
+  SINK_REJECTED: "fix what the detail names (a limit, a column, the Delta table's key), then copy the table again.",
+  SNAPSHOT_TIMEOUT: 'raise source.timeouts.snapshot, then copy the table again.',
+  COPY_CANCELLED: 'copy the table again, or retry the job that was cancelled.',
+};
+
+export interface TableHeader {
+  state: { label: string; tone: Tone };
+  /** `in orders-pg (on n2) · Delta s3://… · version 2210 · 1.9 M rows · 412 files, 3.1 GB · key id`. */
+  where: string;
+}
+
+/**
+ * What the console knows of a table before its detail is read (§8, now first): its figures, its
+ * halt, its Delta version and files; no columns or jobs yet. `null` for a table it doesn't know.
+ */
+export function seedDetail(f: Facts, pipeline: string, table: string): TableDetail | null {
+  const t = tablesOf(f).find((x) => x.pipeline === pipeline && x.table === table);
+  if (t === undefined) return null;
+  const fig = f.figures[pipeline];
+  return {
+    pipeline,
+    table,
+    as_of: fig?.as_of ?? '',
+    node: fig?.node ?? f.pipelines.find((p) => p.id === pipeline)?.holder ?? null,
+    live: { ...t },
+    live_error: null,
+    halt: t.halt === null ? null : { ...t.halt, at: '', copy: false },
+    delta: t.version === null ? null : { location: null, version: t.version, files: t.files, bytes: null, rows: null, read_at: '' },
+    delta_error: null,
+    columns: [],
+    jobs: [],
+  };
+}
+
+export function tableHeader(d: TableDetail): TableHeader {
+  const live = d.live;
+  const state: TableHeader['state'] =
+    live === null
+      ? d.halt !== null
+        ? { label: 'halted', tone: 'red' }
+        : { label: 'not streamed now', tone: 'grey' }
+      : live.halt !== null || live.state === 'halted'
+        ? { label: 'halted', tone: 'red' }
+        : live.stale
+          ? { label: 'stale', tone: 'orange' }
+          : live.state === 'snapshot'
+            ? { label: 'snapshot', tone: 'green' }
+            : live.state === 'copied'
+              ? { label: 'copied', tone: 'grey' }
+              : { label: 'running', tone: 'green' };
+  const parts = [`in ${d.pipeline}${d.node === null ? '' : ` (on ${d.node})`}`];
+  const lake = d.delta;
+  if (lake !== null) {
+    parts.push(lake.location === null ? 'Delta' : `Delta ${lake.location}`, `version ${lake.version}`);
+    if (lake.rows !== null) parts.push(`${compact(lake.rows)} rows`);
+    if (lake.files !== null) parts.push(`${lake.files} files${lake.bytes === null ? '' : `, ${bytes(lake.bytes)}`}`);
+  } else {
+    parts.push(d.delta_error === null ? 'no Delta table yet' : `Delta couldn't be read: ${d.delta_error}`);
+  }
+  const keys = d.columns.filter((c) => c.key).map((c) => c.name);
+  if (keys.length > 0) parts.push(`key ${keys.join(', ')}`);
+  return { state, where: parts.join(' · ') };
+}
+
+export interface HaltPanel {
+  /** `Halted at 13:41 · UNSAFE_DDL · 26m 0s · survives restarts and failovers`. */
+  title: string;
+  detail: string;
+  fix: string;
+  /** What its halt means for its changes, and what a copy brings back. */
+  dropped: string;
+}
+
+export function haltPanel(d: TableDetail, now: number): HaltPanel | null {
+  const h = d.halt ?? (d.live?.halt ? { ...d.live.halt, at: '', copy: false } : null);
+  if (h === null) return null;
+  const since = at(h.since);
+  return {
+    title:
+      since === null
+        ? `Halted · ${h.code} · survives restarts and failovers`
+        : `Halted at ${clock(since)} · ${h.code} · ${duration((now - since) / 1000)} · survives restarts and failovers`,
+    detail: h.detail,
+    fix: FIXES[h.code] ?? 'See the runbook for this code.',
+    dropped: `Changes to this table since ${since === null ? 'its halt' : clock(since)} are dropped, not queued: a copy is what brings it back. Rows deleted at the source meanwhile stay in Delta unless the copy truncates first.`,
+  };
+}
+
+export interface ColumnRow {
+  name: string;
+  key: boolean;
+  source: string;
+  delta: string;
+  state: { label: string; tone: Tone };
+}
+
+const COLUMN_STATES: Record<Column['state'], { label: string; tone: Tone }> = {
+  kept: { label: '', tone: 'normal' },
+  not_in_delta: { label: 'not in Delta yet', tone: 'orange' },
+  soft_dropped: { label: 'soft-dropped: kept, written NULL', tone: 'grey' },
+  lineage: { label: 'lineage', tone: 'grey' },
+  unknown: { label: "Delta's unknown", tone: 'grey' },
+};
+
+/** Its columns at the source against Delta's, in the server's order. */
+export function columnRows(columns: Column[]): ColumnRow[] {
+  return columns.map((c) => ({
+    name: c.name,
+    key: c.key,
+    source: c.source ?? '—',
+    delta: c.delta ?? '—',
+    state: COLUMN_STATES[c.state],
+  }));
+}
+
+export interface Copy {
+  job: string;
+  href: string;
+  text: string;
+}
+
+const MARKS: Record<TableJob['status'], string> = {
+  queued: 'queued',
+  running: 'running',
+  cancelling: 'cancelling',
+  completed: '✓',
+  failed: '✕ failed',
+  cancelled: 'cancelled',
+};
+
+export const jobHref = (id: string) => `/ui/snapshots/${encodeURIComponent(id)}`;
+
+/** The jobs that copied it, newest first: how each went, its rows, who asked and why. */
+export function copies(jobs: TableJob[], now: number): Copy[] {
+  return jobs.map((j) => {
+    const began = at(j.table.started_at);
+    const ended = at(j.table.ended_at);
+    const parts = [`${MARKS[j.status]} ${ago(at(j.requested_at) ?? now, now)}`, `${compact(j.table.rows_done)} rows`];
+    if (j.status === 'completed' && began !== null && ended !== null) parts.push(`took ${duration((ended - began) / 1000)}`);
+    if (j.truncate) parts.push('truncate');
+    parts.push(`by ${j.requested_by}${j.note === null ? '' : ` "${j.note}"`}`);
+    return { job: shortJob(j.job_id), href: jobHref(j.job_id), text: parts.join(' · ') };
+  });
+}
+
+/** What copying it again does: a halted table's halt is cleared; truncate or not. */
+export function copyLines(d: TableDetail, truncate: boolean): string[] {
+  const on = d.node === null ? '' : ` on ${d.node}`;
+  const halted = d.halt !== null || d.live?.halt != null;
+  return [
+    halted
+      ? `The job clears the halt, takes ${d.table}'s schema from the source and copies the table; ${d.pipeline} restarts${on} to take it, then keeps streaming.`
+      : `A job copies ${d.table} again from the source; ${d.pipeline} restarts${on} to take it, then keeps streaming.`,
+    truncate
+      ? 'Truncate empties the table first: lake readers see it empty or partly copied until its copy ends.'
+      : 'Without truncate, lake readers see the table as it is while it copies; rows deleted at the source meanwhile stay in Delta.',
+  ];
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 246 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/App.svelte ui/src/App.test.ts ui/src/tables/Table.svelte ui/src/tables/Table.test.ts ui/src/tables/fixtures.ts ui/src/tables/page.svelte.ts ui/src/tables/page.test.ts ui/src/tables/view.test.ts ui/src/tables/view.ts
git commit -m "feat(ui): a table's page — halt and its fix, charts over a day, columns, jobs and history; copy it again"
```

---

### Task 5: The snapshot jobs (`ui/src/snapshots/{rows.ts,Timeline.svelte,Snapshots.svelte}`)

**Files:**
- Modify: `ui/src/App.svelte`
- Modify: `ui/src/App.test.ts`
- Modify: `ui/src/app.css`
- Modify: `ui/src/lib/format.test.ts`
- Modify: `ui/src/lib/format.ts`
- Modify: `ui/src/lib/router.svelte.ts`
- Modify: `ui/src/lib/router.test.ts`
- Modify: `ui/src/overview/derive.ts`
- Create: `ui/src/snapshots/Snapshots.svelte`
- Create: `ui/src/snapshots/Snapshots.test.ts`
- Create: `ui/src/snapshots/Timeline.svelte`
- Create: `ui/src/snapshots/fixtures.ts`
- Create: `ui/src/snapshots/rows.test.ts`
- Create: `ui/src/snapshots/rows.ts`

**Interfaces:**
- Consumes: Task 2's `Job`, `facts.jobsUnreadable`, `rowsNav`; M16a's `lib/format.ts`,
  `overview/derive.ts`'s `Tone`, `overview/attention.ts`'s `shortJob`.
- Produces (D-M16c.5): `rows.ts`'s `TIMELINE_S = 86400`, `JOBS_REREAD_MS = 5000`, `jobHref`,
  `jobState(j)`, `tablesOf(j)`, `JobRow`, `jobRows(f, now)`, `nodeOf(f, pipeline)`, `Card`,
  `runningCards(f, now)`, `queuedLines(f, now)`, `Bar`, `Timeline`, `timeline(jobs, now, width)`,
  `Show`, `SHOWS`, `JobsQuery { show; pipeline; by }`, `parseQuery`, `queryString`, `counts`,
  `view`; `Timeline.svelte`; `format.ts`'s `stamp(at, now)`; `Tone` gains `'blue'`;
  the router follows a link drawn in SVG; `/ui/snapshots` routed.

- [ ] **Step 1: Write the failing tests**

The rows, the running cards with what lake readers see, the queued lines, the day's
lanes and bars, the view in the address; `stamp`; the router follows an SVG link; the page reads
the jobs again every 5 s while one runs or waits.

`ui/src/App.test.ts`:

````diff
diff --git a/ui/src/App.test.ts b/ui/src/App.test.ts
index a231ff341784aab779eb352b9b32490cb87fec74..18587989422fed1136cb74cb86f3bb484ccaecb8 100644
--- a/ui/src/App.test.ts
+++ b/ui/src/App.test.ts
@@ -189,6 +189,13 @@ describe('the app', () => {
     expect(asked.filter((p) => p.startsWith('/v1/events?object=a&q=public.refunds&'))).toHaveLength(1);
   });
 
+  it('shows the Snapshots page from the jobs the console read', async () => {
+    serve(operator);
+    const t = await open('/ui/snapshots');
+    expect(t.querySelector('h2')?.textContent).toBe('Snapshots');
+    expect(t.querySelector('.jobs')).not.toBeNull();
+  });
+
   it("reads a node's detail, charts and activity once as its page opens", async () => {
     const asked = serve(operator, { members: facts().cluster!.members, pipelines: [] });
     const t = await open('/ui/cluster/nodes/n2');
````

`ui/src/lib/format.test.ts`:

````diff
diff --git a/ui/src/lib/format.test.ts b/ui/src/lib/format.test.ts
index 4ce736333e116c1be563bad473c7814ebfc0c297..58d203d698d246f4253c92bc57947a095d456b3e 100644
--- a/ui/src/lib/format.test.ts
+++ b/ui/src/lib/format.test.ts
@@ -1,5 +1,5 @@
 import { describe, expect, it } from 'vitest';
-import { ago, bytes, clock, duration } from './format';
+import { ago, bytes, clock, duration, stamp } from './format';
 
 describe('the console writes', () => {
   it('a duration in its two largest units', () => {
@@ -10,6 +10,12 @@ describe('the console writes', () => {
     expect(duration(90061)).toBe('1d 1h');
   });
 
+  it("a time of today by its clock, an older one with its date", () => {
+    const now = new Date(2026, 10, 25, 14, 2).getTime();
+    expect(stamp(new Date(2026, 10, 25, 9, 5).getTime(), now)).toBe('09:05');
+    expect(stamp(new Date(2026, 10, 24, 23, 40).getTime(), now)).toBe('11-24 23:40');
+  });
+
   it('how long ago, from now', () => {
     const now = Date.UTC(2026, 10, 25, 14, 0, 0);
     expect(ago(now - 8_000, now)).toBe('8 s ago');
````

`ui/src/lib/router.test.ts`:

````diff
diff --git a/ui/src/lib/router.test.ts b/ui/src/lib/router.test.ts
index b8b0ec4940e1d5806021cbb7935e313b33ccbf6a..051ee1d0c1b1fa198feceedd54fed27a6a63ec55 100644
--- a/ui/src/lib/router.test.ts
+++ b/ui/src/lib/router.test.ts
@@ -27,6 +27,26 @@ describe('the pages', () => {
   });
 });
 
+describe("the app's links", () => {
+  it('include those drawn in a picture: a click on one moves to its page in place', () => {
+    history.replaceState(null, '', '/ui/snapshots');
+    const r = new Router();
+    const stop = r.listen();
+    const box = document.createElement('div');
+    box.innerHTML =
+      '<svg><a href="/ui/snapshots/orders-pg~0192f0c4"><rect width="4" height="4"></rect></a>' +
+      '<a href="/ui/snapshots/x" target="_blank"><rect width="4" height="4"></rect></a></svg>';
+    document.body.replaceChildren(box);
+    const rects = box.querySelectorAll('rect');
+    const followed = !rects[0].dispatchEvent(new MouseEvent('click', { button: 0, bubbles: true, cancelable: true }));
+    expect(followed).toBe(true);
+    expect(r.path).toBe('/ui/snapshots/orders-pg~0192f0c4');
+    // One that opens elsewhere is the browser's.
+    expect(rects[1].dispatchEvent(new MouseEvent('click', { button: 0, bubbles: true, cancelable: true }))).toBe(true);
+    stop();
+  });
+});
+
 describe("a page's address", () => {
   it('names the object after the section, decoded', () => {
     expect(restOf('/ui/pipelines')).toEqual([]);
````

`ui/src/snapshots/Snapshots.test.ts`:

````diff
diff --git a/ui/src/snapshots/Snapshots.test.ts b/ui/src/snapshots/Snapshots.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..d28284b00baf4973e1c7b95b37615990b439029d
--- /dev/null
+++ b/ui/src/snapshots/Snapshots.test.ts
@@ -0,0 +1,107 @@
+import { flushSync, mount, unmount } from 'svelte';
+import { afterEach, describe, expect, it, vi } from 'vitest';
+import type { Client } from '../lib/api';
+import { Router } from '../lib/router.svelte';
+import { NOW } from '../model/fixtures';
+import { Model } from '../model/model.svelte';
+import { jobFacts } from './fixtures';
+import { JOBS_REREAD_MS } from './rows';
+import Snapshots from './Snapshots.svelte';
+
+let mounted: ReturnType<typeof mount> | undefined;
+afterEach(() => {
+  if (mounted !== undefined) unmount(mounted);
+  mounted = undefined;
+});
+
+const asked: string[] = [];
+const client: Client = {
+  get: async <T,>(path: string) => {
+    asked.push(path);
+    return { jobs: jobFacts().jobs, unreadable: [] } as T;
+  },
+  send: async <T,>() => ({}) as T,
+};
+
+function render(over: { path?: string; read?: Partial<Model['read']>; unreadable?: boolean; ended?: boolean } = {}) {
+  history.replaceState(null, '', over.path ?? '/ui/snapshots');
+  const router = new Router();
+  const model = new Model(client);
+  model.facts = jobFacts();
+  if (over.ended) model.facts.jobs = model.facts.jobs.filter((j) => j.finished_at !== null);
+  if (over.unreadable) model.facts.jobsUnreadable = [{ pipeline: 'inventory', error: 'the state location: down' }];
+  Object.assign(model.read, over.read ?? {});
+  const target = document.createElement('div');
+  document.body.replaceChildren(target);
+  mounted = mount(Snapshots, { target, props: { model, router, now: NOW, stale: false, last: NOW } });
+  flushSync();
+  return { t: target, router };
+}
+
+const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
+
+describe('the Snapshots page', () => {
+  it('shows the running jobs, the queued ones, the day a lane a pipeline, then every job', () => {
+    const { t } = render();
+    expect(text(t.querySelector('.running h3'))).toBe('Running now · 2 · queued 1');
+    expect([...t.querySelectorAll('.running .card a.open')].map((a) => a.getAttribute('href'))).toEqual([
+      '/ui/snapshots/customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60',
+      '/ui/snapshots/orders-pg~0192f0c47d5e7d5e8f0a1b2c3d4e5f60',
+    ]);
+    expect(text(t.querySelector('.running .card .lake'))).toBe('public.entries is partly copied for lake readers until it ends.');
+    expect(text(t.querySelector('.queued'))).toContain("billing-mysql · invoices, waiting for the pipeline's owner to take it");
+    expect([...t.querySelectorAll('.timeline .lane-name')].map((n) => n.textContent)).toEqual(['customers', 'inventory', 'orders-pg', 'billing-mysql']);
+    const bar = t.querySelector('.timeline a[href="/ui/snapshots/inventory~a41c2b107d5e7d5e8f0a1b2c3d4e5f60"]');
+    expect(bar?.querySelector('rect')?.classList.contains('red')).toBe(true);
+    expect(bar?.querySelector('title')?.textContent).toBe('a41c2b10 failed · asked by Oleksii');
+    const rows = [...t.querySelectorAll('.jobs tbody tr')];
+    expect(rows.map((r) => r.querySelector('a.open')?.textContent)).toEqual(['5e2f0a1b', '7c3a9d5e', '0192f0c4', 'a41c2b10', '9d5e2f0a', '019aa0a1']);
+    expect([...t.querySelectorAll('.chips a')].map((a) => text(a))).toEqual([
+      'All 6',
+      'Running 2',
+      'Queued 1',
+      'Failed 1',
+      'Cancelled 1',
+      'Completed 1',
+    ]);
+    expect(text(t.querySelector('.foot'))).toContain('each pipeline keeps its 100 newest ended jobs');
+  });
+
+  it('shows the view its address names, and changes the address in place', () => {
+    const { t, router } = render({ path: '/ui/snapshots?show=running' });
+    expect(t.querySelectorAll('.jobs tbody tr')).toHaveLength(2);
+    const by = t.querySelector<HTMLSelectElement>('select[name="by"]')!;
+    expect([...by.options].map((o) => o.value)).toEqual(['', 'ci-bot', 'Oleksii']);
+    by.value = 'ci-bot';
+    by.dispatchEvent(new Event('change', { bubbles: true }));
+    flushSync();
+    expect(router.path).toBe('/ui/snapshots?show=running&by=ci-bot');
+    expect([...t.querySelectorAll('.jobs tbody a.open')].map((a) => a.textContent)).toEqual(['7c3a9d5e']);
+  });
+
+  it('reads the jobs again every 5 s while one runs or waits, and not once none does', async () => {
+    expect(JOBS_REREAD_MS).toBe(5_000);
+    vi.useFakeTimers();
+    try {
+      asked.length = 0;
+      render();
+      await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
+      expect(asked).toEqual(['/v1/snapshots']);
+      unmount(mounted!);
+      mounted = undefined;
+      await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
+      expect(asked).toHaveLength(1);
+      render({ ended: true });
+      await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
+      expect(asked).toHaveLength(1);
+    } finally {
+      vi.useRealTimers();
+    }
+  });
+
+  it("says which pipelines' jobs couldn't be read, and which parts", () => {
+    const { t } = render({ unreadable: true, read: { jobs: { at: NOW - 60_000, error: 'the server answered 503' } } });
+    expect(text(t.querySelector('.unreadable'))).toBe("inventory: the state location: down. Its jobs aren't listed.");
+    expect(text(t.querySelector('.notice.failing'))).toContain('the snapshot jobs (the server answered 503), last read 1 min ago');
+  });
+});
````

`ui/src/snapshots/fixtures.ts`:

````diff
diff --git a/ui/src/snapshots/fixtures.ts b/ui/src/snapshots/fixtures.ts
new file mode 100644
index 0000000000000000000000000000000000000000..b0c83ce05e0940f7dccd1519ed5acfe023ce5a5a
--- /dev/null
+++ b/ui/src/snapshots/fixtures.ts
@@ -0,0 +1,88 @@
+// The tests' snapshot jobs: mockup 08's, on the tests' cluster, in the API's shapes.
+
+import type { Facts } from '../model/facts';
+import { facts, iso, job, jobTable, NOW } from '../model/fixtures';
+import type { Job } from '../model/types';
+
+const MIN = 60_000;
+const HOUR = 60 * MIN;
+
+/** Two running, one queued, one failed and one cancelled within the day, one completed before it. */
+export function jobs(): Job[] {
+  return [
+    job({
+      job_id: 'billing-mysql~5e2f0a1b7d5e7d5e8f0a1b2c3d4e5f60',
+      pipeline: 'billing-mysql',
+      status: 'queued',
+      tables: [jobTable('invoices')],
+      requested_at: iso(NOW - MIN),
+    }),
+    job({
+      job_id: 'customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60',
+      pipeline: 'customers',
+      status: 'running',
+      truncate: true,
+      requested_by: 'ci-bot',
+      requested_at: iso(NOW - 32 * MIN),
+      tables: [
+        jobTable('public.accounts', { status: 'completed', rows_done: 220_000, estimate: 220_000, started_at: iso(NOW - 32 * MIN), ended_at: iso(NOW - 26 * MIN), lake: 'complete' }),
+        jobTable('public.entries', { status: 'running', rows_done: 900_000, estimate: 1_900_000, started_at: iso(NOW - 26 * MIN), lake: 'partial' }),
+        jobTable('public.balances', { estimate: 600_000 }),
+      ],
+      rows_done: 1_120_000,
+      estimate: 2_720_000,
+      rate: 18_000,
+      eta_seconds: 1320,
+    }),
+    job({
+      job_id: 'orders-pg~0192f0c47d5e7d5e8f0a1b2c3d4e5f60',
+      status: 'running',
+      requested_at: iso(NOW - 52 * MIN),
+      note: 'backfill after the 12:40 outage',
+      tables: [jobTable('public.order_items', { status: 'running', rows_done: 2_600_000, estimate: 4_200_000, started_at: iso(NOW - 51 * MIN), lake: 'as_before' })],
+      rows_done: 2_600_000,
+      estimate: 4_200_000,
+      rate: 41_000,
+      eta_seconds: 420,
+    }),
+    job({
+      job_id: 'inventory~a41c2b107d5e7d5e8f0a1b2c3d4e5f60',
+      pipeline: 'inventory',
+      status: 'failed',
+      requested_at: iso(NOW - 14 * HOUR),
+      finished_at: iso(NOW - 14 * HOUR + 31 * MIN),
+      error: 'public.items: SNAPSHOT_TIMEOUT',
+      tables: [jobTable('public.items', { status: 'failed', rows_done: 400_000, estimate: 1_100_000, started_at: iso(NOW - 14 * HOUR), ended_at: iso(NOW - 14 * HOUR + 31 * MIN) })],
+      rows_done: 400_000,
+      estimate: 1_100_000,
+    }),
+    job({
+      job_id: 'customers~9d5e2f0a7d5e7d5e8f0a1b2c3d4e5f60',
+      pipeline: 'customers',
+      status: 'cancelled',
+      requested_at: iso(NOW - 20 * HOUR),
+      finished_at: iso(NOW - 20 * HOUR + 4 * MIN),
+      cancel: { by: 'Oleksii', role: 'operator', at: iso(NOW - 20 * HOUR + 4 * MIN), note: 'wrong table' },
+      tables: [jobTable('public.contacts', { status: 'cancelled', rows_done: 100_000, estimate: 300_000 })],
+      rows_done: 100_000,
+      estimate: 300_000,
+    }),
+    job({
+      job_id: 'orders-pg~019aa0a1b2c37d5e8f0a1b2c3d4e5f60',
+      status: 'completed',
+      requested_at: iso(NOW - 50 * HOUR),
+      finished_at: iso(NOW - 49 * HOUR),
+      retry_of: 'orders-pg~01914c2b7d5e7d5e8f0a1b2c3d4e5f60',
+      tables: [jobTable('public.order_items', { status: 'completed', rows_done: 4_100_000, estimate: 4_000_000, lake: 'complete' })],
+      rows_done: 4_100_000,
+      estimate: 4_000_000,
+    }),
+  ];
+}
+
+/** The tests' cluster with mockup 08's jobs. */
+export function jobFacts(): Facts {
+  const f = facts();
+  f.jobs = jobs();
+  return f;
+}
````

`ui/src/snapshots/rows.test.ts`:

````diff
diff --git a/ui/src/snapshots/rows.test.ts b/ui/src/snapshots/rows.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..d6f97da83ee27d62cff9296d5d2d5ecca9af1756
--- /dev/null
+++ b/ui/src/snapshots/rows.test.ts
@@ -0,0 +1,85 @@
+import { describe, expect, it } from 'vitest';
+import { clock, stamp } from '../lib/format';
+import { iso, NOW } from '../model/fixtures';
+import { jobFacts, jobs } from './fixtures';
+import { counts, jobRows, parseQuery, queryString, runningCards, queuedLines, timeline, view, TIMELINE_S } from './rows';
+
+const MIN = 60_000;
+const HOUR = 60 * MIN;
+
+describe('the snapshot jobs', () => {
+  it('lists every job, the newest asked first, with its progress, who asked and its options', () => {
+    const rows = jobRows(jobFacts(), NOW);
+    expect(rows.map((r) => [r.short, r.pipeline, r.tables, r.state.label, r.state.tone, r.started, r.by, r.rows, r.took, r.options])).toEqual([
+      ['5e2f0a1b', 'billing-mysql', 'invoices', 'queued', 'grey', clock(NOW - MIN), 'Oleksii', '—', '—', ''],
+      ['7c3a9d5e', 'customers', '3 tables', 'running 41%', 'blue', clock(NOW - 32 * MIN), 'ci-bot', '1.1 M / ~2.7 M', 'ETA 22m 0s', 'truncate'],
+      ['0192f0c4', 'orders-pg', 'public.order_items', 'running 61%', 'blue', clock(NOW - 52 * MIN), 'Oleksii "backfill after the 12:40 outage"', '2.6 M / ~4.2 M', 'ETA 7m 0s', ''],
+      ['a41c2b10', 'inventory', 'public.items', 'failed', 'red', stamp(NOW - 14 * HOUR, NOW), 'Oleksii', '400 k / ~1.1 M', '31m 0s', 'public.items: SNAPSHOT_TIMEOUT'],
+      ['9d5e2f0a', 'customers', 'public.contacts', 'cancelled', 'grey', stamp(NOW - 20 * HOUR, NOW), 'Oleksii', '100 k / ~300 k', '4m 0s', 'cancelled by Oleksii "wrong table"'],
+      ['019aa0a1', 'orders-pg', 'public.order_items', 'completed', 'green', stamp(NOW - 50 * HOUR, NOW), 'Oleksii', '4.1 M / ~4 M', '1h 0m', 'retries 01914c2b'],
+    ]);
+    expect(rows[1].href).toBe('/ui/snapshots/customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60');
+    expect(rows[1].pipelineHref).toBe('/ui/pipelines/customers');
+  });
+
+  it('shows the running jobs with their progress and what lake readers see, and the queued ones', () => {
+    expect(runningCards(jobFacts(), NOW)).toEqual([
+      {
+        short: '7c3a9d5e',
+        href: '/ui/snapshots/customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60',
+        title: '7c3a9d5e · customers · 3 tables · truncate · on n1',
+        progress: '41% · table 2 of 3 · 1.1 M of ~2.7 M rows · 18 k rows/s · ETA 22m 0s',
+        by: `by ci-bot ${clock(NOW - 32 * MIN)}`,
+        lake: 'public.entries is partly copied for lake readers until it ends.',
+      },
+      {
+        short: '0192f0c4',
+        href: '/ui/snapshots/orders-pg~0192f0c47d5e7d5e8f0a1b2c3d4e5f60',
+        title: '0192f0c4 · orders-pg · public.order_items · on n2',
+        progress: '61% · 2.6 M of ~4.2 M rows · 41 k rows/s · ETA 7m 0s',
+        by: `by Oleksii ${clock(NOW - 52 * MIN)} "backfill after the 12:40 outage"`,
+        lake: null,
+      },
+    ]);
+    expect(queuedLines(jobFacts(), NOW)).toEqual([
+      {
+        short: '5e2f0a1b',
+        href: '/ui/snapshots/billing-mysql~5e2f0a1b7d5e7d5e8f0a1b2c3d4e5f60',
+        text: `billing-mysql · invoices, waiting for the pipeline's owner to take it (asked ${clock(NOW - MIN)})`,
+      },
+    ]);
+  });
+
+  it('draws the last 24 hours a lane a pipeline, each job a bar from its ask to its end', () => {
+    expect(TIMELINE_S).toBe(86_400);
+    const t = timeline(jobs(), NOW, 1000);
+    expect(t.lanes.map((l) => l.pipeline)).toEqual(['customers', 'inventory', 'orders-pg', 'billing-mysql']);
+    const customers = t.lanes[0].bars;
+    expect(customers.map((b) => [b.short, b.tone, Math.round(b.x), Math.round(b.w)])).toEqual([
+      ['7c3a9d5e', 'blue', 978, 22],
+      ['9d5e2f0a', 'grey', 167, 3],
+    ]);
+    expect(customers[0].title).toBe('7c3a9d5e running 41% · asked by ci-bot');
+    // A bar shorter than 2 is drawn 2 wide: it stays one to hover and click.
+    expect(t.lanes[3].bars.map((b) => [b.short, b.w])).toEqual([['5e2f0a1b', 2]]);
+    expect(t.ticks.map((k) => k.label)).toEqual([...t.ticks.slice(0, -1).map((k) => k.label), 'now']);
+    expect(t.ticks.every((k) => k.x >= 0 && k.x <= 1000)).toBe(true);
+  });
+
+  it('keeps its view in the address: a status, a pipeline, who asked', () => {
+    const q = parseQuery(new URLSearchParams('show=failed&pipeline=inventory&by=Oleksii'));
+    expect(q).toEqual({ show: 'failed', pipeline: 'inventory', by: 'Oleksii' });
+    expect(queryString(q)).toBe('?show=failed&pipeline=inventory&by=Oleksii');
+    expect(queryString(parseQuery(new URLSearchParams('show=nope')))).toBe('');
+    const all = jobRows(jobFacts(), NOW);
+    expect(counts(all)).toEqual({ all: 6, running: 2, queued: 1, failed: 1, cancelled: 1, completed: 1 });
+    expect(view(all, q).map((r) => r.short)).toEqual(['a41c2b10']);
+    expect(view(all, { show: 'all', pipeline: null, by: 'ci-bot' }).map((r) => r.short)).toEqual(['7c3a9d5e']);
+    // A cancel asked and not yet done is running still, and says so.
+    const f = jobFacts();
+    f.jobs[2] = { ...f.jobs[2], status: 'cancelling', cancel: { by: 'Oleksii', role: 'operator', at: iso(NOW - MIN), note: null } };
+    const cancelling = jobRows(f, NOW).find((r) => r.short === '0192f0c4')!;
+    expect([cancelling.state, cancelling.options]).toEqual([{ label: 'cancelling', tone: 'orange' }, 'cancelled by Oleksii']);
+    expect(counts(jobRows(f, NOW)).running).toBe(2);
+  });
+});
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 3 failed, 246 passed, and `snapshots/{rows,Snapshots}.test.ts` can't load (`./rows`,
`./Snapshots.svelte` aren't there): `App.test.ts`'s `shows the Snapshots page from the jobs the
console read`, `format.test.ts`'s `a time of today by its clock, an older one with its date`
(`stamp` isn't there), `router.test.ts`'s `include those drawn in a picture: a click on one moves
to its page in place`.

- [ ] **Step 3: Implement**

`rows.ts`; `Timeline.svelte` (lanes, bars as SVG `rect`s inside links, the ticks); the
page with its interval (`onMount`, cleared on leave); `stamp`; `.chip.blue`; the router's SVG
links.

`ui/src/App.svelte`:

````diff
diff --git a/ui/src/App.svelte b/ui/src/App.svelte
index 675a1d1ed719db76019ec4df8a619bbd6293728e..532cf9b2fb8b93ab2a7a315ddc9ae78f2d6a29d7 100644
--- a/ui/src/App.svelte
+++ b/ui/src/App.svelte
@@ -18,6 +18,7 @@
   import List from './pipelines/List.svelte';
   import { PipelinePage } from './pipelines/page.svelte';
   import Pipeline from './pipelines/Pipeline.svelte';
+  import Snapshots from './snapshots/Snapshots.svelte';
   import { TableLines } from './tables/lines.svelte';
   import { TablePage } from './tables/page.svelte';
   import { seedDetail } from './tables/view';
@@ -216,6 +217,8 @@
           offline={live.state === 'offline'}
         />
       {/key}
+    {:else if router.section === 'snapshots' && router.rest.length === 0}
+      <Snapshots {model} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else if router.section === 'tables' && router.rest.length === 0}
       <Tables {model} lines={tableLines} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else}
````

`ui/src/app.css`:

````diff
diff --git a/ui/src/app.css b/ui/src/app.css
index cb9eae5e001c75a3f775529bdd5cc9b89a415f99..de751e44d41ff503d137d6c6cef32ccbb7ef1223 100644
--- a/ui/src/app.css
+++ b/ui/src/app.css
@@ -17,6 +17,7 @@
   --orange-bg: rgba(255, 159, 10, 0.18);
   --yellow-bg: rgba(230, 194, 0, 0.18);
   --red-bg: rgba(255, 59, 48, 0.14);
+  --blue-bg: rgba(0, 122, 255, 0.16);
   --grey-bg: rgba(142, 142, 147, 0.18);
   color-scheme: light dark;
   font: 13px/1.45 system-ui, -apple-system, 'Segoe UI', sans-serif;
@@ -122,6 +123,10 @@ button {
   background: var(--green-bg);
 }
 
+.chip.blue {
+  background: var(--blue-bg);
+}
+
 .chip.orange {
   background: var(--orange-bg);
 }
````

`ui/src/lib/format.ts`:

````diff
diff --git a/ui/src/lib/format.ts b/ui/src/lib/format.ts
index 58c0aa02d6babd255a8f5c94afd6c73e6953c988..dc6e910b64e35ba9bfb252a159f20b1f0eba0397 100644
--- a/ui/src/lib/format.ts
+++ b/ui/src/lib/format.ts
@@ -39,3 +39,11 @@ export function clock(at: number, seconds = false): string {
   const hm = `${two(d.getHours())}:${two(d.getMinutes())}`;
   return seconds ? `${hm}:${two(d.getSeconds())}` : hm;
 }
+
+/** A time as a list writes it: today's by its clock, an older one with its date too (`11-24 23:40`). */
+export function stamp(at: number, now: number): string {
+  const d = new Date(at);
+  if (d.toDateString() === new Date(now).toDateString()) return clock(at);
+  const two = (n: number) => String(n).padStart(2, '0');
+  return `${two(d.getMonth() + 1)}-${two(d.getDate())} ${clock(at)}`;
+}
````

`ui/src/lib/router.svelte.ts`:

````diff
diff --git a/ui/src/lib/router.svelte.ts b/ui/src/lib/router.svelte.ts
index cc9800715308c012fa0b5cf27344d124203b66de..15eaa88ab43704341b74360b504f42b2b785bf1e 100644
--- a/ui/src/lib/router.svelte.ts
+++ b/ui/src/lib/router.svelte.ts
@@ -45,6 +45,14 @@ export function isAppLink(a: HTMLAnchorElement, e: MouseEvent): boolean {
   return path.startsWith('/ui/') && !SERVER.some((p) => path === p || path.startsWith(p));
 }
 
+/** A link drawn in a picture (an SVG `<a>`), as the page's own links are read. */
+function asLink(svg: Element): HTMLAnchorElement {
+  const a = document.createElement('a');
+  a.href = svg.getAttribute('href') ?? '';
+  a.target = svg.getAttribute('target') ?? '';
+  return a;
+}
+
 /** Where the page is: its path and query. */
 export class Router {
   path = $state(location.pathname + location.search);
@@ -57,7 +65,8 @@ export class Router {
   /** Follows the app's links, and Back and Forward; returns the way to stop. */
   listen(): () => void {
     const click = (e: MouseEvent) => {
-      const a = (e.target as Element | null)?.closest('a');
+      const found = (e.target as Element | null)?.closest('a');
+      const a = found instanceof SVGElement ? asLink(found) : found;
       if (a === null || a === undefined || !isAppLink(a, e)) return;
       e.preventDefault();
       this.go(a.pathname + a.search);
````

`ui/src/overview/derive.ts`:

````diff
diff --git a/ui/src/overview/derive.ts b/ui/src/overview/derive.ts
index 606588f1fdfe9ed6dbf11614a2e6602241dd2013..196212ec36e710efe9397a8714fee59cc8a07d6e 100644
--- a/ui/src/overview/derive.ts
+++ b/ui/src/overview/derive.ts
@@ -4,7 +4,8 @@ import { ago, bytes, duration } from '../lib/format';
 import { FAILED_WITHIN_S, LAG_TARGET_S, walPast } from './attention';
 import { at, lagOf, tablesOf, type Facts } from '../model/facts';
 
-export type Tone = 'normal' | 'green' | 'orange' | 'red' | 'grey';
+/** A state's colour; `blue` is a snapshot job's running. */
+export type Tone = 'normal' | 'green' | 'blue' | 'orange' | 'red' | 'grey';
 
 export interface Tile {
   key: string;
````

`ui/src/snapshots/Snapshots.svelte`:

````diff
diff --git a/ui/src/snapshots/Snapshots.svelte b/ui/src/snapshots/Snapshots.svelte
new file mode 100644
index 0000000000000000000000000000000000000000..581091e5dc226b6e3bc05f585cf51bca3ce39743
--- /dev/null
+++ b/ui/src/snapshots/Snapshots.svelte
@@ -0,0 +1,186 @@
+<script lang="ts">
+  // The Snapshots section (Admin_Console §4, mockup 08): the running jobs with their progress and
+  // what lake readers see, the queued ones, the last 24 hours a lane a pipeline, then every job
+  // with its parameters, who asked, its progress and how it ended; filters in the address.
+  import { onMount } from 'svelte';
+  import { rowsNav } from '../lib/lists';
+  import { failingNotice, failures, staleNotice } from '../lib/notices';
+  import type { Router } from '../lib/router.svelte';
+  import { PART_NAMES, type Model } from '../model/model.svelte';
+  import {
+    counts,
+    JOBS_REREAD_MS,
+    jobRows,
+    parseQuery,
+    queryString,
+    queuedLines,
+    runningCards,
+    SHOWS,
+    timeline,
+    view,
+    type JobsQuery,
+  } from './rows';
+  import Timeline from './Timeline.svelte';
+
+  interface Props {
+    model: Model;
+    router: Router;
+    now: number;
+    /** The live updates stopped: every number is as of `last`. */
+    stale: boolean;
+    last: number | null;
+  }
+  let { model, router, now, stale, last }: Props = $props();
+
+  const WIDTH = 720;
+  const q = $derived(parseQuery(router.query));
+  const all = $derived(jobRows(model.facts, now));
+  const shown = $derived(view(all, q));
+  const n = $derived(counts(all));
+  const cards = $derived(runningCards(model.facts, now));
+  const queued = $derived(queuedLines(model.facts, now));
+  const day = $derived(timeline(model.facts.jobs, now, WIDTH));
+  const pipelines = $derived([...new Set([...model.facts.pipelines.map((p) => p.id), ...all.map((r) => r.pipeline)])].sort());
+  const askers = $derived([...new Set(all.map((r) => r.requestedBy))].sort((a, b) => a.localeCompare(b)));
+  const failing = $derived(failingNotice(failures([[PART_NAMES.jobs, model.read.jobs]], now)));
+
+  onMount(() => {
+    const timer = setInterval(() => {
+      if (model.facts.jobs.some((j) => j.finished_at === null)) void model.load(['jobs']);
+    }, JOBS_REREAD_MS);
+    return () => clearInterval(timer);
+  });
+
+  const at = (l: JobsQuery) => `/ui/snapshots${queryString(l)}`;
+  const set = (change: Partial<JobsQuery>) => router.replace(at({ ...q, ...change }));
+</script>
+
+<h2>Snapshots</h2>
+{#if stale}
+  <p class="notice" role="status">{staleNotice(last, now)}</p>
+{/if}
+{#if failing !== null}
+  <p class="notice failing" role="alert">{failing}</p>
+{/if}
+{#each model.facts.jobsUnreadable as u (u.pipeline)}
+  <p class="notice failing unreadable" role="alert">{u.pipeline}: {u.error}. Its jobs aren't listed.</p>
+{/each}
+
+<section class="panel running" class:stale>
+  <h3>Running now · {cards.length} · queued {queued.length}</h3>
+  {#each cards as c (c.href)}
+    <div class="card">
+      <p><a class="open" href={c.href}>{c.short}</a> {c.title.slice(c.short.length)}</p>
+      <p>{c.progress}</p>
+      <p class="muted">{c.by}</p>
+      {#if c.lake !== null}<p class="lake">{c.lake}</p>{/if}
+    </div>
+  {:else}
+    <p class="muted">No job runs now.</p>
+  {/each}
+  {#each queued as j (j.href)}
+    <p class="queued">Queued: <a href={j.href}>{j.short}</a> {j.text}</p>
+  {/each}
+</section>
+
+<section class="panel" class:stale>
+  <h3>Last 24 hours</h3>
+  <Timeline t={day} width={WIDTH} />
+</section>
+
+<section class="panel" class:stale>
+  <h3>All jobs</h3>
+  <nav class="chips" aria-label="Show">
+    {#each SHOWS as s (s.id)}
+      <a
+        href={at({ ...q, show: s.id })}
+        aria-current={q.show === s.id ? 'true' : undefined}
+        onclick={(e) => (e.preventDefault(), set({ show: s.id }))}
+      >
+        {s.label} <b>{n[s.id]}</b>
+      </a>
+    {/each}
+  </nav>
+  <div class="filters">
+    <label>
+      Pipeline
+      <select name="pipeline" value={q.pipeline ?? ''} onchange={(e) => set({ pipeline: e.currentTarget.value || null })}>
+        <option value="">any</option>
+        {#each pipelines as id (id)}<option value={id}>{id}</option>{/each}
+      </select>
+    </label>
+    <label>
+      Started by
+      <select name="by" value={q.by ?? ''} onchange={(e) => set({ by: e.currentTarget.value || null })}>
+        <option value="">anyone</option>
+        {#each askers as who (who)}<option value={who}>{who}</option>{/each}
+      </select>
+    </label>
+  </div>
+  <table class="jobs" {@attach rowsNav((to) => router.go(to))}>
+    <thead>
+      <tr>
+        <th>Job</th><th>Pipeline</th><th>Tables</th><th>State</th><th>Started</th><th>By</th><th>Rows</th><th>Took / ETA</th><th>Options</th>
+      </tr>
+    </thead>
+    <tbody>
+      {#each shown as r (r.id)}
+        <tr>
+          <td><a class="open" href={r.href}>{r.short}</a></td>
+          <td><a href={r.pipelineHref}>{r.pipeline}</a></td>
+          <td>{r.tables}</td>
+          <td><span class="chip {r.state.tone}">{r.state.label}</span></td>
+          <td>{r.started}</td>
+          <td class="by">{r.by}</td>
+          <td>{r.rows}</td>
+          <td>{r.took}</td>
+          <td class="muted">{r.options}</td>
+        </tr>
+      {:else}
+        <tr><td colspan="9" class="muted">No job shown: change the filters.</td></tr>
+      {/each}
+    </tbody>
+  </table>
+  <p class="muted foot">
+    A job is shown by the first 8 characters of its id's uuid; its page has the full id. The list
+    has every running and queued job, and each pipeline keeps its 100 newest ended jobs.
+  </p>
+</section>
+
+<style>
+  .card {
+    border: 1px solid var(--border);
+    border-radius: 6px;
+    padding: 6px 10px;
+    margin-bottom: 8px;
+  }
+  .card p {
+    margin: 2px 0;
+  }
+  .lake {
+    color: var(--orange);
+  }
+  table {
+    width: 100%;
+    border-collapse: collapse;
+  }
+  th,
+  td {
+    text-align: left;
+    padding: 5px 8px;
+    border-bottom: 1px solid var(--border);
+    white-space: nowrap;
+  }
+  td.by {
+    white-space: normal;
+  }
+  tbody tr {
+    cursor: pointer;
+  }
+  tbody tr:hover {
+    background: var(--bg);
+  }
+  .foot {
+    margin-top: 8px;
+  }
+</style>
````

`ui/src/snapshots/Timeline.svelte`:

````diff
diff --git a/ui/src/snapshots/Timeline.svelte b/ui/src/snapshots/Timeline.svelte
new file mode 100644
index 0000000000000000000000000000000000000000..d2257ace88ed58eb7460d68c9dd32323c2ed7519
--- /dev/null
+++ b/ui/src/snapshots/Timeline.svelte
@@ -0,0 +1,64 @@
+<script lang="ts">
+  // The last 24 hours a lane a pipeline (mockup 08): each job a bar from its ask to its end,
+  // coloured by its state, its state said in its title too; a bar opens its job.
+  import type { Timeline } from './rows';
+
+  let { t, width }: { t: Timeline; width: number } = $props();
+
+  const LANE = 18;
+  const NAMES = 120;
+  const height = $derived(t.lanes.length * LANE + 18);
+</script>
+
+{#if t.lanes.length === 0}
+  <p class="muted">No job ran in the last 24 hours.</p>
+{:else}
+  <svg class="timeline" viewBox="0 0 {NAMES + width} {height}" role="img" aria-label="The snapshot jobs of the last 24 hours">
+    {#each t.lanes as lane, i (lane.pipeline)}
+      <text class="lane-name" x="0" y={i * LANE + 12}>{lane.pipeline}</text>
+      <line class="lane" x1={NAMES} x2={NAMES + width} y1={i * LANE + 8} y2={i * LANE + 8} />
+      {#each lane.bars as b (b.href)}
+        <a href={b.href}>
+          <title>{b.title}</title>
+          <rect class={b.tone} x={NAMES + b.x} y={i * LANE + 2} width={b.w} height={LANE - 6} rx="2" />
+        </a>
+      {/each}
+    {/each}
+    {#each t.ticks as k (k.label)}
+      <text class="tick" x={NAMES + k.x} y={height - 2}>{k.label}</text>
+    {/each}
+  </svg>
+  <p class="muted">Green completed · blue running · red failed · grey queued or cancelled. Hover a bar for its job; click to open it.</p>
+{/if}
+
+<style>
+  svg {
+    width: 100%;
+    height: auto;
+  }
+  text {
+    fill: var(--text-2);
+    font-size: 11px;
+  }
+  .tick {
+    text-anchor: middle;
+  }
+  .lane {
+    stroke: var(--border);
+  }
+  rect {
+    fill: var(--grey);
+  }
+  rect.green {
+    fill: var(--green);
+  }
+  rect.blue {
+    fill: var(--accent);
+  }
+  rect.orange {
+    fill: var(--orange);
+  }
+  rect.red {
+    fill: var(--red);
+  }
+</style>
````

`ui/src/snapshots/rows.ts`:

````diff
diff --git a/ui/src/snapshots/rows.ts b/ui/src/snapshots/rows.ts
new file mode 100644
index 0000000000000000000000000000000000000000..0eb73ef7456fc970e2cfeeb9d3a62079cb7378f2
--- /dev/null
+++ b/ui/src/snapshots/rows.ts
@@ -0,0 +1,280 @@
+// The snapshot jobs (mockup 08): the running ones with their progress, the queued ones, the last
+// 24 hours a lane a pipeline, then every job the newest asked first. The list's filters live in
+// the address, as every list's.
+
+import { clock, duration, stamp } from '../lib/format';
+import { compact } from '../lib/series';
+import { at, type Facts } from '../model/facts';
+import type { Job, JobStatus } from '../model/types';
+import { shortJob } from '../overview/attention';
+import type { Tone } from '../overview/derive';
+
+/** The timeline's span. */
+export const TIMELINE_S = 86_400;
+/**
+ * While a job runs or waits, the jobs are read again this often: a job's progress comes on no
+ * event, only its end does.
+ */
+export const JOBS_REREAD_MS = 5_000;
+/** The narrowest bar drawn, so a short job stays one to hover and click. */
+const MIN_BAR = 2;
+
+export const jobHref = (id: string) => `/ui/snapshots/${encodeURIComponent(id)}`;
+const pipelineHref = (id: string) => `/ui/pipelines/${encodeURIComponent(id)}`;
+
+const TONES: Record<JobStatus, Tone> = {
+  queued: 'grey',
+  running: 'blue',
+  cancelling: 'orange',
+  completed: 'green',
+  failed: 'red',
+  cancelled: 'grey',
+};
+
+/** Its share copied: `41%`, `null` without every table's estimate. */
+function share(j: Job): string | null {
+  return j.estimate ? `${Math.min(99, Math.floor((j.rows_done / j.estimate) * 100))}%` : null;
+}
+
+/** Its state: `running 41%`, `cancelling`, `failed`. */
+export function jobState(j: Job): { label: string; tone: Tone } {
+  const pct = j.status === 'running' ? share(j) : null;
+  return { label: pct === null ? j.status : `${j.status} ${pct}`, tone: TONES[j.status] };
+}
+
+/** Its tables: one by name, more by their count. */
+export const tablesOf = (j: Job) => (j.tables.length === 1 ? j.tables[0].table : `${j.tables.length} tables`);
+
+/** Its rows copied against the source's estimate: `2.6 M / ~4.2 M`. */
+function rowsOf(j: Job): string {
+  if (j.status === 'queued') return '—';
+  return `${compact(j.rows_done)}${j.estimate === null ? '' : ` / ~${compact(j.estimate)}`}`;
+}
+
+/** Who cancelled it, and why. */
+const cancelOf = (j: Job) =>
+  j.cancel === null ? null : `cancelled by ${j.cancel.by}${j.cancel.note === null ? '' : ` "${j.cancel.note}"`}`;
+
+export interface JobRow {
+  id: string;
+  short: string;
+  href: string;
+  pipeline: string;
+  pipelineHref: string;
+  tables: string;
+  status: JobStatus;
+  state: { label: string; tone: Tone };
+  /** When it was asked. */
+  started: string;
+  /** Who asked, and why. */
+  by: string;
+  requestedBy: string;
+  rows: string;
+  /** How long it took, or its ETA while it runs. */
+  took: string;
+  /** Truncate, its error, who cancelled it, the job it retries. */
+  options: string;
+}
+
+/** Every job, the newest asked first. */
+export function jobRows(f: Facts, now: number): JobRow[] {
+  return [...f.jobs]
+    .sort((a, b) => (at(b.requested_at) ?? 0) - (at(a.requested_at) ?? 0) || b.job_id.localeCompare(a.job_id))
+    .map((j) => {
+      const asked = at(j.requested_at) ?? now;
+      const ended = at(j.finished_at);
+      const options = [
+        j.truncate ? 'truncate' : null,
+        j.error,
+        cancelOf(j),
+        j.retry_of === null ? null : `retries ${shortJob(j.retry_of)}`,
+      ].filter((o) => o !== null);
+      return {
+        id: j.job_id,
+        short: shortJob(j.job_id),
+        href: jobHref(j.job_id),
+        pipeline: j.pipeline,
+        pipelineHref: pipelineHref(j.pipeline),
+        tables: tablesOf(j),
+        status: j.status,
+        state: jobState(j),
+        started: stamp(asked, now),
+        by: `${j.requested_by}${j.note === null ? '' : ` "${j.note}"`}`,
+        requestedBy: j.requested_by,
+        rows: rowsOf(j),
+        took:
+          ended !== null
+            ? duration((ended - asked) / 1000)
+            : j.eta_seconds !== null
+              ? `ETA ${duration(j.eta_seconds)}`
+              : '—',
+        options: options.join(' · '),
+      };
+    });
+}
+
+/** The node that runs a pipeline: its live figures', else its lease holder. */
+function nodeOf(f: Facts, pipeline: string): string | null {
+  return f.figures[pipeline]?.node ?? f.pipelines.find((p) => p.id === pipeline)?.holder ?? null;
+}
+
+export interface Card {
+  short: string;
+  href: string;
+  /** `7c3a9d5e · customers · 3 tables · truncate · on n1`. */
+  title: string;
+  /** `41% · table 2 of 3 · 1.1 M of ~2.7 M rows · 18 k rows/s · ETA 22m 0s`. */
+  progress: string;
+  /** `by ci-bot 13:30 "why"`. */
+  by: string;
+  /** The tables lake readers see empty or partly copied until it ends; `null` for none. */
+  lake: string | null;
+}
+
+/** The running jobs (and those cancelling), the newest asked first. */
+export function runningCards(f: Facts, now: number): Card[] {
+  return [...f.jobs]
+    .filter((j) => j.status === 'running' || j.status === 'cancelling')
+    .sort((a, b) => (at(b.requested_at) ?? 0) - (at(a.requested_at) ?? 0))
+    .map((j) => {
+      const node = nodeOf(f, j.pipeline);
+      const title = [shortJob(j.job_id), j.pipeline, tablesOf(j), j.truncate ? 'truncate' : null, node === null ? null : `on ${node}`];
+      const done = j.tables.filter((t) => t.status === 'completed').length;
+      const progress = [
+        j.status === 'cancelling' ? 'cancelling' : share(j),
+        j.tables.length > 1 ? `table ${Math.min(done + 1, j.tables.length)} of ${j.tables.length}` : null,
+        `${compact(j.rows_done)}${j.estimate === null ? '' : ` of ~${compact(j.estimate)}`} rows`,
+        j.rate === null ? null : `${compact(j.rate)} rows/s`,
+        j.eta_seconds === null ? null : `ETA ${duration(j.eta_seconds)}`,
+      ];
+      const seen = j.tables.filter((t) => t.lake === 'empty' || t.lake === 'partial');
+      const lake =
+        seen.length === 0
+          ? null
+          : seen.length === 1
+            ? `${seen[0].table} is ${seen[0].lake === 'empty' ? 'empty' : 'partly copied'} for lake readers until it ends.`
+            : `${seen.map((t) => t.table).join(', ')} are empty or partly copied for lake readers until it ends.`;
+      return {
+        short: shortJob(j.job_id),
+        href: jobHref(j.job_id),
+        title: title.filter((p) => p !== null).join(' · '),
+        progress: progress.filter((p) => p !== null).join(' · '),
+        by: `by ${j.requested_by} ${clock(at(j.requested_at) ?? now)}${j.note === null ? '' : ` "${j.note}"`}`,
+        lake,
+      };
+    });
+}
+
+/** The queued jobs, waiting for their pipeline's owner to take them, the oldest first. */
+export function queuedLines(f: Facts, now: number): { short: string; href: string; text: string }[] {
+  return [...f.jobs]
+    .filter((j) => j.status === 'queued')
+    .sort((a, b) => (at(a.requested_at) ?? 0) - (at(b.requested_at) ?? 0))
+    .map((j) => ({
+      short: shortJob(j.job_id),
+      href: jobHref(j.job_id),
+      text: `${j.pipeline} · ${tablesOf(j)}, waiting for the pipeline's owner to take it (asked ${clock(at(j.requested_at) ?? now)})`,
+    }));
+}
+
+export interface Bar {
+  short: string;
+  href: string;
+  x: number;
+  w: number;
+  tone: Tone;
+  /** `a41c2b10 failed · asked by Oleksii`. */
+  title: string;
+}
+
+export interface Timeline {
+  /** A pipeline's jobs of the day, the pipeline whose first began earliest first. */
+  lanes: { pipeline: string; bars: Bar[] }[];
+  ticks: { x: number; label: string }[];
+}
+
+/** The last 24 hours, `width` wide: each job a bar from its ask to its end (or now). */
+export function timeline(jobs: Job[], now: number, width: number): Timeline {
+  const from = now - TIMELINE_S * 1000;
+  const x = (t: number) => ((t - from) / (TIMELINE_S * 1000)) * width;
+  const by = new Map<string, { start: number; bars: Bar[] }>();
+  for (const j of jobs) {
+    const asked = at(j.requested_at) ?? now;
+    const ended = at(j.finished_at) ?? now;
+    if (ended < from) continue;
+    const start = Math.max(asked, from);
+    const lane = by.get(j.pipeline) ?? { start, bars: [] };
+    lane.start = Math.min(lane.start, start);
+    lane.bars.push({
+      short: shortJob(j.job_id),
+      href: jobHref(j.job_id),
+      x: x(start),
+      w: Math.max(MIN_BAR, x(ended) - x(start)),
+      tone: TONES[j.status],
+      title: `${shortJob(j.job_id)} ${jobState(j).label} · asked by ${j.requested_by}`,
+    });
+    by.set(j.pipeline, lane);
+  }
+  const lanes = [...by.entries()]
+    .sort(([a, x], [b, y]) => x.start - y.start || a.localeCompare(b))
+    .map(([pipeline, l]) => ({ pipeline, bars: l.bars.sort((a, b) => b.x - a.x) }));
+  const day = new Date(now).toDateString();
+  const ticks = [0, 1, 2, 3].map((k) => {
+    const t = from + k * 6 * 3_600_000;
+    return { x: x(t), label: `${new Date(t).toDateString() === day ? '' : 'yday '}${clock(t)}` };
+  });
+  return { lanes, ticks: [...ticks, { x: width, label: 'now' }] };
+}
+
+export type Show = 'all' | 'running' | 'queued' | 'failed' | 'cancelled' | 'completed';
+export const SHOWS: { id: Show; label: string }[] = [
+  { id: 'all', label: 'All' },
+  { id: 'running', label: 'Running' },
+  { id: 'queued', label: 'Queued' },
+  { id: 'failed', label: 'Failed' },
+  { id: 'cancelled', label: 'Cancelled' },
+  { id: 'completed', label: 'Completed' },
+];
+
+/** The list's view, as its address keeps it. */
+export interface JobsQuery {
+  show: Show;
+  pipeline: string | null;
+  /** Who asked. */
+  by: string | null;
+}
+
+export function parseQuery(q: URLSearchParams): JobsQuery {
+  const show = q.get('show');
+  return {
+    show: SHOWS.some((s) => s.id === show) ? (show as Show) : 'all',
+    pipeline: q.get('pipeline') || null,
+    by: q.get('by') || null,
+  };
+}
+
+/** The query of `l`, `''` for the default view. */
+export function queryString(l: JobsQuery): string {
+  const q = new URLSearchParams();
+  if (l.show !== 'all') q.set('show', l.show);
+  if (l.pipeline !== null) q.set('pipeline', l.pipeline);
+  if (l.by !== null) q.set('by', l.by);
+  const s = q.toString();
+  return s === '' ? '' : `?${s}`;
+}
+
+/** A cancel asked and not yet done is running still. */
+function shows(r: JobRow, show: Show): boolean {
+  return show === 'all' || r.status === show || (show === 'running' && r.status === 'cancelling');
+}
+
+export function counts(all: JobRow[]): Record<Show, number> {
+  return Object.fromEntries(SHOWS.map((s) => [s.id, all.filter((r) => shows(r, s.id)).length])) as Record<Show, number>;
+}
+
+/** The rows `l` shows, the newest asked first. */
+export function view(all: JobRow[], l: JobsQuery): JobRow[] {
+  return all.filter(
+    (r) => shows(r, l.show) && (l.pipeline === null || r.pipeline === l.pipeline) && (l.by === null || r.requestedBy === l.by),
+  );
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 257 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/App.svelte ui/src/App.test.ts ui/src/app.css ui/src/lib/format.test.ts ui/src/lib/format.ts ui/src/lib/router.svelte.ts ui/src/lib/router.test.ts ui/src/overview/derive.ts ui/src/snapshots/Snapshots.svelte ui/src/snapshots/Snapshots.test.ts ui/src/snapshots/Timeline.svelte ui/src/snapshots/fixtures.ts ui/src/snapshots/rows.test.ts ui/src/snapshots/rows.ts
git commit -m "feat(ui): the snapshot jobs — running and queued, the day's timeline a lane a pipeline, every job with its view in the address"
```

---

### Task 6: A job's page (`ui/src/snapshots/{view.ts,page.svelte.ts,Job.svelte}`)

**Files:**
- Modify: `ui/src/App.svelte`
- Modify: `ui/src/App.test.ts`
- Create: `ui/src/snapshots/Job.svelte`
- Create: `ui/src/snapshots/Job.test.ts`
- Modify: `ui/src/snapshots/fixtures.ts`
- Create: `ui/src/snapshots/page.svelte.ts`
- Create: `ui/src/snapshots/page.test.ts`
- Modify: `ui/src/snapshots/rows.ts`
- Create: `ui/src/snapshots/view.test.ts`
- Create: `ui/src/snapshots/view.ts`

**Interfaces:**
- Consumes: Task 5's `jobState`, `jobHref`, `nodeOf`; M16a's `Chart`, `lib/notices.ts`.
- Produces (D-M16c.6): `view.ts`'s `JobHeader`, `jobHeader(j, f, now)`, `JobTableRow`,
  `jobTables(j)`, `Parameter`, `parameters(j, all, now)`; `page.svelte.ts`'s `JobPart`,
  `JOB_PARTS`, `JOB_PART_NAMES`, `EFFECT_LEAD_S = 600`, `EFFECT_SERIES`,
  `JOB_EVENTS_READ = 50`, `JobPage(api, id, seed?, now?)` (`load`, `follow(live)` returning its
  stop, `sample`, `event`, `job`, `series`, `events`, `read`, `missing`); `Job.svelte` (props `page`, `model`, `now`,
  `stale`, `last`); `/ui/snapshots/{job_id}` routed, seeded from the jobs listed.

- [ ] **Step 1: Write the failing tests**

The header, each table's copy and what lake readers see, the parameters (retries,
retried by, cancelled by); the reads (the effect from 10 min before), again every 5 s until it
ends, a job gone; the page, its full id copied.

`ui/src/App.test.ts`:

````diff
diff --git a/ui/src/App.test.ts b/ui/src/App.test.ts
index 18587989422fed1136cb74cb86f3bb484ccaecb8..94cdb8a31864bd9d19b68e69525e72cda4190805 100644
--- a/ui/src/App.test.ts
+++ b/ui/src/App.test.ts
@@ -2,7 +2,7 @@ import { flushSync, mount, tick, unmount } from 'svelte';
 import { afterEach, describe, expect, it, vi } from 'vitest';
 import App from './App.svelte';
 import { RETRY_MS, type Session } from './lib/session';
-import { facts } from './model/fixtures';
+import { facts, job } from './model/fixtures';
 import { nodeDetail } from './nodes/fixtures';
 import { detail, liveFigures } from './pipelines/fixtures';
 import { tableDetail } from './tables/fixtures';
@@ -67,6 +67,10 @@ describe('the app', () => {
       if (path === '/v1/cluster/status') return json(cluster);
       if (path === '/v1/cluster/removals') return json({ removals: [] });
       if (path === '/v1/snapshots') return json({ jobs: [] });
+      if (path.startsWith('/v1/snapshots/')) {
+        const id = decodeURIComponent(path.slice('/v1/snapshots/'.length));
+        return json(job({ job_id: id, pipeline: id.split('~')[0], status: 'running' }));
+      }
       if (path === '/v1/config/nodes') return json(facts().config);
       if (path === '/v1/nodes/n2') return json(nodeDetail());
       if (path === '/v1/tables') return json({ tables: [], unreachable: [] });
@@ -196,6 +200,15 @@ describe('the app', () => {
     expect(t.querySelector('.jobs')).not.toBeNull();
   });
 
+  it("reads a job, its charts and its events once as its page opens", async () => {
+    const asked = serve(operator);
+    const t = await open('/ui/snapshots/a~0192f0c47d5e');
+    expect(t.querySelector('h2')?.textContent).toContain('Job 0192f0c4');
+    expect(asked.filter((p) => p === '/v1/snapshots/a~0192f0c47d5e')).toHaveLength(1);
+    expect(asked.filter((p) => p.startsWith('/v1/history?pipeline=a&series=snapshot_rows_per_second'))).toHaveLength(1);
+    expect(asked.filter((p) => p === '/v1/events?object=a~0192f0c47d5e&limit=50')).toHaveLength(1);
+  });
+
   it("reads a node's detail, charts and activity once as its page opens", async () => {
     const asked = serve(operator, { members: facts().cluster!.members, pipelines: [] });
     const t = await open('/ui/cluster/nodes/n2');
````

`ui/src/snapshots/Job.test.ts`:

````diff
diff --git a/ui/src/snapshots/Job.test.ts b/ui/src/snapshots/Job.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..8c9ab8b6c955338e78f01e3319ab4c5008cb7285
--- /dev/null
+++ b/ui/src/snapshots/Job.test.ts
@@ -0,0 +1,94 @@
+import { flushSync, mount, tick, unmount } from 'svelte';
+import { afterEach, describe, expect, it, vi } from 'vitest';
+import type { Client } from '../lib/api';
+import { NOW } from '../model/fixtures';
+import { Model } from '../model/model.svelte';
+import { jobEvents, jobFacts, jobs } from './fixtures';
+import Job from './Job.svelte';
+import { JobPage } from './page.svelte';
+
+vi.mock('uplot', () => ({
+  default: class {
+    bbox = { left: 0, top: 0, width: 600, height: 180 };
+    ctx = { save() {}, restore() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() {}, setLineDash() {}, lineWidth: 0, strokeStyle: '' };
+    cursor = { idx: null, left: -10 };
+    valToPos(v: number) {
+      return v % 600;
+    }
+    setData() {}
+    setScale() {}
+    setSize() {}
+    redraw() {}
+    destroy() {}
+  },
+}));
+
+let mounted: ReturnType<typeof mount> | undefined;
+afterEach(() => {
+  if (mounted !== undefined) unmount(mounted);
+  mounted = undefined;
+  vi.unstubAllGlobals();
+});
+
+const client: Client = { get: async <T,>() => ({}) as T, send: async <T,>() => ({}) as T };
+
+function render(over: { missing?: boolean; read?: Partial<JobPage['read']> } = {}) {
+  const model = new Model(client);
+  model.facts = jobFacts();
+  const page = new JobPage(client, jobs()[1].job_id, over.missing ? null : jobs()[1]);
+  page.missing = over.missing ?? false;
+  page.events = jobEvents();
+  Object.assign(page.read, over.read ?? {});
+  const target = document.createElement('div');
+  document.body.replaceChildren(target);
+  mounted = mount(Job, { target, props: { page, model, now: NOW, stale: false, last: NOW } });
+  flushSync();
+  return target;
+}
+
+const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
+
+describe("a job's page", () => {
+  it('shows its header, its tables, its effect on the pipeline, its parameters and what was recorded', () => {
+    const t = render();
+    expect(text(t.querySelector('h2'))).toBe('Job 7c3a9d5e running 41%');
+    expect(text(t.querySelector('.where'))).toContain('customers on n1 · started');
+    expect(t.querySelector('.where a[href="/ui/pipelines/customers"]')).not.toBeNull();
+    expect([...t.querySelectorAll('.tables tbody a')].map((a) => a.getAttribute('href'))).toEqual([
+      '/ui/tables/customers/public.accounts',
+      '/ui/tables/customers/public.entries',
+      '/ui/tables/customers/public.balances',
+    ]);
+    expect(text(t.querySelector('.tables tbody tr:nth-child(2) td.orange'))).toBe('partly copied');
+    expect([...t.querySelectorAll('figure.chart figcaption')].map((c) => c.textContent?.split(' ·')[0].trim())).toEqual([
+      'Rows/s copied',
+      'customers lag (target 60 s)',
+    ]);
+    expect([...t.querySelectorAll('.parameters dt')].map((d) => d.textContent)).toEqual(['Tables', 'Truncate', 'Asked by', 'Full id']);
+    expect(text(t.querySelector('.events'))).toContain('started job 7c3a9d5e on customers');
+  });
+
+  it('copies its full id', async () => {
+    const writeText = vi.fn(async () => {});
+    vi.stubGlobal('navigator', { clipboard: { writeText } });
+    const t = render();
+    t.querySelector<HTMLButtonElement>('.parameters button.copy')!.click();
+    await vi.waitFor(() => expect(writeText).toHaveBeenCalled());
+    await tick();
+    expect(writeText).toHaveBeenCalledWith(jobs()[1].job_id);
+    expect(text(t.querySelector('.parameters button.copy'))).toBe('copied');
+  });
+
+  it('says when no pipeline of the generation has the job', () => {
+    expect(text(render({ missing: true }).querySelector('[role="alert"]'))).toBe(
+      'There is no job customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60: its pipeline is gone, or keeps its 100 newest ended jobs only.',
+    );
+  });
+
+  it("says which parts couldn't be read", () => {
+    const t = render({ read: { history: { at: null, error: 'the server answered 503' } } });
+    expect(text(t.querySelector('.notice.failing'))).toBe(
+      "Couldn't be read; showing what was last read: its effect on the pipeline (the server answered 503), never read",
+    );
+  });
+});
````

`ui/src/snapshots/fixtures.ts`:

````diff
diff --git a/ui/src/snapshots/fixtures.ts b/ui/src/snapshots/fixtures.ts
index b0c83ce05e0940f7dccd1519ed5acfe023ce5a5a..b8d854d0c138b044fe77f763e548224c70eb320b 100644
--- a/ui/src/snapshots/fixtures.ts
+++ b/ui/src/snapshots/fixtures.ts
@@ -1,8 +1,8 @@
 // The tests' snapshot jobs: mockup 08's, on the tests' cluster, in the API's shapes.
 
 import type { Facts } from '../model/facts';
-import { facts, iso, job, jobTable, NOW } from '../model/fixtures';
-import type { Job } from '../model/types';
+import { event, facts, iso, job, jobTable, NOW } from '../model/fixtures';
+import type { EventItem, Job } from '../model/types';
 
 const MIN = 60_000;
 const HOUR = 60 * MIN;
@@ -86,3 +86,19 @@ export function jobFacts(): Facts {
   f.jobs = jobs();
   return f;
 }
+
+/** What was recorded of the running truncating job: its ask, and a table copied. */
+export function jobEvents(): EventItem[] {
+  const id = 'customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60';
+  return [
+    event({
+      kind: 'action.snapshot.start',
+      at: iso(NOW - 32 * MIN),
+      pipeline: 'customers',
+      object: id,
+      text: `started job 7c3a9d5e on customers`,
+      actor: { name: 'ci-bot', role: 'operator' },
+      outcome: 'accepted',
+    }),
+  ];
+}
````

`ui/src/snapshots/page.test.ts`:

````diff
diff --git a/ui/src/snapshots/page.test.ts b/ui/src/snapshots/page.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..e1227cd911de5758fc63670b7f6164d50bf7c4a5
--- /dev/null
+++ b/ui/src/snapshots/page.test.ts
@@ -0,0 +1,113 @@
+import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
+import { HttpError, type Client } from '../lib/api';
+import { event, iso, NOW } from '../model/fixtures';
+import { REREAD_AFTER_MS } from '../model/model.svelte';
+import { jobEvents, jobs } from './fixtures';
+import { EFFECT_LEAD_S, JobPage } from './page.svelte';
+import { JOBS_REREAD_MS } from './rows';
+
+const MIN = 60_000;
+const ID = 'customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60';
+const JOB = `/v1/snapshots/${ID}`;
+const HISTORY = `/v1/history?pipeline=customers&series=snapshot_rows_per_second,lag_seconds&since=${iso(NOW - 32 * MIN - 600_000)}`;
+const EVENTS = `/v1/events?object=${ID}&limit=50`;
+
+function api(answers: Record<string, unknown>): Client & { asked: string[] } {
+  const asked: string[] = [];
+  return {
+    asked,
+    get: async <T,>(path: string) => {
+      asked.push(path);
+      const a = answers[path];
+      if (a instanceof HttpError) throw a;
+      if (a === undefined) throw new HttpError(503, `${path} is unavailable`);
+      return a as T;
+    },
+    send: async () => {
+      throw new Error('nothing is sent');
+    },
+  };
+}
+
+const ANSWERS = () => ({
+  [JOB]: jobs()[1],
+  [HISTORY]: {
+    series: [
+      { name: 'snapshot_rows_per_second', pipeline: 'customers', points: [[NOW / 1000 - 60, 18_000]] },
+      { name: 'lag_seconds', pipeline: 'customers', points: [[NOW / 1000 - 60, 9]] },
+    ],
+  },
+  [EVENTS]: { events: jobEvents() },
+});
+
+const live = () => {
+  const handlers: Record<string, ((d: unknown) => void)[]> = {};
+  return {
+    on: (kind: string, f: (d: unknown) => void) => ((handlers[kind] ??= []).push(f), () => {}),
+    onResync: () => () => {},
+    emit: (kind: string, d: unknown) => handlers[kind]?.forEach((f) => f(d)),
+  };
+};
+
+describe("a job's page's reads", () => {
+  beforeEach(() => {
+    vi.useFakeTimers();
+    vi.setSystemTime(NOW);
+  });
+  afterEach(() => vi.useRealTimers());
+
+  it('reads the job, its effect on the pipeline from 10 min before it, and what was recorded of it', async () => {
+    expect(EFFECT_LEAD_S).toBe(600);
+    const client = api(ANSWERS());
+    const p = new JobPage(client, ID);
+    await p.load();
+    expect(client.asked).toEqual([JOB, HISTORY, EVENTS]);
+    expect(p.job?.status).toBe('running');
+    expect(Object.keys(p.series)).toEqual(['snapshot_rows_per_second', 'lag_seconds']);
+    expect(p.events).toHaveLength(1);
+    // An ended job's range ends with it.
+    const ended = jobs()[3];
+    const c = api({});
+    const q = new JobPage(c, ended.job_id, ended);
+    await q.load(['history']);
+    expect(c.asked).toEqual([
+      `/v1/history?pipeline=inventory&series=snapshot_rows_per_second,lag_seconds&since=${iso(NOW - 840 * MIN - 600_000)}&until=${iso(NOW - 840 * MIN + 31 * MIN)}`,
+    ]);
+  });
+
+  it('says when no pipeline of the generation has the job', async () => {
+    const p = new JobPage(api({ [JOB]: new HttpError(404, 'no job') }), ID);
+    await p.load();
+    expect(p.missing).toBe(true);
+    expect(p.read.history).toEqual({ at: null, error: null });
+  });
+
+  it('reads the job again every 5 s until it ends, and what is recorded of it, once', async () => {
+    const answers = ANSWERS();
+    const client = api(answers);
+    const p = new JobPage(client, ID, jobs()[1]);
+    const l = live();
+    const stop = p.follow(l as never);
+    // Its pipeline's samples join its charts while it runs.
+    l.emit('samples', { scope: 'pipeline', pipeline: 'customers', at: NOW / 1000, series: { snapshot_rows_per_second: 17_000, lag_seconds: 8 } });
+    l.emit('samples', { scope: 'pipeline', pipeline: 'inventory', at: NOW / 1000, series: { lag_seconds: 99 } });
+    expect(p.series).toEqual({ snapshot_rows_per_second: [[NOW / 1000, 17_000]], lag_seconds: [[NOW / 1000, 8]] });
+    await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
+    expect(client.asked).toEqual([JOB]);
+    answers[JOB] = { ...jobs()[1], status: 'completed', finished_at: iso(NOW) };
+    await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
+    await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
+    expect(client.asked).toEqual([JOB, JOB]);
+    const done = event({ kind: 'job.completed', at: iso(NOW), pipeline: 'customers', object: ID, text: 'snapshot job 7c3a9d5e of customers completed' });
+    l.emit('event', done);
+    l.emit('event', done);
+    l.emit('event', event({ kind: 'job.completed', at: iso(NOW), pipeline: 'customers', object: 'customers~other', text: 'another' }));
+    expect(p.events.map((e) => e.text)).toEqual(['snapshot job 7c3a9d5e of customers completed']);
+    await vi.advanceTimersByTimeAsync(REREAD_AFTER_MS);
+    expect(client.asked).toEqual([JOB, JOB, JOB]);
+    // Ended, its charts take no more samples.
+    l.emit('samples', { scope: 'pipeline', pipeline: 'customers', at: NOW / 1000 + 5, series: { lag_seconds: 2 } });
+    expect(p.series.lag_seconds).toEqual([[NOW / 1000, 8]]);
+    stop();
+  });
+});
````

`ui/src/snapshots/view.test.ts`:

````diff
diff --git a/ui/src/snapshots/view.test.ts b/ui/src/snapshots/view.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..27d34d3d140f249c735ccc30c3b1e271bee5e504
--- /dev/null
+++ b/ui/src/snapshots/view.test.ts
@@ -0,0 +1,81 @@
+import { describe, expect, it } from 'vitest';
+import { clock, stamp } from '../lib/format';
+import { NOW } from '../model/fixtures';
+import { jobFacts, jobs } from './fixtures';
+import { jobHeader, jobTables, parameters } from './view';
+
+const MIN = 60_000;
+const HOUR = 60 * MIN;
+const running = () => jobs()[1];
+
+describe("a job's page", () => {
+  it('says in its header where the job runs, who asked and with what options', () => {
+    expect(jobHeader(running(), jobFacts(), NOW)).toEqual({
+      title: 'Job 7c3a9d5e',
+      state: { label: 'running 41%', tone: 'blue' },
+      where: `customers on n1 · started ${clock(NOW - 32 * MIN)} by ci-bot (operator) · options: truncate · 3 tables`,
+    });
+    const failed = jobs()[3];
+    expect(jobHeader(failed, jobFacts(), NOW).where).toBe(
+      `inventory on n3 · started ${stamp(NOW - 14 * HOUR, NOW)} by Oleksii (operator) · ended ${stamp(NOW - 14 * HOUR + 31 * MIN, NOW)} · 1 table`,
+    );
+  });
+
+  it("lists each table's copy and what lake readers see of it", () => {
+    expect(jobTables(running())).toEqual([
+      {
+        table: 'public.accounts',
+        href: '/ui/tables/customers/public.accounts',
+        state: { label: 'copied', tone: 'green' },
+        rows: '220 k',
+        copy: 'took 6m 0s',
+        lake: { label: 'complete', tone: 'normal' },
+      },
+      {
+        table: 'public.entries',
+        href: '/ui/tables/customers/public.entries',
+        state: { label: 'copying', tone: 'blue' },
+        rows: '900 k / ~1.9 M',
+        copy: `since ${clock(NOW - 26 * MIN)}`,
+        lake: { label: 'partly copied', tone: 'orange' },
+      },
+      {
+        table: 'public.balances',
+        href: '/ui/tables/customers/public.balances',
+        state: { label: 'waiting', tone: 'grey' },
+        rows: '— / ~600 k',
+        copy: '—',
+        lake: { label: 'as before the job', tone: 'normal' },
+      },
+    ]);
+    // A table it brings back from a halt says so; a failed one says why.
+    const failed = { ...jobs()[3], tables: [{ ...jobs()[3].tables[0], from_halt: 'TABLE_DROPPED', error: 'SNAPSHOT_TIMEOUT: past 30m' }] };
+    expect(jobTables(failed)[0]).toMatchObject({
+      state: { label: 'failed · from TABLE_DROPPED', tone: 'red' },
+      copy: 'SNAPSHOT_TIMEOUT: past 30m',
+    });
+  });
+
+  it('lists its parameters: the job it retries, those retrying it, who cancelled it and why', () => {
+    const cancelled = jobs()[4];
+    const retry = { ...jobs()[1], job_id: 'customers~1b2c3d4e7d5e', retry_of: cancelled.job_id };
+    expect(parameters(cancelled, [...jobs(), retry], NOW)).toEqual([
+      { label: 'Tables', value: 'public.contacts', href: null },
+      { label: 'Truncate', value: 'no', href: null },
+      { label: 'Asked by', value: 'Oleksii (operator)', href: null },
+      { label: 'Cancelled', value: `by Oleksii (operator) ${stamp(NOW - 20 * HOUR + 4 * MIN, NOW)} "wrong table"`, href: null },
+      { label: 'Retried by', value: '1b2c3d4e', href: '/ui/snapshots/customers~1b2c3d4e7d5e' },
+      { label: 'Full id', value: cancelled.job_id, href: null },
+    ]);
+    const done = jobs()[5];
+    expect(parameters({ ...done, note: 'after the outage', error: null }, jobs(), NOW).map((p) => [p.label, p.value, p.href])).toEqual([
+      ['Tables', 'public.order_items', null],
+      ['Truncate', 'no', null],
+      ['Asked by', 'Oleksii (operator)', null],
+      ['Note', 'after the outage', null],
+      ['Retries', '01914c2b', '/ui/snapshots/orders-pg~01914c2b7d5e7d5e8f0a1b2c3d4e5f60'],
+      ['Full id', done.job_id, null],
+    ]);
+    expect(parameters(jobs()[3], jobs(), NOW).find((p) => p.label === 'Error')?.value).toBe('public.items: SNAPSHOT_TIMEOUT');
+  });
+});
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 1 failed, 257 passed, and `snapshots/{Job,page,view}.test.ts` can't load (`./Job.svelte`,
`./page.svelte`, `./view` aren't there): `App.test.ts`'s `reads a job, its charts and its events
once as its page opens`.

- [ ] **Step 3: Implement**

`view.ts`; `JobPage` (its job from `/v1/snapshots/{id}`, a 404 setting `missing`; its
series from `/v1/history?pipeline=…&series=snapshot_rows_per_second,lag_seconds&since=…`; its
events from `/v1/events?object={id}&limit=50`; a timer reading the job every 5 s until
`finished_at`); `Job.svelte`; `App.svelte` builds the page for the route's job.

`ui/src/App.svelte`:

````diff
diff --git a/ui/src/App.svelte b/ui/src/App.svelte
index 532cf9b2fb8b93ab2a7a315ddc9ae78f2d6a29d7..ac2f0b4b48b5aa98ab513b315a408dff304072e9 100644
--- a/ui/src/App.svelte
+++ b/ui/src/App.svelte
@@ -18,6 +18,8 @@
   import List from './pipelines/List.svelte';
   import { PipelinePage } from './pipelines/page.svelte';
   import Pipeline from './pipelines/Pipeline.svelte';
+  import Job from './snapshots/Job.svelte';
+  import { JobPage } from './snapshots/page.svelte';
   import Snapshots from './snapshots/Snapshots.svelte';
   import { TableLines } from './tables/lines.svelte';
   import { TablePage } from './tables/page.svelte';
@@ -66,6 +68,21 @@
     router.section === 'cluster' && router.rest.length === 2 && router.rest[0] === 'nodes' ? router.rest[1] : null,
   );
   let nodePage = $state<NodePage | null>(null);
+  /** The job whose page is shown: `/ui/snapshots/{job_id}`. */
+  const jobId = $derived(router.section === 'snapshots' && router.rest.length === 1 ? router.rest[0] : null);
+  let jobPage = $state<JobPage | null>(null);
+  $effect(() => {
+    if (jobId === null || !signedIn) {
+      jobPage = null;
+      return;
+    }
+    const id = jobId;
+    // The job the console's list has is drawn at once (Admin_Console §8: now first).
+    const p = new JobPage(api, id, untrack(() => model.facts.jobs.find((j) => j.job_id === id) ?? null));
+    jobPage = p;
+    void p.load();
+    return p.follow(live);
+  });
   /** The table whose page is shown: `/ui/tables/{pipeline}/{table}`. */
   const tableAt = $derived(
     router.section === 'tables' && router.rest.length === 2 ? { pipeline: router.rest[0], table: router.rest[1] } : null,
@@ -217,6 +234,10 @@
           offline={live.state === 'offline'}
         />
       {/key}
+    {:else if jobPage !== null && jobPage.id === jobId}
+      {#key jobPage}
+        <Job page={jobPage} {model} {now} stale={live.stale(now)} last={live.last} />
+      {/key}
     {:else if router.section === 'snapshots' && router.rest.length === 0}
       <Snapshots {model} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else if router.section === 'tables' && router.rest.length === 0}
````

`ui/src/snapshots/Job.svelte`:

````diff
diff --git a/ui/src/snapshots/Job.svelte b/ui/src/snapshots/Job.svelte
new file mode 100644
index 0000000000000000000000000000000000000000..d02e8b294e850914f7223c1d9cd1328646cf3094
--- /dev/null
+++ b/ui/src/snapshots/Job.svelte
@@ -0,0 +1,226 @@
+<script lang="ts">
+  // A job's page (Admin_Console §4, mockup 08): its header; each table's copy and what lake
+  // readers see of it; its effect on the pipeline since it began; its parameters, the full id to
+  // copy; what was recorded of it.
+  import Chart from '../lib/Chart.svelte';
+  import { failingNotice, failures, staleNotice, type PartRead } from '../lib/notices';
+  import { at } from '../model/facts';
+  import type { Model } from '../model/model.svelte';
+  import { LAG_TARGET_S } from '../overview/attention';
+  import { activity, marks } from '../pipelines/detail';
+  import { EFFECT_LEAD_S, JOB_PART_NAMES, JOB_PARTS, type JobPage } from './page.svelte';
+  import { jobHeader, jobTables, parameters } from './view';
+
+  interface Props {
+    page: JobPage;
+    model: Model;
+    now: number;
+    /** The live updates stopped: every number is as of `last`. */
+    stale: boolean;
+    last: number | null;
+  }
+  let { page, model, now, stale, last }: Props = $props();
+
+  const j = $derived(page.job);
+  const head = $derived(j === null ? null : jobHeader(j, model.facts, now));
+  const tables = $derived(j === null ? [] : jobTables(j));
+  const params = $derived(j === null ? [] : parameters(j, model.facts.jobs, now));
+  const lines = $derived(activity(page.events, now));
+  const since = $derived(j === null ? now / 1000 - EFFECT_LEAD_S : (at(j.requested_at) ?? now) / 1000 - EFFECT_LEAD_S);
+  const until = $derived(j === null ? now / 1000 : (at(j.finished_at) ?? now) / 1000);
+  const drawn = $derived(marks(page.events, since));
+  const failing = $derived(
+    failingNotice(failures(JOB_PARTS.map((p): [string, PartRead] => [JOB_PART_NAMES[p], page.read[p]]), now)),
+  );
+  const series = (s: string) => page.series[s] ?? [];
+  const pipelineHref = $derived(j === null ? '' : `/ui/pipelines/${encodeURIComponent(j.pipeline)}`);
+
+  let hovered = $state<string | null>(null);
+  let copied = $state(false);
+
+  async function copyId() {
+    await navigator.clipboard?.writeText(page.id);
+    copied = true;
+  }
+</script>
+
+{#if page.missing}
+  <h2>Job</h2>
+  <p role="alert">There is no job {page.id}: its pipeline is gone, or keeps its 100 newest ended jobs only.</p>
+  <a href="/ui/snapshots">All jobs →</a>
+{:else if j !== null && head !== null}
+  <h2>{head.title} <span class="chip {head.state.tone}">{head.state.label}</span></h2>
+  <p class="where muted"><a href={pipelineHref}>{j.pipeline}</a>{head.where.slice(j.pipeline.length)}</p>
+  {#if stale}
+    <p class="notice" role="status">{staleNotice(last, now)}</p>
+  {/if}
+  {#if failing !== null}
+    <p class="notice failing" role="alert">{failing}</p>
+  {/if}
+
+  <section class="panel" class:stale>
+    <h3>Tables</h3>
+    <table class="tables">
+      <thead><tr><th>Table</th><th>State</th><th>Rows</th><th>Copy</th><th>Lake readers see</th></tr></thead>
+      <tbody>
+        {#each tables as t (t.table)}
+          <tr>
+            <td><a href={t.href}>{t.table}</a></td>
+            <td><span class="chip {t.state.tone}">{t.state.label}</span></td>
+            <td>{t.rows}</td>
+            <td>{t.copy}</td>
+            <td class={t.lake.tone}>{t.lake.label}</td>
+          </tr>
+        {/each}
+      </tbody>
+    </table>
+    {#if j.finished_at === null}
+      <p class="muted">
+        Rate and ETA come from the rows copied since its first table began and the source's row
+        estimates, so they move as the estimates do; none is shown before a minute of copying.
+      </p>
+    {/if}
+  </section>
+
+  <section class="panel" class:stale>
+    <h3>Effect on the pipeline, since the start</h3>
+    <div class="two">
+      <Chart
+        label="Rows/s copied"
+        unit="rows/s"
+        points={series('snapshot_rows_per_second')}
+        {since}
+        {until}
+        marks={drawn}
+        {hovered}
+        onHover={(k) => (hovered = k)}
+        height={140}
+      />
+      <Chart
+        label="{j.pipeline} lag (target {LAG_TARGET_S} s)"
+        unit="seconds"
+        points={series('lag_seconds')}
+        {since}
+        {until}
+        target={LAG_TARGET_S}
+        marks={drawn}
+        {hovered}
+        onHover={(k) => (hovered = k)}
+        height={140}
+      />
+    </div>
+  </section>
+
+  <div class="cols">
+    <section class="panel">
+      <h3>Parameters</h3>
+      <dl class="parameters">
+        {#each params as p (p.label + p.value)}
+          <dt>{p.label}</dt>
+          <dd>
+            {#if p.href !== null}<a href={p.href}>{p.value}</a>{:else}{p.value}{/if}
+            {#if p.label === 'Full id'}
+              <button type="button" class="copy" onclick={copyId}>{copied ? 'copied' : 'copy'}</button>
+            {/if}
+          </dd>
+        {/each}
+      </dl>
+    </section>
+    <section class="panel" class:stale>
+      <h3>Job events</h3>
+      <ul class="events">
+        {#each lines as e (e.key)}
+          <li
+            class:on={e.key === hovered}
+            class={e.severity}
+            onmouseenter={() => (hovered = e.key)}
+            onmouseleave={() => (hovered = null)}
+          >
+            <span class="when">{e.when}</span>
+            <span>{e.text}{#if e.who !== null}<span class="muted"> · {e.who}</span>{/if}{#if e.note !== null}<span class="muted"> "{e.note}"</span>{/if}</span>
+          </li>
+        {:else}
+          <li class="muted">Nothing recorded of it yet.</li>
+        {/each}
+      </ul>
+    </section>
+  </div>
+{:else}
+  <h2>Job</h2>
+  <p class="muted">Reading the job…</p>
+{/if}
+
+<style>
+  h2 {
+    display: flex;
+    gap: 10px;
+    align-items: center;
+  }
+  .where {
+    margin: -6px 0 10px;
+  }
+  table {
+    width: 100%;
+    border-collapse: collapse;
+  }
+  th,
+  td {
+    text-align: left;
+    padding: 4px 6px;
+    border-bottom: 1px solid var(--border);
+  }
+  td.orange {
+    color: var(--orange);
+  }
+  .two {
+    display: grid;
+    grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
+    gap: 12px;
+  }
+  .cols {
+    display: grid;
+    grid-template-columns: 1fr 1fr;
+    gap: 12px;
+  }
+  dl {
+    display: grid;
+    grid-template-columns: auto 1fr;
+    gap: 4px 10px;
+    margin: 0;
+  }
+  dt {
+    color: var(--text-2);
+  }
+  dd {
+    margin: 0;
+    overflow-wrap: anywhere;
+  }
+  .copy {
+    margin-left: 6px;
+    font-size: 12px;
+    padding: 0 6px;
+  }
+  ul {
+    list-style: none;
+    padding: 0;
+    margin: 0;
+  }
+  .events li {
+    display: flex;
+    gap: 10px;
+    padding: 3px 4px;
+    border-radius: 4px;
+  }
+  .events li.on {
+    background: var(--bg);
+    outline: 1px solid var(--accent);
+  }
+  .events li.error .when {
+    color: var(--red);
+  }
+  .when {
+    color: var(--text-2);
+    min-width: 80px;
+    font-variant-numeric: tabular-nums;
+  }
+</style>
````

`ui/src/snapshots/page.svelte.ts`:

````diff
diff --git a/ui/src/snapshots/page.svelte.ts b/ui/src/snapshots/page.svelte.ts
new file mode 100644
index 0000000000000000000000000000000000000000..d2ef66654a1ec26ff12289b67939bf88d92c6240
--- /dev/null
+++ b/ui/src/snapshots/page.svelte.ts
@@ -0,0 +1,140 @@
+// A job's page (Admin_Console §4, mockup 08): the job (each table's progress, who asked, its
+// options), its effect on the pipeline (rows copied a second, the lag) from a little before it to
+// its end, and what was recorded of it. Its progress comes on no event: while it runs it is read
+// again every few seconds; its end and its actions come as events.
+
+import { HttpError, type Client } from '../lib/api';
+import type { Live } from '../lib/live.svelte';
+import type { PartRead } from '../lib/notices';
+import { at } from '../model/facts';
+import { REREAD_AFTER_MS, type SamplesMsg } from '../model/model.svelte';
+import type { EventItem, Job, Series } from '../model/types';
+import { JOBS_REREAD_MS } from './rows';
+
+export type JobPart = 'job' | 'history' | 'events';
+export const JOB_PARTS: JobPart[] = ['job', 'history', 'events'];
+/** Each part as people read it, for the notice that says which couldn't be read. */
+export const JOB_PART_NAMES: Record<JobPart, string> = {
+  job: 'the job',
+  history: 'its effect on the pipeline',
+  events: 'what was recorded of it',
+};
+
+/** Its charts begin this long before it was asked: the pipeline as it was before. */
+export const EFFECT_LEAD_S = 600;
+export const EFFECT_SERIES = ['snapshot_rows_per_second', 'lag_seconds'] as const;
+/** The events read about it. */
+export const JOB_EVENTS_READ = 50;
+
+export class JobPage {
+  readonly id: string;
+  job = $state<Job | null>(null);
+  /** Each series' points, `[unix seconds, value]`, oldest first. */
+  series = $state<Record<string, [number, number][]>>({});
+  /** What was recorded of it, newest first. */
+  events = $state<EventItem[]>([]);
+  read = $state<Record<JobPart, PartRead>>(
+    Object.fromEntries(JOB_PARTS.map((p) => [p, { at: null, error: null }])) as Record<JobPart, PartRead>,
+  );
+  /** No pipeline of the generation has the job. */
+  missing = $state(false);
+
+  #api: Client;
+  #now: () => number;
+  #timer: ReturnType<typeof setTimeout> | undefined;
+
+  /** `seed`: the job as the console's list has it, shown before the page's own read. */
+  constructor(api: Client, id: string, seed: Job | null = null, now: () => number = Date.now) {
+    this.#api = api;
+    this.id = id;
+    this.job = seed;
+    this.#now = now;
+  }
+
+  /** Reads `parts` (every part by default), each on its own: the job first when its range needs it. */
+  async load(parts: JobPart[] = JOB_PARTS): Promise<void> {
+    if (this.job === null && parts.includes('history') && !parts.includes('job')) parts = ['job', ...parts];
+    if (this.job === null && parts.includes('job')) {
+      await this.#loadPart('job');
+      parts = parts.filter((p) => p !== 'job');
+    }
+    await Promise.all(parts.map((p) => this.#loadPart(p)));
+  }
+
+  /** Follows `live`; returns the way to stop. */
+  follow(live: Live): () => void {
+    const stops = [
+      live.onResync(() => void this.load()),
+      live.on('event', (d) => this.event(d as EventItem)),
+      live.on('samples', (d) => this.sample(d as SamplesMsg)),
+    ];
+    const reread = setInterval(() => {
+      if (this.job !== null && this.job.finished_at === null) void this.load(['job']);
+    }, JOBS_REREAD_MS);
+    return () => {
+      for (const stop of stops) stop();
+      clearInterval(reread);
+      clearTimeout(this.#timer);
+    };
+  }
+
+  /** An event about it: kept once, at the top; the job is read again. */
+  event(e: EventItem): void {
+    if (e.object !== this.id || this.events.some((x) => x.key === e.key)) return;
+    this.events = [e, ...this.events].slice(0, JOB_EVENTS_READ);
+    if (this.#timer !== undefined) return;
+    this.#timer = setTimeout(() => {
+      this.#timer = undefined;
+      void this.load(['job']);
+    }, REREAD_AFTER_MS);
+  }
+
+  /** Its pipeline's samples join its charts while it runs. */
+  sample(m: SamplesMsg): void {
+    const j = this.job;
+    if (j === null || j.finished_at !== null || m.scope !== 'pipeline' || m.pipeline !== j.pipeline) return;
+    for (const name of EFFECT_SERIES) {
+      const v = m.series?.[name];
+      if (v !== undefined) this.series[name] = [...(this.series[name] ?? []), [m.at, v]];
+    }
+  }
+
+  async #loadPart(part: JobPart): Promise<void> {
+    try {
+      switch (part) {
+        case 'job':
+          try {
+            this.job = await this.#api.get<Job>(`/v1/snapshots/${encodeURIComponent(this.id)}`);
+            this.missing = false;
+          } catch (e) {
+            if (!(e instanceof HttpError) || e.status !== 404) throw e;
+            this.missing = true;
+          }
+          break;
+        case 'history': {
+          const j = this.job;
+          if (j === null) return;
+          const iso = (ms: number) => new Date(ms).toISOString();
+          const asked = at(j.requested_at) ?? this.#now();
+          const ended = at(j.finished_at);
+          const until = ended === null ? '' : `&until=${iso(ended)}`;
+          const { series } = await this.#api.get<{ series: Series[] }>(
+            `/v1/history?pipeline=${encodeURIComponent(j.pipeline)}&series=${EFFECT_SERIES.join(',')}&since=${iso(asked - EFFECT_LEAD_S * 1000)}${until}`,
+          );
+          this.series = Object.fromEntries(series.map((s) => [s.name, s.points]));
+          break;
+        }
+        case 'events':
+          this.events = (
+            await this.#api.get<{ events: EventItem[] }>(
+              `/v1/events?object=${encodeURIComponent(this.id)}&limit=${JOB_EVENTS_READ}`,
+            )
+          ).events;
+          break;
+      }
+      this.read[part] = { at: this.#now(), error: null };
+    } catch (e) {
+      this.read[part] = { at: this.read[part].at, error: e instanceof Error ? e.message : String(e) };
+    }
+  }
+}
````

`ui/src/snapshots/rows.ts`:

````diff
diff --git a/ui/src/snapshots/rows.ts b/ui/src/snapshots/rows.ts
index 0eb73ef7456fc970e2cfeeb9d3a62079cb7378f2..47b214affb47e2f1fa221fc1493be23e6873a58b 100644
--- a/ui/src/snapshots/rows.ts
+++ b/ui/src/snapshots/rows.ts
@@ -114,7 +114,7 @@ export function jobRows(f: Facts, now: number): JobRow[] {
 }
 
 /** The node that runs a pipeline: its live figures', else its lease holder. */
-function nodeOf(f: Facts, pipeline: string): string | null {
+export function nodeOf(f: Facts, pipeline: string): string | null {
   return f.figures[pipeline]?.node ?? f.pipelines.find((p) => p.id === pipeline)?.holder ?? null;
 }
 
````

`ui/src/snapshots/view.ts`:

````diff
diff --git a/ui/src/snapshots/view.ts b/ui/src/snapshots/view.ts
new file mode 100644
index 0000000000000000000000000000000000000000..f76d1debeae9ff90a9aa03041172ec43f369f5f3
--- /dev/null
+++ b/ui/src/snapshots/view.ts
@@ -0,0 +1,115 @@
+// A job's page (mockup 08), worked out from the job: the header, each table's copy and what lake
+// readers see of it, and its parameters.
+
+import { clock, duration, stamp } from '../lib/format';
+import { compact } from '../lib/series';
+import { at, type Facts } from '../model/facts';
+import type { Job, JobTable } from '../model/types';
+import { shortJob } from '../overview/attention';
+import type { Tone } from '../overview/derive';
+import { tableHref } from '../tables/rows';
+import { jobHref, jobState, nodeOf } from './rows';
+
+const plural = (n: number, one: string) => `${n} ${one}${n === 1 ? '' : 's'}`;
+/** Who asked, by role when it is known: `ci-bot (operator)`. */
+const who = (name: string, role: string | null) => (role === null ? name : `${name} (${role})`);
+
+export interface JobHeader {
+  title: string;
+  state: { label: string; tone: Tone };
+  /** `customers on n1 · started 13:30 by ci-bot (operator) · options: truncate · 3 tables`. */
+  where: string;
+}
+
+export function jobHeader(j: Job, f: Facts, now: number): JobHeader {
+  const node = nodeOf(f, j.pipeline);
+  const ended = at(j.finished_at);
+  const parts = [
+    `${j.pipeline}${node === null ? '' : ` on ${node}`}`,
+    `started ${stamp(at(j.requested_at) ?? now, now)} by ${who(j.requested_by, j.requested_role)}`,
+    ended === null ? null : `ended ${stamp(ended, now)}`,
+    j.truncate ? 'options: truncate' : null,
+    plural(j.tables.length, 'table'),
+  ];
+  return { title: `Job ${shortJob(j.job_id)}`, state: jobState(j), where: parts.filter((p) => p !== null).join(' · ') };
+}
+
+export interface JobTableRow {
+  table: string;
+  href: string;
+  state: { label: string; tone: Tone };
+  /** Its rows copied against the source's estimate. */
+  rows: string;
+  /** How long its copy took, since when it copies, or why it failed. */
+  copy: string;
+  /** What lake readers see of it now. */
+  lake: { label: string; tone: Tone };
+}
+
+const TABLE_STATES: Record<JobTable['status'], { label: string; tone: Tone }> = {
+  queued: { label: 'waiting', tone: 'grey' },
+  running: { label: 'copying', tone: 'blue' },
+  completed: { label: 'copied', tone: 'green' },
+  failed: { label: 'failed', tone: 'red' },
+  cancelled: { label: 'cancelled', tone: 'grey' },
+};
+
+const LAKE: Record<JobTable['lake'], { label: string; tone: Tone }> = {
+  complete: { label: 'complete', tone: 'normal' },
+  partial: { label: 'partly copied', tone: 'orange' },
+  empty: { label: 'empty', tone: 'orange' },
+  as_before: { label: 'as before the job', tone: 'normal' },
+};
+
+/** Each table of the job, in its order. */
+export function jobTables(j: Job): JobTableRow[] {
+  return j.tables.map((t) => {
+    const s = TABLE_STATES[t.status];
+    const began = at(t.started_at);
+    const ended = at(t.ended_at);
+    const done = t.status === 'queued' ? '—' : compact(t.rows_done);
+    return {
+      table: t.table,
+      href: tableHref(j.pipeline, t.table),
+      state: { label: t.from_halt === null ? s.label : `${s.label} · from ${t.from_halt}`, tone: s.tone },
+      rows: t.status === 'completed' || t.estimate === null ? done : `${done} / ~${compact(t.estimate)}`,
+      copy:
+        t.status === 'completed' && began !== null && ended !== null
+          ? `took ${duration((ended - began) / 1000)}`
+          : t.status === 'running' && began !== null
+            ? `since ${clock(began)}`
+            : t.status === 'failed'
+              ? (t.error ?? 'failed')
+              : t.status === 'cancelled'
+                ? 'cancelled'
+                : '—',
+      lake: LAKE[t.lake],
+    };
+  });
+}
+
+export interface Parameter {
+  label: string;
+  value: string;
+  href: string | null;
+}
+
+/** Its parameters, the jobs it retries and that retry it, who cancelled it, its error, its id. */
+export function parameters(j: Job, all: Job[], now: number): Parameter[] {
+  const p = (label: string, value: string, href: string | null = null): Parameter => ({ label, value, href });
+  const out = [
+    p('Tables', j.tables.map((t) => t.table).join(', ')),
+    p('Truncate', j.truncate ? 'yes' : 'no'),
+    p('Asked by', who(j.requested_by, j.requested_role)),
+  ];
+  if (j.note !== null) out.push(p('Note', j.note));
+  if (j.retry_of !== null) out.push(p('Retries', shortJob(j.retry_of), jobHref(j.retry_of)));
+  if (j.cancel !== null) {
+    const c = j.cancel;
+    out.push(p('Cancelled', `by ${who(c.by, c.role)} ${stamp(at(c.at) ?? now, now)}${c.note === null ? '' : ` "${c.note}"`}`));
+  }
+  for (const r of all.filter((x) => x.retry_of === j.job_id)) out.push(p('Retried by', shortJob(r.job_id), jobHref(r.job_id)));
+  if (j.error !== null) out.push(p('Error', j.error));
+  out.push(p('Full id', j.job_id));
+  return out;
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 268 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/App.svelte ui/src/App.test.ts ui/src/snapshots/Job.svelte ui/src/snapshots/Job.test.ts ui/src/snapshots/fixtures.ts ui/src/snapshots/page.svelte.ts ui/src/snapshots/page.test.ts ui/src/snapshots/rows.ts ui/src/snapshots/view.test.ts ui/src/snapshots/view.ts
git commit -m "feat(ui): a job's page — each table's copy and what lake readers see, its effect on the pipeline, parameters and events"
```

---

### Task 7: The job actions (`ui/src/snapshots/actions.ts`, the dialogs)

**Files:**
- Modify: `ui/src/App.svelte`
- Modify: `ui/src/snapshots/Job.svelte`
- Modify: `ui/src/snapshots/Job.test.ts`
- Create: `ui/src/snapshots/actions.test.ts`
- Create: `ui/src/snapshots/actions.ts`

**Interfaces:**
- Consumes: M16a's `Dialog.svelte` (`title`, `lines`, `recorded`, `confirm`, `destructive`,
  `blocked`, `onConfirm` returning `null` to close or the error, `onClose`, a snippet),
  `lib/actions.ts`'s `mayAct`, `noteBody`; Task 5's `nodeOf`, `jobHref`; Task 6's page.
- Produces (D-M16c.7): `actions.ts`'s `JobVerb = 'cancel' | 'retry'`,
  `Which = 'not_copied' | 'all'`, `canCancel(j)`, `canRetry(j)`, `retried(verb, session)`,
  `cancelLines(j, node)`, `retryTables(j, which)`, `retryLines(j, which, truncate, node)`;
  `Job.svelte` gains `session`, `api`, `router`, `offline`.

- [ ] **Step 1: Write the failing tests**

The dialogs' words per table, which job takes which action, the recorded lines; on the
page: an operator's buttons, a cancel sent with its note, a retry of the tables not copied with
truncate (then the new job's page), a refusal kept in the dialog, the blocked retry, none for a
viewer.

`ui/src/snapshots/Job.test.ts`:

````diff
diff --git a/ui/src/snapshots/Job.test.ts b/ui/src/snapshots/Job.test.ts
index 8c9ab8b6c955338e78f01e3319ab4c5008cb7285..f0dadfadf36914aab2c6674ba86736105ad9c134 100644
--- a/ui/src/snapshots/Job.test.ts
+++ b/ui/src/snapshots/Job.test.ts
@@ -1,6 +1,8 @@
 import { flushSync, mount, tick, unmount } from 'svelte';
 import { afterEach, describe, expect, it, vi } from 'vitest';
-import type { Client } from '../lib/api';
+import { HttpError, type Client } from '../lib/api';
+import { Router } from '../lib/router.svelte';
+import type { Role, Session } from '../lib/session';
 import { NOW } from '../model/fixtures';
 import { Model } from '../model/model.svelte';
 import { jobEvents, jobFacts, jobs } from './fixtures';
@@ -30,22 +32,50 @@ afterEach(() => {
   vi.unstubAllGlobals();
 });
 
-const client: Client = { get: async <T,>() => ({}) as T, send: async <T,>() => ({}) as T };
+function client(fail: HttpError | null = null): Client & { sent: unknown[][] } {
+  const sent: unknown[][] = [];
+  return {
+    sent,
+    // The page reads the job again after a cancel: it is being cancelled now.
+    get: async <T,>(path: string) =>
+      (path.startsWith('/v1/snapshots/')
+        ? { ...jobs().find((j) => path.endsWith(encodeURIComponent(j.job_id)))!, status: 'cancelling' }
+        : {}) as T,
+    send: async <T,>(method: string, path: string, body?: unknown) => {
+      sent.push([method, path, body]);
+      if (fail !== null) throw fail;
+      return (path.endsWith('/retry') ? { job_id: 'customers~4d5e6f707d5e', status: 'queued' } : { status: 'cancelling' }) as T;
+    },
+  };
+}
+
+const session = (role: Role): Session => ({ name: 'Oleksii', role, auth: 'basic', expires: null, signed_in: null, csrf: 't' });
 
-function render(over: { missing?: boolean; read?: Partial<JobPage['read']> } = {}) {
-  const model = new Model(client);
+function render(
+  over: { missing?: boolean; read?: Partial<JobPage['read']>; job?: number; role?: Role; offline?: boolean; fail?: HttpError } = {},
+) {
+  history.replaceState(null, '', '/ui/snapshots/x');
+  const router = new Router();
+  const api = client(over.fail ?? null);
+  const model = new Model(api);
   model.facts = jobFacts();
-  const page = new JobPage(client, jobs()[1].job_id, over.missing ? null : jobs()[1]);
+  const job = jobs()[over.job ?? 1];
+  const page = new JobPage(api, job.job_id, over.missing ? null : job);
   page.missing = over.missing ?? false;
   page.events = jobEvents();
   Object.assign(page.read, over.read ?? {});
   const target = document.createElement('div');
   document.body.replaceChildren(target);
-  mounted = mount(Job, { target, props: { page, model, now: NOW, stale: false, last: NOW } });
+  mounted = mount(Job, {
+    target,
+    props: { page, model, session: session(over.role ?? 'operator'), api, router, now: NOW, stale: false, last: NOW, offline: over.offline ?? false },
+  });
   flushSync();
-  return target;
+  return Object.assign(target, { api, router });
 }
 
+const button = (t: HTMLElement, label: string) => [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === label);
+
 const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
 
 describe("a job's page", () => {
@@ -79,6 +109,59 @@ describe("a job's page", () => {
     expect(text(t.querySelector('.parameters button.copy'))).toBe('copied');
   });
 
+  it('cancels a running job through its dialog, recorded with its note', async () => {
+    const t = render();
+    expect(button(t, 'Retry…')).toBeUndefined();
+    button(t, 'Cancel…')!.click();
+    flushSync();
+    const dialog = t.querySelector('[role="dialog"]')!;
+    expect(text(dialog.querySelector('h3'))).toBe('Cancel job 7c3a9d5e on customers?');
+    expect(text(dialog)).toContain('public.entries halts (COPY_CANCELLED)');
+    expect(text(dialog)).toContain('Recorded as: cancelled by Oleksii (operator)');
+    expect(dialog.querySelector('button.go')?.classList.contains('destructive')).toBe(true);
+    const note = dialog.querySelector('textarea')!;
+    note.value = 'ledger DB maintenance window';
+    note.dispatchEvent(new Event('input', { bubbles: true }));
+    dialog.querySelector<HTMLButtonElement>('button.go')!.click();
+    await vi.waitFor(() => expect(t.querySelector('[role="dialog"]')).toBeNull());
+    expect(t.api.sent).toEqual([['POST', `/v1/snapshots/${jobs()[1].job_id}/cancel`, { note: 'ledger DB maintenance window' }]]);
+  });
+
+  it('retries an ended job through its dialog, the tables not copied by default, and opens the new one', async () => {
+    const t = render({ job: 4 });
+    expect(button(t, 'Cancel…')).toBeUndefined();
+    button(t, 'Retry…')!.click();
+    flushSync();
+    const dialog = t.querySelector('[role="dialog"]')!;
+    expect(text(dialog.querySelector('h3'))).toBe('Retry job 9d5e2f0a on customers?');
+    expect([...dialog.querySelectorAll<HTMLInputElement>('input[name="tables"]')].map((r) => [r.value, r.checked])).toEqual([
+      ['not_copied', true],
+      ['all', false],
+    ]);
+    dialog.querySelector<HTMLInputElement>('input[name="truncate"]')!.click();
+    flushSync();
+    expect(text(dialog)).toContain('Truncate empties each table first');
+    dialog.querySelector<HTMLButtonElement>('button.go')!.click();
+    await vi.waitFor(() => expect(t.router.path).toBe('/ui/snapshots/customers~4d5e6f707d5e'));
+    expect(t.api.sent).toEqual([['POST', `/v1/snapshots/${jobs()[4].job_id}/retry`, { tables: 'not_copied', truncate: true }]]);
+  });
+
+  it("keeps the dialog open, saying why, when the server refuses; offers a viewer nothing", async () => {
+    const t = render({ job: 5, fail: new HttpError(409, 'every table of the job was copied; retry it with "tables": "all"') });
+    button(t, 'Retry…')!.click();
+    flushSync();
+    // Every table was copied: only "all" copies anything.
+    expect(text(t.querySelector('[role="dialog"]'))).toContain('Every table was copied: choose all to copy them again.');
+    t.querySelector<HTMLInputElement>('[role="dialog"] input[value="all"]')!.click();
+    flushSync();
+    t.querySelector<HTMLButtonElement>('[role="dialog"] button.go')!.click();
+    await vi.waitFor(() => expect(t.querySelector('[role="dialog"] .failed')).not.toBeNull());
+    expect(text(t.querySelector('[role="dialog"] .failed'))).toContain('every table of the job was copied');
+    unmount(mounted!);
+    mounted = undefined;
+    expect(render({ role: 'viewer' }).querySelector('.actions')).toBeNull();
+  });
+
   it('says when no pipeline of the generation has the job', () => {
     expect(text(render({ missing: true }).querySelector('[role="alert"]'))).toBe(
       'There is no job customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60: its pipeline is gone, or keeps its 100 newest ended jobs only.',
````

`ui/src/snapshots/actions.test.ts`:

````diff
diff --git a/ui/src/snapshots/actions.test.ts b/ui/src/snapshots/actions.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..db72d55dd11a0cfd398d0ac1014247c7ba79d5e0
--- /dev/null
+++ b/ui/src/snapshots/actions.test.ts
@@ -0,0 +1,56 @@
+import { describe, expect, it } from 'vitest';
+import { jobs } from './fixtures';
+import { cancelLines, canCancel, canRetry, retried, retryLines, retryTables } from './actions';
+
+const running = () => jobs()[1];
+
+describe("a job's actions", () => {
+  it('cancel says what becomes of each table: copied, halted again, or as it was', () => {
+    expect(cancelLines(running(), 'n1')).toEqual([
+      'customers restarts on n1 to end it: its copy stops at once, and the pipeline keeps streaming.',
+      'public.accounts stays copied.',
+      'public.entries halts (COPY_CANCELLED): the job emptied it first, so lake readers see it partly copied until a new job copies it.',
+      'public.balances stays as it was before the job.',
+      'Retry later starts a new job of the tables not copied, with the same options.',
+    ]);
+    // A table the job brought back from a halt halts again; a stopped pipeline ends the job at its start.
+    const back = { ...jobs()[2], tables: [{ ...jobs()[2].tables[0], from_halt: 'TABLE_DROPPED' }] };
+    expect(cancelLines(back, null)).toEqual([
+      'orders-pg ends it at its next start: no node runs it now.',
+      'public.order_items halts again (COPY_CANCELLED): the job was bringing it back from a halt.',
+      'Retry later starts a new job of the tables not copied, with the same options.',
+    ]);
+  });
+
+  it('retry copies the tables not copied, or all, truncating as the job did unless asked', () => {
+    const cancelled = jobs()[4];
+    expect(retryTables(running(), 'not_copied')).toEqual(['public.entries', 'public.balances']);
+    expect(retryTables(running(), 'all')).toEqual(['public.accounts', 'public.entries', 'public.balances']);
+    expect(retryLines(cancelled, 'not_copied', false, 'n1')).toEqual([
+      'A new job copies public.contacts again; customers restarts on n1 to take it, then keeps streaming.',
+      'Without truncate, lake readers see each table as it is while it copies; rows deleted at the source meanwhile stay in Delta.',
+      'It is recorded as retrying 9d5e2f0a, and its page links the two.',
+    ]);
+    const done = jobs()[5];
+    expect(retryTables(done, 'not_copied')).toEqual([]);
+    expect(retryLines(done, 'all', true, null)[0]).toBe('A new job copies public.order_items again; orders-pg restarts to take it, then keeps streaming.');
+    expect(retryLines(done, 'all', true, null)[1]).toBe('Truncate empties each table first: lake readers see it empty or partly copied until its copy ends.');
+  });
+
+  it('offers cancel while the job runs or waits, and retry once it ended', () => {
+    expect(jobs().map((j) => [j.status, canCancel(j), canRetry(j)])).toEqual([
+      ['queued', true, false],
+      ['running', true, false],
+      ['running', true, false],
+      ['failed', false, true],
+      ['cancelled', false, true],
+      ['completed', false, true],
+    ]);
+    expect(canCancel({ ...running(), status: 'cancelling' })).toBe(false);
+  });
+
+  it('records each as the server does', () => {
+    const s = { name: 'Oleksii', role: 'operator' as const };
+    expect([retried('cancel', s), retried('retry', s)]).toEqual(['cancelled by Oleksii (operator)', 'retried by Oleksii (operator)']);
+  });
+});
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 3 failed, 268 passed, and `snapshots/actions.test.ts` can't load (`./actions` isn't
there): `Job.test.ts`'s `cancels a running job through its dialog, recorded with its note`,
`retries an ended job through its dialog, the tables not copied by default, and opens the new
one`, `keeps the dialog open, saying why, when the server refuses; offers a viewer nothing` (no
`Cancel…` or `Retry…` button).

- [ ] **Step 3: Implement**

`actions.ts`; the page's buttons and the two dialogs (the retry's radios `name="tables"`
and checkbox `name="truncate"` as its children); a cancel reads the job again, a retry goes to
the new job; `App.svelte` passes the session, the client, the router and whether it is
offline.

`ui/src/App.svelte`:

````diff
diff --git a/ui/src/App.svelte b/ui/src/App.svelte
index ac2f0b4b48b5aa98ab513b315a408dff304072e9..01519f0f9ac88f31da65b3699660209487778cb5 100644
--- a/ui/src/App.svelte
+++ b/ui/src/App.svelte
@@ -236,7 +236,17 @@
       {/key}
     {:else if jobPage !== null && jobPage.id === jobId}
       {#key jobPage}
-        <Job page={jobPage} {model} {now} stale={live.stale(now)} last={live.last} />
+        <Job
+          page={jobPage}
+          {model}
+          {session}
+          {api}
+          {router}
+          {now}
+          stale={live.stale(now)}
+          last={live.last}
+          offline={live.state === 'offline'}
+        />
       {/key}
     {:else if router.section === 'snapshots' && router.rest.length === 0}
       <Snapshots {model} {router} {now} stale={live.stale(now)} last={live.last} />
````

`ui/src/snapshots/Job.svelte`:

````diff
diff --git a/ui/src/snapshots/Job.svelte b/ui/src/snapshots/Job.svelte
index d02e8b294e850914f7223c1d9cd1328646cf3094..4521acac1e6e97795716db78a4d8b2fe0e23a16f 100644
--- a/ui/src/snapshots/Job.svelte
+++ b/ui/src/snapshots/Job.svelte
@@ -2,24 +2,36 @@
   // A job's page (Admin_Console §4, mockup 08): its header; each table's copy and what lake
   // readers see of it; its effect on the pipeline since it began; its parameters, the full id to
   // copy; what was recorded of it.
+  import type { Client } from '../lib/api';
+  import { mayAct, noteBody } from '../lib/actions';
   import Chart from '../lib/Chart.svelte';
+  import Dialog from '../lib/Dialog.svelte';
   import { failingNotice, failures, staleNotice, type PartRead } from '../lib/notices';
+  import type { Router } from '../lib/router.svelte';
+  import type { Session } from '../lib/session';
   import { at } from '../model/facts';
   import type { Model } from '../model/model.svelte';
-  import { LAG_TARGET_S } from '../overview/attention';
+  import { LAG_TARGET_S, shortJob } from '../overview/attention';
   import { activity, marks } from '../pipelines/detail';
+  import { cancelLines, canCancel, canRetry, retried, retryLines, retryTables, type JobVerb, type Which } from './actions';
   import { EFFECT_LEAD_S, JOB_PART_NAMES, JOB_PARTS, type JobPage } from './page.svelte';
+  import { jobHref, nodeOf } from './rows';
   import { jobHeader, jobTables, parameters } from './view';
 
   interface Props {
     page: JobPage;
     model: Model;
+    session: Session;
+    api: Client;
+    router: Router;
     now: number;
     /** The live updates stopped: every number is as of `last`. */
     stale: boolean;
     last: number | null;
+    /** Offline: actions wait. */
+    offline: boolean;
   }
-  let { page, model, now, stale, last }: Props = $props();
+  let { page, model, session, api, router, now, stale, last, offline }: Props = $props();
 
   const j = $derived(page.job);
   const head = $derived(j === null ? null : jobHeader(j, model.facts, now));
@@ -37,6 +49,40 @@
 
   let hovered = $state<string | null>(null);
   let copied = $state(false);
+  let acting = $state<JobVerb | null>(null);
+  let which = $state<Which>('not_copied');
+  let truncate = $state(false);
+  const node = $derived(j === null ? null : nodeOf(model.facts, j.pipeline));
+  const blocked = $derived(
+    offline
+      ? 'Offline: actions wait until the console is live again.'
+      : acting === 'retry' && j !== null && retryTables(j, which).length === 0
+        ? 'Every table was copied: choose all to copy them again.'
+        : null,
+  );
+
+  /** Opens an action's dialog: a retry truncates as the job did, of the tables not copied. */
+  function open(v: JobVerb) {
+    which = 'not_copied';
+    truncate = j?.truncate ?? false;
+    acting = v;
+  }
+
+  async function act(v: JobVerb, note: string): Promise<string | null> {
+    const path = `/v1/snapshots/${encodeURIComponent(page.id)}/${v}`;
+    try {
+      if (v === 'cancel') {
+        await api.send('POST', path, noteBody(note));
+        void page.load(['job']);
+      } else {
+        const { job_id } = await api.send<{ job_id: string }>('POST', path, { tables: which, truncate, ...noteBody(note) });
+        router.go(jobHref(job_id));
+      }
+      return null;
+    } catch (e) {
+      return e instanceof Error ? e.message : String(e);
+    }
+  }
 
   async function copyId() {
     await navigator.clipboard?.writeText(page.id);
@@ -51,6 +97,14 @@
 {:else if j !== null && head !== null}
   <h2>{head.title} <span class="chip {head.state.tone}">{head.state.label}</span></h2>
   <p class="where muted"><a href={pipelineHref}>{j.pipeline}</a>{head.where.slice(j.pipeline.length)}</p>
+  {#if mayAct(session.role) && (canCancel(j) || canRetry(j))}
+    <div class="actions">
+      {#if canRetry(j)}<button type="button" disabled={offline} onclick={() => open('retry')}>Retry…</button>{/if}
+      {#if canCancel(j)}
+        <button type="button" class="destructive" disabled={offline} onclick={() => open('cancel')}>Cancel…</button>
+      {/if}
+    </div>
+  {/if}
   {#if stale}
     <p class="notice" role="status">{staleNotice(last, now)}</p>
   {/if}
@@ -150,6 +204,38 @@
   <p class="muted">Reading the job…</p>
 {/if}
 
+{#if acting === 'cancel' && j !== null}
+  <Dialog
+    title="Cancel job {shortJob(j.job_id)} on {j.pipeline}?"
+    lines={cancelLines(j, node)}
+    recorded={retried('cancel', session)}
+    confirm="Cancel the job"
+    destructive
+    {blocked}
+    onConfirm={(note) => act('cancel', note)}
+    onClose={() => (acting = null)}
+  />
+{:else if acting === 'retry' && j !== null}
+  <Dialog
+    title="Retry job {shortJob(j.job_id)} on {j.pipeline}?"
+    lines={retryLines(j, which, truncate, node)}
+    recorded={retried('retry', session)}
+    confirm="Retry the job"
+    {blocked}
+    onConfirm={(note) => act('retry', note)}
+    onClose={() => (acting = null)}
+  >
+    <fieldset class="which">
+      <legend>Tables</legend>
+      <label>
+        <input type="radio" name="tables" value="not_copied" bind:group={which} /> Only those not copied ({retryTables(j, 'not_copied').length})
+      </label>
+      <label><input type="radio" name="tables" value="all" bind:group={which} /> All ({j.tables.length})</label>
+    </fieldset>
+    <label><input type="checkbox" name="truncate" bind:checked={truncate} /> Truncate each table first</label>
+  </Dialog>
+{/if}
+
 <style>
   h2 {
     display: flex;
@@ -159,6 +245,22 @@
   .where {
     margin: -6px 0 10px;
   }
+  .actions {
+    display: flex;
+    gap: 6px;
+    margin-bottom: 12px;
+  }
+  .destructive {
+    color: var(--red);
+  }
+  .which {
+    border: 1px solid var(--border);
+    border-radius: 6px;
+    margin: 8px 0;
+  }
+  .which label {
+    display: block;
+  }
   table {
     width: 100%;
     border-collapse: collapse;
````

`ui/src/snapshots/actions.ts`:

````diff
diff --git a/ui/src/snapshots/actions.ts b/ui/src/snapshots/actions.ts
new file mode 100644
index 0000000000000000000000000000000000000000..c3aa136eafd83516dc41a90ff9c1f6c21e3b3116
--- /dev/null
+++ b/ui/src/snapshots/actions.ts
@@ -0,0 +1,74 @@
+// What the console lets an operator do to a snapshot job (Admin_Console §5, mockup 08): cancel it
+// while it runs or waits, retry it once it ended. Each dialog says what becomes of each table; the
+// server checks the role again and records the action.
+
+import type { Session } from '../lib/session';
+import type { Job, JobTable } from '../model/types';
+import { shortJob } from '../overview/attention';
+
+export type JobVerb = 'cancel' | 'retry';
+/** Which tables a retry copies (`POST /v1/snapshots/{job_id}/retry`'s `tables`). */
+export type Which = 'not_copied' | 'all';
+
+/** A job running or waiting can be cancelled; one being cancelled already can't again. */
+export const canCancel = (j: Job) => j.status === 'queued' || j.status === 'running';
+/** A job that ended can be retried. */
+export const canRetry = (j: Job) => j.finished_at !== null;
+
+/** The line an action will be recorded as: `cancelled by Oleksii (operator)`. */
+export function retried(verb: JobVerb, s: Pick<Session, 'name' | 'role'>): string {
+  return `${verb === 'cancel' ? 'cancelled' : 'retried'} by ${s.name} (${s.role})`;
+}
+
+const list = (ts: JobTable[]) => ts.map((t) => t.table).join(', ');
+const began = (t: JobTable) => t.started_at !== null || t.status === 'running';
+
+/** What a cancel does: the pipeline restarts to end the job; what becomes of each table. */
+export function cancelLines(j: Job, node: string | null): string[] {
+  const copied = j.tables.filter((t) => t.status === 'completed');
+  const open = j.tables.filter((t) => t.status !== 'completed');
+  const back = open.filter((t) => t.from_halt !== null);
+  const emptied = open.filter((t) => t.from_halt === null && j.truncate && began(t));
+  const kept = open.filter((t) => !back.includes(t) && !emptied.includes(t));
+  const one = (ts: JobTable[], single: string, many: string) => (ts.length === 1 ? single : many);
+  const out = [
+    node === null
+      ? `${j.pipeline} ends it at its next start: no node runs it now.`
+      : `${j.pipeline} restarts on ${node} to end it: its copy stops at once, and the pipeline keeps streaming.`,
+  ];
+  if (copied.length > 0) out.push(`${list(copied)} ${one(copied, 'stays', 'stay')} copied.`);
+  if (back.length > 0) {
+    out.push(
+      `${list(back)} ${one(back, 'halts', 'halt')} again (COPY_CANCELLED): the job was bringing ${one(back, 'it', 'them')} back from a halt.`,
+    );
+  }
+  if (emptied.length > 0) {
+    out.push(
+      `${list(emptied)} ${one(emptied, 'halts', 'halt')} (COPY_CANCELLED): the job emptied ${one(emptied, 'it', 'them')} first, so lake readers see ${one(emptied, 'it', 'them')} partly copied until a new job copies ${one(emptied, 'it', 'them')}.`,
+    );
+  }
+  if (kept.length > 0) {
+    out.push(`${list(kept)} ${one(kept, 'stays as it was', 'stay as they were')} before the job.`);
+  }
+  out.push('Retry later starts a new job of the tables not copied, with the same options.');
+  return out;
+}
+
+/** The tables a retry copies. */
+export function retryTables(j: Job, which: Which): string[] {
+  return j.tables.filter((t) => which === 'all' || t.status !== 'completed').map((t) => t.table);
+}
+
+/** What a retry does: a new job of the tables, its pipeline restarted to take it, the two linked. */
+export function retryLines(j: Job, which: Which, truncate: boolean, node: string | null): string[] {
+  const tables = retryTables(j, which);
+  return [
+    tables.length === 0
+      ? 'No table is left to copy: every one was copied.'
+      : `A new job copies ${tables.join(', ')} again; ${j.pipeline} restarts${node === null ? '' : ` on ${node}`} to take it, then keeps streaming.`,
+    truncate
+      ? 'Truncate empties each table first: lake readers see it empty or partly copied until its copy ends.'
+      : 'Without truncate, lake readers see each table as it is while it copies; rows deleted at the source meanwhile stay in Delta.',
+    `It is recorded as retrying ${shortJob(j.job_id)}, and its page links the two.`,
+  ];
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 275 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/App.svelte ui/src/snapshots/Job.svelte ui/src/snapshots/Job.test.ts ui/src/snapshots/actions.test.ts ui/src/snapshots/actions.ts
git commit -m "feat(ui): a job's cancel and retry, an operator's, each dialog saying what becomes of each table"
```

---

### Task 8: In a browser: a table copied, its job cancelled and retried; three more moves (`ui/e2e`, the E2E suite, the site)

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/console_app.rs`
- Modify: `docs/src/content/docs/deployment/console.md`
- Modify: `ui/e2e/budget.spec.ts`
- Create: `ui/e2e/tables.spec.ts`
- Modify: `ui/src/pipelines/detail.ts`
- Modify: `ui/src/tables/Table.svelte`
- Modify: `ui/src/tables/view.ts`

**Interfaces:**
- Consumes: Tasks 3 to 7's pages; `console_app.rs`'s `playwright`, `console`,
  `require_browser!`; the harness's `E2e`, `Options::pipeline`, `halts`, `insert_series`;
  `ui/e2e/common.ts`'s `act`, `signIn`.
- Produces: `the_tables_and_snapshots_pages_and_a_job_s_actions_in_a_browser`
  (`tables.spec.ts`); the budget's moves to the Tables, to a table and to the Snapshots
  (D-M16c.9).

- [ ] **Step 1: Write the failing tests**

On one node under `basic`, a table dropped and created again with 2 000 rows (halted
`TABLE_DROPPED`), chunks of 10: found under Halted, opened; copied again (the job's page
opens, running); the pipeline paused (the copy stops partway); cancelled through its dialog,
which says the table halts again, with a note; the pipeline resumed; retried through its
dialog (the new job links the first, and completes); the Snapshots list both; the table's halt
gone. Then the cancel (with its note) and the retry are recorded under `ops`, and no halt is
left.

`crates/data-avalanche/tests/e2e/console_app.rs`:

````diff
diff --git a/crates/data-avalanche/tests/e2e/console_app.rs b/crates/data-avalanche/tests/e2e/console_app.rs
index 602e9d931c23dc9f7f872fda4c1c76aa1e32847e..d4f2bf3dce7958d2c018aef4602901c4df367b0b 100644
--- a/crates/data-avalanche/tests/e2e/console_app.rs
+++ b/crates/data-avalanche/tests/e2e/console_app.rs
@@ -1,7 +1,8 @@
-//! The console's app in a browser (Admin_Console §10; M15, M16a, M16b): Playwright's flows
+//! The console's app in a browser (Admin_Console §10; M15, M16a, M16b, M16c): Playwright's flows
 //! (`ui/e2e`) against a node under each `globals.api.auth` mode, the console switched off, the
-//! pipelines' pages and their actions, the Cluster pages and a node's actions, and the page
-//! budgets (§8) with 50 pipelines on three nodes. Needs
+//! pipelines' pages and their actions, the Cluster pages and a node's actions, the Tables and
+//! Snapshots pages and a job's actions, and the page budgets (§8) with 50 pipelines on three
+//! nodes. Needs
 //! `DATA_AVALANCHE_BROWSER=1`, the app built into the binary (`npm ci && npm run build` in `ui/`,
 //! then the binary) and Playwright's Chromium (`npx playwright install chromium` in `ui/`);
 //! without the variable each skips itself.
@@ -12,7 +13,7 @@ use std::time::Duration;
 use data_avalanche_testkit::require_it;
 
 use crate::console_sessions::session_key;
-use crate::harness::{Doc, E2e, Options, Proc, eventually};
+use crate::harness::{Doc, E2e, Options, Proc, Source, eventually};
 use crate::idp::{Idp, Provider};
 use crate::nodes::{Cluster, ITEMS, MORE};
 
@@ -235,6 +236,79 @@ async fn the_cluster_pages_and_a_node_s_actions_in_a_browser() {
     c.stop().await;
 }
 
+/// The Tables and Snapshots pages under `basic` (mockups 07, 08): a table dropped and created
+/// again halts, and is found under Halted; its page copies it again and opens the new job's page;
+/// the copy, paused partway, is cancelled through its dialog, which says the table halts again,
+/// and is recorded with its note; resumed, the job is retried through its dialog, the new job's
+/// page links the first and copies the table, which clears its halt; the Snapshots page lists both.
+#[tokio::test]
+async fn the_tables_and_snapshots_pages_and_a_job_s_actions_in_a_browser() {
+    require_it!();
+    require_browser!();
+    let e = E2e::new(
+        "console_app_tables",
+        "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
+         CREATE TABLE gone (id bigint PRIMARY KEY, doc text);",
+        Options {
+            tables: ", snapshots: { mode: never, chunk_size: 10 }",
+            pipeline: "schema_evolution: { rescan_interval: 2s }",
+            api: ", auth: basic, user: ops, password: s3cret",
+            globals: &console(""),
+            ..Options::default()
+        },
+    )
+    .await;
+    let mut p = e.start(&[]);
+    p.ready().await;
+    e.streaming().await;
+    e.exec("DROP TABLE gone; CREATE TABLE gone (id bigint PRIMARY KEY, doc text)")
+        .await;
+    // Enough rows, ten to a chunk, that the copy is still running when the flow pauses it.
+    e.insert_series("gone", 2_000, Doc::Row).await;
+    eventually("gone halts", Duration::from_secs(60), async || {
+        e.halts()
+            .await
+            .tables
+            .iter()
+            .any(|h| h.table.name == "gone")
+    })
+    .await;
+    let table = match e.source {
+        Source::Postgres { .. } => format!("{}.gone", e.schema),
+        Source::Mysql(_) => "gone".to_owned(),
+    };
+    let env = [
+        ("DA_USER", "ops"),
+        ("DA_PASSWORD", "s3cret"),
+        ("DA_PIPELINE", e.test.as_str()),
+        ("DA_TABLE", table.as_str()),
+    ];
+    playwright("tables.spec.ts", p.port(), &env).await;
+
+    // The server recorded the cancel with its note, and the retry.
+    for (kind, note) in [
+        ("action.snapshot.cancel", Some("the wrong table")),
+        ("action.snapshot.retry", None),
+    ] {
+        let (_, _, body) = p
+            .exchange_ok("GET", &format!("/v1/events?kind={kind}"), &[OPS], "")
+            .await;
+        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
+        assert!(
+            v["events"].as_array().is_some_and(|e| e
+                .iter()
+                .any(|e| e["actor"]["name"] == "ops" && e["note"].as_str() == note)),
+            "{kind}: {body}"
+        );
+    }
+    assert!(
+        e.halts().await.tables.is_empty(),
+        "the retry cleared the halt"
+    );
+    assert!(p.terminate().await.success());
+    e.cleanup().await;
+}
+
 /// Admin_Console §8: the Overview drawn under 1 s, and moving between pages under 300 ms, with 50
 /// pipelines on three nodes.
 #[tokio::test]
````

`ui/e2e/budget.spec.ts`:

````diff
diff --git a/ui/e2e/budget.spec.ts b/ui/e2e/budget.spec.ts
index 9bc0b19389395dc5cd82dc68d9a4f81cfdce97b6..9e5c07b88ff682619f0cc1a409bdb97150922ef9 100644
--- a/ui/e2e/budget.spec.ts
+++ b/ui/e2e/budget.spec.ts
@@ -74,6 +74,10 @@ test(`moving between pages takes under ${MOVE_MS} ms`, async ({ page }) => {
     ['the pipelines to the Overview', await move(page, 'nav a[href="/ui/"]', '.tile', 5)],
     ['the Overview to the Cluster', await move(page, 'nav a[href="/ui/cluster"]', '.leases tbody tr', pipelines)],
     ['the Cluster to a node', await move(page, '.members a[href="/ui/cluster/nodes/n2"]', '.pipelines tbody tr a[href^="/ui/pipelines/"]', 1)],
+    ['a node to the Tables', await move(page, 'nav a[href="/ui/tables"]', 'tbody a.open[href^="/ui/tables/"]', pipelines)],
+    // The header, drawn from what the console knows; the columns come with the table's detail.
+    ['the Tables to a table', await move(page, 'tbody a.open[href^="/ui/tables/p01/"]', 'h2 .chip', 1)],
+    ['a table to the Snapshots', await move(page, 'nav a[href="/ui/snapshots"]', 'table.jobs tbody tr', 1)],
   ] as const;
   for (const [what, ms] of moves) console.log(`${what}: ${Math.round(ms)} ms`);
   for (const [what, ms] of moves) expect(ms, what).toBeLessThan(MOVE_MS);
````

`ui/e2e/tables.spec.ts`:

````diff
diff --git a/ui/e2e/tables.spec.ts b/ui/e2e/tables.spec.ts
new file mode 100644
index 0000000000000000000000000000000000000000..93d74a20a4e2a45a4a2a5c21b98e4a82ded2079f
--- /dev/null
+++ b/ui/e2e/tables.spec.ts
@@ -0,0 +1,76 @@
+import { expect, test, type Page } from '@playwright/test';
+import { act, env, signIn } from './common';
+
+const user = env('DA_USER');
+const password = env('DA_PASSWORD');
+const pipeline = env('DA_PIPELINE');
+/** The table the suite halted (dropped and created again), as the API names it. */
+const table = env('DA_TABLE');
+
+const dialog = (page: Page) => page.locator('[role="dialog"]');
+const tableAt = `/ui/tables/${encodeURIComponent(pipeline)}/${encodeURIComponent(table)}`;
+const jobAt = /\/ui\/snapshots\/[^/?]+$/;
+
+test("a halted table copied again from its page; the job cancelled, then retried, through their dialogs", async ({
+  page,
+}) => {
+  // Two copies of the table, ten rows a chunk, outlast the default 60 s.
+  test.setTimeout(240_000);
+  await page.goto('/ui/tables');
+  await signIn(page, user, password);
+  await expect(page.locator('.conn')).toHaveText('live', { timeout: 15_000 });
+  await expect(page.locator('h2')).toHaveText('Tables');
+
+  // The list: the halted table under Halted, its filter in the address; opened from its row.
+  await page.click('.chips >> text=Halted');
+  await expect(page).toHaveURL(/\/ui\/tables\?show=halted$/);
+  const row = page.locator('tbody tr', { has: page.locator(`a.open[href="${tableAt}"]`) });
+  await expect(row.locator('.chip')).toHaveText('halted TABLE_DROPPED', { timeout: 15_000 });
+  await row.locator('a.open').click();
+  await expect(page).toHaveURL(tableAt);
+
+  // Its page: the halt and what fixes it, its columns.
+  await expect(page.locator('.halt h3')).toContainText('TABLE_DROPPED');
+  await expect(page.locator('table.columns tbody tr').first()).toContainText('id');
+
+  // Copied again: the new job's page opens, and the copy runs.
+  await page.click('.actions >> text=Copy again…');
+  await expect(dialog(page)).toContainText(`Recorded as: snapshot started by ${user} (admin)`);
+  await page.click('[role="dialog"] button.go');
+  await expect(page).toHaveURL(jobAt);
+  const first = page.url();
+  await expect(page.locator('h2 .chip')).toHaveText(/^running/, { timeout: 30_000 });
+  // Paused, the copy stops partway, so the cancel below finds it running.
+  expect(await act(page, `/v1/pipelines/${encodeURIComponent(pipeline)}/pause`)).toBe(202);
+
+  // Cancelled through its dialog, which says the table halts again; recorded with its note.
+  await page.click('.actions >> text=Cancel…');
+  await expect(dialog(page)).toContainText('halts again (COPY_CANCELLED): the job was bringing it back from a halt.');
+  await expect(dialog(page)).toContainText(`Recorded as: cancelled by ${user} (admin)`);
+  await page.fill('[role="dialog"] textarea', 'the wrong table');
+  await page.click('[role="dialog"] button.go');
+  await expect(dialog(page)).toHaveCount(0);
+  await expect(page.locator('h2 .chip')).toHaveText('cancelled', { timeout: 60_000 });
+  await expect(page.locator('.events')).toContainText('"the wrong table"', { timeout: 15_000 });
+
+  // Resumed, then retried through its dialog: the new job's page opens, links the first, and
+  // copies the table.
+  expect(await act(page, `/v1/pipelines/${encodeURIComponent(pipeline)}/resume`)).toBe(202);
+  await page.click('.actions >> text=Retry…');
+  await expect(dialog(page).locator('input[name="tables"][value="not_copied"]')).toBeChecked();
+  await page.click('[role="dialog"] button.go');
+  await expect(page).not.toHaveURL(first);
+  await expect(page).toHaveURL(jobAt);
+  await expect(page.locator(`.parameters a[href="${new URL(first).pathname}"]`)).toBeVisible();
+  await expect(page.locator('h2 .chip')).toHaveText('completed', { timeout: 180_000 });
+
+  // The Snapshots page lists both jobs; the table's halt is gone.
+  await page.click('nav a[href="/ui/snapshots"]');
+  await expect(page.locator('table.jobs tbody a.open')).toHaveCount(2);
+  await expect(page.locator('table.jobs tbody')).toContainText('cancelled');
+  await expect(page.locator('table.jobs tbody')).toContainText('completed');
+  await page.goto(tableAt);
+  await expect(page.locator('h2 .chip')).not.toHaveText(/halted/, { timeout: 15_000 });
+  await expect(page.locator('.halt')).toHaveCount(0);
+  await expect(page.locator('.copies li')).toHaveCount(2);
+});
````

- [ ] **Step 2: Run them: they pass, on the pages Tasks 3 to 7 built**

Run (with the emulators up): `(cd ui && npm run build) && DATA_AVALANCHE_IT=1 DATA_AVALANCHE_BROWSER=1 DATA_AVALANCHE_UI=required cargo test -p data-avalanche --features e2e-hooks --test e2e console_app -- --test-threads=1`
Expected: PASS, eight tests: the flows check Tasks 3 to 7's pages, which are built (the
Tables and Snapshots flow 1.8 min, two copies of 2 000 rows ten a chunk; the budget's moves: a
node to the Tables 15 ms, the Tables to a table 8 ms, a table to the Snapshots 7 ms).

- [ ] **Step 3: Implement**

The site's console page: the Tables, a table's page, the snapshot jobs, a job's page and
its actions. And one `jobHref`: `tables/view.ts` and `pipelines/detail.ts` take
`snapshots/rows.ts`'.

`docs/src/content/docs/deployment/console.md`:

````diff
diff --git a/docs/src/content/docs/deployment/console.md b/docs/src/content/docs/deployment/console.md
index b1834ddd80bd735ab30c4956fbb8d929378eaff2..a48849ca557ba94b5e0799cbcd87a804f627cfd3 100644
--- a/docs/src/content/docs/deployment/console.md
+++ b/docs/src/content/docs/deployment/console.md
@@ -30,8 +30,8 @@ cookies are `Secure`, which browsers send over plain HTTP only to `localhost`.
 
 Every page has the same top bar: the sections, the live connection's state, the cluster's config
 generation, and who is signed in, with their role and the sign-out. This build has the
-**Overview**, the **Cluster** and the **Pipelines**; the other sections say they aren't in this
-build yet.
+**Overview**, the **Cluster**, the **Pipelines**, the **Tables** and the **Snapshots**; the other
+sections say they aren't in this build yet.
 
 The page shows the cluster as it is when it opens, then follows the cluster's live updates
 (`GET /v1/stream`) through whichever node served it, so it changes as things happen without a
@@ -166,6 +166,44 @@ asked. While the page is offline, actions wait.
 An action on the list reaches only the selected pipelines the filters show. Those a filter hides
 stay ticked and come back, selected, when the filter is cleared.
 
+### The tables
+
+**Tables** lists every pipeline's tables, the halted first: the state (`halted` with its code,
+`stale`, `snapshot` with its progress, `streaming`), the pipeline, how fresh it is for a lake
+reader (the source time of the newest change committed; a halted table's says how far behind),
+its changes a minute over 6 hours, its Delta version, the files the last MERGE rewrote against the
+table's (orange when over half of them), and its schema (the last day's change, its halt, its
+soft-dropped columns). The chips show the halted, the stale (older than the lag target while the
+source changes it), those whose schema changed in the last 24 hours, those with a costly MERGE and
+those being copied. The filters (chip, pipeline, name) and the sort are kept in the page's address,
+as on **Pipelines**. A pipeline whose figures couldn't be read is named at the top, and only its
+halted tables (from storage) are listed.
+
+A table's page has its state and pipeline, its halt (since when, what fixes it, a link to the
+runbook, and what happens to changes meanwhile), its changes a minute, MERGE cost and commit time
+over 24 hours with the events that marked them, its columns against the source's (soft-dropped
+ones marked), its jobs, and what happened to it. An `operator` or an `admin` can copy it again,
+truncated first or not, while its pipeline runs: the new job's page opens.
+
+### Snapshot jobs
+
+**Snapshots** shows the jobs running now (each one's progress against the source's row estimate,
+its node, who asked and what lake readers see meanwhile), the queued ones, the last 24 hours as a
+timeline (a job's bar from its start to its end, coloured by how it ended), and every job, the
+newest first, with filters by state, pipeline and who asked, kept in the address.
+
+A job's page has its tables, each with its rows against the estimate and what lake readers see,
+its rows a second and the pipeline's lag over the job, its parameters (who asked and why, its
+options, the job it retries or that retried it, who cancelled it), and its events. While a job
+runs the page reads it again every 5 s.
+
+An `operator` or an `admin` can cancel a job that runs or waits, and retry one that ended. The
+cancel's dialog says what becomes of each table: one copied stays copied, one the job was bringing
+back from a halt or had emptied first halts again (`COPY_CANCELLED`) until a new job copies it, and
+the rest stay as they were; the pipeline restarts on its node to end the job, and keeps streaming.
+The retry copies the tables not copied (or all of them), truncated first or not, as a new job that
+names the one it retries; its page opens.
+
 ## Signing in
 
 | `globals.api.auth` | What a person sees |
````

`ui/src/pipelines/detail.ts`:

````diff
diff --git a/ui/src/pipelines/detail.ts b/ui/src/pipelines/detail.ts
index ecea05e6d32b119e9d0302983371bf449147dd4a..ebb71529d992991a100e9902735507a3bfdf311c 100644
--- a/ui/src/pipelines/detail.ts
+++ b/ui/src/pipelines/detail.ts
@@ -8,6 +8,7 @@ import { at, route } from '../model/facts';
 import type { ClusterStatus, EventItem, Figures, Job, PipelineDetail, PipelineItem } from '../model/types';
 import { shortJob, walPast } from '../overview/attention';
 import type { Tone } from '../overview/derive';
+import { jobHref } from '../snapshots/rows';
 
 /** The events read for the page, and the newest shown in its activity. */
 export const ACTIVITY_READ = 50;
@@ -193,8 +194,6 @@ export interface Snapshot {
   earlier: { job: string; href: string; text: string }[];
 }
 
-const jobHref = (id: string) => `/ui/snapshots/${encodeURIComponent(id)}`;
-
 /** The running (or queued) job with its progress, and the three ended last. */
 export function snapshotPanel(jobs: Job[], now: number): Snapshot {
   const newest = [...jobs].sort((a, b) => (at(b.requested_at) ?? 0) - (at(a.requested_at) ?? 0));
````

`ui/src/tables/Table.svelte`:

````diff
diff --git a/ui/src/tables/Table.svelte b/ui/src/tables/Table.svelte
index 235feaa148e46cfa75c223375cbe20d1c945382f..f6ae3146d992a8b6401e813e078336370d0c7b47 100644
--- a/ui/src/tables/Table.svelte
+++ b/ui/src/tables/Table.svelte
@@ -12,7 +12,8 @@
   import type { Model } from '../model/model.svelte';
   import { activity, marks } from '../pipelines/detail';
   import { HISTORY_SINCE_S, TABLE_PART_NAMES, TABLE_PARTS, type TablePage } from './page.svelte';
-  import { columnRows, copies, copyLines, haltPanel, jobHref, RUNBOOK, tableHeader } from './view';
+  import { jobHref } from '../snapshots/rows';
+  import { columnRows, copies, copyLines, haltPanel, RUNBOOK, tableHeader } from './view';
 
   interface Props {
     page: TablePage;
````

`ui/src/tables/view.ts`:

````diff
diff --git a/ui/src/tables/view.ts b/ui/src/tables/view.ts
index 4e39cd57256b7a1dd5068d1d890bc343a9a20aa8..4008c17df0cc3dcd621b31acf4708ce787632c6a 100644
--- a/ui/src/tables/view.ts
+++ b/ui/src/tables/view.ts
@@ -8,6 +8,7 @@ import { at, tablesOf, type Facts } from '../model/facts';
 import type { Column, TableDetail, TableJob } from '../model/types';
 import { shortJob } from '../overview/attention';
 import type { Tone } from '../overview/derive';
+import { jobHref } from '../snapshots/rows';
 
 /** The site's runbook for a halted table: each code's cause and fix. */
 export const RUNBOOK = 'https://alex-karpenko.github.io/data-avalanche/runbooks/halted-table/';
@@ -160,8 +161,6 @@ const MARKS: Record<TableJob['status'], string> = {
   cancelled: 'cancelled',
 };
 
-export const jobHref = (id: string) => `/ui/snapshots/${encodeURIComponent(id)}`;
-
 /** The jobs that copied it, newest first: how each went, its rows, who asked and why. */
 export function copies(jobs: TableJob[], now: number): Copy[] {
   return jobs.map((j) => {
````

- [ ] **Step 4: Run the tests and the gates**

Run the E2E command of Step 2, and `(cd ui && npm test)`: 275 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

and `cargo xtask docs --check`, `(cd docs && npm run build)`.

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A crates/data-avalanche/tests/e2e/console_app.rs docs/src/content/docs/deployment/console.md ui/e2e/budget.spec.ts ui/e2e/tables.spec.ts ui/src/pipelines/detail.ts ui/src/tables/Table.svelte ui/src/tables/view.ts
git commit -m "test(e2e): the Tables and Snapshots pages and a job's actions in a browser, three more moves within 300 ms; the site"
```

---

## Exit

- Spec patch S-M16c.1 applied before Task 1 (approved 2026-11-26).
- Every task committed, one commit each, after the plan's commits; the gates pass on the last one
  (`cargo fmt --all --check`, both clippy runs, `cargo test --workspace`, and in `ui/`
  `npm run check`, `npm test`, `npm run build`).
- With the emulators up, the app built in and Chromium installed: the whole E2E suite on
  PostgreSQL 18 with `DATA_AVALANCHE_UI=required DATA_AVALANCHE_BROWSER=1`, the console's eight
  flows among it, the navigation budget's nine moves each under 300 ms.
- `cargo xtask docs --check` and `cd docs && npm run build` pass.
- `Admin_Console.md` §4.5 checked against what was built.
- At the plan's verification (the code above, on `946baa2`, each task's red and green commits
  apart, the diffs replayed to the same trees): every Step 2 failure as stated, and each green
  as stated (Task 1: 241 of the API crate's lib tests; the UI: 215, 229, 246, 257, 268, 275); at
  Task 8, `cargo test --workspace` passed (1 855), both clippy runs and `cargo fmt --all --check`
  clean, svelte-check 0 errors and 0 warnings, `cargo xtask docs --check` held and the site built;
  the console's eight browser flows passed together (228 s): the first page drawn in 335 ms, the
  moves 20, 13, 16, 13, 17, 11, 15, 8 and 7 ms.
  One fault the browser found, which the unit tests didn't, is fixed in the tasks above: a
  table's page drew nothing until its detail came, which reads the Delta log (651 ms on the
  budget's cluster, past the 300 ms budget). It is now drawn at once from what the console knows
  (`seedDetail`), the columns and jobs saying they are being read (Task 4).
- Then, on Oleksii's request: the whole-branch review and its fixes, the push, the PR.

## Deviations during execution

- **Task 3, `ui/src/tables/rows.test.ts` (fix commit after the task's own).** The task review
  found D-M16c.3's wording ("the last day's change, else the halt's detail") the reverse of the
  code, which shows a halted table's halt detail first, and no test of a halted table with a
  schema event that day. The code's order stands: the halt is why the table is behind, and an
  `UNSAFE_DDL` halt's detail names the same change the day's event does. D-M16c.3 now says so,
  and a test pins it (`names a halted table's halt, not the day's change to it`). The review's
  other finding, streamed samples not thinned to the read's 5 min step, stands as planned: a
  table's samples come every 60 s (`TABLE_SAMPLE_EVERY`) and the line keeps 6 hours, at most
  about 430 points a table. The test makes each later task's UI count one higher than its steps
  state (Task 4: 1 failed, 230 passed, then 247; and so on to 276).
- **Task 5, `ui/src/snapshots/rows.test.ts` (fix commit after the task's own).** The task review
  found the list's test expecting the start time as `clock(…)` where `jobRows` writes it with
  `stamp(…)`, which adds the date when the start falls on another local day than now: the test
  failed where 14:02 UTC is just past local midnight (`TZ=Australia/Brisbane`, UTC+10). The
  expectations are now `stamp(…)`, and the snapshots tests pass in UTC and UTC+10. An older test,
  M16a's `pipelines/detail.test.ts` (the activity), fails the same way under UTC+10; it is left
  for the whole-branch review.
- **Task 6, `ui/src/snapshots/{view.test.ts,Job.svelte,Job.test.ts}` (two commits after the
  task's own).** The implementer found the header test expecting `clock(…)` where `jobHeader`
  writes `stamp(…)`, failing under UTC+10 as Task 5's did; it expects `stamp(…)` now. The task
  review then found the full id's copy button saying "copied" when there is no clipboard (a
  console served over plain HTTP) and leaving a refused write unhandled: it now says
  "couldn't copy: select the id" (the id is shown beside it), also after a copy that worked, with
  three tests. The UI counts from here: Task 7 3 failed, 272 passed, then 279; Task 8 279. Task 7's diffs to `Job.svelte` and
  `Job.test.ts` apply with `git apply --3way`.
- **Task 7.** Its diffs to `Job.svelte` and `Job.test.ts` met Task 6's copy-button fix at the
  same lines; both sides only added code there, and the merge keeps both (`git apply --3way`,
  the conflicts resolved by keeping each side).
- **Task 8.** The console's eight browser flows on PostgreSQL 18 passed, before and after the
  task's last step (193 s, 197 s): the first page drawn in 380 and 418 ms, the nine moves at most
  29 ms (a node to the Tables 24 and 11 ms, the Tables to a table 8 and 8 ms, a table to the
  Snapshots 5 and 14 ms); the Tables and Snapshots flow 1.5 and 1.4 min.
- **The whole-branch review (2026-12-01).** "With fixes": no Critical, two Important, seven Minor,
  and the task reviews' deferred minors triaged. Fixed in four commits after `72e2c63`:
  - (Important) A pipeline whose holder can't be asked listed its tables from the figures the
    model kept from that holder, as green `running` rows, against Review Focus #3. `tablesOf`
    (`model/facts.ts`) now takes such a pipeline's tables from storage (its halts). So the
    Overview's counts, its attention list, the pipeline list and a table's seed no longer count
    a silent holder's leftover figures either. The scoped re-review found that this kept a
    recovered or new holder's figures hidden until a table event arrived, so a `lease.*` or
    `member.*` event now also rereads the tables.
  - (Important) A job's ids are UUIDv7, and their first 8 characters are the top of a millisecond
    clock. Two retries asked within about 65 s showed the same short id, and the job page's
    parameters, keyed by label and text, threw a duplicate key. They are keyed by their link now.
    The short id stays the uuid's first 8 characters (Admin_Console §4, M13c's `job_event`); it
    is raised with Oleksii as a separate question.
  - (Minor) The site's console page now says `running`, as the UI does, with the halt first in the
    schema column. D-M16c.3 now names `running` too. `table=*` has a MySQL test. The list groups
    the day's schema events by pipeline once a pass. The 5 s rereads of the jobs and a job skip
    a hidden tab. Queued and running jobs' times are stamped (they add the date). "Copy again…"
    waits for the table's detail. Fresh figures clear the table page's "couldn't be asked".
    M16a's activity uses `stamp`, so `pipelines/detail.test.ts` passes under UTC+10.
  - Left as they are: the Snapshots list has no cap on its rows (it would take 50 pipelines each
    with 100 ended jobs to reach 5 000). Addresses of an unknown shape fall to "not in this build
    yet", as M16a's do. Review Focus #1's "the halt cleared only by the retry" is pinned by the
    worker's unit test `a_cancelled_copy_of_a_halted_table_halts_it_again`, not by Task 8's
    browser flow.
  - After the fixes, every gate passes: the workspace's 1 856 tests and the UI's 286, in UTC and in
    UTC+10, fmt, both clippy runs, svelte-check, the build and `cargo xtask docs --check`. The
    console's eight browser flows pass (213 s). The first page was drawn in 293 ms, and the nine
    moves took at most 19 ms.
