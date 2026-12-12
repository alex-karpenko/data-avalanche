---
updated: 2026-12-12
domain: Architecture
tags: [v1.1, implementation-plan, index, console]
---

# v1.1 planning artifacts

This folder holds the plans for **building** 1.1.0, the embedded admin console, and its 1.1.1
maintenance release (below, "For 1.1.1"); 1.2.0's plans are in `doc/v1.2/`. 1.1.0's design is
`doc/research/Admin_Console.md` and its spec changes are in `doc/specs/` (the web console,
`globals.console`, V-128…V-136). The approved page mockups are in [`mockups/`](mockups/). When a
plan and a spec disagree, the spec wins: stop and raise it.

The plans follow `doc/v1.0/README.md`: how they are written and run, the test gates, the release
checklist and the commit conventions all apply unchanged. 1.1.0 is one release built as several
milestones, each on its own branch with its own PR, and nothing is tagged until the last one
merges (Admin_Console §14).

## Index

| File | What it is | Status |
|---|---|---|
| [`mockups/`](mockups/) | The console's pages: Overview, Cluster, node, Pipelines, pipeline, table, snapshot jobs, Events, Config, sign-in and errors, node actions and degraded states | Approved 2026-11-14 |
| [`M13a-console-events.md`](M13a-console-events.md) | `globals.console` and the console's oauth2 fields (V-128…V-136); the cluster's event timeline in `globals.state`; who did each mutating call, refused attempts too; the cluster's own events; `GET /v1/events`; the events page and alert | **Executed 2026-11-15**: seven tasks, the whole-branch review and its fixes; V-137 added (spec `c4184d7`); deviations in the plan. **Merged (#27)** |
| [`M13b-console-nodes.md`](M13b-console-nodes.md) | The gossip's v2 (each node's API address and file hash; `globals.api.advertise_url`, V-138); a node's detail and its actions (leave, shutdown, config) through any node with the caller's own credentials; process and gossip figures; config generations with who published each and why, their texts with secrets masked, the diff, each node's file | **Approved 2026-11-15**, with spec patch S-M13b.1 (applied); **Done**: nine tasks, whole-branch review and its fixes, spec patches S-M13b.1 and S-M13b.2. **Merged (#28)** |
| [`M13c-console-jobs.md`](M13c-console-jobs.md) | Every pipeline's snapshot jobs; a job's figures (rows against the source's estimate, rate, ETA, what lake readers see); cancel a job (`COPY_CANCELLED`) and retry it; M13b's and M13a's carry-ins (scheme-relative URLs masked, the events' expiry batched) | **Approved 2026-11-17**, with spec patch S-M13c.1 (applied); **Done**: nine tasks, whole-branch review and its fixes, spec patches S-M13c.1 and S-M13c.2; deviations in the plan. **Merged (#29)** |
| [`M13d-console-pipelines.md`](M13d-console-pipelines.md) | A pipeline's live figures from the node that runs it, asked of any node; the source's detail (PostgreSQL's slot, WAL held, publication; MySQL's position and binlog expiry); each table's figures and freshness; a table's page (halt and its time, Delta facts, columns against the source's, jobs); every pipeline's tables | **Approved 2026-11-18**, with spec patch S-M13d.1 (applied); amended 2026-11-18 with S-M13d.2 (the `copied` state, a Task 5 fix round); **Done**: nine tasks, whole-branch review and its fixes, spec patches S-M13d.1, S-M13d.2 and S-M13d.3; deviations in the plan. **Merged (#30)** |
| [`M13e-console-history.md`](M13e-console-history.md) | The chart history: each node samples the series it owns (a pipeline's lag, changes, WAL held, binlog lag and snapshot rate; its tables' changes, MERGE cost and commit time; the node's memory, CPU and lease renewals) into `globals.state`, kept for `globals.console.history.retention`; `GET /v1/history` from any node; a pipeline's older range from `globals.console.prometheus` | **Approved 2026-11-19**, with spec patch S-M13e.1 (applied); amended 2026-11-19 with S-M13e.2 (an asked step keeps at most 1440 points, a Task 4 fix round); **Done**: seven tasks, whole-branch review and its fixes, spec patches S-M13e.1 and S-M13e.2; deviations in the plan. **Merged (#31)** |
| [`M13f-console-stream.md`](M13f-console-stream.md) | The live stream: `GET /v1/stream`, server-sent events from any node; each node publishes its pipelines' states as they change, their live figures and its own every 5 s, each chart sample and each event written; the node asked follows every other member's stream with the caller's credentials and merges them; no replay | **Approved 2026-11-19**, with spec patch S-M13f.1 (applied); **Done**: six tasks, whole-branch review and its fixes; deviations in the plan. **Merged (#32)** |
| [`M14-console-sessions.md`](M14-console-sessions.md) | Sign-in under each `globals.api.auth` mode: `basic`'s form (failures counted per address), `oauth2`'s authorization code with PKCE, `jwt`'s token, `none`'s banner; a session in an encrypted cookie every node opens and verifies again, lasting `session_ttl` from sign-in; the API takes it, with an anti-forgery token for what changes something; peers verify it; a stream ends with its credentials; the 401 and 403 pages, rendered by the server | **Approved 2026-11-24**, with spec patch S-M14.1 (applied); **Done**: six tasks, whole-branch review and its fixes, spec changes for the `basic` attempt limit and V-129 (`public_url` an origin, no user information); deviations in the plan. **Merged (#33)** |
| [`M15-console-overview.md`](M15-console-overview.md) | The console's app (Svelte, built into the binary by the API crate's `build.rs`, served under `/ui/`): the frame (the session kept fresh, the `/v1` client with the anti-forgery token, the live stream and its state, the sections) and the Overview (tiles, needs attention with fixed thresholds stated on the page, the pipelines worst first with the last hour's lag, the newest events); the flows in a browser (Playwright: sign-in per mode, the Overview live, the console off, the first page within 1 s with 50 pipelines); `/v1/pipelines` reads its pipelines at once (bounded); the image and CI build the app; the chart's console values and NOTES | **Approved 2026-11-25**; **Done**: six tasks, two task fix rounds, the whole-branch review and its fixes; deviations in the plan. **Merged (#34)** |
| [`M16a-console-pipelines.md`](M16a-console-pipelines.md) | The pieces every page shares (the cluster's model, the chart on uPlot with its events and hover links, the action dialog, lists with their view in the address and keys) and the Pipelines section: the list (worst first, filters and sort, a selection acted on one at a time), a pipeline's page (header and lease, actions, the lag over 6 hours with its events, tables, source, snapshot, activity); `/v1/pipelines` names source and sink; the flows in a browser and moving between pages within 300 ms | **Approved 2026-11-25**; **Done**: six tasks, fix rounds on Tasks 2, 4, 5 and 6, the whole-branch review and its fixes; deviations in the plan. **Merged (#35)** |
| [`M16b-console-cluster.md`](M16b-console-cluster.md) | The Cluster section: the page (tiles, members with their slowest lease renewal of the hour, the pipelines away from their owner with why and when they go back, the leases, the pending removals), a node's page (header, its pipelines, lease renewals, memory and CPU over 6 hours, its activity and gossip), a node's leave and shutdown (an admin's; the shutdown confirmed by the node's name); `/v1/cluster/status` names each member's start and the cluster's settings, `GET /v1/cluster/removals` and the yellow rule for a removal pending over 2 min (DA-API-21); the console's status in the user menu; every page's notices worded alike, a pipeline's lease after a failed cluster read; the Cluster flows in a browser on three nodes, two more moves within 300 ms | **Approved 2026-11-26**, with spec patch S-M16b.1 (applied); **Done**: seven tasks, fix rounds on Tasks 3 and 6, the whole-branch review and its fixes; deviations in the plan. **Merged (#36)** |
| [`M16c-console-tables.md`](M16c-console-tables.md) | The Tables section: the list (worst first, freshness, changes over 6 hours, MERGE cost, schema; filters and sort in the address) and a table's page (halt and its fix, charts over a day, columns, jobs, history, copy again); the Snapshots section: the running and queued jobs, the day's timeline, every job, a job's page (each table's copy and what lake readers see, its effect on the pipeline, parameters, events); a job's cancel and retry, each saying what becomes of each table; `/v1/history`'s `table=*`; the row navigation and styles every list shares; the flows in a browser, three more moves within 300 ms | **Approved 2026-11-26**, with spec patch S-M16c.1 (applied); **Done**: eight tasks, fix rounds on Tasks 3 and 6, the whole-branch review and its fixes; deviations in the plan. **Merged (#38)** |
| [`M16d-console-events-config.md`](M16d-console-events-config.md) | The Events section: the cluster's timeline (a range or a span, chips that count, filters and search in the address, a histogram to drag across, an event opened with its objects and what happened around it, new events held above the list) and its export as CSV or JSON (the range read again in full when the page holds only its newest 5 000, no formula in a cell); the Config section: the running generation, the generations and the diff between any two (each change with what a reload of it did), which generation each node runs and whether its file differs, a node's file validated and reloaded (restart-only changes accepted, a note, checked again before it publishes, and only the text checked published: the check's hash, `?hash=`, and the generation it was against, `?against=`); the Overview's actions read past the events' scan limit; an address that names no page says so; the flows in a browser, two more moves within 300 ms | **Approved 2026-12-01**; amended 2026-12-02 with spec patches for Tasks 6b and 6c (the check's `hash`, the reload's `?hash=` and `?against=`); **Done**: nine tasks, fix rounds on Tasks 2, 6 and 6b, the whole-branch review and its fixes; deviations in the plan. **Merged (#40)** |
| [`v1.1.0-release.md`](v1.1.0-release.md) | The `1.1.0` release by `doc/v1.0/README.md`'s checklist: every dependency at its newest stable version or held (deltalake-core 1.1.5, serde-saphyr 2.2, Rust 1.100.1; arrow 59, mysql_common 0.37, TypeScript 6 and DuckDB 2.0.0 held), chrono's unmaintained notices accepted (DA-DEP-6, their migration to jiff, planned for 1.1.1), the verification runs, the bump | **Released** 2026-12-04: `v1.1.0` on `8898e72` (#41, then #44, a third refresh pass because `deps --check` failed on #41's merge commit), `release.yml` run 47320249815 (images, chart, GitHub release). Verified before #41's merge: hermetic 1859; integration with real GCS; E2E 68/68 on PostgreSQL 18 and MySQL 8.4; bench 3/3 and chaos 4/4 on both; the 24 h soak 24/24 checks; `cloud.yml` green on S3, GCS and Azure |
| [`M17a-thresholds.md`](M17a-thresholds.md) | 1.1.1: the console's attention thresholds as config (DA-OPS-15): each pipeline's `lag_target` and `globals.console.attention` (V-139, V-140, spec patch S-M17a), class R; the node that runs a pipeline exports its lag target and its slot's WAL threshold (`data_avalanche_lag_target_seconds`, `data_avalanche_wal_lag_threshold_bytes`) beside the lag and the WAL; the API sends them, the console reads them | **Approved 2026-12-04**, with spec patch S-M17a (applied); **Done**: five tasks, the whole-branch review and its fixes (a table's `stale` against its pipeline's `lag_target`); deviations in the plan. **Merged (#46)** |
| [`M17b-alerts-dashboards.md`](M17b-alerts-dashboards.md) | 1.1.1: the alerts and the dashboards (DA-OBS-11, DA-OBS-10), with the metrics they need (spec patch S-M17b): the server's binlog expiry, the snapshot jobs by outcome, the config generation catalogued, the rows written and the MERGE cost counted at each commit and per table with `per_table`; 21 alerts (23 rules) with `promtool` tests and a runbook section each; Grafana dashboards of the cluster, the pipelines and a pipeline; the chart's ServiceMonitor, PrometheusRule and dashboards' ConfigMap, off by default | **Approved 2026-12-04**, with spec patch S-M17b (applied); **Done**: six tasks, the whole-branch review and its fixes (the failure counters from 0, a release's nodes compared within it, a stalled per-table snapshot); deviations in the plan. **Merged (#47)** |
| [`M17c-jiff.md`](M17c-jiff.md) | 1.1.1: our times on `jiff` and the config's durations on a grammar of our own (DA-DEP-6, spec patch S-M17c): the grammar `humantime` 2.4 read, its text form in days at most; MySQL's calendar through `jiff::civil`, to 9999-12-31; every `DateTime<Utc>` a `Timestamp`, the state documents' times, the events' and charts' keys unchanged; chrono and `humantime` leave our dependencies (arrow and delta-rs keep linking them) | **Approved 2026-12-05**, with spec patch S-M17c (applied); **Done**: three tasks, a fix round on Task 2, the whole-branch review and its fixes (a time before year 0000 refused by the API, as 1.1.0 did); deviations in the plan. **Merged (#48)** |
| [`M17d-memory.md`](M17d-memory.md) | 1.1.1: memory (DA-SINK-13, DA-SINK-14): the binary on jemalloc, tuned to hand freed memory back; `globals.sink.merge_concurrency` (`off`, a number, or `auto`: half the node's memory, each MERGE at three times its table; V-141, spec patch S-M17d.1), class R, its waits counted (`data_avalanche_sink_merge_wait_seconds_total`, S-M17d.2) and on the Pipeline dashboard; what `merge_memory_limit` bounds, corrected; a day-long run on k3s under a 1Gi limit; the manual setup's lakes vacuumed every 10 minutes (a CronJob); the wait's alert (`DataAvalancheMergeWait`) and the Cluster dashboard's wait by node. The smaller target file size was measured and dropped | **Approved 2026-12-05**, with spec patches S-M17d.1 and S-M17d.2 (applied, `a8f9d5c`); Task 7, the lakes' vacuum, approved 2026-12-08, **revised and approved 2026-12-09** (every 10 minutes; Task 7 before the day run again); Task 8, the MERGE wait's alert and Cluster panel, approved 2026-12-09; **Done**: eight tasks, the day run at 1Gi ruled a pass (Oleksii, 2026-12-10), the whole-branch review and its fixes (the image built without jemalloc's tuning, now in its context); deviations in the plan. **Merged (#49)** |
| [`M17e-log-format.md`](M17e-log-format.md) | 1.1.1: the JSON log line in order (Oleksii, 2026-12-08): `timestamp`, `level` in lower case, `message`, the event's fields by name at the top level (no `fields` object), then `target`, the spans and the trace ids; a field named like one of the line's keys written `field.<name>`; `compact` and `pretty` unchanged; spec patch S-M17e.1 (config §6.4). And the tracing E2E test takes only its own run's spans (its flake when run within 5 s of itself) | **Approved 2026-12-08**; Task 3, delta-rs's upload-budget warning once a node, with spec patch S-M17e.1 (applied), **approved 2026-12-10**; **Done**: three tasks, the whole-branch review and its fixes; deviations in the plan. Task 4, added 2026-12-10: `globals.sink.delta.merge_concurrency`, `auto` by default, with spec patch S-M17e.2; Task 5, the E2E harness waits for PostgreSQL's walsender (#50's CI): **approved 2026-12-10**, S-M17e.2 applied; **Done**: Tasks 4 and 5, each reviewed. **Merged (#50)** |
| [`v1.1.1-release.md`](v1.1.1-release.md) | The `1.1.1` release by `doc/v1.0/README.md`'s checklist: the refresh (serde-saphyr 3.0, sysinfo 0.40, jemalloc 0.8, if-addrs 0.16; arrow 59, mysql_common 0.37, TypeScript 6 and DuckDB 2.0.0 still held), the manual setup's vacuum (Full mode at a 15-minute retention), the verification runs, the bump | **Released** 2026-12-12: `v1.1.1` on `bb8a6e5` (#51, then #52, a third refresh pass because `deps --check` failed on #51's merge commit), `release.yml` run 48941932695 (images, chart, GitHub release). Verified before #51's merge on `711162a`: hermetic and integration 1911; E2E 70/70 on PostgreSQL 18 and MySQL 8.4; bench 3/3 and chaos 4/4 on both; the soak 19/19 checks (the disk filled at 19 h; ruled a pass); `ci.yml` and `cloud.yml` green |

## For the 1.1.0 release notes

Collected as the milestones land, for the release's notes, which the upgrade runbook's "Rolling
back" (`docs/src/content/docs/runbooks/upgrade.md`) points at. At the release they became that runbook's "From 1.1 back
to 1.0" (2026-12-02).

- **Rolling back to 1.0 after a snapshot job was cancelled** (M13c): a `COPY_CANCELLED` halt is a
  halt code 1.0 doesn't know, so a 1.0 node refuses that pipeline's halts and the pipeline's start
  fails. Before rolling back, copy each such table again (retry its job), which clears the halt. A
  1.0 node also skips every job a 1.1 node asked (each records who asked, by role).
- **Rolling back to 1.0 with a halted table** (M13d): 1.1 records when each halt began (`since` in
  the pipeline's `halts.json`), a field a 1.0 node refuses, so the pipeline's start fails on 1.0.
  Before rolling back, remove `since` from each such pipeline's `halts.json`; the halts stay.
- **Rolling back to 1.0 leaves the chart history** (M13e): 1.1 keeps it under `history/` in
  `globals.state`, which a 1.0 node neither reads nor expires. Delete that folder after rolling
  back, or leave it: nothing else reads it.

## For 1.1.1

The next maintenance release, built as five plans, each on its own branch with its own PR
(Oleksii, 2026-12-04): **M17a** the thresholds (first: M17b's alerts compare with its metrics),
**M17b** the alerts and the dashboards, **M17c** jiff, **M17d** memory, then
`v1.1.1-release.md` (the refresh, the verification, the bump). **M17e**, the JSON log line in
order, joined them on 2026-12-08 (Oleksii). Settled with them: the nodes
export the thresholds as metrics, so the alerts follow the configured values; the alerts and the
dashboards ship as files and as chart options, off by default (a `PrometheusRule`, a
`ServiceMonitor`, the dashboards in a ConfigMap labelled for Grafana's sidecar); the memory item
adds a sink key for the target file size (a spec change) and the day-long run.

- **jiff** (DA-DEP-6): our own chrono and humantime use moves to `jiff`; arrow's and delta-rs's
  chrono types are converted at their edge.
- **Memory** (`v1.1.0-release.md` §2): a day-long run at steady table sizes, and a smaller target
  file size for small pods. Measured while planning M17d (Oleksii, 2026-12-05): a MERGE's memory
  follows its table, not its files, so the target file size was dropped; jemalloc in place of the
  C library's allocator, and a limit on a node's MERGEs at once, then the day-long run.
- **Grafana dashboards** (DA-OBS-10, Oleksii, 2026-12-04): dashboard(s) for the cluster, the
  pipelines and the tables, over everything useful in the metrics, shipped beside
  `deploy/prometheus/` and referenced from the site's observability page.
- **Prometheus alerts** (DA-OBS-11, Oleksii, 2026-12-04): a full example file of useful alerts
  in place of the six-rule starting set, each with a `promtool` test, documented in the site's
  Alerts section.
- **Configurable attention thresholds** (DA-OPS-15, Oleksii, 2026-12-04): the console's fixed
  thresholds (the lag target 60 s, the WAL share 50% or 16 GiB, paused for 1 h, failed jobs in
  24 h, lease losses in 1 h, an unheld lease's 30 s grace) move into `globals.console`, with a
  per-pipeline lag target. A spec change (new fields and V-rules, approved before the plan runs);
  the alerts above are written against the same thresholds.

## For the 1.1.1 release notes

Collected as the milestones land, for the release's notes.

- **The alerts compare with each pipeline's thresholds** (M17b): `DataAvalancheReplicationLag` and
  `DataAvalancheWalLag` use the pipeline's configured `lag_target` and `globals.console.attention`;
  the single rule group of the starting set became five, with 21 alerts.
- **Per-table series carry `table` with `sink.metrics.per_table: true`** (M17b):
  `data_avalanche_rows_written_total` and the two MERGE counters have a `table` label, so a query
  that doesn't sum over `table` returns one series per table.
- **The MERGE counters count each commit that landed** (M17b): a commit that lost its race no
  longer counts its truncate.
- **Rolling back to 1.1.0** (M17a): remove `lag_target` and `globals.console.attention` from the
  config first; 1.1.0 refuses them.
- **A time's fraction carries only the digits it needs** (M17c): the state documents' and the
  API's times read `2026-12-05T10:00:00.12Z` where 1.1.0 wrote `.120Z`. Each version reads the
  other's, so an upgrade and a rollback read every document.
- **A duration of a month or more is shown in days** (M17c): messages, the reload diff and the
  resolved config show `90days` where 1.1.0 showed `2months 29days 2h 52m 48s`. The config's
  durations read as before: the grammar is `humantime`'s, now our own (spec patch S-M17c), but
  for a number split by a space (`1 0s`, which 1.1.0 read as `10s`), now refused.
- **Rolling back to 1.1.0 with a duration only 1.1.1 reads** (M17c): a fraction that is whole in
  nanoseconds but not in seconds above an hour (`1.0001h`), or a number of nanoseconds past 2^64,
  doesn't load on 1.1.0; write such durations as 1.1.0 reads them first (e.g. `1h 360ms`).
- **jemalloc** (M17d): the binary allocates with jemalloc, tuned to hand freed memory back within
  a second (a background thread does it on Linux). Under concurrent MERGEs the C library's
  allocator held about 3 GiB where jemalloc holds 450–600 MiB.
- **`globals.sink.delta.merge_concurrency`** (M17d, M17e): `auto` (the default: as many MERGEs as
  half the node's memory limit holds), a number, or `off` (no limit, as 1.1.0) limits a node's
  MERGEs at once; `data_avalanche_sink_merge_wait_seconds_total` counts their waits, the
  Pipeline dashboard shows them by table and the Cluster dashboard by node, and the alert
  `DataAvalancheMergeWait` fires when a pipeline's MERGEs wait over half the time. Rolling back
  to 1.1.0: remove `globals.sink` from the config first; 1.1.0 refuses it.
- **`merge_memory_limit` bounds what DataFusion tracks** (M17d): its joins and sorts, not the
  files a MERGE reads and writes; the docs said it bounded the MERGE.
- **An API time past 9999-12-30T22:00Z is refused** (M17c): `until` or `since` at the very end of
  year 9999 is now a 400, where 1.1.0 read it (and the history clamped `until` to now); and a time
  before year 0000 is a 400, as it was.
- **A JSON log line has its fields at the top level** (M17e): `timestamp`, `level`, `message`,
  the event's fields by name, then `target`, the spans and the trace ids; the level in lower case.
  A log query on `fields.message`, `fields.pipeline` or `"level":"INFO"` reads `message`,
  `pipeline` and `"level":"info"` instead. `compact` and `pretty` are unchanged.
- **delta-rs's upload-budget warning, once a node** (M17e): under a memory limit of about 1.6Gi,
  `target file size is large for the memory available` came on every commit (450 to 640 lines a
  pod in 15 minutes at 1Gi); a node now logs the first, in every format and at every level that
  shows warnings. delta-rs's other warnings are unchanged.
