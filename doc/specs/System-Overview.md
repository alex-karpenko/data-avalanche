---
updated: 2027-01-02
domain: Architecture
tags: [architecture, design, system, multi-sink, iceberg, delta-lake, v1-scope]
sources: []
---

# System Overview

## Overview
A high-load Change Data Capture system written in Rust that streams row-level changes from PostgreSQL and MySQL (incl. MariaDB) source databases into lakehouse tables — **Apache Iceberg or Delta Lake, selected per pipeline** — stored in cloud object storage. Built for correctness, throughput, and operational simplicity. **v1 ships the Delta Lake sink; the Iceberg sink ships in v2** (see [Scope (v1)](#scope-v1)).

## High-Level Flow

```
PostgreSQL (logical replication / pgoutput)  ─┐
                                               ├─► CDC Worker (Rust)
MySQL / MariaDB (binlog / GTID)               ─┘        │
                                                         ▼
                                               Arrow RecordBatch buffer
                                               + per-key collapse (TableChangeSet)
                                                         │
                                                         ▼
                                               Sink (per pipeline, `sink.type`)
                                               ├─ Delta Lake  (delta-rs + object_store)   — v1
                                               ├─ Object store (change files)             — 1.3.0
                                               ├─ Kafka (Debezium events, rdkafka)        — 1.4.0
                                               └─ Iceberg     (iceberg-rust + OpenDAL)    — v2
                                                         │
                                                         ▼
                                               Cloud Object Storage (S3/GCS/Azure)
```

## Scope (v1)

- **Sources:** PostgreSQL (logical replication, `pgoutput`), MySQL (8.4 and 9.7 LTS), and MariaDB (binlog, row-based, GTID-positioned — both GTID dialects).
- **Sink:** Delta Lake only (mirror mode: upserts + deletes via one MERGE per table per flush). `sink.type: iceberg` stays a valid config value, but such a pipeline is **refused at start** ("the Iceberg sink ships in v2") while other pipelines keep running — so v1 → v2 needs no config migration. The Iceberg design and probes carry over as the v2 backlog. From 1.3.0: change files in the bucket (`sink.type: object_store`, changelog mode only). From 1.4.0: Debezium change events in Kafka topics, or upsert topics in mirror mode (`sink.type: kafka`).
- **Replication-lag targets** (at default config; measured by `data_avalanche_replication_lag_seconds`): steady-state **p99 ≤ 60s**; after an owner failure, back under that target within **2 min**. Initial/re-snapshot backfill, a single transaction larger than the flush bounds, and heavy random-key MERGE churn on large tables are excluded.
- **Out of v1 scope** (deferred, with a reopen path): external secret-manager integration (a sidecar writing the credential file is the supported pattern), the `kubernetes` lock backend, per-source-endpoint takeover limits, spill-to-disk for oversized transactions, and atomic visibility **across** tables (each table commits atomically on its own).

Decisions: `research/V1_Scope_Decisions.md`.

## High-level system requirements

- System Configuration:
	- file in `YAML` format
	- path to the file is passed via command line parameter
	- configuration can be changed on the fly by triggering file reload via management REST API call
	- system makes diff between old and new config and reconciles state
	- many of config parameters can be substituted by environment variables, like credentials, host names, etc.
	- has mandatory `pipelines` dictionary with pipelines configuration (see below). may be empty.
	- has optional `defaults` top-level section which provides (overrides) pipelines defaults
	- has mandatory `globals` top-level section which provides parameters not related to pipelines: config state storage, etc.
	- config data model: `Configuration_Specification.md`
- Data replication entity is `pipeline`, it defines:
	- `source`: database attributes to source data from (type, hostname, credentials, publication and replication slot name, ssl mode, etc.), without tables definition (see below)
	- `sink`:  target table format and cloud storage attributes where to store data to: `type` (`iceberg` | `delta` | `object_store` | `kafka` — **mandatory, no default**, so a pipeline's target format never changes implicitly when the binary's compiled-in sink set changes), write mode, bucket name, prefix, flush criteria, and one format-specific block:
		- `iceberg`: write strategy (MOR/COW) and `catalog` — where table schemas/metadata are registered (Glue, Hive Metastore, REST)
		- `delta`: table-creation properties; Delta tables are path-based (no catalog registration in v1)
		- `kafka`: the brokers, the security, the messages' options; topics, no bucket (the state needs `state.bucket`)
	- `schema_evolution`:  how to handle source schema changes (sink-neutral policy; the sink applies it within its declared capabilities)
	- `snapshot_mode`:  defines startup snapshotting mode (when app restarts or pipeline restarts due to config change) like - always, never (default), initial, dump_always, dump_initial
	- `tables`:  include/exclude filters lists with glob pattern allowed, table level snapshot mode overrides
	- `flush_mode`:  when to flush source data to sink: immediately or when one or several criteria satisfied: time interval elapsed (default mode, value is 30s), max number of sourced rows collected (default is 100,000 rows), max collected data size (default is 512Mb)
	- `state`: optional cloud storage attributes (bucket name, prefix, etc.) where to store pipeline state to (snapshot jobs state, confirmed source offsets, etc.). default is to store to sink with prefix like `.pipeline-state`. sometimes it's useful to store state to other place.
	- postgres tables should have REPLICATION IDENTITY set to any value except NONE, we explicitly forbid replication of the tables without primary key - halt the table replication. in case when table without replica identity is discovered via glob pattern - don't add it to tables list and emit warning.
	- a source column named like one of the lineage columns the pipeline adds (`_op`, `_ts`, `_lsn`, `_seq`, `_source_db`, `_pipeline`; case-insensitive) halts that table with a clear error — source columns are never renamed.
	- a tracked table dropped at the source halts that table; the sink table is kept. On PostgreSQL (no DDL in the replication stream) the drop is detected by the periodic idle rescan (`rescan_interval`) or at the next pipeline start.
- Data snapshotting:
	- on startup depending on `snapshot_mode`:
		- always - do snapshot each time pipeline starts (on app startup or on pipeline restart due to pipeline config change) and continue data streaming from the point of snapshot finished
		- never - just start/continue data streaming without snapshot, this is default
		- initial - if table doesn't exist at the sink storage (there is no confirmed replication point), then do snapshot once and start replication
		- dump_always - do snapshot each time pipeline starts, but don't stream further data
		- dump_initial - if table doesn't exist at the sink storage and in the catalog, then do snapshot once but don't stream further data. if data is present at the storage but no table in the catalog - don't snapshot, emit warning. if catalog entry is present but data storage is empty for the table - do snapshot like data is absent. for sinks without a catalog (Delta Lake in v1) the catalog condition is the table's own metadata (`_delta_log`) existence.
	- on request via management REST API:
		- request payload should contain pipeline name and non-empty tables list without globs. 
		- the snapshot runs as incremental chunks alongside the live stream — replication of the specified tables is **not** paused; position watermarks reconcile snapshot rows with concurrent changes (`research/Snapshot_Resumability_and_Consistency.md` §4)
		- may contain table(s) which isn't present in the pipeline config - do snapshot but don't stream data
- Sinks:
	- each pipeline writes to exactly one sink (v1); the sink type is selected explicitly per pipeline
	- capture, decode, accumulation and per-key collapse are sink-independent; only the commit to the target table format is sink-specific
	- every sink declares its capabilities (write modes, schema-evolution operations, partition transforms, logical types); a pipeline whose configuration needs a capability its sink lacks is **refused at pipeline start** with the named capability (e.g. Iceberg mirror mode until iceberg-rust gains a delete-capable commit)
	- a table location holding another format's metadata, or pipeline state recorded under a different sink type, is a hard error (no silent format mixing); changing `sink.type` re-seeds the pipeline's tables
	- **v1:** `delta`, (from 1.3.0) `object_store` and (from 1.4.0) `kafka` are implemented; `sink.type: iceberg` is refused at pipeline start, naming v2 (see [Scope (v1)](#scope-v1))
	- table maintenance is **external** in v1: compaction / OPTIMIZE, snapshot or version expiry, and data-file removal (VACUUM, orphan cleanup) are run by the operator's engine (Spark, Trino, Databricks, delta-rs tooling). The app does only the format-internal housekeeping the format itself requires (Delta checkpoints and transaction-log cleanup) and exposes the when-needed signals as metrics (see [Observability](#observability-catalogue)). A built-in scheduler is reserved (`sink.delta.maintenance` / `sink.iceberg.maintenance`, disabled in v1).
- Clustering:
	- app (Kubernetes pod(s), standalone container(s), standalone Linux service(s)) may be running in one or more instances
	- single instance (worker) process its unique non-overlapped set of pipelines
	- workers are sharded by pipelines using consistent hashing on the immutable pipeline `id`
	- Gossip/SWIM detects node failures and updates membership and consistent hash ring with virtual nodes
	- number of virtual nodes is a global config parameter
	- the ring only schedules; **exclusive ownership** of a pipeline is enforced by a per-pipeline lease object in cloud storage (compare-and-swap acquire / renew / takeover, epoch-fenced commits)
	- a single instance is a one-member cluster — same code path, lease active
	- a config reload request is processed by the worker that got it: it validates the file and publishes a new config generation to cloud storage; peers are notified via gossip and adopt it (no proxying)
	- the current configuration lives in cloud storage (a generation pointer under `globals.state`); gossip only carries the notification
	- **a restart does not apply config-file changes**: a starting node adopts the latest config generation from cloud storage; the local file matters only at first bootstrap or on an explicit reload
	- node identity is `globals.cluster.memberlist.node_name`: on Kubernetes set it to the pod name via the Downward API and run the workers as a **StatefulSet** (not a Deployment — changing pod names would reshuffle the ring on every restart); standalone uses a persisted-once UUID
- Management REST API:
	- listening address:port is a command line parameter
	- authentication/authorization:
		- anonymous
		- basic; failed basic credentials are counted per client address (an IPv6 address by its /64), on the API and on the console's sign-in form alike: after 5 in a row, that address waits 1 minute (`429` with `Retry-After`, even for the right password), and a success starts the count again; a node counts at most 10 000 addresses
		- JWT (with RBAC)
		- OAuth2/OpenID (with RBAC)
	- roles are nested `viewer` ⊆ `operator` ⊆ `admin`; endpoints and minimum roles are in the [endpoint table](#management-api-endpoints)
	- TLS is optional (upstream termination is common); authentication without TLS is a config warning
	- every mutating call is recorded in the cluster's event log with the caller's name and role (from the server's own verification) and an optional `note` the request carries; the `note` is a string field of the call's JSON body, at most 500 characters (`422` otherwise); a call refused for its role (`403`) is recorded too
- Web console:
	- an embedded web console for operators and viewers, served on the management API's listener under the path prefix `/ui/`, with the same authentication and roles; while it is on, a request to `/` is redirected to `/ui/` (`308`)
	- off by default; `globals.console.enabled` in the config switches it on, and a reload can turn it on or off
	- people sign in as `globals.api.auth` says: a form (`basic`) or the identity provider's sign-in (`oauth2`, authorization code with PKCE), each starting a session in an encrypted cookie every node reads, which lasts `globals.console.session_ttl` from sign-in; `jwt` takes a bearer token on every request, from a proxy in front; `none` lets everyone in as `admin`, with a banner
	- the management API takes the console's session as it takes credentials; a request the session authenticates that changes something carries the session's anti-forgery token (`X-CSRF-Token`)
- Observability
	- write logs on different levels to stderr
	- log level and format (text, json, pretty) configured via command line parameters
	- detailed metrics in Prometheus format (catalogue below)
	- optional OpenTelemetry tracing (OTLP), off unless `globals.tracing.otlp_endpoint` is set
- State and reconciliation:
	- no data or state on local filesystem, everything we need to be stored should be preserved to cloud storage
	- app automatically creates pipeline's database resources it needs, like publications, replication slots, etc. and automatically destroys created resources when pipeline is gone
	- to satisfy previous requirement app preserves current config/reconciliation state to cloud storage (defined in globals config section)
	- app doesn't delete any other created data artifacts like sink tables (Iceberg or Delta), tables metadata, catalog entries, etc. format-internal metadata housekeeping that the table format itself requires (Delta checkpoints and expired transaction-log cleanup) is not artifact deletion; data-file removal (Iceberg orphan cleanup, Delta VACUUM) stays external.

## Management API endpoints

Functional endpoints are versioned under `/v1`; probes and metrics are unversioned and unauthenticated. Authorization is `principal role ≥ min role`. Source: `research/API_RBAC_and_Versioning.md` §2; lifecycle semantics: `research/Pipeline_Lifecycle_State_Machine.md`.

| Endpoint | Method · Path | Min role | Semantics |
|---|---|---|---|
| Liveness / readiness | `GET /health/live`, `GET /health/ready` | none | |
| Metrics | `GET /metrics` | none | Prometheus exposition |
| Config validate | `POST /v1/config/validate` | operator | dry-run of the full load pipeline (parse → validate → resolve) of the body, or of the node's file when the body is empty: the report, what a reload would change and, for the node's file, its `hash` (its fingerprint under the cluster's key; none for a body); the resolved config is not returned; nothing is published. A node takes posted bodies at 1 per second after a burst of 5: past it, `429` with `Retry-After` |
| Config reload | `POST /v1/config/reload` | operator | publishes a new config generation cluster-wide; a process-restart field is refused unless `?restart=accept`, and then applied at each node's next start (`restart_pending`); with `?hash=` (a check's) only that text is published: a file that changed since is refused (`412`, with its hash now); with `?against=` (the generation a check was against) a reload after a newer generation was published is refused (`412`, with the generation now) |
| Config status | `GET /v1/config/status` | viewer | |
| Cluster status | `GET /v1/cluster/status` | viewer | each member's state, API URL, config file hash and start (`started_at`); each pipeline's lease holder, its ring owner and when the lease expires; the cluster's settings (`tokens`, `lock_backend`, the lease duration, `rebalance_stabilization`, `max_concurrent_handoffs`, `drain_timeout`, the console's history and events retention, and its attention thresholds, `globals.console.attention`) |
| Pending removals | `GET /v1/cluster/removals` | viewer | the removal tombstones not done yet (Configuration §12.3), oldest first: each pipeline's id, the generation that removed it and when; `503` when they can't be read |
| Node detail | `GET /v1/nodes/{node}` | viewer | the node's build, start, phase, config generation and whether its file is that generation's, its restart-pending fields, process and gossip figures, and the pipelines it holds; another node's is fetched from it with the caller's credentials (`404` no such member, `503` no API address, `502`/`504` no answer) |
| Node leave / shutdown | `POST /v1/nodes/{node}/leave`, `POST /v1/nodes/{node}/shutdown` | admin | the node's own `POST /v1/cluster/leave` or `POST /v1/admin/shutdown`, asked of any node and passed on with the caller's credentials; the node that acts records it. A request passed on names its node: any other node refuses it (`421`) |
| Node config | `POST /v1/nodes/{node}/config/validate`, `POST /v1/nodes/{node}/config/reload`, `GET /v1/nodes/{node}/config/status` | operator (status: viewer) | the node's own config routes, asked of any node: the check and the reload read that node's file |
| Config generations | `GET /v1/config/generations`, `GET /v1/config/generations/{generation}` | viewer | newest first, each with who published it, its note and what it changed; `limit` 1–100 (20), `before`. One generation's text has its secrets masked: a `${VAR}` as written, a literal as the start of its fingerprint |
| Config diff | `GET /v1/config/diff?from=&to=` | viewer | what differs between two generations as written, each change with what a reload of it does; secrets masked |
| Config nodes | `GET /v1/config/nodes` | viewer | each member's generation, whether its own file is the cluster's generation, and its restart-pending fields |
| Pipelines status | `GET /v1/pipelines`, `GET /v1/pipelines/{id}` | viewer | `desired_state`, `actual_state`, its `lag_target`, positions, per-table status, its source and sink with what their config says of them (`detail`, by type, built by any node from the resolved config: brokers, topics, the registry, locations and encodings, the state's location; never a user, password, key or free-form client property) (halted tables with their reason and since when; a halt recorded before 1.1.0 has no time); the lease holder flagged `stale` when it isn't a member the node's gossip sees (gone, or an earlier process of a restarted node), `suspect` while gossip suspects it |
| Pipeline live figures | `GET /v1/pipelines/{id}/live` | viewer | what the pipeline's worker shows now, answered from the memory of the node that holds its lease: phase, positions, lag and what lake readers see (`fresh_as_of`); the source's detail, read every heartbeat (PostgreSQL: the slot, the WAL it holds against `max_slot_wal_keep_size`, its WAL status, its restart and confirmed positions, the publication; MySQL/MariaDB: the server's position and binlog expiry, its flavour, server id, `gtid_mode` (MySQL) and `binlog_row_image`; Kafka: the cluster, the consumer group and each partition's position, watermarks, last stable offset and lag); the sink's own figures, from its memory, no I/O (Kafka: the transactions committed and aborted since the worker started, the last failure or fence, the registry's last answer; the object store: its last file; Delta: none); each table's state (`streaming`, `snapshot`, `halted`, or `copied`: a `dump_*` table whose copy ended, or a `dump_initial` one the sink had at the start, which isn't streamed; a snapshot job's table outside the config is listed while it copies), changes since the worker started and in the last minute, last commit and Delta version, the last MERGE's files rewritten against the table's files, freshness, and `stale` (older than the lag target while the pipeline should be replicating: running, reconnecting, retrying or in error; never while paused, stopped or starting, nor for a halted or `copied` table or one being copied; through a source outage `fresh_as_of` keeps the last time readers were caught up). Another node asks the holder with the caller's credentials: `409` no node holds the lease, `503` a holder it can't ask, `502`/`504` no answer, `421` a forwarded request to a node that no longer runs the worker |
| Table detail | `GET /v1/pipelines/{id}/tables/{table}` | viewer | a table, named as its config key: the worker's figures of it, its halt and since when, the sink table's location, version, files, bytes and rows, and its facts in the sink's own terms (a topic's partitions with their low and high offsets, its offset span, `cleanup.policy`, the registry's subject and latest version; an object store's newest file and today's files and bytes) (read on request by the node asked, kept 30 s), its columns at the source against the sink's (kept, soft-dropped, not yet added, lineage), and the snapshot jobs that copied it. `404` when the pipeline has no trace of the table |
| All tables | `GET /v1/tables` | viewer | every pipeline's tables, worst first, as each holder's worker shows them, listed as `halted`, `stale`, `snapshot`, `costly` (the last MERGE rewrote over half the table's files), `streaming` or `copied`, with counts; filters `state` (several, comma-separated), `pipeline`, `q`; a pipeline whose holder can't be asked lists its halted tables from storage and is named under `unreachable` |
| Request snapshot | `POST /v1/pipelines/{id}/snapshots` | operator | tables list (the per-table config keys), no globs; refused (`409`) unless the desired state is `RUNNING` and a node holds the lease, as a restart (`ERROR` included), or while an unfinished job holds one of the tables; `202` with the job's id. The job runs in a restarted worker. It upserts: a row deleted at the source before the job stays, unless the job is asked with `truncate: true`, which empties each sink table first; on a Kafka mirror pipeline, whose upsert topics can't be emptied, `truncate: true` is refused (`422`). A pipeline keeps its 100 newest ended jobs |
| Snapshot job status | `GET /v1/snapshots/{job_id}` | viewer | the job's status (`queued`, `running`, `cancelling`, `completed`, `failed`, `cancelled`), who asked, their role and note, the job it retries, who cancelled it and why; each table's status, rows copied, the source's row estimate, when its copy began and ended, the halt the job cleared for it, what a cancel would do to it (`if_cancelled`: `own_copy`, the pipeline's own copy goes on; `halts`; or null), and what lake readers see of it (`complete`, `partial`, `empty`, `as_before`); the job's rate and ETA once it has run a minute |
| List snapshot jobs | `GET /v1/pipelines/{id}/snapshots` | viewer | persisted in the pipeline state location; survive restart and failover |
| All snapshot jobs | `GET /v1/snapshots` | viewer | every pipeline's jobs, newest request first; filters `status` (several, comma-separated), `pipeline`, `by`; a pipeline whose jobs can't be read is named under `unreadable` |
| Cancel snapshot job | `POST /v1/snapshots/{job_id}/cancel` | operator | records who cancelled the job and why, then restarts the pipeline's worker where one runs (the desired state isn't `STOPPED` and a node holds the lease): that start ends the job's unended tables `cancelled`, and each goes back to where it was before the job, or halts (`COPY_CANCELLED`) where it can't (Data-Flow, Cancel and retry); without a worker, the next start does. `202` `cancelling`; `200` when cancelled already; `409` once the job ended |
| Retry snapshot job | `POST /v1/snapshots/{job_id}/retry` | operator | a new job of an ended job's tables (`tables`: `not_copied`, the default, or `all`), truncating as the old one did unless `truncate` says; it records the job it retries, and is otherwise asked as `Request snapshot` is. `409` while the job hasn't ended, or when no table is left to copy |
| Events | `GET /v1/events` | viewer | the cluster's timeline (actions with their caller, role, note and outcome; refused attempts; the cluster's own events), newest first; filters `since`, `until`, `kind` (a kind or a family), `object`, `actor`, `node`, `q`; `limit` 1–1000 (100); a page that stopped early names its `next`, passed back as `after`. Kept for `globals.console.events.retention` |
| Chart history | `GET /v1/history` | viewer | the series the nodes sampled for the console's charts, read by any node from `globals.state`: a pipeline's (`lag_seconds`, `changes_per_minute`, `wal_held_bytes`, `binlog_lag_seconds`, `snapshot_rows_per_second`), a table's (`changes_per_minute`, `files_rewritten`, `commit_seconds`) or a node's (`memory_bytes`, `cpu_cores`, `lease_renew_seconds`); filters `pipeline` (several, or every pipeline), `table` (a table of the one pipeline asked, or `*`: every table of the pipelines asked, or of every pipeline without `pipeline`), `node`, `series`, `since` and `until` (an hour by default, 31 days at most), `step` (at most 1440 points; a coarser step keeps a gauge's peak and a rate's mean). Kept for `globals.console.history.retention`; with `globals.console.prometheus`, a pipeline's older range comes from it, and each series says where (`older`: `prometheus`, `failing`, `not_in_prometheus`) |
| Live stream | `GET /v1/stream` | viewer | the cluster's changes as server-sent events, from any node, which follows every other member's stream with the caller's own credentials and merges them: `hello` first (no replay: read the current state, then apply what follows), then each pipeline's state as it changes (`pipeline`), its live figures every 5 s (`figures`), each node's own figures every 5 s (`node`), each chart sample (`samples`), each event written (`event`), the members (`members`) and each member followed or unreachable (`peer`); `reset` when a stream fell more than 1024 messages behind. Filters `pipeline` (several) and `kind`. At most 64 streams a node (`503` with `Retry-After`); a comment every 15 s |
| Pipeline pause | `POST /v1/pipelines/{id}/pause` | operator | `RUNNING → PAUSED`: flush to a transaction boundary and commit; source connection kept warm; lease kept |
| Pipeline stop | `POST /v1/pipelines/{id}/stop` | operator | `RUNNING/PAUSED → STOPPED`: flush, close the source connection (PG slot kept); lease kept |
| Pipeline resume | `POST /v1/pipelines/{id}/resume` | operator | `PAUSED/STOPPED → RUNNING` |
| Pipeline restart | `POST /v1/pipelines/{id}/restart` | operator | desired state `RUNNING` only (a pipeline in `ERROR` included: a restart runs it again): drain, discard unflushed data, replay from the last confirmed position; otherwise `409` |
| Pipeline flush | `POST /v1/pipelines/{id}/flush` | operator | immediate flush; resets the flush timer and counters; no state change |
| Leave cluster | `POST /v1/cluster/leave` | admin | planned drain and hand-off of owned pipelines; the process stays up, not ready, and still answers the API; a process restart joins again |
| Shutdown | `POST /v1/admin/shutdown` | admin | as SIGTERM: the leave, then the process exits |
| API description | `GET /v1/openapi.json` | viewer | the OpenAPI 3.1 document of the `/v1` endpoints, each with its min role |

Pause/stop/resume set the pipeline's persisted **desired state**; it survives restarts, failover and config reloads (a reload never resumes a paused or stopped pipeline). Illegal transitions return `409 Conflict` with the current state; asking for the state the pipeline is in already changes nothing and is not an error. Any node answers any endpoint: a lifecycle action is recorded in the pipeline's state location and the pipeline's owner carries it out at its next poll (restart and flush answer `202`), and a status is read from the same documents. A pipeline's live figures, and its tables', are the exception: they are in the memory of the node that runs its worker, and the node asked passes the request on to it.

## Observability catalogue

Names are the exposed sample names (OpenMetrics): a counter's name ends in `_total`.

**Cardinality:** every metric carries `{pipeline, source_host, source_db}`; a `table` label is added only when `sink.metrics.per_table = true`, and then only to a few per-table series: snapshot progress and state, the rows written and the MERGE cost (files rewritten, rows copied). Series count scales with pipelines, not tables, by default. Source: `research/Observability_Metrics_and_Tracing.md`.

| Family | Metrics (mandatory) |
|---|---|
| Replication | `data_avalanche_replication_lag_seconds` (headline — see the lag targets in Scope), `data_avalanche_rows_read_total{op}`, `data_avalanche_rows_written_total`, `data_avalanche_flush_duration_seconds`, `data_avalanche_flush_rows`, `data_avalanche_transaction_buffer_bytes` |
| Source health | `data_avalanche_wal_lag_bytes` (PG) / `data_avalanche_binlog_lag_seconds` (MySQL/MariaDB), `data_avalanche_binlog_expire_seconds` (MySQL/MariaDB: the server's `binlog_expire_logs_seconds`, read every heartbeat; absent when the server never expires its binlogs, and until first read), `data_avalanche_source_reconnects_total` |
| Snapshot | `data_avalanche_snapshot_rows_done`, `data_avalanche_snapshot_state`, `data_avalanche_snapshot_chunk_duration_seconds`, `data_avalanche_snapshot_jobs_total{outcome}` (the pipeline's snapshot jobs that ended: `completed`, `failed`, `cancelled`), `data_avalanche_reconcile_log_entries`, `data_avalanche_reconcile_log_keys` (the snapshot reconciler's log, DA-SNAP-11) |
| Sink | `data_avalanche_sink_commit_duration_seconds{sink_type}`, `data_avalanche_sink_commit_failures_total`; Delta MERGE cost and maintenance signals: `data_avalanche_sink_merge_files_rewritten_total`, `data_avalanche_sink_merge_rows_copied_total`, `data_avalanche_sink_merge_wait_seconds_total` (the time MERGEs waited for the node's `globals.sink.delta.merge_concurrency`), `data_avalanche_sink_rows_missing_values_total` (rows inserted with NULL for a large value the source left out and the table doesn't hold; at least), `data_avalanche_sink_soft_dropped_columns` |
| Clustering | `data_avalanche_lease_state`, `data_avalanche_lease_renew_failures_total`, `data_avalanche_lease_renew_latency_seconds`, `data_avalanche_cluster_members`, `data_avalanche_configured_pipelines` (the pipelines of the config the node runs, whoever owns them: minus the sum of `data_avalanche_owned_pipelines`, the pipelines no node runs; no labels), `data_avalanche_owned_pipelines`, `data_avalanche_controller_restarts_total` (pipeline controllers started again after they ended on their own; no labels), `data_avalanche_config_generation` (the config generation the node runs; no labels), `data_avalanche_ring_generation` |
| Status | `data_avalanche_pipeline_status` (running / paused / stopped / error), `data_avalanche_halted_tables` |
| Events | `data_avalanche_events_written_total`, `data_avalanche_events_dropped_total` (the node's writes to the cluster's timeline; no labels) |
| Process | `process_resident_memory_bytes`, `process_cpu_seconds_total` (Linux), `data_avalanche_process_memory_limit_bytes`, `data_avalanche_process_cpu_limit_cores` (the cgroup's limits, absent without one; no labels) |
| Gossip | `data_avalanche_gossip_probe_rtt_seconds`, `data_avalanche_gossip_suspicions_total{direction}` (`raised`, `received`; no other labels) |
| Thresholds | `data_avalanche_lag_target_seconds` (the pipeline's `lag_target`), `data_avalanche_wal_lag_threshold_bytes` (PostgreSQL: `globals.console.attention.wal_share` of the server's `max_slot_wal_keep_size`, or `wal_without_limit` when it sets none; absent until the slot is first read): exported by the node that runs the pipeline, beside the lag and the WAL they bound, so an alert compares each with its configured threshold |

**Definitions:** `replication_lag_seconds` is the age of the oldest change read but not yet durable in the sink: now minus the source commit time of the oldest transaction read since the last checkpoint, `0` when nothing is pending; snapshot rows don't count. `binlog_lag_seconds` is the age of the last transaction the stream read, `0` at the server's head; once a server heartbeat has shown the stream caught up, it counts from that heartbeat as soon as the server writes past the head the stream was at; a MySQL pipeline has no `wal_lag_bytes`, a PostgreSQL one no `binlog_lag_seconds`. `rows_read_total{op}` counts row changes read (`insert`, `update`, `delete`) and snapshot rows (`snapshot`). `snapshot_state{state}` is `running` or `waiting` (held by the source, or behind the previous term's writers). `sink_commit_failures_total` counts every failed attempt, retried ones included. `binlog_expire_seconds` beside `binlog_lag_seconds` bounds it: a stream further behind than the server keeps its binlogs loses its position. `snapshot_jobs_total` is counted by the node that runs the pipeline when it sees a job end; it starts again from zero on the pipeline's next owner. With `sink.metrics.per_table`, `rows_written_total`, `sink_merge_files_rewritten_total`, `sink_merge_rows_copied_total` and `sink_merge_wait_seconds_total` are counted per table (their sum over `table` is the pipeline's).

**Tracing:** a span per flush/commit cycle, per snapshot chunk and per DDL apply (no per-event spans), sampled by `globals.tracing.sample_ratio`, exported over OTLP/HTTP (protobuf); a JSON log line logged in a sampled span carries its `trace_id` and `span_id`.

## Key Design Decisions

| Decision         | Choice         | Rationale                                     |
| ---------------- | -------------- | --------------------------------------------- |
| Language         | Rust           | Memory safety + performance without GC pauses |
| In-memory format | Apache Arrow   | Zero-copy, columnar, interoperable            |
| Table format     | Pluggable per pipeline: Delta Lake (v1), Apache Iceberg (v2) | ACID, time travel, cloud-native; no single-crate hostage (see `research/Multi_Sink_Architecture_and_Delta_Lake.md`) |
| Sink abstraction | `Sink` trait over a sink-neutral `TableChangeSet` + declared capabilities | Format-independent core; missing capability fails fast at pipeline start |
| Cluster state    | SWIM gossip (`foca`, membership) + storage CAS lease (ownership) | Proven, well-understood failure model; the lease is the single-runner guarantee the ring cannot give |
| Delivery         | At-least-once delivery, exactly-once effect | Idempotent primary-key upserts absorb replays; the position guard and epoch fence are defense-in-depth |
| Async runtime    | tokio          | Ecosystem standard for Rust async             |

## Resolved questions

The open questions from the first draft of this document are all closed. Each row gives the answer and where it is specified.

| # | Question | Answer | Where |
|---|---|---|---|
| OQ-C1 | Config propagation across nodes | Receiving node publishes a new config generation to cloud storage; gossip notifies peers; no proxying | `research/Clustering_Architecture_Research.md` §9 |
| OQ-C2 | Config data model | Fully specified | `Configuration_Specification.md` |
| OQ-C3 | Secret management / rotation | Env-var and file-content secrets; a changed credential file applies on reload without restart; secret managers out of v1 (sidecar-written file) | Config §4.6, §11.1; `research/V1_Scope_Decisions.md` §2 |
| OQ-P1 | Multiple flush criteria | OR — the first satisfied criterion flushes, evaluated at transaction boundaries | Config §9.4.1; `Data-Flow.md` §Phase 3 |
| OQ-P2 | In-flight data on restart | Discard unflushed batches and replay from the last confirmed position (idempotent commits absorb duplicates); pause/stop flush first | Config §12.4; `research/Pipeline_Lifecycle_State_Machine.md` |
| OQ-P3 | Pipeline hash key | The immutable pipeline `id` (a rename of the map key does not move the pipeline) | Clustering §4.1 |
| OQ-S1 | Snapshot resumability | Resumable: typed keyset cursor checkpointed per chunk; resume is idempotent | `research/Snapshot_Resumability_and_Consistency.md` §2 |
| OQ-S2 | Consistent read point | Convergent, not a frozen instant: stream-first chunk loop with position watermarks; no global lock or exported snapshot | Snapshot §3 |
| OQ-S3 | "Next to last snapshotted position" | Dissolved: on-demand snapshots don't pause the stream; watermarks reconcile | Snapshot §4 |
| OQ-S4 | Snapshot parallelism | Across tables (`parallelism`); serial keyset within a table | Snapshot §5 |
| OQ-CL1 | Split-brain prevention | Per-pipeline storage CAS lease + epoch-fenced commits; proven on S3, GCS and Azure | Clustering §5; `prototypes/lease-conformance/` |
| OQ-CL2 | Offset hand-over staleness | New owner resumes from the last persisted position, checkpointed after every committed flush; replay ≤ about one flush interval | `Data-Flow.md` Phase 5; Clustering §18.3 |
| OQ-CL3 | Rebalancing hand-off | Planned: drain (flush → commit → checkpoint → release lease); unplanned: lease expiry + replay | Clustering §8.3 |
| OQ-CL4 | Single-node mode | One-member cluster, same code path, lease active | Clustering §10 |
| OQ-ST1 | Checkpoint frequency | After every committed flush | `Data-Flow.md` Phase 5 |
| OQ-ST2 | Object-storage consistency | Conditional writes throughout: versioned state files and the lease use compare-and-swap; Delta commits are create-only PUTs (no DynamoDB) — proven on all three clouds | Clustering §5; `research/Multi_Sink_Architecture_and_Delta_Lake.md` §10.1 (P8) |
| OQ-ST3 | State file layout | Small files per concern under the per-pipeline root (pipeline state, replication position, per-table snapshot state); cross-pipeline data under `globals.state` | `Data-Flow.md` §State Layout |
| OQ-DT1 | Type mapping | Full DB → Arrow → sink mapping, per sink | `research/Type_Mapping.md` |
| OQ-DT2 | DDL during replication | At the change's stream position: classify → flush → evolve → resume; a non-replayable gap → re-snapshot | `Schema_Change_Detection_and_Evolution.md` §8 |
| OQ-DT3 | Supported evolution operations | Safe / Unsafe / Ignorable classification with a per-sink action; Unsafe halts the table | Schema_Change §7.2 |
| OQ-IC1 | Iceberg COW vs MOR | MOR with equality deletes (COW for new tables only) — v2, with the Iceberg sink; the v1 Delta sink uses MERGE | `research/Ghost_Row_Dedup_and_Primary_Keys.md` §5 |
| OQ-IC2 | Iceberg catalog | Glue, Hive Metastore and REST, chosen per pipeline (v2); HMS and REST-SigV4 are gated on the pinned crate (V-115/V-116) | `research/Catalog_Auth_Research.md`; Config §13 |
| OQ-IC3 | Delivery guarantee | At-least-once delivery, exactly-once effect (idempotent upserts + position guard + epoch fence) | `research/Delivery_Guarantee_and_Position_Guard.md` |
| OQ-API1 | API TLS / mTLS | API TLS optional (auth without TLS warns, V-052); gossip packets carry a MAC keyed from the cluster anchor, not TLS | Config §6.3.2, §6.5.1 |
| OQ-API2 | RBAC roles | `viewer` ⊆ `operator` ⊆ `admin`; see the endpoint table | `research/API_RBAC_and_Versioning.md` |
| OQ-API3 | Config reload proxy | No proxy — any node accepts a reload; generation pointer + gossip | Clustering §9.2 |
| OQ-OB1 | Distributed tracing | Optional OTLP, off by default | `research/Observability_Metrics_and_Tracing.md` §3 |
| OQ-OB2 | Replication-lag SLA | p99 ≤ 60s steady state; ≤ 2 min recovery after failover | `research/V1_Scope_Decisions.md` D-V1.3 |
| OQ-OB3 | Metric catalogue | See the catalogue above | Observability §2 |
| OQ-M1 | Typo in the clustering requirement | Fixed | — |
| OQ-M2 | Artifact deletion / maintenance | The app never deletes sink tables or catalog entries (there is no `snapshot_mode: only`; the `dump_*` modes cover it); maintenance is external in v1 | `research/Iceberg_Maintenance.md`; Sinks above |

## Sources
