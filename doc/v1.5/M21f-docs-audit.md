---
updated: 2026-12-27
domain: Architecture
tags: [v1.5, implementation-plan, m21f, documentation, docs-site, xtask, halt-codes, metrics, type-mapping, supported-versions, limitations]
resolves: [DA-OPS-16]
---

# M21f — The User-Facing Documentation Audited and Fixed — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the sixth and last milestone of 1.5.0 (`doc/v1.5/README.md` item 6, DA-OPS-16). The docs
grew one page or section per milestone; nothing has checked them whole against the product. M21f
audits them (the coverage matrix below: each fact, where it is documented, the verdict) and fixes
what the audit found:
- **Five references generated from the code** by `cargo xtask docs`, so they can't drift: halt
  codes, metrics, type mapping, supported versions, limits.
- **One page written by hand:** Limitations, in one place.
- **Corrections:** README, the overview, the CLI's `--help`, the pipeline-figures runbook, the
  delivery, snapshots and observability pages, the source-privileges runbook, the Kafka sink's
  permissions, and the console's pipeline error.

Each fix is checked against the code or a run, never against another doc.

**Architecture:**
- **Generated pages** (`xtask/src/`, one module each, listed in `xtask::generated()`; the existing
  workspace test `the_generated_pages_are_current` fails while a committed page is stale):
  - `halts.rs` → `reference/halt-codes.md`, from `data_avalanche_core::HALT_CODES` (new).
  - `metrics.rs` → `reference/metrics.md`, from `data_avalanche_telemetry::catalogue()` (new):
    the families read back from the text of a registry whose every series is set once.
  - `types.rs` → `reference/type-mapping.md`. The source side comes from the planners
    (`source_pg::types::plan_column`, `source_mysql::types::plan_column`,
    `codec::decode::row_columns`) run over a list of source types kept in xtask. The sink side
    comes from the sinks' own mappers: `sink_delta::delta_type`, the Debezium Avro schema
    (`codec::debezium_avro_schemas`), and the Parquet file `codec::encode` writes.
  - `versions.rs` → `reference/supported-versions.md`, from `test-infra/compose.yaml` (images and
    profiles), the two workflows (what runs on every change, what weekly), and the start's
    floors (`source_pg::MIN_SERVER_VERSION`, `source_mysql::server::Flavour::minimum`).
  - `limits.rs` → `reference/limits.md`: each limit's value read from its constant, its meaning
    written beside it in xtask.
- **The code the generators read:**
  - `core/src/halts.rs` (new): the five pipeline-scope codes as constants, which the sources'
    messages now use, and `HALT_CODES`.
  - `telemetry/src/catalogue.rs` (new).
  - A few `pub(crate)` constants made `pub`, and `sink_delta::delta_type` re-exported.
- **No new route, config key, V-rule, `HaltReason` variant or event.** The metric names don't
  change. Two HELP texts lose an internal gap id. The CLI's `about` text changes.

**Tech Stack:** Rust 1.100.1. xtask gains workspace dependencies already in the lockfile:
`data-avalanche-core`, `-source-pg`, `-source-mysql`, `-sink-delta`, `-codec`, `-telemetry`,
`parquet`, `bytes`. Astro Starlight in `docs/`; Svelte 5 and vitest in `ui/`. No container is
needed: every generator and test is hermetic.

**Spec:**
- `doc/v1.5/README.md` item 6 (the audit's scope, its three questions, its output).
- The facts are checked against the code. The specs they come from, for the reviewers:
  - `doc/specs/System-Overview.md`: the observability catalogue, the management API table.
  - `doc/specs/Configuration.md`: §13, the V-rules.
  - `doc/research/Type_Mapping.md`: Hop 1 to Hop 3c (the design; the page shows the code).
  - `doc/research/Source_Version_Support.md`: P-8, the supported lines.
- The gap tracker: DA-OPS-16 (§108.1).
- Evidence: the verification below (V1–V7).
- No spec patch: M21f changes no behaviour a spec describes.

## The audit

How it was done (2026-12-27, on `2a2edd6`):
- Each fact class was listed from the code: the `HaltReason` codes and the codes
  `SourceError::halt_code` parses; the families `Metrics::new` registers; the event kinds; the
  routes; the config keys and V-rules (generated already); the planners' type tables; the
  capabilities each sink and source declares; the preflights' refusals; the compose images and
  the workflow matrices; the constants that bound sizes and times.
- Each fact was then looked for across `README.md`, `docs/src/content/docs/**`, the chart's
  `README.md` and `values.yaml`, and the console's texts (`ui/src`).
- Focused reads checked correctness: the numbers, the defaults, the claims about behaviour.

Verdicts: ✅ right and found where a user looks; ⚠ right but incomplete, or hard to find; ❌ wrong,
stale or missing.

### Coverage matrix

| # | Fact (from the code) | Where it is documented | Verdict | Fix |
|---|---|---|---|---|
| A1 | Config keys, types, defaults, reload classes (`config_keys`, `FIELD_DOCS`) | `reference/configuration` (generated) | ⚠ A required key shows `—` in Default, which reads as "no default". Affected: `globals.state.bucket` (V-006), `tables.include` (V-007), `postgres.publication`/`slot` (V-011), `sink.type` (V-091), `state.bucket` with Kafka (V-145), `schema_registry` with Avro/Protobuf (V-156) | T5 |
| A2 | V-rules (`RULES`) | `reference/validation-rules` (generated) | ✅ | — |
| A3 | API routes, their roles and answers (`openapi.json`); `/health/*`, `/metrics`; the console's `/ui/*` | `reference/api` (generated), `deployment/console` | ✅ | — |
| A4 | 16 table halt codes (`HaltReason::code`) | `runbooks/halted-table` §2; the console's fixes (`ui/src/model/sinks.ts`, per sink) | ✅ correct; ⚠ no reference of its own (README item 6) | T1 |
| A5 | 5 pipeline-scope codes (`SourceError::halt_code`): WAL/BINLOG/KAFKA_SOURCE_CHANGED, KAFKA_OFFSET_OUT_OF_RANGE, BINLOG_PAYLOAD_INVALID | `runbooks/position-lost`, `configuration/kafka-source`, `configuration/sources` | ❌ `BINLOG_PAYLOAD_INVALID` is documented nowhere | T1 |
| A6 | MySQL's fail-closed stops: an XA PREPARE of tracked rows, an INCIDENT event, an event type the source doesn't read (`source-mysql/src/stream.rs:1130–1351`) | — | ❌ missing from "A pipeline in error" | T1 |
| A7 | A pipeline's `code` (`/v1/pipelines/{id}`, `api/src/pipelines.rs:236`) | the API reference | ❌ The console ignores it: no fix, no link. A fixture uses a code that doesn't exist (`SCHEMA_REFUSED`, `ui/src/pipelines/fixtures.ts:23`) | T1 |
| A8 | 41 metric families (39 `data_avalanche_*`, 2 `process_*`) | `deployment/observability`, the chart | ✅ every name; ⚠ no reference with type, labels, help (README item 6). Two HELP texts carry `DA-SNAP-11` | T2 |
| A9 | What a Kafka source exports: no lag series of its own; per-partition lag in `/live` and the console | — | ❌ observability's Source row names PostgreSQL and MySQL only | T2 |
| A10 | Event kinds (`action.*`, `lease.*`, `pipeline.*`, `table.*`, `schema.*`, `job.*`, `member.*`, `config.*`) | `deployment/events` | ✅ all, `action.pipeline.flush` and `action.config.reload` included | — |
| A11 | Hop 1: a PostgreSQL, MySQL/MariaDB or Kafka Connect type → its logical type (the three planners) | `configuration/sink` (6 exceptions); `kafka-source` links to `doc/research/Type_Mapping.md` on GitHub | ❌ no user reference (README item 6) | T3 |
| A12 | Hop 3: a logical type → Delta, Parquet, Avro, JSON, the Kafka sink's Connect types | `configuration/sink`, `configuration/kafka` (partial) | ❌ no table | T3 |
| A13 | Each sink's capabilities: Delta mirror + changelog, add column, identity partitions; object store changelog only, no partitions; Kafka both modes, no partitions | V-086, `configuration/sink`, `architecture/schema-changes` | ⚠ right, scattered | T5 (Limitations) |
| A14 | A source's capabilities (`SourceCapabilities`): keyset snapshot vs the Kafka source's replay; `re_query` | `configuration/kafka-source` | ⚠ `architecture/snapshots` describes keyset chunks only | T6 |
| A15 | Servers tested (`compose.yaml`; `ci.yml` every change, `weekly.yml`, `cloud.yml`): PG 19 (15–18 weekly); MySQL 9.7 (8.4 weekly); MariaDB 12.3 (11.8, 11.4, 10.11 weekly); Kafka `apache/kafka:4.4.0`; Confluent Schema Registry 8.4.1; Debezium Connect 3.8.0; RustFS 1.0.7; Azurite 3.38.0; real GCS (every change), S3 and Azure (weekly); k3s v1.37.4 | `README`, `configuration/sources` (sources only) | ❌ no broker, registry, Connect or Kubernetes version anywhere; no single page | T4 |
| A16 | Versions the start refuses: PG < 14, MySQL < 8.4, MariaDB < 10.11 | `configuration/sources` (PG only) | ❌ MySQL and MariaDB floors not said | T4 |
| A17 | PostgreSQL preflight: version, `wal_level`, **UTF8 database encoding**, catalog `SELECT`, not a standby, `REPLICATION` (a warning) | `configuration/sources`, `runbooks/source-privileges` | ❌ the encoding refusal is undocumented | T6 |
| A18 | MySQL/MariaDB preflight: `log_bin`, ROW, FULL image, FULL metadata, `gtid_mode`, InnoDB binlog, `binlog_do_db`/`ignore_db`, `log_replica_updates`, `REPLICATION SLAVE`/`CLIENT` | same | ✅ | — |
| A19 | The Kafka source's ACLs: `Describe`, `Read`, `DescribeConfigs` | `configuration/kafka-source` | ✅ | — |
| A20 | The Kafka sink's ACLs, from its calls: metadata, `create_topics`, `describe_configs`, `init_transactions`, transactional produce, the markers topic read back, `fetch_watermarks` (`sink-kafka/src/sink.rs`, `markers.rs`); the registry's subject writes | — | ❌ | T6 |
| A21 | Lease, fencing, failover (15 s; safety deadline 12.75 s = 15 × (1 − 0.15); drain 60 s; stabilization 15 s) | `architecture/cluster`, `runbooks/failover`, `configuration/cluster` | ✅ | — |
| A22 | Replays and delivery per sink: Delta mirror and changelog, the object store's marker and reader rule, Kafka `read_committed` | `architecture/delivery` | ✅ sinks. ❌ The Kafka *source* is missing: an at-least-once upstream (a Debezium restart) re-sends events at new offsets; no dedup in `source-kafka/src/stream.rs`. A mirror converges; a changelog appends them again | T6 |
| A23 | Retention lost per source | `runbooks/position-lost` | ✅ | — |
| A24 | A truncate per sink | `architecture/data-path`, `configuration/kafka`, `kafka-source` | ✅ | — |
| A25 | A schema change per sink and for the Kafka source | `architecture/schema-changes` | ✅ (rescan 60 m checked) | — |
| A26 | Limits. Documented: body 1 MiB, note 500, events page 1000, stream lag 1024, history 1440 points, walk-back 1000, the transaction buffer 1 GiB, 100 ended jobs, the sign-in wait. Not documented: 1024 API connections, a registry request's 30 s, a writer schema's 100,000 types and depth 64, Protobuf's 1,000,000, 256 references a call, `list<>` depth 8 in the type grammar | scattered | ❌ no list; six missing | T5 |
| A27 | Upgrade and rollback through 1.5. State changed v1.4.0..HEAD only by the Kafka source's `replay` cursor field (`state/src/snapshot.rs`) | `runbooks/upgrade` | ✅ | — |
| A28 | The chart's values (every key) | the chart's `README.md` Values table, `values.yaml` | ✅ (the chart's version is the release's) | — |
| A29 | `README.md` | — | ❌ Sources omit the Kafka source. Layout: no Kafka source or shared Kafka crate; "`doc/v1.0/` to `doc/v1.3/`". "The next feature (a Kafka source)" is stale. The version line is the release's (item 7) | T6 |
| A30 | The site's overview (`index.md`) | — | ❌ The description and "What it does" omit the Kafka source; "keyset chunks" is the databases' only; "What v1 doesn't do" is a partial limitations list | T5, T6 |
| A31 | `runbooks/pipeline-figures` against `/live` and the table route (M21b, M21e) | — | ❌ `source` lists PG and MySQL only (no Kafka detail; no MySQL `server`, `gtid_mode`, `binlog_row_image`, `server_id`). No `sink.detail`. The table page says "the Delta table" for every sink, and misses `sink_type`, `delta.detail` (5 s) and `halt.copy` | T6 |
| A32 | The CLI (`crates/data-avalanche/src/cli.rs`) | `deployment/container` (flags ✅) | ❌ `about` = "… into Delta Lake": no object store, no Kafka, no Kafka source | T6 |
| A33 | `getting-started`: prefix = the pipeline's id, flush 30 s, `run --config` | `getting-started` | ✅ | — |
| A34 | Open 1.5 gap DA-SRC-45 (a topic created after the start is read from the next start) | `configuration/kafka-source` | ✅ | T5 lists it |

## Global Constraints

- **Generated pages** follow the existing generators (`xtask/src/rules.rs`, `config.rs`):
  - `header(title, description, order, source)`; cells through `cell()`.
  - Every link starts with `BASE` (`/data-avalanche`) and names a real anchor: the site build's
    link validator checks both.
  - Every new page is added to `xtask::generated()`, so `the_generated_pages_are_current` covers
    it.
  - Reference sidebar `order`s: configuration 1, validation-rules 2, api 3 (as now), then
    halt-codes 4, metrics 5, type-mapping 6, supported-versions 7, limits 8.
- **The halt-code catalogue** (`core/src/halts.rs`, re-exported at the crate root), exact:
  - `pub const WAL_SOURCE_CHANGED`, `BINLOG_SOURCE_CHANGED`, `BINLOG_PAYLOAD_INVALID`,
    `KAFKA_SOURCE_CHANGED`, `KAFKA_OFFSET_OUT_OF_RANGE: &str`, each its own name as text.
    `source-kafka`'s `OFFSET_OUT_OF_RANGE` and `SOURCE_CHANGED` become re-exports of the core
    constants.
  - `pub enum HaltScope { Table, Pipeline }`.
  - `pub struct HaltCode { pub code: &'static str, pub scope: HaltScope, pub when: &'static str,
    pub runbook: &'static str }`. `runbook` is a site path with its anchor, without `BASE`
    (`runbooks/halted-table/#2-fix-the-cause`).
  - `pub const HALT_CODES: &[HaltCode]`: the 16 table codes in `HaltReason::code`'s order, then
    the 5 pipeline codes.
  - The sources' messages use the constants: `format!("{WAL_SOURCE_CHANGED}: …")`, and the same
    for the other four. The text is unchanged.
- **The metrics catalogue** (`telemetry/src/catalogue.rs`, re-exported), exact:
  - `pub struct MetricFamily { pub name: String, pub kind: String, pub help: String, pub labels:
    Vec<String>, pub per_table: bool }`.
  - `name`: a counter's ends `_total`; a histogram's has no `_bucket`/`_sum`/`_count`.
  - `kind`: `counter`, `gauge` or `histogram`.
  - `help`: the HELP text without its final full stop.
  - `labels`: in the text's order, without `le`, with `table` when `per_table`.
  - `per_table`: `table` appears only with `sink.metrics.per_table`.
  - `pub fn catalogue() -> Vec<MetricFamily>`, in `/metrics`' order.
- **HELP texts** shown to users carry no internal gap id. `reconcile_log_entries` and
  `reconcile_log_keys` drop "(DA-SNAP-11)". The metric names don't change.
- **The type-mapping page's tables**, by what the code returns:
  - **Hop 1, one table per source:** the source type as a user writes it → the logical type
    (`LogicalType`'s `Display`), with "(kept as its text)" when `read_as_text`, or the halt code
    when planning refuses.
  - **Hop 3, one table:** a logical type → Arrow (`core::arrow_type`), Delta (`delta_type`, its
    `Display`), Parquet (physical and logical type, read from the file `codec::encode` writes
    with `Encoding::Parquet`), and the Kafka sink's Avro type with its Connect name (from
    `debezium_avro_schemas`, the `before` record's field). The Debezium JSON schema uses the same
    Connect types and names: one column serves both.
- **The supported-versions page**:
  - Every image of a source, broker, registry, Connect, storage emulator or Kubernetes service in
    `compose.yaml`, with its cadence.
  - The cadence: "every change" when `ci.yml` names the service; "weekly" when only `weekly.yml`
    does (a name, or a `postgres` matrix `version`).
  - The floors the start refuses below, read from the constants.
- **The CLI's `about`**, exact: `Change data capture from PostgreSQL, MySQL, MariaDB and Kafka into Delta Lake, change files on object storage, or Kafka`.
- **The console**, when `/v1/pipelines/{id}` has a `code`:
  - The error line is followed by "See `<CODE>` in the halt codes." It links
    `https://alex-karpenko.github.io/data-avalanche/reference/halt-codes/#<code in lower case>`.
  - The link opens in a new tab (as the table halt's runbook link does).
- **Prose**: the docs' style, plain and short. Each claim cites, in the task's report, the code
  line or the run it was checked against.
- **Gates** (CLAUDE.md):
  - `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
    `cargo test --workspace`.
  - `cargo xtask docs`, then the docs site's `npm run build` in `docs/`.
  - `npm run check && npm test && npm run build` in `ui/` (Task 1).

## Review Focus

1. **A generated page that silently drops a family, a code or a type:**
   - a metric registered but never set in `catalogue()`'s registry has HELP but no sample, so no
     labels;
   - a `HaltReason` variant added later without a `HALT_CODES` entry;
   - a source type whose planner now halts.

   The tests below fail on each. Check that they actually do.
2. **Anchors.** The halt-code page's `runbook` anchors, and the console's
   `#<code in lower case>`, must match the slugs Starlight makes (`## A failover
   (`WAL_SOURCE_CHANGED`)` → `#a-failover-wal_source_changed`). The site build's link validator
   checks the page's links; a test checks the console's slug rule.
3. **A cadence the workflows don't run.** A service in `compose.yaml` that neither workflow names
   must not be listed as tested on either cadence.
4. **Corrections that state behaviour.** Each is checked against the code, not a neighbouring
   page. The Kafka source's duplicates (A22) and the Kafka sink's ACLs (A20) are the ones most
   likely to be stated wrong. The ACLs follow Kafka's authorization table for the API calls the
   sink makes (D-M21f.6); no run here has an authorizer.
5. **The message texts** of the five pipeline codes are byte-for-byte unchanged by the switch to
   constants. Existing tests assert their prefixes; none may change.

## Decisions and rulings

- **D-M21f.1 — Generate what the code holds; write by hand what it doesn't.**
  - Generated: halt codes, metrics, type mapping, supported versions, limits. Each has one owner
    in the code, so a generated page can't drift.
  - Written by hand: the Limitations page. It is a judgement of what to tell a user, drawn from
    several sources.
  - Rejected: hand-written references checked by tests. A test can check that a name is present,
    not that a table is whole.
- **D-M21f.2 — Pipeline-scope codes become constants in core.** Today they are only prefixes of
  message text (`"BINLOG_SOURCE_CHANGED: …"`), so the catalogue couldn't know them. With
  constants, the sources, `HALT_CODES` and the tests name one value. `halt_code()`'s parsing
  stays as it is: the controller reads a code from a stored error.
- **D-M21f.3 — The halt-code page is an index, not a second runbook.** Each code gets one line
  of when and a link to the section that says what to do. The sink-specific fixes stay in
  `runbooks/halted-table` and the console. Each code has its own anchor (`#<code in lower case>`,
  a heading per code), which is what the console links.
- **D-M21f.4 — Metrics are read back from the exporter's own text.** `catalogue()` sets every
  series once and parses `encode()`. So the page names what `/metrics` really serves, labels
  included, and no hand-kept list exists to forget a family. Per-table labels come from a second
  pass with `per_table` off.
- **D-M21f.5 — The type mapping runs the planners over a list of source types kept in xtask.**
  - The planners can't list their own inputs (PostgreSQL's built-ins are a `match` on OIDs), so
    the input list is xtask's. The output is the code's.
  - A test fails when a listed type no longer plans as the page says, which `cargo xtask docs`
    then rewrites, or when a logical type appears in no source's table.
  - The Kafka sink's column comes from the Avro schema the sink registers. It is the same
    Connect schema the JSON converter embeds.
- **D-M21f.6 — The Kafka sink's ACLs come from the calls it makes, not from a run.** The compose
  broker has no authorizer, and adding one is a test-infra change outside the audit. The page
  names each operation with the call that needs it (`sink-kafka/src/sink.rs`, `markers.rs`), per
  Kafka's authorization table.
- **D-M21f.7 — `README.md`'s version line and `Status` list stay for the release (item 7).**
  M21f fixes the rest of the README.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-core/src/halts.rs` | 1 | new: the constants, `HaltScope`, `HaltCode`, `HALT_CODES`, tests |
| `crates/data-avalanche-core/src/lib.rs` | 1 | `pub mod halts`; re-exports |
| `crates/data-avalanche-source-pg/src/slot.rs`, `source-mysql/src/start.rs`, `stream.rs`, `source-kafka/src/connector.rs`, `lib.rs` | 1 | messages use the constants |
| `xtask/src/halts.rs`, `lib.rs`, `Cargo.toml` | 1 | `reference/halt-codes.md` |
| `docs/src/content/docs/runbooks/halted-table.md` | 1 | "A pipeline in error": BINLOG_PAYLOAD_INVALID and the MySQL fail-closed stops; a link to the reference |
| `ui/src/pipelines/Pipeline.svelte`, `detail.ts`, `fixtures.ts`, `ui/src/model/types.ts`, tests | 1 | the pipeline's code, linked; the fixture's real code |
| `crates/data-avalanche-telemetry/src/catalogue.rs`, `lib.rs`, `tests/catalogue.rs` | 2 | `catalogue()`; HELP texts |
| `xtask/src/metrics.rs` | 2 | `reference/metrics.md` |
| `docs/src/content/docs/deployment/observability.md` | 2 | the Kafka source's row; a link to the reference |
| `xtask/src/types.rs`; `crates/data-avalanche-sink-delta/src/lib.rs` | 3 | `reference/type-mapping.md`; `delta_type` re-exported |
| `docs/src/content/docs/configuration/sink.md`, `kafka-source.md` | 3 | link the reference (the research doc link goes) |
| `xtask/src/versions.rs` | 4 | `reference/supported-versions.md` |
| `README.md`, `docs/src/content/docs/configuration/sources.md` | 4 | link the page; the MySQL/MariaDB floors |
| `crates/data-avalanche-config/src/field_docs.rs` | 5 | `required` defaults |
| `xtask/src/limits.rs`; the constants made `pub` (`codec/src/decode/mod.rs`, `protobuf.rs`) | 5 | `reference/limits.md` |
| `docs/src/content/docs/limitations.md`, `docs/astro.config.mjs`, `index.md` | 5 | the Limitations page, in the sidebar after Getting started |
| `crates/data-avalanche/src/cli.rs` | 6 | `about` |
| `README.md`, `docs/src/content/docs/index.md`, `runbooks/pipeline-figures.md`, `architecture/delivery.md`, `architecture/snapshots.md`, `runbooks/source-privileges.mdx`, `configuration/sources.md`, `configuration/kafka.md` | 6 | the corrections |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md` | 6 | DA-OPS-16 ✅, §115; the M21f row |

## Verification (where the code came from)

A spike worktree on `2a2edd6` ran each generator's source of data. The patch is
`m21f-verify.patch`, in the session's scratchpad:
- **V1, metrics:** `catalogue()` (the spike's `telemetry/src/catalogue.rs`) printed 41 families
  with kinds, HELP texts and labels. Every name matches `observability.md`'s.
- **V2, PostgreSQL Hop 1:** `source_pg::types::plan_column` over 27 types. `numeric` without a
  precision → `string (text of numeric)`; `money` → `decimal(19,2)`; `time` → `time`; `bit(n)`
  → `binary`.
  - Arrays (`integer[]`, `text[]`) halt `SCHEMA_MISMATCH` without their element's `TypeInfo`.
  - **Ruling:** the generator gives each array its element's catalog row (as the source reads
    `pg_type`).
- **V3, MySQL Hop 1:** `source_mysql::types::plan_column` over `tinyint(1)` → `bool`,
  `bigint unsigned` → `decimal(20,0)`, `datetime(6)` → `timestamp_ntz`, `timestamp` →
  `timestamp_tz`, `enum` → `string`, `set` → `list<string>`, `json`, `year` → `int32`, `bit(3)`
  → `binary`, MariaDB `uuid` → `uuid`.
- **V4, Hop 3:** for each logical type, `delta_type` (`time` → `string`, `uuid` → `string`,
  `timestamp_ntz` → `timestamp_ntz`), the Avro field from `debezium_avro_schemas`, and the
  Parquet column from `codec::encode(…, Parquet)` read back with
  `parquet::file::reader::SerializedFileReader`. Some lines:
  - `decimal(10,2)`: `bytes/decimal org.apache.kafka.connect.data.Decimal`, Parquet `INT64
    Decimal(10,2)`;
  - `timestamp_tz`: `string io.debezium.time.ZonedTimestamp`, Parquet `INT64 Timestamp(UTC,
    MICROS)`;
  - `json`: `string io.debezium.data.Json`, Parquet `BYTE_ARRAY Json`.
- **V5, Kafka source Hop 1:** `codec::decode::row_columns(schema, opts)` is public and takes an
  upsert-envelope struct of fields. The generator builds one field per Connect type and name.
- **V6, versions:** `serde_saphyr` reads `compose.yaml` (merge keys included) into 30 services
  with image and profiles. The connect image is built from the Confluent base `8.4.1`, tagged
  `3.8.0`.
- **V7, halt codes:** the spike's `core/src/halts.rs` compiles as a module of core. The anchors
  `runbooks/halted-table/#2-fix-the-cause` and
  `runbooks/position-lost/#a-failover-wal_source_changed` are Starlight's slugs of those headings.

## Tasks

### Task 1: The halt codes — a catalogue, a reference, the runbook, the console

**Files:** as the file map, Task 1.

**Interfaces:**
- Produces: `data_avalanche_core::{HALT_CODES, HaltCode, HaltScope, WAL_SOURCE_CHANGED,
  BINLOG_SOURCE_CHANGED, BINLOG_PAYLOAD_INVALID, KAFKA_SOURCE_CHANGED,
  KAFKA_OFFSET_OUT_OF_RANGE}`; `reference/halt-codes.md` with an anchor per code (lower case).

- [ ] **Step 1: Failing tests in `core/src/halts.rs`:**
  - `every_halt_reason_is_catalogued`: one value of each `HaltReason` variant. Build it in a
    helper whose `match` on a `HaltReason` has no `_` arm, so a new variant doesn't compile until
    it is listed. Each value's `code()` is in `HALT_CODES` with `HaltScope::Table`.
  - `the_pipeline_codes_parse_back`: for each pipeline constant `c`,
    `SourceError::Permanent(format!("{c}: x")).halt_code() == Some(c)`, and its entry has
    `HaltScope::Pipeline`.
  - `codes_are_unique_and_link_a_runbook`: no code twice; each `runbook` starts with
    `runbooks/` or `configuration/` and has a `#`.
- [ ] **Step 2:** `cargo test -p data-avalanche-core halts` fails: the module doesn't exist.
- [ ] **Step 3:** the module, by the Global Constraints. The sources' messages use the constants
  (`slot.rs:353`, `start.rs:238/251/349`, `stream.rs:600`, `source-kafka/connector.rs:33/38`). The
  `when` texts come from the runbook rows and each code's message. `BINLOG_PAYLOAD_INVALID`: "a
  compressed binlog transaction that yields less than its size (the server wrote it short)".
- [ ] **Step 4: The page.** `xtask/src/halts.rs` `page()`. Two sections, "Table halts" and
  "Pipeline errors": a `### \`CODE\`` heading per code (the anchor), its `when`, and a link to its
  runbook. An intro says where a halt shows (`GET /v1/pipelines/{id}`, the console, the
  `table.halted` event). Then `cargo xtask docs`.
  - Test (`xtask/src/halts.rs`): the page has a heading per `HALT_CODES` entry and links each
    `runbook` with `BASE`.
- [ ] **Step 5: The runbook.** In `halted-table.md`'s "A pipeline in error", add:
  - `BINLOG_PAYLOAD_INVALID`, and what to do: look at the server's binlog around the position in
    the message; re-snapshot from now with `binlog_purge_action: re_snapshot`, or from a
    reposition;
  - the fail-closed stops (an XA PREPARE of tracked rows, an INCIDENT event, an event type the
    source doesn't read), quoting the message starts from `stream.rs:1130–1351`;
  - a link to the halt-code reference.

  Check the fix wording against `source-mysql/src/start.rs` (what `binlog_purge_action` does).
- [ ] **Step 6: The console.**
  - `PipelineDetail` (`ui/src/model/types.ts:471`) gains `code: string | null`, beside `error`.
  - Add `codeLink(code: string): string` in `pipelines/detail.ts`: the site URL above,
    `#${code.toLowerCase()}`.
  - `Pipeline.svelte` shows the line under the error when `code` is set.
  - The fixture's `SCHEMA_REFUSED` becomes `UNSAFE_DDL`.
  - vitest: `codeLink('WAL_SOURCE_CHANGED')` ends `/reference/halt-codes/#wal_source_changed`.
    The page test shows the link when `code` is set and nothing when it is `null`.
- [ ] **Step 7:** the gates; `npm run build` in `docs/` passes the link validator.
- [ ] **Step 8: Commit** `feat(core, xtask, ui): the halt-code reference generated, the pipeline's code linked`.

### Task 2: The metrics — a catalogue and a reference

**Files:** as the file map, Task 2.

**Interfaces:**
- Consumes: nothing from Task 1.
- Produces: `data_avalanche_telemetry::{MetricFamily, catalogue}`; `reference/metrics.md`.

- [ ] **Step 1: Failing tests** in `telemetry/tests/catalogue.rs`:
  - `the_catalogue_has_every_family_with_its_labels`: `catalogue()` has 41 families.
    - Every family's `kind` is one of the three; every `help` is non-empty.
    - The labels of the families `CATALOGUE` (the existing const) names match it.
    - Pin `data_avalanche_rows_read_total`: `kind` `counter`, labels `["pipeline", "source_host",
      "source_db", "op"]`, `per_table` false.
    - Pin `data_avalanche_rows_written_total`: `per_table` true.
  - `every_registered_family_has_a_sample`: every `# HELP` name in `Metrics::new().encode()` is
    in `catalogue()`, and each has a `kind` (a family set nowhere in `catalogue()`'s registry
    fails here).
  - `help_texts_name_no_gap_id`: no `help` contains `DA-`.
- [ ] **Step 2:** the tests fail: `catalogue` doesn't exist.
- [ ] **Step 3:** `catalogue.rs`, from the spike's (V1), plus the `per_table` pass. HELP: drop
  "(DA-SNAP-11)" in `lib.rs`.
- [ ] **Step 4: The page.** `xtask/src/metrics.rs` `page()`: one table, name | type | labels |
  help.
  - Above it: the labels every pipeline series has, and what `sink.metrics.per_table` adds
    (from `per_table`).
  - Below it: a link to the alerts and dashboards (`deployment/observability`).
  - Test: every family's name appears once.
- [ ] **Step 5: Observability.**
  - Its Source row adds: a Kafka source exports no lag series of its own. Its
    `replication_lag_seconds` is the age of the oldest change read and not yet in the sink, as
    for any source. Its per-partition lag is in `/live`'s `source.detail` and the console, and in
    its consumer group's committed offsets, when `commit_offsets` is on.
  - Check each part against `source-kafka/src/connector.rs` (`detail`) and the telemetry calls
    the session makes (`pipeline/src/session.rs`).
  - Link the new reference.
- [ ] **Step 6:** the gates.
- [ ] **Step 7: Commit** `feat(telemetry, xtask): the metrics reference generated from the exporter`.

### Task 3: The type mapping — a reference from the planners

**Files:** as the file map, Task 3.

**Interfaces:** `reference/type-mapping.md` (sections `#postgresql`, `#mysql-and-mariadb`,
`#kafka-source`, `#in-the-sinks`).

- [ ] **Step 1: Failing tests** in `xtask/src/types.rs`:
  - `postgres_types_plan_as_listed`, `mysql_types_plan_as_listed`, `kafka_types_read_as_listed`:
    pin at least V2's and V3's lines.
    - `numeric` → `string (kept as its text)`; `money` → `decimal(19,2)`;
    - `integer[]` → `list<int32>`; `bigint unsigned` → `decimal(20,0)`; `set(…)` →
      `list<string>`;
    - `int64 io.debezium.time.MicroTimestamp` → `timestamp_ntz`.
  - `every_logical_type_has_a_sink_row`: the Hop 3 table has a row for each of the 15 scalar
    logical types and one `list<…>`.
    - `uuid` maps to Delta `string` and to Avro `string io.debezium.data.Uuid`;
    - `timestamp_tz` maps to Parquet `INT64` with UTC.
  - `every_logical_type_comes_from_a_source`: each Hop 3 row's type appears in some source's
    Hop 1 table, so no row is unreachable.
- [ ] **Step 2:** the tests fail: the generator doesn't exist.
- [ ] **Step 3: The generator**, from the spike (V2–V5).
  - The input lists cover:
    - PostgreSQL: every built-in OID `source-pg/src/types.rs` names, plus an array, an enum, a
      domain and a composite (catalog rows given);
    - MySQL and MariaDB: every `DATA_TYPE` `source-mysql/src/types.rs` plans;
    - Kafka Connect: every primitive and every semantic name `codec/src/decode/connect.rs`
      matches.
  - A planner's refusal is shown as its halt code.
  - Re-export `delta_type` from `data_avalanche_sink_delta`.
- [ ] **Step 4: The page.**
  - The four sections: Hop 1 per source, then "In the sinks".
  - The notes the code can't print: overrides (`tables.column_type_overrides`, V-127),
    `timestamp_ntz_as`, dates clamped to 0001–9999, `numeric_overflow_action`, Protobuf losing
    semantic types.
  - Each note is checked against the key's `FIELD_DOCS` text, and links its config key.
  - Then `cargo xtask docs`.
- [ ] **Step 5: Links.**
  - `configuration/sink.md`'s Delta table keeps its six rows and adds a link to the reference.
  - `configuration/kafka-source.md` links the reference instead of the research doc on GitHub.
- [ ] **Step 6:** the gates.
- [ ] **Step 7: Commit** `feat(xtask): the type-mapping reference generated from the planners and the sinks`.

### Task 4: The supported versions — a reference from the test setup

**Files:** as the file map, Task 4.

- [ ] **Step 1: Failing tests** in `xtask/src/versions.rs`:
  - `cadences_follow_the_workflows`:
    - `postgres-19`, `mysql-97` and `mariadb-123` are "every change";
    - `postgres-15`, `mysql-84` and `mariadb-1011` are "weekly";
    - `kafka` is "every change";
    - a service neither workflow names is listed under neither cadence.
  - `floors_come_from_the_code`: the page says PostgreSQL 14, MySQL 8.4, MariaDB 10.11, read
    from `MIN_SERVER_VERSION` and `Flavour::minimum`.
- [ ] **Step 2:** the tests fail.
- [ ] **Step 3: The generator** (V6).
  - A service's version is its image's tag. The connect image's is its own tag (Debezium
    3.8.0); its Confluent base is named from the build `args`.
  - The page groups:
    - the sources;
    - Kafka (the broker, the registry, Debezium Connect);
    - storage: RustFS (S3) and Azurite (Azure) on every change; a real GCS bucket on every
      change (`ci.yml`); real S3, GCS and Azure weekly (`cloud.yml`'s `store` matrix);
    - Kubernetes (k3s).

    Each with its cadence, then the floors.
  - It says that a version not listed may run, and that the start refuses only below the
    floors.
- [ ] **Step 4: Links.** README's "Sources and targets" and `configuration/sources.md` link the
  page. `sources.md` adds the MySQL and MariaDB floors: "the start refuses MySQL older than 8.4
  and MariaDB older than 10.11". Check the wording against `source-mysql/src/server.rs:167–171`.
- [ ] **Step 5:** the gates.
- [ ] **Step 6: Commit** `feat(xtask): the supported versions generated from the test setup`.

### Task 5: Required keys, the limits, the Limitations page

**Files:** as the file map, Task 5.

- [ ] **Step 1: Failing tests** in `xtask/src/config.rs` and `limits.rs`:
  - `required_keys_say_so`: every key (`RuleTarget::Key`, not a block) that a rule whose check
    starts "Present" or "Required" names has a Default starting `required`.
  - `limits_read_their_constants`: the limits page has `1024` connections, `30 s` for a registry
    request, `100,000` types and depth `64`, `256` references, `list<>` depth `8`. Each is
    formatted from its constant, not typed in.
- [ ] **Step 2:** the tests fail.
- [ ] **Step 3: Required defaults.** In `field_docs.rs`, `DocDefault::Note`:
  - `required` for V-006, V-007, V-091;
  - `required with type: postgres` for V-011;
  - `required with sink.type kafka` for V-145's `state.bucket`;
  - `required with encoding avro or protobuf` for V-156, on `sink.kafka.schema_registry.url`
    and `source.kafka.schema_registry.url` (V-156 names the block; its `url` is what must be
    given).

  Then `cargo xtask docs`.
- [ ] **Step 4: The limits page.**
  - `xtask/src/limits.rs`: a table of what | limit | where it bites.
  - The API: connections, the body, the note, a page of events.
  - The live stream: messages behind, streams.
  - The history's points; the ended jobs a pipeline keeps.
  - The Delta walk-back; the transaction buffer default.
  - The Kafka source: the registry timeout, the schema bounds, the references.
  - The type grammar's depth.
  - Make `MAX_SCHEMA_NODES`, `MAX_SCHEMA_DEPTH` and `MAX_FILE_NODES` `pub`, re-exported from the
    codec.
- [ ] **Step 5: Limitations** (`docs/src/content/docs/limitations.md`, sidebar after Getting
  started).
  - The page groups, each line linking its page:
    - **Not built:** Iceberg (v2).
    - **Across tables:** no atomicity.
    - **Per sink:** the capability matrix (A13).
    - **Per source:** the Kafka source's snapshot is a replay; no `re_query`; a topic created
      after the start (DA-SRC-45).
    - **Tables without a key:** what each mode does.
    - **Maintenance:** OPTIMIZE and VACUUM are left to you; object files are never compacted or
      expired.
    - **Security:** no Kerberos or OAUTHBEARER for Kafka.
    - **Limits:** a link to the limits reference.
  - Each line is checked against the declaration or refusal in the code that makes it true:
    `SinkCapabilities` in the three sinks, `SourceCapabilities`, V-086, V-168, V-150, and the
    Iceberg refusal in `wiring.rs`.
  - `index.md`'s "What v1 doesn't do" keeps its four lines and links the page.
- [ ] **Step 6:** the gates.
- [ ] **Step 7: Commit** `docs: the required keys, the limits reference and a Limitations page`.

### Task 6: The corrections, and the records

**Files:** as the file map, Task 6.

Each item names what it was checked against. The report quotes the line.

- [ ] **Step 1: The CLI.** A failing test in `cli.rs`: `Cli::command().get_about()` is the
  Global Constraints' text. Then the change.
- [ ] **Step 2: README.**
  - Sources: add "Kafka topics written by Debezium, or upsert topics (JSON, Avro, Protobuf
    through a schema registry)", checked against `kafka-source.md`'s envelope table and
    `source-kafka/src/decode.rs`.
  - Layout: the Kafka source and the shared Kafka crate; "`doc/v1.0/` to `doc/v1.5/`"; drop "the
    next feature" (the research doc stays linked as the design of the new sources and sinks).
- [ ] **Step 3: `index.md`.**
  - The description and "What it does" name the Kafka source.
  - "Copies existing rows first" says how the Kafka source's replay differs
    (`SnapshotRead::Replay`).
- [ ] **Step 4: `runbooks/pipeline-figures.md`**, against `api/src/live.rs` and `tables.rs`:
  - `source`: the Kafka source's detail (`KafkaDetail`'s fields) and MySQL's four new fields;
  - `sink.detail` per sink (`SinkDetail`'s fields);
  - the table page: `sink_type`, `halt.copy`, and `delta` for every sink type, with `detail` in
    the sink's terms, read within 5 s (`FACTS_TIMEOUT`).
- [ ] **Step 5: `architecture/delivery.md`**, a section "From a Kafka source":
  - the topic is read `read_committed`;
  - an upstream that delivers at least once re-sends changes at new offsets: a mirror table
    converges, a changelog appends them again;
  - an upstream that writes each change once avoids them: a transactional producer, such as
    a data-avalanche Kafka sink (`architecture/delivery`'s "Kafka topics").

  Check against `source-kafka/src/stream.rs` (no dedup) and the consumer's
  `isolation.level` (`source-kafka/src/consumer.rs:92`). Claim nothing about Debezium's own
  delivery modes: no run here measured them.
- [ ] **Step 6: `architecture/snapshots.md`:** a paragraph on the Kafka source's replay, linking
  `kafka-source#snapshots`.
- [ ] **Step 7: `configuration/sources.md` and `runbooks/source-privileges.mdx`:** PostgreSQL
  needs a UTF8 database (`source-pg/src/connector.rs:162`).
- [ ] **Step 8: `configuration/kafka.md`**, a "Permissions" section by D-M21f.6:
  - topics: `Describe`, `Create` (with `create_topics`), `DescribeConfigs`, `Write`, and `Read`
    on the markers topic;
  - `TransactionalId` `Describe` and `Write` on the pipeline's transactional id;
  - the registry: write on its subjects.

  Check each against the call in `sink-kafka/src/sink.rs` and `markers.rs`. The markers
  consumer's `group.id` (`config.rs:209`) commits nothing: no group ACL.
- [ ] **Step 9: The records.**
  - The gap tracker: DA-OPS-16 ✅, in a new dated §115 with the matrix's counts; bump `updated:`.
  - `doc/v1.5/README.md`: the M21f row.
  - Run `cargo xtask docs` and the docs site's `npm run build`.
- [ ] **Step 10:** the gates.
- [ ] **Step 11: Commit** `docs: the audit's corrections (README, overview, figures, delivery, permissions)`.

## Deviations found during execution

- **Every task:** each task's review fixes are extra commits beyond the plan's one commit per
  task.
- **T1:** `BINLOG_PAYLOAD_INVALID`'s recovery is written from the code, not in the plan's
  suggested words: restart first; a re-snapshot under `binlog_purge_action: re_snapshot` only
  once the server has purged past the position, per mode.
- **T2:** `Metrics` now records the names it registers (an `add` helper, `Metrics::registered()`),
  so the catalogue's test sees a family that is set nowhere.
- **T3:** the sinks' table has seven decimal rows (Parquet's physical type follows the precision),
  and Kafka Connect and Protobuf columns. The out-of-range key halts only in mirror mode.
- **T4:** the services in `compose.yaml`'s default profile count as "every change" (`ci.yml` runs
  `test-infra/up.sh`, which starts them). Real GCS isn't run from forks, and the page says so.
- **T5:** the required set widened from the plan's six rules to every rule that makes a key
  required: 33 rules and 5 keys of `rules/structure.rs` (the table is in the task's report),
  `config_version` among them. `state.bucket`'s Default reads "required with sink.type kafka;
  else sink.bucket".
- **T6:**
  - `globals.console.prometheus.url`'s Default reads "required with prometheus", and its
    description says the URL is required once the block is given: "required" beside "Absent, the
    console uses its built-in history only" read as a contradiction (T5's re-review).
  - The docs site's own description (`docs/astro.config.mjs`) names the Kafka source, as
    `index.md`'s does.
  - The Kafka sink's ACLs add `Describe` on the markers reader's group
    (`data-avalanche-<id>-markers`), against the plan's "no group ACL". The reader commits nothing,
    but librdkafka 2.16.0 (vendored by `rdkafka-sys` 4.11.1) creates a group handle for any
    `group.id` and looks up its coordinator from the start (`rdkafka_cgrp.c`,
    `RD_KAFKA_CGRP_STATE_QUERY_COORD`); Kafka authorizes that lookup with the group's `Describe`,
    and librdkafka passes a `GROUP_AUTHORIZATION_FAILED` to the consumer, whose poll in
    `markers.rs` (`read_to`) fails the read. Measured too (the review's fix): see the next item.
  - **D-M21f.6's premise was wrong.** The compose broker has run `StandardAuthorizer` since M21d
    (`test-infra/kafka-tls.sh`, `allow.everyone.if.no.acl.found=true`, `super.users=User:ANONYMOUS`).
    The Kafka sink's ACLs are checked against the code, and six of them against a run too: the
    sink's `tests::acls` (`DATA_AVALANCHE_IT`) deny the SASL user one operation on one of its own
    resources (with every other operation allowed on it: once an ACL names a resource,
    `allow.everyone.if.no.acl.found` stops applying to it), and assert the failure. Denied,
    TransactionalId `Describe` and `Write` fail the start for good, naming the authorization. The
    markers topic's `Read` and the markers group's `Describe` fail a start only once the markers
    topic holds a record (`read_to` returns at once on an empty one): a new pipeline starts and
    appends, and every later start fails transiently, naming the authorization (corrected in the
    whole-branch review, wave 1). A table topic's `Write` fails the append transiently; the
    markers topic's `DescribeConfigs` fails the start after 30 s with `no cleanup.policy`. Topic
    `Describe` and `Create` rest on the code. Measured on a throwaway
    broker configured as `kafka-tls.sh` (no TLS listeners), since the developer's shared broker
    predated M21d; CI starts its broker from `kafka-tls.sh`.
  - The chart's (`Chart.yaml`) and the image's (`Dockerfile`) descriptions name the Kafka source,
    as the CLI's `about` does (the review's ruling: the audit covers the chart).
- **Whole-branch review, wave 1** (3 Important, 13 Minor, all fixed; two closed by a ruling):
  - README's first line names the Kafka source; its source and sink bullets say only Avro and
    Protobuf go through a schema registry (I1, M6).
  - The Kafka sink's Permissions say when each missing ACL bites, measured: a denied markers
    `Read` or group `Describe` lets a new pipeline start and append (an empty markers topic is read
    without a poll) and fails every later start, transiently, so the pipeline retries; a denied
    transactional id fails for good; a denied table-topic `Write` fails as `PurgeQueue`, unnamed.
    The same in section 115 and in T6's deviation; section 115 names `cloud.yml` too (I2).
  - `tests::acls`: the markers `Read` and group tests start and append first, the errors' kinds
    are asserted, the table-topic test pins `Purged in queue` (the measured error carries no
    authorization) and a seventh test denies every Cluster operation, under which a pipeline
    starts, appends and starts again (I2, M9, M10). Run on a throwaway broker configured as
    `kafka-tls.sh`, as in T6: 7 passed.
  - `supported-versions`: the hand-typed sentence on the MySQL source's other modes is a table
    derived from the workflows: each `DATA_AVALANCHE_MYSQL` target with a mode suffix (`-nogtid`,
    `-binlog`, `-innodb`), its server from compose, and its cadence per suite from the jobs that
    run that suite and name the target. A target of an unknown mode, or one no service runs,
    fails the generator (I3).
  - README's and `sources.md`'s versions and floors are checked against the generated page's data
    by a test, and `sources.md`'s floors sentence is `floors()`'s (M7).
  - `BINLOG_PAYLOAD_INVALID` links its own runbook heading; "A pipeline in error" names the Kafka
    source's two codes; the halt-code page names `pipeline.error` beside `table.halted`; the
    type-mapping page's two statements on a wide Kafka decimal say "under the default
    `numeric_overflow_action`" (M1–M4).
  - The configuration reference's `required` Defaults: a key required whenever its block is
    given says `required in the block` (`prometheus.url`, so no longer "required with
    prometheus"; `basic.*`, the Kafka `brokers`, a partitioning entry's `column` and `transform`)
    or `required in catalog.glue` (`.hive`, `.rest`); a condition names a key of the row's section
    as its Key column does, any other by its path (`catalog.hive.auth ldap`,
    `source.kafka.encoding avro or protobuf`). The page says so, and a test checks every case's
    key (M5).
  - `every_registered_family_has_a_sample` is `every_registered_family_is_catalogued` (M8).
  - Limitations, "Per source": PostgreSQL's `UTF8` refusal, `UNLOGGED` tables, a row filter or
    column list, MySQL's character sets and two-phase XA (M13).
  - Closed by a ruling, no change: the 101-character line (fmt passes, strings elsewhere are
    longer) and the seven-column sinks table (one row per logical type is how it is looked up)
    (M11); finding a requiring rule by its wording, which `REQUIRING_WORDS` and the two-way check
    already limit (M12).
- **Whole-branch review, wave 2** (1 Minor, 2 findings recorded): `xtask`'s `jobs()` skips YAML
  comment lines, so a comment between two jobs (ci.yml's, naming `mysql-97-nogtid`) isn't
  counted in the job above it (a test pins it; the generated page is unchanged). The tracker's
  long line is wrapped. Two product behaviours the audit found are recorded as DA-SINK-25 (a
  denied table-topic `Write` retries for ever) and DA-OPS-17 (a transient start error leaves
  `starting` with no detail), tracker §115.1.

## After the last task

Pause for Oleksii's go for the whole-branch review (CLAUDE.md flow step 4).

## Carried

- To the release (item 7): `README.md`'s version line and `Status` list; the chart's `version`
  and `appVersion`; the docs consistency check of CLAUDE.md's release rule.
- To a later release: DA-SINK-25, DA-OPS-17 (tracker §115.1).
