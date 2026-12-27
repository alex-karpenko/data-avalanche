---
updated: 2026-12-27
domain: Architecture
tags: [v1.5, implementation-plan, m21e, admin-console, management-api, kafka-sink, object-store, kafka-source, mysql, postgres]
resolves: [DA-API-25]
---

# M21e — The Console's Sink and Source Facts — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the fifth milestone of 1.5.0 (`doc/v1.5/README.md` item 5, DA-API-25). Today a pipeline's
page shows only its source's side. M21e adds four things:
- **the sink's config:** a Sink panel, built from `sink.detail`;
- **the sink's live figures:** `SinkDetail` in the heartbeat;
- **a table's sink facts:** `TableFacts.detail`, shown in a panel on the table's page;
- **routes and lists:** a route that says where the data goes, and a sink column in the lists.

It also reviews the source's facts:
- PostgreSQL: the slot's WAL status and restart LSN;
- MySQL and MariaDB: the server, GTID mode and row image;
- the Kafka source: its cluster, group, registry and partitions.

**Architecture:**
- **The config facts, in the API** (`api/src/facts.rs`, new):
  - `facts::sink(cloud, p)` and `facts::source(p)` build `sink.detail` and `source.detail` from
    the resolved config. Any node answers them, with no I/O and no credentials.
  - Both go into `summary()`, so both `/v1/pipelines` and `/v1/pipelines/{id}` carry them.
- **The sink's live figures, from its memory** (D-M21e.1):
  - A new `Sink::detail(&self) -> Option<SinkDetail>`, synchronous and `None` by default. The
    session reads it at each heartbeat into `WorkerStatus.sink`, and `/live` answers
    `sink.detail`.
  - **Kafka:** counts its transactions committed and aborted, keeps its last failure (fenced or
    not), and keeps the registry's last answer.
  - **The object store:** keeps its last file.
  - **Delta:** keeps nothing.
- **A table's sink facts** (`TableFacts.detail: Option<TableSinkFacts>`): read with the facts on
  request, as today, and kept for 30 s.
  - **Kafka:** the topic's partitions and watermarks, its `cleanup.policy`, and the registry's
    value subject with its latest version. Two new `SchemaRegistry` calls serve the subject:
    `latest_version` and `subjects`.
  - **The object store:** two listings (the table's `dt=` folders, then the newest day's files).
- **The source's detail:**
  - `MySqlDetail` gains `server`, `gtid_mode`, `binlog_row_image` and `server_id`, read in the
    same heartbeat query.
  - PostgreSQL's `wal_status` and `restart_lsn` were already in the API.
  - The Kafka source's `KafkaDetail` came with M21b.
- **The console:**
  - types for the new fields;
  - `sourceRoute`, `sinkRoute` and `tableSink` in `model/facts.ts`;
  - `sourceLines` extended, plus `sinkLines` (`pipelines/detail.ts`) and `sinkFacts`
    (`tables/view.ts`);
  - a Sink panel, a Topic or Folder column, and an "In <sink>" panel on a table's page;
  - the pipelines list splits its route into Source and Sink columns.
- **No new route, config key, `HaltReason` or event.** `openapi.json` changes only in its route
  summaries.

**Tech Stack:** Rust 1.100.1. No new crate in the lockfile: `jiff` (already a workspace
dependency) is added to `data-avalanche-core`, `-sink-object` and `-sink-kafka`. Svelte 5,
TypeScript and vitest in `ui/`; Astro Starlight in `docs/`. The test containers are the shared
project's `kafka`, `schema-registry`, `mysql-97` and `rustfs`.

**Spec:**
- `doc/specs/System-Overview.md`, the management API table: rows "Pipelines status", "Pipeline
  live figures" and "Table detail". **Patched** by S-M21e.1–3 (below), on approval.
- Design records:
  - `doc/research/Admin_Console.md` §4 (§4.3, §4.5), and mockups 05, 06 and 07
    (`doc/v1.1/mockups/`);
  - `doc/v1.4/M20g-kafka-delivery.md` (D-M20g.8, "a console page of topic facts");
  - `doc/v1.5/M21b-kafka-consumer.md` (`KafkaDetail`, KS-P8);
  - `doc/v1.5/M21d-kafka-source-delivery.md` (its Carried "To M21e").
- The gap tracker: DA-API-25 (§108.1).
- Evidence: the verification below (V1–V8).

## Global Constraints

- **The types** (`core/src/sink.rs`, re-exported at the crate root), exact:
  - **`TableFacts`** gains `pub detail: Option<TableSinkFacts>`. It is `None` for Delta, and Delta
    and the memory sink set it.
  - **`TableSinkFacts`**: `#[serde(tag = "sink", rename_all = "snake_case")]`, with variants
    `ObjectStore(ObjectTableFacts)` and `Kafka(KafkaTableFacts)`.
  - **`ObjectTableFacts`**: `last_file: Option<String>`, `today: String`, `today_files: u64`,
    `today_bytes: u64`.
    - `last_file` is the newest day's last file by name, `dt=<day>/part-…`.
    - `today` is `dt=<YYYY-MM-DD>` (UTC).
  - **`KafkaTableFacts`**: `topic: String`, `partitions: Vec<KafkaOffsets>`, `offset_span: u64`,
    `cleanup_policy: Option<String>`, `subject: Option<String>`, `subject_version: Option<u32>`.
    - `offset_span` is the sum of `high − low`.
  - **`KafkaOffsets`**: `{ partition: u32, low: u64, high: u64 }` (`Copy`).
  - **`SinkDetail`**: tagged `sink` like `TableSinkFacts`, with variants
    `ObjectStore(ObjectSinkDetail)` and `Kafka(KafkaSinkDetail)`.
  - **`ObjectSinkDetail`** (`Default`): `last_file: Option<String>`, `last_file_at:
    Option<jiff::Timestamp>`.
    - `last_file` is the file's URL: the sink's location and the file's key.
  - **`KafkaSinkDetail`** (`Default`): `transactional_id: String`, `committed: u64`, `aborted: u64`,
    `last_failure: Option<SinkIncident>`, `registry: Option<SinkIncident>`.
  - **`SinkIncident`**: `{ at: jiff::Timestamp, error: Option<String>, fenced: bool }`.
    - `fenced` is `#[serde(skip_serializing_if = "std::ops::Not::not")]`.
    - `SinkIncident::now(error) -> Self` sets `fenced: false`.
  - **`Sink::detail(&self) -> Option<SinkDetail>`**, after `facts`. It is synchronous and its
    default is `None`.
  - **`MySqlDetail`** gains:
    - `server: String`: `"mysql"` or `"mariadb"`;
    - `gtid_mode: Option<String>`: `None` on MariaDB;
    - `binlog_row_image: Option<String>`;
    - `server_id: Option<u64>`.
  - **`WorkerStatus`** gains `pub sink: Option<SinkDetail>`.
- **What the sinks count** (D-M21e.5):
  - **Kafka's `committed`:** `transact` adds 1 on success. That includes a marker-only
    transaction: `ensure_table`, `evolve` and a reposition.
  - **Kafka's `aborted`:** `failed(reason, fenced, begun)` adds 1 and sets `last_failure`. It
    runs for every failure after `begin_transaction`: a `Failure::Sink`, or a Kafka error
    (`fenced` when the class is `Class::Fenced` and the transaction ran less than
    `transaction_timeout`; a timeout's abort is not a fence). A failed `begin_transaction` sets
    `last_failure` only.
    *(Corrected in the whole-branch review, I3 and T1a.)*
  - **Kafka's `registry`:** the registry client's last answer (`SchemaRegistry::last_answer`):
    the last request it sent, answered or failed; an id it kept sends none. *(Corrected in the
    whole-branch review, I2: the first draft stamped every registration, a kept id's too.)*
  - **A reader's `detail()`** (`writes == false`) is `None`.
- **The object store's facts** (`files_of`):
  - It lists `<prefix>/<schema>/<table>/` with a delimiter (the `dt=` folders), then lists the
    newest day's files, sorted by name.
  - Today is counted when the newest day is today. Otherwise, when today's folder exists, it is
    listed too.
  - A folder is joined as `root.clone().join(day)`, not with `Path::child`, which is deprecated.
- **Kafka's facts** (`topic_page`):
  - `fetch_metadata` and `fetch_watermarks` per partition run on the blocking pool, with
    `CALL_TIMEOUT`.
  - A topic the cluster lacks has no partitions, and then no `cleanup_policy`.
  - **The subject** (`value_subject`):
    - `Topic`: `<topic>-value`.
    - `Record`: `None`.
    - `TopicRecord`: the one `<topic>-<rest>` subject whose `rest` isn't empty and doesn't end in
      `.Key`; `None` when there are none, or more than one.
  - The registry client is built for a reader too (it was the writer's alone).
- **The registry** (`data-avalanche-kafka`):
  - `latest_version(&self, subject) -> Result<Option<u32>, RegistryError>`:
    `GET /subjects/{s}/versions/latest`, where 404 is `None`.
  - `subjects(&self) -> Result<Vec<String>, RegistryError>`: `GET /subjects`, sorted. A body
    that isn't a list is `ReadRefused { status: 200 }`.
  - `Fetched` gains `#[serde(default)] version: Option<u32>`.
- **The config facts** (`api/src/facts.rs`, exact keys):
  - **The scheme** comes from `globals.cloud`: `aws` is `s3`, `google` is `gs`, `azure` is `az`.
    `location` is `<scheme>://<bucket>/<prefix>/`, or absent for Kafka.
  - **`state`:**
    - co-located: `<scheme>://<sink bucket>/<sink prefix>/.pipeline-state/`;
    - explicit: `<scheme>://<bucket>/[<parent_prefix>/]<prefix>/`.
  - **Delta:** `location`, `checkpoint_interval`, `partitioned` (the `tables.partitioning`
    keys), `state`.
  - **The object store:** `location`, `encoding`, `compression`, and two fixed texts:
    - `layout`: `"<schema>/<table>/dt=<day>/part-<sequence>-e<epoch>.<ext>"`;
    - `marker`: `"<schema>/<table>/_data_avalanche/marker"`.
  - **Kafka:** `brokers`, `security_protocol`, `sasl_mechanism`, `topic`, `markers_topic` (the
    configured one, else `<prefix>._data_avalanche_markers`), `transactional_id`
    (`data-avalanche-<id>`), `encoding`, `schemas`, `compression`, `tombstones`,
    `max_message_bytes`, `create_topics`, `partitions`, `replication_factor`, `registry`
    (`{url, subject_strategy}` or null), `state`.
  - **The sources:**
    - a Kafka source: `brokers`, `security_protocol`, `sasl_mechanism`, `topic`, `prefix`,
      `group` (the `group_id` when `commit_offsets`, else null), `envelope`, `encoding`,
      `offset_reset_action`, `registry`;
    - PostgreSQL: `publication`, `slot`, `ssl_mode`;
    - MySQL: `replication_type`, `server_id`, `ssl_mode`.
  - **Never in them:**
    - a user, password, `credentials_file` or TLS material;
    - `client.properties` or `topic_config`.
  - **`shown_url(raw)`:** `scheme://host[:port]path`. A URL without a host is `scheme:`, and an
    unparsable one is cut at its first `@`, `?` or `#`.
- **The console's texts** (verbatim; the tests match them):
  - **The routes:**
    - a Kafka source: `Kafka <prefix or topic>@<first broker>`, or `Kafka` without facts;
    - a Kafka sink: `Kafka <first broker> <topic template with {prefix} filled>`;
    - an object store: `files <bucket/prefix> (<encoding>)`, or long, `Object store <location
      without its trailing /> (<encoding>)`.
  - **The source lines:**
    - `WAL status`: `lost` reads "lost: the slot is invalidated, the pipeline must start afresh"
      (red); `unreserved` is orange; `Restart LSN`.
    - `Server`: "MySQL · server id 7" or "MariaDB · …"; `GTID mode` (MySQL only).
    - `Row image`: "<image>: FULL is required", red unless `FULL`.
    - Kafka: `Cluster`, `Brokers`, `Group` (none: "none: offsets are kept in the pipeline's
      state only"), `Registry`.
    - Each topic: "<n> partition(s) · lag <n>" or "· not read yet". A held-back partition adds
      "· an open transaction holds back p0, …", orange.
  - **The sink lines:**
    - Kafka: `Brokers`, `Topics` ("<template> · changelog|upsert · <encoding>, <compression>"),
      `Markers`, `Transactional id`, `Creates topics` ("6 partitions × 3 replicas"), `Registry`
      ("· reached 4 s ago", or "· failed <ago>: <error>", orange).
    - Kafka's live figures: `Transactions` ("<n> committed · <n> aborted", orange when any
      aborted); `Fenced` (red) or `Last failure` (orange): "<ago>: <error>".
    - Delta and the object store: `Location`, `Write mode`. The object store adds `Files`,
      `Layout`, `Marker` and `Last file` ("none since the worker started", or "<url> · <ago>");
      Delta adds `Partitioned` ("no table") and `Checkpoint` ("every N commits").
    - Every sink ends with `State`.
  - **A table's facts:** `Topic`; `Partitions` ("p0 0–7 · p1 2–40", or "none: the topic is gone",
    red); `Messages` ("up to <compact n> (offsets)"); `Cleanup policy` (a mirror's not compact:
    "<policy>: an upsert topic is compacted", orange); `Subject` ("<s> · version <n>"). The
    object store's are `Newest file` ("none yet") and `Today` ("<dt> · <n> files[, <bytes>]").
  - **"Version" in each sink's words** (`SinkWords.version`): `version` (Delta), `file sequence`
    (the object store), `marker sequence` (Kafka). The tables' column heading is `Delta v`, or
    else `Version` or `Sequence`.
- **Gates** (before each commit):
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo clippy --workspace --all-targets --no-default-features -- -D warnings`;
  - `cargo test --workspace`.
  - Per task:
    - Task 1: `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-kafka -p
      data-avalanche-sink-kafka -p data-avalanche-sink-object`.
    - Task 2: `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-mysql --test mysql`, on
      MySQL 9.7 and on MariaDB (`DATA_AVALANCHE_MYSQL`).
    - Tasks 1–2: `DATA_AVALANCHE_BLESS=1 cargo test -p data-avalanche-api openapi`, then
      `cargo xtask docs`, with the rewritten `openapi.json` and the two generated docs pages
      committed.
    - Task 3: `npm run check`, `npm test` and `npm run build` in `ui/`.
    - Task 4: `npm run build` in `docs/`.
  - One commit per task, plus the plan and spec commits.
- **Containers.** Never run `docker compose` from a worktree. The tests use the shared project's
  running containers.
- **The branch builds in a target directory of its own.**

## Review Focus

1. **No credentials in the config facts.** A Kafka sink with SASL and a registry user and
   password: none of them appears in `sink.detail`, and neither does a `client.properties` value.
   Pinned: `a_kafka_sink_s_facts_hold_no_credentials` (the facts' text holds no secret) and
   `a_url_is_shown_without_userinfo_query_or_fragment`.
2. **A node before 1.5.0 in the cluster.** A list or a page read from it has no `detail`, no
   `sink` in `/live`, and no `delta.detail`. The console then falls back:
   - the route as before (`Kafka shop`, `files lake/x`, or `Kafka` for a Kafka source);
   - no Sink panel, no Topic or Folder column, no table panel.

   Pinned: the `route` and `tableSink` tests' fallbacks, and `sinkLines({ …detail: undefined })`
   is `[]`.
3. **A heartbeat does no sink I/O.** `detail()` is synchronous and reads a mutex. A table's facts
   (the listings, the admin calls, the registry) are read only on the table route's request and
   kept for 30 s, as before. Pinned by the signature; `facts_are_kept_for_their_while` stands.
4. **A topic gone, or a registry that doesn't answer.** A deleted topic reads "none: the topic is
   gone" (red), with no cleanup policy. A failing subject read leaves the subject out, not the
   page. Pinned: `topic_page`'s empty case through the view test; `value_subject` returns `None`
   on error.
5. **An object-store table whose newest day isn't today.** Today reads 0 files. A file of today's
   events is the newest file and counted. Pinned:
   `a_table_s_facts_name_its_newest_file_and_the_sink_its_last` (an older day's file written last
   isn't the newest; then a file of today's events is newest and counted).

## Decisions and rulings

- **D-M21e.1 — The sink's live status is its memory (Oleksii, 2026-12-27, as recommended).**
  `Sink::detail()` has no I/O, and the session reads it at each heartbeat beside the source's
  detail.
  - The figures are the worker's since it started. A failover starts them again.
  - Delta keeps none: its tables' version and last commit are the worker's table figures already.
- **D-M21e.2 — The mockups (Oleksii, 2026-12-27, as recommended).** The plan updates mockups 05
  (Source and Sink columns), 06 (the Source panel's new lines, a Sink panel, a Folder column, and a
  Kafka pipeline's panels) and 07 (a Kafka table's panel). They are approved with the plan.
- **D-M21e.3 — A topic's messages are an offset span, labelled (Oleksii, 2026-12-27, as
  recommended).** "up to N (offsets)": a transaction's commit marker, and an aborted message, each
  take an offset, so the span bounds the messages from above. Reading the messages to count them
  is out.
- **D-M21e.4 — The config facts are the API's (Claude).** They are built from the resolved config,
  so any node answers with no sink built.
  - `shown_url` is the API's own: the API crate doesn't depend on `data-avalanche-kafka`, which
    brings librdkafka.
  - The config already refuses a registry URL with userinfo (V-157); `shown_url` is defence in
    depth.
- **D-M21e.5 — What Kafka counts (Claude).** Every transaction counts, a marker-only one too. The
  number is the producer's work, not the appends; the table's marker sequence is the appends.
  - A failure counts once, as aborted, with its reason. A fence is marked `fenced` and reads red.
  - The registry's line is its last answer, so a recovered registry reads "reached".
- **D-M21e.6 — The object store's two "last files" (Claude).**
  - The Sink panel's is the last file this sink wrote (its URL), from memory.
  - A table's is the newest day's last file by name, from a listing. A late event of an older day
    writes to that day's folder, so it isn't the newest.
  - Today's files are counted only from today's folder, which costs a third listing only when a
    later day exists.
- **D-M21e.7 — The table's subject (Claude).**
  - `topic`: `<topic>-value`.
  - `record`: none. The record's name is the writer's, and the reader doesn't know it.
  - `topic_record`: the one non-key `<topic>-…` subject, else none.
  - The reader builds a registry client for this; reading it doesn't register anything.
- **D-M21e.8 — The routes and the lists (Claude).**
  - A Kafka sink's route names its first broker and its topic template, with `{prefix}` filled
    (`{schema}` and `{table}` stay).
  - The object store's route adds its encoding.
  - A Kafka source's route reads `<prefix>@<broker>`.
  - The pipelines list splits the route into Source and Sink columns.
  - A pipeline's tables gain a Topic column (Kafka) or a Folder column (others), derived in the
    page from the template. `tableSink` fills `{schema}` with a bare MySQL table's database.
- **D-M21e.9 — The source's facts (Claude).**
  - PostgreSQL: `WAL status` and `Restart LSN` are shown only when the slot exists.
  - MySQL: one query gives the expiry, the row image, the server id and (MySQL only) `gtid_mode`.
    A row image other than `FULL` reads red: the preflight refuses it at the start, so it can only
    be a change made since.
  - Kafka: a partition whose last stable offset is behind its high watermark reads orange. A
    single read can't tell a hung transaction from one in flight.
  - The Kafka source's config facts (brokers, registry) are merged into its lines; the live
    detail has the rest.
- **D-M21e.10 — The Overview names a Kafka source (Claude, found in the spike).**
  `overview/derive.ts`' `ENGINES` lacked `kafka` since M21b, so a Kafka pipeline's row named no
  engine. It gains `kafka: 'Kafka'`.
- **D-M21e.11 — The spec patches (Claude, for approval).** The three API rows describe the routes'
  content, so each gains what M21e adds (S-M21e.1–3).

## Spec patches (for approval; applied in the spec commit after the plan's)

`doc/specs/System-Overview.md`, the management API table. Each old text occurs once (V8).

- **S-M21e.1 — "Pipelines status".** The cell
  > `desired_state`, `actual_state`, its `lag_target`, positions, per-table status (…

  becomes
  > `desired_state`, `actual_state`, its `lag_target`, positions, per-table status, its source and
  > sink with what their config says of them (`detail`, by type, built by any node from the
  > resolved config: brokers, topics, the registry, locations and encodings, the state's location;
  > never a user, password, key or free-form client property) (…
- **S-M21e.2 — "Pipeline live figures".** The text
  > the source's detail, read every heartbeat (PostgreSQL: the slot, the WAL it holds against
  > `max_slot_wal_keep_size`, its confirmed position, the publication; MySQL/MariaDB: the server's
  > position and binlog expiry);

  becomes
  > the source's detail, read every heartbeat (PostgreSQL: the slot, the WAL it holds against
  > `max_slot_wal_keep_size`, its WAL status, its restart and confirmed positions, the publication;
  > MySQL/MariaDB: the server's position and binlog expiry, its flavour, server id, `gtid_mode`
  > (MySQL) and `binlog_row_image`; Kafka: the cluster, the consumer group and each partition's
  > position, watermarks, last stable offset and lag); the sink's own figures, from its memory, no
  > I/O (Kafka: the transactions committed and aborted since the worker started, the last failure
  > or fence, the registry's last answer; the object store: its last file; Delta: none);
- **S-M21e.3 — "Table detail".** The text
  > the Delta table's location, version, files, bytes and rows (read on request by the node asked,
  > kept 30 s), its columns at the source against Delta's

  becomes
  > the sink table's location, version, files, bytes and rows, and its facts in the sink's own
  > terms (a topic's partitions with their low and high offsets, its offset span, `cleanup.policy`,
  > the registry's subject and latest version; an object store's newest file and today's files and
  > bytes) (read on request by the node asked, kept 30 s), its columns at the source against the
  > sink's

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-core/{Cargo.toml,src/sink.rs,src/lib.rs}` | 1 | the types, `Sink::detail`; `jiff` |
| `crates/data-avalanche-testkit/src/memory_sink.rs` | 1 | `detail: None`; `set_detail`, `detail()` |
| `crates/data-avalanche-sink-delta/src/sink.rs` | 1 | `detail: None` |
| `crates/data-avalanche-sink-object/{Cargo.toml,src/sink.rs,src/tests.rs}` | 1 | `last_file`, `files_of`, `detail()`; the test |
| `crates/data-avalanche-kafka/src/registry.rs` | 1 | `latest_version`, `subjects`, `Fetched.version`; the test |
| `crates/data-avalanche-sink-kafka/{Cargo.toml,src/sink.rs,src/tests.rs,src/tests/avro.rs}` | 1 | the counters, `topic_page`, `value_subject`, `detail()`; the asserts |
| `crates/data-avalanche-pipeline/src/{status.rs,session.rs}` | 1, 2 | `WorkerStatus.sink`, read at each heartbeat; `MySqlDetail`'s fields in a test |
| `crates/data-avalanche-api/src/{live.rs,tables.rs,lib.rs}`, `openapi.json` | 1 | `sink.detail`, `delta.detail`; the summaries |
| `docs/public/openapi.json`, `docs/src/content/docs/reference/api.md` | 1, 2 | regenerated (`cargo xtask docs`) |
| `crates/data-avalanche-core/src/source.rs` | 2 | `MySqlDetail`'s four fields; its test |
| `crates/data-avalanche-source-mysql/{src/start.rs,tests/mysql/start.rs}` | 2 | the query; the IT's asserts |
| `crates/data-avalanche-cluster/src/controller.rs` | 2 | a test's `MySqlDetail` |
| `crates/data-avalanche-api/src/{facts.rs (new),pipelines.rs,lib.rs}`, `openapi.json` | 2 | the config facts; `summary()`; the tests |
| `ui/src/model/{types.ts,facts.ts,facts.test.ts,sinks.ts}` | 3 | the types; the routes and `tableSink`; `SinkWords.version` |
| `ui/src/pipelines/{detail.ts,detail.test.ts,fixtures.ts,rows.ts,rows.test.ts,List.svelte,List.test.ts,Pipeline.svelte,Pipeline.test.ts}` | 3 | the lines; the columns; the Sink panel |
| `ui/src/tables/{view.ts,view.test.ts,Table.svelte,Table.test.ts}` | 3 | `sinkFacts`; the panel; the sink's word for version |
| `ui/src/overview/derive.ts` | 3 | `ENGINES.kafka` |
| `doc/v1.1/mockups/{05-pipelines,06-pipeline,07-tables}.html` | 3 | D-M21e.2 |
| `doc/research/Admin_Console.md`, `docs/src/content/docs/deployment/console.md` | 4 | §4.7; the pages' paragraphs |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md` | 4 | the records |
| `doc/v1.5/README.md` | plan | M21d merged; the M21e row |
| `doc/specs/System-Overview.md` | spec | S-M21e.1–3, after approval |

## Verification (where the code came from)

Replayed on 2026-12-27 in a scratch worktree detached at `origin/main` (`21f17f4`). Nothing was
pushed. All four tasks together changed 51 files, one of them new, saved in
`/private/tmp/claude-501/s/285969122695/scratchpad/m21e-verify.patch`. The test containers were
the shared project's.

- **V1, the sinks:**
  - **The object store:** the `sink-object` tests 29/29.
    `a_table_s_facts_name_its_newest_file_and_the_sink_its_last` passed: an older day written
    last isn't the newest, and a file of today's events is newest and counted. It failed first
    on the missing `detail`.
  - **Kafka, against the broker:**
    - `an_append_is_its_events_and_its_marker_in_one_transaction`: one partition, `offset_span`
      7 (5 messages and 2 commit markers), `cleanup.policy` `delete`, `committed` 2 (the
      creation and the append), a reader's detail `None`.
    - The fence test: `(committed, aborted) == (2, 1)`, `fenced`.
    - `an_avro_table_s_messages_carry_the_ids…`: the subject `<topic>-value`, version 2, and the
      registry reached.
    - The `committed` count was 1 in the first draft and 2 measured, which is how D-M21e.5 was
      found.
  - **The registry:** `a_subject_s_latest_version_and_the_subjects_are_read` passed.
- **V2, the heartbeat:** `the_retained_wal_is_reported_and_bounded` passed: a memory sink's
  `set_detail` reaches `WorkerStatus.sink`. `/live`'s test answers `sink.detail`: a Kafka detail
  with 12 committed, 1 aborted and a fenced failure.
- **V3, MySQL:** `the_detail_shows_the_head_and_the_binlog_expiry` passed against `mysql-97` with
  `server` `mysql`, `binlog_row_image` `FULL`, the server id, and `gtid_mode` as
  `@@GLOBAL.gtid_mode`. MariaDB is Task 2's gate: the spike's run was MySQL only.
- **V4, the config facts:** the `facts` tests 6/6. The first drafts failed on the V-rules (V-006,
  V-145, V-149, V-157, V-164), and the fixtures were fixed to valid configs. The two summary tests
  were updated to the `detail` objects, and the API's tests passed 255/255. `openapi.json` was
  blessed (3 summaries).
- **V5, the console:** `npm run check` was clean (436 files). `npm test` passed, 54 files and 425
  tests. Four existing tests failed first, as each change meant them to:
  - the split route;
  - `Sequence`;
  - the WAL lines;
  - `file sequence`.

  `npm run build` passed.
- **V6, the docs:** `npm run build` in `docs/` built 35 pages.
- **V7, the gates:** `cargo fmt --all --check` and the three clippy runs (the workspace, the
  E2E's `e2e-hooks`, `--no-default-features`) were clean. The first clippy run found the MySQL
  row's `type_complexity`, so the row is a `BinlogSettings` alias. `cargo test --workspace`:
  2,453 passed, 0 failed. `cargo xtask docs` rewrote the API reference and its `openapi.json`.
- **V8, the spec patches:** the script applied S-M21e.1–3 to a copy of `System-Overview.md`, each
  old text found once.

## Tasks

### Task 1: The sink's live figures and a table's sink facts

**Files:** the Task 1 rows of the file map.

**Interfaces:**
- Consumes:
  - `Sink::facts`, and `TableFacts` and its constructors in `sink-delta`, `sink-object`,
    `sink-kafka` and the testkit;
  - `KafkaSink::{transact, register, marker_of, cleanup_policy, admin}`, `blocking`,
    `CALL_TIMEOUT`;
  - `ObjectSink::{put, marker_doc}`, `table_dir`, `join`;
  - `Session::heartbeat`, `report_progress`;
  - `live::answer`, `tables::get`.
- Produces: the types and `Sink::detail` (Global Constraints); `WorkerStatus.sink`; `/live`'s
  `sink: {detail}` (null without a worker); the table route's `delta.detail`. Task 3 reads all
  three.

- [ ] **Step 1: Write the failing tests.**
  - **`sink-object`, `a_table_s_facts_name_its_newest_file_and_the_sink_its_last`:**
    - A new sink's detail is `ObjectStore(ObjectSinkDetail::default())`.
    - After appends at days 2023-12-08 and 2023-12-09 (the 09 written first), the table's
      `last_file` is `"dt=2023-12-09/part-00000000000000000001-e0000000001.jsonl"`, `today` is
      `dt=<now>`, and the counts are `(0, 0)`.
    - The sink's `last_file` is
      `"memory:///lake/p/public/items/dt=2023-12-08/part-00000000000000000002-e0000000001.jsonl"`,
      with `last_file_at` set.
    - After an append at today's hour (`(now_s / 86_400 − DAY) × 24`), the table's `last_file` is
      `"<today>/part-00000000000000000003-e0000000001.jsonl"`, `today_files` is 1, and
      `today_bytes` is above 0.
  - **The registry, `a_subject_s_latest_version_and_the_subjects_are_read`** (a fake registry):
    the latest version of a subject, `None` on 404, and the subjects sorted.
  - **`sink-kafka` (the broker):**
    - `an_append_is_its_events_and_its_marker_in_one_transaction` asserts:
      - the facts' `detail`: one partition, low 0, `offset_span == 7`, `cleanup_policy`
        `Some("delete")`, no subject;
      - `s.detail()`: `committed` 2, `aborted` 0, `registry` `None`, `transactional_id`
        `data-avalanche-<prefix>`;
      - a sink built again: `committed` 1 after its creation;
      - a reader's `detail()`: `None`.
    - The fence test asserts `(committed, aborted) == (2, 1)` and `last_failure.fenced`.
    - `tests/avro.rs`, `an_avro_table_s_messages_carry_the_ids…`: a reader's facts give the
      subject `<topic>-value`, version 2; the writer's `registry` is `Some`, with no error.
  - **The pipeline, `the_retained_wal_is_reported_and_bounded`:** the worker's memory sink
    `set_detail(Some(ObjectStore {last_file: Some("s3://lake/p/public/a/dt=2026-12-27/part-1-e1.jsonl"), …}))`,
    and the status's `sink` comes to equal it.
  - **The API's `/live` test:** the worker's `sink` is a Kafka detail (12, 1, a fenced failure),
    and `v["sink"]["detail"]` has `sink: "kafka"`, `committed: 12`, `last_failure.fenced: true`.
- [ ] **Step 2: Run them to see them fail.** `detail` and `TableSinkFacts` don't exist, so the
  crates don't compile.
- [ ] **Step 3: Implement** to the Global Constraints:
  - **The sinks' memory:** the object sink sets `last_file` after a successful `put`; the Kafka
    sink keeps `detail: Mutex<KafkaSinkDetail>`, with `failed` and `reached`.
  - **The facts' `detail`:** `files_of` and `topic_page`, the latter with `value_subject`.
  - **`detail()`** on both sinks and the memory sink.
  - **The session:** `heartbeat` sets `st.sink = self.core.sink.detail()` before
    `report_progress`.
  - **The API:** `live::answer` gives `"sink": w.map(|w| json!({"detail": w.sink}))`;
    `tables::get` adds `"detail": f.detail`.
  - **The route summaries** (`lib.rs`):
    - `/live`: "…source detail, the sink's own figures (`sink.detail`: a Kafka sink's
      transactions, an object store's last file), and each table's state…".
    - The table route: "…the sink table's facts (`delta`, for every sink type, with `detail` in
      the sink's own terms: a topic's partitions and offsets, an object store's files of today;
      read on request, kept 30 s)…".

    Bless `openapi.json`.
- [ ] **Step 4: Run them to see them pass,** then the gates, then Task 1's ITs with the broker.
- [ ] **Step 5: Commit.** `feat(core, sinks, api): the sink's live figures and a table's facts in its sink's terms (DA-API-25)`.

### Task 2: The config facts and MySQL's detail

**Files:** the Task 2 rows of the file map.

**Interfaces:**
- Consumes:
  - `Pipeline`, `Sink`, `Source`, `StateLocation`, `Cloud`, `KAFKA_MARKERS_SUFFIX`, the config
    enums' `as_str()`;
  - `pipelines::{summary, list, get}`;
  - `MySqlSource::{detail, position_now, flavour}`, `conn.command`.
- Produces: `facts::{sink, source, state_location, shown_url}` (crate-private); `source.detail`
  and `sink.detail` in both pipeline routes; `MySqlDetail`'s fields. Task 3 reads them.

- [ ] **Step 1: Write the failing tests.**
  - **`api/src/facts.rs`' tests** run against `load_str` configs on `cloud: google`, with
    `globals.state.bucket: cluster`.
    - `a_delta_sink_s_facts_are_its_root_and_its_co_located_state`: `location`
      `gs://lake/cdc/shop/`, `checkpoint_interval` 10, `state`
      `gs://lake/cdc/shop/.pipeline-state/`; the source's `publication` and `slot`.
    - `an_object_sink_s_facts_name_its_encoding_and_layout`: a pipeline `state: {bucket:
      app-state, prefix: da}`, so `state` is `gs://app-state/da/`; also `jsonl` and `zstd`.
    - `a_kafka_sink_s_facts_hold_no_credentials`: SASL `scram-sha-512` with the password
      `sasl-secret`, and the registry `https://registry:8081/x` with user `ru` and password
      `reg-secret`. Asserts:
      - `brokers`;
      - the markers topic `shop._data_avalanche_markers`;
      - `transactional_id` `data-avalanche-p`;
      - the registry `{url: "https://registry:8081/x", subject_strategy: "topic"}`;
      - no `location`;
      - the text holds none of `sasl-secret`, `reg-secret`, `"su"` and `"ru"`.
    - `a_kafka_source_s_facts_name_its_group_only_when_it_commits`: `group`
      `data-avalanche.p`, else null; `envelope` `debezium`.
    - `a_url_is_shown_without_userinfo_query_or_fragment`: `http://a:b@h:1/p?q=1#f` becomes
      `http://h:1/p`, and `not a url@secret` becomes `not a url`.
  - **`pipelines.rs`:** the two summary tests expect `detail` in `source`
    (`{publication: "orders_pub", slot: "orders_slot", ssl_mode: "require"}`) and in `sink`
    (`{location: "s3://lake/shop/", checkpoint_interval: 20, partitioned: [], state:
    "s3://lake/shop/.pipeline-state/"}`).
  - **`core/src/source.rs`:** the serialization test asserts the four fields.
  - **The MySQL IT, `the_detail_shows_the_head_and_the_binlog_expiry`:**
    - `server` is `mysql`, or `mariadb` on a MariaDB server;
    - `binlog_row_image` is `Some("FULL")`;
    - `server_id` is `Some(@@GLOBAL.server_id)`;
    - `gtid_mode` is `@@GLOBAL.gtid_mode`, or `None` on MariaDB.
- [ ] **Step 2: Run them to see them fail.** `facts` doesn't exist, and `MySqlDetail` lacks the
  fields.
- [ ] **Step 3: Implement.**
  - **`facts.rs`**, to the Global Constraints; `mod facts;` in `lib.rs`.
  - **`summary(p, r, members, cloud: Cloud)`:**
    - adds `source.detail` and `sink.detail`;
    - `list` passes `config.globals.cloud`;
    - `get` reads `node.coordinator.config().await.globals.cloud`.
  - **MySQL's `detail()`:**
    - reads the flavour;
    - runs one query, `SELECT @@GLOBAL.binlog_expire_logs_seconds, @@GLOBAL.binlog_row_image,
      @@GLOBAL.server_id, {@@GLOBAL.gtid_mode | NULL}`, into `Option<BinlogSettings>` (a type
      alias of the four `Option`s);
    - an expiry of 0 is `None`.
  - **The other constructors:** the cluster's and the pipeline's test `MySqlDetail`s gain the
    fields.
  - **The `/v1/pipelines` summary:** "…and its source and sink with what their config says of
    them (`detail`, no credentials)". Bless `openapi.json`.
- [ ] **Step 4: Run them to see them pass,** then the gates, then the MySQL IT on MySQL 9.7 and
  on MariaDB.
- [ ] **Step 5: Commit.** `feat(api, source-mysql): the config's facts of a pipeline's source and sink; MySQL's server, GTID mode and row image (DA-API-25)`.

### Task 3: The console — the Sink panel, the routes, the lists, a table's sink facts

**Files:** the Task 3 rows of the file map (`ui/`, the mockups).

**Interfaces:**
- Consumes: Tasks 1–2's JSON:
  - `PipelineItem.source.detail` and `.sink.detail`;
  - `Figures.sink.detail`;
  - `TableDetail.delta.detail`;
  - `SourceDetail`'s `wal_status`, `restart_lsn` and the MySQL and Kafka fields.
- Produces:
  - **The types:** `SourceFacts`, `SinkFacts`, `RegistryFacts`, `SinkIncident`, `SinkDetail`,
    `TableSinkFacts`, `KafkaTopicDetail`.
  - **The model** (`model/facts.ts`):
    - `sourceRoute(s: SourceAt, long?) -> string`;
    - `sinkRoute(s: SinkAt, long?) -> string`;
    - `route(p, long?)`, which joins them with ` → `;
    - `tableSink(p, table) -> string | null`.
  - **The words:** `SinkWords.version`.
  - **The pipeline's page** (`pipelines/detail.ts`):
    - `sourceLines(fig, t?, facts?: SourceFacts)`;
    - `sinkLines(sink: SinkAt, fig, now) -> SourceLine[]`;
    - `TableLine.sink`.
  - **The list:** `ListRow.from` and `.to`, which replace `.route`.
  - **The table's page:** `FactLine` and `sinkFacts(d: TableDetail, mode: WriteMode) -> FactLine[]`
    (`tables/view.ts`).

- [ ] **Step 1: Write the failing tests** (the texts are the Global Constraints').
  - **`model/facts.test.ts`, "names a Kafka source by its prefix at its first broker, and a sink
    by its facts":**
    - The routes:
      - `Kafka dbz@k1:9092 → Δ lake/orders-pg`, and `Kafka → …` without facts;
      - long, `PostgreSQL … → Kafka k1:9092 shop.{schema}.{table}`;
      - `files lake/orders-pg (parquet)`; long, `Object store s3://lake/orders-pg (parquet)`.
    - `tableSink`: `shop.public.orders`, `public/orders`, `billing/invoices` (a bare MySQL table),
      and `null` without facts.
  - **`pipelines/detail.test.ts`:**
    - PostgreSQL's lines:
      - WAL status `reserved` with the restart LSN `3/A41C0000`;
      - `unreserved` orange;
      - `lost` red, with its text;
      - no slot: no WAL lines.
    - MySQL's lines (`Server`, `GTID mode`, `Row image`) and MariaDB's (no GTID mode;
      `MINIMAL: FULL is required`, red).
    - The Kafka source's lines: three topics, one held back (orange), one not read yet.
    - `sinkLines`:
      - Kafka with a fenced failure: `Transactions` "1200 committed · 1 aborted", orange;
        `Fenced` "2 min ago: …", red;
      - the object store with its last file;
      - Delta;
      - `[]` without facts.
  - **`tables/view.test.ts`, `sinkFacts`:**
    - a topic: two partitions, its cleanup policy and subject;
    - a mirror's `delete` orange;
    - a topic gone: red, no policy;
    - an object store's newest file and today;
    - `[]` for Delta.
  - **The header:** `file sequence 2210` for the object store.
  - **The components:**
    - `Pipeline.test.ts`: the Sink panel (`Sink · Object store`, its `dt`s) between Source and
      Snapshot, and a `Folder` column with `public/refunds`; an object-store pipeline's heading
      is `Sequence`.
    - `Table.test.ts`: a Kafka table's `In Kafka` panel, its `dd`s with their tones, and
      `marker sequence` in the header; none for Delta.
    - `List.test.ts`: the first row's cells hold `PG orders@pg-prod-replica` and
      `Δ lake/orders-pg`.
  - **The fixtures:** the PostgreSQL slot gains `restart_lsn: 'pg:3/A41C0000'` and `wal_status:
    'reserved'`.
- [ ] **Step 2: Run them to see them fail:** `npm test` in `ui/`.
- [ ] **Step 3: Implement.**
  - **The types:** `types.ts`. `SourceAt.type` gains `kafka`, and `host` and `db` become
    nullable.
  - **`facts.ts`:** the routes and `tableSink`; `sinks.ts`: `version`.
  - **The lines and tables:** `detail.ts`'s lines and `TableLine.sink`; `rows.ts`' `from` and
    `to`.
  - **`List.svelte`:**
    - Source and Sink headings;
    - the empty row's `colspan` is `headings.length + (can ? 1 : 0)`.
  - **`Pipeline.svelte`:**
    - the Sink panel (`Sink · <name>`) after Source, shown when `sinkLines` isn't empty;
    - "No worker runs it now: the sink's own figures come from the node that runs it." when no
      worker runs a non-Delta sink;
    - the Topic or Folder column when a table has a `sink`.
  - **`Table.svelte`:**
    - the `In <sink>` panel before the charts, from `sinkFacts(d, modeOf(at ?? {type}))`;
    - the panel's `dl` styles.
  - **`derive.ts`:** `kafka: 'Kafka'`.
  - **The mockups**, by D-M21e.2:
    - 05: Source and Sink columns, the payments row writing Kafka;
    - 06: `WAL status` and `Restart LSN`, `Sink · Delta`, the Folder column, and a mockup
      "orders-kafka: a Kafka source into a Kafka sink";
    - 07: a mockup of a Kafka table's page.
- [ ] **Step 4: Run them to see them pass:** `npm run check`, `npm test`, `npm run build`.
- [ ] **Step 5: Commit.** `feat(ui): the Sink panel, routes that say where the data goes, the lists' sink columns, a table's sink facts (DA-API-25)`.

### Task 4: The records and the docs

**Files:** `doc/research/Admin_Console.md`, `docs/src/content/docs/deployment/console.md`,
`doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md`, this plan.

- [ ] **Step 1:** `Admin_Console.md` gains §4.7 "The sink's and source's facts as M21e builds them
  (1.5.0)", with the config facts, the sink's live figures, a table's sink facts and the pages,
  as built. Update `updated:` and add `v1.5` to the tags.
- [ ] **Step 2:** the docs site's console page:
  - the pipelines list's Source and Sink columns;
  - the pipeline page's paragraph: the route, the Topic or Folder column, `Sequence`, the new
    source lines, the sink's config and figures;
  - a paragraph on a Kafka or object-store table's panel.

  `npm run build` in `docs/`.
- [ ] **Step 3:** the gap tracker:
  - §114 "1.5.0 M21e: the console's sink and source facts (2026-12-27)";
  - DA-API-25 ✅ (§108.1: Tasks 1–3, S-M21e.1–3);
  - the dashboard's line, the counts' entry and `updated:`.
- [ ] **Step 4:** the v1.5 index's M21e row: the plan as executed.
- [ ] **Step 5: Commit** `research: the console's sink and source facts — Admin_Console §4.7; gap: v1 §114 — M21e`.
  No `[skip ci]`: it may be the head of a PR with code.

## Deviations found during execution

- **Task 2's RED** was taken from the spike (V3, V4): the branch had no separate RED run.
- **The environment's failures** (each passes where its material is): mysql-97's four `tls::*`
  tests in Task 2, and in Task 1 sink-kafka's `each_security_protocol_commits` and sink-object's
  `scenarios_on_azurite`. A worktree has no `test-infra/.tls/` material and no Azurite.
- **MariaDB** (Task 2's gate): the MySQL source's ITs on `mariadb-123` 63/63 (on `mysql-97` 59,
  and the four `tls::*` above).
- **Iceberg's `{ location }`** in the config facts stays (ruling in the whole-branch review): the
  match needs an arm, it is harmless, and an Iceberg pipeline is refused at start.
- **The whole-branch review's fix wave 1:**
  - **I1:** a table's sink facts beyond its marker are best-effort, within their own 5 s
    deadline: Kafka's offsets first (each watermark call waits what is left), then
    `cleanup.policy` and the subject at once (`tokio::join!`); the object store's listing under
    the same bound. A figure not read in time is left out with a `warn!`; the location and the
    version are the marker's, always.
  - **I2:** "reached" is the registry client's last answer, not a kept id's registration.
  - **I3, T1a:** the Global Constraints line above is corrected: a timeout's abort isn't a fence,
    and a failed `begin_transaction` isn't an abort.
  - **M1:** only `UnknownTopicOrPartition` means a topic is gone; another metadata error leaves
    the topic's figures out.
  - **M2:** `kafka_transactional_id` is core's, called by the sink's config and the API; the
    API's state location is the storage crate's `colocated_state` / `explicit_state`.
  - **M3:** the Folder column escapes names as `escape_table_segment` does (`ui` `tableSegment`).
  - **M4:** the object store counts only the files of a sequence up to the marker's, and of the
    files that share a sequence the highest epoch's (as a reader keeps them).
  - **M6, T1f:** the `Cargo.toml` order (sink-kafka's unused `jiff` dropped; sink-object gains
    `tokio` and `tracing`), one topic lookup (`topic_in`) for `exists` and the facts, wording.
  - **T1b, T1c, T2b, T2c:** tests of the topic-record subject, a gone topic, a registry
    failure recorded, a host-less URL, Delta's partitioned tables, the object store's layout.
  - **T3a–T3g, T4a–T4c:** singular counts, the Sink panel's note after the first read, long
    values wrapped, mockup 05's colspan, Iceberg's own lines, "no partitions", an unknown mode's
    cleanup policy, and the docs' wording.
  - **Wave 2 (the re-review's minors):**
    - **W2-1:** the object store's facts keep, per sequence, only the highest epoch's file (as a
      reader does), then count (`one_per_sequence`); Admin_Console §4.7 and M4 say so. The
      facts' stray-file tests now put their files under the store's real root (wave 1's put them
      outside it, so that test proved nothing).
    - **W2-2:** the decisions are small functions with unit tests: `is_fence` (I3),
      `aborted_count` (T1a), `topic_meta` (M1).
    - **W2-3:** the Source panel's "No worker runs it now" shows only once the figures are read.
    - **W2-4:** `KAFKA_MARKERS_SUFFIX` is core's; the config's and the sink's old names
      re-export it.

## After the last task

Pause (CLAUDE.md). When Oleksii asks: the whole-branch review and its fix waves, then push and
open the PR `1.5.0 M21e: the console's sink and source facts`. M21f (the documentation audit)
comes next.

## Carried

- **Past 1.5.0:**
  - a table's sink facts for Iceberg (v2);
  - Kafka's facts per broker (rack, leader, ISR): the topic's partitions only;
  - a hung-transaction alarm (KS-P8) over a duration, not a single read;
  - the Sink panel's figures kept across a failover;
  - the table route's read budget: `marker_of` can take up to `CALL_TIMEOUT` (30 s), past the
    API's 10 s wait (before M21e too).
- **To M21f:** the console page's texts and the generated API reference, against the build.
