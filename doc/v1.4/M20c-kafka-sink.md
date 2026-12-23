---
updated: 2026-12-23
domain: Sink
tags: [v1.4, implementation-plan, m20c, kafka, debezium, transactions, rdkafka, changelog, config]
resolves: [DA-SINK-17, DA-DEP-7, DA-CFG-11]
---

# M20c — The Kafka Sink — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `sink.type: kafka`. A changelog pipeline writes each table's change events as Debezium
JSON messages (M20b's `debezium` envelope) to the table's topic, `<prefix>.<schema>.<table>`.
Each event lands exactly once: every table's append is one Kafka transaction holding its events
and its marker record, and a newer owner's producer fences the older one's (DA-SINK-17, probes
K1–K5). The bucketless sink comes with it: the pipeline's state goes to `state.bucket` (the rest of
DA-CFG-11). librdkafka is built from source and linked statically, beside rustls (DA-DEP-7).

**Architecture:**
- **One producer per pipeline,** `transactional.id = data-avalanche-<pipeline id>`, idempotent,
  `acks=all`, the Java client's partitioner (`murmur2_random`), so another producer's key lands in
  the same partition as ours.
- **The markers topic,** `<prefix>._data_avalanche_markers`: compacted, one partition, one record
  per table (key `["<schema>","<table>"]`). The record holds what the object-store sink's marker
  document holds: the pipeline, the owner epoch, the append sequence, the position, the pin, the
  snapshot step, the table's topic, key and schema (Arrow IPC, base64). A table exists for the sink
  when its record does.
- **An append** (after the checks every sink's `append` makes, in the trait's order): the cached
  record → the pipeline check → the epoch fence → the changelog guard (`TableChangeLog::after`) →
  the column check → encode (`debezium_json`) → the size check → `begin_transaction` → the events
  to the table's topic, in order → the new record to the markers topic → wait for every delivery →
  `commit_transaction`. The commit is the commit point.
- **The writer starts lazily,** at the first call: it builds the producer, calls
  `init_transactions` (which fences every older producer of the pipeline and aborts its open
  transaction, about 0.6 s, K2), checks or creates the markers topic, then reads it to its end with
  `read_committed` into a cache. The pipeline writes one table at a time (`writer.rs`), so the
  cache is the truth while the producer lives.
- **Any failure after `begin_transaction`** that isn't a fence or a refusal **drops the producer.**
  The next call starts again, and its fresh read of the markers says whether the failed commit
  landed: a lost commit answer becomes `SkippedCovered`, not a duplicate.
- **A reader** (the API's table facts on any node) never builds a producer, which would fence the
  writer: it reads the markers afresh at each call.
- **The source's facts** for the envelope's `source` block (MySQL's `server_id` and binlog base
  name, Q-M20b-1 (B)) come from the source's preflight: `Preflight.origin`, handed over by a new
  defaulted trait method, `Sink::bind_source`, which the worker calls right after the preflight.

**Tech Stack:** Rust 1.100.1. New: `rdkafka` 0.40.0 (`rdkafka-sys` 4.11.1+2.16.0, librdkafka
2.16.0) with `cmake-build`, `tokio`, `zstd`, `libz-static`, `ssl-vendored` (`openssl-src`
400.1.0+4.1.0); `cmake` in the image's builder stage. Crates: new `data-avalanche-sink-kafka`;
`-core`, `-config`, `-pipeline`, `-source-pg`, `-source-mysql`, `-sink-object` (a refactor),
`-testkit`, `-state` and `-cluster` (call sites), the binary (`kafka` feature, default on), `xtask`,
`ui/`, `docs/` (generated pages), `test-infra/`, `deploy/docker/`, `.github/workflows/ci.yml`.
Test broker: `apache/kafka:4.4.0` (KRaft) in `test-infra/compose.yaml`.

**Spec:**
- `doc/specs/Configuration_Specification.md` §9.4, §9.6, §10, §13: **patched**, S-M20c.1–5.
- `doc/specs/Data-Flow.md` Phase 0 (step 4) and Phase 4 (the contract, a Kafka realization):
  **patched**, S-M20c.6–7.
- `doc/specs/System-Overview.md` (Scope, the sink list, the diagram): **patched**, S-M20c.8.
- `doc/specs/Schema_Change_Detection_and_Evolution.md` §7.1: **patched**, S-M20c.9 (a new
  §7.1.4).
- Design records: `doc/research/Sources_and_Sinks_Expansion.md` §5 (the Kafka sink, K-P1–K-P12),
  §11.2 (K1–K7 results), §13 (Q-SS-1, Q-SS-2, Q-SS-11); `doc/research/Type_Mapping.md` Hop 3c ("For
  the sink that produces them"); `prototypes/stream-capability/README.md` (K1–K5, "what it means
  for M20c"); `doc/v1.4/M20b-kafka-probes.md` (Q-M20b-1, D-M20b.3–9).
- Evidence: the verification below (V1–V8).

## Global Constraints

- **Names (the new crate, `data-avalanche-sink-kafka`, every public type re-exported at its
  root):**
  - `KafkaSinkConfig { pipeline_id, prefix, brokers: Vec<String>, security: Security, sasl:
    Option<Sasl>, tls: Tls, tombstones, schemas, compression: Compression, max_message_bytes: u64,
    transaction_timeout: Duration, create_topics, partitions: Option<u32>, replication_factor:
    Option<u32>, topic_config: BTreeMap<String, String>, properties: BTreeMap<String, String> }`;
    `KafkaSinkConfig::new(pipeline_id, prefix, brokers)` with config §9.4.5's defaults;
    `transactional_id()` = `data-avalanche-<pipeline_id>`; `markers_topic()` =
    `<prefix>._data_avalanche_markers`; `client()`, `producer()`, `consumer()` (librdkafka
    `ClientConfig`s). `Sasl` and `Tls` print no secret in `Debug`.
  - `pub const MARKERS_SUFFIX: &str = "_data_avalanche_markers"`; `pub const DEBEZIUM_VERSION:
    &str = "3.8.0.Final"`; `pub const MARKER_VERSION: u32 = 1`; `pub const TOPIC_NAME_MAX: usize =
    249`.
  - `MarkerRecord { version, pipeline, owner_epoch, sequence, position: Option<String>, pin:
    Option<PinDoc>, snapshot: Option<StepDoc>, topic, identifier: Vec<String>, schema: String }`
    (JSON, `deny_unknown_fields`); `marker_key(&TableRef) -> Vec<u8>` (JSON `["<schema>","<table>"]`)
    and `table_of(&[u8]) -> Option<TableRef>`.
  - `KafkaSink::new(KafkaSinkConfig)` (the writer; nothing connects until the first call) and
    `KafkaSink::reader(KafkaSinkConfig)`; `KafkaSink::topic(&TableRef) -> Result<String,
    SinkError>`; `Errors` (the clients' context).
- **Names (elsewhere):**
  - core: `SinkKind::Kafka` (`"kafka"`); `SourceEngine { Postgres, Mysql, Mariadb }`; `SourceOrigin
    { engine, server_id: Option<u64>, binlog_base: Option<String> }`; `Preflight.origin:
    Option<SourceOrigin>`; `Sink::bind_source(&self, &SourceOrigin)` (default: nothing);
    `append.rs`: `check_log_columns(identifier, schema, log)`, `with_fields(schema, fields)`,
    `appended_schema(schema, delta, unit, sink)` (moved from the object-store sink, their texts
    unchanged apart from `unit` and `sink`).
  - MySQL source `server.rs`: `pub fn binlog_base(log_bin_basename: Option<&str>, first_file:
    Option<&str>) -> Option<String>` and `pub fn origin(flavour, server_id, binlog_base) ->
    SourceOrigin`.
  - config: `SinkType::Kafka`; `KafkaSecurity`, `SaslMechanism`, `KafkaCompression`;
    `resolved::Kafka`, `Sasl`, `KafkaTls`; `Sink.bucket: Option<String>` (`None` iff kafka) with
    `Sink::store_bucket(&self) -> &str` (`""` for kafka) for the store-backed call sites;
    `Sink.kafka: Option<Kafka>`.
  - the binary: `wiring::kafka_config(&Pipeline) -> Result<KafkaSinkConfig, String>`; the Cargo
    feature `kafka` (default on).
- **Config defaults (§9.4.5, S-M20c.2):** `security_protocol: plaintext`; `tombstones: true`;
  `schemas: true`; `compression: zstd`; `max_message_bytes: 1MiB`; `transaction_timeout: 60s`;
  `create_topics: true`; `partitions` and `replication_factor`: the broker's; `write_mode`:
  `changelog` for kafka.
- **V-rules:** V-144 (brokers), V-145 (`state.bucket` with kafka), V-146 (no `sink.bucket` with
  kafka), V-147 (the prefix: 1–200 of `[A-Za-z0-9._-]`), V-148 (the enums), V-149 (SASL and TLS
  consistency), V-150 (owned properties), V-151 (bounds: `max_message_bytes` 1 KiB–1 GiB,
  `transaction_timeout` 1 s–15 m, `partitions` and `replication_factor` ≥ 1). V-012, V-083 and
  V-084 gain kafka. `RULES.len()` 137 → 145. The texts are S-M20c.5's, verbatim.
- **librdkafka settings the sink owns** (V-150 refuses them in `properties`, plus every `sasl.*`
  and `ssl.*` key): `bootstrap.servers`, `transactional.id`, `enable.idempotence`, `acks`,
  `partitioner`, `compression.type`, `compression.codec`, `message.max.bytes`,
  `transaction.timeout.ms`, `security.protocol`, `isolation.level`, `enable.auto.commit`,
  `enable.partition.eof`, `group.id`.
- **Error mapping** (D-M20c.5): `Fenced`, `ProducerFenced`, `InvalidProducerEpoch` (the call's
  code, or the producer's fatal error) → `CommitOutcome::Fenced { current_epoch: ours + 1 }`, and
  the writer stays fenced; the same within a transaction older than `transaction_timeout` →
  `Transient`, the producer rebuilt. `MessageSizeTooLarge`, `TopicAuthorizationFailed`,
  `ClusterAuthorizationFailed`, `TransactionalIdAuthorizationFailed`, `UnknownTopicOrPartition`
  → `Permanent` (the table halts `SINK_REJECTED`), after an abort. Everything else → `Transient`,
  the producer dropped. A reason carries the client's last error (V6).
- **The test broker:** `kafka` in `test-infra/compose.yaml`, ports 59092 (PLAINTEXT), 59093
  (SASL_PLAINTEXT), 59094 (SSL, client certificate required), 59095 (SASL_SSL); SASL
  `avalanche`/`avalanche` (PLAIN, SCRAM-SHA-512); throwaway CA and client pair in
  `test-infra/.tls/kafka/`, read by the tests at run time; `auto.create.topics.enable=false`,
  `num.partitions=1`. The broker tests run under `DATA_AVALANCHE_IT`.
- **Gates** (before each commit): `cargo fmt --all --check`; `cargo clippy --workspace
  --all-targets -- -D warnings`; `cargo clippy -p data-avalanche --features e2e-hooks
  --all-targets -- -D warnings`; `cargo test --workspace`. Task 2: `cargo xtask docs`, `npm run
  build` in `docs/`, `npm run check`, `npm test`, `npm run build` in `ui/`. Tasks 3–4:
  `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka` (`test-infra/up.sh` first). Task
  5: the image built and checked (Step 4). One commit per task, plus the plan and spec commits.

## Review Focus

1. **A zombie whose transaction also timed out.** A `Fenced` within a transaction older than
   `transaction_timeout` is taken as the broker's timeout abort (K4 measured both as `Fenced`): the
   producer is rebuilt, and its `init_transactions` would fence the new owner's producer, which
   then reports `Fenced` and re-claims its lease. The lease's renewal deadline is the guard (a
   zombie stops writing before its lease can be taken); the marker's epoch fences the zombie at its
   next append once the new owner has written. Not tested (it needs a lease race); D-M20c.5 says
   why this beats a halt on every slow transaction.
2. **A fenced writer's `ensure_table` and `evolve`.** `evolve` answers `Fenced`; `ensure_table`
   (no outcome type) answers `Transient`, retried until the worker stops for the lease. Pinned:
   `a_newer_producer_fences_the_older_and_a_newer_marker_fences_a_restart`.
3. **A table whose name Kafka can't take** (a space, a non-ASCII letter, a topic over 249
   characters). Debezium replaces such characters with `_`; we halt the table `SINK_REJECTED`
   instead, since two tables would share a topic (D-M20c.3). A default prefix (the pipeline id) is
   checked the same way per table. Pinned:
   `a_topic_name_is_the_prefix_schema_and_table_when_kafka_allows_it`.
4. **A broker that answers before it knows a topic it just created** (V7: `describe_configs` empty,
   the metadata `UNKNOWN_TOPIC_OR_PART`). A missing `cleanup.policy` must never read as `delete`.
   The sink waits for the topic in the metadata after a create and asks again for a policy.
   Pinned by every broker test (they create topics and then read their policy at once).
5. **A rollback to 1.3.** A 1.3 node can't load a config with `sink.type: kafka` (V-091's values),
   so the pipeline doesn't start there; nothing in the state changes shape. The upgrade runbook
   (M20f) says so. Not tested.

## Decisions and rulings

- **D-M20c.1 — One Kafka transaction per table append (Q-M20c-1, decided by Oleksii, 2026-12-23,
  as recommended).** The `Sink` trait stays as it is: per table, one call at a time. A flush's
  tables aren't atomic together (as on every sink); a consumer that needs it reads the markers.
  Rejected: one transaction per flush (a trait change, and one table's halt would abort the
  others', X-P3).
- **D-M20c.2 — The markers topic.** `<prefix>._data_avalanche_markers` (one dot after the prefix,
  a table's topic has two: no collision), compacted, one partition, written to partition 0 in the
  data's transaction (K3). Created with `replication_factor` when set; `topic_config` isn't applied
  to it (a `retention.ms` or a `delete` policy there would lose markers). A markers topic that isn't
  compacted refuses the pipeline's tables (`Permanent`). A table's record is its existence: a
  topic without a record is a table the sink doesn't have yet.
- **D-M20c.3 — Topics.** `<prefix>.<schema>.<table>`, the codec's `debezium_topic` (asserted
  equal); `sink.prefix` is Debezium's `topic.prefix` (`DebeziumSource.name`), defaulting to the
  pipeline id. A name Kafka refuses halts the table (Review Focus 3). Created with the broker's
  partition count and replication factor unless set (`NewTopic(-1, -1)`, V2), with `topic_config`;
  with `create_topics: false` a missing topic halts the table. Topics are never deleted or
  repartitioned by the sink (K-P9).
- **D-M20c.4 — Tombstones on by default (Q-M20c-2, decided by Oleksii, 2026-12-23, as
  recommended),** as Debezium's default. Debezium's JDBC sink failed on MySQL with them (K7): the
  sink's docs (M20f) say to set `tombstones: false` for it.
- **D-M20c.5 — Failures.** As Global Constraints, error mapping. Why each:
  - a fence is fatal for the producer (K2) and the lease decides who writes: the writer stays
    fenced until its worker stops;
  - a fenced producer purges its queue, so a late send fails `PurgeQueue` and only
    `fatal_error()` names the fence (V8);
  - a transaction past its timeout ends `Fenced` too (K4); rebuilding the producer and retrying is
    the cheap path, and its risk is Review Focus 1;
  - every other failure after `begin_transaction` rebuilds the producer: `init_transactions`
    resolves whatever the old one left (an open transaction aborted, a commit in flight
    completed), and the fresh read of the markers then says what landed. One recovery path for
    "the commit's answer was lost", "the process crashed" and "the broker went away";
  - the size check before the transaction compares each message's key and value with
    `max_message_bytes` (the client's limit, K5); the topic's `max.message.bytes` (the broker's,
    after compression) fails at delivery with the same code and the same halt.
- **D-M20c.6 — Null keys on a compacted topic (Q-M20c-3, decided by Oleksii, 2026-12-23, as
  recommended).** A keyless table on a compacted topic halts `SINK_REJECTED`, the reason naming
  `cleanup.policy`, at `ensure_table` and at every append (a topic changed later). A truncate's
  message (null key) isn't produced to a compacted topic: the marker still commits, and a warning
  is logged. Topics we create get the broker's default policy (`delete`).
- **D-M20c.7 — Security (Q-M20c-4, decided by Oleksii, 2026-12-23: "also a TLS broker in
  tests").** `plaintext`, `ssl` (CA, optional client certificate and key, PEM), `sasl_plaintext`
  and `sasl_ssl` with `plain`, `scram-sha-256` or `scram-sha-512`; the SASL credentials through the
  existing credentials grammar (inline with `${VAR}`, or `credentials_file`). The test broker serves
  all four (V5). OAUTHBEARER, AWS MSK IAM and Kerberos wait for K10. Without `tls.ca` the sink sets
  `ssl.ca.location=probe`: the vendored OpenSSL has no default store, so it looks where the
  distributions keep their roots (Task 5 checks it in the image).
- **D-M20c.8 — The source's facts reach the sink at start (Q-M20b-1 (B)).** The MySQL source's
  preflight reads `SELECT @@server_id, @@log_bin_basename`, and when the basename is NULL
  (MariaDB's InnoDB-based binlog, V4) the stem of the first `SHOW BINARY LOGS` file
  (`binlog-004477.ibb` → `binlog`); PostgreSQL's origin carries neither. `Preflight.origin` and the
  defaulted `Sink::bind_source` hand them over; an append without them is `Permanent` (a caller's
  bug: the worker always binds first). On MariaDB's InnoDB binlog, Debezium's `source.file` is
  `binlog.000NNN`, not the server's file name: recorded in `Type_Mapping.md` Hop 3c (Task 4).
- **D-M20c.9 — Mirror waits for M20e.** The sink declares `write_modes {Changelog}` and
  `schema_ops {AddColumn}`; a `write_mode: mirror` Kafka pipeline is refused at start by the
  capability check (§11.2), with no V-rule to lift later. `commit` answers `Permanent`.
- **D-M20c.10 — Schema evolution.** As the object-store sink (the shared `appended_schema`): an
  added column is in later messages (Applied); drop and rename are `Degraded`; any other change
  halts. The table's schema lives in its marker record. With `schemas: true` each message carries
  its own schema, so a consumer sees the change message by message.
- **D-M20c.11 — Packaging (Q-SS-2).** `rdkafka` with librdkafka built by cmake and linked
  statically with zstd, zlib and a vendored OpenSSL (V1): no system library at run time, the image
  stays `distroless/cc`. The binary crate's `kafka` feature (default on) can build it out; such a
  binary refuses a Kafka pipeline at start, the others run. OpenSSL joins rustls (DA-DEP-5's two
  stacks): `cargo audit` covers `openssl-src` (V1: no advisory).
- **D-M20c.12 — Kafka joins test-infra in M20c,** not M20f: the sink's own tests need a broker.
  M20f keeps the E2E, the CI legs that run it, and the docs.
- **D-M20c.13 — The encode time.** `DebeziumJson.now_micros` is taken at each append (the
  envelope's `ts_ms` is the time the event was written, as Debezium's is, D-M20b.8); the record's
  Kafka timestamp is the producer's (`CreateTime`). The property test compares messages without
  the three `ts_*` fields.

## Spec patches (proposed: applied in the plan's commit once approved)

- **S-M20c.1 — Configuration §9.4** (`sink`):
  - the intro: "at most one sink block (`iceberg`, `delta`, `object_store` or `kafka`)";
  - the YAML: `type: delta # REQUIRED — iceberg | delta | object_store | kafka; …` and a line
    `kafka: { ... }  # iff type = kafka (§9.4.5)`;
  - `type`: the enum gains `kafka`; "**v1:** `delta`, (from 1.3.0) `object_store` and (from 1.4.0)
    `kafka` are implemented. The `kafka` sink is compiled in by the binary's `kafka` feature (on by
    default); a binary built without it refuses a Kafka pipeline at start, other pipelines run.";
  - `write_mode`: default "`mirror`; `changelog` for `object_store` and `kafka`"; after
    "`object_store` appends only: `mirror` is an error (V-089)." add "`kafka`: `mirror` (upsert
    topics) isn't implemented yet: the sink's capabilities refuse it at start (§11.2).";
  - `bucket`: "yes (resolvable); **not allowed** for `kafka` (V-146), which writes topics";
  - `prefix`: "… For `kafka`, the start of each table's topic, `<prefix>.<schema>.<table>`
    (Debezium's `topic.prefix`): 1–200 of `A-Z a-z 0-9 . _ -` (V-147).";
  - the blocks row: "`iceberg` / `delta` / `object_store` / `kafka` … `iceberg` needs its
    `catalog` and `kafka` its `brokers`, so their blocks must be present."
- **S-M20c.2 — Configuration, a new §9.4.5 `sink.kafka` (iff `type = kafka`):** "Every change as
  a Debezium message (JSON, the `debezium` envelope, `Type_Mapping.md` Hop 3c) in the table's
  topic, changelog mode only (`Data-Flow.md` Phase 4, Kafka realization). Consumers must read with
  `isolation.level=read_committed`." Then the table, every field PR:

  | Field | Type | Required | Default | Notes |
  |---|---|---|---|---|
  | `brokers` | list of `host:port` | **yes** | — | The bootstrap brokers. ≥ 1 (V-144). |
  | `security_protocol` | enum `plaintext`\|`ssl`\|`sasl_plaintext`\|`sasl_ssl` | no | `plaintext` | V-148. |
  | `sasl.mechanism` | enum `plain`\|`scram-sha-256`\|`scram-sha-512` | with `sasl` | — | `sasl` is required with `sasl_*` and refused otherwise (V-149). |
  | `sasl.user` / `sasl.password` / `sasl.credentials_file` | credentials (§4.3) | with `sasl` | — | User and password, or a credentials file, not both (V-149). The password is a secret. |
  | `tls.ca` / `tls.cert` / `tls.key` | PEM (§4.4) | no | the system's roots / none | Only with `ssl` or `sasl_ssl`; `cert` and `key` together (V-149). |
  | `tombstones` | bool | no | `true` | After each delete of a keyed table, a tombstone (the key, a null value), as Debezium writes them. |
  | `schemas` | bool | no | `true` | Each key and value wrapped with its Connect schema (`JsonConverter`'s `schemas.enable`). |
  | `compression` | enum `none`\|`gzip`\|`snappy`\|`lz4`\|`zstd` | no | `zstd` | The producer's (V-148). |
  | `max_message_bytes` | ByteSize | no | `1MiB` | The largest message produced; a larger one halts its table `SINK_REJECTED`. The topic's `max.message.bytes` must allow it too. 1 KiB – 1 GiB (V-151). |
  | `transaction_timeout` | Duration | no | `60s` | How long one table's append may hold its transaction open; at most the broker's `transaction.max.timeout.ms`. An open transaction stalls `read_committed` readers of its partitions. 1 s – 15 m (V-151). |
  | `create_topics` | bool | no | `true` | Create a missing table topic and the markers topic; with `false` a missing table topic halts the table, a missing markers topic every table. |
  | `partitions` / `replication_factor` | integer \| null | no | the broker's | For the topics the sink creates (the markers topic always has one partition). ≥ 1 (V-151). |
  | `topic_config` | map<string,string> | no | `{}` | Settings of the table topics the sink creates (not the markers topic's). |
  | `properties` | map<string,string> | no | `{}` | librdkafka client settings. The ones the sink sets, and every `sasl.*` and `ssl.*` key, are refused (V-150). |

- **S-M20c.3 — Configuration §9.6** (`state.bucket`): Required "conditional; **yes** with a
  `kafka` sink (V-145)"; Notes: "… A `kafka` sink has no bucket, so its pipeline's state needs
  `state.bucket`, on the pipeline or in `defaults`."
- **S-M20c.4 — Configuration §10:** after the per-pipeline layout, "**`sink.type = kafka`:** no
  path. Each table is the topic `<sink.prefix>.<schema>.<table>`; the tables' markers are the
  compacted topic `<sink.prefix>._data_avalanche_markers`. The pipeline's state is at
  `state.bucket` (V-145)."
- **S-M20c.5 — Configuration §13:** V-012 "Resolvable; not for `sink.type` kafka (V-146)."; V-083
  "∈ {iceberg, delta, object_store, kafka} …"; V-084 "`sink.{iceberg,delta,object_store,kafka}` …
  iceberg and kafka must be present; …"; and the rows V-144–V-151 with the registry's texts (Task
  2, `registry.rs`, verbatim), in §13.1 (V-146, V-149), §13.2 (V-144, V-145), §13.3 (V-147,
  V-148, V-151) and §13.4 (V-150).
- **S-M20c.6 — Data-Flow Phase 0, step 4,** a bullet after the capability assertion: "├── the
  source's server facts (`Preflight.origin`: engine, MySQL's `@@server_id` and binlog base name) go
  to the sink (`bind_source`) before any table call that writes: the Kafka sink's Debezium `source`
  block names them".
- **S-M20c.7 — Data-Flow Phase 4:**
  - the contract, item 2's last sentence: "… (object store: the marker's commit CAS is the commit
    point; the files land before it. Kafka: the transaction holding the events and the marker
    record; its commit is the commit point)";
  - a new "### Kafka realization (`sink.type: kafka`)" after the object store's: the flow (a
    block as the object store's: `begin_transaction` → the events to `<prefix>.<schema>.<table>`
    → the record to `<prefix>._data_avalanche_markers` partition 0 → `commit_transaction`), then
    five points: (1) the marker record (what it holds; its key; compacted, one partition; a table
    exists when its record does); (2) fencing (one transactional id per pipeline;
    `init_transactions` at the writer's start fences older producers and aborts their open
    transactions; a fenced producer's writes are `Fenced`; the record's epoch fences a restarted
    zombie); (3) the start's read (after `init_transactions`, the markers topic read to its end with
    `read_committed`; any failure inside a transaction drops the producer, and the next start's
    read says whether its commit landed); (4) messages (`debezium_json`; per-key order within a
    partition, the Java partitioner; tombstones; a null key for a keyless table and a truncate,
    refused on a compacted topic: D-M20c.6; the size limit); (5) schema evolution (§7.1.4) and
    cost (one transaction per table per flush; consumers read `read_committed`, an open
    transaction stalls them up to `transaction_timeout`, K4).
- **S-M20c.8 — System-Overview:** the diagram's sink list gains "├─ Object store (change files) —
  1.3.0" and "├─ Kafka (Debezium events, rdkafka) — 1.4.0"; Scope (v1)'s sink bullet ends "… From
  1.4.0: Debezium change events in Kafka topics (`sink.type: kafka`, changelog mode only)."; the
  `sink` bullet's `type` list gains `kafka`, and its blocks a line "`kafka`: the brokers, the
  security, the messages' options; topics, no bucket (the state needs `state.bucket`)"; "**v1:**
  `delta`, (from 1.3.0) `object_store` and (from 1.4.0) `kafka` are implemented …".
- **S-M20c.9 — Schema_Change §7.1.4, Kafka (Debezium events):** "Each message carries its own
  schema (with `schemas: true`); the table's marker record keeps the table's (M20c, `Data-Flow.md`
  Phase 4). Add column → Applied: later messages carry it. Drop column → **Degraded**: later
  messages lack it. Rename → **Degraded**: later messages carry the new name. Type change →
  **Unsupported → halt**."

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-core/src/append.rs` (new), `src/lib.rs` | 1 | `check_log_columns`, `with_fields`, `appended_schema`; their tests; exports |
| `crates/data-avalanche-core/src/sink.rs` | 1 | `SinkKind::Kafka`; `bind_source` |
| `crates/data-avalanche-core/src/source.rs` | 1 | `SourceEngine`, `SourceOrigin`, `Preflight.origin` |
| `crates/data-avalanche-sink-object/src/sink.rs`, `src/marker.rs` | 1 | use the core's helpers (behaviour unchanged) |
| `crates/data-avalanche-source-mysql/src/server.rs`, `src/connector.rs` | 1 | `binlog_base`, `origin`; the preflight's query |
| `crates/data-avalanche-source-pg/src/connector.rs`, `crates/data-avalanche-testkit/src/{fake_source,memory_sink}.rs` | 1 | `origin`; the test hooks `set_origin`, `bound` |
| `crates/data-avalanche-pipeline/src/worker.rs` | 1 | `bind_source` after the preflight; a test |
| `crates/data-avalanche-config/src/{enums,raw,merge,walk,resolved,build,mask,registry,field_docs}.rs`, `src/rules/{structure,domain,cross}.rs` | 2 | `sink.type: kafka`, `sink.kafka`, V-144–V-151, the optional bucket |
| `crates/data-avalanche-config/tests/{load.rs,rules/cases.rs,rules/domain.rs}` | 2 | tests |
| `crates/data-avalanche-pipeline/src/settings.rs`, `crates/data-avalanche-state/tests/startup.rs`, `crates/data-avalanche/src/startup.rs`, `crates/data-avalanche-cluster/src/reconciler.rs` | 2 | `SinkType::Kafka`; `store_bucket()` |
| `crates/data-avalanche/src/wiring.rs` | 2, 5 | Task 2: `store_bucket()`, the Kafka arms refuse; Task 5: `kafka_config`, the sink |
| `xtask/src/config.rs`, `docs/src/content/docs/reference/{configuration,validation-rules}.md` | 2 | the `sink.kafka` blocks; regenerated |
| `ui/src/model/{types,facts,facts.test}.ts` | 2 | `kafka`, a nullable bucket |
| `Cargo.toml`, `Cargo.lock` | 3 | `rdkafka`, the new crate |
| `crates/data-avalanche-sink-kafka/` (new): `Cargo.toml`, `src/{lib,config,error,record}.rs` | 3 | settings, errors, the marker record |
| `test-infra/compose.yaml`, `test-infra/kafka-tls.sh` (new), `test-infra/README.md`, `.github/workflows/ci.yml` | 3 | the broker; the reserved ports |
| `crates/data-avalanche-sink-kafka/src/{sink,tests}.rs`, `tests/sink/{main,changelog}.rs` | 4 | the sink; its tests; the crash property |
| `doc/research/Type_Mapping.md` | 4 | Hop 3c: MariaDB's InnoDB binlog `source.file` |
| `crates/data-avalanche/Cargo.toml`, `src/wiring.rs` | 5 | the `kafka` feature; the factory's writer and reader |
| `deploy/docker/Dockerfile` | 5 | `cmake` in the builder |
| `doc/specs/*` | plan | S-M20c.1–9, after approval |
| `doc/v1.4/M20c-kafka-sink.md`, `doc/v1.4/README.md` | plan | this plan; the index row |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | merge | DA-SINK-17 ✅, DA-DEP-7 ✅, DA-CFG-11 ✅ (its own gap PR) |

## Verification (where the code came from)

Replayed 2026-12-23 in a scratch worktree detached at `origin/main` (`3c7e010`), nothing committed;
Tasks 1–5 applied together (the patch:
`/private/tmp/claude-501/s/285969122695/scratchpad/m20c-verify.patch`). The external facts first,
from a scratch crate on the same `rdkafka` (V1–V6) and the sink's own tests (V7, V8):

- **V1, the build:** `rdkafka` 0.40.0 with the features above builds librdkafka 2.16.0 and OpenSSL
  4.1.0 from source: 3 m 44 s (release, macOS); in `rust:1.100.1-trixie` with `cmake` 3.31.6 added
  (the image has perl, make and g++), 3 m 47 s. Without `cmake` the build fails. `cargo audit`: no
  advisory (178 crates). Licences: rdkafka MIT, librdkafka BSD-2-Clause, OpenSSL Apache-2.0.
- **V2, topics (Kafka 4.4.0 and 3.9.2):** `NewTopic(name, -1, Fixed(-1))` takes the broker's
  partitions and replication; a second create is `TopicAlreadyExists`; `describe_configs` gives
  `cleanup.policy` (`delete` by default, `compact` when set) and `max.message.bytes` (1048588); a
  missing topic's metadata is `UNKNOWN_TOPIC_OR_PART`, nothing auto-created.
- **V3, the markers read:** committed then aborted transactions on a compacted one-partition topic;
  a `read_committed` read to `PartitionEOF` returns the committed records only, in about 1 s. A
  zombie's open transaction, then the new owner's `init_transactions` (≈ 590 ms): the read sees
  only committed records; the zombie's commit fails "This instance has been fenced by a newer
  instance"; the new owner's commit is read.
- **V4, MySQL's facts:** `SELECT @@server_id, @@log_bin_basename`: MySQL 9.7 (GTID and file/pos)
  `1, /var/lib/mysql/mysql-bin`; MariaDB 12.3 `1, /var/lib/mysql/mariadb-bin`; MariaDB 12.3 with
  the InnoDB binlog `1, NULL`, its files `binlog-004477.ibb`.
- **V5, security:** a scratch broker with the four listeners (`kafka-tls.sh`, now test-infra's):
  plaintext, SASL PLAIN, SASL SCRAM-SHA-512, mutual TLS (`ssl.ca.pem`, `ssl.certificate.pem`,
  `ssl.key.pem` inline) and SASL_SSL SCRAM each committed a transaction. The image's own start
  script wants JAAS files and `/etc/kafka/secrets`, so the entrypoint writes its own
  `server.properties` and formats with `--add-scram`.
- **V6, errors:** a wrong password, a missing client certificate, an untrusted CA and no broker
  all reach `init_transactions` only as `OperationTimedOut`; the cause is in the client context's
  `error` callback (`Authentication … invalid credentials`; `BrokerTransportFailure … certificate
  required`; `SSL handshake failed … certificate verify failed`; `Connection refused`).
- **V7, a topic just created:** 10 creates of a compacted topic, each described at once: 9 gave
  `compact`, 1 no entry at all, its metadata `UNKNOWN_TOPIC_OR_PART`. The first draft defaulted a
  missing policy to `delete` and refused its own markers topic; the sink now waits for the topic.
- **V8, a late send's error:** with the old producer fenced, its next append's deliveries failed
  `PurgeQueue`, and the client context's last error read "Failed to add partitions to transaction:
  … This instance has been fenced by a newer instance": `fatal_error()` holds `Fenced`. The first
  draft took it as transient.
- **V9, the image's link (a probe crate on the same `rdkafka`, built in `rust:1.100.1-trixie`
  with `cmake`, run in `gcr.io/distroless/cc-debian13:nonroot`):** `ldd` lists `linux-vdso`,
  `libgcc_s.so.1`, `libm.so.6`, `libc.so.6` and the loader only; it creates a TLS producer in the
  runtime image.
- **V10, the CA probe:** `distroless/cc-debian13` ships `/etc/ssl/certs/ca-certificates.crt`, and
  librdkafka 2.16.0's probe list (`src/rdkafka_ssl.c`, line 1117) includes that path. Which file it
  picked couldn't be observed offline: librdkafka's log callback printed nothing in the probe, and a
  check against a broker with a public CA's certificate needs the network.
- **The sink's tests** (`DATA_AVALANCHE_IT=1`, the test broker): the crate's 25 unit and broker
  tests passed (30 s; the wrong-password test waits for its 30 s timeout). The first run failed 11:
  the tests shared one pipeline id, so one transactional id, and fenced each other (now one per
  test), plus V7 and V8.
- **The crash property:** 12 cases passed in 105 s; the plan's 8 in 69 s. With the guard
  (`log.after`) taken out it failed, its minimal case a replay duplicating messages: the property
  catches a missing guard.
- **The worker test** first hung: the fake source's preflight took its lock twice in one struct
  literal (`server: self.db()…`, `origin: self.db()…`; both guards live to the statement's end),
  so it now takes it once. And without a committed transaction `streamed` never returns: the test
  commits one.
- **The MySQL preflight** (`DATA_AVALANCHE_IT=1`, `preflight` filter, 7 tests each, its origin
  asserted in `the_test_server_passes_preflight`): passed on `mysql-97`, `mysql-97-nogtid`,
  `mariadb-123` and `mariadb-123-innodb` (`binlog`).
- **Workspace gates:** fmt clean; both clippy runs clean; `cargo build -p data-avalanche
  --no-default-features` clean; `cargo test --workspace` 2,160 passed, 0 failed (the Kafka broker
  tests and the property return at once without `DATA_AVALANCHE_IT`). `-sink-object` 28 + 5,
  unchanged by the refactor. `docs/` builds (33 pages). `cargo xtask audit --check` passes;
  `cargo xtask deps --check` reports `rdkafka` 0.40.0 and `apache/kafka` 4.4.0 current, and fails
  only on two items that drifted since 1.3.0, not M20c's (`thiserror` 2.0.21 → 2.0.24,
  `amazon/aws-cli` 2.44.7 → 2.44.8): the release's refresh. `ui/`: `npm run check` clean, 400 tests,
  build. `cargo xtask docs` regenerated the two reference pages; `openapi.json` doesn't change (the
  pipeline list's `sink` object isn't in the schema).
- **Not replayed:** the full image build (`deploy/docker/Dockerfile`; V1 and V9 built its builder
  and runtime stages with the probe crate); the spec patches; the PostgreSQL source's integration
  tests (its origin is a constant); an E2E (M20f's).

## Tasks

### Task 1: The core's seams — the shared append checks, the source's origin, `bind_source`

**Files:**
- Create: `crates/data-avalanche-core/src/append.rs`
- Modify: `crates/data-avalanche-core/src/lib.rs` (`pub mod append;`, the re-exports of
  `appended_schema`, `check_log_columns`, `with_fields`, `SourceEngine`, `SourceOrigin`),
  `src/sink.rs` (`SinkKind::Kafka`, `bind_source`), `src/source.rs` (`SourceEngine`, `SourceOrigin`,
  `Preflight.origin`)
- Modify: `crates/data-avalanche-sink-object/src/sink.rs` (`check_columns` delegates,
  `evolved` removed), `src/marker.rs` (`with_fields` removed)
- Modify: `crates/data-avalanche-source-mysql/src/server.rs`, `src/connector.rs`;
  `crates/data-avalanche-source-pg/src/connector.rs`; `crates/data-avalanche-testkit/src/fake_source.rs`
  (`origin`, `set_origin`; the preflight takes its lock once), `src/memory_sink.rs`
  (`bind_source`, `bound`); `crates/data-avalanche-source-mysql/tests/mysql/preflight.rs`
- Modify: `crates/data-avalanche-pipeline/src/worker.rs`

**Interfaces:**
- Produces: Global Constraints' core and MySQL names. Task 4 calls `appended_schema(schema, delta,
  "messages", "Kafka")` and `check_log_columns`, and implements `bind_source`.

- [ ] **Step 1: Write the failing tests.**
  - `append.rs` (the object-store sink's own tests stay where they are and keep passing: they pin
    the moved code with `"files"` and `"object-store"`):
    `a_drop_and_a_refusal_name_the_unit_and_the_sink` (`public.items (id bigint key, note text)`;
    `appended_schema(…, "messages", "Kafka")` of `DropColumn("note")` adds nothing and warns
    exactly "column \"note\" dropped: later messages don't carry it, earlier ones keep it"; of a
    `ChangeType` of `note` to `bigint` it is `Err(Unsupported)` whose reason ends "isn't supported by
    the Kafka sink"); `an_added_column_is_appended_once` (an added `tag` is nullable and the warnings
    empty; the same delta on the result adds nothing).
  - `sink.rs`: `sink_kind_text_is_the_recorded_sink_type` asserts `SinkKind::Kafka.as_str() ==
    "kafka"`.
  - `tests/mysql/preflight.rs`, `the_test_server_passes_preflight` asserts `p.origin`: the engine
    by flavour, `server_id == Some(1)` (test-infra's `--server-id=1`), `binlog_base` `mysql-bin`
    (MySQL), `mariadb-bin` (MariaDB), `binlog` (MariaDB's InnoDB binlog).
  - `server.rs`, `the_binlog_base_is_the_setting_or_the_first_files_stem`: `binlog_base(Some(
    "/var/lib/mysql/mysql-bin"), None) == Some("mysql-bin")`; `(Some(".../mariadb-bin"), _)` →
    `"mariadb-bin"`; `(None, Some("binlog-004477.ibb"))` → `"binlog"`; `(Some(""),
    Some("mysql-bin.000003"))` → `"mysql-bin"`; `(None, None)` → `None`.
  - `worker.rs`, `the_sink_is_told_the_sources_origin_before_it_writes`: `World::new(&["a"])`,
    `w.source.set_origin(Some(SourceOrigin { engine: Mysql, server_id: Some(7), binlog_base:
    Some("mysql-bin") }))`, 2 rows loaded, `mode: initial`; one transaction inserts `row(9, "s")`,
    then `streamed` (without a commit `streamed` waits forever: the checkpoint never moves). Then
    `w.sink.bound() == Some((origin, 0))` (bound when the sink held no table) and `ids("a") ==
    [1, 2, 9]`. Two test hooks: `FakeSource::set_origin(Option<SourceOrigin>)` (the preflight
    reports it) and `MemorySink::bound() -> Option<(SourceOrigin, usize)>` (what `bind_source` was
    told last, and how many tables the sink held then).
- [ ] **Step 2: Run them to see them fail.** `cargo test -p data-avalanche-core --lib append sink`,
  `cargo test -p data-avalanche-source-mysql --lib server`, `cargo test -p data-avalanche-pipeline
  --lib origin`. Expected: compile errors (the names don't exist).
- [ ] **Step 3: Implement.**
  - `append.rs`: the three functions, moved from `data-avalanche-sink-object` (`check_columns`'s
    body, `marker.rs`'s `with_fields`, `sink.rs`'s `evolved` with `unit` and `sink` in its two
    warning texts and its refusal). The object-store sink calls them with `"files"` and
    `"object-store"`; its own tests keep passing unchanged.
  - `Sink::bind_source` after `held_tables`, defaulted to nothing, its doc: "called at every start,
    after the preflight and before any table call that writes".
  - The MySQL preflight runs `SELECT @@server_id, @@log_bin_basename`, and only when the basename
    is NULL the first row of `SHOW BINARY LOGS`; `origin(flavour, server_id, binlog_base)` maps
    MySQL and MariaDB to their engines. PostgreSQL: `origin: Some(SourceOrigin { engine: Postgres,
    server_id: None, binlog_base: None })`. The fake source: `None`.
  - `worker.rs`, right after the preflight: `if let Some(origin) = &preflight.origin {
    sink.bind_source(origin); }`.
- [ ] **Step 4: Run them to see them pass,** then the gates, and the MySQL preflight tests on
  each server (`DATA_AVALANCHE_IT=1 DATA_AVALANCHE_MYSQL=<server> cargo test -p
  data-avalanche-source-mysql --test mysql preflight` for `mysql-97`, `mysql-97-nogtid`,
  `mariadb-123`, `mariadb-123-innodb`: 7 passed each).
- [ ] **Step 5: Commit.** `feat(core): a sink learns the source's origin; the append checks are
  shared`.

### Task 2: The config — `sink.type: kafka`, the `sink.kafka` block, a sink without a bucket

**Files:** the config files of the file map, its three test files, the call sites of
`Sink.bucket` (`store_bucket()`), `pipeline/src/settings.rs`, `wiring.rs` (Kafka arms that
refuse), `xtask/src/config.rs`, the two generated pages, the three `ui/` files.

**Interfaces:**
- Consumes: Task 1's `SinkKind::Kafka`.
- Produces: `resolved::Kafka` and its parts (Global Constraints), which Task 5 maps to
  `KafkaSinkConfig`; `Sink::store_bucket`.

- [ ] **Step 1: Write the failing tests.**
  - `tests/rules/cases.rs`: a `pg_kafka()` base (a PostgreSQL source, `sink: {type: kafka, kafka:
    {brokers: ["k:9092"]}}`, `state: {bucket: state}`) added to `bases()`, so every rule case runs
    on it too.
  - `tests/rules/domain.rs`, a `kafka()` helper and per rule an `Error` and a `Silent` case:
    - V-144: `brokers: []`.
    - V-145: no `state`.
    - V-146: `sink.bucket: lake`.
    - V-147: `prefix: "a b"`; and 201 characters.
    - V-148: `security_protocol: tls`; `compression: brotli`; `sasl.mechanism: gssapi`.
    - V-149: `sasl_ssl` without `sasl`; `sasl` with `plaintext`; `user` without `password`; both a
      pair and a `credentials_file`; `tls` with `sasl_plaintext`.
    - V-150: `properties: {acks: "1"}`; `properties: {"ssl.ca.location": x}`.
    - V-151: `max_message_bytes: 512` (a number: `"512B"` is a type error);
      `transaction_timeout: 20m`; `partitions: 0`.
  - `tests/load.rs`: the MINIMAL `events` pipeline resolves to `bucket: None`, `kafka.brokers ==
    [k:9092]`, `write_mode: Changelog`, and the defaults of Global Constraints.
  - `mask.rs`: `sink.kafka.sasl.password` and `sink.kafka.tls.key` are masked in the written
    config.
  - `ui/src/model/facts.test.ts`: `route` of `{type: 'kafka', bucket: null, prefix: 'shop'}` is
    `PG orders@pg-prod-replica → Kafka shop`.
- [ ] **Step 2: Run them to see them fail.** `cargo test -p data-avalanche-config`: the unknown
  `kafka` type and keys fail every new case.
- [ ] **Step 3: Implement.** The enums (V-148); the raw types (`RawKafka`, `RawSasl`,
  `RawKafkaTls`) with `merge_struct!` and the walk; the resolved types; `build.rs`'s `kafka()`
  (SASL only for `sasl_*`, the PEMs only for `ssl` and `sasl_ssl`, the other leaves touched; the
  defaults); `Sink.bucket: Option<String>` (`None` iff kafka) and `store_bucket()` at the
  store-backed call sites; the rules (V-146 and V-012 skipped for kafka in `structure.rs`, V-145 in
  `pipeline()`, V-144 and V-149 in `fn kafka`; V-147, V-148, V-150 (`KAFKA_OWNED_PROPERTIES`) and
  V-151 in `domain.rs`; `cross.rs`: Kafka maps every type and partitions nothing); the registry's
  rows, texts verbatim as S-M20c.5; the field docs (one row per key; `topic_config.*` and
  `properties.*` as map rows; MINIMAL's `events` pipeline); `mask.rs`; `SinkType::Kafka =>
  SinkKind::Kafka`; `wiring.rs`'s two Kafka arms return `Err("the Kafka sink isn't built yet")`
  (Task 5 replaces them); `xtask` BLOCKS for `sink.kafka`, `.sasl`, `.tls`; the UI's `SinkAt`
  (`type` gains `'kafka'`, `bucket: string | null`), `SHORT` and `LONG` (`Kafka`), `route`
  (`bucket ?? ''`).
- [ ] **Step 4: Run them to see them pass,** `cargo xtask docs`, then the gates (`docs/`, `ui/`
  included).
- [ ] **Step 5: Commit.** `feat(config): sink.type kafka, its block, V-144–V-151 (DA-CFG-11)`.

### Task 3: The Kafka sink's parts — settings, errors, the marker record, the test broker

**Files:**
- Modify: `Cargo.toml` (the workspace member's dependency; `rdkafka = { version = "0.40",
  default-features = false, features = ["cmake-build", "tokio", "zstd", "libz-static",
  "ssl-vendored"] }` with a comment naming Q-SS-2 and DA-DEP-7), `Cargo.lock`
- Create: `crates/data-avalanche-sink-kafka/Cargo.toml` (description "The Kafka sink: a table's
  change events as Debezium messages in its topic, each table's append one Kafka transaction with
  its marker."), `src/lib.rs`, `src/config.rs`, `src/error.rs`, `src/record.rs`, `src/sink.rs` (an
  empty `KafkaSink` is Task 4's)
- Create: `test-infra/kafka-tls.sh`; modify `test-infra/compose.yaml` (the `kafka` service, before
  `rustfs`), `test-infra/README.md` (its row; the `.tls/kafka` paragraph),
  `.github/workflows/ci.yml` (the reserved ports gain `59092-59095`)

**Interfaces:**
- Produces: `KafkaSinkConfig` and its enums, `Errors`, `MarkerRecord`, `marker_key`, `table_of`
  (Global Constraints); `pub(crate) enum Class { Fenced, Permanent, Transient }`,
  `classify(&KafkaError) -> Class`, `classify_code(Option<RDKafkaErrorCode>) -> Class`,
  `Errors::reason(&self, what, &KafkaError) -> String`, `Errors::clear(&self)`.

- [ ] **Step 1: Write the failing tests.**
  - `config.rs`: `the_producer_is_transactional_per_pipeline_and_partitions_as_java_does` (a
    config of pipeline `orders`, prefix `shop`, brokers `k1:9092,k2:9092`, `client.id: cdc` in
    `properties`: `bootstrap.servers` `k1:9092,k2:9092`, `transactional.id`
    `data-avalanche-orders`, `enable.idempotence` `true`, `acks` `all`, `partitioner`
    `murmur2_random`, `compression.type` `zstd`, `message.max.bytes` `1048576`,
    `transaction.timeout.ms` `60000`, `security.protocol` `plaintext`, `client.id` `cdc`, no
    `ssl.ca.location`; `markers_topic()` `shop._data_avalanche_markers`; the consumer's
    `isolation.level` `read_committed`, `enable.partition.eof` `true`, no `transactional.id`);
    `sasl_and_tls_become_librdkafka_settings` (`sasl_ssl` + SCRAM-SHA-512 → `sasl.mechanism`
    `SCRAM-SHA-512`, user, password, `ssl.ca.location` `probe`; `ssl` with all three PEMs →
    `ssl.ca.pem`, `ssl.certificate.pem`, `ssl.key.pem`, no `ssl.ca.location`, no
    `sasl.mechanism`); `secrets_stay_out_of_debug` (no `hunter2`, no `PRIVATE` in `{:?}`).
  - `error.rs`: `a_late_send_and_a_fenced_commit_are_fencing` (`MessageProduction(
    InvalidProducerEpoch)` and `(ProducerFenced)` → `Fenced`);
    `a_size_or_a_permission_halts_and_the_rest_retries` (`MessageSizeTooLarge`,
    `TopicAuthorizationFailed`, `TransactionalIdAuthorizationFailed`, `UnknownTopicOrPartition` →
    `Permanent`; `MessageTimedOut`, `Global(AllBrokersDown)` → `Transient`);
    `a_reason_carries_the_clients_last_error` (after `error(Authentication, "SASL authentication
    error: invalid credentials")` the reason contains "invalid credentials"; after `clear()` it
    doesn't).
  - `record.rs`: `a_record_round_trips_with_its_marker_and_schema` (a marker of epoch 3, position
    `Pg(0x30)`, pin `(Pg(0x20), 2)`, step `Truncate { job: "j" }`, sequence 7: `parse(to_bytes())`
    equal, `marker()` equal, `table_schema()` equal to the `upsert_schema` it was made from, a `uuid`
    column's tag kept); `a_corrupt_record_is_an_error` (version 2 → "format is 2"; position
    `"nope"`; `b"{"`); `a_key_names_its_table_whatever_its_characters` (`TableRef::new("sch.\"x\"",
    "a/b c")` round-trips; `b"not json"` → `None`).
- [ ] **Step 2: Run them to see them fail.** `cargo test -p data-avalanche-sink-kafka --lib`.
  Expected: compile errors, then failures until Step 3. The first build compiles librdkafka (about
  4 minutes).
- [ ] **Step 3: Implement.** As Global Constraints and the tests say. `client()` sets the
  properties first, then `bootstrap.servers` and `security.protocol`, then SASL and TLS, so no
  property overrides them. `Errors` implements `ClientContext` (librdkafka's log to `tracing`
  under the target `librdkafka`; `error` logged at warn and kept), `ProducerContext` and
  `ConsumerContext`. `MarkerRecord::parse` checks the version, the marker and the schema; the
  schema is an Arrow IPC stream with no batch, base64. The broker: `kafka-tls.sh` as V5 (a CA, a
  server certificate for `localhost` in a PKCS12 keystore, a client certificate `CN=avalanche`,
  the three files copied with mode 644 to `/tls/kafka`; listeners INTERNAL 19092, CONTROLLER 9093,
  and the four client ones; `listener.name.ssl.ssl.client.auth=required`;
  `auto.create.topics.enable=false`; `num.partitions=1`; formatted with `--ignore-formatted
  --add-scram 'SCRAM-SHA-512=[name=avalanche,password=avalanche]'`); the service on `tmpfs`
  `/tmp/kraft-logs`, healthy when `kafka-broker-api-versions.sh` answers on 59092.
- [ ] **Step 4: Run them to see them pass,** then the gates; `test-infra/up.sh` brings the broker
  up healthy.
- [ ] **Step 5: Commit.** `feat(sink-kafka): the Kafka sink's settings, errors and marker record;
  a test broker`.

### Task 4: The Kafka sink

**Files:**
- Modify: `crates/data-avalanche-sink-kafka/src/sink.rs`, `src/lib.rs`
- Create: `crates/data-avalanche-sink-kafka/src/tests.rs`, `tests/sink/main.rs`,
  `tests/sink/changelog.rs`
- Modify: `doc/research/Type_Mapping.md` (Hop 3c, "For the sink that produces them": MariaDB's
  InnoDB binlog, D-M20c.8)

**Interfaces:**
- Consumes: Task 1's helpers and `bind_source`; Task 3's parts.
- Produces: `KafkaSink::new`, `::reader`, `::topic`, `::config`, the `Sink` impl. Test hook
  (`#[cfg(test)]`): `before_commit: Mutex<BeforeCommit>`, `BeforeCommit { Continue, Crash,
  LoseAnswer }` (Crash leaks the producer with its transaction open; LoseAnswer commits, then
  reports `Transient`).

- [ ] **Step 1: Write the failing tests.** In `src/tests.rs`: each test its own prefix and
  pipeline id (`t<name><nanos>`: the tests run at once, and a shared transactional id fences);
  helpers `log_of(schema, txns)` (a `TableLog` of `(commit, [(op, id, doc)])`, `None` op a
  truncate), `messages(topic)` (partition 0, `read_committed`, to `PartitionEOF`), `ops(prefix)`
  (each message `"<op> <id>"`, a tombstone `"- <id>"`), `create_topic(name, config)`.
  - No broker: `a_topic_name_is_the_prefix_schema_and_table_when_kafka_allows_it`
    (`shop.public.items`, equal to `debezium_topic`; `public."a b"` → `Permanent` naming `' '`; a
    240-character table → names 249); `a_callers_bug_is_refused_before_any_connection` (brokers
    `localhost:1`: a marker past the log's end, another pipeline's marker, `commit` "appends
    only", a partitioned spec "by the key only" — each `Permanent` without a connection).
  - The broker (`require_it!()`):
    - `an_append_is_its_events_and_its_marker_in_one_transaction`: `ensure_table` twice; the state
      exists with no marker and key `["id"]`; two transactions (insert 1, 2 at commit 10; update
      1 at 20) → `Committed { version: 1 }`, `ops` `["c 1","c 2","u 1"]`; the first key's payload
      `{"id":1}`; `source.connector` `postgresql`, `source.name` the prefix, `source.version`
      `3.8.0.Final`; the same log again → `SkippedCovered`; a new sink over the same prefix reads
      the marker back (position `Pg(20)`, epoch 1) and skips it too; a delete of 2 at 30 →
      `version: 2`, `ops` ending `"d 2","- 2"`; `held_tables` `[public.items]`; `facts`: location
      the topic, version 2.
    - `a_crash_before_the_commit_leaves_nothing_and_the_retry_writes_once` (`Crash`, `Transient`,
      then the retry commits; `ops` `["c 1","c 2"]`).
    - `a_lost_commit_answer_is_found_in_the_markers` (`LoseAnswer`, `Transient`; the retry is
      `SkippedCovered`; `ops` `["c 1"]`).
    - `a_newer_producer_fences_the_older_and_a_newer_marker_fences_a_restart`: the old sink
      appends; a new one starts (`table_state`); the old one's next two appends are `Fenced {
      current_epoch: 2 }`; the new one appends at epoch 2; `ops` `["c 1","c 2"]`; a restarted sink
      appending at epoch 1 is `Fenced { 2 }` and its evolve `EvolveOutcome::Fenced { 2 }`.
    - `a_compacted_topic_refuses_a_keyless_table_and_skips_a_truncate`: the topic created
      compacted; a keyless `ensure_table` → `Permanent` naming `cleanup.policy`; keyed, an insert,
      a truncate and an insert → `["c 1","c 2"]`, the marker at 10.
    - `a_keyless_table_on_a_delete_topic_has_null_keys_and_a_truncate_message` (insert, delete,
      truncate → three messages without a key, `c`, `d`, `t`, no tombstone).
    - `tombstones_can_be_turned_off` (`["c 1","d 1"]`).
    - `an_oversized_message_halts_the_table_and_writes_nothing` (`max_message_bytes` 4096, an
      8,192-character doc → `Permanent` naming `max_message_bytes`, no marker; a small one then
      commits, `["c 1"]`).
    - `evolve_adds_a_column_and_a_drop_is_degraded` (an added `note` is `Applied` and in a
      restarted sink's schema; an append with it commits; its drop is `Degraded`, "later
      messages").
    - `create_topics_off_refuses_a_missing_topic` (the markers topic missing → "markers topic";
      created → the table topic missing → "create_topics is false"; created → `Ok`).
    - `a_markers_topic_that_isnt_compacted_is_refused` ("must be compact").
    - `the_reader_never_fences_the_writer` (the reader's `held_tables` empty before the markers
      topic exists; after the writer's append its `facts` version 1; the writer's next append
      commits; the reader reads version 2).
    - `each_security_protocol_commits` (SASL PLAIN on 59093, SCRAM-SHA-512 on 59093, mutual TLS on
      59094 with the CA and the client pair, SCRAM-SHA-512 over TLS on 59095: `ensure_table` and
      an append each).
    - `a_wrong_password_is_named_in_the_reason` (`Transient`, contains "uthentication", not the
      password).
  - `tests/sink/changelog.rs`, `a_kafka_topic_holds_each_event_once_across_a_crash` (proptest, 8
    cases; returns at once without `DATA_AVALANCHE_IT`): the object-store sink's M19e property
    (its `Action`, `script`, `feed` reused) on Kafka. A crash-free run on a pipeline of its own is
    the reference; the run under test crashes after `crash_after` flushes, its checkpoint maybe
    unsaved, and a fresh sink (a new producer, epoch 2) replays from it. The topics, canonical
    (the prefix written `P`, `ts_ms`, `ts_us`, `ts_ns` removed), must be equal.
- [ ] **Step 2: Run them to see them fail.** `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche-sink-kafka`. Expected: compile errors (`KafkaSink::new` and the impl missing).
- [ ] **Step 3: Implement** the sink as Architecture and D-M20c.2–10 say:
  - state: `tokio::sync::Mutex<State>`, `State { Idle, Live(Box<Writer>), Fenced { current_epoch }
    }`; `Writer { producer: FutureProducer<Errors>, markers: BTreeMap<TableRef, MarkerRecord>,
    topics: BTreeMap<String, TopicFacts { compacted }> }`;
  - blocking librdkafka calls (`init_transactions`, `begin_transaction`, `commit_transaction`,
    `abort_transaction`, `fetch_metadata`, the markers read) on `spawn_blocking`; `CALL_TIMEOUT`
    30 s for the init, the admin calls and the read; `commit_transaction` takes
    `transaction_timeout`;
  - after a create, wait until the metadata shows the topic (`VISIBLE_WAIT` 100 ms, up to
    `CALL_TIMEOUT`); a describe without `cleanup.policy` is asked again (V7);
  - `send`: `send_result`, a `QueueFull` waits 10 ms and sends the same record again (the order
    kept); the deliveries are awaited in order; the record goes to the markers topic's partition 0;
  - a failure's class is `fatal_error()`'s code when the producer has one, else the call's (V8);
  - `append`: the trait's checks in its order (`validate`; the marker's position, step, pin and
    pipeline against the log's: `Permanent`), then as Architecture; the stored position is the
    union, a reposition's its own; the pin the log's (none for a reposition); the snapshot step the
    log's, else the stored one (DA-SINK-23); the sequence rises only when a message is produced;
  - `bind_source` stores `DebeziumSource { connector, name: prefix, version: DEBEZIUM_VERSION,
    server_id, binlog_base }`;
  - capabilities as D-M20c.9; `table_state`, `facts` (location the topic, version the sequence)
    and `held_tables` (sorted) from the cache, or for a reader from a fresh read; a writer that
    is fenced reads afresh too.
- [ ] **Step 4: Run them to see them pass** (the crate's 25 and the property), then the gates.
- [ ] **Step 5: Commit.** `feat(sink-kafka): the Kafka sink, one transaction per table append
  (DA-SINK-17)`.

### Task 5: The sink in the binary and the image

**Files:**
- Modify: `crates/data-avalanche/Cargo.toml` (`data-avalanche-sink-kafka = { workspace = true,
  optional = true }`; `[features] default = ["kafka"]`, `kafka = ["dep:data-avalanche-sink-kafka"]`,
  commented), `src/wiring.rs`
- Modify: `deploy/docker/Dockerfile` (the builder: `apt-get install -y --no-install-recommends
  cmake`, with a comment)

**Interfaces:**
- Consumes: Task 2's `resolved::Kafka`; Task 4's `KafkaSink`.

- [ ] **Step 1: Write the failing test.** `wiring.rs`, `the_kafka_sink_takes_the_pipelines_sink_settings`:
  a config of a `kafka` pipeline (`id: events`, `prefix: shop`, brokers `k1:9092`, `k2:9093`,
  `security_protocol: sasl_ssl`, `sasl: {mechanism: scram-sha-512, user: cdc, password: pw}`,
  `tombstones: false`, `compression: lz4`, `max_message_bytes: 2MiB`, `transaction_timeout: 30s`,
  `partitions: 6`, `topic_config: {retention.ms: "86400000"}`, `properties: {client.id: cdc}`,
  `state: {bucket: state}`): `kafka_config` gives pipeline `events`, prefix `shop`, brokers
  `["k1:9092","k2:9093"]`, `SaslSsl`, SCRAM-SHA-512 `cdc`/`pw`, `tombstones` false, `Lz4`,
  2,097,152, 30 s, `Some(6)`, the two maps; and `Factory::build`/`reader` of it give sinks whose
  `kind()` is `SinkKind::Kafka`, without connecting.
- [ ] **Step 2: Run it to see it fail.** `cargo test -p data-avalanche --lib wiring`. Expected:
  `kafka_config` doesn't exist.
- [ ] **Step 3: Implement.** `kafka_config` maps every field (the PEMs' text, the credentials'
  user and password); the factory's writer is `KafkaSink::new`, its reader `KafkaSink::reader`
  (commented: a reader's producer would fence the writer); without the feature both arms return
  `"this build has no Kafka sink (the \`kafka\` feature); other pipelines run"`. The Dockerfile's
  `cmake`.
- [ ] **Step 4: Run it to see it pass,** then the gates, `cargo build -p data-avalanche
  --no-default-features` (the build without Kafka), and the image:
  - `docker build -f deploy/docker/Dockerfile -t data-avalanche:m20c .` succeeds;
  - in the builder stage, `ldd /data-avalanche` lists only `linux-vdso`, `libgcc_s`, `libm`,
    `libc` and the loader: no `libssl`, `libcrypto`, `librdkafka`, `libz` or `libzstd` (V9);
  - the runtime image holds `/etc/ssl/certs/ca-certificates.crt`, one of the paths librdkafka's
    `ssl.ca.location=probe` tries (V10).
- [ ] **Step 5: Commit.** `feat(data-avalanche): the Kafka sink in the binary (DA-DEP-7)`.

## After the last task

Pause (CLAUDE.md). The whole-branch review starts when Oleksii asks. Then push and open the PR
`1.4.0 M20c: the Kafka sink`. After the merge, the gap PR: DA-SINK-17 ✅ (the sink; the registry,
mirror and delivery are M20d–f's), DA-DEP-7 ✅, DA-CFG-11 ✅, a dated section.

## Deviations during execution

None yet.
