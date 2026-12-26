---
updated: 2026-12-26
domain: Data Flow
tags: [v1.5, implementation-plan, m21b, kafka-source, positions, consumer, replay]
resolves: [DA-SRC-43]
---

# M21b — The Kafka Source's Consumer, Offsets and Positions — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the second milestone of 1.5.0 (`doc/v1.5/README.md` item 2), DA-SRC-43. This milestone
builds the Kafka source up to the point where a message becomes a row:
- the `source.type: kafka` config block;
- the consumer, with manually assigned partitions and `read_committed`;
- the position dialect (per-partition offsets) and its checkpoint;
- the checks at start: a lost position, a topic created again, another cluster;
- the replayed snapshot M21a's contract asks for;
- partitions added while the stream runs;
- the source's `SourceDetail::Kafka`.

A `Decoder` trait is the seam where M21c plugs in Debezium's envelope and the registry. Until
then a Kafka pipeline's config validates, and its start is refused with one clear sentence.

**Architecture:**
- **Probe K8 first** (`prototypes/stream-capability/README.md` "K8", 2026-12-26: Kafka 4.4.0,
  3.9.2 and Redpanda v26.3.2, `rdkafka` 0.40.0). Each finding below shaped a part of the design:
  - librdkafka refuses `assign` without a `group.id`, so the source names a group it never joins.
  - A stored offset outside the log is `AutoOffsetReset` under `auto.offset.reset=error`, never
    a silent jump.
  - A topic deleted and created again reads on silently from a stored offset inside the new
    log. The cluster id doesn't change, and topic ids aren't in `rdkafka`'s safe API.
  - Two default `apache/kafka` deployments report the same cluster id.
  - A manually assigned consumer is told of no added partition.
  - A `read_committed` client's watermarks end at the last stable offset.
- **A position** (`SourcePosition::Kafka(KafkaOffsets)`) holds, for each partition of each topic:
  - the next offset to read;
  - the **fingerprint**: the timestamp of the message before it, the last one read (D-M21b.2,
    Oleksii, 2026-12-26).

  The text form is `kafka:<topic>/<partition>=<next>[@<ms>],…`. A position covers another
  pointwise, as a GTID set does. An absent partition is at offset 0.
- **Each message is one transaction.** `Begin.txn` is a position that names only that message's
  partition, at its offset + 1. The `Commit` is at the stream's whole position. The per-transaction
  guard (S-M19a.3) then decides "landed" pointwise. Kafka has no transaction across topics to
  regroup (KS-P2), and a mirror commits per table anyway.
- **The checkpoint is the existing position document** (`replication/position.json`,
  `Store::Position`, the MySQL one): a tagged position plus a server identity,
  `ServerIdentity::Kafka { cluster_id }`. No new document.
- **A start checks the stored position** (`prepare`), in this order:
  1. the cluster id;
  2. each partition's fingerprint: the message at `next − 1` is read again;
  3. each offset against the watermarks.

  A changed source is `KAFKA_SOURCE_CHANGED`; an offset outside its log is
  `KAFKA_OFFSET_OUT_OF_RANGE`. Each halts the pipeline under `offset_reset_action: error` (the
  default). Under `re_snapshot` each is a recovery from the topics' ends, as `binlog_purge_action`
  is.
- **The stream** (`KafkaStream`) is one `StreamConsumer`:
  - **Assignment:** partitions assigned by hand, never `subscribe`; the pipeline's lease is the
    assignment.
  - **Settings:** `read_committed`, `auto.offset.reset=error`, no auto-commit.
  - **Replays:** a table's replay (M21a's contract) reads its topic from the earliest offset up to
    the checkpoint's offset. For a table the checkpoint doesn't name, it reads up to the last
    stable offset when the stream opened.
    - A partition that reaches its end is paused, and its later messages are held.
    - The table's last chunk is followed by the held messages.
    - Other tables stream on meanwhile.
  - **Each heartbeat:** the stream reads the metadata and assigns any added partition from offset
    0.
- **The `Decoder`** turns a `RawMessage` into `Decoded::Change { op, before, after,
  commit_ts_micros }` or `Decoded::Skip`, or halts the table. It also gives each table's schema.
  M21c writes the real ones; M21b's tests use a JSON test decoder.
- **The pipeline** gains three things:
  - a Kafka arm in `made_order`;
  - replayed events keep their own `_seq`, which closes M21a's I2;
  - the buffer halts a table when a key's two images can't be ordered: a Kafka key read from two
    partitions within one flush (KS-P1).
- **The Kafka client moves to its own crate** (`data-avalanche-kafka`) so that the sink and the
  source share it.

**Tech Stack:** Rust 1.100.1. `rdkafka` 0.40.0, the workspace's, its features unchanged.
- **Crates:** two new workspace crates, `data-avalanche-kafka` (the client, moved from
  `sink-kafka`) and `data-avalanche-source-kafka`. No new external dependency.
- **Touched crates:** `data-avalanche-core`, `-config`, `-pipeline`, `-sink-kafka`, `-source-pg`,
  `-source-mysql`, `-codec`, `-api`, `-cluster`, `data-avalanche`, `xtask`.
- **What changes for users and readers:**
  - Config: `source.type: kafka` and its block. `source.host`, `db` and the credentials become
    optional, required as before for PostgreSQL and MySQL.
  - API: `/v1/pipelines/{id}`'s `source.detail` gains the `kafka` form (no `openapi.json` change:
    the detail is untyped JSON there).
  - Not changed: the wire, the table formats and the console (M21e shows the Kafka detail).
- **No new `HaltReason` variant** (D-M21b.6).

**Spec:**
- `doc/specs/Configuration_Specification.md` §9.2, §11.2 and §13 (S-M21b.1–4).
- `doc/specs/Data-Flow.md`: a new Phase 2c, and the CdcEvent, Phase 3, Phase 5, state layout and
  lineage lines (S-M21b.5–6).

  These patches are **approved and applied** (Oleksii, 2026-12-26, with the plan), in their own
  spec commit before Task 1. One addition beyond the patch text: Configuration's change list
  gains its item 39 for them, as every milestone's spec patches add one.
- Design records:
  - `doc/research/Sources_and_Sinks_Expansion.md` §7 (the Kafka source), §7.1 (the replay),
    §11 (probe K8);
  - `doc/v1.5/M21a-source-capabilities.md` (the replay contract, D-M21a.5's I2);
  - `doc/v1.5/README.md` item 2.
- Evidence:
  - probe K8, committed with this plan (`prototypes/stream-capability/tests/probe_k8.rs`, README
    "K8");
  - the spike below.

## Global Constraints

- **Names and signatures** (core: the source types re-exported at the crate root; the position
  types in `core::position`, re-exported there as `Lsn` and `GtidSet` are):
  - `pub struct PartitionOffset { pub next: u64, pub fingerprint: Option<i64> }`, `Copy`.
    - `PartitionOffset::after(offset: u64, timestamp: Option<i64>) -> Self` is `next = offset + 1`.
    - `fingerprint` is the message's own timestamp, in milliseconds since the Unix epoch.
  - `pub struct KafkaOffsets(BTreeMap<String, BTreeMap<u32, PartitionOffset>>)`, `Default`, with:
    - `new`; `next(topic, p) -> u64` (0 when absent); `get`; `set`; `topic(topic)`; `topics()`;
      `iter()` (`(&str, u32, &PartitionOffset)` in topic and partition order); `is_empty`;
      `only(topics)`;
    - `covers` (pointwise `>=`, absent = 0);
    - `union` (the larger `next`, its fingerprint with it);
    - `intersect` (the smaller `next`, its fingerprint with it; a partition one side lacks is
      dropped, which is offset 0).
  - `KafkaOffsets`' `Display` and `FromStr`:
    - the text is `<topic>/<partition>=<next>[@<ms>]`, joined by `,`, in topic then partition order;
    - `""` is the empty position;
    - the error is `KafkaOffsetsParseError { input, reason }`, whose `Display` is `invalid Kafka
      position {input:?}: {reason}`.
  - `pub const TOPIC_NAME_MAX: usize = 249` and `pub fn topic_name_error(name: &str) ->
    Option<String>` move from `sink-kafka` to `core::position::kafka`; `sink-kafka` re-exports
    them.
  - `SourcePosition::Kafka(KafkaOffsets)`:
    - tag `kafka:` (`kafka:orders/0=42@1798274027656`);
    - `untagged()` is the offsets' text;
    - `covers`, `union` and `intersect` are pointwise with another Kafka position, and a
      `PositionError` with any other dialect.
  - `SourceSeq::Kafka { partition: u32, offset: u64 }`:
    - `partial_cmp` is `Some` only within one partition;
    - the lineage text is `{partition:010}:{offset:020}` (`0000000002:00000000000000000041`), which
      `parse_lineage` reads back;
    - `Display` is `p@o`.
  - `ServerIdentity::Kafka { cluster_id: String }`, serde tag `kafka`, `Display` `Kafka cluster
    <id>`.
  - `SourceDetail::Kafka(KafkaDetail)`:
    - `KafkaDetail { cluster_id: Option<String>, group: Option<String>, topics:
      Vec<KafkaTopicDetail> }`;
    - `KafkaTopicDetail { topic: String, table: String, partitions: Vec<KafkaPartitionDetail> }`;
    - `KafkaPartitionDetail { partition: u32, position, low_watermark, high_watermark,
      last_stable, lag: Option<u64> }`;
    - `lag` is `last_stable − position`, saturating at 0; `group` is `None` when `commit_offsets`
      is off.
- **Config** (`data-avalanche-config`):
  - **The engine:** `SourceType::Kafka`, text `kafka`.
  - **`Source`:**
    - `host: Option<String>`, `db: Option<String>`, `credentials: Option<Credentials>`; each is
      `None` iff `type = kafka`;
    - `kafka: Option<SourceKafka>`, set iff `type = kafka`.
  - **Accessors:**
    - `host() -> &str` and `db() -> &str`, both `""` for Kafka;
    - `credentials() -> Result<&Credentials, String>`, whose `Err` text is `a kafka source has no
      database credentials`;
    - `location() -> String`: `host/db`, or for Kafka `<first broker>/<prefix>`. It is the lineage's
      `_source_db`. The cluster's metric labels `source_host` and `source_db` are its two halves
      (`controller.rs`).
  - **`SourceKafka`:** `{ client: KafkaClient (flattened), topic: String, prefix: Option<String>,
    group_id: String, commit_offsets: bool, offset_reset_action: OffsetResetAction, heartbeat:
    Duration }`. The defaults:
    - `topic`: `KAFKA_SOURCE_TOPIC_DEFAULT = "{prefix}.{schema}.{table}"`;
    - `group_id`: `kafka_group_default(id) = "data-avalanche.<id>"` (an empty value is absent);
    - `commit_offsets`: `true`;
    - `offset_reset_action`: `error`;
    - `heartbeat`: `60s`.
  - **Rules:** V-162 to V-168 (S-M21b.4) as the registry's texts. V-001, V-003, V-019, V-117, V-144,
    V-148, V-149 and V-152 are extended to the source.
    - A rule text that names more than one path separates the alternatives with ` / ` (xtask's
      rule-path parser).
    - The registry holds 162 rules.
  - **`mask`:** hides `source.kafka.sasl.password` and `source.kafka.tls.key`, as the sink's are
    hidden.
- **The refusal** (`crates/data-avalanche/src/wiring.rs`, the factory's `build`), verbatim:
  `source.type kafka can't start yet: the Kafka source has no message decoders in this build`.
- **The consumer's settings** (`consumer::config`), after the client's:
  - `group.id` = `group_id`;
  - `enable.auto.commit=false`, `enable.auto.offset.store=false`;
  - `auto.offset.reset=error`;
  - `isolation.level=read_committed`;
  - `enable.partition.eof=false`;
  - the stream's `statistics.interval.ms` = `min(heartbeat, 30 s)`.

  V-166 refuses these in `properties`, together with their aliases (`metadata.broker.list`,
  `auto.commit.enable`), `security.protocol`, every key with `sasl` or `ssl` in it, and
  `plugin.library.paths`.
- **Start codes**, the `Permanent` error's prefix, each followed by `: <what>; set
  source.kafka.offset_reset_action: re_snapshot to read the topics again from their start`:
  - `KAFKA_OFFSET_OUT_OF_RANGE`: `<topic>/<p> at offset <n> is outside its log (<low>..<end>)`;
  - `KAFKA_SOURCE_CHANGED`: either `the checkpoint was read on <identity>, the brokers are
    <identity>`, or `<topic>/<p>: the message at offset <n> has timestamp <t>, not <ts>: the
    topic was deleted and created again` (`no message at offset <n>` when none comes);
    *superseded in part by the review (see Deviations, I2/I3, fix wave 2): "no message" is now
    an offset past the log's end, `…: no message at offset <n> (the log ends at <end>): the
    topic was deleted and created again, or its log truncated`; a read with no answer is
    `Transient`;*
  - both are exported from `data-avalanche-source-kafka` as `OFFSET_OUT_OF_RANGE` and
    `SOURCE_CHANGED`.

  Under `re_snapshot`:
  - the plan is `StartPlan::Snapshot { from: <each partition at its end>, reason:
    PositionLost | SourceChanged }`;
  - the warning is `<what>: the topics are read again from their start`.

  A fingerprint whose message is gone (another offset comes first) warns `<topic>/<p>: the
  message at offset <n> is gone (compacted?), the next is at <o>: the topic's identity isn't
  checked`, and the start resumes. *(Since the review, the message before such an offset is
  read too: see Deviations, R15.)*
- **The KS-P1 halt:** `HaltReason::NotReplicable` (`TABLE_NOT_REPLICABLE`), reason verbatim:
  `a key's changes came at <seq> and <seq>, whose order is unknown (a Kafka key in two partitions
  of its topic, after the topic's partitions were added or its key changed); re-snapshot the
  table`. *Superseded by the review (Deviations, I6): a re-snapshot replays the same order, so
  the reason no longer advises one.*
- **Unchanged:**
  - every PostgreSQL and MySQL path, apart from the accessors;
  - the sinks;
  - the console;
  - `openapi.json`;
  - the state's documents.
- **Gates** (before each commit):
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`;
  - `cargo xtask docs` when the config's documented keys or rules change (Task 4).

  The integration gate is `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-kafka`, run
  against test-infra's `kafka` (PLAINTEXT, `localhost:59092`). No E2E run: the start is refused.
  The commits are one per task, plus the probe, plan and spec commits.

## Review Focus

1. **A topic deleted and created again under a stopped pipeline.** Expected: the start refuses
   with `KAFKA_SOURCE_CHANGED`, never resumes into the new topic's messages. Pinned by Task 5's
   `a_topic_created_again_is_another_source`.
2. **Retention deleted messages the pipeline hadn't read.** Expected:
   `KAFKA_OFFSET_OUT_OF_RANGE` under `error`; under `re_snapshot`, a replay from the topics'
   start. Pinned by Task 5's `an_offset_retention_deleted_is_out_of_range` (both actions).
3. **A key read from two partitions within one flush** (partitions added to a keyed topic).
   Expected: the table halts `TABLE_NOT_REPLICABLE` and the key isn't rolled back to whichever
   change arrived last. Pinned by Task 2's `a_kafka_key_from_two_partitions_halts_the_table`.
4. **A table replaying while another streams.** Expected: the other's live change is delivered,
   and the replayed table's own live change, sent mid-replay, comes only after its last chunk. Pinned by
   Task 6's `a_table_streams_while_another_replays_and_the_replayed_one_waits`.
5. **Partitions added to a topic under a running stream.** Expected: their messages are streamed
   from offset 0, and the position names them. Pinned by Task 5's
   `a_partition_added_is_streamed_from_its_start`.

## Decisions and rulings

- **D-M21b.1 — the seam, and the start refused** (Oleksii, 2026-12-26, over shipping the
  decoders in M21b).
  - M21b ends at a `Decoder` trait. The stream, the positions, the replay and the checks are
    tested against real Kafka with a JSON test decoder.
  - A `type: kafka` config validates, so the generated reference documents it. The factory then
    refuses the start, with the sentence above, until M21c wires a decoder.
- **D-M21b.2 — a topic created again is detected by a fingerprint** (Oleksii, 2026-12-26, over
  topic ids and over no check):
  - The position keeps each partition's last message timestamp, and a start reads that message
    again.
  - Topic ids exist only through raw FFI (`rd_kafka_DescribeTopics`), and the workspace forbids
    `unsafe`. Without a check, K8c's silent read of another topic's messages would land in the
    sink as if they continued the old ones.
  - Known limits, each a warning or documented:
    - a message compacted away can't decide;
    - a topic copied again with the producer's timestamps kept (MirrorMaker) passes as the same.
- **D-M21b.3 — the cluster id is a second check, not the identity** (K8f: the default
  `apache/kafka` image gives every deployment the same id). The fingerprint is the check that
  matters. The id still catches a pipeline pointed at Redpanda or at a cluster set up with its own
  id.
- **D-M21b.4 — each message is its own transaction.**
  - `Begin.txn` is the single-partition position after it, and `Commit.commit_pos` is the
    stream's whole position.
  - `commit_seq` is the message's `SourceSeq::Kafka`, and `xid` is a counter.
  - The guard's "landed" (S-M19a.3) is then exact per message, and a crash replays at most the
    messages past the checkpoint.
  - Grouping messages into Debezium's source transactions (its transaction topic) is KS-P2's
    later work, not 1.5.0's.
- **D-M21b.5 — the checkpoint is `Store::Position`.** The index's "a checkpoint document for the
  offsets" is the existing `replication/position.json`: it stores a tagged position, a server and
  a `_seq`, which is everything a Kafka checkpoint needs. `Settings::new`'s `None => Store::Position`
  already covers Kafka.
- **D-M21b.6 — KS-P1 halts, with an existing code.**
  - The index offered two ways: the Debezium `source` block's order, or a halt.
  - The `source` block is the decoder's (M21c). M21b halts, in the buffer, when a key's buffered
    image and the next change have no order (`partial_cmp` is `None`: two partitions). It checks
    both layers, before anything is changed.
  - The code is `TABLE_NOT_REPLICABLE`, not a new variant: a 1.5 halt document stays readable by
    1.4, which the upgrade runbook's rollback rule needs.
  - Known limit: across flushes the order isn't checked. The earlier flush's image is in the sink,
    and the later arrival wins, as it does after any partition change.
- **D-M21b.7 — replayed events keep their own `_seq`** (closes M21a's I2, D-M21a.5's limit). A
  replay chunk's events stand at the frontier's `_lsn` as before, each with its message's `_seq`.
  A keyset chunk's rows keep the chunk's (`Image.seq: None`).
- **D-M21b.8 — `made_order` on Kafka:** `_lsn` is the frontier, and `_seq` is the last commit's
  (`known`), else `Kafka { 0, 0 }`. A Kafka `_seq` orders only within a partition, so a job's `T`
  is ordered by `_op` against rows of other partitions. This is the same rule as MySQL's GTID mode
  before its first commit.
- **D-M21b.9 — the start's checks and `offset_reset_action`.**
  - The order is the cluster id, then the fingerprints, then the range: a topic created again also
    has offsets out of range, and "changed" is the truer cause.
  - Under `re_snapshot` the recovery starts at each partition's end, with the tables replayed (as
    `snapshots.mode` says for a recovery). This is `binlog_purge_action`'s shape.
  - A partition the checkpoint lacks, in a topic it names, is at offset 0. If retention removed
    its start, that is out of range too: those messages were never read.
- **D-M21b.10 — the group is librdkafka's requirement, never joined** (K8a).
  - With `commit_offsets` on, each durable position is committed asynchronously, only for lag
    tools. A failure is logged and changes nothing: the state is the truth.
  - `detail().group` names the group only when it is written.
- **D-M21b.11 — discovering partitions, and fairness.**
  - At each `source.kafka.heartbeat` the stream reads the metadata and `incremental_assign`s a new
    partition from offset 0 (K8d).
  - The `select!` polls the heartbeat and the replay ticks before `recv()`. Each tick is ready
    once per interval, so a steady flow of messages can't starve discovery or a replay's end.
- **D-M21b.12 — where a replay ends.**
  - It ends at the checkpoint's offset, or for a table the checkpoint doesn't name, at the last
    stable offset when the stream opened. A `read_committed` client's watermark is the last
    stable offset (K8e), so an open producer transaction's records come live after the replay.
  - Every 200 ms the stream compares each replaying partition's `position()` with its end, so a
    tail of transaction markers alone finishes (K8a).
  - A table the checkpoint doesn't name enters the position at its end, with a `KeepAlive` at
    open, so the frontier names every table at once. Otherwise the next start would take the
    table for new.
- **D-M21b.13 — the heartbeat.**
  - `Settings::heartbeat` takes `source.kafka.heartbeat`.
  - `retained()` reads the cluster's metadata and returns `None` (nothing is retained for the
    pipeline), so the session's watchdog hears whether the cluster answers.
  - `detail()` is the stream's statistics, sent every `min(heartbeat, 30 s)`.
- **D-M21b.14 — one client crate.** `data-avalanche-kafka` holds `KafkaClient`, `Security`,
  `Sasl`, `SaslMechanism`, `Tls`, `RESERVED`, and `KafkaClient::from_config(&config::KafkaClient)`.
  - `sink-kafka` re-exports them.
  - The wiring's `kafka_client` calls `from_config` (the 30 lines it held move there).
- **D-M21b.15 — the config's shape.**
  - `host`, `db` and `credentials` become `Option`, with accessors. Every engine's code calls
    `host()` / `db()` / `credentials()?`, and a database connector built for a Kafka source fails
    on the credentials, never silently.
  - `location()` is the lineage's `_source_db` (`settings.rs`), and the metric labels take its two
    halves, so a Kafka pipeline's series name its first broker and its prefix.
  - In `/v1/pipelines/{id}`, a Kafka source's `host` and `db` are `null`. The console treats the
    unknown engine as MySQL until M21e.
- **D-M21b.16 — left to later milestones:**
  - M21c: the decoders and the registry; `augment` (a schema change: `Permanent` now); the
    Debezium `source` block's order; heartbeat messages (`Decoded::Skip`).
  - M21d: E2E, the docs site's page, the upgrade runbook's rollback rule for a Kafka source.
  - M21e: the console's Kafka detail.
  - Not planned: a cross-flush KS-P1 check, and cloning the position once per message (a
    measured cost first).

## Spec patches (approved and applied 2026-12-26)

**S-M21b.1 — Configuration §9.2.** The first paragraph becomes:

> Common fields plus exactly one engine block (`postgres`, `mysql` or `kafka`), selected by
> `type`. Every `mysql` field has a default, so an absent `mysql` block means all defaults;
> `postgres` and `kafka` have required fields (`publication`, `slot`; `brokers`), so their blocks
> must be present (V-001). A Kafka source reads brokers, not a database: `host`, `port`, `db`,
> the credentials and the `ssl_*` keys are refused with it (V-162).

The YAML block gains `kafka:    { ... }     # iff type=kafka`. In the table:
- **`type`:** becomes enum `postgres`\|`mysql`\|`kafka`; Notes: `Selects the engine block.
  kafka reads change topics (Debezium's, or a Kafka sink's): §9.2.3.`
- **`host` and `db`:** Required becomes `yes (resolvable); not with kafka (V-162)`.
- **`user`, `password` and `credentials_file`:** each row's Notes gains `Not with kafka (V-162).`
- **`toast_strategy`:** `Ignored for MySQL.` becomes `Ignored for MySQL; refused with kafka
  (V-168), which can't read a row back.`

**S-M21b.2 — Configuration, a new §9.2.3** after §9.2.2:

> #### 9.2.3 `source.kafka` (iff `type = kafka`)
>
> Change topics as tables: Debezium's (`<topic.prefix>.<schema>.<table>`), or a Kafka sink's.
> Each topic whose name fills `topic` is the table it names, selected by `tables.include` and
> `exclude` as `schema.table` (V-117); a topic with `_data_avalanche_` in its name (a sink's
> markers) never is. The consumer assigns the partitions itself (the pipeline's lease is the
> assignment: no consumer-group rebalance), reads `read_committed`, and treats each message as
> one transaction. The position is each partition's next offset and the last message's timestamp
> (`Data-Flow.md` Phase 2c). A table's snapshot is its topic replayed from the earliest offset
> (Phase 1), so it holds what the topic's retention kept.
>
> | Field | Type | Required | Default | Mutability | Notes |
> |---|---|---|---|---|---|
> | `brokers` | list of `host:port` | **yes** | — | PR | The bootstrap brokers. ≥ 1 (V-144). |
> | `topic` | string | no | `{prefix}.{schema}.{table}` | PR | A template of `{prefix}`, `{schema}` and `{table}`, naming `{schema}` and `{table}` once each, the rest a topic name's characters, without `_data_avalanche_` (V-164). Debezium's MySQL topics name the database where the template says `{schema}`. A name that fills the template more than one way is left out, with a warning. |
> | `prefix` | string | with `{prefix}` in `topic` | — | PR | Debezium's `topic.prefix`, or a Kafka sink's `sink.prefix`. Required when `topic` names `{prefix}` and refused otherwise; 1–200 of a topic name's characters (V-165). |
> | `security_protocol` | enum `plaintext`\|`ssl`\|`sasl_plaintext`\|`sasl_ssl` | no | `sasl_ssl` | PR | As `sink.kafka`'s (V-148). A broker without authentication needs `plaintext` set. |
> | `sasl.mechanism` / `sasl.user` / `sasl.password` / `sasl.credentials_file` | as `sink.kafka`'s | with `sasl_*` | `scram-sha-512` | PR | V-148, V-149, V-152. The password is a secret. |
> | `tls.ca` / `tls.cert` / `tls.key` | PEM (§4.4) | no | the system's roots / none | PR | Only with `ssl` or `sasl_ssl`; `cert` and `key` together (V-149). |
> | `properties` | map<string,string> | no | `{}` | PR | librdkafka consumer settings. The ones the source sets (`bootstrap.servers`, `group.id`, `enable.auto.commit`, `enable.auto.offset.store`, `auto.offset.reset`, `isolation.level`, `enable.partition.eof`, `statistics.interval.ms`, `security.protocol`), their aliases, every key with `sasl` or `ssl` in its name, and `plugin.library.paths` are refused (V-166). |
> | `group_id` | string | no | `data-avalanche.<id>` | PR | The consumer group the offsets are committed to, so that lag tools see the progress. Never joined: librdkafka needs a group for a manual assignment. |
> | `commit_offsets` | bool | no | `true` | R | Commit each durable position to `group_id`. The pipeline resumes from its own state either way; a failed commit is logged. |
> | `offset_reset_action` | enum `error`\|`re_snapshot` | no | `error` | R | The stored position can't be resumed: retention deleted messages the pipeline hadn't read (`KAFKA_OFFSET_OUT_OF_RANGE`), or the topics aren't the ones it read (another cluster, or a topic deleted and created again: `KAFKA_SOURCE_CHANGED`). `error` halts the pipeline with the code. `re_snapshot`: a recovery from each partition's end, the tables replayed as `snapshots.mode` says for a recovery (none under `never`, a warning naming the gap). V-163. |
> | `heartbeat` | Duration | no | `60s` | R | How often the stream looks for partitions added to its topics, reads the cluster for the stream watchdog, and refreshes the source's detail. 1 s – 10 m (V-167). |

**S-M21b.3 — Configuration §11.2.**
- **The engine column:** in the source table, every `Both` row that applies to the Kafka source
  too (the identifier, the partitioning and the lineage-collision rows) says `Every source`. The
  catalog row says `PostgreSQL, MySQL`.
- **The rows added after the MySQL ones:**

| Engine | Requirement | Severity (at start) | Rationale |
|---|---|---|---|
| Kafka | The brokers answer; each table's topic exists | error → halt pipeline (unreachable) / a pattern of `tables.include` that no topic fills: warning | The cluster's metadata is the catalog. |
| Kafka | The cluster's id is the one the checkpoint recorded | error → halt pipeline (`KAFKA_SOURCE_CHANGED`) / with `offset_reset_action: re_snapshot` a recovery | Offsets mean something only in their cluster. Two default deployments can report the same id, so this is a second check. |
| Kafka | The message before each stored offset still has the timestamp the position recorded | error → halt pipeline (`KAFKA_SOURCE_CHANGED`) / `re_snapshot` a recovery / the message gone (compacted) → warning, resumed | A topic deleted and created again restarts its offsets, and a stored offset inside the new log reads it silently (probe K8c). |
| Kafka | Each stored offset is inside its partition's log (from its oldest offset to its end) | error → halt pipeline (`KAFKA_OFFSET_OUT_OF_RANGE`) / `re_snapshot` a recovery | Retention deleted messages the pipeline hadn't read. |

**S-M21b.4 — Configuration §13.**
- **13.1:**
  - V-001's text ends `…: postgres and kafka must be present; an absent mysql block means all
    defaults. (The foreign block: V-003.)`.
  - V-003's path is `source.{postgres,mysql,kafka}`.
  - A row added: `| V-162 | source.host, port, db, user, password, credentials_file, ssl_mode,
    ssl_cert, ssl_key, ssl_ca, when source.type = kafka | Not allowed: a Kafka source reads
    brokers (source.kafka), not a database. | error | pipeline |`.
- **13.2:**
  - V-144's path gains `, source.kafka.brokers`.
  - V-149's path gains `, source.kafka.sasl, source.kafka.tls`.
- **13.3:**
  - V-019 is `∈ {postgres, mysql, kafka}`.
  - V-148's path gains ` / source.kafka.security_protocol, sasl.mechanism` (the same domains).
  - Rows added:
    - V-163: `source.kafka.offset_reset_action` `∈ {error, re_snapshot}`.
    - V-164: `source.kafka.topic`, `A template of {prefix}, {schema}, {table} and a-z, A-Z, 0-9,
      '.', '_', '-', naming {schema} and {table} once each (a topic's name gives its table);
      without "_data_avalanche_".`.
    - V-165: `source.kafka.prefix`, `Required when source.kafka.topic names {prefix} (the default
      does) and not allowed otherwise; 1–200 characters of a-z, A-Z, 0-9, '.', '_' and '-'.`.
    - V-166: `source.kafka.properties`, `No key the source sets (bootstrap.servers, group.id,
      enable.auto.commit, enable.auto.offset.store, auto.offset.reset, isolation.level,
      enable.partition.eof, statistics.interval.ms, security.protocol), none of their librdkafka
      aliases (metadata.broker.list, auto.commit.enable), no key with sasl or ssl in its name, and
      no plugin.library.paths.`.
    - V-167: `source.kafka.heartbeat`, `1s – 10m.`.
- **13.4:**
  - V-117's path is ``tables.include/exclude globs, when `source.type = postgres` or `kafka` ``;
    its text is unchanged.
  - V-152's path is `sink.kafka.sasl.mechanism / source.kafka.sasl.mechanism, plain with
    security_protocol sasl_plaintext`.
  - A row added: `| V-168 | source.toast_strategy = re_query, when source.type = kafka | Not
    allowed: a Kafka source can't read rows back by key (its capabilities, Data-Flow Phase 0 step
    4). | error | pipeline |`.

  Every new row is `error`, locus `pipeline`.

**S-M21b.5 — Data-Flow, a new section "Phase 2c — Streaming: Kafka"** after Phase 2b:

````
## Phase 2c — Streaming: Kafka

```
Consumer (source.kafka; one per stream, its partitions assigned by hand)
│
├─► group.id = source.kafka.group_id, never joined (librdkafka needs one to assign); no
│   subscribe, no rebalance: the pipeline's lease is the assignment
├─► isolation.level=read_committed (aborted transactions are never read; an open one holds
│   the partition at its last stable offset), auto.offset.reset=error (a lost position is an
│   error, never a jump), no auto-commit
│
├─► assign each table's partitions at the checkpoint's next offsets (a partition the position
│   doesn't name: offset 0); a table to snapshot is replayed from the earliest offset
│   (Phase 1)
│
├─► each message is one transaction:
│   Begin   (txn = its partition at offset + 1)
│   Change  (the decoder's: op, before, after, commit time — the source's, else the message's
│            timestamp), or a skip (a tombstone, a heartbeat: the position advances), or the
│            table's halt (a message that can't be decoded)
│   Commit  (the stream's position: every partition's next offset)
│
├─► each heartbeat: the cluster's metadata; a partition added to a topic is assigned from
│   offset 0 (a manually assigned consumer is told of none)
│
└─► acknowledge: with commit_offsets, the durable position is committed to the group, for
    lag tools only
```

**Position.** For each partition of each topic: the next offset, and the timestamp of the
message before it (the last read), its **fingerprint**: `kafka:orders/0=42@1798274027656,…`. An
absent partition is at offset 0; one position covers another pointwise. The checkpoint is
`replication/position.json` with the cluster id.

**At start**, the stored position is checked, in order:
1. the cluster id against the recorded one;
2. each partition's fingerprint: the message at `next − 1` is read again, and another
   timestamp, or no message, means the topic was deleted and created again (its offsets started
   over);
3. each offset against the partition's log.

The first two are `KAFKA_SOURCE_CHANGED` and the third `KAFKA_OFFSET_OUT_OF_RANGE`: a halt, or
with `offset_reset_action: re_snapshot` a recovery from each partition's end, the tables
replayed. A fingerprint whose message is gone (compacted) can't decide: a warning, and the start
resumes.

**Order.** `_seq` is `(partition, offset)` and orders only within a partition. The collapse
needs a key's changes ordered: a key whose buffered image and next change come from two partitions
of its topic (partitions added, or a key changed upstream) halts the table
(`TABLE_NOT_REPLICABLE`) rather than keep whichever arrived last. Across flushes the later
arrival wins.
````

**S-M21b.6 — Data-Flow, the lines that name each source:**
- **CdcEvent:**
  - `source_pos`'s comment gains `; Kafka its partition at offset + 1`;
  - `change_seq`'s gains `/ Kafka (partition, offset)`;
  - the line above the block becomes `Every source produces the same intermediate type.`
- **Phase 3, Collapse:** a sentence at the end of the first paragraph: `A Kafka source's _seq
  orders only within a partition: a key whose two images can't be ordered halts the table
  (Phase 2c).`
- **Phase 5:** a third block after MySQL's:
  ```
  **Kafka:**
  1. Update the local position to the flush frontier (each partition's next offset and
     fingerprint)
  2. Persist it to state storage (replication/position.json)
  3. With source.kafka.commit_offsets, commit it to the consumer group (for lag tools; the
     persisted position is the resume point)
  ```
  The checkpoint rule's "(step 2 for both sources)" becomes "(step 2 for every source)".
- **State layout:** `position.json`'s line gains `; Kafka: kafka:<topic>/<partition>=<next>@<ms>,…
  + the cluster id`.
- **Data Lineage:**
  - `_lsn` gains `; Kafka: the message's partition and next offset (<topic>/<p>=<o>)`;
  - `_seq` gains `, Kafka <partition, 10 digits>:<offset, 20 digits> (it sorts within a partition
    only)`;
  - `_source_db` becomes `host/database from pipeline source config; Kafka: the first broker and
    the prefix`;
  - the Order paragraph gains `Kafka: _seq orders each partition's events; events of two
    partitions have no order.`

## File map

| File | Change | Task |
|---|---|---|
| `crates/data-avalanche-core/src/position/kafka.rs` | new: `PartitionOffset`, `KafkaOffsets`, `TOPIC_NAME_MAX`, `topic_name_error`; tests | 1 |
| `crates/data-avalanche-core/src/position/mod.rs` | `SourcePosition::Kafka` in every match; the tag; re-exports; test | 1 |
| `crates/data-avalanche-core/src/event.rs` | `SourceSeq::Kafka`: order, lineage, `Display`; test | 1 |
| `crates/data-avalanche-core/src/source.rs`, `lib.rs` | `ServerIdentity::Kafka`; `SourceDetail::Kafka`, `KafkaDetail`, `KafkaTopicDetail`, `KafkaPartitionDetail`; re-exports | 1 |
| `crates/data-avalanche-codec/src/debezium.rs` | the Kafka arm (`None`: no Debezium `source` block of ours for it) | 1 |
| `crates/data-avalanche-source-mysql/src/position.rs` | `Pg(_) \| Kafka(_)` refused | 1 |
| `crates/data-avalanche-api/src/snapshots.rs` | the Kafka arms | 1 |
| `crates/data-avalanche-pipeline/src/batch.rs` | `made_order`'s Kafka arm; test | 2 |
| `crates/data-avalanche-pipeline/src/session/snapshot.rs` | `Image.seq`; a replayed event's own `_seq`; test | 2 |
| `crates/data-avalanche-pipeline/src/buffer.rs` | `ordered` (KS-P1); test | 2 |
| `crates/data-avalanche-kafka/` (new: `Cargo.toml`, `src/lib.rs`, `src/client.rs` moved by `git mv` from `sink-kafka`) | the shared client, `from_config` (its test `from_config_takes_every_setting`: Task 4) | 3, 4 |
| `crates/data-avalanche-sink-kafka/` (`Cargo.toml`, `lib.rs`, `config.rs`, `registry.rs`) | the client from `data-avalanche-kafka`, re-exported | 3 |
| root `Cargo.toml`, `Cargo.lock` | the workspace member and dependency `data-avalanche-kafka` | 3 |
| `crates/data-avalanche/src/wiring.rs` | `kafka_client` calls `from_config` (Task 3); the refusal and its test (Task 4) | 3, 4 |
| `crates/data-avalanche-config/src/` (`enums.rs`, `raw.rs`, `merge.rs`, `walk.rs`, `resolved.rs`, `build.rs`, `rules/structure.rs`, `rules/domain.rs`, `rules/cross.rs`, `external.rs`, `registry.rs`, `field_docs.rs`, `mask.rs`) | `source.type: kafka`, the block, the `Option` fields and accessors, V-162–V-168, the extended rules | 4 |
| `crates/data-avalanche-config/tests/` (`load.rs`, `rules/cases.rs`, `rules/domain.rs`) | the `kafka_delta` base; the rule cases | 4 |
| `crates/data-avalanche-source-pg/src/` (`connect.rs`, `slot.rs`), `tests/pg/` (`resolve.rs`, `stream.rs`, `tls.rs`) | the accessors; `Some(...)` in the tests | 4 |
| `crates/data-avalanche-source-mysql/src/` (`connect.rs`, `catalog.rs`, `stream.rs`) | the accessors | 4 |
| `crates/data-avalanche-cluster/src/` (`controller.rs`, `reconciler.rs`) | the labels from `location()`; `Some(...)` in the tests | 4 |
| `crates/data-avalanche-api/src/snapshots.rs` | `p.source.db()` | 4 |
| `crates/data-avalanche-pipeline/src/settings.rs` | `location()`; `key()`'s Kafka arm; the heartbeat; test | 4 |
| `xtask/src/config.rs`, `xtask/src/rules.rs` | the `source.kafka` blocks; the V-148 expectation | 4 |
| `docs/src/content/docs/reference/configuration.md`, `validation-rules.md` | regenerated (`cargo xtask docs`) | 4 |
| `crates/data-avalanche-source-kafka/` (new: `Cargo.toml`, `src/lib.rs`, `template.rs`, `decode.rs`, `consumer.rs`, `connector.rs`, `stream.rs`, `tests.rs`) | the source | 5, 6 |
| `doc/specs/Configuration_Specification.md`, `doc/specs/Data-Flow.md` | S-M21b.1–6 (applied) | spec commit |
| `prototypes/stream-capability/` (`tests/probe_k8.rs`, `README.md`, `Cargo.toml`, `Cargo.lock`) | probe K8 | probe commit |
| `doc/research/Sources_and_Sinks_Expansion.md` | §7 as built (positions, the fingerprint, KS-P1); §11.2's K8 row | probe commit, 7 |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | §111; DA-SRC-43 🔄 | 7 |
| `doc/v1.5/README.md` | the index rows (M21a merged, M21b) | plan commit, 7 |

## Verification (where the code came from)

Spike: a detached worktree of `origin/main` at `e8bbba4`
(`/private/tmp/claude-501/s/285969122695/scratchpad/m21b-spike`). Its diff is the replay patch,
`/private/tmp/claude-501/s/285969122695/scratchpad/m21b-verify.patch`; each task's code is the
patch's part for its files (the file map). Task 5 and Task 6 share `stream.rs`, `connector.rs`
and `tests.rs`; Task 5 takes the patch's version without the `Replaying` paths
(`open_replaying` with replays refuses as M21a's default does), and Task 6 adds them.

Measured there, 2026-12-26:
- `cargo fmt --all --check` passes. Both clippy runs are clean: workspace, and `-p
  data-avalanche --features e2e-hooks`. `cargo xtask docs` writes the two reference pages, and
  the workspace's stale-page test passes.
- `cargo test --workspace` (hermetic, `DATA_AVALANCHE_SKIP_GCS=1`): 2,321 passed, 0 failed.
  `from_config_takes_every_setting` was added after that run and ran with its crate (4 passed).
- `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-kafka`, against test-infra's Kafka:
  12 passed, twice in a row. Then `a_cluster_that_doesn_t_answer_fails_the_heartbeat_s_read` was
  added, and the retention test given its `re_snapshot` half, and the run repeated: 13 passed,
  twice. The 13 are 10 against the broker, 1 hermetic and the
  2 template tests.
- The new tests (beside the config's rule cases, which are rows of the existing case tables):
  - core: the six in `position/kafka.rs` (Task 1), `a_kafka_position_combines_only_with_a_kafka_position`,
    `a_kafka_seq_orders_within_its_partition_only`;
  - pipeline: `a_kafka_key_from_two_partitions_halts_the_table`,
    `a_kafka_pipeline_keeps_a_position_document`. `made_events_stand_after_the_frontiers_changes`
    and `a_changelog_replay_appends_the_log_s_events_with_their_ops` are extended;
  - kafka: `from_config_takes_every_setting`;
  - source-kafka: the 13 above;
  - binary: `a_kafka_source_is_refused_until_its_decoders_land`.
- Probe K8: 7 tests passed in 190.7 s on the three brokers (README "K8").
- What the spike found:
  - The test helper first stopped at a transaction's change, before its `Commit`. The positions
    it read were one message short: the resumed stream re-read a message, and the group's
    committed offset was 1, not 2. `take` now reads on through the `Commit`. It was the tests'
    bug, not the stream's.
  - The first `select!` polled `recv()` first (`biased`). Under a steady flow the heartbeat, and so
    partition discovery, would never run. Hence D-M21b.11's order.
  - The pipeline's heartbeat ignored `source.kafka.heartbeat` (60 s always), and `retained()`
    asked nothing, so the watchdog heard an answer from a cluster that might be gone. Hence
    D-M21b.13 and `a_cluster_that_doesn_t_answer_fails_the_heartbeat_s_read`.
  - An empty `group_id` is dropped to absent by the config's loader, so V-167 lost its group
    half: the default applies.
  - xtask's rule-path parser reads ` / ` as the separator of alternative paths: V-148's and
    V-152's texts use it.
  - V-166 first refused `topic.metadata.refresh.interval.ms`, which the source doesn't set; it
    was dropped from the list.

## Tasks

### Task 1: The Kafka position, its order and its identity (core)

**Files:**
- Create: `crates/data-avalanche-core/src/position/kafka.rs`
- Modify: `crates/data-avalanche-core/src/position/mod.rs`, `event.rs`, `source.rs`, `lib.rs`
- Modify (exhaustive matches): `crates/data-avalanche-codec/src/debezium.rs`,
  `crates/data-avalanche-source-mysql/src/position.rs`, `crates/data-avalanche-api/src/snapshots.rs`

**Interfaces:**
- Produces: `PartitionOffset`, `KafkaOffsets`, `KafkaOffsetsParseError`, `TOPIC_NAME_MAX`,
  `topic_name_error`, `SourcePosition::Kafka`, `SourceSeq::Kafka`, `ServerIdentity::Kafka`,
  `SourceDetail::Kafka` and its three structs (Global Constraints).

- [ ] **Step 1: Write the failing tests.**
  - In `position/kafka.rs`:
    - `the_text_round_trips_in_topic_and_partition_order`: `"b/0=1,a/1=7,a/0=42@1798274027656"`
      prints as `"a/0=42@1798274027656,a/1=7,b/0=1"` and parses back; `""` is the empty position
      both ways.
    - `bad_text_is_refused`: `"a"`, `"a/x=1"`, `"a/0=x"`, `"a/0=1@x"`, `"a b/0=1"`, the duplicate
      `"a/0=1,a/0=2"` and `"/0=1"` are `Err`.
    - `covers_is_pointwise_and_an_absent_partition_is_at_zero`: `t/0=5,t/1=3` covers `t/0=5`,
      `t/0=4,t/1=3`, `t/2=0` and the empty position, not `t/0=6` or `t/2=1`; `t/0=1,u/0=9` doesn't
      cover `t/0=2`.
    - `union_takes_the_later_place_and_its_fingerprint`: `t/0=5@50,t/1=3@30` ∪
      `t/0=4@40,t/1=9@90,u/0=1` is `t/0=5@50,t/1=9@90,u/0=1`.
    - `intersect_takes_the_earlier_place_and_drops_what_one_side_lacks`: `t/0=5@50,t/1=3@30,u/0=2`
      ∩ `t/0=4@40,t/1=9@90` is `t/0=4@40,t/1=3@30`.
    - `a_topic_name_follows_kafka_s_rules`: `shop.public.orders` and 249 `a`s → `None`; `""`, `.`,
      `..`, `a b`, `a/b`, `é` → `Some`; 250 characters → a text naming 249.
  - In `position/mod.rs`: `a_kafka_position_combines_only_with_a_kafka_position`.
    `kafka:t/0=5,t/1=3`:
    - has dialect `kafka`;
    - covers `t/0=5`, not `t/2=1`; has `landed` `t/1=3`, not `t/1=4`;
    - ∪ `t/1=9` is `t/0=5,t/1=9`; ∩ `t/1=1` is `t/1=1`;
    - `covers` of `pg:0/1` is `Err`; `kafka:t/x=1` doesn't parse.
  - In `event.rs`: `a_kafka_seq_orders_within_its_partition_only`:
    - `(0,1) < (0,2)`; `(0,1)` against `(1,9)`, and against a `Pg` seq, is `None`;
    - `(3,42)`'s lineage is `0000000003:00000000000000000042` and parses back; its `Display` is
      `3@42`;
    - `(0,9)`'s lineage sorts before `(0,10)`'s.

    The existing bad-lineage sample becomes `"0000000010:0000000000000000004"` (19 digits), since
    the old one is now valid Kafka lineage.
- [ ] **Step 2: Run, expect the compile errors** (`cargo test -p data-avalanche-core`): the types
  don't exist.
- [ ] **Step 3: Implement** to the Global Constraints. `intersect` and `union` keep the chosen
  side's fingerprint with its `next`. The other crates' matches get their Kafka arm:
  - codec `debezium.rs`: `None`;
  - MySQL `position.rs`: `Pg(_) | Kafka(_)` → `Permanent`;
  - API `snapshots.rs`: the position's text, as for the other dialects.
- [ ] **Step 4: Run the gates.** `cargo test -p data-avalanche-core` passes, then the workspace.
- [ ] **Step 5: Commit** `feat(core): the Kafka position — per-partition offsets and their fingerprints, SourceSeq::Kafka, ServerIdentity::Kafka, SourceDetail::Kafka`.

### Task 2: The pipeline orders Kafka changes, and halts what it can't order

**Files:**
- Modify: `crates/data-avalanche-pipeline/src/batch.rs`, `buffer.rs`, `session/snapshot.rs`

**Interfaces:**
- Consumes: `SourceSeq::Kafka`, `SourcePosition::Kafka` (Task 1).
- Produces: `TableBuffer::apply` returns `AccumulatorError::Halt { reason: NotReplicable }` for
  an unordered key (D-M21b.6); `made_order`'s Kafka arm (D-M21b.8); `Image.seq` (D-M21b.7).

- [ ] **Step 1: Write the failing tests.**
  - `batch.rs`, `made_events_stand_after_the_frontiers_changes` extended. `kafka:t/0=5,t/1=3` with
    a known `Kafka {1, 2}` gives `(the frontier, Kafka {1, 2})`; without one, `_seq`
    `0000000000:00000000000000000000`.
  - `buffer.rs`, `a_kafka_key_from_two_partitions_halts_the_table`. Key 1 at `(0,5)`, committed;
    `(0,6)` updates it; key 2 at `(1,0)` is fine. Then an update of key 1 at `(1,1)` and a delete
    of key 1 at `(1,2)` each halt `TABLE_NOT_REPLICABLE`. The flush holds key 1's `(0,6)` image
    and key 2.
  - `session/snapshot.rs`, `a_changelog_replay_appends_the_log_s_events_with_their_ops` extended,
    with a helper `logged(w, table, column)` that `logged_ops` now calls: the logged `_seq`s
    strictly increase.
- [ ] **Step 2: Run, expect the failures** (`cargo test -p data-avalanche-pipeline --lib`):
  - `made_order` gives a binlog `_seq`;
  - the halt doesn't come;
  - the replay test's five `_seq`s are equal (measured: five times `00000000/0000017F`).
- [ ] **Step 3: Implement.**
  - **`made_order`:** a `SourcePosition::Kafka(_)` arm, with `MySqlGtid(_) | MariaDbGtid(_)` named
    where `_` was.
  - **`TableBuffer::ordered(&self, key, event)`:** `Err(Halt)` when `latest(key)` exists and
    `partial_cmp` is `None`. It is called in `apply` before any `put_open`: for a delete's key,
    for the upsert's key, and for a moved row's old key.
  - **`Image`:** gains `seq: Option<SourceSeq>`. `replay_chunk` sets `Some(e.change_seq)` and a
    keyset chunk `None`. The applied event's `change_seq` is `image.seq.unwrap_or(made_seq)`.
- [ ] **Step 4: Run the gates.**
- [ ] **Step 5: Commit** `feat(pipeline): Kafka's order — made_order on Kafka, replayed events keep their _seq, a key from two partitions halts its table (KS-P1)`.

### Task 3: One Kafka client crate for the sink and the source

**Files:**
- Create: `crates/data-avalanche-kafka/Cargo.toml`, `src/lib.rs`; move
  `crates/data-avalanche-sink-kafka/src/client.rs` there with `git mv`.
- Modify: root `Cargo.toml` (member, `[workspace.dependencies]`), `Cargo.lock`;
  `crates/data-avalanche-sink-kafka/Cargo.toml`, `src/lib.rs`, `src/config.rs`,
  `src/registry.rs`; `crates/data-avalanche/src/wiring.rs` (`kafka_client`).

**Interfaces:**
- Produces: `data_avalanche_kafka::{KafkaClient, Security, Sasl, SaslMechanism, Tls, RESERVED}`
  and `KafkaClient::from_config(c: &data_avalanche_config::KafkaClient) -> KafkaClient`.
  `data_avalanche_sink_kafka` re-exports them, with `TOPIC_NAME_MAX` and `topic_name_error`
  from core.

- [ ] **Step 1: The tests that pin the move.** It is a move with no new behaviour, so no new
  test fails first. The pins are the sink's own tests and the wiring's
  `the_kafka_sink_takes_the_pipelines_sink_settings`, which reaches `from_config` through
  `kafka_client` (brokers, protocol, SASL, properties). Task 4 adds `from_config_takes_every_setting`,
  which needs a `source.kafka` block.
- [ ] **Step 2: Run them before the move:** `cargo test -p data-avalanche-sink-kafka -p
  data-avalanche --lib` passes.
- [ ] **Step 3: Implement.** The crate holds the client as moved. `from_config` is the body the
  wiring's `kafka_client` had, and the wiring's function now calls it. The `description` is `What the
  Kafka sink and the Kafka source share: the client's settings (brokers, security, librdkafka
  properties) and Kafka's names.`, and `lib.rs` also re-exports core's `TOPIC_NAME_MAX` and
  `topic_name_error`.
- [ ] **Step 4: Run the gates.** The sink's tests pass unchanged.
- [ ] **Step 5: Commit** `build: data-avalanche-kafka — the Kafka client shared by the sink and the source`.

### Task 4: `source.type: kafka` in the config, its start refused

**Files:**
- Modify: the config files, the source-pg, source-mysql, cluster, api and pipeline call sites,
  xtask, and the two generated pages (the file map, Task 4 rows); `crates/data-avalanche/src/wiring.rs`;
  `crates/data-avalanche-kafka/src/client.rs` (a test).

**Interfaces:**
- Consumes: `data_avalanche_config::KafkaClient` (the sink's, unchanged).
- Produces: `SourceType::Kafka`, `SourceKafka`, `OffsetResetAction { Error, ReSnapshot }`,
  `KAFKA_SOURCE_TOPIC_DEFAULT`, `kafka_group_default`; the accessors `Source::host`, `db`,
  `credentials`, `location` (Global Constraints).

- [ ] **Step 1: Write the failing tests.**
  - `tests/rules/cases.rs`: a base `kafka_delta()` (`type: kafka`, `brokers: ["kafka-1:9092"]`,
    `prefix: shop`, `sasl: {user: cdc, password: ${PW}}`, sink delta), listed among the bases.
  - `tests/rules/domain.rs`: a helper `source_kafka(key, value)` and the cases:
    - V-162 a host, a password → error; without them → silent;
    - V-001 without the block;
    - V-003 a `postgres` block beside it;
    - V-144 no brokers;
    - V-149 `sasl_ssl` without `sasl` → error, plaintext without it → silent;
    - V-152 PLAIN over `sasl_plaintext` → warning;
    - V-148 protocol `tls`;
    - V-163 `latest` → error, `re_snapshot` → silent;
    - V-164 no `{table}`, `{table}` twice, `_data_avalanche_` → error; no `{prefix}` (and no
      prefix) → silent;
    - V-165 no prefix for the default topic, a prefix the template doesn't name, a prefix with a
      space → error; the default → silent;
    - V-166 `auto.offset.reset`, `ssl.ca.location` → error; `client.id` → silent;
    - V-167 `20m` and `500ms` → error;
    - V-168 `re_query` → error;
    - V-117 `orders` (no schema) with kafka → error.
  - `tests/load.rs`: the existing assertions use `source.credentials().unwrap()`.
  - `settings.rs`: `a_kafka_pipeline_keeps_a_position_document`:
    - `Store::Position`;
    - heartbeat `9s` from `kafka.heartbeat`;
    - `source_db` `k1:9092/dbz`;
    - the `public.orders: never` override read by `schema.table`.
  - `wiring.rs`: `a_kafka_source_is_refused_until_its_decoders_land` (plaintext, `prefix: dbz`):
    `build` is `Err(KAFKA_SOURCE_UNDECODED)`.
  - `crates/data-avalanche-kafka/src/client.rs`: `from_config_takes_every_setting`, from a
    `source.kafka` block:
    - brokers in order;
    - the default `sasl_ssl` → `Security::SaslSsl`;
    - the mechanism, user and password;
    - an inline PEM `ca`, and no `cert` or `key`;
    - `properties`.
- [ ] **Step 2: Run, expect the failures:** the unknown `type: kafka`, the missing rules, the
  missing accessors.
- [ ] **Step 3: Implement.**
  - **Raw and merged config:** `RawSourceKafka` and its merge and walk.
  - **The resolved `Source`:** the `Option` fields, and `build`'s source branch with `source_kafka`.
  - **Structure rules:** the structure rules' `kafka_client(block, …)` serves both blocks (a
    `Client` view), with `foreign_engine_blocks`.
  - **Domain rules:** `source_kafka` holds V-163–V-167. `KAFKA_SOURCE_OWNED_PROPERTIES` has the
    nine keys, the two aliases and `plugin.library.paths`.
  - **Cross rules:** V-117's message names PostgreSQL and Kafka table patterns.
  - **Elsewhere in the config:** `external.rs`'s `key_table` arm; the registry rows (162);
    `field_docs` rows for every `source.kafka` key (the `type` and `host` texts too); `mask`.
  - **Call sites:** every database engine's call goes through `host()`, `db()` and
    `credentials()?`, and the tests build `Some(...)`.
  - **Pipeline settings:** `source_db: p.source.location()`; `key()` reads Kafka as `schema.table`;
    `heartbeat` takes `source.kafka.heartbeat`.
  - **The wiring:** the refusal const and the `SourceType::Kafka` arm.
  - **Tooling:** xtask's `BLOCKS` gains `source.kafka`, `.sasl` and `.tls`. Then run `cargo xtask
    docs`.
- [ ] **Step 4: Run the gates.** `cargo xtask docs` writes the two pages, and the workspace's stale
  check passes.
- [ ] **Step 5: Commit** `feat(config): source.type kafka — the source.kafka block, V-162–V-168; the start refused until its decoders land`.

### Task 5: The Kafka connector and its live stream

**Files:**
- Create: `crates/data-avalanche-source-kafka/` (`Cargo.toml`; `src/lib.rs`, `template.rs`,
  `decode.rs`, `consumer.rs`, `connector.rs`, `stream.rs`, `tests.rs`, without the replay paths).
- Modify: root `Cargo.toml` (the member), `Cargo.lock`.

**Interfaces:**
- Consumes: Tasks 1, 3 and 4.
- Produces:
  - `TopicTemplate::new(template, prefix)`, `topic(&TableRef) -> String`, `tables(topic) ->
    Vec<TableRef>` (every way the name fills the template).
  - `RawMessage<'a> { topic, partition, offset, timestamp_ms: Option<i64>, key, value:
    Option<&[u8]> }`.
  - `Decoded::{Change { op, before, after, commit_ts_micros: Option<i64> }, Skip}`.
  - `#[async_trait] trait Decoder: Send + Sync { async fn schema(&self, table: &TableRef, topic:
    &str) -> Result<TableSchema, SourceError>; fn decode(&self, schema: &TableSchema, message:
    &RawMessage<'_>) -> Result<Decoded, HaltReason>; }`.
  - `KafkaConnector::new(&Pipeline, Arc<dyn Decoder>) -> Result<Self, SourceError>`; the codes
    `OFFSET_OUT_OF_RANGE`, `SOURCE_CHANGED`.

- [ ] **Step 1: Write the failing tests.**
  - Template unit tests (hermetic):
    - `debezium_s_names_round_trip`: `shop.public.orders` ↔ `public.orders`; a markers topic is
      no table;
    - `the_table_may_come_first`: `{table}-in-{schema}`.
  - `a_cluster_that_doesn_t_answer_fails_the_heartbeat_s_read` (hermetic, `127.0.0.1:1`,
    `timeouts.command: 2s`): `retained()` is a transient error.
  - With `DATA_AVALANCHE_IT`, against `localhost:59092`, the JSON test decoder (`{"op", "id",
    "v"}`, a tombstone a skip, a table named `unknown*` without a schema), and a `take(n)` helper
    that reads through the last change's `Commit`:
    - `the_preflight_names_the_cluster_and_resolve_finds_the_template_s_topics`: the cluster id;
      only `public.orders` of `public.*`; `unknown_x` halted; the markers topic ignored.
    - `a_restart_resumes_after_its_checkpoint`:
      - 3 messages, then a fourth after the stream closed;
      - `prepare` with the checkpoint is `Resume` with nothing added;
      - the reopened stream gives id 3 only.
    - `a_topic_created_again_is_another_source`:
      - 3 messages streamed and checkpointed, then the topic deleted and created again with 10
        (so the stored offset 3 is inside the new log);
      - `prepare` fails with `KAFKA_SOURCE_CHANGED` under `error`;
      - under `re_snapshot` it is `Snapshot { reason: SourceChanged }`.
    - `an_offset_retention_deleted_is_out_of_range`:
      - 6 messages, a stored offset 2, `delete_records` up to 4;
      - `KAFKA_OFFSET_OUT_OF_RANGE` under `error`;
      - under `re_snapshot`, `Snapshot { from: partition 0 at 6, reason: PositionLost }` with the
        warning `…: the topics are read again from their start`;
      - a stream opened at the lost position anyway fails with `PositionUnreachable`.
    - `a_partition_added_is_streamed_from_its_start`: 1 → 2 partitions under the open stream; a
      new producer's message to partition 1 is streamed; the commit's position has `next(t, 1) ==
      1`.
    - `the_detail_shows_each_partition_and_the_offsets_are_committed_for_lag_tools`:
      - `group` is `data-avalanche.<prefix>`;
      - partition 0 has `(position, high_watermark, lag) == (2, 2, 0)`;
      - after `acknowledge`, the group's committed offset is 2.
- [ ] **Step 2: Run, expect the compile errors.**
- [ ] **Step 3: Implement** to D-M21b.2–4, 9–13 and the Global Constraints.
  - Every broker call (`fetch_metadata`, `fetch_watermarks`, `fetch_cluster_id`, a fingerprint's
    read) runs on `spawn_blocking` (`consumer::blocking`).
  - `classify` maps the errors:
    - authentication and authorization codes → `Permanent`;
    - `AutoOffsetReset` → `PositionUnreachable`;
    - the rest → `Transient`.
  - The connector's other methods:
    - `capabilities()`: `Replay`, `fetch_rows: false`, `unchanged_values: true`;
    - `read_chunk`, `fetch_rows` and `augment`: `Permanent`, with the patch's texts;
    - `rescan`: a table whose topic is gone is `dropped`;
    - `row_estimates`: the sum of `end − low` over a table's partitions;
    - `current_position`: each partition at its end;
    - `reset_position`: the stored topics at their ends;
    - `teardown`: nothing.
  - **The stream** (`KafkaStream`):
    - `StreamConsumer::recv` is cancellation-safe;
    - `next()` polls the heartbeat tick before `recv()`;
    - a `Skip` is a `KeepAlive` at the advanced position;
    - a decode error is the table's `TableHalt` inside the message's `Begin`/`Commit`.
- [ ] **Step 4: Run the gates and the IT gate.** `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche-source-kafka` passes twice in a row.
- [ ] **Step 5: Commit** `feat(source-kafka): the Kafka connector — manually assigned partitions, read_committed, the start's checks, partitions added, the source's detail`.

### Task 6: The replayed snapshot of a Kafka table

**Files:**
- Modify: `crates/data-avalanche-source-kafka/src/stream.rs` (`Replaying`, `parse_cursor`,
  `replayed`, `finish_replays`, `pause` / `resume`, the replay tick), `connector.rs`
  (`open_replaying`), `tests.rs`.

**Interfaces:**
- Consumes: M21a's `Replay`, `ReplayChunk`, `StreamItem::Replay`; Task 5's stream.
- Produces: `KafkaConnector::open_replaying` to M21a's contract; the replay cursor text
  `<partition>=<next offset>,…` (`0=2`).

- [ ] **Step 1: Write the failing tests** (IT):
  - `a_first_start_replays_the_topic_then_streams_it`:
    - 5 messages over 2 partitions (`i % 2`); `prepare(None)` is `Snapshot { FirstStart }` at
      ends `(3, 2)`;
    - the replay at `limit: 2` gives chunks of at most 2, 5 events in all, then an empty last
      chunk with `next: None`;
    - a live update on partition 1 comes after, as `[Begin, Change(Update), Commit]`, at `(3, 3)`
      with a fingerprint.
  - `a_table_streams_while_another_replays_and_the_replayed_one_waits`: 40 messages over 2
    partitions replayed at `limit: 4` beside a streamed table. Sent after the open: the streamed
    table's message, which is delivered, and the replayed table's update, which comes only after
    its last chunk, exactly once.
  - `a_dump_replays_and_isn_t_streamed_after`: 3 messages, `then_stream: false`, `limit: 10`;
    after the last chunk a new message of that topic doesn't arrive within 3 s.
  - `a_restarted_replay_resumes_after_its_cursor`: 6 messages, `limit: 2`; the first chunk's
    `next` is `"0=2"`; reopened `after: "0=2"`, 4 events remain.
- [ ] **Step 2: Run, expect the failures.** The replays aren't read: Task 5's `open_replaying`
  refuses replays.
- [ ] **Step 3: Implement** to D-M21b.12:
  - **The ends and the start:** each replayed partition's end is the checkpoint's offset, or the
    last stable offset at open for a topic the checkpoint lacks; the start is `max(cursor, low)`.
  - **A done partition:** a partition at its end is paused, and its later messages are held (or
    dropped for a dump).
  - **Finishing:** a 200 ms tick compares each replaying partition's `position()` with its end.
    A finished table emits its last events and its empty last chunk. Then:
    - a streamed table emits its held messages and resumes its partitions;
    - a dump unassigns its partitions.
  - **The position at open:** a topic the checkpoint lacks enters it at its end, with a
    `KeepAlive` at open.
  - **Added partitions:** a partition added during a replay has end 0, so it is live and held
    until the last chunk.
  - **A decode error mid-replay:** the table's `TableHalt` in a transaction of its own, at the
    stream's position.
- [ ] **Step 4: Run the gates and the IT gate** (twice).
- [ ] **Step 5: Commit** `feat(source-kafka): a Kafka table's snapshot — its topic replayed in the stream, the live changes after it`.

### Task 7: The records

**Files:**
- Modify: `doc/research/Sources_and_Sinks_Expansion.md` (§7: the positions as built, with
  `ServerIdentity::Kafka { cluster_id }` and the fingerprint replacing "topic ids", D-M21b.2; KS-P1
  as built, D-M21b.6; `prepare`'s row; the "checkpoint document" as `replication/position.json`;
  `updated:`).
- Modify: `doc/analysis/CDC_Design_Gap_Analysis_v1.md` (§111 "1.5.0 M21b: the Kafka source's
  consumer, offsets and positions (date)"; DA-SRC-43 🔄; DA-SRC-42's note; the dashboard line;
  `updated:`).
- Modify: `doc/v1.5/README.md` (the index row: landed on the branch).

- [ ] **Step 1:** write the three edits. DA-SRC-43 stays 🔄: the dialect, the order, the halt and
  the replay are done. Using Debezium's `source` block order is M21c's to decide (D-M21b.16).
- [ ] **Step 2:** check every `file:line` and section reference the edits add (grep).
- [ ] **Step 3: Commit** `gap: v1 §111 — M21b, the Kafka source's consumer; DA-SRC-43 🔄 [skip ci]`.

## Deviations during execution

Found while the tasks ran (2026-12-26); the whole-branch review will append its own.

- **Task 1 / 4 (R1):** `crates/data-avalanche-api/src/snapshots.rs` went with Task 4, not Task 1:
  its hunks need `SourceType::Kafka` and `Source::db()`, which Task 4 adds.
- **Task 5 (R3):** no `members` line in the root `Cargo.toml` (`members = crates/*`) and no
  workspace dependency for `data-avalanche-source-kafka`: nothing depends on it until M21c.
- **Task 3:** the wiring crate needed no `Cargo.toml` change (it reaches `from_config` through
  the sink's re-export). The sink's own topic-name test went with the copy it tested; core's
  covers `topic_name_error`.
- **Task 4 / 5 (R5, R6):** the spec (§9.2.3) classes `source.kafka.commit_offsets`,
  `offset_reset_action` and `heartbeat` as **R**, which the plan and the spike lacked. Task 4's
  fix round adds the three classes (`mutability.rs`). `KafkaConnector` has a `Live` (as
  PostgreSQL's does) and `reconfigure`: `heartbeat` from the next stream, `commit_offsets` at each
  `acknowledge`, `offset_reset_action` from the next `prepare`, `tables.include`/`exclude` from
  the next resolve. The test is `a_reload_reaches_the_reloadable_settings`. The spike's detail
  struct `Live` is renamed `Progress`.
- **Task 5's fixes:**
  - the stream consumer and the control consumer are dropped off the runtime (`Detached`;
    rdkafka's `Drop` polls until closed): `the_consumers_close_off_the_runtime`,
    `a_consumer_is_dropped_off_the_runtime_s_thread`, `without_a_runtime_a_consumer_is_dropped_in_place`;
  - R8: a non-fatal librdkafka error event (transport, resolve, all brokers down) is read past,
    not an error that ends the stream; the start's fingerprint read (`message_at`, since the
    review `first_messages`) reads past it too. `recovers` decides, the auth codes and fatal errors still fail:
    `a_broker_down_doesn_t_end_the_stream`, `only_what_librdkafka_recovers_from_is_read_past`;
  - R7: a position lost mid-stream halts under `offset_reset_action: error` (Data-Flow 2c, config
    §9.2.3: "a lost position is an error, never a jump"; `reset_position` returns
    `KAFKA_OFFSET_OUT_OF_RANGE`), where the spike re-snapshotted regardless:
    `an_offset_retention_deleted_is_out_of_range`.
- **Task 6's fixes:**
  - a table replayed and then streamed is in both `tables` and the replays (the session's call
    shape), and the spike assigned it twice (librdkafka's `INVALID_ARG`): it is assigned once now,
    and the tests pass it in `tables` as the session does;
  - the stream's consumer is wrapped in `Detached` as soon as `open` creates it, so an error in
    the cursor, an assignment or a pause drops it on the blocking pool too;
  - the replay's position poll runs on its 200 ms tick only (D-M21b.12), not after every message;
  - `parse_cursor` is strict (a partition twice, or a part that isn't `p=o`, is an error naming
    it): `a_replay_cursor_names_each_partition_once`;
  - the transactional-tail test's last two messages are one transaction (the marker last), so the
    tick ends the replay in a fixed order.

The whole-branch review's fix wave (2026-12-26; rulings R9–R14 in the ledger):

- **C1:** a flush sorted its rows with `partial_cmp(..).unwrap_or(Equal)`, which isn't an order
  across a Kafka table's partitions: Rust's sort panicked or misordered (21 rows over two
  partitions panicked in most shuffles). `SourceSeq::total_cmp` (dialect, then partition and
  offset; `partial_cmp`'s where that is defined) sorts them now:
  `a_flush_orders_kafka_rows_of_two_partitions`.
- **I1 (R9):** the stream's position stopped at a transactional topic's last message, one short
  of its end (the commit marker), so a rescan's finding never applied and the lag stayed 1. At
  each heartbeat a streamed partition moves to its consumer's position past the markers (a
  `KeepAlive`, the last message's fingerprint kept). `current_position` leaves out a finished
  dump's or copy's topic: `the_stream_s_position_moves_past_a_commit_marker`, the dump test.
- **I2, I3 (R10):** a stored offset past the log's end is `KAFKA_SOURCE_CHANGED` (as is a
  partition the topic no longer has), checked before the range; a fingerprint read that gets no
  answer within `timeouts.command` is `Transient`, not "created again"; a marker at `next − 1`
  decides nothing (a warning; fix wave 2 reads the message before it):
  `a_topic_created_again_shorter_is_another_source`, `only_a_message_read_at_the_offset_decides`,
  the commit-marker test.
- **I4:** `reset_position` compares the lost checkpoint's cluster with the brokers' first: on
  another, `SourceChanged` under `re_snapshot` (the start runs again), a `KAFKA_SOURCE_CHANGED`
  halt under `error` (the core contract: only a source configured to recover returns
  `SourceChanged`): `a_checkpoint_of_another_cluster_is_another_source`.
- **I5 (R12):** a replay that ends on its last message gives the position that message's
  timestamp (a `KeepAlive` after the last chunk); `KafkaOffsets::union` and the accumulator's
  keep-alive take a fingerprint that arrives at the same offset; a partition without one is
  warned at the start. Left: an idle partition after a recovery without a replay (`snapshots.mode:
  never`) has none until its next message (a limit beside D-M21b.2's):
  `a_replay_ends_on_its_last_message_and_keeps_its_fingerprint`,
  `union_takes_a_fingerprint_at_the_same_offset`,
  `a_kafka_keepalive_adds_a_fingerprint_at_the_same_offsets`.
- **I6:** the KS-P1 halt's reason no longer advises a re-snapshot (a replayed message keeps its
  `_seq`, D-M21b.7, so it halts again): "…; a re-snapshot replays the same messages, so the table
  can't be mirrored from this topic as it is". The Global Constraints' text is superseded.
- **I7 (R11):** a group authorization failure and the group coordinator's errors are read past
  (the read never needs the group); the control consumer has no `group.id`; a failed commit is
  logged, also from librdkafka's commit callback. 🧪 against a broker with ACLs: M21d.
- **Minors:** the changed text prints a timestamp, not `Some(..)` (M1); a replay's halt has the
  message's timestamp (M2); a topic-level metadata error is `Transient`, and the heartbeat looks
  at every table's topic (M3); a partition added mid-replay is paused (M4); a failed discovery is
  a warning, retried at the next heartbeat (M5); the detail's position is updated in place (M6);
  the fingerprints are read by one consumer and the watermarks 16 at a time (M7); a lost
  position names the stream's position (M8); a refused assignment, pause or argument halts
  (M9); the control consumer's events are drained (M10); `reset_position` reads the stored
  topics as they are (M11); the metric labels take `Source::location_parts` (M12); one poison
  style (M13); the tests listed in M14 (KS-P1's other two call sites, `made_order`'s `_lsn`,
  `union`'s absent side, `ServerIdentity::Kafka`'s JSON, a tombstone and a bad message live, a
  cluster mismatch, a commit marker under a fingerprint, `commit_offsets` turned off live, a table
  the checkpoint doesn't name, a bad message mid-replay, a replay ended by its last message; every
  stream closed); the wording (M15); a comment in `structure.rs` (M16). M17 (R13) and the dump
  skip in `open` (R14, a comment) are records only.

Fix wave 2 (2026-12-26; the re-review's N1, N2 and record drift, rulings R15–R17):

- **N1 (R15):** with the position past a commit marker (R9), a start's read at `next − 1` found
  the marker and only warned, so an idle transactional partition's identity went unchecked (a
  topic created again by a producer of the same shape would resume silently). Where that offset
  holds no message, the message before it is read once more: every offset between the
  fingerprinted message and the position was passed without a message, so a message exactly at
  `next − 2` is the fingerprinted one. The same timestamp resumes; another is
  `KAFKA_SOURCE_CHANGED` when the read past `next − 1` met only control records first (sound
  for a log that isn't compacted). With a later message first, the offset may as well have been
  compacted away, so another timestamp stayed the warning (fix wave 3 adds the
  `cleanup.policy` read). A replay that ends by its tick gives the position its last
  replayed message's timestamp, so a first start of a transactional topic is fingerprinted
  too. Tests: `a_fingerprint_behind_a_commit_marker_is_checked` (the real timestamp, and a wrong
  one, before and after a message follows the marker), `a_replay_of_a_transactional_topic_leaves_a_fingerprint`,
  `the_message_before_a_marker_is_the_fingerprinted_one`. Left, each a warning: more than one
  offset without a message before the position (an aborted transaction's records, or a second
  marker), and a topic created again and written past the marker before the start (fix wave 3
  narrows this to a compacted topic).
- **N2 (R16):** a topic-level metadata error fails only a caller that reads that topic (the
  tables' topics; in `resolve_tables`, the template's), so an unrelated topic's error stops
  neither a start nor the watchdog's read: `a_topic_the_broker_can_t_describe_fails_only_its_own_read`.
- **R17:** an offset past the log's end reads "…: the topic was deleted and created again, or
  its log truncated" (an unclean leader election truncates too); no "has no fingerprint" warning
  for a `dump_*` table's topic, which stays in the position unread (the extended
  `a_checkpoint_of_another_cluster_is_another_source`); the Global Constraints' superseded texts
  are marked where they stand.

Fix wave 3 (2026-12-26; the wave-2 re-review, rulings R18, R19):

- **R18:** another timestamp at `next − 2`, with a later message past the empty `next − 1`, is
  decided by the topic's `cleanup.policy`, read only then, by one DESCRIBE_CONFIGS for every such
  topic (`consumer::cleanup_policies`, the sink's `cleanup_policy` pattern copied, its admin
  client dropped off the runtime). A policy without `compact` is `KAFKA_SOURCE_CHANGED`
  ("…, and the topic isn't compacted (cleanup.policy delete): the topic was deleted and created
  again"); a compacted topic, or any failure to read the policy (the request refused, a
  timeout, no policy in the answer), keeps the warning, never `Transient`, never a halt. The
  branch where the read met only control records first decides as before. Tests:
  `a_fingerprint_behind_a_commit_marker_is_checked` (a `delete` topic halts),
  `a_compacted_topic_s_mismatch_behind_a_marker_only_warns`,
  `the_message_before_a_marker_is_the_fingerprinted_one`,
  `a_cleanup_policy_compacts_when_it_says_compact`. Limits recorded: the policy proves only the
  present (a topic compacted, then switched to `delete`, could halt needlessly); on the
  control-record branch, a compacted transactional topic whose stream's last message was
  cleaned away, the next surviving record a control record, could halt needlessly (in theory);
  DESCRIBE_CONFIGS is optional (without its ACL the mismatch stays a warning).
- **R19:** a `dump_*` table's topic isn't range-checked below the log's start (a finished dump
  is never read again; one restarted replays from `max(cursor, low)`). The past-the-end and
  fingerprint checks stay. The session gives `prepare` every resolved table, a dump's too
  (`worker.rs`, `refs` from `resolved_tables`): `a_dump_s_stale_offset_isn_t_out_of_range`.
- **Records:** the precision of the limits above, in research §7 and tracker §111; the
  tracker's partitions without a fingerprint name a first start under `snapshots.mode: never`
  and a replay that delivered no message again.

Spec patch S-M21b.7 (approved and applied 2026-12-26, after the fix waves): `Data-Flow.md`
Phase 2c's **Position** and **At start** text as built — the fingerprint past a commit marker,
the log checked before the fingerprint (past its end or a partition gone: created again or
truncated; before its start: out of range, not for a dump's table), the message before a
marker read again and `cleanup.policy` deciding a mismatch behind later messages, what can't
decide (a warning), a read without an answer retried, and a position lost mid-stream.

## Carried

- **To M21c:**
  - the decoders and the registry, wired in place of the refusal;
  - a Kafka source into a sink with the `debezium` envelope: the preflight has no `SourceOrigin`
    (`origin: None`), so the sink binds none and the codec's Kafka arm writes no `source` block;
    whether the upstream's block passes through is the decoder's question;
  - `augment`;
  - the Debezium `source` block as an order for KS-P1: the halt's recovery, which a re-snapshot
    isn't (it replays the same order, I6);
  - a replayed truncate or schema change (D-M21a.7);
  - `Unchanged` in a replay (M21a's note).
- **To M21d:**
  - the E2E runs, among them a broker with ACLs: the reads past a group authorization failure
    (R11, 🧪);
  - the docs site's Kafka source page (the fingerprint's limits: a message compacted away, more
    than one offset without a message before the position (an aborted transaction's records,
    or a second marker), a compacted topic created again and written past a commit
    marker, the `cleanup.policy` read and its limits (optional DESCRIBE_CONFIGS, the present
    policy only), a partition without one, MirrorMaker; an offset past the log's end also after
    an unclean leader election; retention and the replay; `read_committed` producers; the KS-P1
    halt, which a re-snapshot doesn't clear, I6;
    a table excluded and included again after retention passed keeps its stale offsets and the
    start's range check halts the whole pipeline, R13);
  - the upgrade runbook: a Kafka pipeline can't roll back to 1.4.
- **To M21e:** the console's `SourceDetail::Kafka` (the API sends it from Task 5 on).
