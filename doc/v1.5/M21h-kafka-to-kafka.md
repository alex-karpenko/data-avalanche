---
updated: 2026-12-28
domain: Sink
tags: [v1.5, implementation-plan, m21h, kafka-source, kafka-sink, debezium, source-origin]
resolves: [DA-SINK-26]
---

# M21h — A Kafka Source into a Kafka Sink — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** an eighth milestone of 1.5.0, before the release record (`doc/v1.5/README.md` item 8;
Oleksii, 2026-12-28: "we have to fully support Kafka source into Kafka sink pipelines. so let's
make M21h to fix this"). The manual-test setup's run on PR #130 found **DA-SINK-26**:
- `pg-billing-kafka-upsert` (a Kafka source, Avro, into a Kafka mirror in JSON) halted all four
  tables at its first flush: `SINK_REJECTED`, "the sink refused the table's changes: table
  public.accounts: the Kafka sink wasn't told the source's server (bind_source)".
- The Kafka sink builds its Debezium `source` block from the source's facts (`Preflight.origin`,
  Data-Flow Phase 0 step 4), and both its write paths need them: a changelog's events (`messages`)
  and a mirror's upserts (`upserts`, for the schemas' names). The Kafka source's preflight gives
  none (`origin: None`, `crates/data-avalanche-source-kafka/src/connector.rs:605`), so **every
  table of every Kafka-to-Kafka pipeline halts, in either write mode and every encoding**. The
  codec has no `source` block for such events either: a Kafka `_seq` is "a _seq of another
  dialect" to each of its three connectors.
- The other five Kafka-source pipelines of that run (into Delta, the object store, and a Delta
  changelog) ran clean; no E2E pairs a Kafka source with a Kafka sink.

M21h makes the pair work, in both write modes and every encoding: the Kafka source names its
origin, and the codec writes a `source` block of its own for events read from Kafka, naming the
message each was read from.

**Architecture:**
- **Every source gives its origin** (`core/src/source.rs`, D-M21h.1): `SourceEngine` gains
  `Kafka`, and `SourceOrigin` a `topics: Option<String>`, a Kafka source's topic template with
  `{prefix}` filled (`shop.{schema}.{table}`), which names each table's topic. The Kafka source's
  preflight returns `Some(SourceOrigin { engine: Kafka, server_id: None, binlog_base: None,
  topics: Some(<template>) })` (`TopicTemplate::text`). PostgreSQL's and MySQL's origins gain
  `topics: None`; nothing else of theirs changes.
- **The codec's `Kafka` connector** (`codec/src/debezium.rs`, D-M21h.2): `Connector::Kafka`
  (`kafka`, its block `io.data_avalanche.connector.kafka.Source`), `DebeziumSource` gains
  `topics`, and `At` gains `Kafka { topic, partition, offset }` from a `SourceSeq::Kafka` `_seq`
  (the topic: the template with the table's `{schema}` and `{table}`). The block is Debezium's
  common head (`db` the source's prefix, from the `_source_db` lineage `broker/prefix`, as
  PostgreSQL's `host/db` gives its database), then `schema`, `table`, `topic`, `partition` and
  `offset`. JSON, Avro and Protobuf build it from the same field table, as they build the others.
- **The Kafka sink binds it** (`sink-kafka/src/sink.rs`, D-M21h.3): `SourceEngine::Kafka` →
  `Connector::Kafka`, its `version` data-avalanche's own (`CARGO_PKG_VERSION`), not the Debezium
  version the database connectors' events claim; `topics` passed on. The mirror path is
  unchanged: with the origin bound it has the name it needs.
- **The E2E** (`crates/data-avalanche/tests/e2e/`): the harness's Kafka sink writes under
  `<prefix>_out` when the pipeline also reads Kafka, so it doesn't write the topics it reads; two
  tests: a changelog (JSON in, JSON out, across a crash) and a mirror (Avro in, a JSON upsert
  topic out).
- **No config key, route, halt code, metric or persisted field changes**, and no V-rule but V-169,
  which the whole-branch review added (D-M21h.6). `SourceOrigin`
  lives in memory only (the worker hands it to the sink at each start); `openapi.json` doesn't
  change. A 1.4 node never sees a Kafka source (1.4 can't read `source.type: kafka`).

**Tech Stack:** Rust 1.100.1, no new dependency. The Kafka tests and the E2E run against
test-infra's broker and registry (`DATA_AVALANCHE_IT`); every other test is hermetic.

**Spec:**
- `doc/specs/Data-Flow.md`, Phase 0 step 4 ("the source's server facts (`Preflight.origin`: engine,
  MySQL's `@@server_id` and binlog base name) go to the sink (`bind_source`) … the Kafka sink's
  Debezium `source` block names them") and Phase 4's Kafka changelog item 4 ("the `source` block
  from the source's facts"). Neither says what a source without a database gives, nor what the
  block of an event read from Kafka holds: **patched** by S-M21h.1 and S-M21h.2 (below), approved
  by Oleksii 2026-12-28 with the plan.
- `doc/research/Sources_and_Sinks_Expansion.md` §7 (the Kafka source "into any sink");
  `doc/v1.4/M20b-*.md` (Q-M20b-1, decided B: the block's per-source facts); `doc/v1.5/M21b-*.md`
  (`SourceSeq::Kafka`, the `_source_db` of a Kafka source).
- The gap tracker: DA-SINK-26 (new, §117).
- Evidence: the manual-test run on PR #130 (above) and the spike below (V1–V5).

## Global Constraints

- **The Kafka connector's block** (exact): schema name `io.data_avalanche.connector.kafka.Source`,
  version 1; its fields, in order, Debezium's common nine (`version`, `connector`, `name`,
  `ts_ms`, `snapshot`, `db`, `sequence`, `ts_us`, `ts_ns`, as the other connectors declare them),
  then `schema` (string), `table` (string), `topic` (string), `partition` (int32), `offset`
  (int64), all five required (`partition` and `offset` optional since the whole-branch review:
  D-M21h.7). `connector` is `kafka`; `name` the sink's `sink.prefix`; `db` the
  source's `source.kafka.prefix` (`""` without one); `topic` the message's topic; `partition` and
  `offset` its place.
- **`version`:** `CARGO_PKG_VERSION` of the sink crate for a Kafka source; `DEBEZIUM_VERSION`
  (`3.8.0.Final`) for PostgreSQL, MySQL and MariaDB, as today.
- **`SourceOrigin.topics`:** the Kafka source's `source.kafka.topic` with `{prefix}` replaced and
  `{schema}` and `{table}` kept (`TopicTemplate::text`); `None` from every other source.
- **Refusals stay refusals:** a Kafka `_seq` under a database connector, a database `_seq` under
  `Kafka`, and `Kafka` without `topics` are `CodecError::Source`, as a binlog source without its
  `server_id` is today.
- **The PostgreSQL and MySQL messages don't change by a byte:** the Debezium goldens
  (`crates/data-avalanche-codec/tests/`) pass unchanged.

## Review Focus

1. **A Kafka source's events in every encoding.** JSON writes the block from the field table; Avro
   and Protobuf generate a record and a message from the same table, under the new schema name.
   A name Avro or Protobuf can't take, or a field type they map differently (`partition` int32,
   `offset` int64), would only show in that encoding. Pinned: one test per encoding, each decoding
   the block's values (`a_kafka_source_names_the_message_each_event_was_read_from`, the two
   `a_kafka_source_s_block_names_its_message`).
2. **The topic in the block is the message's, not the sink's.** The sink knows its own topic; the
   block must name the topic read. A template other than the default (`{table}` first, a
   different prefix) must fill the same way the source's `TopicTemplate::topic` does. Pinned:
   `TopicTemplate::text`'s round trip in both template tests, and the E2E's
   `s["topic"] == e.topic("items")` beside `name == e.out_prefix()`.
3. **A restart of the Kafka-to-Kafka pipeline writes each event once.** The source resumes from
   its offsets, the sink's guard skips what its markers cover; a replay must not repeat events
   downstream. Pinned: the changelog E2E crashes after the pipeline's append and before its
   checkpoint, counts six events after the restart, and asserts the offsets in its blocks strictly
   increase; the sink's `a_replay_from_kafka_positions_writes_each_message_once` replays two
   partitions.
4. **A mirror from a Kafka source.** Its upserts name schemas by the sink's prefix only; a delete
   arrives as the upstream's `d` event (a changelog in) and must become a tombstone out. Pinned:
   the mirror E2E's last message per key, `3: None`, and `cleanup.policy` `compact`.
5. **The other sources' origins.** `topics: None` everywhere else; the worker still binds only
   `Some` origins. Pinned: the goldens unchanged, `a_kafka_source_binds_its_own_connector`'s
   PostgreSQL half, and the source-kafka IT's `pre.origin` assert.

## Decisions and rulings

- **D-M21h.1 — The Kafka source gives an origin (Claude).** The alternative, a mirror path that
  needs no origin, fixes only half: a changelog's events need a `source` block, and only the
  source knows the topic template. `Preflight.origin` stays an `Option` (a test source may give
  none); every real source now gives one.
- **D-M21h.2 — A `source` block of our own for events read from Kafka (Claude; approved by
  Oleksii 2026-12-28 with the plan).**
  No Debezium connector writes such events, so no Debezium block fits. Two other ways were
  weighed:
  - *Pass the upstream's block through* (a Debezium topic's `source.connector`, `lsn`, …): the
    change log keeps no per-event upstream facts, an upsert topic has none at all, and the event
    would claim a server the pipeline never read. Rejected.
  - *Leave `source` null:* Debezium's envelope declares it required; consumers that read it
    (`ts_ms`, `snapshot`) would break. Rejected.
  The block keeps Debezium's common head, so a consumer reading `source.ts_ms`, `source.db` or
  `source.snapshot` reads them as from any connector, and adds what identifies the input exactly:
  the topic, partition and offset. Its name is under `io.data_avalanche`, not `io.debezium`, so
  nothing claims to be Debezium's. Cost if wrong: a consumer that switches on
  `source.connector` sees a value it doesn't know, `kafka`; the name and the fields are a format
  once shipped, so a later change is a breaking one.
- **D-M21h.3 — `version` is data-avalanche's for `kafka` (Claude).** The database connectors'
  `version` is the Debezium version whose events they match (`3.8.0.Final`); the Kafka
  connector's events match no Debezium version, so it says which data-avalanche wrote them.
- **D-M21h.4 — `db` is the source's topic prefix (Claude).** `_source_db` already holds a Kafka
  source's `broker/prefix` (M21b), split as PostgreSQL's `host/db` is: the prefix is usually the
  upstream connector's `topic.prefix`, the nearest thing to a database a topic has.
- **D-M21h.5 — The E2E harness writes under `<prefix>_out` (Claude).** The harness's Kafka sink
  and Kafka source share one prefix; beside each other the pipeline would read the topics it
  writes. Only the harness changes: no config key, and the test cleanup's prefix match deletes
  the `_out` topics too.

- **D-M21h.6 — V-169: a Kafka pipeline doesn't write the topics it reads (Oleksii, 2026-12-28,
  after the whole-branch review).** `sink.prefix` is the pipeline's id by default, so a source
  prefix of the same name on one cluster made the pipeline read its own output, without end;
  before M21h its tables halted first. An error, when the lists share a broker (compared as V-155
  does) and the two templates, prefixes filled, are the same. The docs warn too: lists with no
  broker in common can still reach one cluster. This replaces "no V-rule changes" above. No 1.4
  config is refused by it: 1.4 has no Kafka source.
- **D-M21h.7 — A job's truncate has no place (Oleksii, 2026-12-28, after the whole-branch
  review).** A snapshot job's `T` is made by the pipeline; its `_seq` is the last message's
  committed for any table, so the block named a message the event never came from, and a consumer
  dropping duplicates by (`topic`, `partition`, `offset`) could drop the truncate. `partition` and
  `offset` are therefore optional (int32, int64), null for a job's truncate alone; every event read
  from Kafka has both. This replaces "all five required" in the Global Constraints: `schema`,
  `table` and `topic` stay required.
- **D-M21h.2 supersedes M21c's D-M21c.13** ("a Kafka source into a `debezium` Kafka sink writes no
  `source` block"); passing the upstream's block through stays rejected.

## Spec patches (approved 2026-12-28; applied in the spec commit after the plan's)

`doc/specs/Data-Flow.md`. Each old text occurs once (V5).

- **S-M21h.1 — Phase 0, step 4.** The text
  > ├── the source's server facts (`Preflight.origin`: engine, MySQL's `@@server_id` and binlog base
  > │   name) go to the sink (`bind_source`) before any table call that writes: the Kafka sink's
  > │   Debezium `source` block names them

  becomes
  > ├── the source's server facts (`Preflight.origin`: engine, MySQL's `@@server_id` and binlog base
  > │   name, a Kafka source's topic template) go to the sink (`bind_source`) before any table call
  > │   that writes: the Kafka sink's Debezium `source` block names them. Every source gives them

- **S-M21h.2 — Phase 4, the Kafka sink's changelog, item 4 (Messages).** The text
  > `encoding: protobuf` `debezium_protobuf` (Hop 3c), the `source` block from the source's facts
  > (Phase 0, step 4). In Avro and Protobuf the log's key and value schemas are registered first

  becomes
  > `encoding: protobuf` `debezium_protobuf` (Hop 3c), the `source` block from the source's facts
  > (Phase 0, step 4). An event read from Kafka, which no Debezium connector writes, carries a
  > block of our own, `io.data_avalanche.connector.kafka.Source`: connector `kafka`, `version` the
  > data-avalanche that wrote it, Debezium's common fields (`db` the source's topic prefix), then
  > `schema`, `table`, and the `topic`, `partition` and `offset` of the message it was read from.
  > In Avro and Protobuf the log's key and value schemas are registered first

**From the whole-branch review (approved by Oleksii 2026-12-28; applied in their own commit):**

- **S-M21h.3 — Configuration, §13.4:** a V-169 row, "A pipeline never writes the topics it reads",
  an error, and revision note 41.
- **S-M21h.4 — Data-Flow, the same item 4:** after "the message it was read from.": "A snapshot
  job's truncate, which no message carried, has a null `partition` and `offset`."

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-codec/src/debezium.rs` | 1 | `Connector::Kafka`; `DebeziumSource.topics`; `At::Kafka`; `Fact::{Topic, Partition, Offset}`; `KAFKA_SOURCE_TAIL`; `at` takes the table |
| `crates/data-avalanche-codec/src/{debezium_json.rs,debezium_avro.rs,debezium_protobuf.rs}` | 1 | `kafka()`, `kafka_log()`; one test each; `topics: None` in the PostgreSQL source |
| `crates/data-avalanche-codec/tests/{debezium_golden.rs,debezium_upsert_golden.rs,debezium_protobuf_golden.rs,decode.rs}`, `xtask/src/types.rs` | 1 | `topics: None` |
| `crates/data-avalanche-core/src/source.rs` | 2 | `SourceEngine::Kafka`; `SourceOrigin.topics` |
| `crates/data-avalanche-source-kafka/src/{template.rs,connector.rs,tests.rs}` | 2 | `TopicTemplate::text`; the preflight's origin; the asserts |
| `crates/data-avalanche-sink-kafka/src/{sink.rs,tests.rs}`, `crates/data-avalanche-sink-kafka/tests/sink/changelog.rs` | 1, 2 | `topics: None` in a codec literal (1); `bind_source`'s `Kafka`, `debezium_source` `pub(crate)`, `a_kafka_source_binds_its_own_connector`, `topics: None` (2) |
| `crates/data-avalanche-source-pg/src/connector.rs`, `crates/data-avalanche-source-mysql/src/server.rs`, `crates/data-avalanche-pipeline/src/worker.rs` | 2 | `topics: None` |
| `crates/data-avalanche/tests/e2e/{harness.rs,kafka_source.rs}` | 3 | `out_prefix`, `out_topic`; the two tests |
| `docs/src/content/docs/configuration/{kafka.md,kafka-source.md}` | 4 | the Kafka source's `source` block; a Kafka sink among the sinks |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md` | 4 | DA-SINK-26, §117; the M21h row and item |
| `doc/v1.5/README.md` | plan | the M21g row merged; the M21h row; item 8 → M21h, item 9 the release |
| `doc/specs/Data-Flow.md` | spec | S-M21h.1, S-M21h.2, after approval |

## Verification (where the code came from)

Replayed on 2026-12-28 in a scratch worktree on a local branch from `origin/main` (`9d97312`).
Nothing was pushed; the spike's diff is the four tasks' code. The four tasks together changed 23 files.

- **V1, the finding:** the manual-test setup (`test-infra/manual/`, PR #130's six Kafka-source
  pipelines, on k3s from an image of `9d97312`). Five ran clean, each with its four tables and
  data in its sink. `pg-billing-kafka-upsert` halted `public.accounts`, `invoices`, `ledger` and
  `payments` at its first flush: `SINK_REJECTED`, "the Kafka sink wasn't told the
  source's server (bind_source)". The code: the Kafka source's `preflight` returns `origin: None`,
  the worker binds only `Some`, and `messages` and `upserts` both start with
  `debezium_source(table)?`.
- **V2, the codec:** the three new tests passed (JSON, Avro, Protobuf). The whole codec suite
  passed unchanged: 71 unit tests, and the goldens (`debezium_golden`, `debezium_upsert_golden`,
  `debezium_protobuf_golden`, `decode`), so the PostgreSQL and MySQL messages didn't move.
- **V3, the E2E:** both new tests passed against test-infra's broker and registry. The changelog
  test saw `[("r", 1), ("r", 2), ("r", 3), ("u", 2), ("d", 3), ("c", 4)]` (the upstream's copy is
  its snapshot's reads, carried through as `r`). With the Kafka source's preflight set back to
  `origin: None`, both failed on their first wait, as in V1. Every Kafka-source E2E then passed,
  8 of 8 (the Debezium ones skip without Connect).
- **V4, the crates' ITs:** `data-avalanche-source-kafka` 71 + 2 passed, the new `pre.origin`
  assert among them. `data-avalanche-sink-kafka` 79 + 1 passed, `a_kafka_source_binds_its_own_connector`
  among them; `each_security_protocol_commits` skipped there: it reads the broker's TLS files from
  `test-infra/.tls/kafka`, which exist only in the checkout that started the broker (the task
  runs it there, or CI does).
- **V5, the gates, the docs and the spec patches:** `cargo fmt --all --check` clean after
  `cargo fmt`; the three clippy runs (the workspace, `e2e-hooks`, `--no-default-features`) clean;
  `cargo test --workspace` 2,518 passed, 0 failed. `npm run build` in `docs/`: every internal link
  valid. The script applied S-M21h.1 and S-M21h.2 to a copy of `Data-Flow.md`, each old text
  found once.

## Tasks

### Task 1: The codec writes a Kafka source's `source` block

**Files:**
- Modify: `crates/data-avalanche-codec/src/debezium.rs` (`Connector`, `DebeziumSource`, `At`,
  `Fact`, the field tables, `batch_events`'s `db`, `at`)
- Modify: `crates/data-avalanche-codec/src/{debezium_json.rs,debezium_avro.rs,debezium_protobuf.rs}`
  (tests)
- Modify (`topics: None` in each `DebeziumSource` literal):
  `crates/data-avalanche-codec/tests/{debezium_golden.rs,debezium_upsert_golden.rs,debezium_protobuf_golden.rs,decode.rs}`,
  `crates/data-avalanche-codec/src/debezium.rs`'s own test, `xtask/src/types.rs`,
  `crates/data-avalanche-sink-kafka/src/tests.rs` (`a_topic_name_is_…`)

**Interfaces:**
- Produces: `Connector::Kafka` (`as_str()` `"kafka"`); `DebeziumSource { …, topics: Option<String> }`;
  in the JSON tests, `pub(crate) fn kafka() -> DebeziumSource` and
  `pub(crate) fn kafka_log() -> TableChangeLog`, which the Avro and Protobuf tests import.
- Consumes: `SourceSeq::Kafka { partition: u32, offset: u64 }` (core, as it is).

- [ ] **Step 1: Write the failing tests**

In `debezium_json.rs`'s tests, beside `pg()`:

```rust
/// A Kafka source's (M21h): its topics `shop.{schema}.{table}`.
pub(crate) fn kafka() -> DebeziumSource {
    DebeziumSource {
        connector: Connector::Kafka,
        version: "1.5.0".into(),
        topics: Some("shop.{schema}.{table}".into()),
        ..pg()
    }
}

/// One insert of `t` (id 1) read from partition 2 at offset 41 of `shop.public.t`.
pub(crate) fn kafka_log() -> TableChangeLog {
    let mut e = event(O::Insert, None, Some(full(1)));
    e.change_seq = SourceSeq::Kafka { partition: 2, offset: 41 };
    log(table(&["id"]), vec![e], false)
}
```

`a_kafka_source_names_the_message_each_event_was_read_from` (JSON with schemas): the payload's
`source` is exactly

```rust
json!({
    "version": "1.5.0", "connector": "kafka", "name": "srv",
    "ts_ms": COMMIT_TS.div_euclid(1000), "snapshot": "false", "db": "shop",
    "sequence": null, "ts_us": COMMIT_TS, "ts_ns": COMMIT_TS * 1000,
    "schema": "public", "table": "t", "topic": "shop.public.t",
    "partition": 2, "offset": 41
})
```

the `source` field's schema is named `io.data_avalanche.connector.kafka.Source`, and its fields
after the first nine are, as `(field, type, optional)`: `("schema", "string", false)`,
`("table", "string", false)`, `("topic", "string", false)`, `("partition", "int32", false)`,
`("offset", "int64", false)`. Then three refusals, each `Err(CodecError::Source(_))`: a PostgreSQL
`_seq` (`log(…)` of `event(…)`) under `kafka()`; `kafka_log()` under `pg()`; `kafka_log()` under
`kafka()` with `topics: None`.

`debezium_avro.rs`'s `a_kafka_source_s_block_names_its_message`: in
`debezium_avro_schemas(&kafka_log(), &kafka(), false)`'s value schema, the `source` field's type
has `name` `Source` and `namespace` `io.data_avalanche.connector.kafka`; the messages decoded with
the module's `values` hold, in the `source` struct, `connector` `kafka`, `db` `shop`, `topic`
`shop.public.t`, `partition` (Int32) 2 and `offset` (Int64) 41.

`debezium_protobuf.rs`'s `a_kafka_source_s_block_names_its_message`: the first envelope decoded
with the module's `envelopes` has `source.connector` `"kafka"`, `db` `"shop"`, `topic`
`"shop.public.t"`, `partition` 2, `offset` 41.

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p data-avalanche-codec --lib kafka`
Expected: FAIL to compile: no variant `Connector::Kafka`, no field `topics`.

- [ ] **Step 3: Implement the connector in `debezium.rs`**

- `Connector::Kafka`: `as_str()` `"kafka"`, `source_schema_name()`
  `"io.data_avalanche.connector.kafka.Source"`; its doc says it is ours, a Kafka source's.
- `DebeziumSource.topics: Option<String>`, documented as the source's topic template with
  `{prefix}` filled, naming the topic each event was read from.
- `At::Kafka { topic: String, partition: u32, offset: u64 }`; `Fact::{Topic, Partition, Offset}`,
  valued in `source_values` from `At::Kafka` (`partition` as `i64::from`, `offset as i64`).
- The tail, after `BINLOG_SOURCE_TAIL`, and its arm in `source_table`:

```rust
/// A Kafka source's (ours, M21h): the table, then the message the event was read from.
static KAFKA_SOURCE_TAIL: [SourceField; 5] = [
    field("schema", Kind::String, false, Fact::Schema),
    field("table", Kind::String, false, Fact::Table),
    field("topic", Kind::String, false, Fact::Topic),
    field("partition", Kind::Int32, false, Fact::Partition),
    field("offset", Kind::Int64, false, Fact::Offset),
];
```

- `batch_events`'s `db`: `Connector::Postgresql | Connector::Kafka` split `_source_db` at its
  first `/` as PostgreSQL's does (a Kafka source's is `broker/prefix`).
- `at` takes the log's table (`fn at(source, table: &TableRef, seq, txn)`) and gains the arm:

```rust
(Connector::Kafka, SourceSeq::Kafka { partition, offset }) => {
    let topics = source.topics.as_deref().ok_or_else(|| {
        CodecError::Source("a kafka source needs its topic template".into())
    })?;
    Ok(At::Kafka {
        topic: topics
            .replace("{schema}", &table.schema)
            .replace("{table}", &table.name),
        partition,
        offset,
    })
}
```

- Add `topics: None` to every other `DebeziumSource` literal (the Files list).

- [ ] **Step 4: Run the tests and the goldens**

Run: `cargo test -p data-avalanche-codec`
Expected: PASS, the three new tests among them; the goldens (`debezium_golden`,
`debezium_upsert_golden`, `debezium_protobuf_golden`, `decode`) unchanged and passing.

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche-codec xtask/src/types.rs crates/data-avalanche-sink-kafka/src/tests.rs
git commit -m "feat(codec): a Kafka source's source block — the message each event was read from"
```

### Task 2: The Kafka source names its origin, and the Kafka sink binds it

**Files:**
- Modify: `crates/data-avalanche-core/src/source.rs` (`SourceEngine`, `SourceOrigin`)
- Modify: `crates/data-avalanche-source-kafka/src/{template.rs,connector.rs,tests.rs}`
- Modify: `crates/data-avalanche-sink-kafka/src/{sink.rs,tests.rs}`,
  `crates/data-avalanche-sink-kafka/tests/sink/changelog.rs`
- Modify (`topics: None`): `crates/data-avalanche-source-pg/src/connector.rs`,
  `crates/data-avalanche-source-mysql/src/server.rs`, `crates/data-avalanche-pipeline/src/worker.rs`
  (its test's origin)

**Interfaces:**
- Consumes: Task 1's `Connector::Kafka`, `DebeziumSource.topics`.
- Produces: `SourceEngine::Kafka`; `SourceOrigin { engine, server_id, binlog_base, topics:
  Option<String> }`; `TopicTemplate::text(&self) -> String`.

- [ ] **Step 1: Write the failing tests**

- `template.rs`: `debezium_s_names_round_trip` asserts `t.text() == "shop.{schema}.{table}"`;
  `the_table_may_come_first` asserts `t.text() == "cdc-{table}-{schema}"`.
- `source-kafka/src/tests.rs`, in the IT that checks the preflight's server (the one that resolves
  `public.*` over `{prefix}.public.orders`), after the `ServerIdentity::Kafka` assert:

```rust
// The Kafka sink's `source` block: the engine and the topics (M21h).
assert_eq!(
    pre.origin,
    Some(SourceOrigin {
        engine: SourceEngine::Kafka,
        server_id: None,
        binlog_base: None,
        topics: Some(format!("{prefix}.{{schema}}.{{table}}")),
    }),
);
```

- `sink-kafka/src/tests.rs`, hermetic, `a_kafka_source_binds_its_own_connector`, through
  `debezium_source(&items())` (made `pub(crate)` in Step 3):
  - a `KafkaSink::new(config("out"))` told nothing refuses: `SinkError::Permanent` whose reason
    contains `bind_source` (DA-SINK-26's halt, pinned);
  - bound to `SourceOrigin { engine: SourceEngine::Kafka, server_id: None, binlog_base: None,
    topics: Some("shop.{schema}.{table}".into()) }`, it is `DebeziumSource { connector:
    Connector::Kafka, name: "out", version: env!("CARGO_PKG_VERSION"), server_id: None,
    binlog_base: None, topics: Some("shop.{schema}.{table}") }`;
  - `bound(config("out"))` (PostgreSQL) gives `(Connector::Postgresql, crate::DEBEZIUM_VERSION)`.

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p data-avalanche-source-kafka --lib template` and
`cargo test -p data-avalanche-sink-kafka --lib a_kafka_source_binds`
Expected: FAIL to compile: no `TopicTemplate::text`, no `SourceEngine::Kafka`, no field `topics`.

- [ ] **Step 3: Implement**

- `SourceEngine::Kafka`, documented as a Kafka source; `SourceOrigin.topics`, its doc naming the
  Kafka source's template with `{prefix}` filled (`shop.{schema}.{table}`).
- `TopicTemplate::text`: the parts joined, `Part::Schema` as `{schema}`, `Part::Table` as
  `{table}`.
- The Kafka source's `preflight`: `origin: Some(SourceOrigin { engine: SourceEngine::Kafka,
  server_id: None, binlog_base: None, topics: Some(self.template.text()) })`, its comment: the
  Kafka sink's `source` block names each event's topic, partition and offset.
- The Kafka sink's `debezium_source` becomes `pub(crate)` (the test reads it); its
  `bind_source`: `(connector, version)` per engine, `DEBEZIUM_VERSION` for the
  three databases and `env!("CARGO_PKG_VERSION")` for `Kafka` (a comment says why: no Debezium
  connector writes a Kafka source's events); `topics: origin.topics.clone()`.
- `topics: None` in every other `SourceOrigin` literal (the Files list).

- [ ] **Step 4: Run the tests**

Run: `cargo test -p data-avalanche-source-kafka --lib template`,
`cargo test -p data-avalanche-sink-kafka --lib a_kafka_source_binds`; then, with test-infra up,
`DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-kafka` and
`DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka`.
Expected: PASS. (`each_security_protocol_commits` needs `test-infra/.tls/kafka`, which exists
only in the checkout that started the broker: run it there, or let CI.)

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche-core crates/data-avalanche-source-kafka crates/data-avalanche-sink-kafka \
  crates/data-avalanche-source-pg crates/data-avalanche-source-mysql crates/data-avalanche-pipeline
git commit -m "feat(source-kafka): the preflight names its origin, and the Kafka sink binds it"
```

### Task 3: The E2E: a Kafka source into a Kafka changelog and a mirror

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/harness.rs` (`Options::kafka`'s doc, `sink_line`,
  `out_prefix`, `out_topic`)
- Modify: `crates/data-avalanche/tests/e2e/kafka_source.rs` (imports; two tests)

**Interfaces:**
- Consumes: Tasks 1–2; the module's `upstream(test, kafka, sink)`, `started_after_the_topic`,
  `PLAINTEXT`; `crate::topics::{json, cleanup_policy}`.
- Produces: `E2e::out_prefix(&self) -> String` (`<topic_prefix>_out`) and
  `E2e::out_topic(&self, table: &str) -> String` (`<out_prefix>.<schema>.<table>`).

- [ ] **Step 1: The harness**

`sink_line`'s Kafka sink takes `prefix: out_prefix()` when `o.kafka_source` is set, else
`topic_prefix()` as today; `Options::kafka`'s doc says so.

- [ ] **Step 2: Write the tests**

`a_kafka_source_into_a_kafka_changelog_names_each_message` (`ksrc_k2k`): `items (id bigint
PRIMARY KEY, doc text)` with rows 1 `a`, 2 `b`, 3 `c`; `snapshots: { mode: initial }`;
`kafka_source: Some(PLAINTEXT)`, `kafka: Some("")`, `pipelines: &upstream(test, "", "")`.
`started_after_the_topic(&e, "items")`; the written topic's events (tombstones left out) read as
`(op, id, source)` from `json(&e.out_topic("items"))`. Wait (60 s each) for 3, then after
`UPDATE items SET doc = 'changed' WHERE id = 2; DELETE FROM items WHERE id = 3;` for 5; terminate;
`INSERT INTO items VALUES (4, 'd')`; start again; wait for 6. Then:
- exactly 6 events; the first three, sorted, `[("r", 1), ("r", 2), ("r", 3)]`; the last three
  `[("u", 2), ("d", 3), ("c", 4)]`;
- each `source`: `connector` `kafka`, `name` `e.out_prefix()`, `db` `e.topic_prefix()`, `schema`
  `e.schema`, `table` `items`, `topic` `e.topic("items")`, `partition` 0;
- the `offset`s strictly increasing; no halt.

`a_kafka_source_into_a_kafka_mirror_keeps_each_key_s_row` (`ksrc_k2km`): the same table and rows;
both sides Avro through `crate::topics::REGISTRY` (`kafka_source` `"{PLAINTEXT}, encoding: avro,
schema_registry: { url: … }"`, the upstream's `kafka` entries `", encoding: avro,
schema_registry: { url: … }"`); `kafka: Some("")`, `sink: ", write_mode: mirror"`. Each key's
last message in `json(&e.out_topic("items"))`, its `doc` or `None` after a tombstone, becomes
`{1: a, 2: b, 3: c}`, then after the update and the delete `{1: a, 2: changed, 3: None}` (60 s
each); `cleanup_policy(&e.out_topic("items"))` is `compact`; no halt.

- [ ] **Step 3: Run them, then see them fail without the fix**

Run (test-infra up): `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche
--features e2e-hooks --test e2e kafka_source::a_kafka_source_into_a_kafka -- --test-threads=1`
Expected: PASS, 2 tests. Then set the Kafka source's preflight back to `origin: None` (not
committed), run again: both FAIL on their first wait (the tables halt `SINK_REJECTED`); restore.

- [ ] **Step 4: The whole file and the gates**

Run: the same command with `kafka_source::` (every Kafka-source E2E; the Debezium ones skip
without Connect, as in CI's legs that lack it), `cargo clippy -p data-avalanche --features
e2e-hooks --all-targets -- -D warnings`.
Expected: PASS; clippy clean.

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche/tests/e2e/harness.rs crates/data-avalanche/tests/e2e/kafka_source.rs
git commit -m "test(e2e): a Kafka source into a Kafka changelog and a Kafka mirror"
```

### Task 4: The docs and the records

**Files:**
- Modify: `docs/src/content/docs/configuration/kafka.md` (Change events),
  `docs/src/content/docs/configuration/kafka-source.md` (its first paragraph)
- Modify: `doc/analysis/CDC_Design_Gap_Analysis_v1.md` (DA-SINK-26; §117; `updated:`),
  `doc/v1.5/README.md` (the M21h row's status)

- [ ] **Step 1: The docs site**

- `kafka.md`, Change events, a bullet after the TOAST one: from a Kafka source (1.5) no Debezium
  connector wrote the events, so the `source` block is data-avalanche's own,
  `io.data_avalanche.connector.kafka.Source`: `connector` `kafka`, `version` the data-avalanche
  version that wrote it, `db` the source's `prefix`, and after `schema` and `table` the `topic`,
  `partition` and `offset` of the message each event was read from; Debezium's common fields
  (`ts_ms`, `snapshot`, …) mean what they mean for the other connectors.
- `kafka-source.md`, its first sentence: "into any sink, Kafka included", and one more: into a
  Kafka sink, each change event's `source` block names the message it was read from (linking
  `kafka/#change-events`).

- [ ] **Step 2: The records**

- The tracker: a DA-SINK-26 row after DA-SINK-25 in the sink table ("Kafka sink: a Kafka source's
  pipeline halts every table (`bind_source`)", 🟡, ✅, "§117. Found in the manual-test run on PR
  #130 …; **✅ 2026-12-28 (§117):** …, D-M21h.1–3. A 1.5.0 row, not counted"); §117 "1.5.0 M21h:
  a Kafka source into a Kafka sink (2026-12-28)": the finding, the fix, the decisions, the spec
  patches, what is carried; the counts' preamble gains "2026-12-28 for M21h (§117: DA-SINK-26 🆕
  ✅, a 1.5.0 row, not counted)"; `updated: 2026-12-28`.
- `doc/v1.5/README.md`: the M21h row's status, executed on its branch.

- [ ] **Step 3: Build the docs**

Run: `npm run build` in `docs/`.
Expected: PASS, every internal link valid.

- [ ] **Step 4: The gates**

Run: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
`cargo clippy --workspace --all-targets --no-default-features -- -D warnings`,
`cargo test --workspace`.
Expected: clean; every test passes.

- [ ] **Step 5: Commit**

```bash
git add docs doc/analysis/CDC_Design_Gap_Analysis_v1.md doc/v1.5/README.md
git commit -m "docs: a Kafka source into a Kafka sink; gap v1 §117"
```

## Deviations found during execution

- **Task 1 also changes `crates/data-avalanche-sink-kafka/src/sink.rs`** (found in the pre-flight
  scan): `bind_source` builds a `DebeziumSource` too, and the Files list missed it, so the commit
  wouldn't have compiled. It gets `topics: None` there; Task 2 replaces that with the origin's.
- **Task 2's `a_kafka_source_binds_its_own_connector` is `each_source_engine_binds_its_own_connector`:**
  its review found MySQL's and MariaDB's arms of `bind_source` untested in the sink's crate, so it
  covers all four engines (the connector, the version, and the binlog facts passed on).
- **Task 3 also changes `crates/data-avalanche/tests/e2e/{topics.rs,kafka.rs}`** (its review):
  `last` takes a topic, so the mirror test reads the written one with it. The two tests' waits
  fail at the first halt, naming it (`without_a_halt`): without the fix both now fail in seconds,
  `SINK_REJECTED` and `bind_source` in the message, not on a 60 s timeout.

- **From the whole-branch review (its fix wave):**
  - V-169 (D-M21h.6), in `crates/data-avalanche-config/src/rules/cross.rs` beside V-155, whose
    prefix and broker reading it shares; the reference pages regenerated.
  - `partition` and `offset` optional, null for a job's truncate (D-M21h.7), in `debezium.rs`: a
    `T` in a snapshot log. Only a job's truncate is in one: a replayed chunk carries rows alone, as
    a truncate met in a replay halts its table.
  - Task 3's changelog E2E replayed nothing: its first run ended with a drain, which checkpoints.
    It now pauses the pipeline while the upstream writes the update and the delete, pauses the
    upstream, and starts a process that crashes at its first commit
    (`DATA_AVALANCHE_E2E_CRASH=sink_committed:1`), which only the resumed Kafka-to-Kafka pipeline
    can make. The stored position is asserted unmoved, so the next start reads those messages again.
  - The marker-size halt names a Kafka source's partitions beside a very wide schema
    (`sink-kafka/src/sink.rs`).
  - Task 4's docs: the `source` block's fields said one by one (the common ones don't mean what they
    mean for a database), the warning about a sink that writes the topics its source reads, and the
    recovery of a mirror whose Kafka source still holds a truncate.

## After the last task

Pause (the workflow's step 4). The whole-branch review and its fixes start when Oleksii asks;
then the PR (`1.5.0 M21h: a Kafka source into a Kafka sink`). After it merges, PR #130's
manual-test setup runs `pg-billing-kafka-upsert` as its README says.

## Carried

- **A Kafka source's upstream facts** (the upstream connector, its LSN or binlog place) aren't
  carried into the block (D-M21h.2): a later release may add them as optional fields, if a
  consumer needs them.
