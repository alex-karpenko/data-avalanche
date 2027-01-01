---
updated: 2027-01-01
domain: Architecture
tags: [kafka, object-store, changelog, serialization, debezium, sources, sinks, research]
resolves: [DA-SINK-15, DA-SINK-16, DA-SINK-17, DA-SINK-18, DA-SINK-19, DA-SRC-42, DA-SRC-43, DA-DEP-7, DA-CFG-11]
---

# Sources and Sinks Expansion: Kafka, Object Store, and What Else

This doc is the research for the next large feature release: new sink types (Kafka, an object
store, others) and new source types (Kafka, others). It covers:
- what the current code allows;
- the changes needed;
- the pitfalls;
- the probes to run before any plan;
- a proposed rollout.

Oleksii decided §13's Q-SS-1…11 on 2026-12-13. No spec is changed here: §10 lists the spec
patches a plan would propose, and Q-SS-1's principle change still goes through a spec patch.

**Scope rulings** (Oleksii, 2026-12-13):
- **Iceberg is one more sink type** in this research. It isn't held back as "v2"; what limits it
  is the crate's readiness (§8.1).
- **Kafka 3.x is in scope** beside 4.x (§5.1).

**What the terms mean** (Oleksii, 2026-12-13):
- `jsonl`: one JSON object per line.
- `jsona`: a JSON array of rows.
- `jsonb`: binary JSON (CBOR or MessagePack).

**Where the facts come from:**
- **Code facts:** read on `main` at `11cb621` (1.2.0 plus #66).
- **External facts:** crate docs and web searches, 2026-12-13. They are marked **(to verify)**
  until a probe (§11) measures them. An upstream claim is never proof.

## 1. Summary of findings

1. **The pipeline collapses changes as they arrive.** The buffer keeps only the latest image of each key (`crates/data-avalanche-pipeline/src/buffer.rs:1-2`), and the before-image is dropped there.
   - Kafka with Debezium output and object-store change files both need **every** change, in order, with before and after. That data doesn't survive past the buffer today.
   - The largest piece of core work is therefore a **changelog path**: an append-only event buffer, a new boundary type, and a new sink method. `WriteMode::Changelog` already exists as a reserved value (`core/src/sink.rs:43`, V-089).
2. **"Idempotency is correctness" holds only for mirror sinks.** The Delta sink is safe under replay because MERGE by key absorbs duplicates. An append sink (a Kafka topic, files) duplicates whatever is replayed.
   - The position guard is described as "an optimization". For append sinks it must become correctness.
   - Two things are needed. First, a **per-transaction guard**: drop each transaction whose commit position the stored marker already covers, instead of skipping whole change sets. Second, **atomic data + marker** in the sink.
   - This changes a spec principle (Data-Flow Phase 4), so it needs Oleksii's approval.
3. **Kafka can give exactly-once delivery natively.**
   - **Fencing:** a transactional producer with `transactional.id = da-<pipeline-id>` fences a zombie when a new owner calls `init_transactions`. That matches our lease-epoch fence.
   - **Atomic markers:** the marker records can go in the same transaction, in a compacted control topic.
   - **A bonus:** a flush's tables can commit in one Kafka transaction, so Kafka gets cross-table atomicity, which Delta doesn't have.
   - **The reader's side:** consumers must read with `isolation.level=read_committed`.
4. **An object-store sink can only append.** Files can't delete rows.
   - **Exactly-once** works this way: the file is named by the first transaction after the marker (that name is deterministic under replay), written by a plain PUT, then the marker document is updated by compare-and-swap in the pipeline state.
   - **The catch:** a reader that lists the prefix can briefly see a file that a retry will overwrite.
   - For readers who need full transactional (ACID) guarantees, the answer is **Delta or Iceberg in changelog mode**. Both are cheap once the changelog path exists: Iceberg's append commit works on the crate today (§8.1).
5. **A Kafka source fits `SourceConnector` only partly.**
   - It has no keyset snapshot (`read_chunk`), no `fetch_rows`, no catalog, and no server-side acknowledgment.
   - It needs a `SourceCapabilities` declaration, as sinks already have; a new position dialect (per-partition offsets, partially ordered like GTID sets); and a decoder from Debezium/Avro/JSON into `CdcEvent`.
   - **The payoff is large:** "any Debezium-supported database → Delta", which covers Oracle, SQL Server, Db2 and MongoDB without native connectors.
6. **Client and packaging.**
   - `rdkafka` (wrapping librdkafka, a C library) runs transactions, fencing and `read_committed` on Kafka 4.4.0, 3.9.2 and Redpanda v26.3.2: measured 2026-12-23 with `rdkafka` 0.40.0 and librdkafka 2.16.0 (probes K1–K5, §11.2). That it is the only mature Rust client with transactions is still **(to verify)**.
   - Pure-Rust clients are either minimal (`rskafka`: no transactions found) or new (`krafka`, `kafkit-client`).
   - With `rdkafka`, the Docker image and CI must build librdkafka statically. It also adds an OpenSSL stack beside rustls (DA-DEP-5 again) and new `cargo audit` and `xtask deps` entries.
7. **Serialization should be a shared crate.** It turns Arrow change batches into bytes, and both new sinks (and the Kafka source, in reverse) use it.
   - It has two axes: the **envelope** (`debezium`, `row`) × the **encoding** (`json`, `jsonl`, `jsona`, `cbor`/`msgpack`, `avro`, `protobuf`, `parquet`, `csv`).
   - `arrow-json` and `parquet` (already in the tree) and `arrow-avro` (arrow 59 line, with Confluent framing) cover most of it. `arrow-avro`'s `FingerprintStrategy::Id` framing is read by the registry's own console consumer (probe K6), and its `Encoder` writes the Debezium envelope's nested unions and named references (K7; the codec's `debezium_avro`): measured 2026-12-23.

8. **Iceberg and the Kafka lines.**
   - **Iceberg** is a sink like the others here. Its changelog (append) shape is buildable on the crate now; its mirror shape waits for a delete-capable commit, and its arrow line must match the workspace's (§8.1).
   - **Kafka 3.x and 4.x** are both in scope. 3.x lacks KIP-890's per-transaction epoch bump, so our own fence stays a second check there; 4.x on every change, 3.9 weekly (§5.1).

## 2. Where the code stands (what the new work plugs into)

| Area | Today | Consequence |
|---|---|---|
| `SinkKind` (`core/src/sink.rs:22`) | `Delta`, `Iceberg`; the text is recorded as `sink_type` in state | New variants. Changing `sink.type` re-seeds the pipeline (config §11.2) |
| `Sink` trait (`core/src/sink.rs:322`) | Per-table: `table_state`, `held_tables`, `ensure_table`, `evolve`, `commit(TableChangeSet, CommitMarker)`. Fence before guard, marker = union | Mirror sinks fit as they are. Append sinks need a new method and a per-transaction guard |
| `SinkCapabilities` | write modes, schema ops, partition transforms; checked at start | Extend: logical types each sink can encode, PK-less tables, cross-table atomicity |
| `TableChangeSet` (`core/src/change_set.rs`) | Collapsed: ≤1 upsert or delete per key; no before-image; split slices; snapshot and reposition flags | Unusable for event output. A sibling `TableChangeLog` is needed |
| Buffer (`pipeline/src/buffer.rs`) | Collapses on arrival, in two layers (the open transaction, the committed ones) | A second buffer kind chosen by `write_mode`. Memory grows with **events**, not keys |
| `CdcEvent` (`core/src/event.rs:100`) | op, before, after, `source_pos` (commit), `change_seq`, xid, commit time | Has everything Debezium needs, except source metadata (db name, server, file and pos, gtid) |
| `SourcePosition` (`core/src/position/mod.rs:29`) | `Pg`, `MySqlGtid`, `MariaDbGtid`, `BinlogFile`; covers / union / intersect | New `Kafka(offsets)` dialect, pointwise like GTID sets |
| `SourceSeq` (`core/src/event.rs:12`) | `Pg(Lsn)`, `Binlog{file_index,pos}` | New `Kafka{partition,offset}`, ordered only within one partition |
| `SourceConnector` (`core/src/source.rs:424`) | DB-shaped: preflight, resolve, prepare (slot / binlog), keyset chunks, `fetch_rows`, augment, rescan, teardown | Kafka needs `SourceCapabilities` and refusals for what it can't do |
| Checkpoint store (`pipeline/src/checkpoint.rs`) | `Slot` (PG) or `Position` (MySQL) document | A third document for Kafka offsets |
| Config `Sink` (`config/src/resolved.rs:429`) | `bucket` required, `iceberg`/`delta` blocks, `write_mode` (changelog reserved, V-089) | `bucket` only for store-backed sinks; new `kafka` / `object_store` blocks; V-089 lifted per sink |
| Config `Source` (`resolved.rs:329`) | `host`/`port`/`db`/credentials/ssl, `postgres`/`mysql` blocks | A Kafka source has brokers, topics and a registry: `host`/`port`/`db` move under engine blocks, or become optional |
| `StateLocation::CoLocated` | State under `<sink.bucket>/<sink.prefix>/.pipeline-state/` | A Kafka sink has no bucket, so it needs an explicit `state.bucket` (new V-rule) |
| Wiring (`data-avalanche/src/wiring.rs:133`) | Refuses Iceberg at start | The same pattern switches each new sink and source in |
| Image (`deploy/docker/Dockerfile`) | rust:trixie build → `distroless/cc` | librdkafka is linked statically (cmake, zlib/zstd/lz4, TLS) |
| Research | Multi_Sink §4.2 already names Kafka as a future sink "without touching capture/decode/accumulate". That holds for mirror-shaped Kafka (an upsert topic), not for event output | This doc corrects that statement (Multi_Sink §4.2 now points here) |

## 3. The core gap: mirror delivery vs event (changelog) delivery

### 3.1 Two delivery shapes

| Shape | What the target holds | Fits | Path |
|---|---|---|---|
| **Mirror** (today) | The current state of each row | Delta, Iceberg (mirror once the crate can delete, §8.1), PG/MySQL targets, ClickHouse, Elasticsearch, Redis, **Kafka upsert topic** (key = PK, value = row, tombstone = delete) | collapsed `TableChangeSet` → `Sink::commit` |
| **Changelog** (new) | Every change, in source order, with op (+ before) | Kafka (Debezium), object-store files, Delta/Iceberg append, message buses | **new** `TableChangeLog` → `Sink::append` |

### 3.2 Proposed changelog path (shape, not final code)

- **`TableChangeLog`**
  - Fields: `table`, `schema` (the after-image schema plus lineage), `events: Vec<RecordBatch>`, `position: PositionRange`, `snapshot`, `split`.
  - Event batch columns: `_op` (`c/u/d/r/t`), `_seq`, `_ts`, `_txid`, `_pos` (commit position), `_txn_index` (the event's index within its transaction), the after-image columns, the before-image columns (an optional `before` struct column), and unchanged-mask columns.
  - Invariant: events are in source order; complete transactions only, unless `split`.
- **The sink method:** `Sink::append(log, marker) -> CommitOutcome`, declared by `WriteMode::Changelog` in capabilities. A sink implements `commit`, `append`, or both.
- **The buffer:** `EventBuffer` (append, no collapse) beside the collapsing buffer, chosen per pipeline by `sink.write_mode`. Its triggers are the same (seconds, rows, bytes); the byte budget counts the before-image too.
- **The per-transaction guard (correctness for append sinks):**
  - Inside `append`, drop every transaction where `stored_marker.covers(txn_commit_pos)`.
  - It works because the buffer only ever hands over complete transactions. It works for every dialect: PG commit LSNs arrive in commit order, GTIDs are a set check, binlog positions are ordered, and Kafka offsets are compared pointwise.
  - **A split slice** (Large_Transaction) is emitted before its source commit. The marker records `(txn_start, events_emitted)`. A replay of the same transaction skips its first `events_emitted` events. This relies on the source replaying a transaction's events in the same order: **measured true** for pgoutput and the MySQL/MariaDB file binlog (K9, §11.1). The count is of row changes only: a replay's stream may carry schema messages the first read didn't.
- **Atomic data + marker, per sink:**
  - **Kafka:** marker records go to a control topic, in the same transaction as the data.
  - **Object store:** a deterministic object name, then a marker CAS.
  - **Delta append:** `txn` and `commitInfo` in the same commit, as today.
- **The checkpoint rule is unchanged:** the laggard across tables, persisted after every table's outcome.
- **PK-less tables:** in changelog mode they are allowed (config §9.4 already says so for `changelog`). Today a table without a key halts before it is accumulated (Ghost_Row §3). That check moves behind `write_mode`. The Kafka key becomes null (round-robin partitions, so no per-key ordering).
- **Snapshot rows** become `_op = r`.
- **Truncate:**
  - Event sinks: an `_op = t` event.
  - Mirror-on-Kafka: no clear exists. A truncate either halts the table, or emits tombstones for the keys we know (we don't know them all), or is documented as unsupported. The recommendation is to declare it as a capability that refuses.
- **Reposition:** the marker moves and no data is written.

### 3.3 Before-images: what each source actually gives

| Source | UPDATE before | DELETE before | Unchanged values |
|---|---|---|---|
| PG, `REPLICA IDENTITY DEFAULT` | key columns only if the key changed, otherwise none | key columns | TOAST columns `Unchanged` |
| PG, `REPLICA IDENTITY FULL` | full row | full row | none |
| MySQL/MariaDB, `binlog_row_image=FULL` (required today) | full row | full row | none |

**Changes needed:**
- **A per-table preflight warning:** "before-images partial: set REPLICA IDENTITY FULL". This is not an error, because Debezium has the same limitation.
- **An `Unchanged` value** in event output is written as Debezium's placeholder `__debezium_unavailable_value`, or re-queried (`toast_strategy: re_query`, which exists today for PG).

## 4. The serialization layer (new crate `data-avalanche-codec`)

**Input:** a `TableChangeLog` (or a `TableChangeSet` for upsert topics) plus logical type tags. **Output:** bytes for each message or file part.

| Encoding | Kafka (one message) | Object store (one file) | Crate | Notes |
|---|---|---|---|---|
| `json` | ✓ one event per message | – (use jsonl or jsona) | `arrow-json` / `serde_json` | Debezium JSON with or without the `schema` part (`schemas.enable`) |
| `jsonl` | ✓ batch message: N events, newline-separated (non-standard on Kafka) | ✓ default for logs | `arrow-json` LineDelimited | gzip/zstd per file |
| `jsona` | ✓ batch message (non-standard) | ✓ | `arrow-json` JsonArray | the whole file must be written before it is valid |
| `cbor` / `msgpack` ("jsonb") | ✓ | ✓ (CBOR sequence, RFC 8742) | `ciborium` / `rmp-serde` | CBOR has tags for decimal (4), bignum (2/3) and time (1), so it **is lossless**, unlike JSON. Recommend CBOR; MsgPack only if asked. Few consumers decode either natively |
| `avro` | ✓ Confluent framing (`0x00` + 4-byte schema id) | ✓ Avro container file (OCF) | `arrow-avro` (59.x) or `apache-avro` 0.21 | needs a Schema Registry on Kafka |
| `protobuf` | ✓ registry framing (+ message indexes) | rare | `prost` + `prost-reflect` (dynamic) | schemas are generated per table at run time |
| `parquet` | **refuse** (recommended): a file per message breaks the size limits and consumers | ✓ default for analytics | `parquet` ArrowWriter (already in the tree) | row-group sizing vs flush size |
| `csv` | – | ✓ | `arrow-csv` | lossy (no nesting, no types). Low priority |

**Envelopes:**
- **`debezium`:** `{before, after, source, op, ts_ms, ts_us, transaction}`.
  - The `source` block has the Debezium connector's fields: PG `lsn, txId, xmin, schema, table, snapshot`; MySQL `server_id, gtid, file, pos, row`.
  - The key is the PK struct.
  - Optionally, a transaction-metadata topic (BEGIN/END).
- **`row`:** the flat after-image plus lineage `_op, _seq, _ts, _source_db, _pipeline`. This is the "ExtractNewRecordState" shape, the easiest for warehouses.
- **(mirror upsert topic):** value = row, tombstone on delete.

**Hop 3c type mapping** (a new section in `Type_Mapping.md`). JSON is shown with Debezium semantic names:

| Logical | JSON (`row`) | Debezium JSON | Avro |
|---|---|---|---|
| int8–64 | number | INT* | int/long |
| `UInt64`, `decimal(20,0)` | **string** (beyond 2^53) | Decimal bytes (base64), or `decimal.handling.mode` string/double | decimal(20,0) bytes |
| decimal(p,s) | string (default) / number (option) | `org.apache.kafka.connect.data.Decimal` | decimal logical |
| unconstrained numeric | string | `VariableScaleDecimal {scale,value}` | string or bytes+scale |
| float NaN/±Inf | **not in JSON**: string or null (option) | `"NaN"` text in some modes | float/double ok |
| timestamp with tz | RFC 3339 `Z` | `ZonedTimestamp` (ISO string) | timestamp-micros |
| timestamp ntz | ISO without zone | `MicroTimestamp` (int64) | local-timestamp-micros |
| date | ISO date | `Date` (int32 days) | date |
| time | ISO time | `MicroTime` (int64) | time-micros |
| uuid | string | `Uuid` | uuid |
| json | embedded JSON or string (option) | `Json` (string) | string |
| bytes | base64 (option hex) | per `binary.handling.mode` | bytes |
| array | array | array | array |
| enum / set / bit | string / array / string | `Enum`, `EnumSet`, `Bits` | string |
| Unchanged (TOAST) | placeholder or omitted (option) | `__debezium_unavailable_value` | placeholder |

**Measured against Debezium 3.8.0.Final (probe K7, 2026-12-23):** the table above is the plan; `Type_Mapping.md`'s Hop 3c holds what the golden tests pin. Where it differs from this table (the full divergence list, with `tinyint(1)`/`tinyint`, `jsonb`, `enum`/`bit`/`year`, `set` and the rest, is in `Type_Mapping.md`'s Hop 3c; this is a summary, not the whole list):
- `UInt64` / `decimal(20,0)` is a `Decimal` (base64 two's complement), where Debezium's default writes MySQL `bigint unsigned` as `int64` and `u64::MAX` as `-1`.
- An unconstrained PostgreSQL `numeric` is our log's `Utf8`, so the envelope writes a string where Debezium writes `VariableScaleDecimal {scale, value}`.
- NaN and the infinities are the strings `"NaN"`, `"Infinity"` and `"-Infinity"` in Debezium's JSON, and native floats in Avro.
- `enum`, `set` and `bit` reach our log as a plain string, a list and bytes, so the envelope writes those where Debezium writes `Enum`, `EnumSet` and `Bits`.
- An update that changes the key is three messages in Debezium (a `d`, its tombstone, a `c`), and our envelope splits it the same way.
- Debezium's JDBC sink rebuilt the table from our topic in JSON and Avro, with the tombstone caveat in §11.2.

**Debezium compatibility (decision Q-SS-3):** "Debezium-shaped" is cheap. "Readable by Debezium consumers" is the real requirement: the JDBC sink, Flink `debezium-json`/`debezium-avro-confluent`, ClickHouse, Materialize and Snowflake connectors. Meeting it takes golden-file tests against output from the real Debezium 3.x connectors on the same tables. Schema names follow `<topic.prefix>.<schema>.<table>.Value/Key/Envelope`.

## 5. Kafka sink

**Configuration sketch:**
```yaml
sink:
  type: kafka
  write_mode: changelog            # changelog (events) | mirror (upsert topic)
  kafka:
    brokers: [..]                  # or a named globals.kafka.clusters entry, shared with sources
    security: {protocol: sasl_ssl, sasl: {mechanism: scram-sha-512 | plain | oauthbearer | aws_msk_iam | gssapi, ...}}
    topic: "{prefix}.{schema}.{table}"   # template; one topic per table (Debezium naming)
    create_topics: {partitions: 6, replication_factor: 3, config: {...}} | false
    key: primary_key | none | [columns]
    envelope: debezium | row
    encoding: json | avro | protobuf | cbor | msgpack | jsonl | jsona
    schema_registry: {url, auth, subject_strategy: topic | record | topic_record, compatibility_check: true}
    delivery: exactly_once | at_least_once
    compression: zstd | lz4 | snappy | gzip | none
    max_message_bytes: 1MiB        # must match the broker/topic; oversize → halt the table, or split for jsonl
    transaction_metadata_topic: null | "{prefix}.transaction"
    tombstones: true               # after a delete (compaction)
```

**Design decisions in the proposal:**
- **One producer per pipeline.** Its `transactional.id = da-<pipeline-id>`, and the producer is idempotent (`acks=all`). Each flush is one Kafka transaction: begin → produce every table's events and one marker record per table to `<prefix>.__da_markers` (compacted, key = pipeline/table) → commit.
- **Fence:** the new owner's `init_transactions` fences the old producer. Measured 2026-12-23 (probe K2, Kafka 4.4.0, 3.9.2 and Redpanda): the old producer's `commit_transaction` fails with `Fenced` (`RDKafkaErrorCode::Fenced`, fatal, no abort possible), mapped to `CommitOutcome::Fenced`; its records are never read by a `read_committed` consumer. A **late `send`** after the new owner's init fails in the delivery report with `InvalidProducerEpoch` (a `KafkaError::MessageProduction`, not a transaction error), so M20c must map that delivery error to `Fenced` too. A crashed owner's open transaction is aborted by the next owner's `init_transactions` in about 0.6 s. The marker's `owner_epoch` stays as a second check and for `evolve`.
- **`table_state` / `held_tables`:** read the marker topic to its end (read_committed) at start, then keep it in memory (single writer under the lease).
- **`ensure_table`:** create the topic (AdminClient) or check that it exists, and check `max.message.bytes` and `cleanup.policy` (`compact` for upsert topics).
- **`evolve`:**
  - With a registry: register the new schema version. The registry's compatibility check decides `Applied` or `Unsupported`. For example, under BACKWARD, an added column needs a default (we give `null`); a drop is fine; a type change is mostly refused; int→long is allowed in Avro.
  - Without a registry: `Applied` (schemaless JSON).
  - Drop and rename are `Applied` (the next message simply lacks or renames the field), with a warning.
- **Partitioning:** murmur2 of the key, the Java default, so other producers' and consumers' partitioners agree. librdkafka's default is `consistent_random`, so `partitioner=murmur2_random` must be set **(pitfall)**.
- **Ordering:** per key within a partition. Requires the idempotent producer (in-flight ≤ 5, kept in order).

**Kafka pitfalls:**
- **K-P1 Consumers' isolation level.** Default consumers read uncommitted data and would see aborted (zombie) writes. The docs must require `read_committed`. Measured 2026-12-23 (K1): `read_uncommitted` returned 8 records where `read_committed` returned the 5 committed, on all three brokers.
- **K-P2 Transaction timeout.** `transaction.timeout.ms` defaults to 60 s, and the broker's max is 15 min. A flush must finish produce + commit within it. Large flushes or slow brokers abort. Measured 2026-12-23 (K4): the timeout isn't the moment a transaction ends, since the broker checks for expired ones on its own interval (10 s by default): with a 10 s timeout, a commit 15 s in succeeded on Kafka 4.4.0 in two of three runs and was `Fenced` (fatal) in the third; on 3.9.2 and Redpanda it was `Fenced` in the run recorded. At 30 s all were `Fenced`. The README puts the 15 s outcome down to the expiry check's timing ("not stable"), and reports the three-run spread for 4.4.0 only, so the 15 s answers are not a difference between the brokers. With the default 60 s the bound would be about 70 s (inferred: the timeout plus the 10 s check interval; not measured). The sink should split a flush into several transactions only at table boundaries, then advance markers per transaction.
- **K-P3 Last-stable-offset stall.** An open, hung transaction blocks every `read_committed` consumer of those partitions until the timeout. Keep the timeout tight and abort on error. Measured 2026-12-23 (K4): a reader saw 0 of the 5 records another producer had committed after the open transaction, for 5 s, and all 6 within 1 ms of the open transaction's commit, on all three brokers. Redpanda's offsets aren't dense (1,3,4,5,6,7), so nothing may assume consecutive offsets.
- **K-P4 Message size.** The 1 MB default (`message.max.bytes` vs topic `max.message.bytes`) is easily exceeded by wide rows, JSON with schema, or batch messages. Check at start and halt the table on overflow (`SINK_REJECTED`). Measured 2026-12-23 (K5): both limits must be raised, the producer's `message.max.bytes` (the client refuses at produce) and the topic's `max.message.bytes` (the broker refuses at delivery), and both fail with `MessageSizeTooLarge`. A Debezium event with its schema is 3.2 kB for the probe's row, twice the plan's estimate, and compresses to 1.7% (zstd), 2.7% (gzip) or 4.9% (lz4) of the log (K5, §11.2).
- **K-P5 Transactions on Kafka-compatible services.** Support varies: Event Hubs, some managed or "diskless" Kafkas. **(to verify per vendor)**: transactions are measured on Kafka 4.4.0, 3.9.2 and Redpanda v26.3.2 only (K1–K5, 2026-12-23). `delivery: at_least_once` is the fallback, with markers in object-store state after acks: duplicates on crash, documented.
- **K-P6 Schema Registry is a second system that can fail.** Its availability, auth and subject naming need handling. Cache by schema fingerprint. A compatibility failure halts the table.
- **K-P7 Tombstones.** They are needed for compaction, but `row`-envelope consumers mistake them for nulls. Make them configurable. Measured 2026-12-23 (K7, §11.2 "K7 consumers"): with our tombstones Debezium's JDBC sink rebuilt PostgreSQL's table in both encodings but failed on MySQL's (it creates a missing table from its batch's first record, a tombstone there), and without them all four runs rebuilt. The `debezium` envelope's tombstones are optional (D-M20b.7); the Kafka sink's default is M20c's call.
- **K-P8 Topic auto-creation.** It gives the wrong partitions and RF. Default is to require topics, or create them through AdminClient with explicit settings. **Null keys on compacted topics:** a truncate's message (any table) and every event of a keyless table have a null key (the codec, `KafkaMessage`), and Kafka refuses a record without a key on a compacted topic (Kafka's documented rule, not measured here). Our truncates are kept by default (D-M20b.6) where Debezium skips them, so with compacted topics a truncate would be refused and, inferred, its flush's transaction with it. M20c decides what to do; `ensure_table` already checks `cleanup.policy` (above). See `Type_Mapping.md` Hop 3c, "For the sink that produces them".
- **K-P9 Repartitioning a topic** moves keys and breaks per-key order for consumers. Document it; never do it ourselves.
- **K-P10 AWS MSK IAM** needs a SigV4 OAUTHBEARER token callback, which is our code (rdkafka exposes the callback). **(to verify)**
- **K-P11 Debezium semantics people expect:** heartbeat messages, the transaction topic, `ts_ms` meaning, snapshot `"last"` markers. Choose explicitly what we emit.
- **K-P12 Throughput.** One transactional producer per pipeline serializes flushes; produce latency adds to lag. librdkafka batching (`linger.ms`) must be tuned against our flush cadence.

### 5.1 Kafka 3.x and 4.x

Both lines are in scope (Oleksii, 2026-12-13), for the sink and the source. What differs for us:

| Concern | 3.x (3.9 the last line **(to verify)**) | 4.x | Consequence |
|---|---|---|---|
| Metadata | ZooKeeper or KRaft (KRaft production-ready from 3.3) | KRaft only | 3.9 tested in KRaft mode only (Q-SS-11) |
| Transactions | since 0.11; no per-transaction epoch bump | KIP-890's server-side defense: the producer epoch bumps after each commit or abort (KAFKA-14562, fix 4.0.0) | on 3.x a zombie's late produce can land in the next transaction of the same producer id: our marker's `owner_epoch` and the lease stay the second fence. A 3.9 KRaft report of transactions stuck in `PrepareCommit` (KAFKA-18957) makes K2/K4 on 3.9 mandatory. **Measured 2026-12-23 (K2, K4):** Kafka 3.9.2 gave the same codes as 4.4.0 on every fencing, crash and late-send probe (`Fenced`, `InvalidProducerEpoch`), and the same stall; no stuck transaction was reported (inferred from every run completing; not stated in the README) |
| Client protocol floor | old clients accepted | 4.0 drops very old request versions (KIP-896) **(to verify)** | librdkafka 2.x speaks both. No impact unless pinned old |
| Consumer groups | classic protocol | KIP-848 protocol (optional) | none: the source assigns partitions itself, with no group membership |
| Topic ids (KIP-516) | yes (2.8+) | yes | the source keeps no topic ids: a fingerprint instead (§7, D-M21b.2) |
| 2PC (KIP-939) | no | 4.1+, opt-in | not needed: our marker lives in the same Kafka transaction |

**Testing:** 4.x on every change, 3.9 weekly, as the source versions are tested (`Source_Version_Support.md`). Probes K1–K4 and K8 run on both (K1–K4 ran on both, and on Redpanda, 2026-12-23; K8 on both and on Redpanda, 2026-12-26).

**Decision Q-SS-11** (Oleksii, 2026-12-13): 3.9 is tested in KRaft mode only. ZooKeeper clusters are documented as "should work, untested": the client's protocol is the same in both modes.

## 6. Object-store sink

**Configuration sketch:**
```yaml
sink:
  type: object_store             # name: Q-SS-9
  write_mode: changelog
  bucket: ...; prefix: ...       # existing backends (object_store crate, P-5)
  object_store:
    encoding: parquet | jsonl | jsona | cbor | avro | csv | json(debezium per line)
    envelope: row | debezium
    compression: zstd | gzip | snappy (parquet codec) | none
    layout: "{schema}/{table}/dt={_ts:day}/"    # Hive-style; reuses PartitionTransform on _ts / columns
    file: {target_bytes: 128MiB, max_age: 15m}  # roll policy (see O-P2)
    manifest: false | true                       # per-table commit log (Q-SS-4)
```

**The commit protocol (exactly-once):**
1. Name the object `<layout>/<first-txn-pos-text>[-s<slice>]-e<owner-epoch>.<ext>`. The first transaction after the stored marker is the same on a replay. **The owner epoch is in the name (probe O1):** named by the first transaction alone, a zombie whose PUT lands after the new owner's commit replaces the committed file with fewer transactions, and its lost CAS doesn't bring them back. With the epoch, a replay by a new owner writes its own object, and after its CAS it deletes the other epochs' objects at the same first transaction; a zombie whose CAS loses deletes its own (§11.1).
2. PUT the object (atomic per object on S3, GCS and Azure).
3. CAS the per-table marker document in pipeline state (`version` precondition plus `owner_epoch`). This is the commit point, and the fence: a zombie's CAS loses.

**`table_state`:** read the marker document. **`held_tables`:** list the marker documents.

**Object-store pitfalls:**
- **O-P1 Orphans visible before the marker.** A crashed attempt's file is listed until a replay overwrites it. If the replay's end differs, the overwrite has different contents. A layout change (a new `dt=` day, because `_ts` is the event's commit time, so the same partition) is safe. A renamed prefix is not.
  - Fix A: an optional manifest (`_manifest/<n>.json`, created conditionally) that readers follow. That is essentially a small Delta log, so for ACID needs recommend Delta changelog mode.
  - Fix B: write under `_tmp/` and copy. S3 copies aren't atomic renames, so this is rejected.
- **O-P2 Small files vs lag.**
  - One file per table per flush (a flush every few seconds) leaves many tiny files.
  - Holding events across flushes delays the checkpoint, so PG keeps WAL and the lag grows.
  - Options: accept small files plus an external compaction job, or a roll policy that keeps the checkpoint behind (documented trade-off), or multipart upload parts across flushes (the parts aren't visible until complete, but the marker can't advance either).
- **O-P3 Parquet memory.** A row group is buffered whole. Bound it with `target_bytes` and DA-SINK-14-style memory accounting.
- **O-P4 Schema evolution in files.** Each file carries its schema. Readers (Athena/Glue crawlers, Spark with `mergeSchema`, DuckDB `union_by_name`) handle added columns. Type changes break them, so they are `Unsupported` → halt. A schema-history sidecar (`_schemas/<table>/<version>.json`) helps readers.
- **O-P5 Hive partition values** from a timestamp's day (`dt=`) must use UTC.
- **O-P6 Listing cost** at start (`held_tables`) when there are many tables: use marker documents, not data listings.
- **O-P7 Retention and deletion** are the user's job (lifecycle rules). The docs must say so.

## 7. Kafka source

**How it maps onto `SourceConnector`:**

| Method | Kafka realization |
|---|---|
| `preflight` | brokers reachable, the cluster id, topics exist, ACLs (describe/read), registry reachable |
| `resolve_tables` | topics by `include` regex → `TableRef` (by naming template, e.g. `prefix.schema.table`). The schema is the topic's newest message's, else the registry's latest version; no declared columns (D-M21c.1; as built, below) |
| `prepare` | The checkpoint is `replication/position.json` (`Store::Position`: a tagged position, the server, a `_seq`; D-M21b.5). None stored → a first-start snapshot: the position is each partition's end when the stream opens, and each table replays its topic from the start (§7.1). Stored → the start's checks (D-M21b.9, as fixed by M21b's review, R10): the cluster id first; then per partition an offset past the log's end (retention never shortens a log: the topic was created again, or its log truncated by an unclean leader election; a partition it had that is gone is the former), an offset before the log's start (the range), and the fingerprint, whose messages one consumer reads for every partition. A topic-level metadata error on one of the tables' topics makes the start transient; another topic's stops nothing (R16). Another source wins over the range: a failing check is `KAFKA_SOURCE_CHANGED` or `KAFKA_OFFSET_OUT_OF_RANGE`, and `offset_reset_action` picks `error` (halt) or `re_snapshot` (start again at the ends, tables replayed). A fingerprint read the broker doesn't answer within `timeouts.command` is transient (the start is retried): the watermarks put the offset inside the log, so silence isn't "no message". A partition the checkpoint lacks, in a topic it names, is at offset 0; a topic it doesn't name is added (replayed) |
| `read_chunk`, `fetch_rows`, `in_flight` | **unsupported**, declared in `SourceCapabilities` (M21a). A snapshot (the first start, or a job) is a replay of the topic inside the stream instead (`SnapshotRead::Replay`, M21a; §7.1). `re_query` is refused at start where rows can't be read back (M21a), and a V-rule comes with the source block (M21b) |
| `describe_tables` | the job's topics, by name, with their schemas (the newest message's or the registry's) |
| `open_stream` | consumer with manual `assign` + `seek` (**no consumer-group rebalancing**: our lease assigns the pipeline), `read_committed` |
| `next` | decode message → `CdcEvent` (Debezium envelope → op, before, after; upsert envelope → upsert, or delete on a tombstone or a row whose `__deleted` is `"true"`; M21c). Each message is its own transaction (`Begin … Commit`; D-M21b.4), the commit position the stream's offsets after it |
| `acknowledge` | optional `commit_offsets` to a group id, only so lag tools see progress. Our state stays the truth |
| `retained` / `detail` | per-partition lag (`high watermark − position`); `SourceDetail::Kafka` |
| `current_position` | each partition's last stable offset (where a `read_committed` reader ends), for the topics the stream reads: a finished dump's or copy's topic is left out. A transactional topic's end is past its commit marker, which the consumer reads without returning: at each heartbeat the stream's position moves to the consumer's past the markers (a `KeepAlive`), so it reaches the end, and a rescan's finding applies (M21b's review, R9) |
| `augment` / `rescan` | the writer's columns of a message that differ from the stream's → `SchemaSignal { Columns }` before its change; `augment` diffs them by name (M21c, below) |
| `reset_position` | after `OffsetOutOfRange` (retention deleted the data). First the cluster id against the lost checkpoint's: on another cluster nothing is replaced (DA-SRC-20), `re_snapshot` runs the start again (`SourceChanged`, whose `prepare` recovers) and `error` halts `KAFKA_SOURCE_CHANGED`. Otherwise `offset_reset_action: error` halts with what the start's check finds, and `re_snapshot` puts the stored topics at their ends, like `binlog_purge_action` |
| `teardown` | nothing (optionally delete the group id) |

**Positions:**
- `SourcePosition::Kafka(KafkaOffsets)`: per topic and partition, the next offset and a fingerprint, written as tagged text `kafka:{topic}/{p}={o}[@{timestamp}],…` (`crates/data-avalanche-core/src/position/kafka.rs`; as built, M21b).
- `covers`: pointwise ≥ (an absent partition = 0). `union`: the later place per partition, its fingerprint with it. `intersect`: min (the laggard checkpoint).
- **The fingerprint replaces topic ids** (D-M21b.2, probe K8): a partition's fingerprint is the timestamp of the last message read, and a start reads that message again. A topic deleted and created again differs there (or its log now ends before it) and counts as a source change. Topic ids (KIP-516) exist only through raw FFI (`rd_kafka_DescribeTopics`) and the workspace forbids `unsafe`. As built (M21b, with its review's R9, R12, R15):
  - a replay that ends on its last message, or at its tick past only markers, gives the position the last replayed message's timestamp (a `KeepAlive` after the last chunk), and the accumulator takes a fingerprint that arrives at the same offset;
  - a position moved past a commit marker keeps the last message's fingerprint. The start's read at `next − 1` then finds no message, and reads once more at `next − 2`: every offset between the fingerprinted message and the position was passed without a message, so a message exactly there is the fingerprinted one. The same timestamp resumes. Another is a source change when the consumer read past `next − 1` and met only control records first (no message after it yet); that is sound for a log that isn't compacted. When a later message comes first, `next − 1` may as well be a message compaction cleaned away, and the message at `next − 2` then not the fingerprinted one: only on such a mismatch the topic's `cleanup.policy` is read (one DESCRIBE_CONFIGS for every such topic, R18). A policy without `compact` makes it a source change; a compacted topic, or a policy that can't be read (the request refused without its ACL, a timeout), leaves the warning, never a halt. DESCRIBE_CONFIGS is optional: it only makes that mismatch decidable.
  - Limits, each a warning unless it says otherwise: a message compacted away can't decide; nor can more than one offset without a message before the position (an aborted transaction's records, or a second marker), nor a compacted topic created again and written past the marker before the start (another timestamp there reads as compaction), nor one whose `cleanup.policy` can't be read. The policy proves only the present: a topic compacted, then switched to `delete`, would halt as created again when compaction had in fact cleaned the message. And a needless halt (or under `re_snapshot` a recovery) is possible on a compacted transactional topic, in theory: the stream's last message cleaned away, and the next surviving record a control record, so the read passes `next − 1` and meets another message at `next − 2`; a partition without a fingerprint isn't checked (one at its end after a recovery without a replay, a first start under `snapshots.mode: never`, or a replay that delivered no message, until its next message: an idle one stays so; a `dump_*` table's topic, never resumed, isn't warned of, nor range-checked below the log's start, R19); and a topic copied again with its producer timestamps kept (MirrorMaker) passes as the same.
- `ServerIdentity::Kafka { cluster_id }`: a second check, not the identity (D-M21b.3, K8f: two default `apache/kafka` deployments share an id). It catches a pipeline pointed at another kind of cluster.
- `SourceSeq::Kafka { partition, offset }` orders only within a partition (`partial_cmp` is `None` across two). Each message is its own transaction (D-M21b.4): `Begin.txn` is the partition's position after it, `Commit.commit_pos` the stream's whole position.

**Kafka-source pitfalls:**
- **KS-P1 Collapse needs `_seq` comparable per key.** (partition, offset) compares only within a partition. If a key appears in two partitions (a repartitioned topic, a changed key), the order is unknown.
  - With a Debezium payload, use the source-native order from the `source` block (PG `lsn`, MySQL `file/pos`/`gtid`) as `_seq`.
  - Otherwise, halt a key seen in two partitions within a flush.
  - **As built (M21b, D-M21b.6):** the halt. The buffer checks both layers (open and committed), before changing anything, when a key's buffered image and the next change have no order, and halts the table with `TABLE_NOT_REPLICABLE` (an existing code, so a 1.5 halt document stays readable by 1.4). M21c kept the halt (D-M21c.12; Oleksii, 2026-12-26): the `source` block's order (PG `lsn`, MySQL `file/pos`/`gtid`) as `_seq` is past 1.5.0, and the halt's text says how to recover: mirror the table from a topic that keeps each key in one partition, or replicate it with `sink.write_mode: changelog`. Known limits: across flushes the order isn't checked, and the later arrival wins, as after any partition change; and a re-snapshot doesn't recover the table, since a replayed message keeps its own `_seq` (D-M21b.7) and halts again, so the halt's reason says the table can't be mirrored from the topic as it is (M21b's review, I6; the recovery is the halt's text, the docs M21d's, and the `source` block's order is past 1.5.0, D-M21c.12).
  - A flush's rows are sorted by a total order (`SourceSeq::total_cmp`: a Kafka table's partitions one after the other), never by `partial_cmp`, which isn't one across partitions (M21b's review, C1).
- **KS-P2 No source transactions across partitions.** A Debezium transaction spans topics, and partitions arrive interleaved. Per-table mirror commits don't need atomicity, so this is fine for mirror. Debezium's transaction-metadata topic could regroup transactions later (out of scope for v1 of the source).
- **KS-P3 Schemaless JSON.** Types are guessed per message, so schemas are required. Inference is refused. **As built (M21c, D-M21c.1):** the table halts `TABLE_NOT_REPLICABLE`, its text naming `schemas.enable`; there are no declared columns.
- **KS-P4 Debezium decode is the inverse of the Hop-3c table.** Every semantic type must be decoded: base64 decimals, `VariableScaleDecimal`, `ZonedTimestamp`, and placeholder values (→ `Unchanged`). Reuse the codec crate in reverse. **As built (M21c):** the codec's `decode` module; the table is in `Type_Mapping.md` (Hop 1 for a Kafka source).
- **KS-P5 The registry decides the key.** The `tables.primary_key` override is needed for row-envelope topics. **As built (M21c, D-M21c.5):** the identifier is the `tables.primary_key` entry, else the key schema's fields; a mirror pipeline's table without either halts `NO_IDENTIFIER`, a changelog pipeline's is read keyless.
- **KS-P6 Debezium's own snapshot signals are a producer-side feature.** They don't reach us; our on-demand snapshot is the re-read of §7.1 (Q-SS-7).
- **KS-P7 Exactly-once into Delta works naturally.** Offsets are deterministic positions, MERGE is idempotent, and the marker's pointwise `covers` is the guard.
- **KS-P8 Producer-side aborted transactions** are skipped by `read_committed`. A hung producer stalls us (K-P3 from the other side): watch the last stable offset vs the high watermark and warn.
- **KS-P9 The consumer group is for lag tools only** (D-M21b.10). librdkafka still looks for its coordinator for any consumer with a `group.id`, and puts a failure it doesn't retry (a group authorization failure) on the consumer's queue: the reads go past it with a warning, and a failed commit is logged. The control consumer (metadata, watermarks, the cluster id) has no group. ✅ Verified in M21d (V7, 2026-12-27): against a broker with the `StandardAuthorizer` the denied group logs "Group authorization failed", the reads go on and the rows arrive. A shared test-infra broker started before M21d has no authorizer (PLAINTEXT, nothing denied): the E2E scenario sets the ACL with `kafka-acls.sh` (D-M21d.7) and fails with its precondition's text there. The branch's `kafka-tls.sh` starts the broker with the authorizer, and every CI E2E job starts it that way, so in the jobs the scenario runs and must pass; V7 ran it on a throwaway authorizer broker.
- **KS-P10 A table excluded, then included again after retention passed** keeps its old offsets in the stored position: the start's range check then halts (or under `re_snapshot` replays) the whole pipeline, where the one table's snapshot would do. A documented limit (M21b's review, R13; M21d's docs).

### 7.0 As built (M21c, 1.5.0; DA-SRC-42, DA-SRC-43)

`doc/v1.5/M21c-kafka-decode.md`; the registry client is in `data-avalanche-kafka`, the decoders in
`data-avalanche-codec` (`decode`) and `KafkaDecoder` in `data-avalanche-source-kafka`.
- **Schemas come with the message or from the registry** (D-M21c.1, Oleksii, 2026-12-26, over also
  declaring columns). JSON carries its Connect schemas (`schemas.enable=true`); Avro and Protobuf
  read the writer's schema by the message's id (Confluent's framing). The index's "or declared" is
  dropped.
- **The decode** (D-M21c.2, D-M21c.3): `source.kafka.envelope` (`debezium` | `upsert`) and
  `encoding` (`json` | `avro` | `protobuf`) with `schema_registry` (the sink's block). Avro has a
  binary decoder of our own over the schema text, since `arrow-avro` doesn't surface `connect.*`
  attributes; Protobuf is `protox` and `prost-reflect`, with Confluent's `meta.proto` and
  `decimal.proto` bundled and the missing `field_meta` import added (K12's goldens). An Avro
  schema is read with its registry references too. Hostile schemas are bounded. Types:
  `Type_Mapping.md`, Hop 1 for a Kafka source.
- **A scalar key** (an upsert topic after `ExtractField$Key`) names no fields: the identifier is
  `tables.primary_key` (else `NO_IDENTIFIER` in mirror, keyless in changelog), and with one
  column a tombstone is a delete of it; a keyless table's tombstone halts `TABLE_NOT_REPLICABLE`
  until `tables.primary_key` names its one column. A change whose identifier column is null
  halts the table `NULL_IDENTIFIER`, in every encoding (a Protobuf NULL decimal under the
  converter's default `optional.for.nullables=false` reads as null).
- **A table's schema at start** (D-M21c.5): the writer's schema of the topic's newest message
  (each partition read from 64 messages before its end, 256 partitions at a time, each batch
  within `timeouts.command`; the newest by timestamp wins), else the
  registry's latest version of the value's subject, else the table is skipped with a warning.
  - *Deviation (execution):* the columns are the newest message's; the identifier's key is that
    message's key schema, else the newest keyed message's (a Debezium truncate has no key), else
    the registry's latest key subject. `Decoder::schema` takes `Newest { value, keyed }`.
- **A schema change mid-stream** (D-M21c.6): the writer's columns differ from the stream's, so a
  `SchemaSignal { Columns }` comes inside the message's transaction before its change; `augment`
  diffs by name (add, drop, type, nullability), and §7.2 of the schema-change spec classifies
  them. Since S-M21d.3 the signal keeps the columns the writer lacks, so a rename reads as an add
  alone, and a drop never comes from the stream. A schema `TableSchema::new` refuses halts the table.
  - *DA-SRC-44, fixed in M21d (S-M21d.1 and S-M21d.3, the hold rule):* a multi-partition topic
    read with lag holds writers from before and after an upstream `ALTER` side by side. A live
    message whose writer's columns the table's schema holds (each by name, of the same type or one
    it widens, nullable only where the table's is; each column it lacks none of the table's
    identifier columns, whatever its nullability) is read into the schema, as a replay is
    (`holds(known, identifier, writer)` in `stream.rs`). Any other writer is signalled, the hint
    the union (`signalled`): the table's columns in their order (one the writer has stays the
    table's when its type holds the writer's, nullable if either is, else the writer's; one it
    lacks kept, nullable, unless an identifier column, which halts the table), then the writer's
    new columns. An added column is one signal, not a flap. Its cost: a column dropped upstream is
    never signalled, not even by a later signal; it stays in the table, null in the rows written
    since, and the table's columns only grow (a rename adds the new name, the old one stays, null).
  - *DA-SRC-45, fixed in M21j (1.5.1; S-M21j.1–4): a topic created after the start* was read only
    from the next start (D-M21d.6, V5). Each `heartbeat` now asks the source for selected topics
    the last start didn't resolve (`SourceConnector::added_tables`; one with no message and no
    registered schema isn't named yet). The session makes what it read durable and ends, and
    Phase 0 runs again: no restart, no reconnect counted. `always` and `dump_always` don't copy a
    table the last start had. A topic the position doesn't name is read from its oldest retained
    message, under `never` too, and is in the position from the stream's open (DA-SRC-46). A
    pattern no topic fills yet still warns at the start. A database's tables resolve at start
    alone (Q-M21j-1). Left: a crash after a new topic's open and before the next checkpoint write
    forgets it, so what expires before the next start is skipped unreported. A halted table's
    offsets stand still and aren't checked (S-M21j.5), and a topic the pipeline's own Kafka sink
    writes on the same cluster is no table (S-M21j.6).
- **A replay reads the table's schema as it resolved** (D-M21c.7): each message's row is projected
  onto it by name (a missing column null, an extra one dropped, a narrower integer or `float32`
  widened, anything else `SCHEMA_MISMATCH`). The replay's last message decides whether a missing
  column was dropped or added since (the latter halts `SCHEMA_MISMATCH`). The session refuses a
  `SchemaSignal` for a replaying table. `Unchanged` in a replay keeps the earlier image's value
  (D-M21c.14).
- **A truncate in a replay halts the table** (D-M21c.8, `TABLE_NOT_REPLICABLE`; carried past
  1.5.0, Oleksii may overrule).
- **Failures** (D-M21c.9): a malformed message halts `TABLE_NOT_REPLICABLE`; a value its column
  can't take, `SCHEMA_MISMATCH`; a decimal past 38 digits under `error`, `NUMERIC_OVERFLOW`. A
  registry that refuses (4xx but 408 and 429, an unknown id, a read's 2xx that isn't its JSON)
  halts the table; one that can't answer ends the stream `Transient`, reopened from the durable
  position. A received message is kept until it is decoded (cancel safe). The halt's text is the
  registry error's own. Since 1.5.3 (M21n) the decoder keeps no registry refusal by id, only why
  a schema doesn't parse: an id the registry doesn't hold yet, or credentials since repaired,
  would else stay refused for every table. The stream keeps a halted topic's reason instead and
  doesn't decode its later messages, so they cost no request and can't end the stream. A new
  stream asks again.
- **KS-P1 keeps the halt** (D-M21c.12).
- **A Kafka source into a `debezium` Kafka sink writes a `source` block of our own** (D-M21h.2,
  1.5.0 M21h, which supersedes D-M21c.13's "no `source` block"):
  `io.data_avalanche.connector.kafka.Source`, naming the topic, partition and offset each event was
  read from. The upstream's block still doesn't pass through.
- **The wiring** (D-M21c.15): the binary depends on `data-avalanche-source-kafka` behind its
  `kafka` feature; without it, a Kafka source is refused at start with one sentence, as the sink is.
- **Carried past 1.5.0:** the `source` block's order, a truncate applied in a replay, the
  upstream's `source` block passed through, Protobuf's lost semantic types read back by an override,
  and Debezium's transaction topic (KS-P2).

### 7.1 The snapshot: a re-read from the beginning (Q-SS-7, decided)

A snapshot of a Kafka-sourced table means re-reading every message its topic still holds, from the earliest retained offset, and transferring all of it to the sink (Oleksii, 2026-12-13). It applies to the first start (`snapshots.mode: initial`) and to an on-demand snapshot job.

**How the re-read runs: the stream rewinds** (D-M21a.2, Oleksii, 2026-12-26; `doc/v1.5/M21a-source-capabilities.md`):
- The stream opens with the tables to replay, each from its earliest retained offset (or after the cursor its last durable chunk left). It brings each table's events in log order, in chunks between transactions, up to the position the stream opened at (a table not streamed after its replay, a dump or a job's copy, up to the log's end when it opened; M21l, DA-SRC-49). An empty last chunk follows, then the table's live changes.
- The chunks are change sets of their own at the frontier, flagged `snapshot`, with their ops and commit times kept. Per-key order holds, so the table converges without a reconcile.
- **The job's position** is the replay's cursor, kept in the snapshot document as a keyset cursor is. A restarted job resumes after it.

**Why not a second consumer.** The first design (this section before 2026-12-26) read the old messages with a second consumer beside the live stream, and collapsed both keep-last by `_seq`. That holds only within one partition's offsets, and it is wrong for mirror sinks: Delta's MERGE (`crates/data-avalanche-sink-delta/src/write.rs`, `merge`) and an upsert topic overwrite unconditionally. An old message emitted after the live stream's newer one for the same key lands last and reverts the row for good.

**What the rewind costs:**
- While a table replays, its mirror shows the log's past row versions until the replay catches up.
- A `truncate` job rebuilds the table from empty.
- The table's live changes wait for its replay. Other tables stream on.

**What "everything not expired" leaves out:**
- **Delete-retention topics:** messages past `retention.ms` are gone. A mirror target keeps rows whose last change expired, and rows deleted before the retained window are still deleted. Offer the job's existing `truncate` option (DA-SNAP-15): truncate, then re-read, gives "exactly what the topic still holds".
- **Compacted topics** hold the latest message per key plus recent tombstones, which is a full snapshot. Tombstones older than `delete.retention.ms` are gone, so the truncate option matters there too.
- **The logs say** how far back the re-read started (earliest offset and timestamp per partition), so the operator can see what the window covered.

## 8. Other sinks, ranked

| # | Sink | Shape | Value | Fit / exactly-once | Rust | Effort |
|---|---|---|---|---|---|---|
| 1 | **Delta changelog (append)** | changelog | history tables, audit; cheapest ACID event log | `txn` + `commitInfo` as today | deltalake (have) | S, once §3 exists |
| 2 | **PostgreSQL / MySQL target** | mirror | DB→DB replication, migration, cross-engine copies | best of all: marker table in the **same DB transaction**, so exactly-once and cross-table atomicity; `evolve` = ALTER | tokio-postgres / mysql_async (have) | M. FK order (per-table commits) → document "no FKs or deferrable" |
| 3 | **ClickHouse** | mirror (ReplacingMergeTree(`_seq`, `_is_deleted`)) | real-time analytics | idempotent by version; `insert_deduplication_token` for retries; dedup only on merge/`FINAL` | `clickhouse` (official) | M |
| 4 | **Iceberg** | mirror / changelog | already designed (Multi_Sink §7.1, config §9.4.2, catalogs) | changelog via `fast_append` works today (G2 probe); mirror waits on the crate (§8.1) | iceberg-rust | M (changelog) / L (mirror) |
| 5 | **Elasticsearch / OpenSearch** | mirror | search | `_id` = PK, `version_type=external` with `_seq` → idempotent **and** out-of-order safe | `opensearch` / reqwest bulk | M |
| 6 | **NATS JetStream** | changelog | lightweight bus | `Nats-Msg-Id` dedup window → idempotent within the window | `async-nats` (official) | S–M |
| 7 | **Google Pub/Sub, AWS Kinesis / SQS FIFO / EventBridge, Pulsar, Redis Streams** | changelog | cloud buses | mostly at-least-once (SQS FIFO 5-min dedup; Pulsar has transactions) | aws-sdk-*, google-cloud-pubsub, pulsar | M each; do after Kafka proves the event path |
| 8 | **HTTP webhook** | changelog | glue | `Idempotency-Key` header = pipeline/table/first position | reqwest (have) | S |
| 9 | **BigQuery** (Storage Write API, CDC `_CHANGE_TYPE`) | mirror | warehouses | exactly-once with committed-stream offsets | no official SDK | L. Prefer Delta/Iceberg + external tables |
| 10 | **Snowflake** (Snowpipe Streaming) | mirror | warehouses | channel offset tokens | no Rust SDK (REST) | L. Same advice |
| 11 | **Redis** (hash per key) | mirror | caches | idempotent by key | `redis` | S |
| – | Hudi, Paimon, Lance, DuckLake | – | – | no mature Rust writers (Multi_Sink §5) | – | watch |

### 8.1 Iceberg: a sink type like the others, gated by the crate

Iceberg is in this research as one more sink (Oleksii, 2026-12-13), not deferred to v2. The design exists: Multi_Sink §7.1, the config's `sink.iceberg` block and catalogs, and the probes G1–G5. What limits each shape is iceberg-rust's readiness:
- **Changelog (append): buildable now.** `fast_append` plus a `cdc.*` snapshot summary as the marker passed probe G2, and the fence pins the commit to the fenced base (DA-X-11, G2b). It needs the changelog path (§3) and a catalog (Glue, HMS or REST), which is the bulk of the work.
- **Mirror: waits for a delete-capable commit** (DA-SINK-1i). As of 2026-12-13, iceberg-rust's releases still show no public row-delta transaction **(to verify)**. A PR proposing `transaction/row_delta.rs` (#2219) exists, merge status unknown. iceberg-go 0.6 and iceberg-cpp have one. Re-probe G2c against the newest release before planning.
- **Arrow line:** iceberg-rust 0.11 is on arrow 58 and the workspace on 59 (tracker §66). One arrow major workspace-wide is the rule, so Iceberg ships only on a release that matches deltalake's arrow, or with the Delta sink behind its own feature in a separate binary.
- **Bookkeeping:** the tracker's ⏭ v2 rows (§26.2) and D-V1.4 are re-triaged when an Iceberg milestone is planned, not here.

**Fan-out:** one source → several sinks avoids a second PG slot or binlog dump per target.
- It needs per-sink markers, and the checkpoint becomes the laggard across sinks.
- It changes the pipeline model (one `sink` block), so it's a separate decision (Q-SS-6). Recommend deferring it.
- Meanwhile, Kafka sink + Kafka source pipelines give the fan-out pattern.

## 9. Other sources, ranked

| # | Source | Value | Fit with `SourceConnector` | Rust | Effort |
|---|---|---|---|---|---|
| 1 | **Kafka** (§7) | covers every Debezium connector (Oracle, SQL Server, Db2, Mongo, Cassandra), TiCDC, Maxwell; plus Redpanda, MSK, Event Hubs | partial (capabilities) | rdkafka | L |
| 2 | **PG- and MySQL-compatible services**: Aurora, RDS, Cloud SQL, AlloyDB, Azure Flexible, Neon, Supabase, YugabyteDB (pgoutput) | many users for little code | full (existing sources) | have | S each: test matrix + docs + per-vendor preflight quirks |
| 3 | **SQL Server CDC** (change tables, LSN) | enterprise | very good: an LSN position, keyset snapshot, catalog | `tiberius` | M–L |
| 4 | **MongoDB change streams** | very popular | medium: resume-token position; `_id` keyset snapshot; schemaless docs → declared schema, or a JSON/variant column; pre-images need 6.0+ | `mongodb` (official) | L |
| 5 | **Object-store file ingest** (landing JSONL/CSV/Parquet → Delta) | ELT | medium: position = listing watermark or event notifications; not CDC | have | M |
| 6 | **Oracle** (LogMiner) | high | good model; hard driver (OCI client libraries), licensing for tests (Oracle Free image) | `oracle` (OCI) | XL. Recommend via Kafka + Debezium |
| 7 | Kinesis / DynamoDB Streams, Pub/Sub, Cosmos change feed | cloud-specific | partial | SDKs | M–L each |
| – | Webhook push | – | no replay, so no durable position | – | not recommended |

## 10. Cross-cutting changes (by area)

- **core:**
  - `SinkKind` += `Kafka`, `ObjectStore`, …; `SourceType` += `Kafka`.
  - `SourcePosition::Kafka`, `SourceSeq::Kafka`, `ServerIdentity::Kafka`.
  - `TableChangeLog`, `Sink::append`, `SourceCapabilities`.
  - The `HaltReason` codes for new halts. It is `deny_unknown_fields`, so new **variants** must follow the upgrade runbook's rollback rule: an older node can't read a new code.
- **pipeline:** `EventBuffer`; guard placement; the PK-less path; checkpoint `Store::Offsets`; split slices with `events_emitted`.
- **New crates** (Cargo feature per sink, Multi_Sink §6.6):
  - `data-avalanche-codec`
  - `data-avalanche-sink-kafka`
  - `data-avalanche-sink-object`
  - `data-avalanche-source-kafka`
  - optionally `data-avalanche-kafka` (the shared client, security and registry)
- **config:**
  - The source block is reshaped: `host`/`port`/`db` per engine, kept backward compatible.
  - `sink.bucket` becomes conditional; explicit state for bucketless sinks.
  - New blocks, enums, V-rules (V-142+); reload classes (`brokers`/`topic` = PROC or re-seed); secrets for SASL and the registry through the existing secret mechanism.
  - `field_docs` and the generated pages (`cargo xtask docs`).
- **state:** the offsets document; per-table marker documents for the object sink; recorded `sink_type` / `source_type`.
- **api / console:**
  - Table facts per sink (topic: partitions and end offsets; object: files and bytes).
  - Source detail for Kafka (lag per partition).
  - A log source's snapshot endpoints run the replay (D-M21a.6, Q-SS-7 in full); only `re_query` is refused by capability.
  - `openapi.json` (BLESS).
  - Console pages for the new kinds.
- **telemetry:** produce latency, transaction commits and aborts, message bytes, registry calls and errors, consumer lag, LSO stalls, files written and bytes.
- **deploy:**
  - librdkafka built statically (`cmake-build`; TLS through OpenSSL vendored or the system's; zstd/lz4); distroless/cc stays possible.
  - GSSAPI (Kerberos) needs libsasl2, so leave it out of the default image.
  - Image size and build time go up. The Helm chart adds values for secrets mounts.
- **test-infra:**
  - In compose: Kafka 4.x and 3.9 (KRaft), and Redpanda, plus a Schema Registry (Confluent or Karapace/Apicurio).
  - Golden Debezium fixtures, generated once by a probe running real Debezium 3.x against our compose PG/MySQL.
  - New gates: `DATA_AVALANCHE_KAFKA`, `DATA_AVALANCHE_E2E_SINK`.
- **CI:** new matrix legs; E2E for each sink × source; the weekly job covers broker versions.
- **Release gates:** `xtask deps` and `audit` gain rdkafka, rdkafka-sys and openssl-sys; the licenses are BSD-2/Apache.
- **docs site:** a page per sink and source, the serialization reference, the "consumers must use read_committed" guide, and the Debezium compatibility table.
- **Specs** (only proposed; they need approval):
  - **System-Overview:** the Sources and Sinks blocks.
  - **Data-Flow:**
    - Phase 0: capabilities.
    - Phase 2c: Kafka source.
    - Phase 3: event buffer.
    - Phase 4: the changelog contract and per-transaction guard, the Kafka and object realizations.
    - Phase 5: offsets.
  - **Configuration:** §9.x blocks and V-rules; V-089 lifted per sink.
  - **Schema_Change:** evolution columns per sink.
  - **Type_Mapping:** Hop 3c, and the Kafka source's Hop 1.

## 11. Verification plan (probes first, as with lease, delta and source)

The probes go in `prototypes/stream-capability/`, run against compose services, each with a pass/fail table in its README.

| ID | Probe |
|---|---|
| K1 | rdkafka transactional produce → read_committed consume (Kafka 4.x and 3.9 KRaft, Redpanda) |
| K2 | Zombie fencing: two producers, one `transactional.id`; the old one gets `ProducerFenced`; mid-transaction crash → abort; on 3.9 (no KIP-890 epoch bump) and 4.x |
| K3 | Markers in a compacted topic in the same transaction; read back at start; cost with 1,000 tables |
| K4 | Transaction timeout vs a large flush; LSO stall measured |
| K5 | Message-size limits and compression; oversize error surfaced |
| K6 | Schema Registry: register, compatibility (BACKWARD add/drop/widen), Confluent framing via `arrow-avro` |
| K7 | **Debezium parity:** our encoder vs real Debezium 3.x output for every type in the compose PG/MySQL fixtures; a Kafka Connect JDBC sink rebuilds the table from our topic |
| K8 | Consumer: assign+seek, `OffsetOutOfRange`, topic re-create (topic id), partition added, an open transaction's last stable offset, the cluster id, a stored offset's fingerprint |
| K9 | Replay determinism of a transaction's event order (pgoutput, binlog), the basis of the split-slice skip |
| K10 | MSK IAM / OAUTHBEARER callback; Event Hubs transactions (cloud, weekly) |
| O1 | Object sink: deterministic overwrite + marker CAS under crash, on RustFS/Azurite/GCS |
| O2 | Writers cover every logical type (parquet, arrow-json, arrow-avro, CBOR) |
| O3 | Readers: DuckDB and Spark read the Hive layout across an added column; and the codec's Avro and Parquet files with the edge values (MySQL `time` beyond 24 hours or negative, clamped `±infinity` dates and timestamps) and the `uuid` and `json` types (Q-M19d-3) |
| I1 | Iceberg: re-run G2/G2b on the newest iceberg-rust; G2c (a delete-capable commit) for mirror; its arrow line against the workspace's |

### 11.1 Results (2026-12-14 and 2026-12-18, `prototypes/stream-capability/`)

| Probe | Result |
|---|---|
| K9 | ✅ PostgreSQL 19 (pgoutput v1, with spill to disk), MySQL 9.7 and MariaDB 12.3 (file binlog): a transaction's row events are the same, in the same order, on a second read and on a replay from an earlier transaction's end. **Count row changes, not messages:** PostgreSQL re-sends a table's Relation message in a new decoding session, so the replay held one more message than the first read's suffix. MariaDB's InnoDB binlog was not probed |
| O2 | ✅ Parquet: every type exact. ✅ Avro (`arrow-avro` 59): container files and Confluent-framed rows carry every value; int16 comes back as int, list elements unnamed, UTC as `+00:00`. ✅ CBOR (`ciborium`): `u64::MAX`, 38-digit decimals (tag 4 + bignum), NaN and infinity, RFC 3339 time. ⚠️ `arrow-json` 59: NaN and ±infinity written as `null`, silently; decimals and `u64::MAX` as bare JSON numbers (exact with the schema, rounded by readers that parse doubles); bytes and uuids as hex. The codec needs its own JSON encoder for the `row` envelope (§4); arrow-json needs arrow's `chrono-tz` for `"UTC"` timestamps (the workspace has it) |

| O1 (2026-12-18) | ✅ on RustFS 1.0.7 and Azurite 3.38.0 (`object_store` 0.14.2): overwrites atomic for readers (one PUT and multipart; on RustFS a read cut by an overwrite fails, never splices); create-only and version-checked updates refuse the loser, one of 8 racers wins; listings consistent at once; a crash before the CAS and its replay land every transaction once. ❌ **A file named by its first transaction alone loses data to a zombie** whose PUT lands after the new owner's commit; with the owner epoch in the name nothing is lost (§6 step 1 amended). Real GCS and S3 not in the table (cloud gates) |
| O3 (2026-12-18) | DuckDB 2.0.1 reads all four encodings (Parquet, JSON lines, CSV, Avro) by name across an added column; Spark 4.3.0 reads Parquet (`mergeSchema`) and JSON lines, ❌ CSV by position (silently wrong), ⚠️ Avro with one file's schema (the new column hidden). ❌ Spark refuses a Parquet file with a `UUID` column, and by default any file with a `time` column. ❌ `time` beyond a day is refused by every reader. ❌ DuckDB's `avro` refuses `local-timestamp-micros`. The clamped `±infinity` dates and timestamps read without an error, as extreme values. M19e's choices: `uuid` in Parquet, long `time`, CSV and Avro across schema changes |

### 11.2 Kafka probes K1–K8, K12, K13 (2026-12-23 to 26, `prototypes/stream-capability/`, M20b, M20e, M20f, M21b)

Measured with `rdkafka` 0.40.0 (librdkafka 2.16.0) on Kafka 4.4.0, Kafka 3.9.2 (KRaft) and Redpanda
v26.3.2, from the probe's own `compose.yaml` (Schema Registry 8.4.1, Debezium Connect 3.8.0.Final).
The three brokers answered the same on every probe except where a row says so. K10 remains
(it needs the clouds).

| Probe | Result |
|---|---|
| K1 (README "K1, K2") | ✅ A transaction commits 5 records and a second aborts 3 on one partition: `read_committed` reads 5, `read_uncommitted` 8, on all three brokers |
| K2 (README "K1, K2") | ✅ A second producer with the same `transactional.id` fences the first: the old one's `commit_transaction` fails with `Fenced` (`RDKafkaErrorCode::Fenced`, `is_fatal()` true, `requires_abort` false), its records are never read; the same codes on 3.9.2 as on 4.4.0. A crashed owner's open transaction is aborted by the next owner's `init_transactions` in about 0.6 s (595 / 589 / 572 ms, with `transaction.timeout.ms=60000`). ⚠️ **A late `send`** after the new owner's init fails in the delivery report with `InvalidProducerEpoch` (a `KafkaError::MessageProduction`), then the commit is `Fenced`: M20c must map `InvalidProducerEpoch` to `Fenced` as well |
| K3 (README "K3, K4, K5") | ✅ One transaction writes 100 records to each of 10 data topics and 1,000 40-byte markers to a compacted topic; a second transaction writes the same keys and aborts. `read_committed` reads 1,000 keys, all with the committed value, and 100 per data topic (`read_uncommitted` 2,000). The marker topic is read back in 232 ms (Kafka 4.4.0), 229 ms (3.9.2), 233 ms (Redpanda), a cold consumer on a local broker |
| K4 timeout (README "K3, K4, K5") | ⚠️ With `transaction.timeout.ms=10000`, a commit 15 s in **succeeded** on Kafka 4.4.0 (3 records read) and was `Fenced` on 3.9.2 and Redpanda; at 30 s all three are `Fenced` (fatal), 0 read. Across three runs 4.4.0 committed twice and was `Fenced` once (only 4.4.0's spread is reported, and the README calls the 15 s result not stable, so it isn't a difference between the brokers): the broker checks for expired transactions on its own interval (10 s by default), so the timeout is not the moment a transaction ends |
| K4 stall (README "K3, K4, K5") | ✅ An open transaction holds back a `read_committed` reader of its partition even for records another producer committed later (0 of 5 records in 5 s), and releases all six within 1 ms of its commit. Redpanda's offsets are not dense (1,3,4,5,6,7: its control batches take offsets) |
| K5 size (README "K3, K4, K5") | ✅ A 2 MiB value is refused in the client at produce (`MessageSizeTooLarge`) while the producer's `message.max.bytes` is the default, and refused at delivery by the broker (`MessageSizeTooLarge`) while the topic's `max.message.bytes` is; delivered only with both raised to 4 MiB. The same on all three brokers |
| K5 compression (README "K3, K4, K5") | ✅ 1,000 Debezium PostgreSQL `c` events as `JsonConverter` writes them with schemas on (3,196 bytes each, 3.2 MB), one committed transaction per codec, log bytes on Kafka 4.4.0: none 3,209,096; zstd 53,374 (1.7%); lz4 157,221 (4.9%); gzip 85,467 (2.7%). 3.9.2 and Redpanda within about 1% of those. The schema repeated in every event is most of the bytes: the ratios are for this payload |
| K6 (README "K6") | ✅ Registry 8.4.1, BACKWARD: a column added as `["null","string"]` with default `null` is compatible, without a default `READER_FIELD_MISSING_DEFAULT_VALUE`; a dropped column is compatible; `long` to `int` and `string` to `int` are `TYPE_MISMATCH`; `int` to `long` is compatible. ✅ `arrow-avro`'s `FingerprintStrategy::Id` rows start `00` and the big-endian id, and the registry's own `kafka-avro-console-consumer` reads all 3 rows (`i64::MAX` exact). Not measured: whether `arrow-avro`'s own schema for a nullable column carries `default: null` (M20d checks) |
| K7 capture (README "K7, the capture") | ✅ Debezium 3.8.0.Final (JSON with schemas, and Confluent's `AvroConverter`) and our own source on the same changes to PostgreSQL 19 and MySQL 9.7 are checked in as golden files (`crates/data-avalanche-codec/tests/golden/debezium/`): 8 events and 3 tombstones on PostgreSQL, 5 and 2 on MySQL. The `debezium` envelope matches every field of them except the divergences in `Type_Mapping.md`'s Hop 3c. An update that changes the key is three Debezium messages (a `d`, its tombstone, a `c`); a default-identity delete's before-image is the key alone, with `NOT NULL` columns at their type's fallback; the unchanged-TOAST placeholder is written in each type's own form |
| K7 consumers (README "K7, the consumers") | ✅ Debezium's JDBC sink (3.8.0.Final) rebuilt each server's `types` table from a topic our envelope wrote, in JSON and in Avro (read through Confluent's `AvroConverter`), with the differences listed in the README (PostgreSQL's infinities land as 0 in JSON; MySQL's negative `time` can't go to PostgreSQL's `time`). **Tombstones** (D-M20b.7): without them all four runs rebuilt; with them PostgreSQL rebuilt in both encodings, and MySQL's two runs failed at about 121 s with `Cannot invoke "org.apache.kafka.connect.data.Struct.schema()" because "data" is null` and created no table. The sink creates a missing table from the first record of the batch it writes, which on MySQL was a tombstone (key 1's last record after the key change). Inferred, not measured: the sink's default deduplicating buffer keeps each key's last record in the order the keys first came |
| K8 (README "K8", M21b, 2026-12-26) | ✅ A consumer assigned by hand reads exactly from stored offsets and resumes past transaction markers; ⚠️ librdkafka refuses `assign` without a `group.id`, so the source names a group it never joins (a commit to it works, for lag tools). With `auto.offset.reset=error` a stored offset below the log's start or past its end is `AutoOffsetReset`, never a jump. ⚠️ **A topic deleted and created again** reads on silently from a stored offset inside the new log; the cluster id doesn't change and topic ids aren't in `rdkafka`'s safe API, so the position keeps each partition's last message timestamp (a fingerprint), which differs after the re-creation on all three brokers. ⚠️ Two default `apache/kafka` deployments report the same cluster id (Redpanda: `redpanda.<uuid>`). Added partitions reach a manually assigned consumer only once assigned (the metadata shows them in about 0.4 s). A `read_committed` client's watermarks end at the last stable offset; the statistics give both ends |
| K12 (README "K12", M20e, 2026-12-24) | ✅ Debezium 3.8.0.Final through Confluent's `ProtobufConverter` 8.4.1 (`optional.for.nullables=true`) on K7's workloads, checked in as golden files (`crates/data-avalanche-codec/tests/golden/debezium-protobuf/`): the `.proto` text the registry keys ids by, the framing (`0x00`, the id, the message index `[0]`), a decimal's `precision` the value's digit count; a null array element fails the converter (the task `FAILED`, `NullPointerException`) |
| K13 (README "K13", M20f, 2026-12-25) | ✅ Debezium 3.8.0.Final with `ExtractNewRecordState` at its defaults, in JSON, Avro and Protobuf, on K12's workloads, checked in as golden files (`crates/data-avalanche-codec/tests/golden/debezium-unwrap/`): the value is the row as a required `<topic>.Value`; a delete is one message, a key change the old key's delete then the new row. ⚠️ **JSON's delete isn't a tombstone**: `JsonConverter` writes the value's schema with a null payload, which compaction keeps; Avro's and Protobuf's are null values. Ours is a tombstone in all three (D-M20f.1) |

The Kafka probe still to run: K10 (cloud).

## 12. Proposed rollout (each release by `doc/v1.0/README.md`, a milestone per PR)

The config stays backward compatible, so these are minor releases:
- **1.3.0, the event path + object store:**
  - **M19a:** the changelog core (`EventBuffer`, `TableChangeLog`, the per-transaction guard, `Sink::append`, capabilities, PK-less tables).
  - **M19b:** Delta changelog mode (proves the path end to end, cheaply).
  - **M19c:** snapshot events in the changelog.
  - **M19d:** `data-avalanche-codec`, the `row` envelope in jsonl, jsona, cbor, avro, parquet and csv.
  - **M19e:** the object-store sink.
- **1.4.0, the Kafka sink** (`doc/v1.4/README.md`; regrouped by Oleksii, 2026-12-23):
  - **M20a:** tables without a primary key in changelog mode (deferred from M19a, Q-M19a-1); every append sink gains them.
  - **M20b:** probes K1–K7 and the research update; the `debezium` envelope with K7's golden tests (moved from 1.3.0's codec milestone, Oleksii, 2026-12-18). K9 ran in 1.3.0.
  - **M20c:** producer, transactions, markers, topics.
  - **M20d:** registry and Avro.
  - **M20e:** Protobuf (split off by D-M20d.1).
  - **M20f:** mirror upsert topics.
  - **M20g:** compose, E2E, docs and image; the console's text per sink (DA-API-24).
- **1.5.0, the Kafka source** (`doc/v1.5/README.md`):
  - **M21a:** `SourceCapabilities` refactor.
  - **M21b:** consumer, offsets, positions.
  - **M21c:** Debezium / row decode, registry.
  - **M21d:** E2E Debezium → Delta (as built: Debezium JSON, Avro and Protobuf into a Delta mirror, an
    upsert topic of our own sink into the object store, the registry stopped and started, a denied
    group; the hold rule for DA-SRC-44; a writer's conversion plan built once; the docs site's Kafka
    source page; DA-SRC-45 recorded).
  - **M21e:** the console's sink and source facts (DA-API-25; added by Oleksii, 2026-12-25): each sink's config and live status beside the source's, the Kafka source's partitions and lag.
  - **M21f:** the user-facing documentation audited and fixed for correctness, completeness and coverage (DA-OPS-16; added by Oleksii, 2026-12-25).
- **Iceberg:** changelog mode can follow M19b, once a catalog milestone is planned and the arrow lines match (§8.1); mirror when the crate can delete.
- **Later (separate research each):** PG/MySQL target sink, ClickHouse, SQL Server source, MongoDB source, fan-out.

## 13. Decisions (Oleksii, 2026-12-13)

| ID | Question | Decision |
|---|---|---|
| Q-SS-1 | Append sinks: exactly-once (per-transaction guard + atomic marker) as the default, at-least-once as an opt-out? | **Yes.** Still a spec principle change in Data-Flow Phase 4, applied by a spec patch when planned |
| Q-SS-2 | Kafka client: `rdkafka` (C, mature, transactions) vs a pure-Rust client | **rdkafka**, behind a feature; revisit pure Rust yearly |
| Q-SS-3 | Debezium level: shaped vs consumer-compatible (golden tests vs real Debezium) | **Consumer-compatible** for PG and MySQL, JSON and Avro |
| Q-SS-4 | Object sink: plain prefix (brief orphan visibility) vs per-table manifest | **Plain prefix**; ACID users → Delta or Iceberg changelog |
| Q-SS-5 | Parquet (and jsona) as Kafka message encodings | **Parquet refused on Kafka**; jsonl/jsona batch messages as an opt-in |
| Q-SS-6 | Fan-out (one source → many sinks) | **Deferred**; Kafka in the middle covers it |
| Q-SS-7 | Kafka source: what a snapshot means | **Re-read every message the topics still hold, from the beginning**, and transfer it all to the sink (§7.1) |
| Q-SS-8 | Release grouping in §12 | **As proposed** |
| Q-SS-9 | Sink type name for files | **`object_store`** |
| Q-SS-10 | "jsonb" = CBOR, MessagePack or both | **CBOR**; MsgPack later if asked |
| Q-SS-11 | Kafka 3.9: KRaft only, or ZooKeeper mode too (§5.1) | **KRaft only**; ZooKeeper documented as "should work, untested" |

## 14. Pitfalls register (the cross-cutting ones, beside K-P, O-P, KS-P)

- **X-P1 Memory under changelog.** Events aren't collapsed, so a hot key updated 10,000 times is 10,000 rows. The byte trigger must count them, and large-transaction splitting matters more.
- **X-P2 Slow event sinks.** Lag and PG WAL retention grow with a slow sink, as today (max_wal_lag alarms apply).
- **X-P3 Halts in a shared Kafka transaction.** One table's halt mid-transaction aborts the others. Encode every table first, then produce: halts happen before the transaction.
- **X-P4 Arrow major pinning.** `arrow-avro` and `parquet` must match the workspace's arrow 59 (the deltalake line). The Arrow-version rule in Multi_Sink §6.6 applies.
- **X-P5 Two TLS stacks.** OpenSSL from librdkafka beside rustls means `cargo audit` advisories for OpenSSL, and a FIPS question.
- **X-P6 Secrets.** SASL passwords and registry keys follow the credentials rules (never logged; the config mask covers new keys).
- **X-P7 Test cost.** Each sink × source × encoding multiplies E2E. Test the codec with unit and golden tests; run E2E only on representative combinations.
- **X-P8 Time semantics.** `_ts` (commit time) vs Debezium `ts_ms` (processing time) vs Kafka record timestamp (CreateTime). Set the record timestamp to the commit time and document it.
- **X-P9 Ordering promises.** Per key only (Kafka), per table per flush (files). There's no global order across tables unless one transaction per flush (Kafka). The docs must say exactly what holds.

---

## 15. External references (2026-12-13)

- rdkafka 0.39 and its transactional producer: <https://docs.rs/crate/rdkafka/latest>
- rskafka, a minimal pure-Rust client: <https://docs.rs/crate/rskafka/latest/features>
- arrow-avro, with Confluent and Apicurio framing in the writer: <https://arrow.apache.org/rust/arrow_avro/writer/index.html>,
  <https://arrow.apache.org/blog/2025/10/23/introducing-arrow-avro/>
- apache-avro 0.21: <https://docs.rs/crate/apache-avro/latest/source/README.md>
- schema-registry-client (Avro, Protobuf and JSON Schema serdes): <https://lib.rs/crates/schema-registry-client>
- KIP-939, 2PC participation: <https://cwiki.apache.org/confluence/spaces/KAFKA/pages/255071659/KIP-939+Support+Participation+in+2PC>
- The Debezium event envelope and the `ExtractNewRecordState` flattening: <https://docs.confluent.io/cloud/current/connectors/transforms/extractnewrecordstate.html>,
  Flink's Debezium format: <https://nightlies.apache.org/flink/flink-docs-master/docs/connectors/table/formats/debezium/>
- KIP-890, transactions server-side defense: <https://cwiki.apache.org/confluence/display/KAFKA/KIP-890:+Transactions+Server-Side+Defense>;
  its epoch bump, fixed in 4.0.0: <https://issues.apache.org/jira/browse/KAFKA-14562>; the 4.4 transaction protocol:
  <https://kafka.apache.org/44/operations/transaction-protocol/>
- KAFKA-18957, transactions stuck in `PrepareCommit` on 3.9 KRaft: <https://www.mail-archive.com/dev@kafka.apache.org/msg148194.html>
- iceberg-rust releases: <https://iceberg.apache.org/blog/category/release/>; iceberg-go 0.6's row-level mutation API:
  <https://iceberg.apache.org/blog/apache-iceberg-go-0.6.0-release/>
- Debezium's type handling modes (`decimal.handling.mode`, `time.precision.mode`, the
  unavailable-value placeholder): <https://docs.confluent.io/platform/current/connect/debezium-connect-mysql/mysql_source_connector_config.html>

## 16. Gaps opened (tracker §86.1)

| ID | Gap | Here |
|---|---|---|
| DA-SINK-15 | The buffer collapses changes on arrival, so no event (changelog) sink can get every change or its before-image | §3 |
| DA-SINK-16 | Append sinks aren't idempotent under replay: a per-transaction guard and an atomic data + marker commit (a spec principle) | §3.2 |
| DA-SINK-17 | Kafka sink: transactions, the fence, the marker topic, the consumers' isolation level, size limits | §5 |
| DA-SINK-18 | Object-store sink: the commit protocol, and orphan files visible before the marker | §6 |
| DA-SINK-19 | Serialization: Debezium compatibility and the Hop 3c type mapping | §4 |
| DA-SRC-42 | Kafka source: a source without keyset snapshots, row fetches or a catalog (`SourceCapabilities`) | §7 |
| DA-SRC-43 | Kafka source: the offsets position dialect, and `_seq` across partitions | §7 |
| DA-DEP-7 | librdkafka: a C build in the image and CI, and a second TLS stack | §1, §10 |
| DA-CFG-11 | Config shape: sinks without a bucket (state must be explicit), and a source without `host`/`port`/`db` | §2, §10 |
