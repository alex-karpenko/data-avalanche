---
updated: 2026-12-23
domain: Sink
tags: [v1.4, implementation-plan, m20b, kafka, debezium, probes, codec, avro, schema-registry]
resolves: [DA-SINK-17, DA-SINK-19]
---

# M20b — The Kafka Probes and the Debezium Envelope — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** measure what 1.4.0's Kafka sink (M20c–M20e) rests on, as probes K1–K7 (research §11),
and give `data-avalanche-codec` the `debezium` envelope. The envelope is consumer-compatible with
real Debezium 3.x for PostgreSQL and MySQL, in JSON and Avro (Q-SS-3), and is pinned by golden
tests captured from real Debezium. DA-SINK-17 advances (the probes); DA-SINK-19 closes (the
envelope).

**Architecture:**
- **The probes** live in `prototypes/stream-capability/`, behind features that are off by default,
  as K9, K11 and O1–O3 do. They are evidence, not product code. A new compose file there runs:
  - Kafka 4.4.0 and Kafka 3.9.2 (KRaft, one node each);
  - Redpanda v26.3.2;
  - Confluent Schema Registry 8.4.1;
  - Debezium Connect 3.8.0.Final, with Confluent's Avro converter 8.4.1 fetched at start.

  Connect reaches test-infra's PostgreSQL 19 and MySQL 9.7 through `host.docker.internal`. The
  probes use `rdkafka` 0.40 with librdkafka built statically (`cmake-build`). The workspace gains no
  Kafka dependency in M20b: M20c brings `rdkafka` in (DA-DEP-7).
- **The envelope** is a codec module, `debezium.rs`. It turns a `TableChangeLog` into one Kafka
  message per event, the key and the value, in Debezium's shape. JSON is written as Kafka Connect's
  `JsonConverter` writes it, with or without the `schema` part. Avro uses Debezium's record names,
  with Confluent framing for schema ids that the caller supplies (the registry client is M20d's).
  Nothing in the pipeline calls it yet: M20c's sink does.
- **The golden tests are the envelope's spec.** Probe K7 runs real Debezium and our own source on
  the same changes to fixture tables of every type, on both servers. It checks in:
  - Debezium's messages, in JSON and Avro;
  - our change log for the same changes, as an Arrow IPC file.

  The codec's hermetic golden tests then encode our log and compare it with Debezium's messages,
  field by field. A short normalization list covers the fields that can't be equal: processing
  times, versions, and the source facts the log doesn't carry (Q-M20b-1). K7 also feeds our
  encoded topic to Debezium's JDBC sink and checks that it rebuilds the source table.

**Tech Stack:** Rust 1.100.1; `data-avalanche-codec` (arrow 59, `arrow-avro` 59, `arrow-ipc` 59 as
a dev-dependency, `serde_json`, `base64`). Probes: `rdkafka` 0.40.0, `tokio`, `reqwest` (the Connect
and registry REST APIs), the workspace's `data-avalanche-source-pg`, `-source-mysql` and `-pipeline`.
Docker: `apache/kafka:4.4.0`, `apache/kafka:3.9.2`, `redpandadata/redpanda:v26.3.2`,
`confluentinc/cp-schema-registry:8.4.1`, `quay.io/debezium/connect:3.8.0.Final`.

**Spec:**
- `doc/research/Sources_and_Sinks_Expansion.md`: §4 (envelopes, Hop 3c, Debezium compatibility),
  §5 and §5.1 (the Kafka sink, its pitfalls K-P1–K-P12, 3.x vs 4.x), §11 (the probes), §13 (Q-SS-2,
  Q-SS-3, Q-SS-5, Q-SS-11).
- `doc/research/Type_Mapping.md` Hop 3c (the row envelope's table; the Debezium column is new).
- `doc/v1.4/README.md`, M20b.
- No spec patch is needed: the envelope isn't selectable until M20c, which carries the Data-Flow
  Phase 4 Kafka realization and the Configuration keys.

## Global Constraints

- **Probe versions** (latest stable on 2026-12-23, measured):
  - Kafka 4.4.0 and 3.9.2. 3.9.3 is still a release candidate, so it isn't used.
  - Redpanda v26.3.2.
  - Confluent Schema Registry 8.4.1.
  - Debezium Connect 3.8.0.Final; the 3.9 tag isn't Final.
  - Confluent `kafka-connect-avro-converter` 8.4.1.
  - `rdkafka` 0.40.0.
- **Compose ports:**
  - `kafka-44` 59244;
  - `kafka-39` 59239;
  - `redpanda` 59226;
  - `schema-registry` 58081;
  - `connect` 58083.

  The compose project is `stream-capability`. Test-infra's PostgreSQL 19 is on 55419 and MySQL 9.7
  on 53397, with the user `avalanche` and the password `avalanche` (root on MySQL), as
  `test-infra/compose.yaml` has them.
- **Probe scratch objects:**
  - Probe names start with `k<n>_`.
  - Every probe drops its replication slots, publications, schemas and databases, and deletes its
    connectors and topics, on success and on failure (a guard's `Drop`, or a cleanup step that
    always runs). A slot left behind holds WAL on the shared test server.
- **`rdkafka` producer settings** in every probe:
  - `enable.idempotence=true`;
  - `acks=all`;
  - `partitioner=murmur2_random`, the Java client's default (research §5);
  - a `transactional.id` named `k<n>-<run id>`.

  Consumers set `isolation.level=read_committed`, unless a probe measures the other level.
- **The envelope's names** (`crates/data-avalanche-codec`, re-exported at the crate root):
  - `DebeziumSource { connector: Connector, name: String, version: String, server_id: Option<u64>,
    binlog_base: Option<String> }`;
  - `Connector::{Postgresql, Mysql, Mariadb}`, written `postgresql`, `mysql` or `mariadb`;
  - `DebeziumJson { schemas: bool, tombstones: bool, now_micros: i64 }`;
  - `DebeziumAvro { tombstones: bool, now_micros: i64, key_schema_id: u32, value_schema_id: u32 }`;
  - `KafkaMessage { key: Option<Vec<u8>>, value: Option<Vec<u8>> }`, where `value: None` is a
    tombstone;
  - `fn debezium_json(log: &TableChangeLog, source: &DebeziumSource, opts: &DebeziumJson) ->
    Result<Vec<KafkaMessage>, CodecError>`;
  - `fn debezium_avro_schemas(log: &TableChangeLog, source: &DebeziumSource) -> Result<AvroSchemas,
    CodecError>`, with `AvroSchemas { key: Option<String>, value: String }` holding the schemas'
    JSON text (`key: None` for a keyless table);
  - `fn debezium_avro(log: &TableChangeLog, source: &DebeziumSource, opts: &DebeziumAvro) ->
    Result<Vec<KafkaMessage>, CodecError>`.
- **Debezium's names:**
  - the topic is `<name>.<schema>.<table>` (MySQL: `<name>.<database>.<table>`);
  - the Connect schemas are `<topic>.Key`, `<topic>.Value` and `<topic>.Envelope`;
  - the source schemas are `io.debezium.connector.postgresql.Source` and
    `io.debezium.connector.mysql.Source` (MariaDB: `io.debezium.connector.mariadb.Source`);
  - `op` is `c`, `u`, `d`, `r` or `t`, from our `I`, `U`, `D`, `r` and `T`.
- **Unchanged TOAST** is written as the placeholder `__debezium_unavailable_value`, Debezium's
  default. A string or `json` column gets it as text and a binary column as its UTF-8 bytes. Any
  other type is null (D-M20b.4).
- **Probes run against shared servers:** never two at once, and never beside an E2E run.

## Review Focus

1. **A probe that leaves a replication slot behind** fills test-infra's PostgreSQL with WAL. Every
   probe cleans up on failure too. K7's test asserts after its run that no slot or publication
   named `k7_%` is left (Task 4).
2. **Edge values in the envelope.** The JSON must match Kafka Connect's `JsonConverter` exactly for:
   - NaN and the infinities (the strings `"NaN"`, `"Infinity"`, `"-Infinity"`);
   - a negative decimal (two's complement bytes);
   - `u64::MAX` (`decimal(20,0)`);
   - a MySQL `time` below zero or past a day;
   - a NULL array element.

   The fixture tables carry each of these, so the golden test pins them (Tasks 4 and 5).
3. **A delete's before-image and key** on a table whose identity isn't FULL. PostgreSQL then sends
   only the key in the before-image: the envelope must write a `before` with the other columns
   null, as Debezium does. K7's PostgreSQL fixture has a second table, `k7_pg.keyed`, with the
   default identity (Task 4).
4. **A keyless table** (M20a): no key (`key: None`) and no key schema. A unit test in Task 5.
5. **A truncate and a snapshot row.** A `T` gives op `t`, with null `before` and `after` and a null
   key. An `r` gives op `r` with `source.snapshot` `"incremental"`. Unit tests in Task 5; K7 doesn't
   cover them, since Debezium's default skips truncates.

## Decisions and rulings

- **D-M20b.1: the probes' services are on their own compose**, in
  `prototypes/stream-capability/compose.yaml`. Test-infra's compose gains Kafka in M20f, with the
  E2E. The probes reach test-infra's servers through `host.docker.internal`, with
  `extra_hosts: ["host.docker.internal:host-gateway"]` for Linux.
- **D-M20b.2: Avro on Connect needs Confluent's converter.** The Debezium image ships Apicurio's
  converter, not Confluent's. Flink's `debezium-avro-confluent` and the JDBC sink with
  `AvroConverter` expect the Confluent wire format (Q-SS-3). So the Connect service downloads
  `kafka-connect-avro-converter` 8.4.1 from Confluent Hub at its first start into its plugin path,
  as probe O3 downloads `spark-avro`. That's a container fetching its own plugin; nothing is
  installed on the host.
- **D-M20b.3: the envelope emulates Debezium 3.8's defaults where our types allow:**
  - `decimal.handling.mode=precise`: `org.apache.kafka.connect.data.Decimal`, base64 two's
    complement in JSON, with the `scale` and `connect.decimal.precision` parameters;
  - `binary.handling.mode=bytes`: base64 in JSON;
  - the semantic types `io.debezium.time.Date` (days), `MicroTime` (µs), `MicroTimestamp` (µs, no
    zone), `ZonedTimestamp` (ISO text, `Z`), `io.debezium.data.Uuid` and `io.debezium.data.Json`
    (text).

  Six divergences, each recorded in Type_Mapping's Debezium column (`jsonb`, the two `tinyint`s and
  the `numeric` one's type measured by K7; amended and approved 2026-12-23):
  - **`decimal(20,0)` for `BIGINT UNSIGNED`.** Debezium's default writes `long`, so `u64::MAX`
    becomes `-1` (measured 2026-12-23). We keep the exact value, as Debezium's
    `bigint.unsigned.handling.mode=precise` would.
  - **Microsecond time types at every precision.** Debezium's `adaptive` mode writes
    `io.debezium.time.Time` and `Timestamp` (milliseconds) for a column of precision 0–3. Our log
    doesn't carry the precision.
  - **An unconstrained PostgreSQL `numeric`** is written as our log's type gives it, not as
    `VariableScaleDecimal`. K7 measured that type: `Utf8` (`numeric_overflow_action: string`), so
    the envelope writes the decimal's text, as Debezium's `decimal.handling.mode=string` would.
  - **PostgreSQL `jsonb`** is our log's compact text; Debezium writes PostgreSQL's spaced text. The
    same JSON: the golden test compares it parsed, not as text.
  - **MySQL `tinyint(1)`** is a `boolean` (our source's boolean detection), and **MySQL
    `tinyint`** an `int16` (our log's `Int16`, a lossless widening); Debezium writes `int8` for both.
  - **MySQL `set`** isn't a divergence when our log marks the column as a set: the envelope joins
    the list into Debezium's comma-separated `io.debezium.data.EnumSet` text. If the log doesn't
    mark it, the envelope writes the list, and that is a seventh divergence.
    **Taken:** our log doesn't mark a `set`, so the envelope writes the list (see Deviations,
    Task 5).

  The golden tests assert each divergence; none is normalized away.
- **D-M20b.4: unchanged TOAST** is Debezium's default placeholder, as text or bytes. Other types
  are null: Debezium needs `REPLICA IDENTITY FULL` to avoid the placeholder for them as well.
- **D-M20b.5: a snapshot row's `source.snapshot` is `"incremental"`.** Our snapshot reads chunks
  beside the stream, as Debezium's incremental snapshots do. Stream events are `"false"`.
- **D-M20b.6: a truncate is a message**, op `t`, with a null key and null `before` and `after`.
  Debezium skips truncates by default (`skipped.operations=t`). Ours are kept: the changelog keeps
  every change.
- **D-M20b.7: tombstones are optional** (`tombstones`), one after each delete, with the key and a
  null value. Measured 2026-12-23: Debezium 3.8's JDBC sink fails on Debezium's own tombstones
  ("Cannot invoke Struct.schema() because data is null"), and rebuilds the table once they are
  off. K7 records both runs. The Kafka sink's default is M20c's call.
  **Refined by K7:** with our tombstones the sink rebuilt PostgreSQL's table in both encodings
  and failed only on MySQL's (it creates a missing table from its batch's first record, a
  tombstone there); without them all four runs rebuilt. See Deviations, Task 6, tombstones.
- **D-M20b.8: the envelope's `ts_ms`, `ts_us` and `ts_ns` are the encode time** (`now_micros`), as
  Debezium's are processing times. `source.ts_ms` and `ts_us` are the commit time (`_ts`), and
  `source.ts_ns` is `_ts` × 1000.
- **D-M20b.9: the golden comparison normalizes these fields only:**
  - the envelope's `ts_ms`, `ts_us` and `ts_ns`;
  - `source.version`;
  - `source.sequence`;
  - `source.txId` and `source.xmin` (PostgreSQL);
  - `source.thread`, `source.query` and `source.pos` (MySQL: our `end_log_pos` isn't Debezium's
    `pos`, measured in K7);
  - `source.gtid` when Q-M20b-1 leaves it out.

  Every other field must be equal.
- **Q-M20b-1: the `source` block's facts the log doesn't carry.** **Decided (B)** (Oleksii, 2026-12-23, with the plan's approval).

  The required fields Debezium declares:
  - PostgreSQL: `version`, `connector`, `name`, `ts_ms`, `db`, `schema`, `table`;
  - MySQL: those, minus `schema`, plus `server_id`, `file`, `pos`, `row`.

  The log has the commit time (`_ts`), the change's LSN (PostgreSQL `_seq`), and the binlog file
  index, offset and row index (MySQL `_seq`). It lacks:
  - PostgreSQL's transaction id;
  - MySQL's server id, the binlog file's base name, and the transaction's GTID text in file/position
    mode.

  The options:
  - **(A) Carry them in the log:** `LogTxn` gains the transaction id, and the source's server id
    and binlog base name.
    - A core and source change, and a Data-Flow Phase 3 spec patch.
    - Every optional field filled, as Debezium fills them.
  - **(B) Per-source constants, decided:** `DebeziumSource` carries `server_id` and
    `binlog_base`. M20c's sink gets them from the source's start, which already reads
    `@@server_id` and the binlog name.
    - The GTID comes from `LogTxn::txn` in GTID mode.
    - PostgreSQL's `txId` and `xmin` stay null: Debezium declares them optional.
    - No core change and no spec patch. (A) stays possible later, if a consumer needs `txId`.

## File map

| File | Task | Change |
|---|---|---|
| `prototypes/stream-capability/compose.yaml` | 1 | new: the services above |
| `prototypes/stream-capability/Cargo.toml`, `Cargo.lock` | 1, 3, 4, 6 | features `kafka`, `k6` and `k7` and their optional dependencies |
| `prototypes/stream-capability/src/lib.rs` | 1, 4 | `kafka` helpers (clients, topics, a cleanup guard); the `k7` capture helpers |
| `prototypes/stream-capability/tests/probe_k1_k2.rs` | 1 | K1, K2 |
| `prototypes/stream-capability/tests/probe_k3_k5.rs` | 2 | K3, K4, K5 |
| `prototypes/stream-capability/tests/probe_k6.rs` | 3 | K6 |
| `prototypes/stream-capability/tests/probe_k7.rs` | 4, 6 | K7: the capture, the consumers |
| `prototypes/stream-capability/README.md` | 1–4, 6 | each probe's command and results table |
| `crates/data-avalanche-codec/src/debezium.rs`, `debezium_json.rs`, `debezium_avro.rs`, `src/lib.rs`, `Cargo.toml` | 5, 6 | the envelope; `arrow-ipc` as a dev-dependency |
| `crates/data-avalanche-codec/tests/golden/debezium/{pg,mysql}/…` | 4 | K7's checked-in captures |
| `crates/data-avalanche-codec/tests/debezium_golden.rs` | 4, 5, 6 | the golden tests |
| `doc/research/Type_Mapping.md` | 7 | Hop 3c's Debezium column |
| `doc/research/Sources_and_Sinks_Expansion.md` | 7 | §11.1 results; §4 and §5 corrected by what K1–K7 measured |
| `doc/v1.4/M20b-kafka-probes.md`, `doc/v1.4/README.md` | plan, 7 | this plan; the index row |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | merge | DA-SINK-19 ✅, DA-SINK-17 advanced (its own gap PR) |

No page of the docs site changes. Nothing an operator can set or see changes in M20b.

## Verification (where the plan's facts came from)

A scratch spike, 2026-12-23, on macOS x86_64 with Docker 29.10.1, against test-infra's PostgreSQL 19
and MySQL 9.7. Nothing was committed, and the spike's slots, publications, schemas and containers
were removed afterwards.
- **`rdkafka` 0.40.0** with `cmake-build`, `tokio`, `zstd` and `libz-static` builds in 66 s
  (release), using the host's `cmake`. A throwaway program on Kafka 4.4.0, Kafka 3.9.2 and Redpanda
  v26.3.2:
  - `init_transactions`, 5 records committed, 3 sent and aborted;
  - a `read_committed` consumer read exactly the 5 committed records, and nothing after.
- **Debezium 3.8.0.Final**, PostgreSQL connector (pgoutput) on PostgreSQL 19, and MySQL connector on
  MySQL 9.7, with `JsonConverter` and schemas on. An insert, an update and a delete gave `c`, `u`,
  `d` and a tombstone. The output's shape is recorded in D-M20b.3 and Q-M20b-1:
  - the semantic types;
  - NaN and `-Infinity` as strings;
  - `BIGINT UNSIGNED` `u64::MAX` written `-1`;
  - MySQL `time` `-838:59:59` as `MicroTime` `-3020399000000`;
  - the `source` fields and which are required.
- **Avro:** Confluent's converter 8.4.1, copied into the Connect container, registered
  `<topic>-key` and `<topic>-value`. Messages begin `00 00 00 00 02`: the magic byte and schema
  id 2. The value schema is `<topic>.Envelope`, with `Value` records and
  `io.debezium.connector.postgresql.Source`.
  - A Connect service whose start command downloads and unpacks the converter (D-M20b.2) installed
    its 38 jars, and Connect logged `AvroConverter`.
- **Debezium's JDBC sink** (included in the image) into a PostgreSQL target:
  - with Debezium's tombstones, the task fails at its flush with "Cannot invoke Struct.schema()
    because data is null", and no table is created;
  - with `tombstones.on.delete=false`, it rebuilds the table: the deleted row is gone, the updated
    one has its new value.
- **Not replayed:**
  - the probes' assertions: they are measurements, and each probe's README table records them;
  - the envelope's code;
  - decoding Debezium's Avro with `arrow-avro` (Task 4 checks it first; its fallback is in that
    task).

## Tasks

### Task 1: The probes' compose; K1 and K2 (transactions, `read_committed`, fencing)

**Files:**
- Create: `prototypes/stream-capability/compose.yaml`, `tests/probe_k1_k2.rs`
- Modify: `prototypes/stream-capability/Cargo.toml` (feature `kafka = ["dep:rdkafka", "dep:tokio",
  "dep:anyhow"]`; `rdkafka = { version = "0.40", default-features = false, features =
  ["cmake-build", "tokio", "zstd", "libz-static"], optional = true }`), `src/lib.rs` (a `kafka`
  module: `BROKERS: [(&str, &str); 3]`, naming `kafka-44`, `kafka-39` and `redpanda` with their
  bootstrap addresses; `producer(brokers, txn_id) -> FutureProducer`, `consumer(brokers, isolation)
  -> BaseConsumer`, `Topics` (a guard that creates topics through `AdminClient` and deletes them on
  `Drop`)), `README.md`

**Interfaces:**
- Produces: the compose services and the `kafka` helpers, which Tasks 2–4 and 6 use.

- [ ] **Step 1: The compose.** The services and ports in Global Constraints. `kafka-44` and
  `kafka-39` run KRaft with one node, broker and controller together. Each has two listeners:
  internal, `PLAINTEXT://<service>:19092`, for Connect and the registry; external,
  `EXTERNAL://localhost:<port>`. Each sets `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR`,
  `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` and `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` to 1.

  `redpanda` runs `--mode dev-container --smp 1`. `schema-registry` uses `kafka-44` as its store.

  `connect`:
  - `BOOTSTRAP_SERVERS: kafka-44:19092`, the group `stream-capability-connect`, and storage topics
    `sc_configs`, `sc_offsets` and `sc_status`;
  - `extra_hosts` as D-M20b.2;
  - this start command, as verified:

  ```yaml
    connect:
      image: quay.io/debezium/connect:3.8.0.Final
      depends_on: [kafka-44, schema-registry]
      ports: ["58083:8083"]
      extra_hosts: ["host.docker.internal:host-gateway"]
      environment:
        BOOTSTRAP_SERVERS: kafka-44:19092
        GROUP_ID: stream-capability-connect
        CONFIG_STORAGE_TOPIC: sc_configs
        OFFSET_STORAGE_TOPIC: sc_offsets
        STATUS_STORAGE_TOPIC: sc_status
        AVRO_CONVERTER: "8.4.1"
      entrypoint: ["sh", "-c"]
      command:
        - |
          d=/kafka/connect/confluent-avro-converter
          if [ ! -d "$$d" ]; then
            curl -fsSL -o /tmp/avro.zip "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/$${AVRO_CONVERTER}/confluentinc-kafka-connect-avro-converter-$${AVRO_CONVERTER}.zip" &&
            unzip -q /tmp/avro.zip -d /tmp && mkdir -p "$$d" && cp /tmp/confluentinc-kafka-connect-avro-converter-*/lib/*.jar "$$d"/
          fi
          exec /docker-entrypoint.sh start
  ```

  Check: `docker compose -f prototypes/stream-capability/compose.yaml up -d --wait`. Then
  `curl -s localhost:58083/connector-plugins` lists `io.debezium.connector.jdbc.JdbcSinkConnector`,
  and `curl -s localhost:58081/subjects` answers `[]`.
- [ ] **Step 2: Write the probes.** Each runs once per broker in `BROKERS`. Each prints a result
  line that the README table copies.
  - `k1_read_committed_sees_only_committed_records`:
    - a transaction commits 5 records and a second aborts 3, both to one new partition;
    - a `read_committed` consumer reads exactly the 5;
    - a `read_uncommitted` consumer reads 8;
    - print both counts.
  - `k2_a_new_producer_fences_the_old`:
    - producer A (`transactional.id` X) begins and sends 2 records;
    - producer B (X) runs `init_transactions`;
    - A's `commit_transaction` fails: print the error's `RDKafkaErrorCode`, and whether
      `is_fatal()`;
    - a `read_committed` consumer sees none of A's records;
    - B commits 1, which is read.
  - `k2_a_crash_mid_transaction_is_aborted_by_the_next_owner`:
    - A begins, sends 2 records and is leaked (`std::mem::forget`, as a crashed process);
    - B (the same id) runs `init_transactions` and commits 1;
    - `read_committed` reads only B's record;
    - print how long B's `init_transactions` took.
  - `k2_a_fenced_producers_late_send_lands_nowhere`: after B's `init_transactions`, A's next
    `send` and `commit_transaction` both fail, and `read_committed` reads none of A's records.
    Print the error codes per broker. KIP-890 is 4.x only, so 3.9's codes may differ (research
    §5.1).
- [ ] **Step 3: Run them.** `cargo test --features kafka --test probe_k1_k2 -- --nocapture
  --test-threads=1`, with the compose up. Expected: each assertion above holds on all three
  brokers. Where a broker differs, record the difference (an expected-failure note) rather than
  weaken the assertion.
- [ ] **Step 4: The README.** Add a "K1, K2" section: the commands, a table with a row per probe
  and a column per broker, and "what it means for M20c" (how the sink maps fencing errors to
  `CommitOutcome::Fenced`).
- [ ] **Step 5: Commit.** `research: probes K1, K2 — Kafka transactions and fencing on 4.4, 3.9
  and Redpanda (DA-SINK-17) [skip ci]`.

### Task 2: K3, K4 and K5 (markers, the transaction timeout, message size)

**Files:**
- Create: `prototypes/stream-capability/tests/probe_k3_k5.rs`
- Modify: `README.md`

**Interfaces:**
- Consumes: Task 1's `kafka` helpers.

- [ ] **Step 1: Write the probes**, on each broker in `BROKERS`:
  - `k3_markers_commit_with_the_data`. Topics: a compacted marker topic, `k3_markers`
    (`cleanup.policy=compact`), and 10 data topics.
    - Transaction 1: 100 records to each data topic, plus 1,000 marker records (keys `p/t0000` …
      `p/t0999`, values a 40-byte JSON marker), then commit.
    - Transaction 2: the same keys with new values, then abort.
    - Reading the marker topic to its end (`read_committed`, keep the last value per key) gives
      1,000 keys, all with transaction 1's values.
    - Print the read-back time, from the consumer's assign to the end offset.
  - `k4_a_transaction_past_its_timeout_is_aborted`:
    - a producer with `transaction.timeout.ms=10000` begins, sends, and waits 15 s;
    - its `commit_transaction` fails (print the code);
    - `read_committed` reads none of its records.
  - `k4_an_open_transaction_stalls_read_committed`:
    - producer A begins and sends 1 record to partition 0, and stays open;
    - producer B commits 5 records to the same partition;
    - a `read_committed` consumer reads 0 records for 5 s;
    - A commits, and the consumer then reads all 6 records, in A's-first offset order;
    - print the stall time.
  - `k5_an_oversized_message_is_refused`:
    - topics at the broker default `max.message.bytes`;
    - a 2 MiB value fails at produce or delivery (print where it fails, and the code: expected
      `MsgSizeTooLarge`);
    - with the topic's `max.message.bytes=4194304` and the producer's `message.max.bytes=4194304`,
      it is delivered.
  - `k5_compression_shrinks_debezium_json`: 1,000 Debezium-JSON-shaped values, from the spike's
    PostgreSQL row with the schema part included. Print the batch's bytes on the wire for `none`,
    `zstd`, `lz4` and `gzip`, from the broker's log size (`AdminClient::describe_log_dirs`, or the
    topic's end offset and `kafka-log-dirs`).
- [ ] **Step 2: Run them.** `cargo test --features kafka --test probe_k3_k5 -- --nocapture
  --test-threads=1`. Expected: each assertion holds. Timings and codes are recorded, not asserted.
- [ ] **Step 3: The README.** Add a "K3, K4, K5" section, as Task 1's.
- [ ] **Step 4: Commit.** `research: probes K3–K5 — markers, the transaction timeout, message
  size (DA-SINK-17) [skip ci]`.

### Task 3: K6 (the schema registry, compatibility, Confluent framing)

**Files:**
- Create: `prototypes/stream-capability/tests/probe_k6.rs`
- Modify: `Cargo.toml` (feature `k6 = ["kafka", "dep:reqwest", "dep:serde_json", "dep:arrow-avro",
  "dep:arrow-array", "dep:arrow-schema"]`), `README.md`

- [ ] **Step 1: Write the probes**, against the registry at `localhost:58081` (REST, `reqwest`):
  - `k6_backward_compatibility`. Register v1, an Avro record `id: long, name: ["null","string"]`,
    under `k6-<run>-value`, with `BACKWARD` compatibility. Then check each change through
    `POST /compatibility/subjects/<s>/versions/latest`. Expected:
    - a nullable field with default `null`: compatible;
    - a field without a default: incompatible;
    - dropping `name`: compatible;
    - widening `int` to `long`: compatible (from a v1 with an `int`);
    - narrowing `long` to `int`: incompatible;
    - `string` to `int`: incompatible.

    Print the registry's answer for each.
  - `k6_arrow_avro_writes_confluent_framing_the_registry_reads`:
    - register the Avro schema `arrow-avro` writes for a 3-column batch;
    - encode the batch's rows with `arrow-avro`'s `Encoder` and `FingerprintStrategy::Id(<the
      registered id>)`, and produce them;
    - decode them with the registry's own tool: `docker exec <schema-registry>
      kafka-avro-console-consumer --bootstrap-server kafka-44:19092 --topic … --from-beginning
      --max-messages 3 --property schema.registry.url=http://localhost:8081`. It prints the 3 rows'
      JSON, which equals the batch's values.
- [ ] **Step 2: Run them.** `cargo test --features k6 --test probe_k6 -- --nocapture
  --test-threads=1`.
- [ ] **Step 3: The README** "K6" section.
- [ ] **Step 4: Commit.** `research: probe K6 — the schema registry and Confluent framing
  (DA-SINK-17) [skip ci]`.

### Task 4: K7, the capture: Debezium and our source on the same changes

**Files:**
- Create: `prototypes/stream-capability/tests/probe_k7.rs` (the capture half),
  `crates/data-avalanche-codec/tests/golden/debezium/{pg,mysql}/` (`log.arrow`, `log.json`,
  `json.jsonl`, `avro-schemas.json`, `avro.jsonl`, `README.md`),
  `crates/data-avalanche-codec/tests/debezium_golden.rs` (the loader and the golden tests, marked
  `#[ignore]` until Tasks 5 and 6 build the envelope)
- Modify: `Cargo.toml` (feature `k7 = ["k6", "dep:data-avalanche-core", "dep:data-avalanche-config",
  "dep:data-avalanche-source-pg", "dep:data-avalanche-source-mysql", "dep:data-avalanche-pipeline",
  "dep:arrow-ipc"]`), `src/lib.rs` (`k7` module), `README.md`;
  `crates/data-avalanche-codec/Cargo.toml` (`arrow-ipc` as a dev-dependency)

**Interfaces:**
- Produces, for each server, the golden directory. Tasks 5 and 6 read it through
  `debezium_golden.rs`'s `fn golden(server: &str) -> Golden`, where `Golden { log: TableChangeLog,
  source: GoldenSource, json: Vec<(Option<Value>, Option<Value>)>, avro_schemas: (Option<String>,
  String), avro: Vec<(Option<Vec<u8>>, Option<Vec<u8>>)> }`. The `json` pairs are each message's
  key and value, and `None` is a null.
  - `GoldenSource { connector: String, name: String, server_id: Option<u64>, binlog_base:
    Option<String> }` is the test file's own struct: Debezium's `connector` and `name`, and the
    `server_id` and binlog base name it reported. Task 5 maps it to `DebeziumSource`, which doesn't
    exist yet in Task 4.
  - `log.json` holds the log's table, identifier and `txns` (their positions as tagged text), and
    the `GoldenSource`.
  - `log.arrow` holds the events (Arrow IPC file, the log's schema).

- [ ] **Step 1: The fixtures.** PostgreSQL: schema `k7_pg`, two tables.
  - `k7_pg.types`, `REPLICA IDENTITY FULL`, primary key `id int`. Columns: `smallint`, `bigint`,
    `numeric(12,3)`, unconstrained `numeric`, `real`, `double precision`, `boolean`, `text`,
    `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `jsonb`, `bytea` and `int[]`.
  - `k7_pg.keyed`, default identity, columns `id int` (the key), `v text`, `t text`, `t` holding
    a 10 kB value, so that an update of `v` leaves `t` unchanged (TOAST).

  MySQL: database `k7_my`, `k7_my.types`, primary key `id int`. Columns: `tinyint`, `tinyint(1)`,
  `bigint unsigned`, `decimal(12,3)`, `float`, `double`, `varchar(20)` (`utf8mb4`), `date`,
  `time(6)`, `datetime(6)`, `timestamp(6)`, `json`, `blob`, `enum('x','y')`, `set('a','b')`,
  `bit(5)` and `year`.

  The workload, one transaction per statement:
  - insert row 1, with every edge of Review Focus 2;
  - insert row 2, with every nullable column NULL;
  - update row 1 (a text column and the decimal, which goes negative);
  - delete row 2;
  - on PostgreSQL also: insert into `keyed`, update its `v`, delete it.
- [ ] **Step 2: The capture.** For each server:
  1. Create the fixtures. Register two Debezium connectors on the fixture tables, with
     `snapshot.mode=no_data`, `tombstones.on.delete=true` and the defaults otherwise:
     - `k7-<srv>-json` (`JsonConverter`, schemas on, topic prefix `k7<srv>j`);
     - `k7-<srv>-avro` (`AvroConverter`, topic prefix `k7<srv>a`).
  2. Start our source on the same tables, before the workload: `PgConnector` or `MySqlConnector`
     on a `Pipeline` config with `sink.write_mode: changelog` (a PostgreSQL slot `k7_pg_ours`).
     It goes resolve → prepare → `open_stream`, as `source-pg/tests/pg/common.rs:142-211` does,
     and feeds each table's events into a `data_avalanche_pipeline::TableLog`, committed per
     transaction.
  3. Run the workload.
  4. Read Debezium's topics to their end, and our stream until every transaction's commit.
  5. Write the golden files. The JSON messages are as Kafka holds them, one `{"key":…,
     "value":…}` line each. The Avro messages are the raw framed bytes, base64. The Avro schemas
     are the registry's for both subjects.
  6. Clean up, also on failure: delete the connectors, drop the slots and publications (Debezium's
     and ours), the fixtures and the topics. Then assert that no slot or publication named `k7%`
     is left.
- [ ] **Step 3: Check that the Avro golden can be decoded.** In `debezium_golden.rs`, decode each
  golden Avro value with `arrow-avro`'s decoder and the golden writer schema, so that the
  comparisons in Tasks 5 and 6 work on Arrow values. If `arrow-avro` refuses Debezium's schema (its
  `connect.*` properties, its unions), record why in the README. Then fall back to comparing the
  Avro schemas (Task 6) and the JSON golden values only, and note it in the plan's Deviations.
- [ ] **Step 4: Run it.** `docker compose … up -d --wait`, test-infra up, then `cargo test
  --features k7 --test probe_k7 k7_capture -- --nocapture --test-threads=1`. Then `cargo test -p
  data-avalanche-codec --test debezium_golden -- --include-ignored golden_loads`. That test decodes
  every file and checks that the counts match: PostgreSQL 7 events and 2 tombstones; MySQL 4 events
  and 1 tombstone.
- [ ] **Step 5: The README** "K7, the capture" section (what each file is, how to recapture).
- [ ] **Step 6: Commit.** `research: probe K7 — Debezium 3.8 and our source captured on the same
  changes (DA-SINK-19)`. The codec test runs in CI from here on, so no `[skip ci]`.

### Task 5: The `debezium` envelope in JSON

**Files:**
- Create: `crates/data-avalanche-codec/src/debezium.rs` (the shared parts: `DebeziumSource`,
  `Connector`, `KafkaMessage`, the per-event fields, the topic and record names),
  `src/debezium_json.rs`
- Modify: `src/lib.rs` (modules, re-exports), `tests/debezium_golden.rs` (un-ignore the JSON tests)

**Interfaces:**
- Consumes: Task 4's golden files.
- Produces: `DebeziumSource`, `Connector`, `DebeziumJson`, `KafkaMessage` and `debezium_json`
  (Global Constraints), for M20c. Task 6 uses the shared parts.

- [ ] **Step 1: Write the failing tests.**
  - `debezium_golden.rs`: `json_matches_debezium_on_postgresql` and `json_matches_debezium_on_mysql`.
    Each encodes `golden(srv).log` with `DebeziumJson { schemas: true, tombstones: true,
    now_micros: 0 }`. The message count equals the golden's. Each message's key and value, parsed,
    equals the golden's, after D-M20b.9's normalization (a `fn normalize(&mut Value)` in the test
    file, applied to both sides). The divergences of D-M20b.3 are asserted, not normalized:
    - MySQL's `bigint unsigned` field is Decimal (ours) where the golden holds `long`;
    - any time column of precision 0–3 is micro (ours).

    The test lists those fields by name, and compares their type and value separately.
  - Unit tests in `debezium_json.rs`, each on a log the test builds:
    - `a_keyless_table_has_no_key`: every message's `key` is `None`.
    - `a_truncate_is_op_t`: a `T` event gives `{"op":"t","before":null,"after":null,…}` with a
      `None` key.
    - `a_snapshot_row_is_op_r_incremental`: an `r` event gives `"op":"r"` and
      `"snapshot":"incremental"`.
    - `schemas_off_writes_the_payload_alone`: `schemas: false` gives a value that is the envelope
      object itself, with no `schema` and `payload` wrapper.
    - `tombstones_off_writes_none`: `tombstones: false` adds no message after a delete.
    - `an_unchanged_column_is_the_placeholder`: an unchanged text column is
      `"__debezium_unavailable_value"`, and an unchanged int column is `null`.
- [ ] **Step 2: Run them to see them fail.** `cargo test -p data-avalanche-codec debezium`.
  Expected: compile errors, then failed assertions.
- [ ] **Step 3: Implement.**
  - The value is the envelope `{before, after, source, transaction: null, op, ts_ms, ts_us,
    ts_ns}`, in that field order (Debezium 3.8's). The key is the identifier's columns as a struct.
  - With `schemas`, each is wrapped as Kafka Connect's `JsonConverter` writes it: `{"schema":
    {…}, "payload": {…}}`, with Debezium's schema names and the `optional` flags of the golden
    schemas.
  - Each column's JSON form and Connect type follow D-M20b.3, keyed by the column's Arrow type
    and its logical tag (D-M19d.9).
  - The `source` block follows Q-M20b-1's decision.
- [ ] **Step 4: Run them to see them pass.** The same command. Then the gates: `cargo fmt --all
  --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`.
- [ ] **Step 5: Commit.** `feat(codec): the debezium envelope in JSON, checked against Debezium
  3.8 (DA-SINK-19)`.

### Task 6: The `debezium` envelope in Avro; K7, the consumers

**Files:**
- Create: `crates/data-avalanche-codec/src/debezium_avro.rs`
- Modify: `src/lib.rs`, `tests/debezium_golden.rs` (the Avro tests),
  `prototypes/stream-capability/tests/probe_k7.rs` (the consumers half), `README.md`

**Interfaces:**
- Produces: `DebeziumAvro`, `AvroSchemas`, `debezium_avro_schemas` and `debezium_avro` (Global
  Constraints), for M20c and M20d.

- [ ] **Step 1: Write the failing tests.**
  - `avro_schemas_match_debezium` (per server): our key and value schemas, parsed as JSON, equal the
    golden's after removing `connect.version`, `connect.parameters.__debezium.source.column.*` and
    D-M20b.3's divergent fields.
  - `avro_matches_debezium` (per server): each message starts `0x00` and the given big-endian
    schema id. Its datum, decoded with our schema (`arrow-avro`), equals the golden datum decoded
    with Debezium's, after normalization, as in Task 5. If Task 4's fallback was taken, only the
    schema test runs, as the Deviations note says.
  - Unit: `a_keyless_table_has_no_key_schema` (`AvroSchemas::key` is `None`).
- [ ] **Step 2: Run them to see them fail; Step 3: implement.** Build the schemas with Debezium's
  names (Global Constraints) and the `connect.name` and `connect.type` properties Debezium's
  converter writes. Encode with `arrow-avro`'s writer, if it takes the envelope's nested unions;
  otherwise write the binary encoding directly. Avro's binary form is small for these types, and
  the golden test pins it.
- [ ] **Step 4: K7, the consumers.** In `probe_k7.rs`, `k7_jdbc_sink_rebuilds_from_our_topic`, per
  server and per encoding (JSON, Avro):
  1. Recreate the fixture tables and load them with the workload's end state.
  2. Run our source and the envelope (`tombstones: false`) on the workload, and produce the
     messages with a transactional producer to `k7ours.<schema>.types`.
  3. Run Debezium's JDBC sink (`insert.mode=upsert`, `delete.enabled=true`,
     `primary.key.mode=record_key`, `schema.evolution=basic`) into the target schema `k7_target`
     on test-infra's PostgreSQL.
  4. After the sink's flush (Connect commits every 60 s), the target table's rows equal the source
     table's, with the column types the sink created printed.

  Then a second run with `tombstones: true`, recording whether the sink fails as on Debezium's own
  tombstones (D-M20b.7). Clean up as Task 4 does.
- [ ] **Step 5: Run everything.** The probe:
  `cargo test --features k7 --test probe_k7 -- --nocapture --test-threads=1`. The codec:
  `cargo test -p data-avalanche-codec`. Then the workspace gates.
- [ ] **Step 6: Commit.** `feat(codec): the debezium envelope in Avro; probe K7's consumers
  (DA-SINK-19)`.

### Task 7: The record

**Files:**
- Modify: `doc/research/Type_Mapping.md` (Hop 3c), `doc/research/Sources_and_Sinks_Expansion.md`
  (§4, §5, §11.1), `doc/v1.4/README.md` (the M20b row)

- [ ] **Step 1: Type_Mapping, Hop 3c.**
  - A Debezium column: each logical type's Connect type, its semantic name and its JSON form, as
    the golden tests pin them.
  - D-M20b.3's divergences, D-M20b.4's placeholder and D-M20b.6's truncate.
  - What the `source` block carries, by Q-M20b-1's decision.
- [ ] **Step 2: The research doc.**
  - §11.1: K1–K7's results, a row each, from the README tables.
  - §4 and §5: correct every "(to verify)" that K1–K7 settled. Examples: the fencing error codes
    on 3.9 and 4.4, the LSO stall, the 1,000-marker read-back time, the JDBC sink and tombstones.
- [ ] **Step 3: Commit.** `research: K1–K7's results; Hop 3c's Debezium column (DA-SINK-17,
  DA-SINK-19) [skip ci]`. This isn't the branch's last commit if a review fix follows. If it is
  the last commit, drop `[skip ci]`: a code PR's head commit must run CI.

## After the last task

Pause. The whole-branch review starts when Oleksii asks (CLAUDE.md), and may take more than one fix
wave. Then push and open the PR, "1.4.0 M20b: the Kafka probes and the Debezium envelope".

## Deviations during execution

- **Task 4:** the brief's two golden directories `{pg,mysql}` became three, `pg` (`k7_pg.types`:
  4 events, 1 tombstone), `pg-keyed` (`k7_pg.keyed`: 3, 1) and `mysql` (4, 1), from one capture
  run: one `Golden` holds one table's log and one topic's schemas, and the PostgreSQL fixture has
  two tables (ruling A, 2026-12-23).
- **Task 4:** PostgreSQL's update of row 1 also sets `c_real` to `-Infinity`, so the golden holds
  all three of NaN, Infinity and -Infinity (MySQL's floats can't hold them; row 1's insert has
  only two float columns).
- **Task 4:** the probe's `k7` feature also takes `tokio-postgres`, `mysql_async`, `base64` and
  `rustls` (the fixtures, the Avro golden, the crypto provider), and serde_json's `preserve_order`
  (`log.json` and `avro-schemas.json` in written order).
- **Task 4:** `log.json` also carries `required` (the upsert schema's not-null source columns) and
  the log's `position`, so the loader rebuilds the `TableChangeLog` exactly; `avro-schemas.json`
  carries the registry's id beside each schema.
- **Task 4:** `GoldenSource.name` is the JSON connector's (`k7pgj`, `k7myj`). The Avro capture's
  `source.name` and record namespaces are `k7pga`, `k7mya` (each connector has its own topic
  prefix), which Task 6 uses for the Avro comparison.
- **Task 4:** `debezium_golden.rs`'s two tests, `golden_loads` and `avro_golden_decodes`, aren't
  `#[ignore]`: they read only checked-in files. Tasks 5 and 6 add the envelope's tests.
- **Task 4, a finding for Task 5:** our type for an unconstrained PostgreSQL `numeric` is `Utf8`
  (`numeric_overflow_action: string`), not a decimal as D-M20b.3 assumes.
- **Task 4, a finding for Task 5:** Debezium's PostgreSQL `jsonb` value is PostgreSQL's own
  spaced text (`{"a": [1, 2.5, null], "b": "x"}`); ours, in `log.arrow`, is compact
  (`{"a":[1,2.5,null],"b":"x"}`). Task 5 decides whether to compare it as parsed JSON or to
  assert it as a divergence.
- **D-M20b.3 amended (approved 2026-12-23)** after K7's findings: the unconstrained `numeric` is
  written as text; `jsonb` is compared parsed; MySQL `tinyint(1)` → `boolean` and `tinyint` →
  `int16` are divergences; `set` matches Debezium's `EnumSet` text when the log marks the column.
- **Task 5:** `json_matches_debezium_on_postgresql` covers both `pg` and `pg-keyed`; there is no
  separate keyed test.
- **Task 5:** our log doesn't mark a MySQL `set` (a `List<Utf8>` without a logical tag), so the
  envelope writes the list (`array` of `string`) where Debezium writes `EnumSet` text: D-M20b.3's
  seventh divergence, asserted by name (`c_set`).
- **Task 5, a divergence the log forces:** MySQL `enum`, `bit(n)` and `year` reach the log
  untagged (`Utf8`, `Binary`, `Int32`), so the envelope writes a plain `string`, `bytes` and
  `int32` where Debezium writes `io.debezium.data.Enum` (with `allowed`), `io.debezium.data.Bits`
  (with `length`) and `io.debezium.time.Year`. The values are equal. Asserted by name (`c_enum`,
  `c_bit`, `c_year`).
- **Task 5:** D-M20b.3's second divergence (micro time types at precision 0–3) has no column in
  the golden: every fixture time column is precision 6. The golden test asserts that no golden
  message has a millisecond time type. The same goes for `ZonedTimestamp`, which we always write
  with 6 fraction digits; Debezium pads to the column's precision, so the two agree at 6.
- **Task 5:** the golden comparison writes every float in one canonical text on both sides. The
  workspace's `serde_json` has `arbitrary_precision`, so a parsed number keeps its text, and Java
  writes `1.5E300` where Rust writes `1.5e300` (the same double). No field is normalized by this.
- **Task 5:** `CodecError` gains `Source(String)`: a MySQL or MariaDB `DebeziumSource` without
  `server_id` or `binlog_base`, or a log whose `_seq` is another dialect's than the connector's.
- **Task 5:** a keyless table's delete gets no tombstone, even with `tombstones`: a tombstone is a
  key's.
- **Task 5:** the MariaDB `source` schema (`io.debezium.connector.mariadb.Source`) is assumed to
  have MySQL's fields. No golden checks it.
- **Task 5, review fix: K7's fixture was extended and recaptured.** `k7_pg.keyed` gained
  `n int NOT NULL` and `a int[] NOT NULL`, plus `ta text[]`, `b bigint[]`, `y bytea` and
  `j jsonb`.
  - The wide columns are TOASTed out of line; the probe checks it with
    `pg_column_toast_chunk_id`.
  - Both workloads gained a key change. That makes `pg-keyed` 4 events, 7 messages and 2
    tombstones, and `mysql` 5, 8 and 2. The new totals replace Task 4's (7 events and 2
    tombstones on PostgreSQL, 4 and 1 on MySQL): PostgreSQL 8 events and 3 tombstones, MySQL 5
    and 2.
  - The probe now records the JSON topic's headers in `json.jsonl`.
  - It was recaptured twice. The first run showed `int[]`'s placeholder form, so the second
    added the other wide columns, to measure each type's placeholder rather than assume it.
  - Cleanup and the leftover check passed on both runs.
- **D-M20b.4, refined by measurement.** Debezium writes the unchanged-TOAST placeholder in the
  column type's form:
  - text in `text` and `json`;
  - UTF-8 bytes in `bytea`;
  - `[placeholder]` in `text[]`;
  - its bytes as numbers in `int[]` and `bigint[]`.

  The envelope does the same. Any other type is null, since none was measured.
- **Review Focus 3, refined by measurement.** Debezium fills a key-only before-image's `NOT NULL`
  columns with their type's fallback (`int` 0, `int[]` `[]`), and its schema marks them required.
  - Our log keeps `NOT NULL` only on the identifier (S-O), so the envelope marks every non-key
    column optional and writes null there. This divergence is forced by our log, and is asserted
    by name (`n`, `a`).
  - JsonConverter's "Invalid null value for required field" can't arise, since only key columns
    are required in our schemas.
- **A key change is split as Debezium does it (measured on both connectors):**
  - a `d` under the old key, with the before-image;
  - the old key's tombstone, with `tombstones`;
  - a `c` under the new key, with the after-image.

  A keyless table's update is never split.
- **A divergence our types force: headers.** Debezium also sets `__debezium.newkey` on the `d`
  and its tombstone, `__debezium.oldkey` on the `c`, and four `__debezium.context.*` headers on
  every message. `KafkaMessage` has no headers, so the envelope writes none. The golden test
  asserts Debezium's headers.
- **Task 6, the writer:** `arrow-avro`'s `Encoder` (`AvroSoeFormat`, `FingerprintStrategy::Id`)
  takes the envelope's nested unions with our schema's text as its writer schema (`avro.schema`):
  `["null", record]`, the named reference from `after` to `Value`, and `snapshot`'s
  `[string, "null"]` with its default. So the datums aren't hand-encoded. The codec gains the
  workspace's `arrow-buffer` dependency, for the list and struct arrays.
- **Task 6, shared helpers:** JSON's ordered-object writer (`Obj`, `string`) moved from
  `debezium_json.rs` into `json.rs`, and the uuid and zoned-timestamp texts into `debezium.rs`;
  both writers use them. `debezium_json`'s test fixtures are `pub(crate)`, for the Avro unit
  tests.
- **Task 6, Avro tests:** our schemas carry `connect.version`, as the converter's do; the
  comparison strips it on both sides. Each divergence's Avro field is asserted by name on both
  sides (`Divergence::avro`); `jsonb`'s field is the same. Three unit tests beyond the brief's:
  key framing and tombstones, a snapshot row and a truncate, a column that isn't an Avro name.
- **Task 6, K7's consumers:** one run of our source per server feeds four sink runs at once
  (JSON and Avro, tombstones off and on). Each run has its own `source.name` and topic
  (`k7ours{j,a}[t].<schema>.types`), its own subjects, and its own target
  `k7_target.k7_<srv>_<enc>[_t]`. PostgreSQL's source reads `types` only, on slot `k7_pg_sink`.
  The sink's consumer sets `isolation.level=read_committed` (`consumer.override.`).
- **Task 6, MySQL's negative `time`:** the JDBC sink can't write `-123:45:06.789012`
  (`MicroTime` -445506789012, as Debezium writes it too) to PostgreSQL's `time`. Its task fails
  with "Invalid value for NanoOfDay" (measured 2026-12-23, both encodings). The sink's MySQL
  workload sets row 1's `time` to `12:45:06.789012`; the capture's is unchanged.
- **Task 6, the rows compared:** each column as text (binary as hex), the sessions at UTC. The
  measured differences are asserted by name (`PG_KNOWN`, `MYSQL_KNOWN`). In JSON, PostgreSQL's
  infinities land as 0: `JsonConverter` reads the string form of a non-finite float as 0, and
  Debezium's JSON has the same form. `jsonb`/`json` land as our compact text. The MySQL rows also
  differ in each engine's text of the same values, and in `set` as a `text[]` (the seventh
  divergence).
- **Task 6, tombstones (ruling 7), watched to the topic's end:**
  - A run is rebuilt only when its rows are equal, the sink's consumer group has committed the
    topic's end (the tombstones taken) with the task running, and the task still runs 70 s later.
  - On PostgreSQL the sink rebuilt `types` from our topic with tombstones, in both encodings. It
    committed past the tombstone at about 61 s and still ran at about 132 s (until 200 s in the
    run before), where D-M20b.7 expected the failure.
  - On MySQL it failed, in both encodings, at about 121 s, with D-M20b.7's "Cannot invoke
    Struct.schema() because data is null", and created no table.
  - The trace puts the NPE in creating the missing table from the batch's first record
    (`DefaultRecordWriter.createTable` → `nonKeyFieldNames` → `getFilteredPayload`). On MySQL
    that record is a tombstone: key 1's last record after the key change, the default
    deduplicating buffer, as inferred.
  - Recorded in the probe's README.
- **Task 6, cleanup:** K7's leftover check covers every K7 name: `k7-` connectors, `k7` topics and
  subjects, `connect-k7-` consumer groups, PostgreSQL's `k7%` slots, publications and schemas, and
  MySQL's `k7%` databases. `run` returns the probe's value. The probe's `k7` feature takes the
  codec. The probe's lib gains `register_schema`, `groups`, `delete_groups`, `group_at_end` and
  `Connect::task_state`.
- **Task 6, review:**
  - The sink half is its own module, `tests/k7/sink.rs`, included by `probe_k7.rs`; the test
    names are unchanged.
  - Each run's times are from its own connector start.
  - Each `Known` difference must be met by its run.
  - A failed run records what its target held.
- **The probes' Kafka names (Tasks 1–3, 6):** the Global Constraint's `k<n>_` holds for the
  database objects (K7's `k7_pg`, `k7_my`, `k7_pg_sink`, `k7_target`), but the Kafka-side names
  are `k<n>` plus a letter or a dash: topics and transactional ids `k1-<run>`, `k2a-<run>`…
  `k2c-<run>`, `k3-markers-<run>`, `k4a-<run>`, `k4b-…`, `k5-…`, `k5a-…`, `k5b-…`,
  `k6-<run>` (subjects `k6-<run>-value`), K7's `k7pgj.…`/`k7pga.…`/`k7myj.…`/`k7mya.…`/`k7ours….` topics and `k7-…` connectors. Each probe's names still start with its own
  `k<n>` (K7's leftover check matches `k7`).
