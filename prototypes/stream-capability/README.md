# stream-capability: probes for 1.3.0's changelog path, 1.4.0's Kafka sink and 1.5.0's Kafka source

Companion to `delta-capability/`, `source-capability/` and the others. It measures what the
changelog path and the serialization crate planned for 1.3.0 rest on
(`doc/research/Sources_and_Sinks_Expansion.md` §3.2, §4, §11):
- **K9:** a source replays a transaction's changes in the same order;
- **O2:** the writers carry every Arrow type the pipeline builds;
- **K11:** whether a frontier the stream has passed can equal the identity of a PostgreSQL
  transaction not yet delivered (DA-SINK-20, DA-SINK-21; the guard's "landed" rule, S-M19a.3);
- **O1:** what the object-store sink's commit protocol rests on (a data file, then the marker's
  compare-and-swap; research §6), on `object_store` against RustFS and Azurite (DA-SINK-18);
- **O3:** whether DuckDB and Spark read the codec's files in the sink's Hive layout, across an
  added column, with the `uuid`, `json` and time types and the edge values (DA-SINK-19, Hop 3c's
  reader caveat).

For 1.4.0's Kafka sink (M20b; `Sources_and_Sinks_Expansion.md` §5, DA-SINK-17, DA-SINK-19), on
the brokers, the registry and Debezium Connect of this crate's own `compose.yaml` (K7 also uses
test-infra's PostgreSQL 19 and MySQL 9.7):
- **K1, K2:** transactions and producer fencing (the sink's commit protocol);
- **K3, K4, K5:** marker records in the data transaction, the transaction timeout and its stall,
  message size and compression;
- **K6:** the schema registry's BACKWARD answers for a table's column changes, and `arrow-avro`'s
  Confluent-framed rows read by the registry's own tools;
- **K7:** the `debezium` envelope against real Debezium output (the codec's golden files), and
  Debezium's JDBC sink rebuilding a table from our topic;
- **K12** (M20e): Debezium through Confluent's `ProtobufConverter`, the `.proto` text and the
  wire format the Protobuf envelope must match (the codec's `debezium-protobuf` golden files);
- **K13** (M20f): Debezium's `ExtractNewRecordState` transform at its defaults, in JSON, Avro and
  Protobuf: the upsert topic's messages the mirror mode must match (the codec's
  `debezium-unwrap` golden files).

For 1.5.0's Kafka source (M21b; `Sources_and_Sinks_Expansion.md` §7, DA-SRC-43), on the same
brokers:
- **K8:** the consumer: partitions assigned by hand at stored offsets, a lost position, a topic
  deleted and created again, partitions added, an open transaction, the cluster id, and a stored
  offset's fingerprint.

The probe code is behind features and off by default, so a plain `cargo test` here is instant and
green. The arrow line is the workspace's (59).

```sh
cargo test --features o2 --test probe_o2 -- --nocapture                        # hermetic
# K9 needs test-infra's postgres-19, mysql-97 and mariadb-123:
docker compose -f ../../test-infra/compose.yaml up -d --wait postgres-19 mysql-97 mariadb-123
cargo test --features k9 --test probe_k9_pg    -- --nocapture --test-threads=1
cargo test --features k9 --test probe_k9_mysql -- --nocapture --test-threads=1
cargo test --features k9 --test probe_k11_pg   -- --nocapture --test-threads=1   # postgres-19
# O1 needs test-infra's rustfs and azurite; O1_GCS=1 adds the real GCS bucket of the workspace's gate:
docker compose -f ../../test-infra/compose.yaml up -d --wait rustfs azurite
cargo test --features o1 --test probe_o1 -- --nocapture --test-threads=1
# O3 needs Docker: it runs duckdb/duckdb:2.0.1 and apache/spark:4.3.0-python3 over target/o3/data,
# and downloads DuckDB's avro extension and spark-avro (Maven Central) at run time:
cargo test --features o3 --test probe_o3 -- --nocapture
```

## Results (2026-12-14, macOS arm64, test-infra containers)

| Probe | What | Result |
|---|---|---|
| K9 PostgreSQL 19.0 | A large transaction (4,000 inserts on two tables, interleaved; a rolled-back subtransaction; 670 updates; 400 deletes) with another committed in its middle, decoded twice by `pg_logical_slot_peek_binary_changes` (pgoutput protocol v1, as the source reads it), then again after the slot is advanced past the middle transaction's commit | ✅ the two decodes are byte-identical (5,089 messages); the transaction's 5,070 changes are in LSN order; the rolled-back subtransaction's rows never appear; the replay is the first decode's suffix, byte for byte, **except one Relation message** (see below). The transaction spilled to disk (`logical_decoding_work_mem = 64kB`: 9 transactions, 2.5 MB spilled) |
| K9 MySQL 9.7.4 | The same shape (2,000 inserts in batches, a rolled-back savepoint, updates, deletes, another transaction committed in the middle), read by a binlog dump (`mysql_async` 0.37.1) twice from the same position, then from the middle transaction's end | ✅ identical event streams (970 events, 934 of them the transaction's row events); the read from the middle transaction's end is the first read's suffix |
| K9 MariaDB 12.3.4 | The same, on the file binlog | ✅ identical (991 events; MariaDB writes v1 row events, 23–25, where MySQL writes v2, 30–32) |
| O2 Parquet | `parquet` 59 `ArrowWriter` (zstd), read back | ✅ all 18 columns, exact types and values |
| O2 arrow-json, lines | `arrow-json` 59 `LineDelimited`, read back with the schema | ⚠️ 16 of 18 exact; **NaN and ±infinity are written as `null`, silently** (float32, float64) |
| O2 arrow-json, array | `JsonArray` | ✅ one document |
| O2 Avro container file | `arrow-avro` 59 `AvroWriter`, read back | ✅ every value; 4 columns come back under Avro's own type model: int16 as int (Avro has no 16-bit int), list elements unnamed (`item`, not the core's `element`), UTC as `+00:00` |
| O2 Avro, Confluent rows | `Encoder` with `FingerprintStrategy::Id(42)` | ✅ all 18 columns encodable; every row starts `0x00 00 00 00 2A` (magic byte, big-endian schema id) |
| O2 CBOR | `ciborium` 0.2.2, the encodings the codec would use | ✅ `u64::MAX` as a native integer; a 38-digit decimal as tag 4 over a bignum (tag 3); NaN and infinity; bytes; RFC 3339 time (tag 0) — all kept |

### K9: what it means for the changelog path

- **A transaction's row events replay in the same order** on all three servers, from a spill on
  disk too. A split slice can record how many of its transaction's events it emitted, and a replay
  can skip that many (the research's §3.2).
- **Count row events, not protocol messages.** PostgreSQL sends a table's Relation message once
  per decoding session, before its first change. The replay, a new session, sent `k9_a`'s again,
  inside the replayed transaction, because the first session had sent it with the middle
  transaction. Any count must be of row changes (the source's `StreamItem::Change`), never of
  messages or stream items. The source turns a Relation message into a schema signal only when
  the table's shape changed (`source-pg` `stream.rs`), but a count of items would still depend on
  where a session's Relation messages fall.
- **Not probed:** MariaDB's InnoDB binlog (12.3, `binlog_storage_engine=innodb`), whose positions
  are not file offsets (DA-SRC-41). Its events are stored too, and the source already numbers them
  per connection; a probe there needs the MariaDB GTID dump, which the source has and `mysql_async`
  doesn't.

### O2: what it means for the serialization crate

- **Parquet needs nothing.** It is lossless for every type, so object-store Parquet files can be
  written straight from the batches.
- **arrow-json needs a custom encoder for the `row` envelope's JSON.** Three reasons:
  - **Numbers:** decimals and `decimal(20,0)` are written as bare JSON numbers
    (`18446744073709551615`, a 38-digit decimal). arrow-json reads them back exactly with the
    schema, but any reader that parses numbers as doubles rounds them (JavaScript, jq). The Hop 3c
    table's "string" default needs arrow-json's `EncoderFactory`.
  - **NaN and infinity** become `null` without an error. The codec has to choose: a string, a null
    with a warning, or a refusal.
  - **Hex, not the uuid form:** bytes and the 16-byte uuid are written as hex text, without the
    uuid's dashes.
- **arrow-json needs arrow's `chrono-tz` feature** to write a `Timestamp(µs, "UTC")` column. Without
  it, the writer refuses the column. The workspace already enables it (through its arrow
  dependents), so this matters only for a crate built alone.
- **arrow-avro covers the Avro needs:** the container file (object store) and Confluent-framed
  rows (Kafka), on arrow 59. Its schema mapping widens int16 and drops list element names. That
  matters for the Kafka source's decode (Hop 1), which must cast back to the table's types.
- **CBOR keeps everything JSON loses,** using the standard tags. `ciborium` builds the values; the
  conversion from Arrow is the codec's own code.

## K11 (2026-12-15, macOS arm64, test-infra's PostgreSQL 19)

A PostgreSQL transaction's identity is its Begin's `final_lsn`, where its commit record starts; a
delivered transaction's commit position (Commit `end_lsn`) is where its commit record ends. The
probe decodes two workloads with `pg_logical_slot_peek_binary_changes` (pgoutput v1):

| Workload (20 rounds each) | Adjacent pairs T → U with T.`end_lsn` == U.`final_lsn` |
|---|---|
| Interleaved: A begins U and writes a row, B commits T, A commits U | **20 of 20** rounds (every B → A pair) |
| Autocommit inserts back to back | 0 (U's row record lies between the commit records) |

Also measured on every transaction: Commit `commit_lsn` = Begin `final_lsn`, `end_lsn` >
`final_lsn`, and no delivered transaction's `end_lsn` passes a later one's `final_lsn`.

### K11: what it means for the guard

- **`≥` is wrong for PostgreSQL.** Once T is delivered and committed, the stored position is T's
  `end_lsn`, which equals U's `final_lsn` whenever their commit records are adjacent: routine under
  concurrent writers. S-M19a.3's "landed" (`covers`, `≥`) then says U has landed before it is
  delivered. The changelog guard (`TableChangeLog::after`) drops U from the next flush; a mirror
  slice rule built on it would drop U's later slices.
- **Strictly past is right.** Every position reached once U is delivered is at least its `end_lsn`,
  which is past its `final_lsn`, so "landed = strictly past `final_lsn`" misses nothing and never
  holds early. It is the rule file/position mode already uses for the same reason.
- **Not needed:** a keep-alive. The adjacent commits alone make the equality; a keep-alive's
  `wal_end` (the walsender's read position) can reach it too, but nothing more is learned from it.

## O1 (2026-12-18, macOS x86_64, test-infra's RustFS 1.0.7 and Azurite 3.38.0)

`object_store` 0.14.2 (the workspace's line), `tests/probe_o1.rs`. Real GCS is opt-in
(`O1_GCS=1`) and is not in this table.

| What | RustFS (S3) | Azurite (Azure Blob) |
|---|---|---|
| 1. 24 overwrites of one name (8 MiB and 3 MiB in one PUT, 12 MiB as a 5 MiB-part multipart upload) under 4 readers | ✅ 0 torn of 81–102 whole reads per run, every version seen. **0–4 reads per run fail instead**: RustFS cuts a streaming GET when the object is overwritten, and `object_store`'s resume (a Range request) gets `416` or a new ETag, which it refuses | ✅ 0 torn of 128–138, no read errors |
| 2. Create-only (`PutMode::Create`) on an existing name; 8 racing creates | ✅ `AlreadyExists`, the body kept; 1 wins, 7 `AlreadyExists` | ✅ the same |
| 3. Update (`PutMode::Update`) with a stale version, of an absent object; 8 racing updates | ✅ `Precondition` both; 1 wins, 7 `Precondition`. ETag only (no version id) | ✅ the same |
| 4a. A crash after the data PUT and before the CAS, replayed with the same (t1–t3) or more (t1–t5) transactions, then the next flush (t…–t8) | ✅ t1–t8 exactly once under both namings: by first transaction the replay overwrites the crashed file; by first transaction and epoch the replay writes its own, and its sweep after the CAS deletes the crashed one | ✅ the same |
| 4b. A zombie (epoch 1) reads the marker, stalls; epoch 2 reads the same marker and commits t3–t6; the zombie's PUT of t3–t4 lands, its CAS loses | ❌ **by first transaction: t5, t6 lost** (the zombie's PUT replaced the committed file; the marker says through t6). ✅ by first transaction and epoch: nothing lost; readers see t3, t4 twice until the zombie, its CAS lost, deletes its own file | the same |
| 5. 100 rounds of PUT, list; overwrite, list; delete (every other), list | ✅ 0 missed, 0 stale sizes, 0 missed deletes | ✅ the same |

### O1: what it means for the object-store sink (M19e)

- **The protocol holds on both emulators:** a PUT is atomic for readers (a single PUT and a
  multipart upload), create-only and the version-checked update refuse a loser and let exactly one
  racer win, and listings are consistent at once. The crash-and-replay case lands every
  transaction once.
- **The file name needs the owner epoch: `<first transaction>-e<epoch>`.** Named by the first
  transaction alone (research §6, step 1), a zombie whose PUT lands after the new owner's commit
  overwrites the committed file with fewer transactions. Its CAS then loses, but the data is gone:
  the fence protects the marker, not the file. With the epoch in the name the zombie's file is a
  separate object, so the worst case is a duplicate a reader may list, not a loss.
- **Cleaning up then has three parts,** for M19e to choose from: the owner, after its CAS, deletes
  the other epochs' files that start at its first transaction (a crashed attempt's, or a zombie's
  that landed first); a zombie whose CAS loses deletes its own; a zombie that dies between its PUT
  and its CAS leaves a lower-epoch file at a first transaction a higher epoch also wrote, which a
  later sweep (or a reader rule, "the highest epoch wins") removes. The epoch only grows across
  owners, so the rule is deterministic.
- **A reader can fail on RustFS mid-overwrite.** Overwrites happen only on a replay, and a read
  that fails is retried by the reader; `object_store` never splices two versions (the ETag check on
  its resume).
- **Not probed here:** real GCS and S3 (the cloud gates), and S3 Express's conditional writes.

## O3 (2026-12-18, macOS x86_64, Docker images)

`tests/probe_o3.rs` writes the row envelope with `data-avalanche-codec` (M19d, by path) in the
sink's Hive layout, `<encoding>/app/<table>/dt=<day>/part-<n>.<ext>`, and runs the readers over it
in containers (the directory mounted read-only): DuckDB 2.0.1 (`read_parquet`, `read_json`,
`read_csv`, the `avro` extension's `read_avro`, each with `union_by_name` and
`hive_partitioning`) and Spark 4.3.0 with `spark-avro` 4.3.0 on Java 21 (`o3/read_spark.py`;
Parquet with `mergeSchema`, CSV with `header` and `escape='"'`). The tables:
- `orders`: two days, the second after a column (`note`) was added, with `uuid`, `json`,
  `numeric(10,2)`, `timestamptz`, `date` and `time` columns, an update with its before-image and a
  delete; `orders_basic`, the same without its `uuid` and `time` columns;
- one single-row table per edge value: MySQL's `time` at ±838:59:59, PostgreSQL's clamped
  `±infinity` dates (`i32` days) and timestamps (`i64` µs), with controls of each type.

**Across the added column** (`orders_basic`):

| Encoding | DuckDB | Spark |
|---|---|---|
| Parquet | ✅ by name: `note` NULL on the first day, set on the second; `dt` a `DATE` | ✅ (`mergeSchema`) |
| JSON lines | ✅ | ✅ (inference merges the files) |
| CSV | ✅ | ❌ **silently wrong:** one header for every file, so the second day's rows are read by position (`note`'s value lands in `_op`). Without `escape='"'` the JSON cells split as well |
| Avro | ✅ | ⚠️ `note` is missing: `spark-avro` reads every file with one file's schema |

**Types** (`orders`):

| Type | DuckDB | Spark |
|---|---|---|
| `uuid`, Parquet `UUID` | ✅ `UUID` | ❌ **the whole file is refused:** `PARQUET_TYPE_ILLEGAL: FIXED_LEN_BYTE_ARRAY (UUID)`. With an explicit schema, `uid binary` reads the 16 bytes; `uid string` fails; a schema without `uid` reads |
| `uuid`, Avro `string`/`uuid` | ✅ `VARCHAR` | ✅ `string` |
| `json`, Parquet `JSON` | ✅ `JSON` | ✅ `string` |
| `json`, Avro `string` | ✅ `VARCHAR` | ✅ `string` |
| `numeric(10,2)` | ✅ `DECIMAL(10,2)` (Parquet, Avro); `VARCHAR` (JSON's strings); `DOUBLE` (CSV, inferred) | ✅ `decimal(10,2)` (Parquet, Avro); `string` (JSON, CSV) |
| `timestamptz` | ✅ `TIMESTAMP WITH TIME ZONE` (Parquet, JSON, CSV); `TIMESTAMP` (Avro `timestamp-micros`) | ✅ `timestamp` |
| `time` (12:34:56.000001) | ✅ `TIME` | ❌ by default **the whole file is refused** (`UNSUPPORTED_TIME_TYPE`, Parquet and Avro); ✅ `time(6)` with `spark.sql.timeType.enabled=true` |
| `timestamp` (no zone), Avro `local-timestamp-micros` | ❌ **the whole file is refused:** `Unknown Avro logical type local-timestamp-micros` (the control value too) | ✅ `timestamp_ntz` |

**Edge values** (Parquet and Avro alike unless named):

| Value | DuckDB | Spark |
|---|---|---|
| `time` +838:59:59, −838:59:59 | ❌ Parquet: `Invalid TIME value … must be within a day`; Avro: `INTERNAL Error` | ❌ refused as above; with `timeType` on, the task fails (`DateTimeException: NanoOfDay`) |
| `date` +infinity (`i32::MAX` days) | `infinity` (DuckDB's own sentinel) | `+5881580-07-11` |
| `date` −infinity (`i32::MIN`) | `5877642-06-23 (BC)`: DuckDB's −infinity is `−i32::MAX`, so this is a date | `-5877641-06-23` |
| `timestamp[tz]` +infinity (`i64::MAX` µs) | `infinity` (Parquet; Avro with a zone) | `+294247-01-10 04:00:54.775807` |
| `timestamp[tz]` −infinity (`i64::MIN`) | `290309-12-21 (BC) 19:59:05.224192` | `-290308-12-21 19:59:05.224192` |

### O3: what it means for the object-store sink and the codec (M19e)

- **Parquet's `UUID` type locks Spark out of the file.** DuckDB reads it; Spark 4.3 refuses the
  whole file unless the reader names the column as `binary`. M19e has to choose: keep the logical
  type (and document Spark's schema), or write `uuid` as a string in Parquet (an option, or the
  default). Avro's `uuid` string is read by both.
- **`time` beyond a day is refused by every reader,** in both formats, and Spark refuses any `time`
  column unless `spark.sql.timeType.enabled` is on. MySQL's long or negative `time` can't go into
  Parquet's or Avro's time type as it is: M19e chooses between halting the table, a string (as the
  Delta sink maps `time`), or a `long` of microseconds for such a column.
- **The clamped infinities read without an error everywhere,** as the extreme dates and times
  (DuckDB reads `+infinity` as its own infinity, `−infinity` as an ancient date). Nothing needs to
  change; the docs say what a reader sees.
- **Across an added column, DuckDB reads every encoding by name, Spark only Parquet and JSON.**
  Spark's CSV reads by position and mixes the columns silently; its Avro hides the new column. For
  those encodings M19e either documents DuckDB-style readers, or writes each schema version under
  its own name or prefix, or adds the schema-history sidecar (research O-P4) so a reader can
  pass the newest schema.
- **DuckDB's `avro` extension can't read `local-timestamp-micros`,** so an Avro file with a
  `timestamp` (no zone) column is closed to DuckDB. Documented, or such a column written as
  `timestamp-micros` (the instant read as UTC), M19e's choice.
- **Reader options to document:** Spark's CSV needs `escape='"'` (RFC 4180's doubled quotes) and
  `header`; Spark's Parquet needs `mergeSchema`; DuckDB needs `union_by_name` and
  `hive_partitioning`.

## K1, K2 (2026-12-23, macOS x86_64, `compose.yaml`: Kafka 4.4.0, Kafka 3.9.2, Redpanda v26.3.2)

Transactions and producer fencing, measured with `rdkafka` 0.40.0 (librdkafka 2.16.0), for the Kafka
sink's commit protocol (M20c, DA-SINK-17). The compose also holds the registry (8.4.1) and
Debezium Connect (3.8.0.Final) that later probes use; it has its own project name, so it doesn't
touch `test-infra/`.

```sh
docker compose -f compose.yaml up -d --wait     # kafka-44 :59244, kafka-39 :59239, redpanda :59226,
                                                # schema-registry :58181, connect :58083
cargo test --features kafka --test probe_k1_k2 -- --nocapture --test-threads=1   # cmake on PATH (rdkafka)
```

| Probe | What | Kafka 4.4.0 | Kafka 3.9.2 | Redpanda v26.3.2 |
|---|---|---|---|---|
| K1 | A transaction commits 5 records, a second aborts 3, one partition | ✅ `read_committed` 5, `read_uncommitted` 8 | ✅ 5 / 8 | ✅ 5 / 8 |
| K2 fence | A (id X) sends 2; B (X) `init_transactions`; A commits | ✅ A: `Fenced`, fatal=true, requires_abort=false; A's records never read; B commits 1, read | ✅ same | ✅ same |
| K2 crash | A sends 2 and is leaked; B (X) inits and commits 1 | ✅ only B's record read; B's `init_transactions` took 595 ms | ✅ 589 ms | ✅ 572 ms |
| K2 late send | After B's init, A sends again, then commits | ✅ send: `InvalidProducerEpoch`; commit: `Fenced`, fatal=true; nothing of A's read | ✅ same codes | ✅ same codes |

The three brokers answered the same on every probe. Kafka 3.9 (before KIP-890) gave the same codes
as 4.4.

### K1, K2: what it means for M20c

- **A fenced producer is a fatal `Fenced` error** on `commit_transaction`
  (`RDKafkaErrorCode::Fenced`, `is_fatal()` true, no abort possible). The sink maps it to
  `CommitOutcome::Fenced`: the owner halts, it doesn't retry or recreate the producer.
- **A late `send`** after the new owner's `init_transactions` fails in the delivery report with
  `InvalidProducerEpoch` (a `KafkaError::MessageProduction`, not a `Transaction` error). The sink
  must treat it as fencing as well, not as a transient produce error.
- **A crashed owner's open transaction is aborted by the next owner's `init_transactions`**
  (about 0.6 s here, with `transaction.timeout.ms=60000`; it didn't wait for the timeout), so
  `read_committed` readers never see the dead owner's records.
- `read_committed` hides aborted and fenced records on all three brokers; only
  `read_uncommitted` returns them.

## K3, K4, K5 (2026-12-23, same brokers as K1, K2)

Marker records in the data transaction, the transaction timeout, and message size, for the Kafka
sink (M20c, DA-SINK-17).

```sh
cargo test --features kafka --test probe_k3_k5 -- --nocapture --test-threads=1   # about 3 minutes; cmake on PATH (rdkafka)
```

Every K5 producer is the sink's: idempotent, `acks=all`, `murmur2_random`, transactional id
`k5-<run>`, each send inside a transaction committed (or, for a refused send, aborted) before the
read or the size measurement. A transaction's control batch adds a few dozen bytes per commit,
which doesn't change the ratios.

The bytes on the wire (K5) are the partition's log size from the broker's own tooling, run with
`docker exec`: `kafka-log-dirs.sh --describe` on both Kafkas, `rpk cluster logdirs describe` on
Redpanda. `rdkafka` 0.40 has no `describe_log_dirs`.

| Probe | What | Kafka 4.4.0 | Kafka 3.9.2 | Redpanda v26.3.2 |
|---|---|---|---|---|
| K3 | One transaction: 100 records to each of 10 data topics and 1,000 40-byte markers (`p/t0000`…) to a compacted topic, committed; a second writes the same keys and aborts | ✅ `read_committed` 1,000 records, 1,000 keys, all with transaction 1's value; each data topic 100; `read_uncommitted` 2,000; read-back 232 ms | ✅ same; 229 ms | ✅ same; 233 ms |
| K4 timeout | `transaction.timeout.ms=10000`; begin, send 3, wait, commit | ⚠️ after 15 s the commit **succeeded** (3 records read); after 30 s `Fenced` fatal=true requires_abort=false, 0 read | after 15 s `Fenced` (fatal), 0 read; after 30 s the same | after 15 s `Fenced` (fatal), 0 read; after 30 s the same |
| K4 stall | A (open) sends 1; B commits 5, same partition; `read_committed` reader | ✅ 0 records in 5 s; 1 ms after A's commit all 6, offsets 0–5, `a0 b0…b4` | ✅ same | ✅ 0 in 5 s; all 6 within 1 ms of A's commit, `a0 b0…b4`, offsets 1,3,4,5,6,7 (Redpanda's own control batches take offsets) |
| K5 size | 2 MiB value | ✅ (each send in its own transaction) default producer and topic: refused in the client at produce, `MessageSizeTooLarge`; producer at 4 MiB, topic default: fails at delivery, `MessageSizeTooLarge`; topic at 4 MiB, producer default: refused in the client; both at 4 MiB: delivered | ✅ same | ✅ same |
| K5 compression | 1,000 Debezium PostgreSQL `c` events as `JsonConverter` writes them with schemas on, 3,196 bytes each (3.2 MB), one partition, one transactional producer per codec, the 1,000 events in one committed transaction | ✅ log bytes none 3,209,096; zstd 53,374 (1.7%); lz4 157,221 (4.9%); gzip 85,467 (2.7%) | ✅ 3,209,096; 52,844 (1.6%); 157,207 (4.9%); 85,467 (2.7%) | ✅ 3,209,394; 53,056 (1.7%); 157,513 (4.9%); 85,772 (2.7%) |

The three brokers answered the same, except the K4 timeout at 15 s (below). The K4 timeout probe
waits 15 s as planned and records the result, then asserts at 30 s. The 15 s result is not stable:
across three runs, Kafka 4.4 committed twice and was `Fenced` once.

### K3, K4, K5: what it means for M20c

- **A marker written in the data transaction is atomic with the data.** The aborted transaction's
  markers were never visible to `read_committed`; a reader that keeps the last value per key sees
  exactly the committed set. The marker topic is read to its end in about 0.2 s for 1,000 keys
  (a cold consumer, local broker): fine for the start-up read.
- **Never rely on `transaction.timeout.ms` as the moment a hung transaction ends.** The broker
  checks for expired transactions every
  `transaction.abort.timed.out.transaction.cleanup.interval.ms` (10 s by default), so a transaction
  can outlive its timeout by up to that interval; at 15 s past a 10 s timeout the commit still
  succeeded in two of three runs on Kafka 4.4. When the commit does fail the code is `Fenced` (fatal), the same as
  a fencing: the sink halts, its records were never visible. With the default 60 s timeout the
  bound would be about 70 s (inferred: the timeout plus the 10 s check interval; not measured).
- **An open transaction stalls every `read_committed` reader of its partition,** even for records
  other producers committed after it (0 of 5 records in 5 s), and releases them at once when it
  ends. A hung or slow owner is a stall for readers until the timeout above (or fencing) ends it;
  the docs should say so, with the transaction timeout as the knob.
- **Offsets are not dense on Redpanda** (control batches take offsets, here 1,3,4…): the sink and
  the docs must not assume consecutive offsets, only increasing ones.
- **Message size has two limits and both must be raised:** the producer's `message.max.bytes`
  (the client refuses at produce) and the topic's `max.message.bytes` (the broker refuses at
  delivery). Both fail with `MessageSizeTooLarge`; the sink maps it to a halt that names the
  event's size and both settings, not a retry. Same on all three brokers.
- **Compression works on all three, and the Debezium envelope with its schema compresses very
  well** (zstd 1.6%, gzip 2.7%, lz4 4.9% of the uncompressed log): the schema repeated in every
  event is most of the bytes. The numbers are for this payload; a schemaless event, or one with
  random content, will compress less. The values here are 3.2 kB each, twice the plan's
  estimate, because before and after both carry the column schema.

## K6 (2026-12-23, `compose.yaml`: Confluent Schema Registry 8.4.1, stored on Kafka 4.4.0)

The schema registry's BACKWARD compatibility answers for the schema changes a table's columns can
make, and whether rows `arrow-avro` 59 writes with Confluent framing are read by the registry's own
tools (the Kafka sink's Avro mode, M20d, DA-SINK-17).

```sh
cargo test --features k6 --test probe_k6 -- --nocapture --test-threads=1   # about 10 seconds; cmake on PATH (rdkafka)
```

Compatibility is asked as `POST /compatibility/subjects/<s>/versions/latest?verbose=true` after
`PUT /config/<s>` `{"compatibility":"BACKWARD"}`. The framing probe produces the 3 rows to `kafka-44`
(a transactional producer, `k6-<run>`, committed before the read) and decodes them with
`docker exec stream-capability-schema-registry-1 kafka-avro-console-consumer --bootstrap-server
kafka-44:19092 --from-beginning --max-messages 3 --property schema.registry.url=http://localhost:8081`.
Every subject is `k6-<run>-…`, deleted soft then permanent at the end (also on failure); the
registry was empty (`[]`, also with `deleted=true`) after the runs.

| Probe | Change (new schema against the latest version) | Registry's answer |
|---|---|---|
| K6a | v1 `id long, name ["null","string"]`; add `extra ["null","string"]` with default `null` | ✅ compatible |
| K6a | same v1; add `extra ["null","string"]` without a default | ✅ incompatible: `READER_FIELD_MISSING_DEFAULT_VALUE` |
| K6a | same v1; drop `name` | ✅ compatible |
| K6a | same v1; `id` long to int | ✅ incompatible: `TYPE_MISMATCH` (reader INT, writer LONG) |
| K6a | v1 `id int, s string`; `id` int to long | ✅ compatible |
| K6a | same v1; `s` string to int | ✅ incompatible: `TYPE_MISMATCH` (reader INT, writer STRING) |
| K6b | 3 non-null columns (`id` long, `name` string, `active` boolean), `arrow-avro`'s own schema registered (`{"fields":[…],"name":"topLevelRecord","type":"record"}`, id 4 on the second run), 3 rows encoded with `FingerprintStrategy::Id(id)` | ✅ each row starts `00 00 00 00 04` (magic, big-endian id); the console consumer exits 0 and prints `{"id":1,"name":"plain","active":true}`, `{"id":9223372036854775807,"name":"quote \" \\ ü→😀","active":false}`, `{"id":-3,"name":"","active":true}`: the batch's values, `i64::MAX` exact |

All six answers were the brief's expectations. The registry names the failing field and rule in
`messages` (with `verbose=true`).

### K6: what it means for M20d

- **For BACKWARD, a column added in the source must be a nullable Avro union with a default
  `null`** (`["null", T]`, `default: null`), written with `null` first. The same union without a
  default is refused. Not measured here: whether `arrow-avro`'s own schema for a nullable column
  carries `default: null` (this probe's three columns are non-null, and its schema for them has no
  defaults at all). M20d must check that, and add the defaults to the schema text it registers if
  they are missing.
- **A dropped column is compatible; a narrowed or retyped one is not** (`long` to `int`, `string`
  to `int`): that is an evolution the sink halts on or registers under a relaxed subject
  compatibility, by the plan's choice. A widened type (`int` to `long`) is compatible.
- **The registry's refusal is specific** (`READER_FIELD_MISSING_DEFAULT_VALUE`, `TYPE_MISMATCH`
  with the path): the halt message can quote it.
- **Confluent framing is exactly what `arrow-avro` writes** with `FingerprintStrategy::Id`; the
  registry's own consumer reads the rows, so the encoder is wire-compatible. The schema registered
  must be the one the encoder was built from (here arrow-avro's own `topLevelRecord`, a record
  named by arrow-avro, not by the table); the id comes from the register call (ids are global and
  not reused: 2 and 3 for the compatibility run, 4 for this one).
- The console consumer prints Avro `string` with JSON escapes (`😀` for 😀), so a
  comparison is of parsed JSON, not text.

## K7, the capture (2026-12-23, `compose.yaml`'s Debezium Connect 3.8.0.Final; test-infra's PostgreSQL 19 and MySQL 9.7)

Real Debezium output and our own source's change log, recorded on the same database changes and
checked in as the codec's golden files: `crates/data-avalanche-codec/tests/golden/debezium/`
(`pg`, `pg-keyed`, `mysql`). The README there says what the files hold and how to recapture
them; each directory's README lists that table's divergences and the values that vary per run. The `debezium` envelope (M20b Tasks 5 and 6) is tested against them by
`crates/data-avalanche-codec/tests/debezium_golden.rs`, which runs in the workspace's
`cargo test`.

```sh
docker compose -f compose.yaml up -d --wait                       # and test-infra's postgres-19, mysql-97
cargo test --features k7 --test probe_k7 k7_capture -- --nocapture --test-threads=1   # cmake on PATH (rdkafka)
cargo test -p data-avalanche-codec --test debezium_golden         # from the workspace root
```

Per server, before the workload:
- **Debezium:** two connectors on the fixture tables, `snapshot.mode=no_data`,
  `tombstones.on.delete=true`, the defaults otherwise. `k7-<srv>-json` uses `JsonConverter` with
  schemas on (topic prefix `k7pgj` / `k7myj`); `k7-<srv>-avro` uses Confluent's `AvroConverter`
  (`k7pga` / `k7mya`, subjects `<topic>-key` and `-value`). PostgreSQL: `plugin.name=pgoutput`, slot
  and publication `k7_pg_json` / `k7_pg_avro`, `publication.autocreate.mode=filtered`. MySQL:
  `database.server.id` 184071 / 184072, schema history topics `k7myj-history` / `k7mya-history`.
  Each connector is created stopped, its offsets cleared, then resumed, so an earlier run's
  offsets can't move its start. The workload waits until Debezium reads: PostgreSQL both slots
  active, MySQL two new binlog dumps in `performance_schema.processlist`.
- **Ours:** `PgConnector` (slot and publication `k7_pg_ours`) or `MySqlConnector` (GTID, server id
  184070) on a `sink.write_mode: changelog` pipeline: resolve, prepare, `open_stream` at the plan's
  position, as `source-pg/tests/pg/common.rs` does. Each table's events go into a `TableLog`,
  committed per transaction (the `Begin`'s identity, the `Commit`'s position) and flushed once
  every workload transaction has committed.

The workload is one transaction per statement: insert row 1 with Review Focus 2's edge values,
insert row 2 with every nullable column NULL, update row 1, delete row 2; on MySQL also a change
of row 1's key. On PostgreSQL also, on `k7_pg.keyed` (default identity, two `NOT NULL` non-key
columns, six wide columns TOASTed out of line, checked with `pg_column_toast_chunk_id`): an insert,
an update of `v` (the wide values unchanged), a change of the key, and a delete. Debezium's topics
are read once they hold the expected count and have stayed put for 3 s, the JSON topic's with
each message's headers.

| Server | Table | Our events | Debezium JSON / Avro messages | Tombstones |
|---|---|---|---|---|
| PostgreSQL 19 | `k7_pg.types` (`REPLICA IDENTITY FULL`) | 4 | 5 / 5 | 1 |
| PostgreSQL 19 | `k7_pg.keyed` (default identity, TOAST, `NOT NULL`, a key change) | 4 | 7 / 7 | 2 |
| MySQL 9.7 | `k7_my.types` (a key change) | 5 | 8 / 8 | 2 |

PostgreSQL has 8 events and 3 tombstones, and MySQL 5 and 2: the fixture was extended and
recaptured in Task 5's review. Debezium's messages are our log's events in the same order
(`golden_loads`), with two exceptions:
- a tombstone follows each delete;
- an update that changes the key is three messages (below).

- **An update that changes the key** (measured 2026-12-23, both connectors) is:
  - a `d` under the old key, its `before` the old row (PostgreSQL's default identity gives the key
    alone);
  - the old key's tombstone. The `d` and the tombstone both carry the header
    `__debezium.newkey`, the new key's JSON;
  - a `c` under the new key, with `__debezium.oldkey`.

  Every Debezium 3.8 message also carries four `__debezium.context.*` headers
  (`connectorLogicalName`, `connectorName`, `runId`, `taskId`).
- **A key-only before-image** (a default-identity delete, a key change's old row): Debezium
  writes the nullable columns as null. A `NOT NULL` column gets its type's fallback, `0` for the
  `int` and `[]` for the `int[]`, and Debezium's schema marks it `"optional": false`.
- **Unchanged TOAST, per type:** Debezium writes its placeholder `__debezium_unavailable_value`
  in the column type's own form:
  - as text in `text` and `jsonb`;
  - as its UTF-8 bytes in `bytea`;
  - as a one-element list in `text[]`;
  - as its 28 bytes as numbers in `int[]` and `bigint[]`.

  This is the same with `NOT NULL` (`a`) or without (`b`).

- **Avro decodes with `arrow-avro`** (Step 3): every golden key and value, Confluent-framed, decodes
  with the registry's writer schema (`SchemaStore` by id, `ReaderBuilder::build_decoder`). The
  `connect.*` properties, the `["null", Value]` unions and the named-type reference from `after`
  to `before`'s `Value` record are all accepted. `avro_golden_decodes` asserts the edge values
  as they come back: PostgreSQL's NaN, Infinity and -Infinity as `Float32` / `Float64`;
  `numeric(12,3)` and MySQL's `decimal(12,3)` as `Decimal128(12, 3)` (123456789.125, then
  -98765.432); `VariableScaleDecimal` as a struct of its `scale` (9) and its unscaled `Binary`;
  MySQL's `bigint unsigned` `u64::MAX` as `Int64` -1 and `time` as `Int64` -445506789012. Task 6
  can compare Arrow values, so the fallback wasn't needed.
- **Our types where Debezium's defaults differ** (for Task 5; D-M20b.3 asserts these rather than
  normalizing them): MySQL `bigint unsigned` (Debezium `int64`, `u64::MAX` as `-1`; ours
  `decimal(20,0)`), `tinyint(1)` (`int8` `1`; ours `Boolean`), `tinyint` (`int8`; ours `Int16`),
  `set` (`EnumSet` text `"a,b"`; ours a list); PostgreSQL's unconstrained `numeric`
  (`VariableScaleDecimal`; ours `Utf8`, `numeric_overflow_action: string`, not a decimal as
  D-M20b.3 assumed), and `jsonb`'s text (Debezium PostgreSQL's spaced form, ours compact). Every time column is precision 6, so `adaptive` mode's millisecond types
  don't appear.
- **Unchanged TOAST and a default-identity delete** (`pg-keyed`): Debezium writes `before: null` on
  the update and the placeholder for each unchanged column (above). The delete's `before` is the
  key alone, the nullable columns null and the `NOT NULL` ones their fallback.
- **PostgreSQL signals at every Relation message of a `REPLICA IDENTITY FULL` table**
  (`SchemaSignal` with the same columns); the probe checks the names and types are the resolved
  ones and goes on, as the worker's re-describe does.
- **The Avro capture's `source.name` and record namespaces are `k7pga` / `k7mya`**, the JSON
  capture's `k7pgj` / `k7myj`: each connector has its own topic prefix. `log.json`'s `source.name`
  is the JSON one; Task 6 uses the Avro prefix for the Avro comparison.
- **Cleanup runs on failure too**: the capture runs in its own task (a panic is caught), then the
  connectors are stopped, their offsets cleared and deleted, walsenders on `k7%` slots ended, the
  slots, publications, fixtures, `k7pg*` / `k7my*` topics and subjects dropped. Each step is
  tried whatever the one before did. The test then checks that no `k7%` slot or publication,
  `k7-<srv>-` connector, topic or subject is left, and fails with every error of the capture, the
  cleanup and the check. Nothing was left, after the failed runs while writing the probe as well,
  and after the two recaptures of Task 5's review (2026-12-23), each ending "no k7% slot,
  publication, connector, topic or subject left".
- **Partition 0 only**: `read_topic` checks from the metadata that the topic has one partition (the
  compose brokers' default `num.partitions` is 1).

## K7, the consumers (2026-12-23, `compose.yaml`'s Debezium Connect 3.8.0.Final and its JDBC sink; test-infra's PostgreSQL 19 and MySQL 9.7)

Debezium's own JDBC sink (`io.debezium.connector.jdbc.JdbcSinkConnector` 3.8.0.Final, in the
Connect image) rebuilds each server's `types` table from a topic the `debezium` envelope wrote, in
JSON and in Avro. Then, with our tombstones, the probe records what the sink does with them
(D-M20b.7).

```sh
cargo test --features k7 --test probe_k7 k7_jdbc_sink -- --nocapture --test-threads=1   # cmake on PATH (rdkafka)
```

Per server, `k7_jdbc_sink_rebuilds_from_our_topic`:
- **Our source** on the workload, as the capture runs it. PostgreSQL: `types` only (slot and
  publication `k7_pg_sink`), its four statements. MySQL: its five statements, the key change
  included, but row 1's `time` within a day (below). Then the source table holds the workload's
  end state, which is what each target must hold.
- **Four sink runs at once**, from that one log: JSON and Avro, tombstones off and on. Each run
  has its own `source.name` and topic, `k7ours{j,a}[t].<schema>.types`. Its messages go in one
  transaction of a transactional producer.
  - JSON: `debezium_json` with schemas, the sink's `JsonConverter` with `schemas.enable`.
  - Avro: `debezium_avro_schemas`' key and value schemas registered under the topic's `-key` and
    `-value` subjects, and the returned ids framed by `debezium_avro`. The sink uses Confluent's
    `AvroConverter`.
- **The sink:** `insert.mode=upsert`, `delete.enabled=true`, `primary.key.mode=record_key`,
  `schema.evolution=basic`, `consumer.override.isolation.level=read_committed`, and
  `collection.name.format=k7_target.k7_<srv>_<enc>[_t]` (a schema on test-infra's PostgreSQL that
  the probe creates).
- **The check**, every second, per run (each time from that run's own connector start):
  - the target's rows against the source table's, each column as text (binary as upper-case
    hex; PostgreSQL's sessions at UTC, MySQL's too);
  - the sink's consumer group (`connect-<connector>`) against the topic: its committed offset is
    the number of records once the sink has taken every record, the tombstones included. The
    high watermark is one further, past the transaction's commit marker, which a committed offset
    doesn't pass (measured: `4/5`, `5/6`);
  - the task's state.

  A run is **rebuilt** when the rows are equal and the topic's end is committed with the task
  running, and the task still runs 70 s later: one more commit interval, past the second commit,
  where MySQL's failures show. It **fails** when its task does, and the target's state then is
  recorded. It is **lost** when, past its end, the task leaves `RUNNING` without failing, or the
  target stops matching; the state and the target's rows are recorded. No run was. It **times
  out** after 200 s without its end, or after 270 s in all. "Landed" is when the target first
  holds the source's ids. Each connector is removed when its run ends.

| Server | Encoding | Tombstones | Outcome | Rows landed | Topic's end committed | Task still running at / failed at |
|---|---|---|---|---|---|---|
| PostgreSQL 19 | JSON | off | rebuilt, rows equal | 60.3 s | 60.5 s (4/4) | 131.2 s |
| PostgreSQL 19 | Avro | off | rebuilt, rows equal | 61.2 s | 61.4 s (4/4) | 132.4 s |
| PostgreSQL 19 | JSON | on (1) | rebuilt, rows equal | 60.3 s | 60.5 s (5/5, the tombstone taken) | 131.7 s |
| PostgreSQL 19 | Avro | on (1) | rebuilt, rows equal | 61.2 s | 61.4 s (5/5) | 132.4 s |
| MySQL 9.7 | JSON | off | rebuilt, rows equal | 60.1 s | 60.3 s (6/6) | 130.4 s |
| MySQL 9.7 | Avro | off | rebuilt, rows equal | 61.0 s | 61.1 s (6/6) | 132.2 s |
| MySQL 9.7 | JSON | on (2) | task failed: `NullPointerException: Cannot invoke "org.apache.kafka.connect.data.Struct.schema()" because "data" is null`; no table created | — | — | failed at 121.3 s |
| MySQL 9.7 | Avro | on (2) | task failed: the same; no table created | — | — | failed at 121.8 s |

The table is the full probe run's (the review's re-run, 2026-12-23). "Rows equal" allows only the
differences below, each asserted by name (`PG_KNOWN`, `MYSQL_KNOWN`). Each run must also meet each
of them: a stale entry fails the run. The run before it watched the same end with the wrong
offset (the high watermark), so it never ended. That made it a longer watch: PostgreSQL's
tombstone runs had committed past their tombstone (`5/6`, the watermark counted) and ran until
the 200 s deadline without failing. Four runs before those, while writing the probe, found the
differences and the negative `time` below. Every run gave the same tombstone outcomes.

- **The sink writes at Connect's offset commit**, about 60 s after its start
  (`offset.flush.interval.ms`, Connect's default), and commits the topic's end in the same
  round. A failure shows as the task's `FAILED` state at about 120 s, the second commit. At the
  first commit, Connect's log has the sink's `Failed to flush buffered records, skipping offset
  commit` (measured). Why the task fails one commit later isn't measured. Our inference: the
  flush's retries (`flush.max.retries`), then the next commit's attempt.
- **The key change:** MySQL's `UPDATE … SET id = 3` is our `d` under key 1, then `c` under key 3
  (the d + tombstone + c split, Task 5). The sink deleted row 1 and wrote row 3: the target holds
  row 3 alone, as the source does.
- **The columns the sink created** (`schema.evolution=basic`) are the same in both encodings:
  - PostgreSQL: `id integer`, `c_smallint smallint`, `c_bigint bigint`, `c_numeric numeric`,
    `c_numeric_any text` (our `Utf8`), `c_real real`, `c_double double precision`,
    `c_boolean boolean`, `c_text text`, `c_date date`, `c_time time`, `c_timestamp timestamp`,
    `c_timestamptz timestamptz`, `c_uuid uuid`, `c_jsonb json`, `c_bytea bytea`,
    `c_int_array int4[]`.
  - MySQL: `id integer`, `c_tinyint smallint` (our `int16`), `c_bool boolean` (our boolean),
    `c_ubigint numeric` (our `decimal(20,0)`: `u64::MAX` exact), `c_decimal numeric`,
    `c_float real`, `c_double double precision`, `c_varchar text`, `c_date date`, `c_time time`,
    `c_datetime timestamp`, `c_timestamp timestamptz`, `c_json json`, `c_blob bytea`,
    `c_enum text`, `c_set text[]` (our list), `c_bit bytea`, `c_year integer`.
- **The measured differences** (as text, source then target):
  - PostgreSQL, JSON only: `c_real` `-Infinity` → `0`, `c_double` `Infinity` → `0`.
    `JsonConverter` reads the string form of a non-finite float as 0. Debezium's JSON has the
    same form (golden-pinned), so Debezium's own JSON events land the same. Avro carries them.
  - Both servers: `jsonb`/`json` land as our compact text (`{"a":[1,2.5,null],"b":"x"}`), the
    same JSON, in the `json` column the sink creates, which keeps the text as written. That's
    D-M20b.3's fourth divergence. MySQL prints its own `json` spaced.
  - MySQL, both encodings: `c_bool` `1` → `true`, `c_double` `1.5e300` → `1.5e+300`,
    `c_timestamp` `2026-12-23 10:11:12.123456` → `… .123456+00` (each engine's text of the same
    value), and `c_set` `a,b` → `{a,b}`. Our log doesn't mark a set, so it's a list and the sink
    makes a `text[]` (D-M20b.3's seventh divergence).
- **MySQL's negative `time` can't go to PostgreSQL** (measured 2026-12-23, both encodings): the
  fixture's `-123:45:06.789012` is `MicroTime` -445506789012, as Debezium writes it too. The
  sink's task fails at its first commit with `java.time.DateTimeException: Invalid value for
  NanoOfDay (valid values 0 - 86399999999999): -445506789012000`. So the sink's MySQL workload
  sets row 1's `time` to `12:45:06.789012`. That's a limit of the sink's PostgreSQL `time`, not
  of the envelope.
- **Tombstones (D-M20b.7), measured, not as expected on PostgreSQL:**
  - On PostgreSQL the sink rebuilt `types` from our topic with tombstones, in both encodings. That
    is 5 messages, the tombstone last, after the delete of row 2. The sink committed past the
    tombstone, and its task still ran a commit interval later (and, in the run before, until
    200 s). D-M20b.7's planning measurement, on Debezium's own tombstones, failed.
  - On MySQL it failed, in both encodings, with D-M20b.7's error, and created no table. That's 8
    messages: the key change's `d` and tombstone of key 1 come before the `c` of key 3, then the
    delete of row 2 and its tombstone. Without tombstones, the same messages rebuilt the table.
  - **What differs, from the trace** (Connect's log): the NPE is in creating the missing table.
    The stack is `DefaultRecordWriter.write` → `resolveBatchByTable` → `tableFromRecord` →
    `checkAndApplyTableChangesIfNeeded` → `createTable` →
    `GeneralDatabaseDialect.getCreateTableStatement` → `JdbcKafkaSinkRecord.nonKeyFieldNames` →
    `KafkaDebeziumSinkRecord.getFilteredPayload`, which reads the value's struct, and it is null.
    The sink creates a table from the first record of the batch it writes. On MySQL that record
    is a tombstone; on PostgreSQL it isn't, the table is created, and the later tombstone is
    taken.
  - Why the tombstone comes first on MySQL isn't measured. Our inference: the default
    `buffer.mode=deduplication` keeps each key's last record in the order the keys first came.
    Key 1's last record is its tombstone (the key change) on MySQL, and its update on
    PostgreSQL. A table that already exists would then not hit this path.
  - Either way, a consumer that rebuilds with Debezium's JDBC sink needs `tombstones: false`, as
    with Debezium's own events. That's M20c's default to decide (D-M20b.7).
- **Our Avro through Confluent's converter:** the sink's `AvroConverter` read our framed datums by
  the ids the registry gave our schemas. It recovered the Connect types from our `connect.*`
  properties: the `Decimal`, the `io.debezium.time.*` types, `Uuid`, `Json` and `int16`. Every
  column landed the same as from JSON, the infinities aside.
- **Cleanup runs on failure too**, as the capture's: the sink connectors, the slot and
  publication, the `k7_pg` fixture and the `k7_target` schema, the `k7_my` database, the `k7ours*`
  topics and subjects, and the sinks' `connect-k7-*` consumer groups. Then the leftover check, now
  over every K7 name: `k7-` connectors, `k7` topics and subjects, `connect-k7-` groups,
  PostgreSQL's `k7%` slots, publications and schemas, and MySQL's `k7%` databases. Every run ended
  "no k7% slot, publication, schema, database, connector, topic, subject or consumer group left",
  the failed runs while writing the probe included.

### The Avro envelope's writer

`debezium_avro` writes its datums with `arrow-avro`'s `Encoder` (`AvroSoeFormat`,
`FingerprintStrategy::Id`: Confluent's `0x00` and big-endian id). Its writer schema is our schema's
text, set as the Arrow schema's `avro.schema`. The encoder takes the envelope's nested unions:
`["null", record]`, the named reference from `after` to `Value`, and `source.snapshot`'s
`[string, "null"]` with its default. So the binary encoding isn't hand-written. The datums are
built as Arrow arrays of the Avro types: `int` from `Int32` (a Connect `int16` too), `Decimal` from
`Decimal128`, and the zoned timestamp and the uuid as text. The codec's golden tests decode each
datum with our schema and Debezium's with the registry's, and compare them
(`avro_matches_debezium`).

## K12 (2026-12-24, `compose.yaml`'s Debezium Connect 3.8.0.Final with Confluent's `kafka-connect-protobuf-converter` 8.4.1, its registry 8.4.1; test-infra's PostgreSQL 19 and MySQL 9.7)

The probe's registry moved from 58081 to 58181: test-infra's own registry (M20d) holds 58081.
The capture is K7's workloads on `k12_*` tables, through one connector per server (`k12-pgp`,
`k12-myp`). Each uses the `ProtobufConverter` for key and value with
`optional.for.nullables=true`. K7's shared code moved to `tests/k7/ours.rs` (`start_ours`,
`read_ours`, which now takes a timeout). `tests/k7/sink.rs` builds again: M20c and M20d added
`table_in_key`, and it lacked it.

```sh
docker compose -f compose.yaml up -d --wait
cargo test --features k12 --test probe_k12 -- --nocapture --test-threads=1
```

| Test | What | Result |
|---|---|---|
| `k12_capture_postgresql` | `pg` and `pg-keyed`: Debezium's messages, the registry's `.proto` files and our log, written to the codec's golden dirs | ✅ pg 4 events, 5 messages (1 tombstone); pg-keyed 4 events, 7 messages (2 tombstones) |
| `k12_capture_mysql` | `mysql`, the same | ✅ 5 events, 8 messages (2 tombstones) |
| `k12_a_null_array_element_fails_the_converter` | `k12_pg.nulls`, an `int[]` holding `{1,NULL,3}` | ✅ the connector's task `FAILED` with a `NullPointerException` |

What the capture measured (the text and wire rules are in the golden README,
`crates/data-avalanche-codec/tests/golden/debezium-protobuf/README.md`):
- **The framing:** `0x00`, the 4-byte big-endian id, then the message indexes. `Key` and
  `Envelope` are their files' first messages, so `[0]` is one `0x00`. Then the message.
- **The names:** the package is the topic and the top messages `Key` and `Envelope`. `Value`,
  `Source` and `block` are nested in `Envelope`, and a struct inside `Value`
  (`VariableScaleDecimal`) is nested in `Value`.
- **Nulls:** without `optional.for.nullables` a null becomes its type's default (a null array,
  `[]`). With it, a nullable column is an `optional` field, but an array is still a `repeated`
  field, which has no presence: a NULL array stays absent and reads as `[]` (capture:
  `repeated int32 c_int_array = 17;`). A null array element fails the converter either way.
- **The registry** keys an id by the exact text: the same text gave the same id, and a changed
  text a new one. It took `(confluent.field_meta)` options without an import of `meta.proto`,
  and `decimal.proto`'s import without references.
- **The probe's broker creates the topics itself** (`kafka-44`, topic auto-creation): the
  connectors set no `topic.creation.*`.
- **Cleanup runs on failure too:** the connectors, slots, publications, the `k12_*` schemas and
  database, and the `k12` topics and subjects. Every run ended "no k12% … left".

### K12: what it means for M20e

- The writer is hand-written (D-M20e.3). It writes the text the converter would derive and the
  message bytes, and the golden tests decode both sides with `prost-reflect`. Those tests
  compare the text byte for byte, apart from the named divergences.
- A decimal's `precision` field is the value's digit count, not the column's.
- An array with a null element halts the table (D-M20e.2), where Debezium's connector fails.

## K13 (2026-12-25, `compose.yaml`'s Debezium Connect 3.8.0.Final with Confluent's Avro and Protobuf converters 8.4.1, its registry 8.4.1; test-infra's PostgreSQL 19 and MySQL 9.7)

K12's tables and workloads on `k13_*` tables, through three connectors per server, one per
converter (`k13-pgj`, `k13-pga`, `k13-pgp`; `k13-myj`, `k13-mya`, `k13-myp`; MySQL server ids
184091–184093, ours 184090). Each sets `transforms=unwrap`,
`transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState` and nothing else on the
transform, with `tombstones.on.delete=true` (the default). Our source runs a changelog pipeline,
as in K7, and its log is the golden files' `log.arrow`.

```sh
docker compose -f compose.yaml up -d --wait
cargo test --features k13 --test probe_k13 -- --nocapture --test-threads=1
```

| Test | What | Result |
|---|---|---|
| `k13_capture_postgresql` | `pg` and `pg-keyed`: each converter's messages (and the JSON ones' headers), the registry's schemas and our log, written to the codec's golden dirs | ✅ pg 4 events; JSON 4 messages (0 tombstones), Avro 4 (1), Protobuf 4 (1). pg-keyed 4 events; JSON 5 (0), Avro 5 (2), Protobuf 5 (2) |
| `k13_capture_mysql` | `mysql`, the same | ✅ 5 events; JSON 6 (0), Avro 6 (2), Protobuf 6 (2) |

Both passed in 41.0 s; every run ended "no k13% … left".

What the capture measured (the details are in the golden README,
`crates/data-avalanche-codec/tests/golden/debezium-unwrap/README.md`):
- **One message per row change.** The transform drops the delete event and keeps its tombstone,
  so a delete is one message, and a key change two: the old key's delete, then the new key's row.
- **The value is the row.** JSON: a required struct `<topic>.Value`. Avro: a record `Value` in
  namespace `<topic>`, no `null` union. Protobuf: `message Value` in package `<topic>`, message
  index `[0]`. The key is the envelope's `Key`.
- **JSON's delete isn't a tombstone.** `JsonConverter` writes the transform's null value with
  its schema, `{"schema":{…},"payload":null}`, a non-null message that compaction keeps. Avro's
  and Protobuf's deletes are null values.
- **TOAST:** an unchanged TOASTed column carries `__debezium_unavailable_value`, as in the
  envelope (a numeric array holds its bytes as elements).
- **Headers:** `__debezium.newkey` on the old key's delete, `__debezium.oldkey` on the new key's
  row, and the `__debezium.context.*` headers on every message.

### K13: what it means for M20f

- The upsert writers (`upsert_json`, `upsert_avro`, `upsert_protobuf`) build the value from the
  envelope's `Value` schema as a required struct, and the golden tests match Debezium's messages
  in all three formats, apart from the envelope's divergences (D-M20b.3).
- Ours writes a tombstone for a delete in JSON too (D-M20f.1): our upsert topics compact the same
  whatever the format. A consumer of Debezium's JSON that tells a delete by its null payload
  sees a null value instead.
- An unchanged TOASTed cell is Debezium's placeholder (D-M20f.3).
- We write no headers: a consumer relying on `__debezium.oldkey` doesn't get it.

## K8 (2026-12-26, macOS x86_64, `compose.yaml`: Kafka 4.4.0, Kafka 3.9.2, Redpanda v26.3.2)

What the Kafka source's consumer rests on (M21b, DA-SRC-43), with `rdkafka` 0.40.0 (librdkafka
2.16.0). Each consumer is the source's: a `group.id` it never joins (manual `assign`, never
`subscribe`), `enable.auto.commit=false`, `enable.auto.offset.store=false`,
`auto.offset.reset=error`, `isolation.level=read_committed`. Every topic is the probe's own and
deleted after it.

```sh
docker compose -f compose.yaml up -d --wait
cargo test --features kafka --test probe_k8 -- --nocapture --test-threads=1   # about 3 minutes
```

| Probe | What | Kafka 4.4.0 | Kafka 3.9.2 | Redpanda v26.3.2 |
|---|---|---|---|---|
| k8a group | `assign` with no `group.id` | ❌ `Subscription error: Local: Unknown group`: a group is needed even for a manual assignment | the same | the same |
| k8a assign | 3 partitions, each with two committed transactions of 5 records (offsets 0–4, the marker 5, 6–10, the marker 11), assigned at stored offsets 0, 5 and 7 | ✅ p0 reads from 0 (10 records), p1 from 6 (5), p2 from 7 (3), no error; positions after 12/12/10 (past each transaction's marker); p0's high watermark 12 | ✅ the same | ✅ the same records; the transactional offsets start at 1 (p0 first 1), positions 14/14/10, high watermark 14 |
| k8a resume | p0 resumed at 5 (the first transaction's last message + 1), and at 11 (the last message's + 1) | ✅ at 5 the next message is 6 (`v5`; the marker skipped); at 11 nothing, position 12 | ✅ the same | ✅ at 5 the message 5 (`v4`); at 13 nothing, position 14 |
| k8a commit | commit p0 = 3 to the never-joined group, read it back | ✅ `Ok`; `committed()` p0 3, p1 and p2 `Invalid` | ✅ the same | ✅ the same |
| k8b | `delete_records` up to 5 (log 5..10), then a consumer at stored 2, 10, 15 | ✅ 2: `AutoOffsetReset (Local: No offset to automatically reset to)`, position `Invalid`; 10 (the end): no message, no error; 15: `AutoOffsetReset`; `Offset::Beginning` reads from 5 | ✅ the same | ✅ the same |
| k8c reading | 10 records, a consumer reading from offset 4 (6 read); the topic deleted under it, created again with 3 records | ✅ while gone: no message, no error; after: `AutoOffsetReset`; watermarks (0, 3); cluster id unchanged; the metadata shows the topic as before (no topic id in the safe API) | ✅ the same | ✅ the same (re-created after 102 ms) |
| k8c restart | a new consumer at a stored offset 10 (past the new log), then 1 (inside it) | ✅ 10: `AutoOffsetReset`; 1: reads `new1`, `new2`, the new topic's, **silently** | ✅ the same | ✅ the same |
| k8d | 2 partitions → 4 under an assigned consumer | ✅ the metadata shows 4 after 376 ms (`fetch_metadata`); no message of the new ones until `incremental_assign`, then `p2`, `p3` at offset 0; the producer that sent was created after the change (an older one's metadata lags) | ✅ 360 ms; the same | ✅ 388 ms; the same |
| k8e | 3 records committed (offsets 0–2, the marker 3), then 5 sent in a transaction left open (4–8); a `read_committed` consumer from the start, then the commit | ✅ `fetch_watermarks` gives (0, **4**): the last stable offset, not the high watermark; read 0, 1, 2 while open, position 4; then 4–8 after the commit; statistics while open `lo 0, hi 9, ls 4`, `consumer_lag` -1; after `hi 10, ls 10` | ✅ the same | ✅ (0, 5); 1–3 while open, then 6–10; `hi 11, ls 5`; after `12, 12` |
| k8f | the cluster id, two clients | ✅ `5L6g3nShT-eMCtK--X86sw` | ✅ `5L6g3nShT-eMCtK--X86sw`, the **same id** (the `apache/kafka` image's default `CLUSTER_ID`) | ✅ `redpanda.<uuid>` |
| k8g | the message at the stored offset − 1 (the last read) read again; then the topic deleted and created again with 20 records | ✅ the same `(offset 9, timestamp)`; after: offset 9 with another timestamp (about 1 s later) | ✅ the same | ✅ offset 13, the same; after: another timestamp |

### K8: what it means for the Kafka source (M21b)

- **A group is required, and never joined.** The source sets `group.id` (`source.kafka.group_id`,
  default `data-avalanche.<pipeline id>`) because librdkafka refuses `assign` without one. The
  group is written only when `commit_offsets` is on, so lag tools see the progress: the commit
  to a group the consumer never joined works (k8a).
- **A position is each partition's next offset** (the last message's + 1). A resumed consumer
  reads the next message and skips the transaction markers; its own `position()` can run past
  the last message's + 1 (the marker), so a replay that ends at an offset checks the consumer's
  position, not only the messages it got.
- **A lost position is an error, never a jump** (k8b): `auto.offset.reset=error` reports a stored
  offset below the log's start or past its end as `AutoOffsetReset`. The start checks each
  stored offset against the watermarks first (`KAFKA_OFFSET_OUT_OF_RANGE`, or
  `offset_reset_action: re_snapshot`).
- **A topic created again isn't detected by the offsets** (k8c): a stored offset inside the new
  log reads it silently, the cluster id doesn't change, and topic ids aren't in `rdkafka`'s safe
  API (only through raw FFI, which the workspace forbids). Hence the **fingerprint** (k8g): the
  position keeps the last message's timestamp per partition, and a start reads that message
  again. Another timestamp, or no message, is `KAFKA_SOURCE_CHANGED`. Where the message is gone
  (compacted, or below the log's start) the start can't tell, and warns.
- **A cluster id isn't unique** (k8f): two default `apache/kafka` deployments report the same
  id, so it identifies a cluster only as a second check beside the fingerprint.
- **Partitions added are the source's to find** (k8d): a manually assigned consumer is told of
  none. The stream reads the metadata at each heartbeat and assigns a new partition from its
  start.
- **A read_committed client's watermarks end at the last stable offset** (k8e): the end a replay
  reads to stops before an open transaction, and the statistics give both ends (`hi_offset`,
  `ls_offset`), which the source's detail shows. librdkafka's own `consumer_lag` is -1 for an
  assigned consumer with no committed offset, so the source computes the lag itself.
