# stream-capability: probes for 1.3.0's changelog path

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

## K1, K2 (2026-12-23, macOS arm64, `compose.yaml`: Kafka 4.4.0, Kafka 3.9.2, Redpanda v26.3.2)

Transactions and producer fencing, measured with `rdkafka` 0.40.0 (librdkafka 2.16.0), for the Kafka
sink's commit protocol (M20c, DA-SINK-17). The compose also holds the registry (8.4.1) and
Debezium Connect (3.8.0.Final) that later probes use; it has its own project name, so it doesn't
touch `test-infra/`.

```sh
docker compose -f compose.yaml up -d --wait     # kafka-44 :59244, kafka-39 :59239, redpanda :59226,
                                                # schema-registry :58081, connect :58083
cargo test --features kafka --test probe_k1_k2 -- --nocapture --test-threads=1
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
