# stream-capability: probes for 1.3.0's changelog path

Companion to `delta-capability/`, `source-capability/` and the others. It measures what the
changelog path and the serialization crate planned for 1.3.0 rest on
(`doc/research/Sources_and_Sinks_Expansion.md` §3.2, §4, §11):
- **K9:** a source replays a transaction's changes in the same order;
- **O2:** the writers carry every Arrow type the pipeline builds;
- **K11:** whether a frontier the stream has passed can equal the identity of a PostgreSQL
  transaction not yet delivered (DA-SINK-20, DA-SINK-21; the guard's "landed" rule, S-M19a.3).

The probe code is behind features and off by default, so a plain `cargo test` here is instant and
green. The arrow line is the workspace's (59).

```sh
cargo test --features o2 --test probe_o2 -- --nocapture                        # hermetic
# K9 needs test-infra's postgres-19, mysql-97 and mariadb-123:
docker compose -f ../../test-infra/compose.yaml up -d --wait postgres-19 mysql-97 mariadb-123
cargo test --features k9 --test probe_k9_pg    -- --nocapture --test-threads=1
cargo test --features k9 --test probe_k9_mysql -- --nocapture --test-threads=1
cargo test --features k9 --test probe_k11_pg   -- --nocapture --test-threads=1   # postgres-19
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
