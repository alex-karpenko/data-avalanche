# K7 golden: MySQL 9.7, `k7_my.types`

Debezium 3.8.0.Final's MySQL connector and our `MySqlConnector` (GTID mode), on the same changes
to `k7_my.types` (primary key `id int`; a column of each type the fixture lists). Captured
2026-12-23 by probe K7, in the same run as `pg` and `pg-keyed`; the workload's session runs at
UTC.

The workload, one transaction per statement:
1. insert row 1 with the edge values: `bigint unsigned` `u64::MAX`, `time(6)` -123:45:06.789012
   (below zero and past a day), `tinyint` -128, a `varchar` with a non-BMP character, a `blob`
   with a zero byte, `bit(5)` 10101;
2. insert row 2 with every nullable column NULL;
3. update row 1: `c_varchar` and `c_decimal` negative (-98765.432);
4. delete row 2.

4 events and 1 tombstone. The binlog's full row image gives the update and the delete their whole
before-image.

What the capture shows that the envelope must meet or diverge from (D-M20b.3):
- `c_ubigint`: Debezium's default writes `int64`, so `u64::MAX` is `-1`. Ours is `decimal(20,0)`
  (the kept value: a divergence);
- `c_bool` (`tinyint(1)`): Debezium writes `int8` `1`. Ours is `Boolean`;
- `c_tinyint`: Debezium writes `int8`. Ours is `Int16`;
- `c_set`: Debezium writes `io.debezium.data.EnumSet`, the text `"a,b"`. Ours is a list of strings;
- `c_time`: `MicroTime` -445506789012; `c_datetime` `MicroTimestamp`; `c_timestamp`
  `ZonedTimestamp` (`…Z`); `c_json` `io.debezium.data.Json` (MySQL's text, compact); `c_bit`
  `io.debezium.data.Bits` bytes; `c_year` `io.debezium.time.Year`; `c_enum`
  `io.debezium.data.Enum`. Every time column is precision 6, so `adaptive` mode's millisecond
  types don't appear.

## The files

| File | What it is |
|---|---|
| `log.arrow` | Our source's change log of the table: the `TableChangeLog`'s event batches, as an Arrow IPC file with the log's schema (the source columns, the lineage columns, `__data_avalanche_before`, then any unchanged masks) |
| `log.json` | The rest of the `TableChangeLog`: `table`, `identifier`, `required` (the source columns that are not null in the upsert schema, so the loader rebuilds it from the events' schema), `position` (`start`, `end`, `last_change`) and `txns`, positions as tagged text (`SourcePosition::to_tagged`); and `source`, Debezium's facts the log doesn't carry (`connector`, `name`, `server_id`, `binlog_base`), taken from the JSON capture's first message |
| `json.jsonl` | Debezium's messages from the `JsonConverter` connector (schemas on), in topic order, one `{"key":…,"value":…}` line each. The key and value are Kafka's bytes spliced in unchanged, so field order and number forms are Debezium's. A tombstone's value is `null` |
| `avro-schemas.json` | The registry's `-key` and `-value` subjects of the Avro topic, as the registry holds them: `{"key": {"id", "schema"}, "value": {"id", "schema"}}`, the schema as text |
| `avro.jsonl` | Debezium's messages from the `AvroConverter` connector, in topic order: the framed bytes (`0x00`, the 4-byte big-endian schema id, the datum), base64, one `{"key":…,"value":…}` line each; `null` for a tombstone's value |

`tests/debezium_golden.rs` loads a directory with `golden("<dir>")`.

## Values that vary per run

Recapturing changes these, and only these; the comparisons normalize them (D-M20b.9) or take
them from the golden's own side:

- the envelope's `ts_ms`, `ts_us`, `ts_ns` (Debezium's processing time);
- `source`: `ts_ms`, `ts_us`, `ts_ns` (the commit time), `gtid`, `file`, `pos`, `thread`
  (`server_id` is the server's, 1 on test-infra's `mysql-97`);
- in the Avro files, the schema ids (`avro-schemas.json`'s `id` and bytes 1–4 of every message)
  and the datum bytes of the fields above;
- in our log: `_ts`, `_lsn`, `_seq`, every position in `log.json` and `source.binlog_base` only
  if the server's binlog base name changes.

## Recapture

The capture is probe K7's (`prototypes/stream-capability/tests/probe_k7.rs`, README "K7, the
capture"). With the probe compose up and test-infra's `postgres-19` and `mysql-97` running:

```sh
cd prototypes/stream-capability
docker compose -f compose.yaml up -d --wait
PATH=/opt/local/bin:$PATH cargo test --features k7 --test probe_k7 k7_capture -- --nocapture --test-threads=1
```

It rewrites all three directories (`pg`, `pg-keyed`, `mysql`) in one run. Then
`cargo test -p data-avalanche-codec --test debezium_golden` checks them.
