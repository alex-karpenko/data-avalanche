# K7 golden: PostgreSQL 19, `k7_pg.types`

Debezium 3.8.0.Final's PostgreSQL connector (pgoutput) and our `PgConnector`, on the same changes
to `k7_pg.types` (`REPLICA IDENTITY FULL`, primary key `id int`; a column of each type the
fixture lists). Captured 2026-12-23 by probe K7, in the same run as `pg-keyed` and `mysql`.

The workload, one transaction per statement:
1. insert row 1 with the edge values: `real` NaN, `double precision` Infinity, a negative
   unconstrained `numeric` (-12345678901234567.123456789), `smallint` -32768, `bigint`
   `i64::MAX`, `time` 23:59:59.999999, a `timestamptz` at +02, an `int[]` `{1,NULL,3}`;
2. insert row 2 with every nullable column NULL;
3. update row 1: `c_text`, `c_numeric` negative (-98765.432: two's complement bytes) and `c_real`
   to -Infinity;
4. delete row 2.

4 events and 1 tombstone. With `REPLICA IDENTITY FULL` the update and the delete carry the whole
before-image.

What the capture shows that the envelope must meet or diverge from (D-M20b.3):
- `c_real` and `c_double`: the strings `"NaN"`, `"Infinity"`, `"-Infinity"` in JSON; Avro
  `float`/`double`;
- `c_numeric`: `org.apache.kafka.connect.data.Decimal`, base64 two's complement
  (`"+hz1iA=="` for -98765.432);
- `c_numeric_any`: Debezium's `io.debezium.data.VariableScaleDecimal` (`{scale, value}`). Ours is
  `Utf8` (our type for an unconstrained `numeric`, `numeric_overflow_action` `string`), so the
  envelope writes a string there;
- `c_int_array`: `[1,null,3]`; `c_time` `MicroTime`; `c_timestamp` `MicroTimestamp`;
  `c_timestamptz` `ZonedTimestamp` in UTC (`…Z`); `c_uuid` `io.debezium.data.Uuid`; `c_jsonb`
  `io.debezium.data.Json` (PostgreSQL's text of the `jsonb`).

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
- `source`: `ts_ms`, `ts_us`, `ts_ns` (the commit time), `lsn`, `sequence`, `txId`;
- in the Avro files, the schema ids (`avro-schemas.json`'s `id` and bytes 1–4 of every message)
  and the datum bytes of the fields above;
- in our log: `_ts`, `_lsn`, `_seq` and every position in `log.json`.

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
