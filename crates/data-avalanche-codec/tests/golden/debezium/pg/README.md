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
- `c_jsonb`: `io.debezium.data.Json`, PostgreSQL's own text of the `jsonb`, with spaces:
  `{"a": [1, 2.5, null], "b": "x"}`. Ours, in `log.arrow`, is compact:
  `{"a":[1,2.5,null],"b":"x"}`. The envelope writes ours, so a comparison of the text differs;
- `c_int_array`: `[1,null,3]`; `c_time` `MicroTime`; `c_timestamp` `MicroTimestamp`;
  `c_timestamptz` `ZonedTimestamp` in UTC (`…Z`); `c_uuid` `io.debezium.data.Uuid`.

## Values that vary per run

Recapturing changes these, and only these. The comparisons normalize them (D-M20b.9) or take
them from the golden's own side:
- the envelope's `ts_ms`, `ts_us`, `ts_ns` (Debezium's processing time);
- `source`: `ts_ms`, `ts_us`, `ts_ns` (the commit time), `lsn`, `sequence`, `txId`;
- the header `__debezium.context.runId` (every message carries Debezium's four
  `__debezium.context.*` headers);
- in the Avro files, the schema ids (`avro-schemas.json`'s `id` and bytes 1–4 of every message)
  and the datum bytes of the fields above;
- in our log: `_ts`, `_lsn`, `_seq` and every position in `log.json`.

The files and how to recapture them: `../README.md`.
