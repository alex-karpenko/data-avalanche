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
4. change row 1's key (`SET id = 3`);
5. delete row 2.

5 events. Debezium writes 8 messages, 2 of them tombstones: the key change becomes a `d` under
the old key, then its tombstone (both with the header `__debezium.newkey: {"id":3}`), then a `c`
under the new key (with `__debezium.oldkey: {"id":1}`). It does the same as on PostgreSQL, with
the whole old row in the `d`'s `before`. Every message also carries Debezium's four
`__debezium.context.*` headers. The binlog's full row image gives the updates and the delete
their whole before-image.

What the capture shows that the envelope must meet or diverge from (D-M20b.3):
- `c_ubigint`: Debezium's default writes `int64`, so `u64::MAX` is `-1`. Ours is `decimal(20,0)`
  (the kept value: a divergence);
- `c_bool` (`tinyint(1)`): Debezium writes `int8` `1`. Ours is `Boolean`;
- `c_tinyint`: Debezium writes `int8`. Ours is `Int16`;
- `c_set`: Debezium writes `io.debezium.data.EnumSet`, the text `"a,b"`. Ours is a list of strings;
- `c_time`: `MicroTime` -445506789012. Ours is the same microseconds as a `Time64(µs)`, which
  is outside Arrow's valid `Time64` range (arrow's display of the value errors), so the envelope
  must take the raw `i64`, not a formatted time;
- `c_datetime` `MicroTimestamp`; `c_timestamp` `ZonedTimestamp` (`…Z`); `c_json`
  `io.debezium.data.Json` (MySQL's text, compact); `c_bit` `io.debezium.data.Bits` bytes; `c_year`
  `io.debezium.time.Year`; `c_enum` `io.debezium.data.Enum`. Every time column is precision 6,
  so `adaptive` mode's millisecond types don't appear.

## Values that vary per run

Recapturing changes these, and only these. The comparisons normalize them (D-M20b.9) or take
them from the golden's own side:
- the envelope's `ts_ms`, `ts_us`, `ts_ns` (Debezium's processing time);
- `source`: `ts_ms`, `ts_us`, `ts_ns` (the commit time), `gtid`, `file`, `pos`, `thread`
  (`server_id` is the server's own, 1 on test-infra's `mysql-97`);
- the header `__debezium.context.runId`;
- in the Avro files, the schema ids (`avro-schemas.json`'s `id` and bytes 1–4 of every message)
  and the datum bytes of the fields above;
- in our log: `_ts`, `_lsn`, `_seq` and every position in `log.json`; `source.binlog_base` only if
  the server's binlog base name changes.

The files and how to recapture them: `../README.md`.
