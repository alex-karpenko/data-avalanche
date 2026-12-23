# K7 golden: PostgreSQL 19, `k7_pg.keyed`

Debezium 3.8.0.Final's PostgreSQL connector (pgoutput) and our `PgConnector`, on the same changes
to `k7_pg.keyed` (`id int` primary key, `v text`, `t text`), whose replica identity is the
default. `t` is stored out of line and uncompressed (`SET STORAGE EXTERNAL`), so its 10 kB value
is TOASTed. Captured 2026-12-23 by probe K7, in the same run as `pg` and `mysql`.

The workload, one transaction per statement: insert `(1, 'a', repeat('t', 10000))`, update `v`
to `'b'` (`t` unchanged), delete row 1. 3 events and 1 tombstone.

What the capture shows (Review Focus 3, D-M20b.4):
- the update has `before: null` (the default identity sends no old tuple) and `t` is Debezium's
  placeholder `"__debezium_unavailable_value"`. Ours: `t` unchanged (an unchanged mask);
- the delete's `before` is the key alone, the other columns null; our before-image is the key,
  the rest NULL.

## Values that vary per run

Recapturing changes these, and only these. The comparisons normalize them (D-M20b.9) or take
them from the golden's own side:
- the envelope's `ts_ms`, `ts_us`, `ts_ns` (Debezium's processing time);
- `source`: `ts_ms`, `ts_us`, `ts_ns` (the commit time), `lsn`, `sequence`, `txId`;
- in the Avro files, the schema ids (`avro-schemas.json`'s `id` and bytes 1–4 of every message)
  and the datum bytes of the fields above;
- in our log: `_ts`, `_lsn`, `_seq` and every position in `log.json`.

The files and how to recapture them: `../README.md`.
