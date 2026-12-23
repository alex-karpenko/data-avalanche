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
