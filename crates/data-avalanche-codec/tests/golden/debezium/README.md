# K7 golden files: Debezium 3.8 and our source on the same changes

Probe K7's capture (`prototypes/stream-capability/tests/probe_k7.rs`, its README "K7, the
capture"): Debezium 3.8.0.Final's messages, in JSON and in Avro, and our own source's change
log, recorded on the same database changes. The three directories come from one run on
2026-12-23:

| Directory | Table | Our events | Debezium messages (each encoding) | Tombstones |
|---|---|---|---|---|
| `pg` | PostgreSQL 19 `k7_pg.types` (`REPLICA IDENTITY FULL`) | 4 | 5 | 1 |
| `pg-keyed` | PostgreSQL 19 `k7_pg.keyed` (default identity, TOAST, `NOT NULL` columns, a key change) | 4 | 7 | 2 |
| `mysql` | MySQL 9.7 `k7_my.types` (a key change) | 5 | 8 | 2 |

Debezium writes an update that changes the key as three messages: a delete, its tombstone, and
a create.

Each directory's README holds that table's workload, what the capture shows that the envelope
must meet or diverge from, and the values that vary per run. `tests/debezium_golden.rs` loads a
directory with `golden("<dir>")` and checks that the files are whole. Then it compares the
envelope against them, per directory:
- `debezium_json`'s messages against `json.jsonl`;
- `debezium_avro_schemas` against `avro-schemas.json`;
- `debezium_avro`'s datums, decoded with our schemas, against `avro.jsonl`'s, decoded with the
  registry's.

## The files

| File | What it is |
|---|---|
| `log.arrow` | Our source's change log of the table: the `TableChangeLog`'s event batches, as an Arrow IPC file with the log's schema (the source columns, the lineage columns, `__data_avalanche_before`, then any unchanged masks) |
| `log.json` | The rest of the `TableChangeLog`: `table`, `identifier`, `required` (the source columns that are not null in the upsert schema, so the loader rebuilds it from the events' schema), `position` (`start`, `end`, `last_change`) and `txns`, positions as tagged text (`SourcePosition::to_tagged`); and `source`, Debezium's facts the log doesn't carry (`connector`, `name`, `server_id`, `binlog_base`), taken from the JSON capture's first message |
| `json.jsonl` | Debezium's messages from the `JsonConverter` connector (schemas on), in topic order, one `{"key":…,"value":…}` line each. The key and value are Kafka's bytes spliced in unchanged, so field order and number forms are Debezium's. A tombstone's value is `null`. A message with headers also has `"headers"`: each header's name and its value as text. Every Debezium 3.8 message has some. Only the JSON topic's headers are recorded |
| `avro-schemas.json` | The registry's `-key` and `-value` subjects of the Avro topic, as the registry holds them: `{"key": {"id", "schema"}, "value": {"id", "schema"}}`, the schema as text |
| `avro.jsonl` | Debezium's messages from the `AvroConverter` connector, in topic order: the framed bytes (`0x00`, the 4-byte big-endian schema id, the datum), base64, one `{"key":…,"value":…}` line each; `null` for a tombstone's value |

Only the file keeps Debezium's field order. `Golden.json` holds parsed `serde_json::Value`s, and
the codec's `serde_json` has no `preserve_order`, so their objects are ordered by key. A test of
field order must read `json.jsonl`'s text.

`log.json`'s `source.name` is the JSON connector's (`k7pgj`, `k7myj`). The Avro capture's
`source.name` and record namespaces are `k7pga` and `k7mya`: each connector has its own topic
prefix.

## Recapture

Recapture with the probe compose up and test-infra's `postgres-19` and `mysql-97` running.
`rdkafka`'s build needs `cmake` on `PATH`:

```sh
cd prototypes/stream-capability
docker compose -f compose.yaml up -d --wait
cargo test --features k7 --test probe_k7 k7_capture -- --nocapture --test-threads=1
```

That rewrites the data files of all three directories in one run. The READMEs are written by
hand. Then `cargo test -p data-avalanche-codec --test debezium_golden` checks them.
