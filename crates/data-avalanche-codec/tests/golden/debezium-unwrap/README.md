# K13 golden files: Debezium 3.8's unwrapped records, and our source, on the same changes

Probe K13's capture (`prototypes/stream-capability/tests/probe_k13.rs`, its README "K13"):
Debezium 3.8.0.Final with its `ExtractNewRecordState` transform at its defaults (D-M20f.1),
through `JsonConverter`, Confluent's `AvroConverter` 8.4.1 and its `ProtobufConverter` 8.4.1
(`optional.for.nullables=true`), and our own source's change log, recorded on the same database
changes. The workloads are K12's (`../debezium-protobuf/`) on `k13_*` tables. The three
directories come from one run on 2026-12-25:

| Directory | Table | Our events | Messages (each format) | Deletes |
|---|---|---|---|---|
| `pg` | PostgreSQL 19 `k13_pg.types` (`REPLICA IDENTITY FULL`) | 4 | 4: c, c, u, delete | 1 |
| `pg-keyed` | PostgreSQL 19 `k13_pg.keyed` (default identity, TOAST, `NOT NULL` columns, a key change) | 4 | 5: c, u, the old key's delete, c, delete | 2 |
| `mysql` | MySQL 9.7 `k13_my.types` (a key change) | 5 | 6: c, c, u, the old key's delete, c, delete | 2 |

The transform drops Debezium's delete event and keeps its tombstone, so a delete is one message
and an update that changes the key two: the old key's delete, then the new key's row.

`tests/debezium_upsert_golden.rs` turns each event of the log into its own `TableChangeSet` (a
delete the key's delete, a key-changing update the old key's delete and the new key's upsert,
the masks from the event's `__data_avalanche_unchanged:<col>` columns), so each Debezium message
is one of ours. It checks, per directory:
- the message count in each format, and that our tombstones are where Debezium's deletes are
  (its JSON value with a null payload, its Avro and Protobuf tombstones);
- JSON (`json_upserts_match_debezium`): each key equal to Debezium's; each row's schema and
  payload equal but for the divergences, asserted field by field; the value schema a required
  struct `<topic>.Value`;
- Avro (`avro_schemas_match_debezium`, `avro_upserts_match_debezium`): the key schema equal to
  the registry's, the value schema too but for the divergences' fields; the framed schema ids;
  the keys and the rows, decoded with each side's own schema, equal but for the divergences;
- Protobuf (`protobuf_schemas_match_debezium`, `protobuf_upserts_match_debezium`): the same,
  with the `.proto` texts (`protox` compiles them, `prost-reflect` decodes); the key's bytes past
  the framing are Debezium's own.

In each format every divergence must meet a value in at least one row.

## The files

| File | What it is |
|---|---|
| `log.arrow`, `log.json` | Our source's change log, as in `../debezium/README.md`. `source.name` is the JSON connector's (`k13pgj`, `k13myj`); the Avro and Protobuf connectors' prefixes end in `a` and `p` |
| `json.jsonl` | Debezium's JSON messages in topic order, one `{"key":…,"value":…,"headers":…}` line each |
| `avro.jsonl`, `protobuf.jsonl` | Debezium's Avro and Protobuf messages: the framed bytes, base64, one `{"key":…,"value":…}` line each; `null` for a tombstone's value |
| `avro-schemas.json`, `protobuf-schemas.json` | The registry's `-key` and `-value` subjects: `{"key": {"id", "schema"}, "value": {"id", "schema"}}` |

## What the capture shows

- **The value is the row alone.** JSON: a struct `<topic>.Value`, `optional: false`, its fields
  the envelope's `after` image's. Avro: a record `Value` in namespace `<topic>`, not a union with
  `null`. Protobuf: a top-level `message Value` in package `<topic>`, its fields at a two-space
  indent, framed with message index `[0]`. The key is the envelope's `Key`, unchanged.
- **A JSON delete isn't a tombstone.** Debezium's JSON delete is the value's schema with a null
  payload (`{"schema":{…"name":"<topic>.Value"…},"payload":null}`), a message a compacted topic
  keeps. Its Avro and Protobuf deletes are real tombstones (a null value). Ours is a tombstone in
  all three: compaction drops the key whatever the format (the one new divergence, D-M20f.1).
- **TOAST.** `pg-keyed`'s update leaves its TOASTed columns unchanged (default identity), and
  Debezium writes its placeholder in them: `__debezium_unavailable_value` for text and `jsonb`,
  its bytes for `bytea`, a one-element list of it for a `text[]`, and its bytes as the elements of
  a numeric array: `int[]` (`a`) and `bigint[]` (`b`) hold `[95, 95, 100, …]`. The new key's
  row after the key change carries the same placeholders. Ours is the same (D-M20f.3), as in the
  envelope.
- **Headers.** On a key change the old key's delete carries `__debezium.newkey` and the new
  key's row `__debezium.oldkey`; every message carries the `__debezium.context.*` headers. We
  write no headers.

## The divergences (D-M20b.3 on the image, as in the envelope)

| Directory | Field | Debezium | Ours |
|---|---|---|---|
| `pg` | `c_numeric_any` | `VariableScaleDecimal {scale, value}` | `string` |
| `pg` | `c_jsonb` | PostgreSQL's spaced text | our compact text (same document) |
| `pg-keyed` | `n` (`NOT NULL`) | required `int32` | optional |
| `pg-keyed` | `a` (`NOT NULL` `int[]`) | required array | optional |
| `pg-keyed` | `j` (`jsonb`) | spaced text | compact text |
| `mysql` | `c_tinyint` | `int8` | `int16` |
| `mysql` | `c_bool` (`tinyint(1)`) | `int8` | `boolean` |
| `mysql` | `c_ubigint` | `int64` (u64::MAX is -1) | `Decimal` (20,0) |
| `mysql` | `c_set` | `EnumSet` `"a,b"` | an array of strings |
| `mysql` | `c_enum`, `c_bit`, `c_year` | `Enum`, `Bits`, `Year` (named types) | plain `string`, `bytes`, `int32` |
| all | a delete in JSON | the value's schema, a null payload | a tombstone |

No field of the row is per-run: the transform drops `source` and the `ts_*`. The only per-run
values are the `__debezium.context.*` headers (`runId` among them), which the tests don't
compare: we write no headers.

## Recapture

Recapture with the probe compose up (its registry on 58181) and test-infra's `postgres-19` and
`mysql-97` running:

```sh
cd prototypes/stream-capability
docker compose -f compose.yaml up -d --wait
cargo test --features k13 --test probe_k13 -- --nocapture --test-threads=1
```

That rewrites the data files of all three directories. This README is written by hand. Then
`cargo test -p data-avalanche-codec --test debezium_upsert_golden` checks them.
