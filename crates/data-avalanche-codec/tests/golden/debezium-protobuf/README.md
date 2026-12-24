# K12 golden files: Debezium 3.8 in Protobuf, and our source, on the same changes

Probe K12's capture (`prototypes/stream-capability/tests/probe_k12.rs`, its README "K12"):
Debezium 3.8.0.Final's messages through Confluent's `ProtobufConverter` 8.4.1 (key and value,
`optional.for.nullables=true`), and our own source's change log, recorded on the same database
changes. The workloads are K7's (`../debezium/`) on `k12_*` tables, with one change: `pg`'s
`c_int_array` holds `{1,2,3}` where K7's holds `{1,NULL,3}`. A null element makes the converter
fail (K12's third test), and our writer refuses it (D-M20e.2). The three directories come from
one run on 2026-12-24:

| Directory | Table | Our events | Debezium messages | Tombstones |
|---|---|---|---|---|
| `pg` | PostgreSQL 19 `k12_pg.types` (`REPLICA IDENTITY FULL`) | 4 | 5 | 1 |
| `pg-keyed` | PostgreSQL 19 `k12_pg.keyed` (default identity, TOAST, `NOT NULL` columns, a key change) | 4 | 7 | 2 |
| `mysql` | MySQL 9.7 `k12_my.types` (a key change) | 5 | 8 | 2 |

`tests/debezium_protobuf_golden.rs` checks, per directory:
- the message count and where the tombstones fall;
- `debezium_protobuf_schemas`' `Key` text: byte for byte the registry's;
- its `Envelope` text: the registry's, once each divergence's field line is swapped for ours;
- `debezium_protobuf`'s messages and Debezium's, each decoded with its own `.proto` (`protox`
  compiles it, `prost-reflect` decodes): the divergences checked value by value, then
  everything else equal.

## The files

| File | What it is |
|---|---|
| `log.arrow`, `log.json` | Our source's change log, as in `../debezium/README.md`. `source.name` is the connector's (`k12pgp`, `k12myp`) |
| `protobuf-schemas.json` | The registry's `-key` and `-value` subjects, as the registry holds them: `{"key": {"id", "schema"}, "value": {"id", "schema"}}`, the schema the `.proto` text |
| `protobuf.jsonl` | Debezium's messages in topic order: the framed bytes (`0x00`, the 4-byte big-endian schema id, the message indexes `[0]` as one `0x00`, the message), base64, one `{"key":…,"value":…}` line each; `null` for a tombstone's value |

## What the capture shows

- **The text.** `syntax = "proto3";`, `package <topic>;`, then `Key` or `Envelope`. Structs are
  nested messages (`Value`, `Source`, `block`), and fields are numbered from 1 in order. A
  nullable field is `optional` and an array `repeated`. A Connect `int16` or `int8` is an `int32`,
  and a `Decimal` a `confluent.type.Decimal` (with `import "confluent/type/decimal.proto";`).
  Each of those carries its `[(confluent.field_meta) = {…}]`, with a decimal's params printed
  `value` before `key`. The blank line before a nested message keeps the enclosing message's
  indent. No blank line separates two nested messages.
- **The wire.** Repeated scalars are packed. A negative `int32` is a 10-byte varint. A
  non-`optional` field at its default isn't written; an `optional` one is, whenever it holds a
  value.
- **A null array reads as an empty one.** A `repeated` field has no presence, even with
  `optional.for.nullables` (`repeated int32 c_int_array = 17;`): a NULL array is absent on both
  sides, as in Debezium's own output.
- **Field numbers are positions.** A dropped column shifts every later field down by one, and a
  column added before the last (MySQL and MariaDB's `ADD COLUMN … FIRST|AFTER x`; PostgreSQL's
  always appends) shifts them up. A shifted field that lands on another type's number is refused
  (`FIELD_SCALAR_KIND_CHANGED`) and the table halts. One that lands on its own type's number
  passes silently: consumers that decode with the writer's schema (by id) read right, but ones
  with generated classes, or pinned to an earlier version, read later columns under the wrong
  names.
- **A decimal's `precision`** is the value's own digit count (`BigDecimal.precision()`), not the
  column's: `-98765.432` in a `numeric(12,3)` carries 8.

Not verified against the capture (no such column in it): the text of `(confluent.field_meta)`
on a `repeated` int16 (`smallint[]`) and on a `repeated confluent.type.Decimal`
(`numeric(p,s)[]`). Only the registry's text, and so its id, could differ from Debezium's;
decoding isn't affected.

## The divergences (D-M20b.3, as in Avro)

| Directory | Field | Debezium | Ours |
|---|---|---|---|
| `pg` | `c_numeric_any` | `VariableScaleDecimal {scale, value}` | `string` |
| `pg` | `c_jsonb` | PostgreSQL's spaced text | our compact text (same document) |
| `pg-keyed` | `n` (`NOT NULL`) | `int32` | `optional int32` (a fallback 0 and our null are both absent on the wire) |
| `pg-keyed` | `j` (`jsonb`) | spaced text | compact text |
| `mysql` | `c_tinyint` | `int32`, `connect.type: int8` | `int32`, `connect.type: int16` |
| `mysql` | `c_bool` (`tinyint(1)`) | `int32` (`int8`) | `bool` |
| `mysql` | `c_ubigint` | `int64` (u64::MAX is -1) | `confluent.type.Decimal` (20,0) |
| `mysql` | `c_set` | `string` `"a,b"` | `repeated string` |

The per-run fields are dropped from both sides before comparing: the envelope's `ts_*`, and
`source`'s `version`, `sequence`, `txId`, `xmin`, `thread`, `query` and `pos`.

## Recapture

Recapture with the probe compose up (its registry on 58181) and test-infra's `postgres-19` and
`mysql-97` running:

```sh
cd prototypes/stream-capability
docker compose -f compose.yaml up -d --wait
cargo test --features k12 --test probe_k12 k12_capture -- --nocapture --test-threads=1
```

That rewrites the data files of all three directories. This README is written by hand. Then
`cargo test -p data-avalanche-codec --test debezium_protobuf_golden` checks them.
