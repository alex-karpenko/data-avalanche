---
updated: 2026-12-18
domain: Sink
tags: [v1.3, implementation-plan, m19d, codec, serialization, json, cbor, avro, parquet, csv, type-mapping]
resolves: [DA-SINK-19]
---

# M19d — The Serialization Crate: Change Events as Bytes — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a new crate, `data-avalanche-codec`, turns a table's change log (`TableChangeLog`) into
the bytes of one file. It writes each event in the **row envelope**, in six encodings: JSON lines,
a JSON array, CBOR, Avro, Parquet and CSV. M19e's object-store sink writes those files. This is
the row half of DA-SINK-19. The Debezium envelope moves to 1.4.0 (Oleksii, 2026-12-18).

**Architecture:**
- **The row envelope:** one record per event, with the columns a Delta changelog table already
  has (S-M19b.1):
  - the source columns;
  - the lineage columns;
  - `__data_avalanche_before`, the before-image struct;
  - `__data_avalanche_unchanged`, the names of the unchanged (TOAST) columns.

  `row_batches` builds it from the log's event batches: their columns as they are, plus the
  unchanged masks as one list. Every encoding writes those batches.
- **Two kinds of writer:**
  - **Typed formats** take the Arrow batches as they are. These are Parquet (`parquet` 59) and the
    Avro container file (`arrow-avro` 59). Both were measured lossless by probe O2. A `uuid` or
    `json` column carries Arrow's canonical extension type, so each format writes its own `uuid`
    and `json` types.
  - **Text formats** read each value by its Arrow type and its logical tag (`cell`), then render
    it. These are JSON lines, the JSON array, CSV and CBOR. Probe O2 showed that arrow-json writes
    NaN as `null` and decimals as bare numbers, so JSON gets its own writer. CBOR uses the standard
    tags, so it keeps what JSON can't.
- **Shared text forms move to core:** the date and timestamp text forms, and the builder of the
  unchanged-column list. The Delta sink and the codec then write the same text. The text forms
  cover every `i64`, so PostgreSQL's clamped `±infinity` and MySQL's 838-hour `time` both print.

**Tech Stack:**
- Rust 1.100.1 (edition 2024), arrow 59.
- New to the workspace:
  - `arrow-avro` 59 and `parquet` 59 (both held at 59 with the arrow line; 60 is out);
  - `ciborium` 0.2.2;
  - `csv` 1.4 (already in the lockfile, through arrow-csv).
- Arrow's `canonical_extension_types` feature, for the `uuid` and `json` types: on `arrow-schema`
  and `arrow-avro`, and as `arrow_canonical_extension_types` on `parquet`.

**Spec:**
- **No spec patch.** The crate changes nothing a pipeline does. M19e's plan brings the object-store
  sink's patches (Data-Flow, Configuration), and those cite Hop 3c.
- **Research:**
  - `doc/research/Type_Mapping.md`: Hop 2, the logical type tags, the date/time edge values. Task
    4 adds **Hop 3c**.
  - `doc/research/Sources_and_Sinks_Expansion.md` §4 (the serialization layer) and §11.1 (probe
    O2).
- **Probe:** `prototypes/stream-capability/` O2, which shows what each writer keeps.
- **Tracker:** `doc/analysis/CDC_Design_Gap_Analysis_v1.md` §86.1 (DA-SINK-19).
- **Earlier plans:**
  - `doc/v1.3/M19a-changelog-core.md`: `TableChangeLog`, `log_schema`.
  - `doc/v1.3/M19b-delta-changelog.md`: the changelog table's columns, D-M19b.3.

## Global Constraints

- **The crate:** `crates/data-avalanche-codec`.
  - It depends on `data-avalanche-core` only, from the workspace.
  - Its dev-dependency is `data-avalanche-pipeline`: the tests build their logs with `TableLog`,
    as a flush does.
  - It isn't a workspace dependency yet. M19e adds it there when the object-store sink uses it.
- **The public API, exact, re-exported at the crate root:**
  - `encode(log: &TableChangeLog, encoding: Encoding) -> Result<Vec<u8>, CodecError>`.
  - `row_schema(upsert: &SchemaRef) -> SchemaRef`.
  - `row_batches(log: &TableChangeLog) -> Result<Vec<RecordBatch>, CodecError>`.
  - `Encoding::{Jsonl, Jsona, Cbor, Avro, Parquet, Csv}`, in that order in `Encoding::ALL`:
    - `name()` gives `jsonl`, `jsona`, `cbor`, `avro`, `parquet`, `csv`;
    - `extension()` gives the same, except `json` for `Jsona`;
    - `Display` writes the name, and `FromStr` parses it.
  - `UnknownEncoding(pub String)`.
  - `CodecError::{Value { column: String, detail: String }, Writer { encoding: Encoding, detail:
    String }, Shape(String)}`: `Clone`, `PartialEq`, and `thiserror`.
- **Exact texts:**
  - `UnknownEncoding`: `unknown encoding {name:?}: expected one of {names}`, where `{names}` is
    `Encoding::ALL`'s names joined by `, `.
  - `CodecError`:
    - `Value` displays `column {column:?}: {detail}`;
    - `Writer` displays `{encoding}: {detail}`;
    - `Shape` displays `the log's events don't fit its schema: {0}`.
  - Its details:
    - an Arrow type the pipeline doesn't build: `Arrow type {t} isn't one the pipeline builds`;
    - a `json` value that doesn't parse: `a json value isn't JSON: {e}`;
    - a batch that doesn't start with `log_schema`: `an event batch of {table} doesn't start with
      the table's log schema`;
    - Avro: `column {name:?} isn't an Avro name ([A-Za-z_][A-Za-z0-9_]*)`.
- **Moved to core, re-exported:**
  - `civil_from_days`, `days_from_civil`, `date_text(days: i64) -> String` and
    `timestamp_text(micros: i64, separator: char) -> String` (`value.rs`);
  - `UNCHANGED_COLUMN`, `unchanged_field() -> Field` and `unchanged_names(batch: &RecordBatch) ->
    ArrayRef` (`change_log.rs`).

  The Delta sink keeps its public names: `UNCHANGED_COLUMN` becomes a re-export of core's, and
  `ntz_text` becomes `timestamp_text(micros, ' ')`. Its writes don't change.
- **Decimals:** a decimal's text has `scale` digits after the point (`-12.30`), from arrow's
  `DecimalType::format_decimal`.
- **Nothing else changes:** no config key, no docs-site page, no Debezium envelope.
- **Workspace lints as ever:** `unsafe_code = "forbid"`, `thiserror`, every public type
  re-exported at its crate root.
- **Each commit:** the quality gates run before it, and each task is one commit.

## Review Focus

1. **The edge values Hop 1 and Hop 2 let through:**
   - PostgreSQL `±infinity`, clamped to `i32::MIN/MAX` days and `i64::MIN/MAX` µs;
   - MySQL `time` up to `838:59:59`;
   - `u64::MAX`, a negative 38-digit decimal, NaN and `+∞`.

   Every encoding must write them without a panic, and each text form must name the value. Pinned
   by the fixture's second event in every encoding's test (Tasks 2–4) and by Task 1's
   `every_date_and_timestamp_has_a_text_form`.
2. **Text that breaks a line or a cell:** a newline, a quote, a comma or non-ASCII letters, in a
   value or in a column name. JSON lines must keep one event per line, and CSV must quote. Pinned
   by `json_lines_write_one_object_per_event_in_column_order`, `csv_has_a_header_and_the_json_text_of_each_value`
   and `odd_column_names_are_escaped_in_json_and_csv` (Task 3).
3. **Events that are mostly NULL:**
   - a delete whose before-image is its key alone (PostgreSQL's DEFAULT identity);
   - an update with an unchanged column and no before-image;
   - a truncate, whose source columns are all NULL.

   Each must keep its NULLs, its before-image and its unchanged list. Pinned in the fixture's
   events 3–5, in every encoding's test.
4. **A column name Avro can't carry** (a space, a hyphen, a leading digit). arrow-avro would rename
   it silently, and two names could become one, so the Avro file is refused, naming the column.
   Pinned by `avro_refuses_a_column_name_it_cant_carry` (Task 2).
5. **A log of several batches, or of none:**
   - a long flush rolls into several batches, which must be written in order;
   - a flush that only moves the marker has no events, and must still give a valid file.

   Pinned by `a_log_of_several_batches_keeps_their_order` and `a_log_without_events_is_an_empty_file`
   (each task adds its encodings).

## Decisions and rulings

- **D-M19d.1 — The Debezium envelope is 1.4.0's** (Oleksii, 2026-12-18).
  - Its consumers read Kafka: Flink, the JDBC sink, ClickHouse and Materialize.
  - Its golden tests need Kafka Connect and Debezium running beside the compose sources (probe
    K7).
  - Its `source` block needs data the log doesn't carry: the PostgreSQL xid, MySQL's server id and
    binlog file name.

  It moves to 1.4.0, beside K7. DA-SINK-19 stays 🔄 after M19d.
- **D-M19d.2 — The row envelope is the changelog table's row** (Q-M19d-1). `row_schema(upsert)` is
  `log_schema(upsert)`'s fields, then `unchanged_field()`. A Delta changelog table has the same
  columns, in the same order, so a reader learns one shape for every sink.
  - **A delete:** the key in the source columns, and the image the source sent in the
    before-image.
  - **A truncate:** `_op` `T`, and its source columns NULL.
  - **An unchanged column:** NULL, with its name in `__data_avalanche_unchanged`. That list is
    NULL when no column is unchanged.
- **D-M19d.3 — Values in JSON** (Hop 3c's JSON column; the CSV cells follow it):
  - **Numbers:**
    - `int16/32/64` are numbers;
    - a `uint64` (`decimal(20,0)` tagged `uint64`) and every decimal are strings, because JSON
      readers parse numbers as doubles;
    - `float32/64` are numbers, at their shortest round-trip form;
    - NaN, `+∞` and `−∞` are the strings `NaN`, `Infinity` and `-Infinity` (Q-M19d-2).
  - **Text and bytes:**
    - `string` is a string;
    - `json` is embedded, minified by `minified_json`, which drops the whitespace outside strings
      and keeps the keys, their order and duplicates, so a value spans one line;
    - `binary` is standard base64;
    - `uuid` is the hyphenated lowercase form.
  - **Times:**
    - `date` is `date_text`;
    - `time` is `time_text` (`[-]HH:MM:SS.ffffff`);
    - `timestamp_tz` is `timestamp_text(t, 'T')` plus `Z`;
    - `timestamp_ntz` is `timestamp_text(t, 'T')`.

    Each has six fraction digits, and a year past 9999 or before 0 keeps all its digits (with `-`
    when negative).
  - **Nested values:** a `list` is an array, and the before-image is an object.
  - **Order:** object keys follow the row schema's order.
- **D-M19d.4 — Values in CBOR** (RFC 8949):
  - **Integers:** `int*` and `uint64` are integers (to `u64::MAX` natively).
  - **Floats:** native floats, NaN and the infinities included.
  - **Decimals:** tag 4 over `[−scale, mantissa]`. The mantissa is an integer while CBOR's 65-bit
    integers hold it, and a bignum (tag 2 or 3) beyond that.
  - **Text and bytes:**
    - `string` and `json` are text;
    - `binary` is a byte string;
    - `uuid` is tag 37 over 16 bytes.
  - **Times:**
    - `date` is tag 1004 over `date_text`;
    - `timestamp_tz` is tag 0 over the JSON text. Both tags apply only for years 0–9999; outside
      them the same text goes untagged, since RFC 3339 has four-digit years;
    - `time` and `timestamp_ntz` are untagged text.
  - **Structure:** a `list` is an array. Each event is a map with text keys in the row schema's
    order, and the file is a CBOR sequence (RFC 8742).
- **D-M19d.5 — Typed formats keep the Arrow types** (Q-M19d-3).
  - **Parquet:** `ArrowWriter` with zstd at its default level.
  - **Avro:** an object container file (`AvroWriter`), uncompressed. Its codecs are M19e's
    compression question.
  - **`uuid` and `json`:** `typed()` gives them Arrow's canonical `arrow.uuid` and `arrow.json`
    extension types, struct children included. Parquet then writes its `UUID` and `JSON` logical
    types, and Avro writes `{"type":"string","logicalType":"uuid"}` (measured in the scratch run).
    The other types map as O2 measured: Parquet exact; Avro widens `int16` to `int`, and `UTC`
    reads back as `+00:00`.
  - **Probe O3** checks DuckDB and Spark on these files before M19e.
- **D-M19d.6 — Avro refuses names it can't carry** (Q-M19d-4). Before writing, every field name at
  any depth must match `[A-Za-z_][A-Za-z0-9_]*`. Otherwise the error is `CodecError::Writer {
  encoding: Avro, .. }`. arrow-avro replaces each other character with `_`, so `a b` and `a_b`
  would collide.
- **D-M19d.7 — CSV:**
  - **The header** is the row schema's column names, and each event is one record (the `csv`
    crate, RFC 4180 quoting).
  - **A cell** holds its value's JSON text, with a JSON string's quotes and escapes removed. A
    `string` value is written as it is. A list, the before-image and the unchanged list are JSON
    text. A `json` value keeps its JSON text, quotes included.
  - **NULL** is an empty cell. CSV can't tell it from an empty string, which Hop 3c says.
    (amended by the fix wave)
- **D-M19d.8 — One file per call.** `encode` returns the whole file, because M19e writes one object
  per table per flush.
  - A log without events gives a valid empty file: no bytes for JSON lines and CBOR, `[]` for a
    JSON array, and the header alone for CSV, Parquet and Avro.
  - Compression of the whole file (`.jsonl.zst`), a streaming writer and Confluent-framed Avro
    messages are M19e's and 1.4.0's.
- **D-M19d.9 — Logical tags drive the text formats.** `cell` reads a value by its Arrow type, and
  by its field's `data-avalanche.logical` tag where the type alone doesn't say what it is:
  - `uint64` on `Decimal128(20,0)` gives an unsigned integer;
  - `json` on `Utf8` gives an embedded value.

  Hop 2 tags only top-level columns, so a `list<json>`'s elements are strings.

### Questions for Oleksii

Decided before the plan (2026-12-18): **the Debezium envelope moves to 1.4.0** (D-M19d.1).

The plan approved, and Q-M19d-1…4 decided as recommended (Oleksii, 2026-12-18).

- **Q-M19d-1 — What the row envelope holds.** The research's `row` (§4) is the flat after-image
  plus lineage, Debezium's ExtractNewRecordState shape. This plan adds the before-image and the
  unchanged list (D-M19d.2), so a file holds exactly what the Delta changelog table holds.
  Recommendation: the changelog table's row. Without it, a delete under REPLICA IDENTITY FULL
  loses its old values, and a TOAST column reads as NULL.
- **Q-M19d-2 — NaN and the infinities in JSON and CSV.** The choices:
  - **The strings `NaN`, `Infinity` and `-Infinity`:** Jackson's and Debezium's convention,
    lossless, and a reader with a schema can parse them back.
  - **`null`:** lossy, and what arrow-json does silently.
  - **Refusing the file:** a table with one NaN would halt.

  Recommendation: the strings.
- **Q-M19d-3 — `uuid` and `json` in Parquet and Avro.** The choices:
  - **The formats' own types:** `UUID` and `JSON` in Parquet, `uuid` in Avro (D-M19d.5).
  - **Text, as the Delta table stores them.**

  Recommendation: the formats' own types. Probe O3 then checks DuckDB and Spark on them before
  M19e; a reader that fails turns the column to text there.
- **Q-M19d-4 — Avro column names.** The choices:
  - **Refuse the file, naming the column** (D-M19d.6);
  - **Let arrow-avro replace each invalid character with `_`.**

  Recommendation: refuse. Silent renames can collide. Parquet, JSON, CBOR and CSV carry any name,
  so a table with such names can choose another encoding.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-core/src/value.rs`, `change_log.rs`, `lib.rs` | 1 | the text forms; `UNCHANGED_COLUMN`, `unchanged_field`, `unchanged_names` |
| `crates/data-avalanche-sink-delta/src/convert.rs`, `append.rs`, `table.rs` | 1 | use core's |
| `Cargo.toml`, `dependency-exceptions.yaml` | 2, 3, 4 | `arrow-avro`, `parquet` (held at 59); `csv`; `ciborium` |
| `crates/data-avalanche-codec/Cargo.toml`, `src/lib.rs`, `encoding.rs`, `error.rs`, `row.rs` | 2 | the crate, `Encoding`, `CodecError`, the row envelope, `typed` |
| `crates/data-avalanche-codec/src/parquet_file.rs`, `avro.rs` | 2 | the typed formats |
| `crates/data-avalanche-codec/src/cell.rs`, `json.rs`, `csv_file.rs` | 3 | `Cell`, `cell`, `minified_json`, `decimal_text`; JSON lines, JSON array, CSV |
| `crates/data-avalanche-codec/src/cbor.rs` | 4 | the CBOR sequence |
| `crates/data-avalanche-codec/tests/codec.rs` | 2, 3, 4 | the fixture log and each encoding's tests |
| `doc/research/Type_Mapping.md` | 4 | Hop 3c |

## Verification (where the code came from)

Every task's code was written and run in a scratch worktree of `origin/main` (`39e8961`) before
this plan was presented (`scratchpad/m19d-verified.patch`):
- `cargo test -p data-avalanche-codec`: 15 passed. These are 3 unit tests and the 12 tests named
  below, every one of them as written here.
- `cargo test -p data-avalanche-core`: the two new tests pass.
- The scratch run printed each encoding's output and read the files back:
  - **JSON lines:** as D-M19d.3 says.
  - **Avro:** read back by arrow-avro, every column's type as D-M19d.5 says, and its header holds
    `"logicalType":"uuid"`.
  - **Parquet:** its schema has `UUID` on the uuid column and `JSON` on the json one, and its
    values equal the row batches'.
- The quality gates on the whole worktree, all green:
  - `cargo fmt --all --check` and both clippy runs;
  - `cargo test --workspace`: 2,029 passed, 0 failed, 17 more than `main`'s 2,012;
  - `cargo xtask docs --check`.
- `cargo xtask deps` lists `arrow-avro` and `parquet` as held (59.3.3; 60.2.0 is out), and
  `ciborium` 0.2.2 and `csv` 1.4.0 as current. Its `--check` fails, but only on npm packages that
  have drifted since 1.2.2 (mermaid, svelte, vite and others). Those are the release's refresh, not
  this milestone's.

## Tasks

### Task 1: Core holds the text forms and the unchanged list

**Files:**
- Modify: `crates/data-avalanche-core/src/value.rs`, `change_log.rs`, `lib.rs`
- Modify: `crates/data-avalanche-sink-delta/src/convert.rs`, `append.rs`, `table.rs`

**Interfaces:**
- Produces:
  - `civil_from_days(days: i64) -> (i64, u32, u32)` and `days_from_civil(y: i64, m: u32, d: u32)
    -> i64`, moved from the Delta sink unchanged;
  - `date_text(days: i64) -> String` and `timestamp_text(micros: i64, separator: char) -> String`;
  - `UNCHANGED_COLUMN`, `unchanged_field() -> Field` (a nullable `List<Utf8>`, element
    `LIST_ELEMENT`, nullable);
  - `unchanged_names(batch: &RecordBatch) -> ArrayRef`, the Delta sink's `unchanged()` moved.

- [ ] **Step 1: Write the failing tests.**
  - In `value.rs`:

```rust
#[test]
fn every_date_and_timestamp_has_a_text_form() {
    assert_eq!(date_text(0), "1970-01-01");
    assert_eq!(date_text(-719_162), "0001-01-01");
    assert_eq!(date_text(2_932_896), "9999-12-31");
    assert_eq!(date_text(i32::MAX.into()), "5881580-07-11");
    assert_eq!(date_text(i32::MIN.into()), "-5877641-06-23");
    assert_eq!(timestamp_text(0, 'T'), "1970-01-01T00:00:00.000000");
    assert_eq!(timestamp_text(1_702_000_000_123_456, ' '), "2023-12-08 01:46:40.123456");
    assert_eq!(timestamp_text(i64::MAX, 'T'), "294247-01-10T04:00:54.775807");
    assert_eq!(timestamp_text(i64::MIN, 'T'), "-290308-12-21T19:59:05.224192");
    assert_eq!(timestamp_text(-1, 'T'), "1969-12-31T23:59:59.999999");
    for days in [-1_000_000i64, -1, 0, 59, 60, 1_000_000] {
        let (y, m, d) = civil_from_days(days);
        assert_eq!(days_from_civil(y, m, d), days);
    }
}
```

  - In `change_log.rs`, `unchanged_names_list_each_events_masked_columns`: a batch `id` plus the
    masks of `a` and `b` (rows `(f,f)`, `(t,f)`, `(t,t)`). It gives NULL, `["a"]` and `["a","b"]`,
    and its type is `unchanged_field()`'s.
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-core every_date
  unchanged_names`. Expected: compile errors (`date_text`, `unchanged_names` not found).
- [ ] **Step 3: Implement.**
  - **Core:**
    - Move `civil_from_days` and `days_from_civil` into `value.rs`.
    - `date_text` prints `{y:04}-{m:02}-{d:02}`. A negative year is `-` then `{-y:04}`.
    - `timestamp_text` is `date_text(micros.div_euclid(day))`, then the separator, then
      `HH:MM:SS.ffffff` of `micros.rem_euclid(day)`.
    - Move the unchanged list into `change_log.rs`.
  - **The Delta sink:**
    - `convert.rs` imports the civil functions, and its `ntz_text(m)` is `timestamp_text(m, ' ')`.
    - `append.rs` calls `unchanged_names`.
    - `table.rs` has `pub use data_avalanche_core::UNCHANGED_COLUMN;` where the const was.
- [ ] **Step 4: Run the tests**: `cargo test -p data-avalanche-core -p data-avalanche-sink-delta`.
  Expected: pass. The Delta sink's changelog and convert tests are unchanged.
- [ ] **Step 5: Commit**: `feat(core): the date and timestamp text forms and the unchanged list,
  shared by every sink`.

### Task 2: The codec crate, the row envelope, Parquet and Avro

**Files:**
- Modify: `Cargo.toml`:
  - `[workspace.dependencies]`: `arrow-avro = { version = "59", default-features = false }` and
    `parquet = { version = "59", default-features = false, features = ["arrow", "zstd"] }`, next to
    the arrow entries, with a comment naming M19d and probe O2.
- Modify: `dependency-exceptions.yaml`: `arrow-avro` and `parquet` held at `"59"`, with the arrow
  entries' reason.
- Create: `crates/data-avalanche-codec/Cargo.toml`:
  - `description = "Change events as bytes: the data-avalanche row envelope in JSON lines, JSON
    arrays, CBOR, Avro, Parquet and CSV."`;
  - `arrow-schema` and `arrow-avro` with `features = ["canonical_extension_types"]`, and
    `parquet` with `["arrow_canonical_extension_types"]`;
  - dev-dependencies `bytes` and `data-avalanche-pipeline`.
- Create: `crates/data-avalanche-codec/src/lib.rs`, `encoding.rs`, `error.rs`, `row.rs`,
  `parquet_file.rs`, `avro.rs`
- Create: `crates/data-avalanche-codec/tests/codec.rs`

**Interfaces:**
- Consumes: Task 1's `UNCHANGED_COLUMN`, `unchanged_field`, `unchanged_names`; core's
  `log_schema`, `LOGICAL_TAG`.
- Produces:
  - `encode`, `row_schema` and `row_batches` (Global Constraints);
  - `Encoding` with `Avro` and `Parquet` (Tasks 3 and 4 add the rest, in `ALL`'s final order);
  - `UnknownEncoding` and `CodecError`;
  - `pub(crate) fn typed(batches: &[RecordBatch], schema: &SchemaRef) -> Result<(SchemaRef,
    Vec<RecordBatch>), CodecError>`.
  - The test file's fixtures: `columns()`, `table()`, `log()` (five events), `empty()`,
    `json_lines()` (Task 3), `same()`.

- [ ] **Step 1: Write the failing tests** in `tests/codec.rs`.
  - **The fixture, `log()`, builds through `TableLog`** for `public.every`. Its columns, in order:
    - `id` (`Int64`, the key), `flag` (`Bool`), `small` (`Int16`), `int` (`Int32`), `unsigned`
      (`UInt64`), `real` (`Float32`), `double` (`Float64`);
    - `money` (`numeric(10,2)`), `wide` (`numeric(38,10)`);
    - `text` (`Text`), `bytes` (`Bytes`);
    - `at` (`timestamp`, tz), `wall` (`timestamp`, no tz), `day` (`Date`), `clock` (`Time`);
    - `uuid` (`Uuid`), `doc` (`Json`), `tags` (`Array<Text>`), `big` (`Text`).
  - **Its events, all in one PostgreSQL transaction:** commit `Lsn(1001)`, `commit_ts_micros`
    `1_702_000_000_000_000`, lineage `shop`/`p1`.
    1. `I` of row 1, typical values:
       - `-7`, `42`, `7`, `1.5`, `-0.25`;
       - `Decimal::new(-1230, 2)`, `Decimal::new(5, 10)`;
       - `"plain"`, `[0, 255, 16]`;
       - `1_702_000_000_123_456` µs in both timestamps, day `19_699`, `45_296_000_001` µs;
       - uuid `0x0123456789abcdef0123456789abcdef`, `{"a": [1, 2], "b": {"c": "d"}}`;
       - `["x", null]`, `"toasted"`.
    2. `I` of row 2, the edge values:
       - `i16::MIN`, `i32::MAX`, `u64::MAX`, `f32::INFINITY`, `f64::NAN`;
       - `Decimal::new(99_999_999, 2)`, `Decimal::new(-(10^38-1), 10)`;
       - `"line\none \"quoted\", ünïcödé"`, empty bytes;
       - `i64::MAX` with tz, `i64::MIN` without, day `i32::MIN`, `3_020_399_000_000` µs;
       - a NULL uuid, the JSON string `"just text"`, an empty array, a NULL `big`.
    3. `U` of row 1 with no before-image: `flag` false and `big` `Unchanged`.
    4. `D` of row 2, its before-image the key alone.
    5. A truncate, `SourceSeq::Pg(Lsn(14))`.
  - **The tests:**
    - `the_row_envelope_is_the_log_schema_and_the_unchanged_names`: the names are the source
      columns, `_op _ts _lsn _seq _source_db _pipeline`, `__data_avalanche_before` and
      `__data_avalanche_unchanged`. The row batches hold 5 rows, and only row 3's unchanged list is
      valid, being `["big"]`.
    - `a_parquet_file_holds_the_row_batches`: read back with `ParquetRecordBatchReaderBuilder`.
      Each column equals the row batches' by `same()`, which compares struct children one by one,
      without the fields' metadata.
    - `an_avro_file_reads_back_every_event`: read back with `arrow_avro::reader::ReaderBuilder`.
      - The ids are `[Some(1), Some(2), Some(1), Some(2), None]`.
      - The before-image is valid at row 3 and NULL at row 0.
      - The file's text holds `"logicalType":"uuid"`.
    - `avro_refuses_a_column_name_it_cant_carry`: table `public.odd` (`id`, `my col`), its empty
      log.
      - Avro gives `CodecError::Writer { encoding: Encoding::Avro, detail: "column \"my col\" isn't
        an Avro name ([A-Za-z_][A-Za-z0-9_]*)" }`.
      - Parquet is `Ok`.
    - `a_log_without_events_is_an_empty_file`: `empty()` (the log without its events and txns).
      Parquet and Avro each read back 0 rows.
    - `a_log_of_several_batches_keeps_their_order`: `log()` with its first batch pushed again, so
      Parquet reads back 10 rows.
    - `an_event_batch_that_lacks_the_log_schema_is_refused`: the batch projected to two columns
      gives `CodecError::Shape(_)` (Parquet).
  - **In `encoding.rs`:** `each_encoding_has_a_name_and_an_extension` covers the `(name,
    extension)` pairs and the round trip of `parse` and `to_string`. `"json"` doesn't parse, and
    its error text is exact.
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-codec`. Expected: compile
  errors (the crate's items don't exist).
- [ ] **Step 3: Implement.**
  - `row.rs`:
    - `row_batches` checks each batch's first `log_schema(..).fields().len()` fields against
      `log_schema`, takes those columns, and pushes `unchanged_names(batch)`.
    - `typed` rebuilds the schema with `annotated`. A field tagged `uuid` gets
      `with_extension_type(Uuid)`, one tagged `json` gets `with_extension_type(Json::default())`,
      and struct children are annotated too. It then rebuilds each struct column over the
      annotated fields (`StructArray::new(fields, children, nulls)`), because a `RecordBatch`
      refuses children whose field metadata differ.
  - `parquet_file.rs`: `ArrowWriter` over `typed`'s output, with
    `Compression::ZSTD(ZstdLevel::default())`.
  - `avro.rs`: the name check first (`avro_name`, recursive through structs), then `AvroWriter`
    over `typed`'s output.
  - `lib.rs`: the module doc names the row envelope and Hop 3c, and `encode` dispatches.
- [ ] **Step 4: Run the tests**: `cargo test -p data-avalanche-codec`. Expected: pass.
- [ ] **Step 5: Commit**: `feat(codec): the row envelope, as Parquet and Avro files (DA-SINK-19)`.

### Task 3: JSON lines, the JSON array and CSV

**Files:**
- Modify: `Cargo.toml`: `csv = "1"` in `[workspace.dependencies]`.
- Modify: `crates/data-avalanche-codec/Cargo.toml`: `base64`, `csv`, `serde` and `serde_json`
  (workspace) and `uuid`.
- Create: `crates/data-avalanche-codec/src/cell.rs`, `json.rs`, `csv_file.rs`
- Modify: `crates/data-avalanche-codec/src/encoding.rs`, `lib.rs`, `tests/codec.rs`

**Interfaces:**
- Consumes: Task 1's text forms; Task 2's `row_batches`, `Encoding`, `CodecError`.
- Produces:
  - `Encoding::{Jsonl, Jsona, Csv}`;
  - `pub(crate) enum Cell<'a> { Null, Bool(bool), Int(i64), UInt(u64), F32(f32), F64(f64),
    Decimal { value: i128, precision: u8, scale: i8 }, Text(&'a str), Json(&'a str), Bytes(&'a
    [u8]), Uuid(&'a [u8]), Date(i32), Time(i64), TimestampTz(i64), TimestampNtz(i64),
    List(Vec<Cell<'a>>), Struct(Vec<(&'a str, Cell<'a>)>) }`;
  - `cell(array: &ArrayRef, field: &Field, row: usize, column: &str) -> Result<Cell, CodecError>`,
    `minified_json(&str) -> Result<String, String>` and `decimal_text(i128, u8, i8) -> String`;
  - `json::value(out: &mut Vec<u8>, c: &Cell, column: &str) -> Result<(), CodecError>`, which CSV
    reuses.

- [ ] **Step 1: Write the failing tests.**
  - `json_lines_write_one_object_per_event_in_column_order`:
    - **The file:** it ends with `\n`, and starts with
      `{"id":1,"flag":true,"small":-7,"int":42,"unsigned":"7",`. It parses to 5 objects whose
      `_op`s are `I I U D T`.
    - **Row 1:**
      - `money` `"-12.30"`, `wide` `"0.0000000005"`, `real` `1.5`;
      - `bytes` `"AP8Q"`, `uuid` `"01234567-89ab-cdef-0123-456789abcdef"`;
      - `at` `"2023-12-08T01:46:40.123456Z"`, `wall` `"2023-12-08T01:46:40.123456"`, `day`
        `"2023-12-08"`, `clock` `"12:34:56.000001"`;
      - `doc` the embedded object, `tags` `["x",null]`;
      - `_ts` `"2023-12-08T01:46:40.000000Z"`, the before-image `null`.
    - **Row 2:**
      - `unsigned` `"18446744073709551615"`, `real` `"Infinity"`, `double` `"NaN"`;
      - `wide` `"-9999999999999999999999999999.9999999999"`;
      - the text kept, `bytes` `""`;
      - `at` `"294247-01-10T04:00:54.775807Z"`, `wall` `"-290308-12-21T19:59:05.224192"`, `day`
        `"-5877641-06-23"`, `clock` `"838:59:59.000000"`;
      - `uuid` `null`, `doc` `"just text"`, `tags` `[]`.
    - **Row 3:** `big` `null` and the unchanged list `["big"]`.
    - **Row 4:** `id` `2`, the before-image's `id` `2` and `text` `null`.
    - **Row 5:** `id` `null`.
  - `a_json_array_holds_the_same_objects`: the array parses to the lines' objects.
  - `csv_has_a_header_and_the_json_text_of_each_value`:
    - the header is `row_schema`'s names, and there are 5 records;
    - row 2's `double` is `NaN`, its `unsigned` `18446744073709551615`, and its `text` the text
      itself, newline included;
    - row 1's `money` is `-12.30`, its `doc` `{"a":[1,2],"b":{"c":"d"}}`, and its `tags`
      `["x",null]`;
    - row 2's `uuid` is the empty cell, and row 3's unchanged list is `["big"]`;
    - row 4's before-image parses as JSON with `id` 2.
  - `odd_column_names_are_escaped_in_json_and_csv`: a table with column `say "hi", ok` and one
    insert. The JSON key and the CSV header are that name, and the value is `v`.
  - **Extend** `a_log_without_events_is_an_empty_file` (JSON lines `b""`, the array `b"[]"`, CSV one
    line) and `a_log_of_several_batches_keeps_their_order` (the JSON lines' ids are `1 2 1 2 null`
    twice).
  - **`cell.rs` units:**
    - `a_json_text_is_minified_keeping_its_keys_and_strings`:
      - `"{\n  \"b\": 1,\n  \"a\": [1, 2],\n  \"a\": \"x \\\" y\\n\"\n}"` gives
        `{"b":1,"a":[1,2],"a":"x \" y\n"}`;
      - `" 12.50 "` gives `12.50`;
      - `{"a":` is an error.
    - `a_decimal_prints_its_scale`: `(-1230, 10, 2)` gives `-12.30`, `(5, 10, 3)` gives `0.005`,
      and `-(10^38-1)` at `(38, 10)` gives `-9999999999999999999999999999.9999999999`.
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-codec`. Expected: compile
  errors (`Encoding::Jsonl` and the others don't exist).
- [ ] **Step 3: Implement.**
  - `cell.rs`:
    - `cell` matches on the Arrow type. A NULL is `Cell::Null` first.
    - `Decimal128` tagged `uint64` with scale 0 whose value fits `u64` is `UInt`.
    - `Utf8` tagged `json` is `Json`.
    - `FixedSizeBinary(16)` is `Uuid`.
    - `Timestamp(µs, Some(_))` is `TimestampTz`, and `Timestamp(µs, None)` is `TimestampNtz`.
    - `List` and `Struct` recurse.
    - Anything else is `CodecError::Value`.
  - `minified_json` validates with `serde_json::from_str::<serde::de::IgnoredAny>`. It then copies
    the text, dropping space, tab, CR and LF outside strings; it tracks `in_string`, and the escape
    after `\`.
  - `json.rs`:
    - `value` writes D-M19d.3. Strings and keys go through `serde_json::to_writer(&str)`, finite
      floats through `serde_json::to_writer(f32|f64)`, and the non-finite ones through
      `non_finite`.
    - `lines` writes each event's object plus `\n`. `array` writes `[`, the objects separated by
      `,`, then `]`.
  - `csv_file.rs`:
    - `csv::Writer::from_writer(Vec::new())`: the header, then a record per event.
    - A cell's `text` is empty for `Null`, the value itself for `Text`, and otherwise the JSON
      text, unquoted with `serde_json::from_str::<String>` when it is a JSON string.
- [ ] **Step 4: Run the tests**: `cargo test -p data-avalanche-codec`. Expected: pass.
- [ ] **Step 5: Commit**: `feat(codec): the row envelope as JSON lines, a JSON array and CSV`.

### Task 4: CBOR, and Hop 3c in the type mapping

**Files:**
- Modify: `Cargo.toml`: `ciborium = "0.2"` in `[workspace.dependencies]`.
- Modify: `crates/data-avalanche-codec/Cargo.toml` (`ciborium`), `src/encoding.rs`, `lib.rs`.
- Create: `crates/data-avalanche-codec/src/cbor.rs`
- Modify: `crates/data-avalanche-codec/tests/codec.rs`
- Modify: `doc/research/Type_Mapping.md`: a new section, **Hop 3c**.

**Interfaces:**
- Consumes: Task 3's `Cell` and `cell`; Task 1's text forms and `civil_from_days`.
- Produces: `Encoding::Cbor`, with `ALL` in its final order.

- [ ] **Step 1: Write the failing test** `cbor_keeps_integers_floats_decimals_and_tags`. It reads the
  sequence with `ciborium::from_reader` until the end, and gets 5 maps; the first key is `id`.
  - **Integers and floats:** row 2's `unsigned` is `Integer::from(u64::MAX)`, its `double` a NaN
    float, and its `real` `f64::INFINITY`.
  - **Decimals:**
    - row 1's `money` is `Tag(4, [-2, -1230])`;
    - row 2's `wide` is `Tag(4, [_, Tag(3, _)])`.
  - **Uuid:** row 1's is `Tag(37, Bytes(16 bytes))`, and row 2's is `Null`.
  - **Dates and timestamps:**
    - row 1's `day` is `Tag(1004, "2023-12-08")`, and row 2's the text `"-5877641-06-23"`;
    - row 1's `at` is `Tag(0, "2023-12-08T01:46:40.123456Z")`, and row 2's the text
      `"294247-01-10T04:00:54.775807Z"`.
  - **The rest:** row 1's `bytes` are `Bytes([0, 255, 16])`, and row 3's unchanged list is
    `["big"]`.

  Extend `a_log_without_events_is_an_empty_file` so that CBOR gives `b""`.
- [ ] **Step 2: Run it to see it fail**: `cargo test -p data-avalanche-codec cbor`. Expected: compile
  error (`Encoding::Cbor`).
- [ ] **Step 3: Implement** `cbor.rs` (D-M19d.4).
  - The tag numbers are named constants: 0, 2, 3, 4, 37 and 1004.
  - `integer(i128)` is `Integer::try_from`, else a bignum: tag 2 over `n`'s big-endian bytes, or
    tag 3 over `-1 - n`'s, without the leading zero bytes (as probe O2 wrote it).
  - The tags 0 and 1004 apply when `civil_from_days(days).0` is in `0..=9999`.
  - `sequence` writes each event's `Value::Map` with `ciborium::into_writer`.
- [ ] **Step 4: Write Hop 3c** in `Type_Mapping.md`, after Hop 3b. It covers:
  - the row envelope's columns (D-M19d.2);
  - a table, one row per logical type (and the `uint64` tag, NULL and unchanged), with one column
    per encoding: JSON (and CSV), CBOR, Avro, Parquet. Its values come from D-M19d.3–D-M19d.7;
  - the edge values: the text forms cover every `i64`, and CBOR's tags apply only for years
    0–9999;
  - what's lossy: CSV's NULL against an empty string, Avro's `int16` widened, a `list<json>`'s
    elements as strings;
  - Avro's names;
  - the Debezium envelope, coming in 1.4.0 (D-M19d.1).

  Bump `updated:`, and add `DA-SINK-19` to `resolves`.
- [ ] **Step 5: Run the gates**: all of them. `cargo xtask deps` must list `arrow-avro` and
  `parquet` as held and `ciborium` and `csv` as current. Its `--check` also fails on npm drift,
  which is the release's refresh, so the listing is what counts here.
- [ ] **Step 6: Commit**: `feat(codec): the row envelope as a CBOR sequence; Hop 3c in the type
  mapping`.

## After the last task

- **Pause** for the whole-branch review (CLAUDE.md).
- **After its fixes:** push, open the PR (`1.3.0 M19d: the serialization crate — change events as
  bytes`), and don't merge.
- **At the merge:** the tracker's section marks DA-SINK-19 🔄. The row envelope and Hop 3c are
  done; the Debezium envelope is 1.4.0's, with K7.

## Deviations during execution

- **Ruling 1:** `serde_json` and `uuid` were dev-dependencies in Task 2 and moved to
  `[dependencies]` in Task 3.
- **Task 2:** `extension()` returned `name()` until Task 3 (clippy refuses a one-arm match).
- **Task 4:** the dependency gate was the `cargo xtask deps` listing, not `--check` (npm drift is
  the release's).
- **The whole-branch review's fix wave:** the CSV `json` cell keeps its JSON text (D-M19d.7
  amended); Hop 3c's `json`, lossy and edge-value notes; the added tests (the full before-image in
  every encoding, Parquet's types, CBOR's edges).
- **D-M19d.8 and M19e:** a flush whose events fall on two `dt=` days, or a layout partitioned by a
  column, needs several files from one log. M19e decides whether to split the log or to expose an
  encode over row batches. M19d keeps `encode(log)`.
