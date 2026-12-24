---
updated: 2026-12-24
domain: Sink
tags: [v1.4, implementation-plan, m20e, kafka, protobuf, schema-registry, debezium, config]
---

# M20e — Protobuf for the Kafka Sink — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `sink.kafka.encoding: protobuf`. A Kafka pipeline writes each table's change events
as Debezium 3.8 writes them through Confluent's `ProtobufConverter` with
`optional.for.nullables=true`. The format is Confluent's: `0x00`, the 4-byte schema id, the
message index `[0]` (one `0x00`), then the message. The key's and the value's `.proto` files are
registered with M20d's registry as `schemaType: PROTOBUF`, under the subjects M20d's strategies
name. M20d split Protobuf off (D-M20d.1); JSON stays the default.

**Architecture:**
- **Probe K12 first** (`prototypes/stream-capability/`, as K7 did for Avro). It runs Debezium
  3.8.0.Final through Confluent's `kafka-connect-protobuf-converter` 8.4.1, on K7's workloads,
  and captures its messages, the registry's `.proto` texts and our log as the codec's golden
  files (`tests/golden/debezium-protobuf/`). A third test shows that a null array element fails
  the converter.
- **A hand-written writer in the codec** (D-M20e.3), `debezium_protobuf.rs`. It derives the
  `.proto` text from the Connect schemas the JSON and Avro envelopes already build, in the
  converter's own layout, and writes the messages' bytes. No `prost` and no generated code at
  run time. `prost-reflect` and `protox` are dev-dependencies: the golden test compiles both
  sides' `.proto` files and decodes both sides' messages with them.
- **The sink:** one registration path for Avro and Protobuf. The registry client sends
  `schemaType: PROTOBUF` and keeps ids per (subject, type, text). `MessageEncoding::Protobuf`
  carries M20d's `RegistryConfig`. The marker record's encoding is `"protobuf"`, so a table keeps
  it (D-M20d.4).
- **The config:** `encoding` gains `protobuf`. V-156, V-159 and V-160 apply to it as to `avro`.
  No new key and no new rule.

**Tech Stack:** Rust 1.100.1. New in the lock, dev-only: `prost-reflect` 0.16.5 (`serde`) and
`protox` 0.10.0 (with `prost-types` 0.14.6, `protox-parse`, `logos`, `miette`, `serde-value`,
`ordered-float` 2, `unicode-width` 0.1). `prost` 0.14.6 was already in the lock (datafusion's).
Probe K12: `compose.yaml`'s Debezium Connect 3.8.0.Final, with Confluent's Protobuf converter
8.4.1 downloaded beside the Avro one, and its registry 8.4.1. The sink's tests use test-infra's
registry (M20d) and broker.

**Spec:**
- `doc/specs/Configuration_Specification.md` §9.4, §9.4.5, §13: **patched**, S-M20e.1–3
  (approved by Oleksii, 2026-12-24, with the plan).
- `doc/specs/Data-Flow.md` Phase 4 (the Kafka realization): **patched**, S-M20e.4.
- `doc/specs/Schema_Change_Detection_and_Evolution.md` §7.1.4: **patched**, S-M20e.5.
- Design records: `doc/v1.4/M20d-kafka-registry.md` (D-M20d.1, .4, .6, .7, .9); `M20b-kafka-probes.md`
  (D-M20b.3–9); `doc/research/Type_Mapping.md` Hop 3c (the Debezium envelope, its divergences);
  `doc/research/Sources_and_Sinks_Expansion.md` §4 (`protobuf`: "registry framing (+ message
  indexes)", `prost` + `prost-reflect`); `prototypes/stream-capability/README.md` (K6, K7).
- Evidence: the verification below (V1–V8).

## Global Constraints

- **Names (codec, re-exported at its root):**
  - `DebeziumProtobuf { tombstones: bool, now_micros: i64, key_schema_id: u32, value_schema_id:
    u32, table_in_key: bool }` (as `DebeziumAvro`).
  - `ProtobufSchemas { key: Option<String>, value: String, key_name: Option<String>, value_name:
    String }`: the `.proto` texts and the messages' full names (`<topic>.Key`,
    `<topic>.Envelope`).
  - `debezium_protobuf_schemas(log: &TableChangeLog, source: &DebeziumSource, table_in_key: bool)
    -> Result<ProtobufSchemas, CodecError>` and `debezium_protobuf(log, source, opts:
    &DebeziumProtobuf) -> Result<Vec<KafkaMessage>, CodecError>`.
  - `CodecError::Protobuf(String)`, `#[error("protobuf: {0}")]`: a name that isn't
    `[A-Za-z_][A-Za-z0-9_]*`, an array of arrays. An array with a null element is
    `CodecError::Value { column, detail }`, with "null element" in `detail`.
- **Names (sink crate):** `SchemaType { Avro, Protobuf }` (`Debug, Clone, Copy, PartialEq, Eq,
  Hash`), re-exported. `SchemaRegistry::register(&self, subject: &str, kind: SchemaType, schema:
  &str)`. `MessageEncoding::Protobuf(RegistryConfig)`, `name()` `"protobuf"`, and
  `MessageEncoding::registry(&self) -> Option<&RegistryConfig>`.
- **Names (config):** `KafkaEncoding { Json => "json", Avro => "avro", Protobuf => "protobuf" }`,
  with `KafkaEncoding::registered(self) -> bool` (`Avro | Protobuf`).
- **The registration body:** Avro unchanged, `{"schema": <text>}`. Protobuf `{"schemaType":
  "PROTOBUF", "schema": <text>}`. No `references`: `confluent/type/decimal.proto` is the
  registry's built-in (V3).
- **The text** (K12; the golden README lists it whole):
  - `syntax = "proto3";`, `package <topic>;`, a blank line, the `confluent/type/decimal.proto`
    import when a field is a decimal, then `message Key` or `message Envelope`.
  - Structs are nested messages (`Value`, `Source`, `block`), each once, in first-use order.
    Fields are numbered from 1 by position. A nullable field is `optional`, an array `repeated`.
  - Connect `int8` and `int16` are `int32` with `field_meta` `connect.type`. A `Decimal` is
    `confluent.type.Decimal` with `field_meta` `precision` and `scale`, each param printed
    `value` before `key`.
- **The bytes:**
  - An `optional` field is written whenever it holds a value, its default included. A
    non-optional field is written only when it isn't its default.
  - Repeated scalars are packed. A negative `int32` is a 10-byte varint.
  - A `Decimal`'s `precision` is the value's digit count (1 for zero), not the column's (K12).
- **Error mapping:** M20d's (D-M20d.6). A codec refusal is `Permanent` and halts the table
  `SINK_REJECTED`: a bad name, or an array with a null element (D-M20e.2).
- **Gates** (before each commit): `cargo fmt --all --check`; `cargo clippy --workspace
  --all-targets -- -D warnings`; `cargo clippy -p data-avalanche --features e2e-hooks
  --all-targets -- -D warnings`; `cargo test --workspace`. Task 1, in the probe crate: `cargo
  clippy --features k12 --tests -- -D warnings`. Task 3: `cargo xtask docs`, `npm run build` in
  `docs/`. Task 4: `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka` (test-infra's
  `kafka` and `schema-registry` up). One commit per task, plus the plan and spec commits.

## Review Focus

1. **A dropped column renumbers the fields after it, and so does a column added before the
   last** (Q-M20e-1). Fields are numbered by position, as the converter numbers them, and the
   log's schema orders them (MySQL and MariaDB by `ORDINAL_POSITION`, so `ADD COLUMN … FIRST`
   or `AFTER x` shifts every later field up; PostgreSQL's `ADD COLUMN` always appends). A drop
   shifts every later field down by one. When one of them lands on the number of a field of
   another type, the registry's BACKWARD check refuses the schema (`FIELD_SCALAR_KIND_CHANGED`,
   V4) and the table halts. When the types match it passes, and consumers that decode with the
   writer's schema (by id) read right. A consumer with compiled stubs, or pinned to an earlier
   version, would read the later columns under the wrong names. Pinned:
   `a_renumbered_field_of_another_type_halts_the_table_and_writes_nothing`.
2. **Zero, empty and absent.** proto3 can't tell a non-optional field's default from its
   absence. Only the identifier is non-null (S-O), so only key fields can lose a 0 or `""`. A
   decoder reads that as the default, which is the value. An optional field's 0 or `""` is
   written. Pinned: `a_zero_is_written_where_the_field_is_optional_and_only_there`.
3. **An array with a null element.** A repeated field can't hold one. Debezium's converter
   fails on it (K12: the task `FAILED`, `NullPointerException`). We halt the table with the
   column's name (D-M20e.2); a null array, as a whole, is fine. Pinned:
   `an_array_with_a_null_element_is_refused` (the codec). The sink maps any codec error to
   `Permanent`, as it does for Avro.
4. **A table that was Avro or JSON.** The marker keeps the table's encoding. A config that now
   says `protobuf` halts the table (D-M20d.4). Pinned: `an_avro_table_doesn_t_turn_protobuf`.
5. **The same text under another type.** The cache keys on (subject, type, text), so one text
   registered as Avro and as Protobuf asks twice. The sink never does this (a table keeps its
   encoding). Pinned: `a_protobuf_schema_names_its_type_and_is_kept_apart`.

## Decisions and rulings

- **D-M20e.1 — Nullable columns are `optional` fields (decided by Oleksii, 2026-12-24, as
  recommended).** The converter's `optional.for.nullables=true`. Without it, a null becomes its
  type's default and is lost (K12: a null array becomes `[]`). An optional field keeps presence,
  so a null is absent and a 0 is 0. An array stays the exception: a `repeated` field has no
  presence, so a null array reads as an empty one (as in Debezium's own output).
- **D-M20e.2 — An array with a null element halts the table (decided by Oleksii, 2026-12-24, as
  recommended).** `CodecError::Value` naming the column, so `Permanent`, `SINK_REJECTED`. A
  repeated field can't hold a null, and Debezium's converter fails on one too (K12). Dropping
  the element, or writing the type's default, would change the row in silence.
- **D-M20e.3 — A hand-written writer (decided by Oleksii, 2026-12-24, as recommended).** The
  codec writes the `.proto` text and the bytes itself, about 600 lines. `prost-reflect` would
  build descriptors at run time but can't print the converter's text, and the text is what the
  registry keys ids by (K12: the same text, the same id; any change, a new one). `prost-reflect`
  and `protox` are dev-dependencies only. The golden tests decode with them and prove the bytes.
- **D-M20e.4 — A new probe, K12 (decided by Oleksii, 2026-12-24, as recommended).** It has its
  own connectors (`k12-pgp`, `k12-myp`), its own `k12_*` tables and its own golden directory.
  K7's files are untouched. K7's workloads are reused: `start_ours` and `read_ours` move to
  `tests/k7/ours.rs`. One change: `pg`'s `int[]` holds `{1,2,3}`, since K7's `{1,NULL,3}` fails
  the converter. That failure is the probe's third test. The probe's registry moves to port 58181,
  since test-infra's (M20d) holds 58081.
- **D-M20e.5 — Matching the converter, not an idealized Protobuf.** The text and the numbering
  are what the converter derives from Debezium's Connect schemas. A consumer that reads
  Debezium's Protobuf topics reads ours by the same rules. The divergences are M20b's seven
  (D-M20b.3, `Type_Mapping.md` Hop 3c), in their Protobuf types. They are asserted by name, and
  nothing else differs. K12 found one rule no reading of the converter suggests: a `Decimal`'s
  `precision` is the value's.
- **D-M20e.6 — One registration path.** Avro and Protobuf share `messages()`: register the key's
  and the value's schemas (each before `begin_transaction`, D-M20d.6), then encode with the ids.
  The registry client is built for either (`MessageEncoding::registry`).
- **D-M20e.7 — The golden loader is shared.** `tests/support/mod.rs` loads a capture's
  `log.arrow` and `log.json` for both golden tests (`change_log`, `GoldenSource`, `RawMessage`,
  `text`, `unscaled`). `debezium_golden.rs` moves onto it, with no change in what it checks.
- **Q-M20e-1 — A drop under Protobuf (decided (A) by Oleksii, 2026-12-24, with the plan's
  approval).**
  - **(A, recommended)** Number fields by position, as the converter does. A drop usually
    halts the table under BACKWARD, which Debezium's own Protobuf topics would meet too.
    Simple, and byte-compatible with Debezium.
  - **(B)** Keep each column's field number in the marker, and `reserved` the dropped ones. A
    drop then passes, but the text and the numbers diverge from Debezium's after the first drop.
    That needs a numbering store and its upgrade rules.
- **D-M20e.8 — Not in M20e:** Protobuf on the object-store sink (Q-SS-5 left it "rare"); schema
  references; the converter's `enhanced.protobuf.schema.support`, wrapper types and other
  options; a subject's compatibility level set by the sink (D-M20d.13).

## Spec patches (approved by Oleksii, 2026-12-24; applied in the spec commit after the plan's)

- **S-M20e.1 — Configuration §9.4, the `prefix` row.** The sentence "With
  `sink.kafka.encoding: avro` the prefix also names the Avro schemas, so each of its
  dot-separated parts is an Avro name (V-159)." becomes: "With `sink.kafka.encoding` `avro` or
  `protobuf` the prefix also names the schemas (an Avro record's namespace, a Protobuf package),
  so each of its dot-separated parts is a name, a letter or `_` then letters, digits and `_`
  (V-159)."
- **S-M20e.2 — Configuration §9.4.5 `sink.kafka`.**
  - The intro: "(JSON, Avro or Protobuf, the `debezium` envelope, …)".
  - The `topic` row's last sentence: "With `encoding` `avro` or `protobuf` such tables need
    `schema_registry.subject_strategy` `record` or `topic_record` (V-160)."
  - The `schemas` row's last sentence: "Avro and Protobuf messages carry their schemas' registry
    ids instead."
  - The `encoding` row: type `enum json|avro|protobuf`; notes: "The messages' format: `json`
    (Debezium's `JsonConverter`), `avro` (Confluent's `AvroConverter`: `0x00` and the schema's
    registry id before each datum) or `protobuf` (Confluent's `ProtobufConverter` with
    `optional.for.nullables`: `0x00`, the schema's id, the message index `0`, the message; a
    nullable column an `optional` field, an array a `repeated` one, and an array holding a null
    halts the table). `avro` and `protobuf` need `schema_registry` (V-156). A table's encoding
    doesn't change: another one halts the table (`SINK_REJECTED`). V-148."
  - The `schema_registry.url` row: required "with `avro` or `protobuf`".
- **S-M20e.3 — Configuration §13.**
  - V-148: "… encoding ∈ {json, avro, protobuf}; …".
  - V-156: "Required with encoding avro or protobuf; not allowed with encoding json (the
    default)."
  - V-159: field "`sink.prefix`, when `sink.kafka.encoding` = avro or protobuf"; rule "Each
    dot-separated part of the prefix (by default the pipeline's id) is a name, a letter or '_'
    then letters, digits and '_': the prefix names the tables' schemas,
    <prefix>.<schema>.<table>.Envelope (an Avro record's full name, a Protobuf package)."
  - V-160: "With encoding avro or protobuf and a topic template without {schema} or {table}, …"
    (the rest unchanged).
- **S-M20e.4 — Data-Flow, Phase 4, the Kafka realization, item 4 ("Messages").** Its first two
  sentences become: "`debezium_json`, or with `encoding: avro` `debezium_avro`, or with
  `encoding: protobuf` `debezium_protobuf` (Hop 3c), the `source` block from the source's facts
  (Phase 0, step 4). In Avro and Protobuf the log's key and value schemas are registered first
  (Protobuf's as `schemaType: PROTOBUF`), under the subjects `schema_registry.subject_strategy`
  names, each (subject, type, schema) once per process; every registry call comes before
  `begin_transaction`." After "A table's encoding doesn't change: another one halts it." it
  adds: "In Protobuf an array holding a null halts the table: a repeated field can't hold one."
  The rest of item 4 is unchanged.
- **S-M20e.5 — Schema_Change §7.1.4.** The first sentence: "… or in Avro and Protobuf its
  schemas' registry ids; …". A new last paragraph: "In Protobuf the fields are numbered by
  position, as Confluent's converter numbers Debezium's. Under BACKWARD an add and a rename pass.
  A drop renumbers the fields after it, and when one of them takes the number of a field of
  another type the registry refuses the schema (`FIELD_SCALAR_KIND_CHANGED`, M20e) and the table
  halts."

- **S-M20e.6 — Schema_Change §7.1.4, the Protobuf paragraph (from the whole-branch review;
  approved by Oleksii, 2026-12-24).** "In Protobuf the fields are numbered by position, as
  Confluent's converter numbers Debezium's. Under BACKWARD a column added at the end and a rename
  pass. A drop, or a column added before the last (MySQL's `ADD COLUMN … FIRST` or `AFTER`),
  renumbers the fields after it. A field that takes the number of a field of another type makes
  the registry refuse the schema (`FIELD_SCALAR_KIND_CHANGED`, M20e), and the table halts. One
  that takes a number of its own type passes, and only consumers that decode with the writer's
  schema (by its id) read it right."
- **S-M20e.7 — Configuration §9.4.5, the `encoding` row (from the whole-branch review; approved
  by Oleksii, 2026-12-24).** The Protobuf clause gains: "… an array a `repeated` one, so a null
  array reads as an empty one, and an array holding a null halts the table; fields are numbered
  by position, so a dropped column, or one added before the last, can halt the table,
  Schema_Change §7.1.4)."

## File map

| File | Task | Change |
|---|---|---|
| `prototypes/stream-capability/{Cargo.toml,compose.yaml,src/lib.rs,README.md}`, `tests/{probe_k6,probe_k7}.rs`, `tests/k7/{ours,sink}.rs`, `tests/probe_k12.rs` (new) | 1 | the `k12` feature; the Protobuf converter; registry port 58181; K7's shared code moved; K12 |
| `crates/data-avalanche-codec/tests/golden/debezium-protobuf/{pg,pg-keyed,mysql}/*`, `README.md` (new) | 1 | the capture (the probe writes the data files) |
| `Cargo.toml`, `Cargo.lock`, `crates/data-avalanche-codec/{Cargo.toml,src/{debezium_protobuf,error,lib}.rs}` | 2 | the writer (new); `prost-reflect`, `protox` dev-deps |
| `crates/data-avalanche-codec/tests/{support/mod.rs (new),debezium_golden.rs,debezium_protobuf_golden.rs (new)}` | 2 | the shared loader; the Protobuf golden test |
| `doc/research/Type_Mapping.md` | 2 | Hop 3c: the Protobuf column and paragraph |
| `crates/data-avalanche-config/src/{enums,build,resolved,registry,field_docs}.rs`, `src/rules/{structure,cross}.rs`, `tests/rules/domain.rs` | 3 | `protobuf`, V-148, V-156, V-159, V-160 |
| `docs/src/content/docs/reference/{configuration,validation-rules}.md` | 3 | regenerated |
| `crates/data-avalanche-sink-kafka/{Cargo.toml,src/{registry,config,record,sink,lib,tests}.rs,src/tests/{avro,protobuf}.rs}` | 4 | `SchemaType`, `MessageEncoding::Protobuf`, the shared path; tests (`protobuf.rs` new) |
| `crates/data-avalanche/src/wiring.rs` | 4 | `protobuf` mapped; the wiring test |
| `doc/specs/*` | plan | S-M20e.1–5, after approval |
| `doc/v1.4/M20e-kafka-protobuf.md`, `doc/v1.4/README.md` | plan | this plan; the index row |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | merge | Protobuf recorded (its own gap PR) |

## Verification (where the code came from)

Replayed 2026-12-24 in a scratch worktree detached at `origin/main` (`0e0af3a`), nothing
committed; Tasks 1–4 applied together: 33 files changed and 7 new (the patch:
`/private/tmp/claude-501/s/285969122695/scratchpad/m20e-verify.patch`; the new files:
`…/m20e-verify-new.tar`). Probe compose up (its registry on 58181), test-infra's `kafka`,
`schema-registry`, `postgres-19` and `mysql-97` running.

- **V1, K12:** the three tests passed: `pg` 4 events and 5 messages, `pg-keyed` 4 and 7, `mysql`
  5 and 8; the null element `FAILED` the connector with a `NullPointerException`. Every run ended
  with no `k12` object left. `cargo clippy --features k12 --tests -- -D warnings`: clean.
- **V2, the golden tests:** `the_key_schemas_are_debeziums` (the `Key` texts byte for byte, all
  three), `the_value_schemas_are_debeziums_but_for_the_divergences`, `the_captures_are_whole`,
  and both message tests passed. The first comparison found the decimal's `precision` rule
  (Debezium's `-98765.432` in `numeric(12,3)` carries 8, ours carried 12). After the fix only
  the named divergences differ. `debezium_golden.rs` on the shared loader: its 6 tests passed.
- **V3, the registry (test-infra's, 8.4.1):** it took K12's texts with the
  `confluent/type/decimal.proto` import and no references, and the `(confluent.field_meta)`
  options without an import of `meta.proto`. The same text answered the same id.
- **V4, Protobuf compatibility (curl, BACKWARD, a 4-field `Value`, throwaway subjects deleted
  afterwards):** an added field passes. A renamed field passes (names don't count). A dropped
  `doc` (which shifts an `int64` onto a `string`'s number) and a dropped `note` (the same) are
  refused, 409, `errorType: FIELD_SCALAR_KIND_CHANGED` at `#/Envelope/Value/3`. An `int64`
  turned `string` is refused the same way. The first registration of the run answered `50002
  Register operation timed out` and had landed: a 5xx, retried (`Failed`, transient).
- **V5, the codec's unit tests:** 9 passed: framing, key, tombstones; a keyless table; zero and
  empty in optional and non-optional fields; a snapshot row and a truncate; a shared topic's
  key; packed repeated values with a 10-byte negative; a null element refused; a bad name
  refused by both functions; `digits`.
- **V6, the gates:** `cargo fmt --all --check`, both clippy runs: clean. `cargo test --workspace`:
  2,236 passed, 0 failed (M20d's head: 2,205). `cargo xtask docs` rewrote both reference pages;
  `npm run build` in `docs/`: 33 pages. The probe crate: `cargo clippy --features k12 --tests`
  and `cargo fmt --check` clean.
- **V7, the broker** (`DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka --lib`): the
  four Protobuf broker tests and the registry's hermetic Protobuf test passed, with M20d's Avro
  tests beside them. An added nullable column passes BACKWARD in Protobuf too. One test failed
  for the scratch tree's own reason: `each_security_protocol_commits` reads the broker's TLS
  files from the checkout that created the broker (the main one), not the scratch tree.
- **V8, Confluent's own consumer:** `kafka-protobuf-console-consumer` (in test-infra's registry
  container, `--bootstrap-server kafka:19094`, `isolation.level=read_committed`, `print.key=true`)
  read the first broker test's topic: 5 messages. They are `{"id":"1"}` with the `c`, `u` and `d`
  envelopes (`after` `{"id":"1","doc":"a"}`, `source.version` `"3.8.0.Final"`, `lsn` set), the
  tombstone (`null`), and `{"id":"2"}` with the create after the added column (`"note":"n"`).
  "Processed a total of 5 messages". Step 5 of Task 4 repeats it.

## Tasks

### Task 1: Probe K12 — Debezium through `ProtobufConverter`, the codec's golden files

**Files:** the probe crate's files of the file map; the golden directory (written by the probe)
and its README.

**Interfaces:**
- Consumes: K7's fixtures, workloads, `start_ours`/`read_ours`, `write_golden` shape; the probe
  crate's `REGISTRY`.
- Produces: `crates/data-avalanche-codec/tests/golden/debezium-protobuf/<dir>/{log.arrow,
  log.json,protobuf.jsonl,protobuf-schemas.json}` for `pg`, `pg-keyed`, `mysql`; Task 2 reads
  them.

- [ ] **Step 1: The compose and the port.** `compose.yaml`: the registry on `"58181:8081"`;
  Connect gains `PROTOBUF_CONVERTER: "8.4.1"` and the converter's download beside the Avro one.
  `src/lib.rs`, `tests/probe_k6.rs` and the README: `http://localhost:58181`.
- [ ] **Step 2: K7's shared code.** `start_ours` and `read_ours` move to `tests/k7/ours.rs`
  (pub; `read_ours` takes `timeout: Duration`). `probe_k7.rs` uses them with `#[path =
  "k7/ours.rs"] mod ours;`, and passes its old constant. `tests/k7/sink.rs` adds
  `table_in_key: false` to `DebeziumJson` and `DebeziumAvro`, and `debezium_avro_schemas(log,
  source, false)`, since main's M20c/M20d API left it unbuildable. Run `cargo clippy --features
  k7 --tests -- -D warnings`: clean.
- [ ] **Step 3: Write `tests/probe_k12.rs`** (`#![cfg(feature = "k12")]`; `Cargo.toml`:
  `k12 = ["k7"]`).
  - The fixtures and workloads: K7's on `k12_pg` and `k12_my`, with `pg`'s `int[]` set to
    `'{1,2,3}'`.
  - The connectors:
    - `k12-pgp` (prefix `k12pgp`, slot `k12_pgp`) and `k12-myp` (prefix `k12myp`, server id
      184081; ours 184080).
    - Key and value through `io.confluent.connect.protobuf.ProtobufConverter` at the probe's
      registry, with `optional.for.nullables=true`.
    - `topic.creation.default.replication.factor` and `partitions` 1, since test-infra's broker
      doesn't create topics.
  - `debezium(log, topic, expected)` reads the topic and asserts each value's framing: `b[0] ==
    0`, the id, `b[5] == 0`.
  - `write_golden` writes:
    - `log.arrow` and `log.json`, K7's shape. `source` is computed: PostgreSQL
      `{"connector":"postgresql","name":"k12pgp"}`; MySQL `@@server_id` and the binlog base from
      `SHOW BINARY LOG STATUS`.
    - `protobuf.jsonl`: base64 framed `{"key","value"}`, a tombstone's value `null`.
    - `protobuf-schemas.json`: the `-key` and `-value` subjects' `{id, schema}`.
  - The tests:
    - `k12_capture_postgresql` (`pg`, `pg-keyed`) and `k12_capture_mysql`, with the counts of V1.
    - `k12_a_null_array_element_fails_the_converter`: table `k12_pg.nulls (id int PRIMARY KEY,
      a int[])`, connector `k12-pgn`, a row with `{1,NULL,3}`. It waits for the task's `FAILED`
      state with `NullPointerException` in its trace.
  - The cleanup runs on failure too: the connectors, slots, publications, the `k12_*` schemas
    and database, the `k12` topics and subjects. Then a leftover check over every `k12` name.
- [ ] **Step 4: Run it.** `docker compose -f compose.yaml up -d --wait`, then `cargo test
  --features k12 --test probe_k12 -- --nocapture --test-threads=1`. Expect V1. The three
  directories are written.
- [ ] **Step 5: Write the READMEs.** The golden README: the table of the three directories,
  `protobuf.jsonl`'s and `protobuf-schemas.json`'s shapes, what the capture shows (the text, the
  wire, the decimal's precision), the divergence table, the normalized fields, the recapture.
  The probe README: K12 in the intro list, the port, a "K12" section (the run, the three tests'
  results, what was measured, "what it means for M20e").
- [ ] **Step 6: Commit.** `research: K12 — Debezium through Confluent's ProtobufConverter, the
  codec's Protobuf golden files`.

### Task 2: The codec — the `debezium` envelope in Protobuf

**Files:** the codec's files of the file map; `Cargo.toml`, `Cargo.lock`;
`doc/research/Type_Mapping.md`.

**Interfaces:**
- Consumes: `debezium.rs`'s `envelope`, `Envelope::{key_schema, value_schema, source_values}`,
  `ConnectSchema`, `Kind`, `Event`, `Scalar`, `push_event`, `encode_times`, `twos_complement`,
  `uuid_text`, `zoned_text`; `avro::avro_name`; `Cell`. Task 1's golden files.
- Produces: the codec names of Global Constraints, which Task 4 calls.

- [ ] **Step 1: Write the failing tests.**
  - `debezium_protobuf.rs`'s tests decode with `protox` (an in-memory `FileResolver` serving
    `m.proto`) and `prost-reflect` (`DynamicMessage`, serialized with `use_proto_field_name` and
    numeric 64-bit integers). They reuse `debezium_json::tests`' `table`, `full`, `event`, `log`,
    `pg`; the options are ids 7 and `0x0102_0304`.
    - `a_keyed_table_frames_its_keys_and_tombstones`:
      - the key text is exactly `"syntax = \"proto3\";\npackage srv.public.t;\n\nmessage Key {\n
        int32 id = 1;\n}\n"`, and the names `srv.public.t.Key` and `srv.public.t.Envelope`;
      - three messages, the last a tombstone with the delete's key;
      - the first key is `[0,0,0,0,7,0,0x08,1]`;
      - the create's `after` is `{"id":1,"n":7,"s":"x","b":"AQI="}`, with `op` `"c"` and
        `ts_us` 1000000001;
      - the delete has a `before` (id 1), no `after`, and `op` `"d"`;
      - without tombstones, the first two messages alone.
    - `a_keyless_table_has_no_key`: no key schema or name; two messages, no key, no tombstone.
    - `a_zero_is_written_where_the_field_is_optional_and_only_there`: a row `id 0, n 0, s "",
      b NULL`:
      - the key is `[0,0,0,0,7,0]` (the required 0 not written);
      - `after` is `{"n":0,"s":""}`;
      - the text has `"    int32 id = 1;\n    optional int64 n = 2;\n"`.
    - `a_snapshot_row_and_a_truncate`: ops `r, c, t`; `source.snapshot` `incremental, false,
      false`; the truncate has no key, `before` or `after`.
    - `a_shared_topic_s_key_names_its_table`: the key text has `"  int32 id = 1;\n  string
      __dbz__physicalTableIdentifier = 2;\n"`, and the key decodes to `{"id":1,
      "__dbz__physicalTableIdentifier":"srv.public.t"}`.
    - `an_array_is_a_packed_repeated_field`: an `integer[]` column `a` holding `[1, -1]`:
      - the text has `"    repeated int32 a = 2;\n"`;
      - `after` is `{"id":1,"a":[1,-1]}`;
      - the bytes hold `[0x12, 11, 1, 0xFF×9, 0x01]`.
    - `an_array_with_a_null_element_is_refused`: `[1, NULL]` → `CodecError::Value` with column
      `"a"`, its detail containing "null element".
    - `a_column_that_isnt_a_protobuf_name_is_refused`: a column `a-b` → `CodecError::Protobuf`
      naming it, from both functions.
    - `a_decimal_carries_its_value_s_precision`: `digits` of `0, 9, -98765432, u64::MAX` is
      `1, 1, 8, 20`.
  - `tests/debezium_protobuf_golden.rs` (and `tests/support/mod.rs`, D-M20e.7):
    - `Divergence { field, theirs: &str, ours: &str, same: fn(&Value, &Value) -> bool }`, where
      `theirs`/`ours` are the `.proto` fragments (empty where only values differ). The lists:
      - `pg`: `c_numeric_any` (the `VariableScaleDecimal` line, whose nested message is removed
        from their text; equal as the scale-formatted text) and `c_jsonb` (equal parsed);
      - `pg-keyed`: `n` (`int32` vs `optional int32`, equal values) and `j` (equal, or equal
        parsed);
      - `mysql`: `c_tinyint` (the `int8`/`int16` meta, equal at -128), `c_bool` (`int32` with
        meta vs `bool`, 1 = true), `c_ubigint` (`int64` -1 vs a `Decimal` of u64::MAX, precision
        20, no scale), `c_set` (`"a,b"` vs `["a","b"]`).
    - `the_captures_are_whole`: our message count and tombstone positions equal Debezium's.
    - `the_key_schemas_are_debeziums`: our `Key` text equals the registry's, all three.
    - `the_value_schemas_are_debeziums_but_for_the_divergences`: their text with each `theirs`
      fragment (each found exactly once) swapped for `ours` equals ours.
    - `postgresql_…` and `mysql_messages_are_debeziums_but_for_the_divergences`:
      - each side is compiled (`field_meta` options stripped, a stub `confluent/type/decimal.proto`
        served) and decoded, ours checked for ids 7 and 8;
      - both are normalized (the envelope's `ts_*`; `source`'s `version`, `sequence`, `txId`,
        `xmin`, `thread`, `query`, `pos`);
      - each divergence is taken from `before` and `after` and checked with `same`;
      - the rest is equal, keys included, and every divergence met a value.
- [ ] **Step 2: Run them to see them fail.** `cargo test -p data-avalanche-codec`: no
  `debezium_protobuf`.
- [ ] **Step 3: Implement** `debezium_protobuf.rs`, `CodecError::Protobuf`, the exports and the
  dev-deps (`[workspace.dependencies]`: `prost-reflect = { version = "0.16.5", features =
  ["serde"] }`, `protox = "0.10.0"`).
  - The writer: `debezium_protobuf` checks the names (`schemas(..)`) before writing anything.
    Per event it writes the key message (with `TABLE_KEY_FIELD`'s cell when `table_in_key`) and
    the envelope message, then `push_event`. The envelope holds `before`, `after`, `source` (from
    `source_values`), `op` and the `ts_*`; `transaction` is absent.
  - A field: null is skipped; a list with a null element is the D-M20e.2 error; numeric repeated
    values are packed, others written per element; a non-optional default is skipped.
  - `Wire { Varint, Fixed32, Fixed64, Len, Decimal(i128, i32) }`. A decimal writes `value`, then
    `precision = digits(value)`, then `scale` when non-zero.
  - The text: `proto_file` and `write_message` by Global Constraints.
  - `debezium_golden.rs` moves onto `support` (its `GoldenSource`, `RawMessage`, loader,
    `position`, `text`, `upsert_schema` and `unscaled` removed).
  - `Type_Mapping.md` Hop 3c: a "Protobuf (M20e)" column in the Debezium column table, and an
    "In Protobuf" paragraph (the file, optional and required fields, plain semantic types, the
    framing, the refused null element, the divergences, the hand-written writer).
- [ ] **Step 4: Run them to see them pass,** then the gates.
- [ ] **Step 5: Commit.** `feat(codec): the debezium envelope in Protobuf`.

### Task 3: The config — `sink.kafka.encoding: protobuf`

**Files:** the config files of the file map; the two generated pages.

**Interfaces:**
- Consumes: M20d's `KafkaEncoding`, `schema_registry(…)`, `touch_registry`, `kafka_avro`
  (cross), the V-156 check (structure).
- Produces: `KafkaEncoding::Protobuf` and `KafkaEncoding::registered`, which Task 4's wiring maps.

- [ ] **Step 1: Write the failing tests** (`tests/rules/domain.rs`). A helper `protobuf()` (`avro()`
  with `encoding: protobuf`). The cases:
  - V-148: `encoding: thrift` → Error (was `protobuf`); `protobuf()` → Silent.
  - V-156: `encoding: protobuf` without a registry → Error; `protobuf()` → Silent. The unknown
    encoding with a registry becomes `thrift` (Silent).
  - V-159: `protobuf()` with `prefix: shop-eu` → Error.
  - V-160: `protobuf()` with `topic: cdc.events` → Error.
- [ ] **Step 2: Run them to see them fail:** V-148 refuses `protobuf`.
- [ ] **Step 3: Implement.**
  - The enum value and `registered`.
  - `build.rs` builds the registry when `registered`.
  - `structure.rs`'s V-156 names the encoding in its message, and refuses a registry only
    under JSON ("applies only to encoding avro or protobuf").
  - `cross.rs`'s `kafka_avro` runs for either encoding, and its V-159 message names it: "with
    sink.kafka.encoding {encoding} the prefix … names the tables' schemas (…): each of its
    dot-separated parts must be a name, …".
  - The registry's V-148, V-156, V-159 and V-160 texts are S-M20e.3's, verbatim.
  - The field docs (`prefix`, `topic`, `schemas`, `encoding`) follow S-M20e.1 and S-M20e.2.
- [ ] **Step 4: Run them to see them pass,** `cargo xtask docs`, then the gates (`docs/`
  included).
- [ ] **Step 5: Commit.** `feat(config): sink.kafka.encoding protobuf`.

### Task 4: The sink writes Protobuf

**Files:** the sink crate's files of the file map; `crates/data-avalanche/src/wiring.rs`.

**Interfaces:**
- Consumes: Task 2's codec functions; Task 3's `KafkaEncoding::Protobuf`; M20d's
  `SchemaRegistry`, `RegistryConfig`, `registry_error`, `permanent`; `src/tests.rs`' helpers and
  `src/tests/avro.rs`' `REGISTRY`, `Raw`, `raw`, `id_of`, `get`, `latest`, `avro_config` (made
  `pub(super)`).
- Produces: `SchemaType`, `MessageEncoding::Protobuf`, `MessageEncoding::registry`.

- [ ] **Step 1: Write the failing tests.**
  - `registry.rs`: `a_protobuf_schema_names_its_type_and_is_kept_apart`. Against `answering(200,
    {"id":9})`:
    - two Protobuf registrations of one text answer `Ok(9)`, with one request, body
      `{"schemaType":"PROTOBUF","schema":<text>}`;
    - the same text as Avro asks again, body `{"schema":<text>}`.
    The existing calls pass `SchemaType::Avro`.
  - `src/tests/protobuf.rs` (`DATA_AVALANCHE_IT`, test-infra's registry). The tests compile the
    registry's schema by id (`/schemas/ids/<id>`, `schemaType` `"PROTOBUF"`) with `protox` and
    decode with `prost-reflect`:
    - `a_protobuf_table_s_messages_carry_the_ids_of_its_registered_schemas`:
      - c, u, d and a tombstone, every key with the `-key` subject's id and every value with
        the `-value`'s;
      - the key decodes `id` 1, and the update's `after.doc` is `"c"`; the ops are `c, u, d`;
      - an added `note` (Applied) registers a new `-value` version under a new id, the key's
        id kept; the ops are `c, u, d, c`.
    - `protobuf_tables_sharing_a_topic_register_under_their_messages_names`: under `Record` on
      `{prefix}.all`, each table's ids are its `<record>.Key` and `.Envelope` subjects', and
      its key decodes `__dbz__physicalTableIdentifier` = `<prefix>.public.<table>`.
    - `a_renumbered_field_of_another_type_halts_the_table_and_writes_nothing`: a pre-registered
      `-value` whose `Value` field 2 is `optional int64 n`. The append fails `Permanent` with
      `FIELD_SCALAR_KIND_CHANGED` and "compatibility check". No marker, no message.
    - `an_avro_table_doesn_t_turn_protobuf`: a table created under Avro; the Protobuf sink's
      `ensure_table` fails `Permanent` with "are avro" and "encoding doesn't change".
  - `wiring.rs` (`an_avro_or_protobuf_kafka_sink_takes_its_registry`, renamed): `encoding:
    protobuf` with `schema_registry: {url: "https://sr:8081"}` maps to
    `MessageEncoding::Protobuf(RegistryConfig::new("https://sr:8081"))`, and the factory builds it.
- [ ] **Step 2: Run them to see them fail:** no `SchemaType`, no `Protobuf` variant.
- [ ] **Step 3: Implement.**
  - `registry.rs`: `SchemaType`, the body by type, and the cache key `(String, SchemaType,
    String)`. The module doc names Protobuf.
  - `config.rs`: the variant, its name, `registry()`. `record.rs`'s doc lists `protobuf`.
  - `sink.rs`:
    - `build` makes the client from `encoding.registry()` for a writer.
    - `messages()`' Avro arm becomes `Avro(_) | Protobuf(_)`. It takes the key's and the value's
      texts and names from `debezium_protobuf_schemas` or `debezium_avro_schemas`, and
      registers each with its `SchemaType`. Then it calls `debezium_protobuf` or `debezium_avro`
      with the ids.
    - The invariant messages name the encoding: "the {name} writer has no schema registry
      client", "the key's schema has no name".
  - `wiring.rs`: `(Protobuf, Some(r)) → MessageEncoding::Protobuf(registry_config(r))`. `(Avro
    | Protobuf, None)` is the error naming the encoding.
  - `Cargo.toml` dev-deps: `prost-reflect`, `protox`. `tests.rs`: `mod protobuf;`.
- [ ] **Step 4: Run them to see them pass:** the gates, then `test-infra`'s `kafka` and
  `schema-registry` (`docker compose -f test-infra/compose.yaml up -d --no-deps --wait kafka
  schema-registry`) and `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka`.
- [ ] **Step 5: Confluent's own consumer.** In test-infra's `schema-registry` container, run
  `kafka-protobuf-console-consumer --bootstrap-server kafka:19094 --topic <a topic the first
  broker test wrote> --from-beginning --command-property isolation.level=read_committed
  --formatter-property print.key=true --formatter-property
  schema.registry.url=http://localhost:8081 --timeout-ms 10000`. It prints each key and envelope
  as JSON, the tombstone as `null`, and "Processed a total of N messages". Record it in
  Deviations.
- [ ] **Step 6: Commit.** `feat(sink-kafka): Protobuf messages through the schema registry`.

## After the last task

Pause (CLAUDE.md). The whole-branch review starts when Oleksii asks. Then push and open the PR
`1.4.0 M20e: Protobuf for the Kafka sink`. After the merge, the gap PR records Protobuf, K12 and
Q-M20e-1's answer. The probe compose (started for K12) stays the probe's: stop it when the
milestone no longer needs it.

## Deviations during execution

- **Task 1** (`c12ff83`, review fix `575209e`).
  - The connectors set no `topic.creation.*`, though Step 3 asked for it. The probe runs on its
    own compose broker (`kafka-44`), which creates topics itself. The plan's fact came from the
    exploratory run on test-infra's broker, and the probe README says so now.
  - The review moved K7's and K12's common code into `tests/k7/harness.rs`: the pipeline, the
    crypto provider, `Failures`, `run`, the golden writers and the PostgreSQL and MySQL cleanup.
    `probe_k7.rs` went from 857 to 678 lines and `probe_k12.rs` from 777 to 581. K7's
    behavior and golden files are unchanged; its captures weren't rerun (that would rewrite its
    golden files), so its harness path is compile-checked only.
  - `drop_slots` returns an error naming the slots still there, where it returned `Ok` after
    60 tries. `run` holds a process-wide lock, so the probes serialize without
    `--test-threads=1`.
  - PostgreSQL's `log.json` `source` carries `"server_id": null, "binlog_base": null`, K7's
    shape, where Step 3 shows two fields.
  - K12 rerun after the fix: 3 passed, the counts unchanged; the golden data differ from the
    first run only in positions and schema ids.
- **Task 2** (`2e03bbc`). Applied from the replay. The tests' RED was shown by removing the
  module's export, since the writer was copied in whole. The review was clean (six minors, fixed
  in the final wave).
- **Task 3** (`54e34fa`). `KafkaEncoding::Protobuf` broke the binary's exhaustive match in
  `wiring.rs`. A stopgap arm refused Protobuf ("isn't wired yet") until Task 4 replaced it, so
  every commit builds. The review was clean.
- **Task 4** (`24a3c77`).
  - `src/tests/protobuf.rs` has its own id-only `latest(subject) -> u32`, where the Interfaces
    named avro.rs's. Avro's helper parses the schema text as JSON, which a `.proto` isn't. Avro's
    stays private.
  - The wiring's error names the encoding with `KafkaEncoding::as_str()`.
  - Step 5, Confluent's console consumer on the first broker test's topic: 5 messages. They are
    `{"id":"1"}` with the `c`, `u` and `d` envelopes, its tombstone (`null`), and `{"id":"2"}`
    with the create after the added column (`"note":"n"`). "Processed a total of 5 messages".
  - The workspace tests: 2,236 passed. The broker run: 62 passed and 1 failed,
    `each_security_protocol_commits`. That one is environmental: this worktree isn't the checkout
    that created the broker, so its TLS files aren't here.
- **The whole-branch review** (one fix wave: `9396e3a`, `bc83b94`, `6b69d4f`).
  - **Two facts the docs lacked.** A column added before the last renumbers the fields after it,
    as a drop does. That is MySQL's `ADD COLUMN … FIRST` or `AFTER`, since the fields follow
    `ORDINAL_POSITION`. And a null array reads as an empty one, since a repeated field has no
    presence, in Debezium's output too.
    - The field docs, Hop 3c, the golden and probe READMEs, Review Focus 1 and D-M20e.1 now say
      both.
    - The spec says it too: S-M20e.6 (Schema_Change §7.1.4) and S-M20e.7 (Configuration §9.4.5),
      approved by Oleksii 2026-12-24 and applied after the review.
  - **The golden test** now compares the keys' bytes with Debezium's. New unit tests pin a
    `Decimal`'s bytes (a zero scale omitted, the digit count), a negative scale's 10-byte
    varint, and fixed-width fields without `optional` (0.0 skipped, -0.0 and NaN written).
  - **A broker test** drives a real drop that renumbers a field onto another type: `(id, doc, n)`,
    `evolve(DropColumn("doc"))` → Degraded, then the next append → `Permanent`,
    `FIELD_SCALAR_KIND_CHANGED`, nothing written.
  - **No panics.** The envelope writers (Protobuf's and M20d's Avro) return `CodecError::Shape`
    where they panicked on a field the envelope doesn't have. `debezium_protobuf` builds its
    Connect schemas once.
  - **Renames.** The config's `kafka_avro` and `avro_name` (cross.rs) are now `kafka_registered`
    and `schema_name`. Task 3's text keeps the old names.
  - Dropped as process notes or by design, per the review's triage: two branches on the encoding
    in `messages()` (the ids sit between them), the registry body's `match` on the type, and
    `drop_slots`' LIKE pattern from constants.
  - The gates after the wave: green; the workspace tests 2,240 passed. The broker run: 63 passed,
    the same environmental failure.
