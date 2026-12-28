---
updated: 2026-12-27
domain: Data Flow
tags: [v1.5, implementation-plan, m21c, kafka-source, debezium, schema-registry, avro, protobuf, decode]
resolves: [DA-SRC-42, DA-SRC-43]
---

# M21c — The Kafka Source's Decoders and the Registry — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the third milestone of 1.5.0 (`doc/v1.5/README.md` item 3). A Kafka topic's messages
become its table's changes:
- in Debezium's envelope, or an upsert topic's row (the shape Debezium's `ExtractNewRecordState`
  and our own mirror sink write);
- encoded as JSON with its schemas (`JsonConverter`, `schemas.enable`), or as Avro or Protobuf
  through a schema registry (Confluent's converters).

With them, M21b's start refusal is lifted: a `source.type: kafka` pipeline runs.

**Architecture:**
- **The decoding lives in the codec**, as the inverse of its encoders (Hop 3c), in a new
  `data-avalanche-codec::decode` module:
  - one model, Kafka Connect's: `ConnectSchema` (a type, optional, a semantic name, parameters)
    and a format-neutral `Datum`;
  - three front ends that read bytes into that model: JSON (`JsonConverter`'s
    `{schema, payload}`), Avro (a binary decoder over the registry's schema text) and Protobuf
    (the registry's `.proto` compiled by `protox`, the message read by `prost-reflect`);
  - one semantic layer that maps a Connect field to a `ColumnSchema` and a value to a
    `ColumnValue`: Hop 1 for a Kafka source (D-M21c.4);
  - the two envelopes over it (D-M21c.3).
- **The source's `Decoder` seam becomes async** and gains what M21b left out:
  - `schema(table, topic, newest)` builds a table's schema from its topic's newest message, else
    from the registry, else none (the table is skipped);
  - `decode` returns a `Reading`: the change, and the writer's columns. A failure is a halt, or a
    retry that ends the stream (the registry can't answer now).
- **`KafkaDecoder`** (new, in the source crate) realizes the seam. It reads the encoding's bytes
  through the codec and the registry, caching each registry schema by id. It also applies
  `tables.primary_key` and `tables.column_type_overrides`.
- **The stream** compares each message's writer columns with the table's:
  - a change is a `SchemaSignal` inside the message's transaction, before its change;
  - `augment` diffs the columns by name.

  A truncate streams as a truncate. A replay reads older messages into the table's schema as it
  resolved. A truncate in a replay halts the table, and so does a column added while it replays.
- **The registry client moves** from `sink-kafka` to `data-avalanche-kafka`, beside M21b's
  shared client. It gains the reads: a schema by id, a subject's latest version, references.

**Tech Stack:** Rust 1.100.1.
- **Dependencies:** no new crate in the lockfile. The codec's `jiff`, `prost-reflect` and
  `protox` move from dev-dependencies to dependencies. `data-avalanche-kafka` gains `reqwest`,
  `serde`, `serde_json` and `thiserror`, the registry's (moved with it). The binary gains
  `data-avalanche-source-kafka`, behind its `kafka` feature.
- **Touched crates:** `-codec`, `-kafka`, `-sink-kafka`, `-source-kafka`, `-config`,
  `-pipeline`, `data-avalanche`, `xtask`.
- **What changes for users and readers:**
  - Config: `source.kafka.envelope`, `encoding` and `schema_registry`. The generated reference
    pages are regenerated.
  - A Kafka pipeline starts.
  - The KS-P1 halt's text says how to recover.
  - Not changed: the API, `openapi.json`, the console, the wire and the table formats.
- **No new `HaltReason` variant** (the rollback rule, D-M21b.6): decode failures use
  `TABLE_NOT_REPLICABLE`, `SCHEMA_MISMATCH`, `NUMERIC_OVERFLOW`, `NO_IDENTIFIER` and
  `NULL_IDENTIFIER`.

**Spec:**
- `doc/specs/Configuration_Specification.md` §9.2.3, §13 (V-148, V-156, V-157, V-158) and the
  change list (S-M21c.1–3).
- `doc/specs/Data-Flow.md` Phase 2c (S-M21c.4).

  These patches are **approved and applied** (Oleksii, 2026-12-26, with the plan), in their own
  spec commit before Task 1.
- Design records:
  - `doc/research/Sources_and_Sinks_Expansion.md` §7 (KS-P1, KS-P3, KS-P4, KS-P5);
  - `doc/research/Type_Mapping.md` Hop 3c, its Debezium envelope and its upsert topics
    (M20b, M20f), whose inverse this is;
  - `doc/v1.5/M21b-kafka-consumer.md` (the seam, D-M21b.1; D-M21b.16 and Carried);
  - `doc/v1.5/M21a-source-capabilities.md` (the replay contract; D-M21a.7);
  - `doc/v1.5/README.md` item 3.
- Evidence: the codec's golden files (probes K7, K12, K13: Debezium 3.8 and our own encoders on
  the same changes), read back; the spike below.

## Global Constraints

- **The codec's decode API** (`data_avalanche_codec::decode`, every name re-exported there):
  > Deviation (execution): the decode types (`AvroSchema`, `Body`, `ChangeMessage`,
  > `ConnectField`, `ConnectSchema`, `ConnectType`, `Datum`, `DecodeError`, `DecodeOptions`,
  > `Envelope`, `NumericOverflow`, `ProtobufSchema`, and the constants) are also re-exported at the
  > codec's root, as CLAUDE.md asks of every public type; the functions stay in `decode`.
  - `pub struct ConnectSchema { pub kind: ConnectType, pub optional: bool, pub name:
    Option<String>, pub parameters: BTreeMap<String, String> }`, with `new(kind)`, `fields()`
    and `field(name) -> Option<(usize, &ConnectField)>`.
    > Deviation (execution): it also has `pub default: Option<Datum>`, the schema's default: a
    > field a JSON message leaves out takes it, else null if optional, else the message is
    > `Malformed` (a schema whose default doesn't fit is refused). Avro and Protobuf leave it
    > `None`: their binary encodings write every field.
  - `pub enum ConnectType { Int8, Int16, Int32, Int64, Float32, Float64, Boolean, String, Bytes,
    Array(Box<ConnectSchema>), Map(Box<ConnectSchema>, Box<ConnectSchema>),
    Struct(Vec<ConnectField>) }`; `pub struct ConnectField { pub name: String, pub schema:
    ConnectSchema }`.
  - `pub enum Datum { Null, Bool(bool), Int(i64), Float32(f32), Float64(f64), String(String),
    Bytes(Vec<u8>), Array(Vec<Datum>), Map(Vec<(Datum, Datum)>), Struct(Vec<Datum>) }` (a
    struct's values in its fields' order).
  - `pub enum Envelope { #[default] Debezium, Upsert }`; `pub enum NumericOverflow { #[default]
    String, Error }`.
  - `pub struct DecodeOptions { pub envelope: Envelope, pub numeric_overflow: NumericOverflow,
    pub column_types: BTreeMap<String, LogicalType> }`, `Clone + Default`. `column_types` is one
    table's overrides, by column name.
    > Deviation (execution, the whole-branch review): it also has `pub scalar_key:
    > Option<String>`, the table's identifier column when the identifier is one column
    > (`KafkaDecoder` sets it from `tables.primary_key`, else from the resolved identifier). An
    > upsert topic's tombstone whose key is a scalar (`ExtractField$Key`) is a delete of that
    > column, the key its value read through the column's type; without it, `Malformed`: "a
    > tombstone whose key is a scalar, which names no column: tables.primary_key must name its
    > one column". So a keyless changelog table of a scalar-keyed upsert topic reads its rows,
    > but its first tombstone halts `TABLE_NOT_REPLICABLE` until `tables.primary_key` names one
    > column (as does an identifier of several columns).
  - `pub enum DecodeError { Malformed(String), Value { column: String, detail: String },
    Overflow { column: String } }` (`thiserror`).
  - `pub struct ChangeMessage { pub body: Body, pub columns: Option<Vec<ColumnSchema>>, pub key:
    Option<Vec<String>>, pub commit_ts_micros: Option<i64> }`:
    - `columns` are the writer's row columns: a change's and a truncate's; `None` for a tombstone
      and an upsert topic's delete;
    - `key` is the key schema's field names, without `PHYSICAL_TABLE_FIELD`; `None` without a key.
  - `pub enum Body { Change { op: Op, before: Option<Row>, after: Option<Row> }, Truncate,
    Tombstone }`.
  - `pub const UNAVAILABLE: &str = "__debezium_unavailable_value"`; `pub const
    PHYSICAL_TABLE_FIELD: &str = "__dbz__physicalTableIdentifier"`; `pub const DELETED_FIELD:
    &str = "__deleted"`.
  - The front ends, each `-> Result<ChangeMessage, DecodeError>`:
    - `json_message(key: Option<&[u8]>, value: Option<&[u8]>, opts: &DecodeOptions)`;
    - `avro_message(key: Option<(&AvroSchema, &[u8])>, value: Option<(&AvroSchema, &[u8])>,
      opts)`;
    - `protobuf_message(key: Option<(&ProtobufSchema, &[u8])>, value: Option<(&ProtobufSchema,
      &[u8])>, opts)`.
      > Deviation (execution): the decimal rules as built (Task 7's review rounds, then the
      > whole-branch review). A `confluent.type.Decimal` or a `VariableScaleDecimal` (its shape
      > matched: `int32 scale`, `bytes value`, nothing else) is a value, required unless declared
      > `optional`. An unset one reads as null, its column still `NOT NULL` as declared: under
      > the converter's default `optional.for.nullables=false` a NULL becomes its type's default,
      > for a message an unset one (K12's README). This supersedes Task 7's round-2 refusal of an
      > unset decimal. One set without its value's bytes is refused (`DecodeError::Value`, "a
      > decimal without its value's bytes"): Confluent writes a zero as one `0x00`. A
      > `Decimal` at a scale other than its field's `scale` param is `Malformed`; a `map<…,
      > Decimal>` value has no `field_meta`, so its declared scale is 0. A null in an identifier
      > column is `KafkaDecoder`'s halt, not the codec's.
  - The schema readers:
    - `AvroSchema::parse(text: &str) -> Result<AvroSchema, DecodeError>` and `.connect() ->
      &ConnectSchema`;
      > Deviation (execution, the whole-branch review): `AvroSchema::parse_with(text,
      > references: &[(String, String)])` defines the referenced schemas' named types before
      > the root's, in any order of the list (a reference that fails is undone and tried again
      > after the others, until a pass defines none; then a reference's own error is reported
      > before one that only waits for a type no reference defined); `parse(text)` is
      > `parse_with(text, &[])`.
      > `KafkaDecoder` reads an Avro schema's references through `SchemaRegistry::references`, as
      > a Protobuf schema's.
    - `ProtobufSchema::parse(text: &str, references: &[(String, String)]) -> Result<…>` and
      `.connect(index: usize) -> Option<ConnectSchema>`;
      > Deviation (execution): a message Kafka Connect can't read is refused lazily, at its use,
      > not by `parse`: `connect(i)` gives `None` for it (or past the file's messages), and a
      > message of it is `Malformed`, so an unused recursive message refuses only itself.
      > `refusal(index) -> Option<&DecodeError>` says why (`KafkaDecoder`'s start halt carries
      > it); `message_name(bytes) -> Result<&str, DecodeError>` is the full name of the message
      > a framed message's indexes name (the columns are cached per (id, message)); and
      > `framed_connect(bytes) -> Result<&ConnectSchema, DecodeError>` (the whole-branch review)
      > is that message's schema, its body unread (the start's key schema).
    - `json_schema(v: &serde_json::Value) -> Result<ConnectSchema, DecodeError>`;
      > Deviation (execution, the whole-branch review): `json_key_schema(key: &[u8]) ->
      > Result<Option<ConnectSchema>, DecodeError>` is a JSON key's schema, its payload unread:
      > the start reads the newest keyed message's key schema alone, so an upsert topic's
      > tombstone is never read as a change there.
    - `framed(bytes: &[u8]) -> Result<(u32, &[u8]), DecodeError>` (Confluent's magic byte `0`
      and the 4-byte big-endian schema id);
    - `row_columns(value: &ConnectSchema, opts) -> Result<Vec<ColumnSchema>, DecodeError>`;
    - `key_fields(key: &ConnectSchema) -> Vec<String>`.
  > Deviation (execution): the schema bounds (Task 7's review rounds). An Avro or Protobuf
  > schema is refused (`Malformed`) when recursive, past 100_000 Kafka Connect types
  > (`MAX_SCHEMA_NODES`, every type an expansion makes counted, a named type at each use) or past
  > 64 levels (`MAX_SCHEMA_DEPTH`); a Protobuf schema's messages built together are capped at
  > 1_000_000 types (`MAX_FILE_NODES`), the message that would pass it refused. An Avro block may
  > not claim more items than bytes left. One zigzag varint decoder serves Avro and Protobuf's
  > message indexes (the whole-branch review).
- **The source's seam** (`data_avalanche_source_kafka`, re-exported at the crate root):
  - `pub enum Decoded { Change { op: Op, before: Option<Row>, after: Option<Row>,
    commit_ts_micros: Option<i64> }, Truncate { commit_ts_micros: Option<i64> }, Skip }`.
  - `pub struct Reading { pub decoded: Decoded, pub columns: Option<Arc<[ColumnSchema]>> }`,
    with `Reading::of(decoded)` (no columns).
  - `pub enum DecodeFailure { Halt(HaltReason), Retry(SourceError) }`.
  - `#[async_trait] pub trait Decoder: Send + Sync`:
    - `async fn schema(&self, table: &TableRef, topic: &str, newest: Option<RawMessage<'_>>) ->
      Result<Option<TableSchema>, SourceError>`;
      > Deviation (execution): `newest` is `Newest<'_> { value: Option<RawMessage>, keyed:
      > Option<RawMessage> }` (re-exported), the topic's newest message with a value and its
      > newest with a key (D-M21c.5's deviation).
    - `async fn decode(&self, schema: &TableSchema, message: &RawMessage<'_>) -> Result<Reading,
      DecodeFailure>`.
  - `pub enum Encoding { Json, Avro(RegistryConfig), Protobuf(RegistryConfig) }`;
    `pub struct DecoderConfig { pub encoding: Encoding, pub options: DecodeOptions, pub
    primary_key: BTreeMap<String, Vec<String>>, pub column_types: BTreeMap<String,
    LogicalType>, pub keyless: bool }`. `primary_key` is keyed by `schema.table`,
    `column_types` by `schema.table.column`; `keyless` is a changelog pipeline.
  - `KafkaDecoder::new(config: DecoderConfig) -> Result<KafkaDecoder, SourceError>`; `impl
    Decoder for KafkaDecoder`.
    > Deviation (execution, the whole-branch review): a change whose image holds a null in an
    > identifier column (the after-image; a delete's before-image) halts its table
    > `NULL_IDENTIFIER { column }`, the buffers' own code, in every encoding. A
    > registry schema id refused for good (the registry doesn't hold it or refuses it, or it
    > doesn't parse) is kept beside the parsed ones, so a halted table's later messages don't
    > ask the registry again; a transient failure isn't kept.
  - `pub(crate) const NEWEST_WINDOW: u64 = 64` (`consumer.rs`).
    > Deviation (execution, the whole-branch review): `pub(crate) const NEWEST_BATCH: usize =
    > 256`: the start reads the windows of 256 partitions at a time, each batch within its own
    > `timeouts.command`, so a pipeline of many partitions isn't held to one deadline.
- **The registry** (`data_avalanche_kafka`, re-exported there and by `sink-kafka` as before):
  - `RegisteredSchema { id: u32, kind: SchemaType, text: String, references:
    Vec<SchemaReference> }`; `SchemaReference { name, subject, version: u32 }`.
  - `SchemaRegistry::schema(id) -> Result<RegisteredSchema, RegistryError>`, cached by id (an
    id's schema never changes).
  - `latest(subject) -> Result<Option<RegisteredSchema>, RegistryError>`: `None` on 404.
  - `references(&RegisteredSchema) -> Result<Vec<(String, String)>, RegistryError>`: each
    import's name and text, read transitively.
  - `strategy() -> SubjectStrategy`.
  - A schema id the registry doesn't hold is `RegistryError::NoSchema { id }` (permanent):
    `the schema registry holds no schema with id {id}`.
    > Deviation (execution): reads have their own variants, `ReadRefused { what, status, message
    > }` (a 4xx, a redirect, a schema type that isn't Avro or Protobuf; permanent) and
    > `ReadFailed { what, status, message }` (a 5xx, a 429; transient), and `References { id,
    > detail }` refuses a reference set (more than `MAX_REFERENCES`, one import name for two
    > schemas). `pub const MAX_REFERENCES: usize = 256` caps one `references` call.
    > The whole-branch review: a 408 is transient, as a 429 is (registering too); a read's 2xx
    > whose body isn't the registry's JSON is `ReadRefused` ("schema_registry.url may not be a
    > schema registry"), while a registration's stays transient.
- **Config** (`data_avalanche_config`):
  - `KafkaEnvelope { Debezium => "debezium", Upsert => "upsert" }` (`config_enum!`, rule V-148).
  - `SourceKafka` gains `envelope: KafkaEnvelope` (default `Debezium`), `encoding:
    KafkaEncoding` (default `Json`) and `schema_registry: Option<SchemaRegistry>` (the sink's
    type).
  - The keys `source.kafka.envelope`, `encoding`, `schema_registry.{url, user, password,
    credentials_file, tls.{ca, cert, key}, subject_strategy}` are mutability PR. The password
    and `tls.key` are masked, as the sink's are.
- **Copy fixed by this plan:**
  - Schemaless JSON (`DecodeError::Malformed`): `the {key|value} has no schema: a JSON topic
    needs its messages' schemas (JsonConverter's schemas.enable)`.
  - A table without a schema at start (`skipped`): `its topic {topic} gives no schema: no message
    with a value, and no registered one`.
  - A truncate in a replay (`TABLE_NOT_REPLICABLE`): `its topic holds a truncate (partition {p},
    offset {o}), which a replay can't apply; the table can be replayed once the topic's
    retention has passed it`.
  - A column added while the table replays (`SCHEMA_MISMATCH`, the column named): `the topic's
    newest messages carry it, and the table's schema resolved before them: a re-snapshot
    resolves it again`.
  - A replayed value the table's column can't take (`SCHEMA_MISMATCH`): `a replayed message
    holds {value:?}, which the table's {type:?} column can't take`.
  - KS-P1 (the buffer's halt, `TABLE_NOT_REPLICABLE`): `a key's changes came at {a} and {b},
    whose order is unknown: the key is in two partitions of its topic (its partitions were
    added, or its key changed upstream). A re-snapshot replays the same messages; to recover,
    mirror the table from a topic that keeps each key in one partition (its changes written to a
    new topic, as a new Debezium snapshot does), or replicate it with sink.write_mode:
    changelog, which appends every change in its partition's order`.
  - A message that can't be read (`TABLE_NOT_REPLICABLE`): `a message can't be read: {detail}`.
  - The registry (`TABLE_NOT_REPLICABLE` when refused; a transient error ends the stream): `the
    schema registry: {error}`.
    > Deviation (execution): the text is the registry error's own, which already begins "the
    > schema registry".
  - A build without the `kafka` feature: "this build has no Kafka source (the \`kafka\`
    feature); other pipelines run" (the backticks are in the text, as the sink's refusal has
    them).
- **Gates** before each commit: `cargo fmt --all --check`; `cargo clippy --workspace
  --all-targets -- -D warnings`; `cargo clippy -p data-avalanche --features e2e-hooks
  --all-targets -- -D warnings`; `cargo test --workspace` (hermetic, `DATA_AVALANCHE_SKIP_GCS=1`
  locally). The Kafka and registry tests run with `DATA_AVALANCHE_IT=1` (test-infra's `kafka` on
  59092 and `schema-registry` on 58081). Task 4 also runs `cargo xtask docs`.

## Review Focus

1. **A writer's schema changes mid-stream** (a column added or dropped upstream). Expected: one
   `SchemaSignal` inside the message's transaction, before its change; none while the columns
   stay the same; `augment` gives the by-name delta. Pinned by Task 6's
   `a_changed_writer_schema_is_signalled_before_its_change`.
2. **A column added between the table's resolve and its replay's end.** Expected: the table
   halts `SCHEMA_MISMATCH` naming the column, never its replayed rows written without it. A
   column of an older writer, dropped since, is left out quietly. Pinned by Task 6's
   `a_column_added_while_the_table_replays_halts_it`.
3. **The registry unreachable mid-stream.** Expected: the stream ends `Transient` and reopens
   from the durable position; no table halts, and the message is decoded on the next run, not
   skipped. Pinned by Task 5's `a_registry_that_doesn_t_answer_is_a_retry` and
   `a_retry_ends_the_stream_and_the_message_is_read_again`.
4. **A JSON topic written without schemas** (`schemas.enable=false`, the common default).
   Expected: the table halts at start `TABLE_NOT_REPLICABLE`, the text naming `schemas.enable`.
   No inferred columns. Pinned by Task 6's `a_schemaless_json_topic_halts_at_start`.
5. **A topic without a key schema in a mirror pipeline.** Expected: `NO_IDENTIFIER` at start,
   unless `tables.primary_key` names one; in a changelog pipeline the table is read with an
   empty identifier. Pinned by Task 5's `a_keyless_topic_needs_a_key_or_a_changelog`.

## Decisions and rulings

- **D-M21c.1 — schemas come with the message or from the registry** (Oleksii, 2026-12-26, over
  also declaring columns in the config).
  - JSON must carry its Connect schemas (`schemas.enable=true`). Avro and Protobuf read the
    writer's schema from the registry by the message's id.
  - Schemaless JSON is refused (KS-P3): the table halts, its text naming `schemas.enable`.
  - There are no declared columns. The index's "or declared" is dropped.
- **D-M21c.2 — the decoding is the codec's.** It is the inverse of the codec's encoders, and
  their golden files test it both ways.
  - **Avro:** a binary decoder of our own over the schema text: zigzag integers, blocks, unions,
    named types and namespaces. `arrow-avro`'s reader builds Arrow batches by Avro logical types
    and doesn't surface the `connect.name`, `connect.type` and `connect.parameters` attributes
    Debezium's semantics live in. A message is one row.
  - **Protobuf:** `protox` compiles the registry's text, with Confluent's `meta.proto` and
    `decimal.proto` and Google's well-known types bundled. `prost-reflect` decodes the message
    the framing's indexes name.
  - **A missing import:** the registry's Protobuf text uses `confluent.field_meta` without
    importing `meta.proto` (K12's goldens). The decoder adds the import before compiling.
- **D-M21c.3 — two envelopes** (`source.kafka.envelope`, the two shapes the 1.4.0 sink writes).
  The index's "row envelope" is the upsert topic's row.
  - **`debezium`:**
    - `c` → Insert, `u` → Update, `d` → Delete, `r` → Snapshot (an upsert as a live change, as
      the buffer treats it), `t` → Truncate;
    - a tombstone (after a delete) → Skip;
    - the commit time is `source.ts_us`, else `source.ts_ms` × 1000, else the message's
      timestamp;
    - the row's columns are `after`'s schema, else `before`'s.
  - **`upsert`:**
    - a row → Update (the buffer's upsert);
    - a tombstone → Delete, the before-image being the key's fields;
    - a row whose `__deleted` is `"true"` → Delete, as `ExtractNewRecordState`'s `rewrite`
      handling marks it. `__deleted` is never a column.
  - **Heartbeats** (D-M21b.16): Debezium's heartbeats, its transaction topic and its schema-change
    topic have topics of their own (`__debezium-heartbeat.<prefix>`, `<prefix>.transaction`,
    `<prefix>`), which a `{prefix}.{schema}.{table}` template never matches. No message of a
    table's topic is a heartbeat, so nothing is skipped for one.
- **D-M21c.4 — Hop 1 for a Kafka source** (the inverse of Hop 3c; KS-P4). It is written up in
  `Type_Mapping.md` by Task 8.

  | Connect type, semantic name | Column type |
  |---|---|
  | `int8`, `int16` | `Int16` |
  | `int32`, `int64` | `Int32`, `Int64` |
  | `float`, `double` | `Float32`, `Float64` |
  | `boolean` | `Bool` |
  | `string` | `Text` |
  | `bytes` | `Bytes` |
  | `Decimal` (bytes) | `Numeric(p, s)`: `p` from `connect.decimal.precision`, else 38 |
  | `Decimal` with `p` > 38 | under `numeric_overflow_action` `string`: `Text`; under `error`: `NUMERIC_OVERFLOW` |
  | `VariableScaleDecimal` | `Text`, the decimal's digits |
  | `Date` (Debezium's or Connect's) | `Date` |
  | `Time`, `MicroTime`, `NanoTime` | `Time` |
  | `Timestamp`, `MicroTimestamp`, `NanoTimestamp` | timestamp without zone |
  | `ZonedTimestamp` | timestamp with zone (the ISO text parsed by `jiff`) |
  | `Uuid` | `Uuid` |
  | `Json` | `Json` |
  | a struct or a map | `Json` (bytes as base64) |
  | an array of primitives | `Array` of the element's type |
  | an array of arrays or structs | `Json` |
  | any other semantic name | its Connect base type |

  - **Placeholders:** Debezium's `__debezium_unavailable_value` is `ColumnValue::Unchanged`, in
    each form a column type gives it: the text, its bytes, a one-element list of the text, or the
    bytes as numbers.
  - **Nullability** is the Connect schema's `optional`.
- **D-M21c.5 — a table's schema at start.**
  - It is the writer's schema of the topic's newest message: each partition is read from
    `NEWEST_WINDOW` messages before its end, to its last message with a value, and the newest by
    timestamp across the partitions wins.
  - A topic with no such message falls back to the registry's latest version of the value's
    subject (`subject_strategy`; the record names `<topic>.Envelope` for `debezium` and
    `<topic>.Value` for `upsert`, the key's `<topic>.Key`).
  - With neither, the table is `skipped` with a warning (JSON has no registry to ask).
  - **The identifier** is the `tables.primary_key` entry, else the key schema's fields (minus
    `PHYSICAL_TABLE_FIELD`). Without either, a mirror pipeline's table halts `NO_IDENTIFIER`, and
    a changelog pipeline's is read keyless. `TableSchema::new` checks the identifier as for the
    other sources: present, NOT NULL, not floating-point, primitive.
  > Deviation (execution): the columns are the spec's newest message's; the identifier's key
  > schema is that message's key, else the newest keyed message's in the window (a Debezium
  > truncate has no key), else the registry's latest key subject.
- **D-M21c.6 — a schema change mid-stream is a signal.**
  - Each `Reading` carries the writer's columns (a JSON message parses its own; a registry
    message's are the parsed schema's).
  - When they differ from the stream's schema for the table (each column's name, type and
    nullability, in order), the stream emits `SchemaSignal { hint: Columns(…) }` inside the
    message's transaction, before its change, and reads on with the new schema. A schema
    `TableSchema::new` refuses halts the table.
  - **`augment`** builds the new schema with the cached identifier, and diffs by name:
    `AddColumn`, `DropColumn`, `ChangeType` (`narrowed: false`), `SetNotNull` and `DropNotNull`.
    A message's schema carries no column identity, so a rename is a drop and an add. §7.2 then
    classifies them as for any source.
  > Limit (the whole-branch review, DA-SRC-44, open): a multi-partition topic read with lag
  > interleaves writers from before and after an upstream `ALTER`, and each switch is a signal:
  > an added column flaps add, soft-drop, add; a widening flapped back halts `UNSAFE_DDL`. The
  > code follows the applied spec (Data-Flow Phase 2c); projecting an older writer, or signalling
  > only toward a newer one, needs a spec ruling first.
- **D-M21c.7 — a replay reads the table's schema as it resolved.**
  - Each replayed message's row is projected onto `Replay.schema` by name:
    - a column the message lacks is null;
    - one the schema lacks is left out (an older writer's, dropped since);
    - a narrower integer or `float32` is widened;
    - any other type is `SCHEMA_MISMATCH`.
  - A replay can't carry a signal, since the session refuses one for a replaying table.
  - **The replay's last message decides** whether a column the schema lacks was dropped (some
    later message lacks it) or added since the resolve (the newest messages still carry it). In
    the second case the table halts `SCHEMA_MISMATCH` instead of ending the replay, and a
    re-snapshot resolves the newer schema.
- **D-M21c.8 — a truncate in a replay halts the table** (`TABLE_NOT_REPLICABLE`, carried past
  1.5.0).
  - A replay's chunks carry row events only. A snapshot set with a truncate carries no rows
    (M21a's M3), and the rows before the truncate are in the replay already.
  - Applying it would need the replay to restart its target from the truncate. **Oleksii may
    overrule this**, for instance to have the replay drop the chunks before the truncate.
- **D-M21c.9 — decode failures.**
  - Malformed bytes → `TABLE_NOT_REPLICABLE`; a value its column can't take → `SCHEMA_MISMATCH`;
    a decimal past 38 digits under `error` → `NUMERIC_OVERFLOW`.
  - A registry that refuses (a 4xx, an unknown id) halts the table. One that can't answer now (a
    timeout, a 5xx, unreachable) is `DecodeFailure::Retry`: the stream ends `Transient`, and the
    session reopens it from the durable position, as for a broker error.
  - **Cancel safety:** a received message is kept (`KafkaStream.undecoded`) until it is decoded.
    `next` can be cancelled while it waits for the registry, and the next call decodes the same
    message. `message_owned` changes no state before its decode returns.
- **D-M21c.10 — `tables.column_type_overrides` apply as the database sources' do** (§9.3: "The
  source applies it when it decodes the column"):
  - `string` is the value's text: numbers, decimals and UUIDs as their text, dates and times as
    ISO text, a timestamp with zone with a `Z`, JSON as its text, a list as a JSON array. A byte
    column has no text: `SCHEMA_MISMATCH`.
  - A type Hop 2 already stores (`hop2_compatible`) keeps the value.
  - A lossless conversion (`core::conversion`, `ColumnValue::convert`) converts it.
  - Any other override halts the table at schema resolution (`SCHEMA_MISMATCH`, the database
    sources' text).
- **D-M21c.11 — what Protobuf loses** (K12): Confluent's Protobuf converter drops Connect's
  semantic names.
  - A date arrives as `int32`, timestamps as `int64`, and `timestamptz`, `uuid` and `jsonb` as
    `string`. The decoder can't tell them from plain numbers and text, so they land as those
    types.
  - Documented in `Type_Mapping.md` (Task 8). Reading an `int32` as a date would be an override
    beyond §9.3's conversions: carried.
- **D-M21c.12 — KS-P1 keeps the halt** (Oleksii, 2026-12-26, over ordering by Debezium's
  `source` block in 1.5.0). The halt's text says how to recover (Global Constraints). The
  `source` block's order is past 1.5.0.
- **D-M21c.13 — no `source` block passes through.** A Kafka source into a `debezium`-envelope
  Kafka sink writes no `source` block, as M21b left it (`origin: None`). Passing the upstream's
  through is past 1.5.0. *(Superseded by M21h's D-M21h.2: such an event carries a `source` block of
  our own; the upstream's still doesn't pass through.)*
- **D-M21c.14 — `Unchanged` in a replay needs no change** (M21a's note). An unchanged value in
  a replayed update keeps the replay's earlier image's value, within a chunk and across chunks.
  A key whose first replayed image is unchanged gets null, as the live stream's `carry_forward`
  does. Pinned by Task 6's `an_unchanged_value_in_a_replay_keeps_the_earlier_one`.
- **D-M21c.15 — the wiring.** The binary depends on `data-avalanche-source-kafka` behind its
  `kafka` feature, as it does on the sink. Without the feature, a Kafka source is refused with
  one sentence, as the sink is.

## Spec patches (approved and applied 2026-12-26)

**S-M21c.1 — Configuration §9.2.3.**
- **The first paragraph** gains, after "and treats each message as one transaction.":

  > A message is read in `envelope` and `encoding` (`Data-Flow.md` Phase 2c): a JSON message
  > carries its schemas, and an Avro or Protobuf message names its schema in the registry. A
  > table's schema at start is its topic's newest message's.
- **Three rows** follow `heartbeat`:

| Field | Type | Required | Default | Mutability | Notes |
|---|---|---|---|---|---|
| `envelope` | enum `debezium`\|`upsert` | no | `debezium` | PR | `debezium`: Debezium's change events (`op`, `before`, `after`, `source`); a tombstone is skipped, `op` `t` is a truncate. `upsert`: an upsert topic's rows (Debezium's `ExtractNewRecordState`, or a Kafka sink's `mirror`): a row is an upsert; a tombstone, or a row whose `__deleted` is `"true"`, is a delete. V-148. |
| `encoding` | enum `json`\|`avro`\|`protobuf` | no | `json` | PR | `json`: `JsonConverter` with `schemas.enable`. A message without its schema halts its table: schemaless JSON is never inferred. `avro`, `protobuf`: Confluent's converters, each message's schema read from `schema_registry` by its id. V-148. |
| `schema_registry.url` / `user` / `password` / `credentials_file` / `tls` / `subject_strategy` | as `sink.kafka.schema_registry`'s (§9.4.5) | with `avro` or `protobuf` | — / `topic` | PR | Required with encoding `avro` or `protobuf`, refused with `json` (V-156); V-157, V-158. `subject_strategy` names the subjects a topic without messages takes its table's schema from. The password is a secret. |

**S-M21c.2 — Configuration §13, four rules extended to the source:**
- **V-148:**
  - Path: `sink.kafka.security_protocol`, `sasl.mechanism`, `compression`, `encoding`,
    `schema_registry.subject_strategy` / `source.kafka.security_protocol`, `sasl.mechanism`,
    `envelope`, `encoding`, `schema_registry.subject_strategy`.
  - The text ends `…; schema_registry.subject_strategy ∈ {topic, record, topic_record}; the
    source's envelope ∈ {debezium, upsert}.`
- **V-156:** the path becomes `{sink,source}.kafka.schema_registry`.
- **V-157:** the path becomes `sink.kafka.schema_registry.url`, `user`, `password`,
  `credentials_file`, `tls` / `source.kafka.schema_registry.url`, `user`, `password`,
  `credentials_file`, `tls`.
- **V-158:** the path becomes `{sink,source}.kafka.schema_registry` credentials with an
  `http://` url.

**S-M21c.3 — Configuration's change list** gains:

> 40. **M21c planning (2026-12-26, S-M21c.1–2)** — `source.kafka.envelope`, `encoding` and
>     `schema_registry` (§9.2.3): the Kafka source's messages decoded; V-148, V-156, V-157 and
>     V-158 extended to the source.

**S-M21c.4 — Data-Flow Phase 2c.**
- **In the diagram**, the transaction's lines become:

  ```
  │   Begin   (txn = its partition at offset + 1)
  │   SchemaSignal (the message's writer columns differ from the table's: before its change)
  │   Change  (the decoder's: op, before, after, commit time — the source's, else the message's
  │            timestamp), or a Truncate (Debezium's op t), or a skip (a Debezium tombstone:
  │            the position advances), or the table's halt (a message that can't be decoded)
  │   Commit  (the stream's position: every partition's next offset)
  ```
- **Three paragraphs** follow **Position.**:

  > **Decode.** A message is read in `source.kafka.envelope` and `encoding` through Kafka
  > Connect's model (`research/Type_Mapping.md`, Hop 1 for a Kafka source).
  > - `debezium`: `c`, `u`, `d` and `r` are an insert, an update, a delete and a snapshot row;
  >   `t` is a truncate; a tombstone is skipped. The commit time is `source.ts_us`, else
  >   `source.ts_ms`.
  > - `upsert`: a row is an upsert. A tombstone (its key's fields the before-image), or a row
  >   whose `__deleted` is `"true"`, is a delete.
  > - JSON carries its schemas (`schemas.enable`); a message without them halts its table
  >   (`TABLE_NOT_REPLICABLE`). An Avro or Protobuf message names its writer's schema by its
  >   registry id. A registry that can't answer ends the stream, which reopens from the durable
  >   position; one that refuses halts the table.
  >
  > **Schemas.** A table's schema at start is its topic's newest message's (each partition's
  > last message with a value, the newest by timestamp across them). Without one it is the
  > registry's latest version of the topic's value subject. A topic with neither is skipped
  > with a warning. The identifier is `tables.primary_key`, else the key schema's fields;
  > without one, the table halts `NO_IDENTIFIER` in a mirror pipeline and is read keyless in a
  > changelog one. Mid-stream, a message whose writer columns differ from the table's (by name,
  > type or nullability) is preceded, in its transaction, by a schema signal of those columns.
  > Columns match by name: a rename is a drop and an add.
  >
  > **Replay.** A replayed message is read into the table's schema as it resolved, by name:
  > - a column the message lacks is null, and one the schema lacks is left out;
  > - a narrower integer or float is widened, and another type halts the table
  >   (`SCHEMA_MISMATCH`).
  >
  > If the replay's last message still carries a column the schema lacks, the column was added
  > after the resolve: the table halts (`SCHEMA_MISMATCH`), and a re-snapshot resolves it again.
  > A truncate met in a replay halts the table (`TABLE_NOT_REPLICABLE`).
- **The Order paragraph** ends: `The halt says how to recover: mirror the table from a topic
  that keeps each key in one partition, or replicate it in changelog mode, which appends each
  partition's changes in order.`

## File map

| File | Change | Task |
|---|---|---|
| `crates/data-avalanche-codec/src/decode/mod.rs` (new) | the options, errors, `ChangeMessage`, the envelopes, `row_columns`, `key_fields`; re-exports | 1 (Avro and Protobuf re-exports: 2, 7) |
| `crates/data-avalanche-codec/src/decode/connect.rs` (new) | the Connect model, `Datum`, the semantic layer (`Conv`, `column`, `convert`), the overrides, the placeholder; unit tests | 1 |
| `crates/data-avalanche-codec/src/decode/json.rs` (new) | `json_message`, `json_schema` | 1 |
| `crates/data-avalanche-codec/src/decode/avro.rs` (new) | `AvroSchema`, `framed`, `avro_message`; unit tests | 2 |
| `crates/data-avalanche-codec/src/decode/protobuf.rs` (new) | `ProtobufSchema` (Confluent's `meta.proto` and `decimal.proto` bundled), `protobuf_message` | 7 |
| `crates/data-avalanche-codec/src/lib.rs`, `Cargo.toml` | `pub mod decode`; `jiff` (Task 1), `prost-reflect` and `protox` (Task 7) to dependencies | 1, 7 |
| `crates/data-avalanche-codec/tests/decode.rs` (new) | the golden files read back | 1, 2, 7 |
| `crates/data-avalanche-kafka/src/registry.rs` (moved by `git mv` from `sink-kafka`) | the client on `crate::Tls`; `schema`, `latest`, `references`, `strategy`, `NoSchema`; tests | 3 |
| `crates/data-avalanche-kafka/src/lib.rs`, `Cargo.toml` | the registry's re-exports; `reqwest`, `serde`, `serde_json`, `thiserror`; dev `base64`, `data-avalanche-testkit`, `rcgen`, `tokio` | 3 |
| `crates/data-avalanche-sink-kafka/src/` (`lib.rs`, `config.rs`, `sink.rs`), `Cargo.toml` | the registry from `data-avalanche-kafka`, re-exported | 3 |
| `crates/data-avalanche-config/src/` (`enums.rs`, `raw.rs`, `merge.rs`, `resolved.rs`, `build.rs`, `rules/structure.rs`, `rules/domain.rs`, `registry.rs`, `field_docs.rs`, `mask.rs`) | `KafkaEnvelope`; the source's `envelope`, `encoding`, `schema_registry`; V-148, V-156–158 for both blocks | 4 |
| `crates/data-avalanche-config/tests/` (`rules/domain.rs`, `load.rs`) | the rule cases; the resolved settings | 4 |
| `xtask/src/config.rs`, `xtask/src/rules.rs`; `docs/src/content/docs/reference/configuration.md`, `validation-rules.md` | the source's registry blocks; V-148 and V-157 targets; regenerated | 4 |
| `crates/data-avalanche-source-kafka/src/decode.rs` | the async seam: `Reading`, `DecodeFailure`, `schema(…, newest)` | 5 |
| `crates/data-avalanche-source-kafka/src/kafka_decoder.rs` (new) | `Encoding`, `DecoderConfig`, `KafkaDecoder`; unit tests | 5 (Protobuf: 7) |
| `crates/data-avalanche-source-kafka/src/consumer.rs` | `NEWEST_WINDOW`, `newest_messages` | 5 |
| `crates/data-avalanche-source-kafka/src/connector.rs` | the schemas at resolve and describe (`skipped`); `augment`, `diff_by_name` | 5, 6 |
| `crates/data-avalanche-source-kafka/src/stream.rs` | async `message_owned`, `undecoded`, the retry; truncates (5); signals, the projection, the last message's check (6) | 5, 6 |
| `crates/data-avalanche-source-kafka/src/lib.rs`, `Cargo.toml` | re-exports; `data-avalanche-codec`; dev `base64` | 5 |
| `crates/data-avalanche-source-kafka/src/tests.rs`, `tests/decoder.rs` (new) | the test decoder on the new seam; the `debezium_json` module (6); the registry round trips | 5, 6, 7 |
| `crates/data-avalanche-pipeline/src/buffer.rs`, `session/snapshot.rs` | KS-P1's text; the `Unchanged`-in-replay test | 6 |
| root `Cargo.toml`, `Cargo.lock`; `crates/data-avalanche/Cargo.toml`, `src/wiring.rs` | the workspace dependency `data-avalanche-source-kafka`; the `kafka` feature; `kafka_source`; the refusal lifted (6), Protobuf (7) | 6, 7 |
| `doc/specs/Configuration_Specification.md`, `doc/specs/Data-Flow.md` | S-M21c.1–4, once approved | spec commit |
| `doc/research/Type_Mapping.md`, `doc/research/Sources_and_Sinks_Expansion.md` | Hop 1 for a Kafka source; §7 as built | 8 |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | §112; DA-SRC-42 and DA-SRC-43 ✅ | 8 |
| `doc/v1.5/README.md` | the index rows (M21b merged, M21c) | plan commit, 8 |

## Verification (where the code came from)

Spike: worktree `/private/tmp/claude-501/s/285969122695/scratchpad/m21c-spike` (local branch
`spike/claude/m21c`, from `origin/main` at `d5663b8`, never pushed). Its diff is the replay patch,
`/private/tmp/claude-501/s/285969122695/scratchpad/m21c-verify.patch`; each task's code is the
patch's part for its files (the file map).
- Tasks 5 and 6 share `stream.rs`, `connector.rs` and `tests.rs`. Task 5 takes the patch's
  stream without the column checks: `emit` and `replayed` read `Reading.decoded`, with the
  truncates and the retry. Task 6 adds the rest.
- Tasks 1, 2 and 7 share the codec's `decode/`. Task 1 leaves out `avro.rs` and `protobuf.rs`,
  their re-exports and the protobuf crates; Task 2 adds Avro, Task 7 Protobuf.
- The patch's spike tests (`spike_*`) are the plan's tests under its names. The spike's
  `decode_golden.rs` printed the golden comparisons (Task 1's divergence list is what it
  printed). The plan's `tests/decode.rs` asserts them.

Measured there, 2026-12-26 (Kafka 4.x and Confluent's registry from test-infra, on 59092 and
58081):
- `cargo fmt --all --check` passes. Both clippy runs are clean: the workspace, and `-p
  data-avalanche --features e2e-hooks`. `cargo xtask docs` rewrote the two reference pages, and
  the stale-page test passes.
- `cargo test --workspace` (hermetic, `DATA_AVALANCHE_SKIP_GCS=1`): 2,377 passed, 0 failed (before a last `clone()` that clippy removed; both clippy runs were then repeated clean, and the source crate's Kafka tests re-run).
- `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-kafka`: 45 in the crate's tests and 2
  in `tests/decoder.rs`, twice in a row; `tests/decoder.rs` three more times.
- `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka`, after the registry's move: 64 of
  65. `each_security_protocol_commits` reads the TLS material `test-infra/up.sh` writes into the
  main checkout, which a worktree doesn't have. It doesn't touch the registry, and the PR's CI
  runs it.
- **Read back from the golden files:**
  - Debezium's JSON (K7) and ours decode to the same ops, keys and commit times. The only
    differences are the encoders' known divergences (Task 1's list), and every PostgreSQL type
    is identical.
  - Debezium's Avro decodes as its JSON does, for all 20 messages of the three directories.
  - K12's Protobuf, Debezium's and ours, decodes with D-M21c.11's losses.
  - K13's upserts decode in each of the three formats.
- **The registry:** `/schemas/ids/{id}` answers `{schemaType, schema}` and
  `/subjects/{s}/versions/latest` answers `{subject, version, id, schemaType, schema}`. The
  registry accepts a Protobuf schema with Confluent's imports and no references (probed with
  plain HTTP against 58081).
- **What the spike found:**
  - The registry's Protobuf text names `confluent.field_meta` without importing `meta.proto`, and
    `protox` refuses it. Hence D-M21c.2's added import.
  - The test helper `take` counted a replay's empty last chunk as the change it waited for. The
    test now drains the replay first. It was the test's bug, not the stream's.
  - V-157's URL check ran for the sink's registry only. Hence `domain::registry`, shared by both
    blocks.
  - xtask's rule paths put a list's later items beside one branch of `{sink,source}` only. So
    V-157 spells its two blocks as `a / b`.
  - The replay's projection first dropped a column added after the resolve, silently. Hence
    D-M21c.7's last-message check, and Review Focus 2.
  - A schemaless key (the JSON scalar `1`) gave "isn't a JsonConverter message", which doesn't
    name `schemas.enable`. Every schemaless JSON now gets the copy.
  - The Avro and Protobuf round trips, run in parallel, took one time-based name on macOS's
    coarse clock, and shared a subject. The name now carries the encoding.
  - A list's `string` override first printed Rust's debug form. It is a JSON array now.
  - `ExtractNewRecordState`'s `rewrite` delete handling would have landed deletes as rows with a
    `__deleted` column. Hence D-M21c.3's reading of it.
  - `Unchanged` in a replay already behaved (D-M21c.14); a test pins it.
- **The lockfile** gains edges only: no new package.

## Tasks

### Task 1: The codec reads Kafka Connect, and JSON

**Files:**
- Create: `crates/data-avalanche-codec/src/decode/{mod.rs, connect.rs, json.rs}`,
  `crates/data-avalanche-codec/tests/decode.rs`
- Modify: `crates/data-avalanche-codec/src/lib.rs`, `Cargo.toml`

**Interfaces:**
- Produces: the codec's decode API (Global Constraints) except `AvroSchema`, `avro_message`,
  `framed`, `ProtobufSchema` and `protobuf_message`.

- [ ] **Step 1: Write the failing tests.** `tests/decode.rs` declares `mod support;` with the
  repository's `#[allow(dead_code)] // the helpers this test doesn't use`. Its tests run over the
  golden files: `tests/golden/debezium/<server>/json.jsonl`, its `log.arrow` encoded by our
  `debezium_json`, and `tests/golden/debezium-unwrap/<server>/json.jsonl`.
  - `debezium_json_reads_back_as_our_own` (pg, pg-keyed, mysql): Debezium's messages and ours
    decode to the same count, ops, keys and commit-time presence. The values are equal except
    the encoders' known divergences, which the test lists and requires to be the only ones:
    MySQL `c_bool` (`Int16` vs `Bool`), `c_ubigint` (`Int64(-1)` vs `Numeric(20,0)`), `c_set`
    (`Text` `"a,b"` vs an array); pg-keyed's delete before-image (Debezium's `n` 0 and `a` `[]`
    vs our `Null`). Every PostgreSQL type is identical.
  - `json_upserts_read_back` (the three K13 directories, `Envelope::Upsert`): a row is
    `Op::Update` with an after-image; Debezium's delete is `Op::Delete`, its before-image the
    key's fields; `key` is `["id"]`.
  - `schemaless_json_is_refused`: a value `{"id": 1}`, a value `{"schema": null, "payload":
    {"id": 1}}` and a key `1` (a JSON scalar, as a schemaless key often is) are `Malformed` with
    the copy, which names `schemas.enable`. `{"schema": {…}, "payload": null}` is a tombstone.
  - `a_placeholder_is_unchanged`: `__debezium_unavailable_value` in a text, a bytes (its UTF-8),
    a one-element string array and an int8 array (its bytes) column is `ColumnValue::Unchanged`.
  - `a_decimal_beyond_38_digits_follows_the_overflow_action`: `connect.decimal.precision` 40 is
    `Text` of its digits under `String` and `Overflow { column }` under `Error`; a precision
    absent is 38.
  - `column_type_overrides_apply` (the first pg message):
    - `c_smallint: int64` → `Int64(-32768)`;
    - `c_numeric: string` → `Text("123456789.125")`;
    - `c_date: timestamp_ntz` → `Timestamp { micros: 1797984000000000, with_tz: false }`;
    - `c_timestamptz: string` → `Text("2026-12-23T08:11:12.123456Z")`;
    - `c_int_array: string` → `Text("[1,null,3]")`;
    - `c_bytea: string` is `Value` `column_type_overrides string: a byte column has no text form`;
    - `c_text: uuid` and `c_bigint: int32` are `Value` `column_type_overrides {l} doesn't fit
      values of {t:?}; use string, a compatible type or a lossless conversion`.
  - `an_upsert_row_rewritten_as_deleted_is_a_delete`: an upsert row `{id, v, __deleted}` is a
    Delete under `"true"` and an Update under `"false"`. Neither image, nor `row_columns` of
    its schema, has `__deleted`.
  - In `connect.rs`: `big_decimals_print_their_digits_at_their_scale` (a 17-byte two's
    complement at scale 3, negative too) and `nanoseconds_floor_to_microseconds` (`-1` ns is
    `-1` µs).
- [ ] **Step 2: Run, expect the compile errors** (`cargo test -p data-avalanche-codec`): the
  module doesn't exist.
- [ ] **Step 3: Implement** to D-M21c.3, D-M21c.4 and D-M21c.10.
  - `column` plans each field once, as `(ColumnSchema, Conv)`, and `convert` reads a `Datum`
    through its `Conv`.
  - The placeholder check comes first, on the column's own conversion; an override's conversion
    looks through to it.
  - `source_type` is the semantic name, else the base type's (`int32`, `struct`, …).
  - `ZonedTimestamp` parses with `jiff::Timestamp`.
- [ ] **Step 4: Run the gates.** The codec's tests pass, then the workspace.
- [ ] **Step 5: Commit** `feat(codec): Kafka Connect messages read back — the semantic layer, the envelopes, JSON`.

### Task 2: Avro

**Files:**
- Create: `crates/data-avalanche-codec/src/decode/avro.rs`
- Modify: `crates/data-avalanche-codec/src/decode/mod.rs`, `tests/decode.rs`

**Interfaces:**
- Consumes: Task 1's model, `message` and `Side`.
- Produces: `AvroSchema`, `framed`, `avro_message`.

- [ ] **Step 1: Write the failing tests.**
  - `debezium_avro_reads_as_debezium_json` (K7's pg, pg-keyed and mysql: `avro.jsonl` with
    `avro-schemas.json`): each message decodes to the same columns (names, types,
    nullability), key, values and commit-time presence as its JSON twin.
  - `avro_upserts_read_back` (K13's three directories): as `json_upserts_read_back`.
  - In `avro.rs`:
    - `a_union_with_null_is_optional` (`["null", "long"]`, and `["long", "null"]`);
    - `named_types_resolve_in_their_namespace` (a record that refers to a named type by its
      short name inside its namespace, and by its full name outside it);
    - `framed_needs_the_magic_byte` (`[1, 0, 0, 0, 5]` and 4 bytes are `Malformed`, `[0, 0, 0,
      0, 5, 9]` is `(5, [9])`).
- [ ] **Step 2: Run, expect the compile errors.**
- [ ] **Step 3: Implement** to D-M21c.2.
  - `AvroSchema::parse` builds an arena of nodes, resolving named types by full name.
  - The Connect mapping reads `connect.type` (`int8`, `int16`), `connect.name`,
    `connect.parameters`, and the logical types `decimal`, `date`, `time-millis` and
    `timestamp-millis`.
  - `["null", T]` is an optional `T`.
  - `avro_message` refuses bytes left after the datum.
- [ ] **Step 4: Run the gates.**
- [ ] **Step 5: Commit** `feat(codec): Avro messages read back, Confluent's framing`.

### Task 3: The registry moves to the Kafka crate, and reads

**Files:**
- Move: `git mv crates/data-avalanche-sink-kafka/src/registry.rs crates/data-avalanche-kafka/src/registry.rs`
- Modify: `crates/data-avalanche-kafka/src/lib.rs`, `Cargo.toml`;
  `crates/data-avalanche-sink-kafka/src/{lib.rs, config.rs, sink.rs}`, `Cargo.toml`; `Cargo.lock`

**Interfaces:**
- Produces: the registry's reads (Global Constraints). `sink-kafka` re-exports `BasicAuth`,
  `REGISTRY_TIMEOUT`, `RegistryConfig`, `RegistryError`, `SchemaRegistry`, `SchemaType` and
  `SubjectStrategy` from `data-avalanche-kafka`, so its users don't change.

- [ ] **Step 1: Move the file and write the failing tests**, against `fake_http`:
  - `a_schema_is_read_by_id_once`: two `schema(7)` calls make one `GET /schemas/ids/7`.
    `{"schemaType": "PROTOBUF", "schema": "…", "references": [{"name": "a.proto", "subject":
    "a", "version": 2}]}` is a `RegisteredSchema` of id 7, `Protobuf`, with that reference. A
    body without `schemaType` is `Avro`.
  - `the_latest_of_an_unknown_subject_is_none`: a 404 on `GET /subjects/x-value/versions/latest`
    is `Ok(None)`; a 200 is the version's schema with its `id`.
  - `references_are_read_transitively`: a schema referencing `a.proto` (subject `a`, version 2),
    which references `b.proto`, gives both texts by import name, each read once.
  - `an_id_the_registry_doesn_t_hold_is_no_schema`: a 404 on `/schemas/ids/7` is `NoSchema { id:
    7 }`, permanent, with the copy.
- [ ] **Step 2: Run, expect the compile errors** (`cargo test -p data-avalanche-kafka`).
- [ ] **Step 3: Implement.** The client takes `crate::Tls`. `GET`s share the `register` path's
  authentication, timeout and error mapping. A 404 means `None` for a subject's version and
  `NoSchema` for an id. The sink's imports change.
- [ ] **Step 4: Run the gates**, and `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche-sink-kafka` (the sink's registry tests against test-infra's registry).
- [ ] **Step 5: Commit** `feat(kafka): the schema registry shared by the sink and the source — schemas by id, latest versions, references`.

### Task 4: The source's envelope, encoding and registry in the config

**Files:**
- Modify: `crates/data-avalanche-config/src/{enums.rs, raw.rs, merge.rs, resolved.rs, build.rs,
  rules/structure.rs, rules/domain.rs, registry.rs, field_docs.rs, mask.rs}`;
  `crates/data-avalanche-config/tests/{rules/domain.rs, load.rs}`; `xtask/src/{config.rs,
  rules.rs}`; the two generated reference pages.

**Interfaces:**
- Produces: `KafkaEnvelope`, and `SourceKafka.envelope`, `encoding` and `schema_registry`
  (Global Constraints).

- [ ] **Step 1: Write the failing tests.**
  - Rule cases in `tests/rules/domain.rs`, on the `kafka_delta` base:
    - V-148: envelope `row` is Error, `upsert` Silent; encoding `thrift` Error;
    - V-156: `avro` without a registry, and a registry with `json`, are Error; `protobuf` with a
      registry Silent;
    - V-157: a registry url `https://cdc:pw@registry` is Error;
    - V-158: a user and password over `http://` is Warning.
  - In `tests/load.rs`, `a_kafka_source_resolves_its_envelope_encoding_and_registry`:
    `envelope: upsert`, `encoding: avro` and a registry with a credentials file and
    `subject_strategy: record` resolve to those values. The defaults are `Debezium` and `Json`
    with no registry.
  - `mask::the_secret_keys_are_the_models` counts the source's registry password and `tls.key`.
  - xtask's `a_rule_names_its_key_its_block_or_neither`: V-148 names the source's `envelope`,
    `encoding` and `schema_registry.subject_strategy`; V-157 names the source's registry keys
    after the sink's.
- [ ] **Step 2: Run, expect the failures** (`cargo test -p data-avalanche-config`, `cargo test
  -p xtask`).
- [ ] **Step 3: Implement.**
  - The source's block mirrors the sink's: `structure::schema_registry` takes the encoding and
    the registry of either block.
  - `domain::registry(r, at, block, ctx)` checks the subject strategy and V-157's URL for both
    blocks, its text naming the block.
  - The rule texts follow S-M21c.2.
  - `field_docs` gains the ten keys; `subject_strategy`'s default is `Note("topic")`, as the
    sink's.
  - xtask's `BLOCKS` gains `pipelines.*.source.kafka.schema_registry` and its `.tls`. The sink's
    registry text gains "or `protobuf`".
  - Run `cargo xtask docs`.
  > Deviation (execution): `subject_strategy`'s default is `Value("topic")`, as the sink's is; the plan's "Note, as the sink's" misread it.
- [ ] **Step 4: Run the gates.**
- [ ] **Step 5: Commit** `feat(config): the Kafka source's envelope, encoding and schema registry — V-148, V-156–158 for both blocks`.

### Task 5: The async seam and `KafkaDecoder`

**Files:**
- Create: `crates/data-avalanche-source-kafka/src/kafka_decoder.rs`,
  `crates/data-avalanche-source-kafka/tests/decoder.rs`
- Modify: `crates/data-avalanche-source-kafka/src/{decode.rs, consumer.rs, connector.rs,
  stream.rs, lib.rs, tests.rs}`, `Cargo.toml`

**Interfaces:**
- Consumes: Tasks 1–3 (the codec's JSON and Avro, the registry).
- Produces: the seam, `Encoding` (`Json`, `Avro`), `DecoderConfig`, `KafkaDecoder`, `NEWEST_WINDOW`
  (Global Constraints).

- [ ] **Step 1: Write the failing tests.**
  - `tests/decoder.rs` (`DATA_AVALANCHE_IT`), `avro_through_the_registry`:
    - K7 pg's two Avro schemas are registered under a run's own `<topic>-key` and `-value` (the
      topic named by the encoding and the time, so that Task 7's Protobuf twin, run beside it,
      never shares a subject), and its messages re-framed with the new ids;
    - `schema(…, None)` (from the registry alone) equals `schema(…, Some(first message))`: 17
      columns, identifier `["id"]`;
    - the messages decode to Insert, Insert, Update, Delete and Skip, each Insert's columns equal
      to the schema's;
    - a message framed with an id the registry doesn't hold is `Halt(NotReplicable)` whose text
      names `NoSchema`'s.
  - In `kafka_decoder.rs`:
    - `a_registry_that_doesn_t_answer_is_a_retry`: with the registry at `http://127.0.0.1:9`, an
      Avro message's `decode` is `Retry(Transient)`;
    - `a_keyless_topic_needs_a_key_or_a_changelog`: a JSON message without a key gives
      `NoIdentifier` when not `keyless`; with `keyless` an empty identifier; with
      `primary_key {"public.orders": ["id"]}`, `["id"]`.
  - In `tests.rs` (`DATA_AVALANCHE_IT`):
    - `a_topic_without_messages_or_a_registry_is_skipped`: an empty topic's table is in
      `skipped` with the copy;
    - `a_retry_ends_the_stream_and_the_message_is_read_again`: a test decoder (`Flaky`) whose
      first `decode` is `Retry` ends `next` with `Transient`, with only keep-alives before it. A
      stream reopened at the same position delivers the message.
  - The test decoder (`Json`) moves to the new seam: `schema` returns `Some`, and op `t` is a
    truncate. M21b's tests are otherwise unchanged and pass.
- [ ] **Step 2: Run, expect the compile errors.**
- [ ] **Step 3: Implement** to D-M21c.5 and D-M21c.9.
  - `KafkaDecoder` reads the newest message, else the registry's latest subjects, then builds
    `TableSchema::new(table, columns, identifier)`.
  - It caches each parsed registry schema by id, and each table's options (its
    `column_types`).
  - `consumer::newest_messages(cfg, reads: Vec<(topic, partition, low, end)>, wait) ->
    BTreeMap<String, OwnedMessage>` reads each partition from `max(low, end −
    NEWEST_WINDOW)` on its own consumer, as `first_messages` does.
  - `connector::schemas` serves both `resolve_tables` and `describe_tables`.
  - In the stream:
    - `message_owned` becomes async and keeps the message in `undecoded` until it is decoded
      (D-M21c.9);
    - `Retry` ends `next` with its error;
    - a live `Truncate` is `StreamItem::Truncate { tables: [table], seq }`;
    - a truncate in a replay halts (D-M21c.8, the copy).
- [ ] **Step 4: Run the gates**, and `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche-source-kafka`.
- [ ] **Step 5: Commit** `feat(source-kafka): the decoder — JSON and Avro, the registry, the schema at start`.

### Task 6: Schema changes and replays, and the start lifted

**Files:**
- Modify: `crates/data-avalanche-source-kafka/src/{stream.rs, connector.rs, tests.rs}`;
  `crates/data-avalanche-pipeline/src/{buffer.rs, session/snapshot.rs}`; root `Cargo.toml`,
  `Cargo.lock`; `crates/data-avalanche/{Cargo.toml, src/wiring.rs}`

**Interfaces:**
- Consumes: Task 5's `KafkaDecoder`.
- Produces: `wiring::kafka_source(p) -> Result<Arc<dyn SourceConnector>, String>`.

- [ ] **Step 1: Write the failing tests.**
  - In `tests.rs`, a `debezium_json` module over `KafkaDecoder` (`Encoding::Json`) and Debezium
    JSON events built by the test (`id int64` key, `v string`, `w int32`; `source.ts_ms`
    1_700_000_000_000), all `DATA_AVALANCHE_IT`:
    - `the_schema_at_start_is_the_newest_message_s_and_a_replay_reads_older_ones_into_it`:
      - two `(id, v)` messages, then one `(id, v, w)`, resolve to `id Int64 NOT NULL, v Text,
        w Int32`, with identifier `["id"]`;
      - the replay's three rows have `w` `Null`, `Null`, `Int32(7)`.
    - `a_changed_writer_schema_is_signalled_before_its_change`:
      - after the replay, an `(id, v)` update streams as `Begin, SchemaSignal, Change(Update),
        Commit`;
      - a second one has no signal;
      - `augment` of the signal's columns gives `[DropColumn("w")]` and a schema with
        identifier `["id"]`.
    - `a_truncate_streams_with_its_source_time`: an op `t` streams as `Begin, Truncate, Commit`,
      with `Begin.commit_ts_micros` 1_700_000_000_000_000.
    - `a_truncate_in_a_replay_halts_the_table`: insert, truncate, insert; the replay gives
      `TableHalt` `NotReplicable` with the copy.
    - `a_column_added_while_the_table_replays_halts_it`: resolve on `(id, v)` messages, then an
      `(id, v, w)` message before `prepare`. The replay ends in `TableHalt` `SchemaMismatch {
      column: "w" }`, with the copy, and no last chunk.
    - `a_schemaless_json_topic_halts_at_start`: a `{"id": 1}` message; `resolve_tables` has the
      table in `halted`, `NotReplicable`, the text naming `schemas.enable`.
  - In `connector.rs`, `augment_diffs_the_columns_by_name` (hermetic): `(id, v Text, w Int32
    NULL)` to `(id, v Int64, x)` gives `ChangeType v`, `DropColumn w`, `AddColumn x`; `w` NOT
    NULL to NULL gives `DropNotNull`.
  - In `session/snapshot.rs`, `an_unchanged_value_in_a_replay_keeps_the_earlier_one` (chunk
    sizes 1 and 10): insert `(1, "x")`, an update of 1 and one of 2 with `doc` `Unchanged`;
    after the snapshot the sink has ids `[1, 2]` and `doc` `[Some("x"), None]`.
  - `a_kafka_key_from_two_partitions_halts_the_table` expects the new KS-P1 copy.
  - In `wiring.rs`, `a_kafka_source_builds_its_connector` replaces
    `a_kafka_source_is_refused_until_its_decoders_land`: the parts build, connecting to
    nothing, and the source's capabilities have `fetch_rows: false`.
- [ ] **Step 2: Run, expect the failures.**
- [ ] **Step 3: Implement** to D-M21c.6, D-M21c.7, D-M21c.12 and D-M21c.15.
  - `emit` compares the reading's columns with `schemas[topic]` (`same_columns`). A difference
    is `TableSchema::new(table, columns, identifier)` stored, and the signal queued after
    `Begin`; a refusal halts the table.
  - `replayed` projects (`project`), and keeps each replayed message's columns. At the replay's
    end, a column the last message has and `Replay.schema` lacks halts the table instead of
    the last chunk.
  - `augment` and `diff_by_name` are in `connector.rs`.
  - The wiring builds `KafkaDecoder::new(DecoderConfig { … })` from `source.kafka` and `tables`,
    with `keyless` meaning a `changelog` write mode, then `KafkaConnector::new(p,
    Arc::new(decoder))`. Until Task 7, `encoding: protobuf` returns `the Kafka source reads no
    Protobuf yet`. Without the `kafka` feature, a Kafka source gives the copy.
- [ ] **Step 4: Run the gates**, and `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche-source-kafka`.
- [ ] **Step 5: Commit** `feat(source-kafka): schema changes signalled, replays read into the table's schema; the Kafka source starts`.

### Task 7: Protobuf

**Files:**
- Create: `crates/data-avalanche-codec/src/decode/protobuf.rs`
- Modify: `crates/data-avalanche-codec/src/decode/mod.rs`, `Cargo.toml`, `tests/decode.rs`;
  `crates/data-avalanche-source-kafka/src/kafka_decoder.rs`, `tests/decoder.rs`;
  `crates/data-avalanche/src/wiring.rs`

**Interfaces:**
- Produces: `ProtobufSchema`, `protobuf_message`; `Encoding::Protobuf`.

- [ ] **Step 1: Write the failing tests.**
  - `debezium_protobuf_reads_back` (K12's three directories, Debezium's and ours): the same
    count, ops and keys. The losses of D-M21c.11 are asserted: `c_date` is `Int32`, `c_timestamp`
    `Int64`, `c_timestamptz`, `c_uuid` and `c_jsonb` `Text`. pg-keyed's `n` is required in
    Debezium's and optional in ours.
  - `protobuf_upserts_read_back` (K13's three directories): as `json_upserts_read_back`.
  - `a_field_meta_without_its_import_compiles`: K12's value schema text, which names
    `confluent.field_meta` without importing `confluent/meta.proto`, parses.
  - `tests/decoder.rs`, `protobuf_through_the_registry` (`DATA_AVALANCHE_IT`): as Task 5's Avro
    round trip, with K12 pg's Protobuf schemas and messages.
- [ ] **Step 2: Run, expect the compile errors.**
- [ ] **Step 3: Implement** to D-M21c.2.
  - Files are resolved through a chain: the schema, its references, Confluent's two bundled
    files, then `GoogleFileResolver`.
  - The framing's message indexes are read (an empty list is `[0]`), and nested indexes skip
    map entries.
  - `confluent.field_meta`'s params are the Connect parameters, and `confluent.type.Decimal` is
    a Connect `Decimal`.
  - The decoder's and the wiring's Protobuf arms replace Task 6's refusal.
- [ ] **Step 4: Run the gates**, and the Kafka tests as in Task 6.
- [ ] **Step 5: Commit** `feat(codec, source-kafka): Protobuf messages read back through the registry`.

### Task 8: The records

**Files:** `doc/research/Type_Mapping.md`, `doc/research/Sources_and_Sinks_Expansion.md`,
`doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md`.

- [ ] **Step 1:** `Type_Mapping.md` gains **Hop 1 for a Kafka source** after Hop 3c's upsert
  topics: D-M21c.4's table, the placeholder, the overrides (D-M21c.10) and Protobuf's losses
  (D-M21c.11). Bump `updated:` and add `kafka-source` to its tags.
- [ ] **Step 2:** `Sources_and_Sinks_Expansion.md` §7 as built: the decode, the schemas at start
  and mid-stream, KS-P3 refused, KS-P4 and KS-P5 as decided, KS-P1's halt kept (D-M21c.12).
- [ ] **Step 3:** The tracker gains **§112 "1.5.0 M21c: the Kafka source's decoders and the
  registry"**. Its rows and counts:
  - DA-SRC-42 ✅ (the decoders, with the schemas from the message or the registry and no
    declared columns, D-M21c.1);
  - DA-SRC-43 ✅ (KS-P1 answered by its halt; the `source` block's order past 1.5.0,
    D-M21c.12);
  - the dashboard's line and `updated:`.
- [ ] **Step 4:** The v1.5 index's M21c row: the plan as executed.
- [ ] **Step 5: Commit** `research: the Kafka source's decoders — Hop 1, §7 as built; gap: v1 §112 — M21c`.
  It carries no `[skip ci]`: it may be the head of a PR with code.

## Carried

- **Past 1.5.0:**
  - the Debezium `source` block's order for KS-P1 (D-M21c.12);
  - a truncate applied in a replay (D-M21c.8);
  - the upstream's `source` block passed through to a `debezium` Kafka sink (D-M21c.13);
  - Protobuf's lost semantic types read back by an override (D-M21c.11);
  - Debezium's transaction topic, to regroup a source transaction's messages (KS-P2).
- **To M21d:**
  - the E2E runs: Debezium → Delta in each encoding, a schema change mid-stream, the registry
    down and back;
  - the docs site's Kafka source page:
    - `schemas.enable` for JSON, and the registry for Avro and Protobuf;
    - the envelopes, and `__deleted`;
    - Protobuf's losses;
    - the schema at start and the skipped table;
    - KS-P1's recovery;
    - a truncate in a replay;
    - the overrides;
  - and M21b's items for it (its Carried);
  - a capture under Confluent's `ProtobufConverter` defaults (`optional.for.nullables=false`),
    confirming that a NULL decimal arrives unset, not as a present but empty `Decimal` (which is
    still refused).
- **To M21e:** the console's Kafka detail (M21b's).
