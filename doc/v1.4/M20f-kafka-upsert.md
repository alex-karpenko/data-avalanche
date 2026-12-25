---
updated: 2026-12-25
domain: Sink
tags: [v1.4, implementation-plan, m20f, kafka, mirror, upsert, debezium, config]
---

# M20f — Mirror Upsert Topics for the Kafka Sink — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `sink.write_mode: mirror` on `sink.type: kafka`. Each table's topic becomes an upsert
topic. A row change is one message: the row's key, and the row alone as its value. A delete is
a tombstone. The messages are what Debezium 3.8 writes through its `ExtractNewRecordState`
transform at its defaults, in JSON, Avro or Protobuf. Today the sink's capabilities refuse
mirror at start (D-M20c.9). Changelog stays the Kafka default.

**Architecture:**
- **Probe K13 first** (`prototypes/stream-capability/`, as K7 and K12 did). It runs Debezium
  3.8.0.Final with `ExtractNewRecordState` at its defaults through `JsonConverter`, Confluent's
  `AvroConverter` and its `ProtobufConverter`, on K12's workloads. It captures each converter's
  messages, the registry's schemas and our own log as the codec's golden files
  (`tests/golden/debezium-unwrap/`).
- **The codec** (`debezium_upsert.rs`): a mirror's `TableChangeSet` becomes its upsert topic's
  messages: the deletes' tombstones first, then the rows.
  - The key is the `debezium` envelope's `Key`. The value is the envelope's `Value` struct as a
    required top-level struct, `<topic>.Value`.
  - Three writers (`upsert_json`, `upsert_avro`, `upsert_protobuf`) share it, and so do the
    schema functions. They reuse the envelope's schema code (`key_schema`, `image_schema`,
    `unavailable`).
- **The sink** implements `Sink::commit`. A change set is one Kafka transaction of its messages
  and the table's marker record, as an append is. The fence, the guard, the start's read and the
  error mapping are M20c's.
  - The marker record keeps the table's write mode, so a table never changes mode.
  - A truncate halts the table. A created topic is compacted. A keyless table is refused.
  - `append` is refused in mirror and `commit` in changelog. The capabilities declare both
    modes.
- **The config:** V-161 refuses `tombstones: false` with a mirror. The wiring passes
  `sink.write_mode` to the sink.

**Tech Stack:** Rust 1.100.1; nothing new in the lock. Probe K13 uses `compose.yaml`'s Debezium
Connect 3.8.0.Final, Confluent's Avro and Protobuf converters 8.4.1 and the probe's registry
8.4.1 (port 58181), with test-infra's PostgreSQL 19 and MySQL 9.7. The sink's tests use
test-infra's broker and registry.

**Spec:**
- `doc/specs/Configuration_Specification.md` §9.4, §9.4.5, §13, §15: **patched**,
  S-M20f.1–4 (approved by Oleksii, 2026-12-25, with the plan).
- `doc/specs/Data-Flow.md` Phase 4 (the sink contract, the Kafka realization): **patched**,
  S-M20f.5.
- `doc/specs/System-Overview.md` (the Sink line): **patched**, S-M20f.6.
- `doc/specs/Schema_Change_Detection_and_Evolution.md` §7.1.4: **patched**, S-M20f.7.
- Design records:
  - `doc/v1.4/M20c-kafka-sink.md` (D-M20c.9: mirror refused at start until M20f; D-M20c.15,
    the shared topic's key; D-M20c.16, the marker key);
  - `M20d-kafka-registry.md` (D-M20d.4, a table keeps its encoding; D-M20d.6, the registry
    before the transaction);
  - `M20e-kafka-protobuf.md` (D-M20e.2, D-M20e.5);
  - `M20b-kafka-probes.md` (D-M20b.3, the divergences; D-M20b.4, the TOAST placeholder;
    D-M20b.7, tombstones).
- Research: `doc/research/Type_Mapping.md` Hop 3c (the envelope, the divergences, the TOAST
  placeholder; Task 2 adds "Upsert topics"), and `doc/research/Sources_and_Sinks_Expansion.md`:
  - §3.1 (mirror: "Kafka upsert topic (key = PK, value = row, tombstone = delete)");
  - §3.2 ("Mirror-on-Kafka: no clear exists… declare it as a capability that refuses");
  - §5 (`write_mode: mirror (upsert topic)`; `cleanup.policy` `compact` for upsert topics);
  - §11.2 (K13 added).
- Evidence: the verification below (V1–V8).

## Global Constraints

- **Names (codec, re-exported at its root):**
  - `UpsertJson { schemas: bool, table_in_key: bool }`, and `upsert_json(cs: &TableChangeSet,
    source: &DebeziumSource, opts: &UpsertJson) -> Result<Vec<KafkaMessage>, CodecError>`.
  - `UpsertAvro { key_schema_id: u32, value_schema_id: u32, table_in_key: bool }`, and
    `upsert_avro_schemas(cs, source, table_in_key: bool) -> Result<AvroSchemas, CodecError>`
    and `upsert_avro(cs, source, opts: &UpsertAvro)`.
  - `UpsertProtobuf { key_schema_id: u32, value_schema_id: u32, table_in_key: bool }`, and
    `upsert_protobuf_schemas(cs, source, table_in_key) -> Result<ProtobufSchemas, CodecError>`
    and `upsert_protobuf(cs, source, opts: &UpsertProtobuf)`.
  - The schemas' `key` and `key_name` are always `Some`: an upsert topic's table has a key.
- **Names (crate-private in the codec):**
  - `debezium.rs`:
    - `key_schema(key_columns: &[&Field], topic: &str, table_in_key: bool) ->
      Result<Option<ConnectSchema>, CodecError>`, which `Envelope::key_schema` now calls;
    - `image_schema(value_columns: &[&Field], key_columns: &[&Field], topic: &str, optional:
      bool) -> Result<ConnectSchema, CodecError>` (`<topic>.Value`), which `value_schema` calls
      with `true`;
    - `unavailable`, made `pub(crate)`.
  - `debezium_upsert.rs`:
    - `Upsert<'a> { key: Vec<Cell<'a>>, row: Option<Vec<Cell<'a>>> }`;
    - `Upserts<'a> { topic, key_columns, value_columns, messages }`, with `key_schema(table_in_key)`
      (an error when the table has no key) and `value_schema()` (`image_schema(…, false)`);
    - `upserts(cs, source) -> Result<Upserts, CodecError>`.
- **Names (core, re-exported):**
  - `WriteMode::as_str(self) -> &'static str` (`"mirror"`, `"changelog"`) and `Display`.
  - `check_set_columns(identifier: &[String], schema: &Schema, cs: &TableChangeSet) -> Result<(),
    SinkError>`: `check_log_columns`' check on a set, sharing its private `check_columns`.
- **Names (sink crate):**
  - `KafkaSinkConfig.write_mode: WriteMode`, default `Changelog`.
  - `MarkerRecord.write_mode: String` with `#[serde(default = "changelog")]`, and
    `MarkerRecord::new(pipeline, topic, encoding, write_mode: WriteMode, schema, identifier)`.
- **The message order:** every delete's tombstone, then every upserted row, each batch in its
  order. A set holds each key once, and a key change is the old key's delete and the new key's
  upsert (the buffer's collapse), so the old key's tombstone precedes the new row, as Debezium
  writes them (K13).
- **The value:** the set's non-lineage columns in its schema's order (D-M20f.5). A masked cell
  is the placeholder, in its type's form (D-M20f.3). No headers.
- **The texts** (verbatim; the tests match on their parts):
  - **The truncate:** "table {table}: a truncate can't be written to its upsert topic {topic}:
    Kafka can't clear a topic, and the sink doesn't know every key it holds. Delete and re-create
    the topic, then re-seed the pipeline".
  - **A keyless spec:** "table {table} has no key: an upsert topic's messages are keyed
    (write_mode mirror)".
  - **The mode check:** "table {table}: its topic {topic} was written in write_mode {theirs}, and
    sink.write_mode is {mode}: a table keeps the mode it was created with (write to another
    sink.prefix, or re-seed the pipeline)".
  - **The wrong method:** "…a mirror's commit needs write_mode mirror" and "…an append needs
    write_mode changelog".
  - **The warning:** "the upsert topic {topic} isn't compacted (cleanup.policy {policy:?}): it
    keeps every row's every version; set cleanup.policy=compact".
  - **V-161:** "with write_mode mirror a delete is a tombstone (the key, a null value):
    sink.kafka.tombstones can't be false".
- **Error mapping:** M20c's and M20d's. A codec refusal, a truncate, a keyless spec, another mode
  and an oversized message are `Permanent`, and halt the table `SINK_REJECTED`.
- **Gates** (before each commit):
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`.
  - Task 1, in the probe crate: `cargo clippy --features k13 --tests -- -D warnings`.
  - Task 3: `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka`, with test-infra's
    `kafka` and `schema-registry` up.
  - Task 4: `cargo xtask docs` and `npm run build` in `docs/`.
  - One commit per task, plus the plan and spec commits.

## Review Focus

1. **A dropped or renamed column.** The sink's table keeps the old column: `evolve` only adds to
   the marker record's schema. If the value took the table's columns, every later row would
   carry the dropped column as null, and a renamed one under both names. The value takes the
   set's columns (D-M20f.5), as Debezium's after-image and the changelog's events do, so later
   rows lack it (Schema_Change §7.1.4). In Avro the next row registers a schema without the field
   (BACKWARD passes a drop, K6). In Protobuf a drop renumbers the fields after it, as in changelog
   (M20e). Pinned: `a_dropped_column_leaves_the_later_rows` (the broker) and
   `the_value_has_the_set_s_own_columns` (the codec).
2. **A table written in the other mode.** A changelog topic holds events, not rows. A mirror
   writing into it would mix both, and a reader couldn't tell them apart. The marker record
   keeps the mode, and the other mode's `ensure_table` and `commit` halt the table. A record
   from before M20f has no `write_mode`: it reads as changelog, since no earlier build wrote a
   mirror. Pinned: `a_table_keeps_the_write_mode_it_was_created_with` and
   `a_record_without_a_write_mode_is_a_changelog_s`.
3. **A truncate**, from the stream or a snapshot job. Kafka has no clear, and the sink doesn't know
   every key the topic holds, so it can't write tombstones for them (D-M20f.2). It halts the
   table and writes nothing, neither the set's rows nor the marker. Pinned:
   `a_truncate_halts_a_mirror_table_and_writes_nothing`.
4. **A topic that isn't compacted.** An upsert topic that deletes keeps every version of a row
   until retention drops it, the latest one included. A topic the sink creates is compacted
   unless `topic_config` sets `cleanup.policy`. An existing one is used, with a warning: it
   isn't wrong, only costly (D-M20f.4). Pinned:
   `an_upsert_topic_is_created_compacted_unless_topic_config_says_otherwise`.
5. **Debezium's JSON delete.** Through `JsonConverter`, Debezium's delete is the value's schema
   with a null payload, not a tombstone (K13). A consumer that tells a delete by
   `payload == null` sees a null value from us. We write a tombstone in all three formats, so
   compaction drops the key (D-M20f.1). Pinned: `the_captures_are_whole_and_deletes_are_tombstones`,
   which asserts our tombstone where Debezium's JSON payload is null and where its Avro and
   Protobuf tombstones are. Beside these: an oversized row halts the table and writes nothing
   (`an_oversized_row_halts_a_mirror_table_and_writes_nothing`).

## Decisions and rulings

- **D-M20f.1 — The value is Debezium's unwrapped record (decided by Oleksii, 2026-12-25, as
  recommended).**
  - What `ExtractNewRecordState` writes at its defaults: the envelope's `after` struct as the
    value (`<topic>.Value`), and the envelope's `Key` as the key.
  - A delete is a tombstone. A key change is the old key's tombstone, then the new key's row.
  - Probe K13 captures it in JSON, Avro and Protobuf, and the golden tests match it apart from
    D-M20b.3's divergences and one new one: Debezium's JSON delete isn't a tombstone (Review
    Focus 5). A tombstone in every format keeps compaction the same.
  - The alternatives were rejected: a flat row with our lineage columns (no consumer expects it),
    or the full envelope keyed by the PK (a changelog in disguise, which compaction would cut
    down to its last event).
- **D-M20f.2 — A truncate halts the table (decided by Oleksii, 2026-12-25, as recommended).**
  `SINK_REJECTED`, with the fix in the reason. It covers a snapshot job's truncate as well.
  Tombstones for the keys we know would leave the rest, and skipping the truncate would leave
  rows the source no longer has. Both are wrong in silence.
- **D-M20f.3 — Unchanged TOAST is Debezium's placeholder (decided by Oleksii, 2026-12-25, as
  recommended).** `__debezium_unavailable_value`, in its type's form, as in the envelope
  (D-M20b.4, K7). K13 measured the same placeholders in the unwrapped rows. A compacted topic
  keeps only the last row, so a consumer can't recover the value from an earlier one. The docs
  (M20g) recommend `REPLICA IDENTITY FULL` or `source.toast_strategy: re_query`.
- **D-M20f.4 — Compaction (decided by Oleksii, 2026-12-25, as recommended).** A table topic the
  sink creates in mirror gets `cleanup.policy=compact`, unless `topic_config` sets
  `cleanup.policy`. An existing topic that isn't compacted is accepted, with a warning, once per
  producer (`topic_facts`).
- **D-M20f.5 — The value has the set's own columns (a ruling, found in verification).**
  - The columns are those the source had at the change: the set's schema without the lineage
    columns. They aren't the columns the sink's table holds.
  - The table keeps a dropped or renamed column, but Debezium's after-image doesn't, and neither
    do the changelog's events (Review Focus 1).
  - `check_set_columns` still refuses a set with a column the table doesn't have (evolve first).
  - The first verification pass took the table's columns. The drop test showed the dropped
    column written as null forever, against Schema_Change §7.1.4.
- **D-M20f.6 — V-161 (a ruling).** `sink.kafka.tombstones: false` with `write_mode: mirror` is
  a config error. A mirror's delete *is* its tombstone. Without it, a mirror would drop deletes
  in silence.
- **D-M20f.7 — One transaction per table commit, as an append.**
  - The order: `commit` checks that the sink is a writer and the mode, then validates the set,
    then checks that the position is the set's end and the pipeline is the sink's.
  - Then, under the writer's state lock: the live producer (none: `Fenced`), the table's record
    (none: `NoTable`), `check_record`, the record's epoch fence, the guard
    (`CommitMarker::covers`), then `check_set_columns`.
  - Then the truncate halt, then `topic_facts` (the compaction warning), then the messages (none
    for an empty set), then the size check.
  - The record's marker is the union of the stored position and the set's, or a reposition's
    own. The sequence counts commits that wrote messages.
  - `transact` is M20c's, unchanged: a lost answer is resolved by the next start's read
    (`SkippedCovered`).
- **D-M20f.8 — The messages that named "another topic".** A changed topic template halts the
  table first ("a table's topic doesn't change"), so pointing at another topic was no way out.
  The mode check's text and M20d's encoding check's text now name only `sink.prefix` (and the
  setting itself, or a re-seed).
- **D-M20f.9 — Not in M20f:**
  - Debezium's headers (`__debezium.oldkey`, `newkey`, `context.*`);
  - the transform's options (`delete.tombstone.handling.mode: rewrite`, `add.fields`);
  - a mirror without a key (a topic keyed by nothing can't be compacted);
  - batch messages;
  - the docs site's Kafka page, the E2E run and the console's text: M20g.

## Spec patches (approved by Oleksii, 2026-12-25; applied in the spec commit after the plan's)

The patches are also a script that applies each one to copies of the four specs. Each old text
occurs exactly once: `/private/tmp/claude-501/s/285969122695/scratchpad/m20f-spec.py`, with its
diff in `…/m20f-spec.diff`.

- **S-M20f.1 — Configuration §9.4, the `write_mode` row.** "`kafka`: `mirror` (upsert topics)
  isn't implemented yet: the sink's capabilities refuse it at start (§11.2)." becomes
  "`kafka`: `mirror` writes upsert topics (§9.4.5)."
- **S-M20f.2 — Configuration §9.4.5 `sink.kafka`.**
  - **The intro's first sentence** becomes: "In `changelog` (the default) every change as a
    Debezium message (JSON, Avro or Protobuf, the `debezium` envelope, `Type_Mapping.md` Hop 3c)
    in the table's topic. In `mirror` an upsert topic: each row change one message keyed by the
    row's identifier, its value the row alone (`<topic>.Value`, as Debezium's
    `ExtractNewRecordState` writes it at its defaults), a delete a tombstone. A mirror's table
    needs an identifier; a truncate halts the table (`SINK_REJECTED`: Kafka can't clear a
    topic); a cell PostgreSQL left out (unchanged TOAST) that the pipeline can't fill carries
    Debezium's placeholder `__debezium_unavailable_value` (`REPLICA IDENTITY FULL` or
    `source.toast_strategy: re_query` avoid it). Both: `Data-Flow.md` Phase 4, Kafka
    realization." The rest of the intro is unchanged.
  - **`tombstones`** gains: "In `mirror` the tombstone is the delete: `false` is an error
    (V-161)."
  - **`schema_registry.subject_strategy`:** "(`<prefix>.<schema>.<table>.Key` and `.Envelope`,
    or `.Value` in `mirror`)".
  - **`topic_config`** gains: "In `mirror` a created topic is compacted (`cleanup.policy`
    `compact`) unless this sets `cleanup.policy`; an existing topic that isn't compacted is used,
    with a warning."
- **S-M20f.3 — Configuration §13**, a row after V-160: "| V-161 | `sink.kafka.tombstones`, when
  `sink.write_mode` = mirror | Not false: an upsert topic's delete is a tombstone (the key, a
  null value), so that compaction drops the key. | error | pipeline |".
- **S-M20f.4 — Configuration §15**, item 37: "**M20f planning (2026-12-25, S-M20f.1–4)** —
  `sink.write_mode: mirror` on `kafka` writes upsert topics (§9.4, §9.4.5); `tombstones: false`
  with it is an error (**V-161**)."
- **S-M20f.5 — Data-Flow, Phase 4.**
  - **The sink contract**, item 1 gains: "Kafka's upsert topics can't be cleared: a `truncate`
    halts the table (Kafka realization, mirror mode)." Item 2's mirror sentence gains: "Kafka's
    upsert topics append, so there the marker record in the transaction is the basis, as in
    changelog."
  - **The Kafka realization's first sentence:** "Debezium change events in Kafka topics (probes
    K1–K5; M20c), or in mirror mode upsert topics (probe K13; M20f)."
  - **After its item 5, a new paragraph**, "Mirror mode (`write_mode: mirror`, M20f)". A
    `TableChangeSet` is committed as changelog's log is appended: one transaction of the set's
    messages and the marker record, after the fence and the guard (a marker that covers the
    set's position: `SkippedCovered`), items 1–3 and 5 unchanged. Then five items:
    1. **Messages:**
       - `upsert_json`, `upsert_avro` or `upsert_protobuf` (Hop 3c, upsert topics);
       - the deletes first, each a tombstone (the key, a null value);
       - then each upserted row, keyed by its identifier, its value the row alone as Debezium's
         `ExtractNewRecordState` writes it at its defaults (`<topic>.Value`; in Avro and
         Protobuf registered as item 4 says);
       - the value has the set's own columns: a column dropped since is no longer in it;
       - a cell PostgreSQL left out (unchanged TOAST) carries `__debezium_unavailable_value`;
       - no headers are written.
    2. **Truncate:** a set that truncates, a snapshot job's truncate among them, halts the table
       (`SINK_REJECTED`) and writes nothing. Kafka can't clear a topic, and the sink doesn't
       know every key the topic holds. The way out is a new topic and a re-seed.
    3. **Topics:** a table needs an identifier (a keyless one halts). A topic the sink creates
       is compacted (`cleanup.policy` `compact`) unless `topic_config` sets `cleanup.policy`;
       an existing topic that isn't compacted is used, with a warning.
    4. **The mode is the table's:** the marker record keeps the write mode the table was
       created with, and a pipeline of the other mode halts the table (`SINK_REJECTED`). A
       record without one, written before M20f, is a changelog's.
    5. **A set without rows** (a reposition, or every change already covered) writes the marker
       record alone.
- **S-M20f.6 — System-Overview, the Sink line.** "From 1.4.0: Debezium change events in Kafka
  topics (`sink.type: kafka`, changelog mode only)." becomes "From 1.4.0: Debezium change events
  in Kafka topics, or upsert topics in mirror mode (`sink.type: kafka`)."
- **S-M20f.7 — Schema_Change §7.1.4**, after the first paragraph's first sentence: "In mirror
  mode (upsert topics, M20f) the schema is the row's, `<topic>.Value`, and evolves the same way: a
  row carries the columns the source had at the change." The four outcomes after it are
  unchanged.
- Each patched spec's `updated:` becomes 2026-12-25.

## File map

| File | Task | Change |
|---|---|---|
| `prototypes/stream-capability/{Cargo.toml,README.md}`, `tests/probe_k13.rs` (new) | 1 | the `k13` feature; K13 |
| `crates/data-avalanche-codec/tests/golden/debezium-unwrap/{pg,pg-keyed,mysql}/*`, `README.md` (new) | 1 | the capture (the probe writes the data files) |
| `crates/data-avalanche-codec/src/{debezium,debezium_upsert (new),debezium_json,debezium_avro,debezium_protobuf,lib}.rs` | 2 | the shared upsert core, three writers, the schema helpers |
| `crates/data-avalanche-codec/tests/debezium_upsert_golden.rs` (new) | 2 | the golden test |
| `doc/research/Type_Mapping.md` | 2 | Hop 3c: "Upsert topics" |
| `crates/data-avalanche-core/src/{sink,append,lib}.rs` | 3 | `WriteMode::as_str`, `Display`; `check_set_columns` |
| `crates/data-avalanche-sink-kafka/src/{config,record,sink,tests}.rs`, `src/tests/{mirror (new),avro,protobuf}.rs` | 3 | the write mode, the record's mode, `commit`, compaction; the tests |
| `crates/data-avalanche/src/wiring.rs` | 3 | `write_mode` mapped; the wiring tests |
| `crates/data-avalanche-config/src/{rules/cross,registry,field_docs}.rs`, `tests/rules/cross.rs` | 4 | V-161; the field docs |
| `docs/src/content/docs/reference/{configuration,validation-rules}.md` | 4 | regenerated |
| `doc/research/Sources_and_Sinks_Expansion.md` | 4 | §11.2 K12 and K13; §12's milestones as regrouped |
| `doc/specs/*` | spec | S-M20f.1–7, after approval |
| `doc/v1.4/M20f-kafka-upsert.md`, `doc/v1.4/README.md` | plan | this plan; the index row |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | merge | M20f recorded (its own gap PR) |

## Verification (where the code came from)

Replayed 2026-12-25 in a scratch worktree detached at `origin/main` (`5088b51`), nothing pushed;
Tasks 1–4 applied together: 51 files changed, 5 of them new besides the golden data (the patch:
`/private/tmp/claude-501/s/285969122695/scratchpad/m20f-verify.patch`, binary golden files
included; `git apply --check` passes on `5088b51`). The probe compose was up (its registry on 58181), with test-infra's `kafka`,
`schema-registry`, `postgres-19` and `mysql-97` running.

- **V1, K13:** both tests passed in 46.6 s.
  - `pg`: 4 events; JSON 4 messages (0 tombstones), Avro 4 (1), Protobuf 4 (1).
  - `pg-keyed`: 4 events; JSON 5 (0), Avro 5 (2), Protobuf 5 (2).
  - `mysql`: 5 events; JSON 6 (0), Avro 6 (2), Protobuf 6 (2).
  - The run ended "no k13% … left". `cargo clippy --features k13 --tests -- -D warnings`:
    clean.
- **V2, the golden tests:** `the_captures_are_whole_and_deletes_are_tombstones`,
  `json_upserts_match_debezium`, `avro_schemas_match_debezium`, `avro_upserts_match_debezium`,
  `protobuf_schemas_match_debezium` and `protobuf_upserts_match_debezium` passed.
  - The JSON tombstone count of 0 led to the new divergence: Debezium's JSON delete is a schema
    with a null payload.
  - Mutations: a value made optional is caught by the JSON test (Avro's and Protobuf's top-level
    output doesn't show it). The placeholder turned into null is caught by three tests.
- **V3, the codec's unit tests:** 44 passed, the five new ones among them:
  - `deletes_come_first_as_tombstones_then_the_rows`;
  - `the_value_has_the_set_s_own_columns`, raw text `{"id":1,"n":7,"b":"AQI="}`;
  - `a_key_column_the_set_lacks_is_refused`;
  - `a_set_without_a_key_is_refused`;
  - `a_shared_topic_s_key_names_its_table`.
- **V4, the broker** (`DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka`): 74
  passed, the ten mirror tests among them, beside M20c–M20e's. One test failed for the scratch tree's own reason, as
  in M20e: `each_security_protocol_commits` reads the broker's TLS files from the checkout that
  created the broker.
- **V5, D-M20f.5:** the first pass took the value's columns from the table.
  `a_dropped_column_leaves_the_later_rows` then read `{"id":2,"doc":"b","note":null}` after the
  drop. With the set's columns it reads `{"id":2,"doc":"b"}`, and the golden tests are unchanged.
- **V6, V-161:** four cases (an error; silent with `true`, by default, and in changelog). The
  mutation `Some(false)` → `Some(true)` fails the error case and the `true` case.
- **V7, the gates:** `cargo fmt --all --check` and both clippy runs: clean. `cargo test
  --workspace`: 2,264 passed, 0 failed (M20e's head: 2,240). `cargo xtask docs` rewrote
  both reference pages; `npm run build` in `docs/`: 33 pages. The probe crate: `cargo clippy
  --features k13 --tests -- -D warnings` and `cargo fmt --check` clean (the first run flagged a
  `type_complexity`, fixed with the crate's `Headers` alias).
- **V8, the spec patches:** the script applied all 17 replacements to copies of the four specs,
  each old text found exactly once.

## Tasks

### Task 1: Probe K13 — Debezium's unwrapped records, the codec's upsert golden files

**Files:** the probe crate's files of the file map; the golden directory (written by the probe)
and its README.

**Interfaces:**
- Consumes: `tests/k7/harness.rs` (`Failures`, `pipeline`, `pg`, `named`, `merged`,
  `write_framed`, `write_log`, `write_schemas`, `drop_slots`, `binlog_dumps`, `slots_active`,
  `pg_leftovers`, `install_crypto_provider`, `MYSQL_URL`) and `tests/k7/ours.rs` (`start_ours`,
  `read_ours`); `stream_capability::k7` (`Connect`, `read_topic`, `read_topic_headers`,
  `subject_schema`, `subjects`, `topics`, `delete_topics`, `delete_subjects`); K12's fixtures.
- Produces: `crates/data-avalanche-codec/tests/golden/debezium-unwrap/<dir>/{log.arrow,
  log.json,json.jsonl,avro.jsonl,avro-schemas.json,protobuf.jsonl,protobuf-schemas.json}` for
  `pg`, `pg-keyed` and `mysql`. Task 2 reads them.

- [ ] **Step 1: Write `tests/probe_k13.rs`** (`#![cfg(feature = "k13")]`; `Cargo.toml`: `k13 =
  ["k7"]`, and the k12 and k13 commands in its comment).
  - **The fixtures and workloads:** K12's, on `k13_pg` and `k13_my`.
  - **The connectors:** three per server, one per converter (`FORMATS`: `j` JSON with
    schemas, `a` Avro, `p` Protobuf with `optional.for.nullables=true`).
    - Names and prefixes `k13-pg<f>` / `k13pg<f>` and `k13-my<f>` / `k13my<f>`; MySQL server
      ids 184091–184093, ours 184090.
    - Each has `snapshot.mode=no_data`, `tombstones.on.delete=true`, and `transforms=unwrap` with
      `transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState`, nothing else on it.
  - **Our source:** a changelog pipeline, as in K7.
  - **`write_golden`** writes:
    - `log.arrow` and `log.json`, `source.name` the JSON connector's;
    - `json.jsonl`, each line `{"key", "value", "headers"}`;
    - the framed Avro and Protobuf messages, base64;
    - the `-key` and `-value` subjects' `{id, schema}`.
  - **The tests:** `k13_capture_postgresql` (`pg`, `pg-keyed`) and `k13_capture_mysql`, with V1's
    counts.
  - **The cleanup** runs on failure too: the connectors, slots, publications, the `k13_*`
    schemas and database, and the `k13` topics and subjects. Then a leftover check over every
    `k13` name.
- [ ] **Step 2: Run it.** `docker compose -f compose.yaml up -d --wait`, then `cargo test
  --features k13 --test probe_k13 -- --nocapture --test-threads=1`. Expect V1. The three
  directories are written.
- [ ] **Step 3: Write the READMEs.**
  - **The golden README:**
    - the table of the three directories;
    - the files' shapes;
    - what the capture shows: the row, JSON's delete, TOAST, the headers;
    - the divergence table, JSON's delete among them;
    - the recapture.
  - **The probe README:** K13 in the intro list, and a "K13" section: the run, the two tests'
    results, what was measured, and "what it means for M20f".
- [ ] **Step 4: Commit.** `research: K13 — Debezium's ExtractNewRecordState in JSON, Avro and
  Protobuf, the codec's upsert golden files`.

### Task 2: The codec — upsert topics' messages

**Files:** the codec's files of the file map; `doc/research/Type_Mapping.md`.

**Interfaces:**
- Consumes:
  - `debezium.rs`: `ConnectSchema`, `Envelope`, `debezium_topic`, `schema_text`, `TABLE_KEY_FIELD`,
    the JSON value writer;
  - `debezium_avro.rs`: the datum writer and `schema_text`;
  - `debezium_protobuf.rs`: `proto_file` and the message writer;
  - `cell::{Cell, cell}`;
  - Task 1's golden files.
- Produces: the codec names of Global Constraints, which Task 3 calls.

- [ ] **Step 1: Write the failing tests.**
  - `debezium_upsert.rs`'s tests build sets with `TableBuffer` (one transaction, flushed). They
    reuse `debezium_json::tests`' `table`, `full`, `event` and `pg`:
    - `deletes_come_first_as_tombstones_then_the_rows`: an insert of 2 and a delete of 1 →
      `({"id":1}, None)` first, then `{"id":2}` with `{"id":2,"n":7,"s":"x","b":"AQI="}`;
    - `the_value_has_the_set_s_own_columns`: the set's schema and batches without `s` → the
      raw text `{"id":1,"n":7,"b":"AQI="}`;
    - `a_key_column_the_set_lacks_is_refused`: identifier `["nope"]` → `"nope" isn't in the
      change set`;
    - `a_set_without_a_key_is_refused`: "has no key";
    - `a_shared_topic_s_key_names_its_table`: a delete's key `{"id":1,
      "__dbz__physicalTableIdentifier":"srv.public.t"}`.
  - `tests/debezium_upsert_golden.rs`, on Task 1's captures:
    - `change_sets(log)` makes each event one set:
      - a `D` is the key's delete;
      - a `U` whose key differs from its before-image's is the old key's delete and the new
        row's upsert;
      - otherwise an upsert, with the event's `__data_avalanche_unchanged:<col>` masks;
      - each set `validate`s.
    - `Divergence { field, json: (theirs, ours), avro: Option<(theirs, ours)>, proto:
      (theirs, ours), same }` lists:
      - `pg`: `c_numeric_any`, `c_jsonb`;
      - `pg-keyed`: `n` and `a` (required in Debezium, optional in ours), `j`;
      - `mysql`: `c_ubigint`, `c_bool`, `c_tinyint`, `c_set`, `c_enum`, `c_bit`, `c_year`.
    - The tests:
      - `the_captures_are_whole_and_deletes_are_tombstones`: our message counts are Debezium's
        in each format. Ours is a tombstone exactly where Debezium's JSON payload is null under
        a `<topic>.Value` schema, and where its Avro and Protobuf values are null.
      - `json_upserts_match_debezium`: the keys are equal. The value's schema is
        `optional: false` and named `<name>.<schema>.<table>.Value`. Each divergence is taken
        out of both schemas and payloads and checked; the rest is equal (floats canonical).
      - `avro_schemas_match_debezium` and `protobuf_schemas_match_debezium`: the key's text is
        equal. The value's is equal after each divergence's fragment is swapped (each found
        once).
      - `avro_upserts_match_debezium` and `protobuf_upserts_match_debezium`: each side is decoded
        with its own schema and the divergences checked; the rest is equal, the keys' bytes
        included; ours carry ids 7 and 8.
- [ ] **Step 2: Run them to see them fail.** `cargo test -p data-avalanche-codec`: no
  `upsert_json`.
- [ ] **Step 3: Implement.**
  - `debezium.rs`:
    - `key_schema` and `image_schema` are taken out of `Envelope`, which calls them.
    - The duplicate-key-field error names the topic: "topic {topic}: a key column is named
      {TABLE_KEY_FIELD}…".
    - `unavailable` becomes `pub(crate)`.
  - `debezium_upsert.rs`:
    - `upserts`: the value columns are the set's schema without `LINEAGE_COLUMNS`, and the key
      columns are the identifier's, found among them.
    - Each delete batch's keys come first, then each upsert batch's rows. A cell is
      `unavailable(f)` when its mask is valid and `true`.
    - A column missing from a batch is `CodecError::Shape`.
  - The writers: `upsert_json` wraps with schemas when `schemas` is set. `upsert_avro` and
    `upsert_protobuf` frame with the two ids, and their value's message index is `[0]`. Each
    writes the key with `TABLE_KEY_FIELD` when `table_in_key`.
  - The exports; `lib.rs`'s doc line.
  - `Type_Mapping.md` Hop 3c, a section "Upsert topics: the unwrapped record (M20f, 1.4.0; probe
    K13)":
    - the key, the value, D-M20f.5's columns, the placeholder;
    - the delete as a tombstone, and the new JSON divergence;
    - a key change, no headers, no truncate.
- [ ] **Step 4: Run them to see them pass,** then the gates.
- [ ] **Step 5: Commit.** `feat(codec): upsert topics — Debezium's unwrapped record in JSON, Avro
  and Protobuf`.

### Task 3: The sink commits a mirror's change sets

**Files:** the core's, the sink crate's and the wiring's files of the file map.

**Interfaces:**
- Consumes:
  - Task 2's codec names;
  - M20c's `writer_only`, `live`, `check_record`, `transact`, `topic_facts`, `message_size`,
    `permanent`, and `admin.rs`' `cleanup_policy` and `is_compact`;
  - M20d's `register` (taken out of `messages()`: `register(table, topic, kind, (key,
    key_name), (value, value_name)) -> Result<(u32, u32), SinkError>`, used by both paths);
  - `src/tests.rs`' helpers (`config`, `bound`, `spec`, `schema`, `items`, `unique`,
    `messages`, `plain`);
  - `src/tests/avro.rs`' `REGISTRY`, `avro_config`, `id_of`, `raw`, and `latest` (made
    `pub(super)`);
  - `src/tests/protobuf.rs`' `protobuf_config` and `decoded` (made `pub(super)`).
- Produces: the core and sink names of Global Constraints. `capabilities().write_modes` is
  `{Changelog, Mirror}`.

- [ ] **Step 1: Write the failing tests.**
  - Core: `write_mode_text_is_the_config_s` (`Mirror.to_string() == "mirror"`,
    `Changelog.as_str() == "changelog"`).
  - `record.rs`: `a_record_without_a_write_mode_is_a_changelog_s`. A record made with `Mirror`
    has `"mirror"`. With the field removed from its JSON, it parses as `"changelog"`.
  - `src/tests/mirror.rs`:
    - **The helpers:**
      - `mirror_config` sets `write_mode: Mirror`, and `mirror(prefix)` binds it.
      - `set_of(schema, commit, changes)` builds the set through `TableBuffer`, one transaction
        committed at `commit`, with `note` null when the schema has it. `set(commit, changes)`
        is `set_of` on the plain schema.
      - `commit(sink, cs, epoch)` commits with the set's end as the position. `rows(prefix)`
        prints each message as `"<id> <doc>"`, a tombstone as `"- <id>"`.
    - **`a_mirror_refuses_appends_and_keyless_tables_before_any_connection`:** an append →
      "needs write_mode changelog"; a keyless `ensure_table` → `Permanent`, "has no key"; the
      capabilities hold `Mirror`.
    - **`a_mirror_commit_is_its_tombstones_rows_and_marker_in_one_transaction`:**
      - `INS 1 a, INS 2 b, UPD 1 c` at 10 → `Committed { version: 1 }`; rows `["2 b", "1 c"]`.
      - The second value's payload is `{"id":1,"doc":"c"}`, its schema named
        `<prefix>.public.items.Value` with `optional: false`.
      - A replay, by this writer and by a new one → `SkippedCovered`.
      - `DEL 2, UPD 1 d` at 20 → version 2; rows `["2 b", "1 c", "- 2", "1 d"]`.
      - An empty set at 30 → version 2, no message; the marker at `pg:` 30; the facts'
        version 2.
    - **`a_newer_owner_fences_a_mirror_commit`:** epoch 2 commits, then epoch 1 → `Fenced {
      current_epoch: 2 }`; rows `["1 a"]`.
    - **`a_dropped_column_leaves_the_later_rows`:**
      - a table with `note`, a row at 10, then `evolve(DropColumn("note"))` → `Degraded`;
      - a row of the plain schema at 20;
      - the payloads are `{"id":1,"doc":"a","note":null}` and `{"id":2,"doc":"b"}`.
    - **`an_oversized_row_halts_a_mirror_table_and_writes_nothing`:** `max_message_bytes: 4096`
      and an 8 KiB `doc` → `Permanent`, "max_message_bytes", no marker; then a small row
      commits, rows `["1 a"]`.
    - **`a_truncate_halts_a_mirror_table_and_writes_nothing`:** a row at 10, then `TRUNC, INS 2
      b` at 20 → `Permanent`, "a truncate can't be written"; rows `["1 a"]`; the marker still
      at 10.
    - **`an_upsert_topic_is_created_compacted_unless_topic_config_says_otherwise`:**
      - the topic's `cleanup.policy` is `compact`;
      - with `topic_config` `cleanup.policy: delete` it is `delete`, and a commit still writes
        `["1 a"]`.
    - **`a_table_keeps_the_write_mode_it_was_created_with`:** a changelog sink's table, then a
      mirror's `ensure_table` → `Permanent`, "write_mode changelog" and "keeps the mode".
    - **`an_avro_upsert_topic_registers_its_row_as_record_value`:** under `Record`:
      - the value's subject is `<prefix>.public.items.Value`, the key's `.Key`;
      - each message carries its subject's latest id;
      - the delete is a tombstone, and the row decodes `{"id":1,"doc":"a"}`.
    - **`a_protobuf_upsert_topic_s_rows_are_message_value`:**
      - the value's `.proto` is `message Value` in package `<prefix>.public.items`;
      - the row decodes `{"id":"1","doc":"a"}`;
      - the tombstone's value is null.
  - `tests.rs`: the commit refusal's assertion becomes "needs write_mode mirror"; `mod mirror;`.
  - `wiring.rs`:
    - `the_kafka_sink_takes_the_pipelines_sink_settings` asserts `write_mode` `Changelog`;
    - `a_mirror_kafka_sink_writes_upsert_topics`: `write_mode: mirror` maps to `Mirror`, and the
      factory's sink declares it.
- [ ] **Step 2: Run them to see them fail.** No `WriteMode::as_str`; `write_mode` isn't a field.
- [ ] **Step 3: Implement.**
  - **Core:** `WriteMode::as_str` and `Display`. `check_set_columns` beside `check_log_columns`
    on a shared `check_columns(identifier, schema, their_identifier, their_schema, table,
    what)`: "the {what} is keyed by…", "…in the table but {t} in the {what}", "…isn't in the
    table (evolve first)". Both are re-exported.
  - **`config.rs`:** `write_mode`. **`record.rs`:** the field, its default and `new`'s
    parameter.
  - **`sink.rs`:**
    - **The capabilities** declare both modes.
    - **`check_record`** compares the record's `write_mode` with the config's (the text of
      Global Constraints). The encoding check's text drops "or topic" (D-M20f.8).
    - **`ensure_table`:**
      - in mirror, a keyless spec is refused before any connection;
      - a created table topic gets `cleanup.policy=compact` when mirror and `topic_config`
        lacks `cleanup.policy`;
      - the new record carries the mode.
    - **`topic_facts`** warns once per producer when mirror and the topic isn't compacted.
    - **`messages()`** uses `register`.
    - **`upserts(cs, topic)`** picks the writer by the encoding; Avro and Protobuf register
      their texts first.
    - **`commit`** is D-M20f.7's order, and **`append`** refuses unless changelog.
  - **`wiring.rs`:** `kafka_config` maps `p.sink.write_mode`.
- [ ] **Step 4: Run them to see them pass:** the gates, then `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche-sink-kafka` with test-infra's `kafka` and `schema-registry` (`docker compose -f
  test-infra/compose.yaml up -d --no-deps --wait kafka schema-registry`).
- [ ] **Step 5: Commit.** `feat(sink-kafka): mirror upsert topics`.

### Task 4: The config — V-161, the field docs

**Files:** the config's files of the file map; the two generated pages;
`doc/research/Sources_and_Sinks_Expansion.md`.

**Interfaces:**
- Consumes: `cross.rs`' `sink(…)` checks (V-089's neighbourhood), `Ctx::peek`, `RawSink.kafka`,
  `RawKafka.tombstones`; `tests/rules/cases.rs`' `pg_kafka`.
- Produces: V-161.

- [ ] **Step 1: Write the failing tests** (`tests/rules/cross.rs`, `pg_kafka` imported):
  - V-161 Error, "a mirror without tombstones": `write_mode: mirror`, `kafka.tombstones: false`;
  - Silent, "a mirror with tombstones" (`true`);
  - Silent, "a mirror by default" (no `tombstones`);
  - Silent, "a changelog without tombstones".
- [ ] **Step 2: Run them to see them fail:** the error case gets `[]`, and the registry test
  wants V-161.
- [ ] **Step 3: Implement.**
  - **`cross.rs`:** after V-089, V-161 when the kind is Kafka, `peek(write_mode) == Mirror`
    and `peek(kafka.tombstones) == Some(false)`, at `sink.kafka.tombstones` with the leaf's
    location (the text of Global Constraints).
  - **`registry.rs`:** V-161 after V-160 (`Error`, `Pipeline`, `Config`), with S-M20f.3's field
    text and rule text verbatim; the count becomes 155.
  - **`field_docs.rs`:**
    - `write_mode`: "(on `kafka`, an upsert topic: each row keyed by its primary key, a delete a
      tombstone)";
    - `tombstones`: "With `write_mode: mirror` the tombstone is the delete, so this can't be
      `false` (V-161).";
    - `subject_strategy`: "… and `.Envelope`, or `.Value` with `write_mode: mirror`)";
    - `topic_config.*`: S-M20f.2's sentence.
  - **`Sources_and_Sinks_Expansion.md`:** §11.2's title takes K12 and K13, with a row for each;
    §12 lists M20d registry and Avro, M20e Protobuf, M20f mirror, M20g delivery.
- [ ] **Step 4: Run them to see them pass,** `cargo xtask docs`, then the gates (`docs/`
  included).
- [ ] **Step 5: Commit.** `feat(config): V-161, a Kafka mirror keeps its tombstones`.

## After the last task

Pause (CLAUDE.md). The whole-branch review starts when Oleksii asks. Then push and open the PR
`1.4.0 M20f: mirror upsert topics for the Kafka sink`. After the merge, the gap PR records M20f
and K13. The probe compose (started for K13) is stopped when the milestone no longer needs it.

## Deviations during execution

Oleksii asked for every task, the whole-branch review and the PR without the per-task pauses
(2026-12-25). The rulings below are the controller's, from the execution ledger.

- **Every task applied its slice of the verified patch.** The plan's code was replayed in a
  scratch worktree before approval (Verification), and each implementer applied that task's files
  from it. The RED came from applying the tests first, or from withholding an export or a field.
- **Task 1** (`578afc0`). K13 was re-run, as Step 2 says: 2 passed in 41.0 s, every count as in V1.
  The golden data differ from the verified run only in positions and schema ids. The probe
  README's run time changed to 41.0 s. Review clean; its minors went to the final wave.
- **The build directory.** Task 2's workspace run failed the docs test
  (`the_generated_pages_are_current`). The cause was the build directory: the shared
  `CARGO_TARGET_DIR` held a `target/debug/xtask` built in the scratch worktree, with V-161's text,
  and `cargo xtask docs` ran it. From Task 2 on, the branch builds in a target directory of its own.
  There, Task 2's gates passed: 2,251 tests, the docs test among them.
- **Task 2** (`424ff78`). Applied as planned. Review clean; minors to the final wave.
- **Task 3** (`14e6fc5`, fix `1624f29`).
  - **Shared steps.** The review found that the plan's code copied three of `append`'s blocks into
    `commit`: the record and fence preamble, the size check, and the transaction's tail. The
    position union was nearly a copy too. They are now shared helpers (`open`, `check_sizes`,
    `finish`, `merged_position`). Each path's order and every message are unchanged.
  - **The Avro and Protobuf mirror tests now do what the plan's prose says, not what its patch
    did.** Avro runs under `Record`, checks the `.Key` and `.Value` subjects, and decodes the row.
    Protobuf asserts the registered text's package and `message Value`, and has a delete whose
    tombstone is checked.
  - The broker run: 74 passed; `each_security_protocol_commits` failed for the environment, as in
    M20e.
- **Task 4** (`618c1ba`). Applied as planned; `cargo xtask docs` left the pages as the patch had
  them. Review clean.
- **The whole-branch review** (one fix wave: `19420cf`, `c22e3da`, `0bedcc2`; its scoped re-review
  clean, and its one note, a test that never asserted its start failed, fixed in the commit after
  this record).
  - **A truncating snapshot job put the whole pipeline in ERROR** (Critical). The Kafka mirror
    refuses a truncate with `Permanent`, as D-M20f.2 says. But the worker's loop over the truncating
    jobs passed that error up, out of `start`, so every table stopped, again at each restart.
    The plan's file map left out the pipeline crate, and every truncate test ran against the sink
    alone. The loop now halts the table `SINK_REJECTED` and goes on with the others, as the spec's
    mirror item 2 says, with a pipeline test.
  - **Fixed with it:**
    - an upsert topic whose `cleanup.policy` is `compact,delete` warns too;
    - the mode and encoding checks name `sink.kafka.markers_topic` beside `sink.prefix`;
    - `upsert_avro` returns errors where it panicked on its own invariants, and builds its schemas
      once;
    - `upsert_json` builds schema texts only with `schemas`;
    - the Protobuf golden test asserts which divergences met a value;
    - the golden README's wording;
    - a mirror reposition broker test.
  - **Not done, by ruling:**
    - the probe's exact counts (a re-capture; the golden test pins them);
    - a 400 from the API for `truncate: true` on a Kafka mirror (new API surface; the spec's answer
      is the table's halt);
    - the wiring's `From` impl;
    - a mirror test of a lost answer (the path is `append`'s, tested there);
    - a test of an env-expanded `tombstones`.
  - **Three spec wordings found in review, proposed in the PR, not applied:**
    - the truncate's way out: delete and re-create the topic, then run a snapshot job without
      truncate; on a shared topic, every table on it;
    - Data-Flow's mirror item 5: a set every change of which is covered is `SkippedCovered`, not a
      marker write;
    - V-159's rule text: `.Value` in mirror.
