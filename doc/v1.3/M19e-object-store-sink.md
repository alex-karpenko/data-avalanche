---
updated: 2026-12-22
domain: Sink
tags: [v1.3, implementation-plan, m19e, object-store, sink, changelog, parquet, hive-layout, config]
resolves: [DA-SINK-18, DA-CFG-11]
---

# M19e — The Object-Store Sink: Change Files in the Bucket — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a pipeline with `sink.type: object_store` appends each table's changes as files in its
bucket. The files are in M19d's row envelope and in one of six encodings, under a Hive layout by
commit day. Each event lands once across crashes, replays and lease takeovers. This closes
DA-SINK-18, and gives DA-CFG-11 its object-store half: the `sink.object_store` block and the
type's rules. Bucketless sinks and a non-database source stay 1.4.0's and 1.5.0's.

**Architecture:**
- **A new crate, `data-avalanche-sink-object`, implements `Sink` for the changelog mode only.**
  - Its capabilities are `write_modes {Changelog}`, `schema_ops {AddColumn}` and no partition
    transforms.
  - `commit` (mirror) is refused `Permanent`.
  - It reaches the bucket through `object_store`, as every other store does (P-5).
- **A marker document per table, beside the data:** `<schema>/<table>/_data_avalanche/marker`
  (D-M19e.2). It is JSON holding:
  - the pipeline's marker: position, pin, snapshot step and owner epoch;
  - the table's key and schema;
  - the append sequence;
  - the files of the append in progress (`pending`).

  Every write of it is a compare-and-swap on the object's version (`ObjectStoreVersioned`, the
  lease's own store). The marker is the guard's carrier and the fence, as `commitInfo` and `txn`
  are in a Delta commit.
- **The append protocol is intent, then files, then commit** (D-M19e.3):
  1. Read the marker, fence, and delete any `pending` files.
  2. Run the changelog guard, and check the columns.
  3. Encode one file per UTC day.
  4. CAS the intent (`pending`), PUT the files, then CAS the commit.

  The next append deletes the files of a crashed or fenced attempt. A file's name carries the
  append's sequence and the writer's epoch (probe O1), so a zombie's file never replaces the
  owner's.
- **The codec writes portable types** (D-M19e.1, after probe O3). `time` is text in Parquet and
  Avro; `uuid` is text in Parquet. `encode_days` splits a log by the UTC day of `_ts`.
- **Config:** `sink.type: object_store` and a `sink.object_store {encoding, compression}` block.
  `write_mode` defaults to `changelog` for that type. V-089 refuses `mirror` with it. V-142 and
  V-143 are new.
- **The rest of the product names the sink by its type:**
  - the worker factory builds it;
  - the table detail carries `sink_type`;
  - the console labels "Object store" where it said "Delta".

**Tech Stack:**
- Rust 1.100.1 (edition 2024), arrow 59, `object_store` 0.14 (multipart upload above 16 MiB).
- New to the workspace:
  - `arrow-ipc` 59, held with the arrow line (the marker's schema);
  - `zstd` 0.14 (the text encodings' `.zst`).
- Already in the tree: `flate2` (`.gz`), `base64`, `serde_json`.

**Spec:**
- **Patches S-M19e.1–4, approved and applied** (Oleksii, 2026-12-18) as one `spec:` commit
  before Task 1:
  - `Data-Flow.md` Phase 4: the object-store realization.
  - `Configuration_Specification.md`: §9.4, a new §9.4.4, §10 and §13.
  - `System-Overview.md`: Scope and Sinks.
  - `Schema_Change_Detection_and_Evolution.md`: a new §7.1.3.
- **Research:**
  - `doc/research/Sources_and_Sinks_Expansion.md` §6 (the object-store sink, O-P1…O-P7) and
    §11.1 (probes O1 and O3).
  - `doc/research/Type_Mapping.md` Hop 3c, which Task 6 amends.
- **Probes:** `prototypes/stream-capability/`:
  - O1: the protocol on RustFS and Azurite, and the epoch in the name;
  - O3: DuckDB 2.0.1 and Spark 4.3.0 over the layout.
- **Tracker:** `doc/analysis/CDC_Design_Gap_Analysis_v1.md` §86.1 (DA-SINK-18, DA-CFG-11) and
  §95.
- **Earlier plans:**
  - `doc/v1.3/M19a-changelog-core.md`: `TableChangeLog`, `Sink::append`, the guard;
  - `M19b-delta-changelog.md`: the Delta realization, whose crash property this plan reuses;
  - `M19c-changelog-snapshot.md`: the snapshot step;
  - `M19d-codec.md`: the row envelope, `encode`.

## Global Constraints

- **The crate:** `crates/data-avalanche-sink-object`.
  - **Its description:** `The object-store sink: a table's change events as files in the bucket
    (Parquet, JSON lines, JSON arrays, CBOR, Avro or CSV), under a Hive layout by commit day.`
  - **Its dependencies:** `data-avalanche-core`, `-codec` and `-storage`; `arrow-ipc`,
    `arrow-schema`, `async-trait`, `base64`, `bytes`, `flate2`, `object_store`, `serde`,
    `serde_json`, `thiserror` and `zstd`.
  - **Its dev-dependencies:** `arrow-array`, `arrow-cast`, `data-avalanche-pipeline`,
    `-testkit`, `parquet`, `proptest` and `tokio`.
  - Both `data-avalanche-codec` and `data-avalanche-sink-object` become workspace dependencies.
- **The public API, exact, re-exported at the crate root:**
  - `ObjectSink::new(store: Arc<dyn ObjectStore>, config: ObjectSinkConfig) -> Result<Self,
    SinkError>`, `config()`, `read(key)`, `marker_doc(table)` and `files(table)`;
  - `ObjectSinkConfig { pipeline_id, prefix, encoding: Encoding, compression: Compression,
    location: String }`;
  - `Compression::{None (default), Gzip, Zstd}`, with `suffix()` (`gz`, `zst`) and `apply(Vec<u8>)
    -> io::Result<Vec<u8>>` (gzip at the default level, zstd at level 3), and `FromStr`;
  - `UnknownCompression`, displaying `unknown compression {0:?}: expected none, gzip or zstd`;
  - `MARKER_DIR = "_data_avalanche"`, `table_dir`, `marker_key`, `data_key`;
  - `MARKER_VERSION = 1`, `MarkerDoc`, `Pending`;
  - `APPEND_ATTEMPTS = 5`.
- **The layout:** under `sink.prefix`:
  - data files: `<schema>/<table>/dt=<YYYY-MM-DD>/part-<sequence:020>-e<epoch:010>.<ext>`, then
    `.gz` or `.zst` when compressed;
  - the marker: `<schema>/<table>/_data_avalanche/marker`.

  The names are escaped by the storage crate's `table_root` (`~XX`). `<ext>` is
  `Encoding::extension()`.
- **The exact texts** (each a `SinkError::Permanent` reason, unless named otherwise):
  - another pipeline's table: `table {table}: the marker is pipeline {:?}'s, this sink writes for
    {:?}`;
  - a mirror commit: `table {table}: the object-store sink appends only (write_mode changelog)`;
  - a partitioned spec: `table {table}: the object-store sink partitions by the commit day only`;
  - a column the marker lacks: `table {table}: column {:?} isn't in the table (evolve first)`;
  - a column of another type: `table {table}: column {:?} is {} in the table but {} in the log`;
  - another key: `table {table}: the log is keyed by {:?}, the table by {:?}`;
  - the attempts used up (`Transient`): `table {table}: the marker changed under {APPEND_ATTEMPTS}
    appends`, and the same with `evolves`;
  - a marker of another format: `the marker's format is {}, this version reads {MARKER_VERSION}`;
  - evolve, `Degraded` warnings:
    - `column {name:?} dropped: later files don't carry it, earlier ones keep it`;
    - `column {from:?} renamed to {to:?}: later files carry {to:?}, earlier ones {from:?}`.
- **Config, exact:**
  - `SinkType::ObjectStore` is `object_store`.
  - `ObjectEncoding` (V-142) is `parquet` (default), `jsonl`, `jsona`, `cbor`, `avro` or `csv`.
  - `ObjectCompression` (V-143) is `none` (default), `gzip` or `zstd`.
  - The errors:
    - V-089: `the object_store sink appends only: write_mode must be changelog`;
    - V-143: `compression applies to jsonl, jsona, cbor and csv; {encoding} files are written as
      the format compresses them`;
    - V-084: `sink.{foreign} is not allowed when sink.type is {own}`, for each foreign block.
  - `Timeouts::DATA` is request 60 s, connect 5 s, 10 retries, retry timeout 180 s.
- **The API:** `GET /v1/pipelines/{id}/tables/{table}` adds `"sink_type"` (the config's text).
  The `delta` and `delta_error` fields keep their names for every sink type (compatibility).
- **Nothing else changes:**
  - no Debezium envelope;
  - no bucketless sink;
  - no manifest;
  - no compaction or expiry;
  - the Delta sink untouched.
- **Workspace lints as ever:** `unsafe_code = "forbid"`, `thiserror`, every public type
  re-exported at its crate root.
- **Each commit:** the quality gates run before it, and each task is one commit.
- **Integration runs** always set `DATA_AVALANCHE_SKIP_GCS=1`. E2E runs never overlap.

## Review Focus

1. **A crash between the files and the commit, or a lost commit.** The files are visible, but no
   committed marker counts them. Expected: the next append deletes them and writes their events
   once. A lost commit CAS deletes its own files. (Changed in execution: a lost commit keeps
   files it may have committed, and an append claims the marker before it deletes a pending's
   files. See Deviations: Task 2 and the whole-branch review.) Pinned by:
   - `a_crash_after_the_files_is_cleaned_up_by_the_next_append`;
   - `a_lost_commit_deletes_its_own_files` (Task 2);
   - the property `an_object_store_table_holds_each_event_once_across_a_crash` (Task 3);
   - the E2E `an_object_store_pipeline_writes_each_event_once_across_a_crash` (Task 5, PostgreSQL
     and MySQL).
2. **A zombie: a node that lost its lease while stalled, then wakes.** Expected: it is fenced on
   append and on evolve, and its files never replace the owner's. A file it PUTs late loses to the
   owner's by its epoch: the reader's rule is the highest epoch of a sequence, at most the
   marker's. Pinned by `a_zombie_is_fenced_and_its_files_never_replace_the_owners` and
   `a_late_zombie_file_loses_to_the_owners_by_its_epoch` (Task 2).
3. **A flush across UTC midnight.** Expected: one file per day, one sequence, and every event in
   its day. Pinned by `a_log_is_split_by_the_utc_day_of_its_commit_time` (Task 1) and
   `an_append_writes_a_file_per_day_and_commits_the_marker` (Task 2).
4. **Odd names and large files:** a schema or table name with `/`, `~`, `.`, `%` or a space; a
   file over the 16 MiB multipart threshold. Expected: escaped keys, and a multipart upload that
   reads back whole on RustFS and Azurite. Pinned by `keys_follow_the_hive_layout` (Task 2) and
   `multipart_and_escaped_names` (Task 3, in `scenarios_on_rustfs` / `_on_azurite`).
5. **Types readers refuse** (probe O3):
   - MySQL's 838-hour `time`;
   - a `uuid` column, and a `list<uuid>` or `list<time>`;
   - a before-image's `uuid` and `time`.

   Expected: text in Parquet (and `time` in Avro), the logical tag kept. Pinned by:
   - `a_parquet_file_holds_the_row_batches`;
   - `a_list_of_uuids_or_times_is_text_in_parquet`;
   - `an_avro_file_writes_time_as_text_and_keeps_the_uuid_type`;
   - `a_full_before_image_is_written_in_every_encoding` (Task 1).

## Decisions and rulings

- **D-M19e.1 — The codec writes portable types for the typed formats** (Q-M19e-1, Q-M19e-2).
  - **`time`, in Parquet and Avro:** a `Time64(µs)` column, at any depth, is written as
    `time_text` (`[-]HH:MM:SS.ffffff`). MySQL's `time` reaches ±838 hours, and every reader O3
    tried refuses a time past a day. Spark also refuses any `time` by default. The Delta sink
    already maps `time` to text.
  - **`uuid`, in Parquet only:** a `FixedSizeBinary(16)` tagged `uuid` is written as its
    hyphenated lowercase text. Spark 4.3 refuses a whole file with Parquet's `UUID` type. Avro's
    `{"type":"string","logicalType":"uuid"}` reads everywhere, so Avro keeps `arrow.uuid`.
  - **`json`** keeps `arrow.json` in both: Parquet's `JSON`, and Avro's string.
  - **How:** `typed(batches, schema, Target::{Parquet, Avro})` rebuilds the schema and the columns
    recursively, through `Struct` and `List`. Every field keeps its metadata, so the logical tag
    names the source type. The text formats don't change.
- **D-M19e.2 — The marker document lives with the data, not in pipeline state.**
  - **Its place:** `<prefix>/<schema>/<table>/_data_avalanche/marker`.
  - **Its content**, JSON with `deny_unknown_fields`:
    - `version: 1`, `pipeline`, `owner_epoch`, `sequence`;
    - `position`: the tagged text;
    - `pin {txn, events}`;
    - `snapshot`: `{job}` or `{run, rows_before, cursor}`;
    - `identifier`;
    - `schema`: the table's Hop 2 schema, as an Arrow IPC schema message in base64;
    - `pending {epoch, sequence, files}`.
  - **Why with the data:** a table is its files plus its marker, as a Delta table is its log. A
    re-pointed pipeline (another `state.prefix`) still finds what the table holds. Another
    pipeline's marker is refused (`Permanent` → `SINK_REJECTED`), so two pipelines never append to
    one table.
  - **Sink-trait mapping:**
    - `table_state`: `exists` iff a marker; its schema, identifier and marker.
    - `ensure_table`: a create-if-absent of the document with `sequence 0` and no position. A spec
      with partition fields is refused.
- **D-M19e.3 — The append protocol.** `append(log, marker)`, each attempt:
  1. Read the marker. None → `NoTable`. Another pipeline's → `Permanent`.
  2. Fence: the marker's `owner_epoch` above ours → `Fenced`.
  3. Delete the files of any `pending`. Every older-epoch writer is fenced by now, and no
     committed marker counts those files. (Superseded: see Deviations — claim before delete.)
  4. Run the guard, `log.after(stored)`. Empty and not a reposition → `SkippedCovered`. When a
     `pending` existed, first CAS it away.
  5. `check_columns` (the key, then each column's type against the marker's schema).
  6. Set `seq = sequence + 1`. `encode_days`, then compress, give one file per day.
  7. CAS the intent: `owner_epoch` ours, `pending {epoch, seq, files}`.
  8. PUT the files, multipart above 16 MiB in 16 MiB parts.
  9. CAS the commit: `sequence seq`, the union position (a reposition: its own), the log's pin
     (none on a reposition), the log's snapshot step or the stored one carried on, and
     `pending: None`.

  **A lost CAS** re-reads the marker. A stored document equal to ours counts as landed (the
  response was lost). Otherwise our files are deleted and the attempt repeats, up to
  `APPEND_ATTEMPTS` (5) → `Transient`.

  **The outcome:** `Committed { version: seq, cost: default }`. A reposition writes no file.
  This mirrors the MemorySink reference order (M19a): validate, check the marker, `NoTable`,
  fence, guard, columns, union.
- **D-M19e.4 — The layout.**
  - **The day:** the UTC day of `_ts`, its microseconds `div_euclid(86_400_000_000)`. A NULL
    `_ts` is a `CodecError::Shape`.
  - **Splitting:** `by_day(batches)` slices contiguous runs into a `BTreeMap` of days, so each
    day's file keeps the log's order.
  - **The name:** the sequence orders a table's files by append, whatever their day. The epoch
    separates a zombie's file of the same sequence from the owner's (probe O1).
  - **No manifest** (Q-SS-4). Readers glob `dt=*/`, and the marker sits outside it.
- **D-M19e.5 — Evolve.** Fenced when the marker's epoch is above ours. The CAS sets `owner_epoch`
  to ours.

  | Change | Outcome |
  |---|---|
  | add column | added to the marker's schema, nullable. An existing column of another type → `Unsupported` |
  | drop column | `Degraded`: later files don't carry it, earlier ones keep it |
  | rename | the new name added, the old kept, `Degraded` |
  | not-null, an enum's added value, a change with no effect | `Applied`, nothing written |
  | anything else (a type change) | `Unsupported` → the table halts |
- **D-M19e.6 — Compression** (Q-M19e-4).
  - `sink.object_store.compression: none | gzip | zstd`, `none` by default.
  - It applies to the text encodings (`jsonl`, `jsona`, `cbor`, `csv`), with a `.gz` or `.zst`
    suffix.
  - Parquet keeps its internal zstd. Avro stays uncompressed: arrow-avro 59 writes no codec block.
  - V-143 refuses `gzip` or `zstd` with `parquet` or `avro`.
- **D-M19e.7 — Facts and the table list.**
  - **`facts`:** `location` is `config.location + table_dir + "/"` (e.g.
    `s3://lake/shop/public/orders/`), and `version` is the marker's sequence. `files`, `bytes` and
    `rows` are `None`: counting them would list the table on every page view.
  - **`held_tables`:** the prefix's folders, minus `.pipeline-state`, unescaped, then each one's
    tables, keeping those with a marker.
- **D-M19e.8 — `write_mode` defaults to `changelog` for `object_store`.** V-089 refuses `mirror`
  with it at config time rather than at start, because the sink can't do it at all. The default
  is chosen by `sink.type` in `build.rs`.
- **D-M19e.9 — The data timeouts.** `Timeouts::DATA` covers the object sink's bucket: request
  60 s, connect 5 s, 10 retries, retry timeout 180 s. A file part may take a minute; the
  coordination timeouts (8 s in all) would fail a flush on a slow store. The marker shares the
  data store, so its CAS has the same bounds. The lease is the fence, so a slow marker write
  can't break it. (Superseded: see Deviations — claim before delete.)
- **D-M19e.10 — The console labels by sink type.**
  - `sinkName(type)` gives `Delta`, `Iceberg` or `Object store`; the short route names `files`.
  - The labels changed: the overview row, the route, the table header and its schema panel.
  - The table detail's `sink_type` falls back to Delta for a node before 1.3.0.
  - The Delta-specific runbook texts (halt fixes, the copy hints) are left as they are.

### Questions for Oleksii

Decided before the plan (Oleksii, 2026-12-18), each as recommended. The plan and the spec
patches S-M19e.1–4 approved (Oleksii, 2026-12-18); the patches are applied (the `spec:` commit
before Task 1).

- **Q-M19e-1 — `uuid` in Parquet.** Text, the hyphenated form. Spark refuses Parquet's `UUID`.
  Avro keeps its `uuid` string type.
- **Q-M19e-2 — `time` in Parquet and Avro.** Text always (`[-]HH:MM:SS.ffffff`), as the Delta sink
  maps it. MySQL's long times read, and Spark's default reads.
- **Q-M19e-3 — CSV and Avro across an added column.** Spark's CSV reads by position, and its Avro
  hides the new column. **Documented** (the reader recipes); the sink doesn't change.
- **Q-M19e-4 — Compression.** An option, `none` by default, for the text encodings only
  (D-M19e.6).

### Spec patches (approved 2026-12-18, applied)

**S-M19e.1 — `Data-Flow.md` Phase 4.**
- In "Sink contract (all sinks)", item 1, append: *"The object-store sink commits a table by its
  marker: a reader that lists the files may see an uncommitted attempt's files until the table's
  next append deletes them (Object-store realization)."*
- After the Delta Lake realization, add:

  > ### Object-store realization (`sink.type: object_store`)
  >
  > Change files in the bucket, changelog mode only (probes O1, O3; M19e). One append per table
  > per flush:
  >
  > ```
  > For each TableChangeLog (after the fence, the pending cleanup and the changelog guard):
  > │
  > ├─► CAS marker: owner_epoch, pending { epoch, sequence + 1, files }   ← intent
  > ├─► PUT <schema>/<table>/dt=<day>/part-<sequence+1>-e<epoch>.<ext>    ← one per UTC day of _ts
  > └─► CAS marker: sequence + 1, position, pin, snapshot, pending: none  ← commit point
  >     (a log with no row left: nothing; a reposition: the commit alone)
  > ```
  >
  > 1. **Marker:** `<schema>/<table>/_data_avalanche/marker`, a JSON document beside the data,
  >    written by compare-and-swap. It holds the pipeline, the owner epoch, the append sequence,
  >    the position, pin and snapshot step, the table's key and schema, and the pending files. A
  >    table holding another pipeline's marker is refused (`SINK_REJECTED`).
  > 2. **Crash and zombie:** an append first deletes the pending files of an earlier attempt. A
  >    file's name carries the writer's epoch, so a fenced writer's file never replaces the
  >    owner's. A lister's committed files: those whose sequence is at most the marker's and, of
  >    those sharing a sequence, the highest epoch's. Atomic visibility is given to readers of the
  >    marker, not to readers that only list.
  > 3. **Files:** the row envelope (Hop 3c) in `sink.object_store.encoding`. `time` is text in
  >    Parquet and Avro, and `uuid` is text in Parquet.
  > 4. **Schema evolution:** an added column is in later files; drop and rename are `Degraded`
  >    (later files lack or rename the column); any other change halts.
  > 5. **Cost:** an append writes its own events; no file is read or rewritten. Compaction and
  >    expiry are external.

**S-M19e.2 — `Configuration_Specification.md`.**
- **§9.4:**
  - The first paragraph becomes "Common fields plus at most one sink block (`iceberg`, `delta` or
    `object_store`), selected by `type`."
  - The example's `type` comment becomes `# REQUIRED — iceberg | delta | object_store; no default
    (V-091)`, and an `object_store: { ... } # iff type = object_store (§9.4.4)` line is added.
  - The `type` row: the enum gains `object_store`, and "**v1:** only `delta` is implemented"
    becomes "`delta` and (from 1.3.0) `object_store` are implemented."
  - The `write_mode` row's default becomes "`mirror`; `changelog` for `object_store`". Its notes
    gain "`object_store` appends only: `mirror` is an error (V-089)."
  - The format-block row becomes `iceberg` / `delta` / `object_store`: "Every `delta` and
    `object_store` field has a default …".
- **A new §9.4.4 `sink.object_store` (iff `type = object_store`):**

  | Field | Type | Required | Default | Mutability | Notes |
  |---|---|---|---|---|---|
  | `encoding` | enum `parquet`\|`jsonl`\|`jsona`\|`cbor`\|`avro`\|`csv` | no | `parquet` | PR | The files' format, the row envelope (Hop 3c). A change applies to the next file; a table's earlier files keep theirs. V-142. |
  | `compression` | enum `none`\|`gzip`\|`zstd` | no | `none` | PR | For `jsonl`, `jsona`, `cbor` and `csv` (`.gz` / `.zst`). Parquet compresses inside (zstd); Avro is written uncompressed. V-143. |

- **§10:** under the table root, add `sink.type = object_store:` with `dt=<YYYY-MM-DD>/part-<sequence>-e<epoch>.<ext>[.gz|.zst]` (the
  change files, one per UTC day of an append) and `_data_avalanche/marker` (the marker document).
- **§13:**
  - V-083: `∈ {iceberg, delta, object_store}`.
  - V-084: `sink.{iceberg,delta,object_store}`; "an absent `delta` or `object_store` block means
    all defaults. A foreign block is forbidden."
  - V-086: "(Delta v1: `identity` only; `object_store`: none, its files are by commit day)".
  - V-089: "∈ {mirror, changelog}; `mirror` with `sink.type: object_store` is an error. A sink that
    doesn't declare the mode refuses the pipeline at start (§11.2)."
  - New, after V-141:
    - `| V-142 | sink.object_store.encoding | ∈ {parquet, jsonl, jsona, cbor, avro, csv}. | error | pipeline |`
    - `| V-143 | sink.object_store.compression | ∈ {none, gzip, zstd}; gzip or zstd only with encoding jsonl, jsona, cbor or csv. | error | pipeline |`

**S-M19e.3 — `System-Overview.md`.**
- **Scope (v1), "Sink":** add "From 1.3.0: change files in the bucket (`sink.type:
  object_store`, changelog mode only)."
- **Sinks:** "**v1:** only `delta` is implemented" becomes "`delta` and (from 1.3.0)
  `object_store` are implemented".
- **The `sink` bullet:** `type` (`iceberg` | `delta` | `object_store` …).

**S-M19e.4 — `Schema_Change_Detection_and_Evolution.md`.** A new §7.1.3, "Object store (change
files)":
- Each file carries its own schema; the marker records the table's.
- **Add column** → Applied (nullable): later files carry it.
- **Drop column** → **Degraded**: later files lack it; earlier ones keep it.
- **Rename** → **Degraded**: later files carry the new name; the marker keeps both.
- **Type change** → **Unsupported → halt**.
- Readers that union by name read the result (DuckDB `union_by_name`, Spark `mergeSchema` on
  Parquet).

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-codec/src/row.rs`, `parquet_file.rs`, `avro.rs`, `lib.rs`; `tests/codec.rs` | 1 | `Target`, the portable `typed`, `by_day`, `encode_days` |
| `Cargo.toml`, `dependency-exceptions.yaml` | 2 | workspace deps: the two crates, `arrow-ipc` (held at 59), `zstd` |
| `crates/data-avalanche-core/src/sink.rs` | 2 | `SinkKind::ObjectStore` (`object_store`) |
| `crates/data-avalanche-pipeline/src/worker.rs` | 2 | `sink_kind.as_str()` for the recorded sink type |
| `crates/data-avalanche-sink-object/` (`Cargo.toml`, `src/lib.rs`, `config.rs`, `layout.rs`, `marker.rs`, `sink.rs`, `tests.rs`) | 2 | the crate |
| `crates/data-avalanche-sink-object/tests/sink/` (`main.rs`, `common.rs`, `changelog.rs`, `scenarios.rs`, `stores.rs`) | 3 | the crash property and the store scenarios |
| `crates/data-avalanche-config/src/` (`enums.rs`, `raw.rs`, `merge.rs`, `walk.rs`, `resolved.rs`, `build.rs`, `rules/{structure,cross,domain}.rs`, `registry.rs`, `field_docs.rs`); `tests/rules/` | 4 | the type, the block, V-083/084/086/089, V-142/143 |
| `crates/data-avalanche-pipeline/src/settings.rs` | 4 | `SinkType::ObjectStore → SinkKind::ObjectStore` |
| `xtask/src/config.rs`; `docs/src/content/docs/reference/*` | 4 | the block's heading; the generated pages |
| `crates/data-avalanche-storage/src/backend.rs` | 5 | `Timeouts::DATA` |
| `crates/data-avalanche/Cargo.toml`, `src/wiring.rs` | 5 | `object_config`, `Factory::object_sink`, the build by sink type |
| `crates/data-avalanche-api/src/tables.rs`, `lib.rs`, `openapi.json`; `docs/public/openapi.json`, `reference/api.md` | 5 | `sink_type`; the summary |
| `ui/src/model/{types,facts}.ts`, `overview/derive.ts`, `tables/{view.ts,Table.svelte}` and their tests | 5 | `sinkName`, `sinkOf`, the labels |
| `crates/data-avalanche/tests/e2e/harness.rs`, `files.rs`, `main.rs` | 5 | `Options.object_store`, `E2e::files`, the E2E |
| `docs/src/content/docs/configuration/sink.md`, `architecture/delivery.md` | 6 | the sink's section, the reader recipes, the delivery section |
| `doc/research/Type_Mapping.md` | 6 | Hop 3c: `time` and `uuid` (D-M19e.1) |

## Verification (where the code came from)

Every task's code was written and run in a scratch worktree of `origin/main` (`064ac79`) before
this plan was presented. The patch is
`/private/tmp/claude-501/s/285969122695/scratchpad/m19e-verified.patch` (64 files, +3,438/−155).
- **The crates:**
  - `cargo test -p data-avalanche-codec`: 21 passed, the 4 new and changed tests named below
    included.
  - `cargo test -p data-avalanche-sink-object`: 15 unit tests and 5 integration tests passed.
  - `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1`: the RustFS and Azurite scenarios passed;
    GCS was skipped.
  - `cargo test -p data-avalanche-config`: 191 passed, with the new rule cases.
- **Mutations, each failing as expected and then restored:**
  - the pending cleanup disabled: the crash and zombie tests fail;
  - the guard removed: the replay test fails, and the crash property fails with a minimal input;
  - V-143's check disabled: its two `Error` cases fail.
- **The E2E:** `an_object_store_pipeline_writes_each_event_once_across_a_crash` passed on
  PostgreSQL 19 and on MySQL 9.7 (18–19 s each), against RustFS. The changelog E2E still passes
  with the harness change.
- **The console:** `npm run check` gave 0 errors, `npm test` 393 passed, and `npm run build`
  succeeded.
- **The docs:** `npm run build` succeeded; `cargo xtask docs --check` is clean.
- **The quality gates on the whole worktree, all green:**
  - `cargo fmt --all --check` and both clippy runs;
  - `cargo test --workspace`, hermetic: 2,056 passed, 0 failed.
- **`cargo xtask deps`** lists `arrow-ipc` as held (59.3.3; 60.2.0 is out) and `zstd` 0.14.5 as
  current. Its other BEHIND entries (object_store 0.14.3, tracing, npm and images) predate this
  milestone: they are the release's refresh.

## Tasks

### Task 1: The codec writes portable types, and splits a log by day

**Files:**
- Modify: `crates/data-avalanche-codec/src/row.rs`, `parquet_file.rs`, `avro.rs`, `lib.rs`
- Test: `crates/data-avalanche-codec/tests/codec.rs`

**Interfaces:**
- Consumes: core's `time_text`, `LOGICAL_TAG`; M19d's `row_batches`, `row_schema`.
- Produces:
  - `pub fn encode_days(log: &TableChangeLog, encoding: Encoding) -> Result<Vec<(i64, Vec<u8>)>,
    CodecError>`: one file per UTC day (days since the epoch), in day order;
  - `pub fn by_day(batches: &[RecordBatch]) -> Result<Vec<(i64, Vec<RecordBatch>)>, CodecError>`;
  - `pub(crate) enum Target { Parquet, Avro }`;
  - `pub fn typed(batches, schema, target) -> Result<(SchemaRef, Vec<RecordBatch>), CodecError>`.

  `encode` keeps its signature.

- [ ] **Step 1: Write the failing tests** in `tests/codec.rs`.
  - **`a_parquet_file_holds_the_row_batches`, rewritten:**
    - `uuid` and `clock` read back as `Utf8`, and their field metadata keeps the logical tags
      `uuid` and `time`;
    - `doc` is Parquet `JSON`, at top level and in `__data_avalanche_before`;
    - the values are `"01234567-89ab-cdef-0123-456789abcdef"`, `"12:34:56.000001"` and
      `"838:59:59.000000"`;
    - every other column equals the row batches' (`same()`).
  - **`an_avro_file_writes_time_as_text_and_keeps_the_uuid_type`:** the header holds
    `"logicalType":"uuid"` and no `time-micros`; `clock` reads back `Utf8` with the same two texts.
  - **`a_list_of_uuids_or_times_is_text_in_parquet`:** a `list<uuid>` and a `list<time>` column
    read back as `List<Utf8>` with the texts.
  - **`a_log_is_split_by_the_utc_day_of_its_commit_time`:**
    - three transactions at day 19,699 23:59:59.999999, day 19,700 00:00 and day 19,699 again;
    - `encode_days(.., Jsonl)` gives days `[19_699, 19_700]`;
    - the first day's file holds both of its transactions' events, in log order;
    - a `_ts` NULL gives `CodecError::Shape(_)`.
  - **`a_full_before_image_is_written_in_every_encoding`:** its Parquet part checks the
    before-image's `uuid` and `clock` texts.
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-codec`. Expected:
  `encode_days` doesn't exist, and the Parquet types are `FixedSizeBinary(16)` and
  `Time64(Microsecond)`.
- [ ] **Step 3: Implement.**
  - `row.rs`:
    - `portable_field(field, target)` and `portable_array(array, field, target)`, recursive over
      `Struct` and `List`. They do the following:
      - `Time64(µs)` becomes a `StringArray` by `time_text`;
      - `FixedSizeBinary(16)` becomes hyphenated text in `Parquet`;
      - `arrow.uuid` stays only while the type is still `FixedSizeBinary(16)`;
      - `arrow.json` goes on fields tagged `json`.
    - `typed` maps both over the schema and the batches.
    - `by_day`: contiguous runs of `_ts.div_euclid(86_400_000_000)`, sliced, gathered in a
      `BTreeMap`.
  - `lib.rs`: a private `write(schema, batches, encoding)` dispatch. `encode` is
    `write(row_batches)`, and `encode_days` is `by_day` then `write` per day.
- [ ] **Step 4: Run the tests**: `cargo test -p data-avalanche-codec`. Expected: 21 passed.
- [ ] **Step 5: Commit**: `feat(codec): portable time and uuid in the typed formats; a log by day (D-M19e.1)`.

### Task 2: The object-store sink

**Files:**
- Modify: `Cargo.toml` (workspace deps: the two crates; `arrow-ipc = "59"`; `zstd = "0.14"`),
  `dependency-exceptions.yaml` (`arrow-ipc` held at `"59"`, the arrow entries' reason)
- Modify: `crates/data-avalanche-core/src/sink.rs`: `SinkKind::ObjectStore`, `as_str` gives
  `object_store`, and the kind's test asserts it.
- Modify: `crates/data-avalanche-pipeline/src/worker.rs`: the recorded `sink_type` is
  `s.sink_kind.as_str()`.
- Create: `crates/data-avalanche-sink-object/Cargo.toml`, `src/lib.rs`, `config.rs`, `layout.rs`,
  `marker.rs`, `sink.rs`, `tests.rs`

**Interfaces:**
- Consumes: Task 1's `encode_days`; core's `Sink`, `TableChangeLog::after`, `CommitMarker`,
  `SourcePosition::parse_tagged`; storage's `ObjectStoreVersioned`, `table_root`, `StoreError`.
- Produces: the crate's API (Global Constraints). Also:
  - `#[cfg(test)] pub(crate) enum AfterFiles { Continue, Crash, Steal(u64) }`, a hook between the
    files and the commit;
  - `MarkerDoc::{new, parse, to_bytes, table_schema, set_schema, marker, set_marker}`.

- [ ] **Step 1: Write the failing tests.**
  - `layout.rs`: `keys_follow_the_hive_layout`:
    - `data_key(public.orders, 19_699, 7, 3, Jsonl, Gzip)` is
      `public/orders/dt=2023-12-08/part-00000000000000000007-e0000000003.jsonl.gz`;
    - table `a/b`.`c~d` has the marker key `a~2Fb/c~7Ed/_data_avalanche/marker`.
  - `marker.rs`:
    - `a_marker_round_trips_with_its_schema_and_its_tags`: a doc with a position, pin, chunk
      step and pending files survives `to_bytes`/`parse`. Its schema keeps each field's logical
      tag.
    - `a_corrupt_marker_is_an_error`: version 2 (its error contains `format is 2`), a position
      `nope`, a schema `!!`, and the bytes `{`.
  - `tests.rs`, over `InMemory` and Jsonl, pipeline `p`, prefix `lake/p`:
    - `an_append_writes_a_file_per_day_and_commits_the_marker`:
      - two days give two files of sequence 1;
      - the marker has `sequence 1`, the log's position and no `pending`;
      - the outcome is `Committed { version: 1 }`.
    - `a_replayed_log_is_skipped_and_a_longer_one_appends_the_rest`:
      - the same log again is `SkippedCovered`;
      - the log plus one transaction appends only it;
      - the ids read back are `[1, 2]`.
    - `a_crash_after_the_files_is_cleaned_up_by_the_next_append`:
      - `AfterFiles::Crash` gives an error;
      - the next append (the same log) deletes the pending file and commits;
      - the ids are read back once each.
    - `a_zombie_is_fenced_and_its_files_never_replace_the_owners`:
      - epoch 1 crashes after its files;
      - epoch 2 appends ids 2 and 3;
      - epoch 1's retry is `Fenced { current_epoch: 2 }`, and so is its evolve;
      - the ids are `[1, 2, 3]`.
    - `a_late_zombie_file_loses_to_the_owners_by_its_epoch` (Review Focus 2):
      - the zombie's file `part-…02-e…01` is PUT again after the owner's append;
      - a lister sees `[1, 2, 2, 3]`;
      - the reader's rule (sequence at most the marker's, the highest epoch per sequence) keeps
        two files, not the zombie's.
    - `a_lost_commit_deletes_its_own_files`: `AfterFiles::Steal(2)` gives `Fenced { current_epoch:
      2 }`, and the ids are `[1]`.
    - `a_table_of_another_pipeline_is_refused`: the `Permanent` text (Global Constraints), and no
      marker written.
    - `an_added_column_is_recorded_and_a_later_file_carries_it`:
      - `evolve` (add `note`) is `Applied`, and the marker's schema has it;
      - a later file has `note` and an earlier one doesn't;
      - a type clash is `Unsupported`, and drop and rename are `Degraded` with the warning texts.
    - `a_reposition_stores_its_own_position_and_writes_no_file`: no new file; the position is the
      reposition's and the pin `None`.
    - `held_tables_are_the_ones_with_a_marker`:
      - two tables with markers, one of them `a/b`.`c` (escaped);
      - a stray `public/stray/dt=…` file and `.pipeline-state/` are ignored.
    - `a_compressed_file_carries_its_suffix`: `.jsonl.gz` and `.jsonl.zst` read back.
    - `a_mirror_commit_is_refused`: the text.
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-sink-object`.
  Expected: compile errors (the crate's items don't exist).
- [ ] **Step 3: Implement** D-M19e.2, .3, .5 and .7:
  - **`sink.rs`:**
    - `swap` (CAS) and `swap_or_landed` (a lost CAS re-read; equal → landed; otherwise delete our
      files);
    - `put`: a single PUT up to 16 MiB, else `WriteMultipart` in 16 MiB chunks;
    - `encode` (`encode_days`, then `Compression::apply`, then `data_key`);
    - `append_attempt`, `check_columns` and `evolved`.
  - **`store_error`:** `StoreError::Permanent` → `Permanent`; everything else → `Transient`.
  - **The lib doc** names D-M19e.3 and probe O1.
- [ ] **Step 4: Run the tests**: `cargo test -p data-avalanche-sink-object --lib`. Expected: 15
  passed.
- [ ] **Step 5: Commit**: `feat(sink-object): the object-store sink — change files, a marker beside them (DA-SINK-18)`.

### Task 3: The sink against real stores, and the crash property

**Files:**
- Create: `crates/data-avalanche-sink-object/tests/sink/main.rs`, `common.rs`, `changelog.rs`,
  `scenarios.rs`, `stores.rs`

**Interfaces:**
- Consumes: Task 2's crate; testkit's `stores::{rustfs, azurite, gcs}`, `require_it!`,
  `require_gcs!`, `unique_prefix`, `delete_prefix`.
- Produces: nothing used later.

- [ ] **Step 1: Write the tests.**
  - `common.rs`: `items()`, `schema()`, `spec()`; `sink(store, prefix)` (Parquet, pipeline `p`);
    `events(sink, table)` (every file read with Parquet's reader, in name order).
  - `changelog.rs`: `an_object_store_table_holds_each_event_once_across_a_crash`. It is M19b's
    Delta crash property, on this sink:
    - random transactions (puts, unchanged-TOAST updates, deletes, key moves, truncates) run
      through the accumulator in changelog mode, under random flush and split schedules;
    - transactions are 9 h apart, so the logs cross days;
    - the process "crashes" after some flush, maybe before its checkpoint was saved, and a fresh
      accumulator over a fresh sink replays from the checkpoint;
    - 24 proptest cases on `InMemory`.

    Expected: the table holds exactly the events the reference `MemorySink` holds, each once.
  - `scenarios.rs`:
    - `append_replay_fence_evolve(store, prefix)`: an append, a replay, an epoch-2 append, an
      epoch-1 `Fenced`, an added column;
    - `multipart_and_escaped_names(store, prefix)`: table `a/b ~c`.`d.e%f`, 2,000 JSON lines of
      10 KiB (a file over 16 MiB) read back whole, plus `held_tables`.
  - `stores.rs`:
    - `scenarios_in_memory`;
    - `scenarios_on_rustfs` and `scenarios_on_azurite` (`require_it!`);
    - `scenarios_on_real_gcs` (`require_gcs!`).

    Each cleans its prefix.
- [ ] **Step 2: Run them**: `cargo test -p data-avalanche-sink-object --test sink` (5 pass, the
  gated ones skip). Then `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p
  data-avalanche-sink-object --test sink`: RustFS and Azurite run, and GCS skips.
- [ ] **Step 3: Check the property fails without the guard**: comment out the `after` call in
  `append_attempt`. Expected: proptest reports a minimal failing input. Restore it.
- [ ] **Step 4: Commit**: `test(sink-object): the crash property; the scenarios on RustFS, Azurite and GCS`.

### Task 4: `sink.type: object_store` in the config

**Files:**
- Modify: `crates/data-avalanche-config/src/enums.rs`, `raw.rs`, `merge.rs`, `walk.rs`,
  `resolved.rs`, `build.rs`, `rules/structure.rs`, `rules/cross.rs`, `rules/domain.rs`,
  `registry.rs`, `field_docs.rs`
- Modify: `crates/data-avalanche-pipeline/src/settings.rs`
- Modify: `xtask/src/config.rs`; regenerate `docs/src/content/docs/reference/configuration.md`
  and `validation-rules.md`
- Test: `crates/data-avalanche-config/tests/rules/cases.rs`, `structure.rs`, `cross.rs`,
  `domain.rs`

**Interfaces:**
- Consumes: Task 2's `SinkKind::ObjectStore`.
- Produces:
  - `SinkType::ObjectStore`;
  - `ObjectEncoding`, `ObjectCompression`;
  - `resolved::Sink.object_store: Option<ObjectStore { encoding, compression }>`, present iff
    the type is `object_store`.

- [ ] **Step 1: Write the failing cases.**
  - `cases.rs`: `pg_object()`, a pg pipeline with `sink: { type: object_store, bucket: lake }`.
    It is added to `bases()`, so it must load silently.
  - `structure.rs`, V-084:
    - a `delta` block on an object_store sink → error;
    - an `object_store` block on a delta sink → error;
    - `pg_object` with no block → silent.
  - `cross.rs`:
    - V-086: identity on object_store → error;
    - V-089: `mirror` on object_store → error, and `pg_object` silent (the default);
    - V-143: gzip with parquet → error; zstd with avro → error; zstd with jsonl → silent; none
      with parquet → silent;
    - V-087: `time` and `list<uuid>` on object_store → silent.
  - `domain.rs`: V-142 `orc` → error, `csv` → silent; V-143 `brotli` → error.
  - `field_docs.rs`'s defaults test: MINIMAL gains a `files` pipeline (`type: object_store`,
    `object_store: {}`).
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche-config`. Expected:
  `object_store` is an unknown sink type, and the rule registry has no V-142.
- [ ] **Step 3: Implement.**
  - **`enums.rs`:** the type and the two enums, through `config_enum!`.
  - **`raw.rs`, `merge.rs`, `walk.rs`, `resolved.rs`:** `RawObjectStore { encoding, compression }`,
    merged and walked through `merge_struct!`, and a three-way `(iceberg, delta, object_store)`
    merge.
  - **`build.rs`:** `default_mode` by `ctx.peek(&s.kind)` (`ObjectStore → Changelog`), and
    `object_store()` with its defaults.
  - **`structure.rs`:** V-084 over the three blocks; V-091's text names the three types.
  - **`cross.rs`:**
    - `sink_maps` takes every type for `ObjectStore`;
    - `sink_partitions` takes none for `ObjectStore`;
    - the V-086 text, V-089 and V-143 (exact texts in Global Constraints).
  - **`domain.rs`:** `val()` for both fields.
  - **`registry.rs`:** the texts of S-M19e.2's §13. `RULES.len()` becomes 137.
  - **`field_docs.rs`:**
    - `sink.type` names `object_store`;
    - `write_mode` becomes `Note("mirror; changelog for object_store")`;
    - two new rows, `encoding` (`Value("parquet")`) and `compression` (`Value("none")`).
  - **`settings.rs`:** the `SinkKind` arm.
  - **`xtask/src/config.rs`:** the block `pipelines.*.sink.object_store`, "Change files in the
    bucket (`type: object_store`): every change appended, under
    `<prefix>/<schema>/<table>/dt=<day>/`."
- [ ] **Step 4: Run the tests and the generator**: `cargo test -p data-avalanche-config`
  (191 passed); then `cargo xtask docs`, and `cargo xtask docs --check` must be clean.
- [ ] **Step 5: Mutation**: disable V-143's encoding check. Expected: its two `Error` cases fail.
  Restore it.
- [ ] **Step 6: Commit**: `feat(config): sink.type object_store and its sink.object_store block (DA-CFG-11)`.

### Task 5: The pipeline runs it: wiring, the API, the console, the E2E

**Files:**
- Modify: `crates/data-avalanche-storage/src/backend.rs` (`Timeouts::DATA`, D-M19e.9)
- Modify: `crates/data-avalanche/Cargo.toml` (`data-avalanche-codec`, `-sink-object`),
  `src/wiring.rs`
- Modify: `crates/data-avalanche-api/src/tables.rs`, `lib.rs`; bless `openapi.json`; regenerate
  `docs/public/openapi.json` and `reference/api.md`
- Modify: `ui/src/model/types.ts`, `facts.ts`, `facts.test.ts`, `overview/derive.ts`,
  `derive.test.ts`, `tables/view.ts`, `view.test.ts`, `Table.svelte`
- Modify: `crates/data-avalanche/tests/e2e/harness.rs`, `main.rs`; create `files.rs`

**Interfaces:**
- Consumes: Tasks 2 and 4.
- Produces:
  - `pub fn object_config(backend: &Backend, p: &Pipeline) -> Result<ObjectSinkConfig, String>`;
  - `Factory::object_sink(&self, p) -> Result<ObjectSink, String>`;
  - `Options.object_store: Option<&str>`;
  - `E2e::files(table) -> Vec<serde_json::Value>`;
  - UI: `sinkName(type)` (`model/facts.ts`) and `sinkOf(detail)` (`tables/view.ts`).

- [ ] **Step 1: Write the failing tests.**
  - `wiring.rs`: `an_object_store_pipeline_gets_its_sink`:
    - for `prefix: cdc/shop`, `object_store: { encoding: jsonl, compression: zstd }` on GCS, the
      config is `shop`, `cdc/shop`, `Jsonl`, `Zstd`, `gs://lake/cdc/shop/`;
    - the factory's parts have `sink.kind() == SinkKind::ObjectStore`;
    - `delta_config` errs.
  - `tables.rs`'s table page test: `v["sink_type"] == "delta"`.
  - UI:
    - `facts.test.ts`: the route names `files` / `Object store`;
    - `derive.test.ts`: a row names `PostgreSQL → Object store · 2 tables`;
    - `view.test.ts`: `names the table's sink`, for the header with and without the table, and
      `sinkOf` without `sink_type` → `Delta`.
  - **The E2E** `files::an_object_store_pipeline_writes_each_event_once_across_a_crash`, M19b's
    changelog crash scenario on `object_store: Some("encoding: jsonl, compression: gzip")`:
    - one transaction of 100 inserts, 33 updates and 10 deletes, in slices of 40, crashed at
      `sink_committed:1`: 40 events landed;
    - the restart: 143 events, then the insert, 144;
    - the ops are `{D: 10, I: 101, U: 33}`, each key's in source order, and the inserts in order;
    - the table page has `sink_type` `object_store`, a location ending `/items/`, and a version
      of at least 5.
- [ ] **Step 2: Run them to see them fail**: `cargo test -p data-avalanche --lib wiring`,
  `cargo test -p data-avalanche-api`, `npm test` in `ui/`. Expected: compile errors, and the
  missing `sink_type`.
- [ ] **Step 3: Implement.**
  - **`wiring.rs`:**
    - `object_config`: the scheme by backend (`s3`, `gs`, `az`), and `location` =
      `<scheme>://<join(bucket, prefix)>/`;
    - `object_sink` opens the bucket with `Timeouts::DATA`;
    - `build` matches on `p.sink.kind` (Iceberg is refused first, as before).
  - **`tables.rs`:** `"sink_type": p.sink.kind.as_str()`. The `lib.rs` summary reads "its sink
    type and the sink table's facts (`delta`, for every sink type …)".
  - **UI** (D-M19e.10):
    - `SinkAt.type` gains `object_store`;
    - `TableDetail.sink_type?`, and `seedDetail` takes it from the pipeline;
    - the labels by `sinkName`/`sinkOf`.
  - **`harness.rs`:**
    - the sink line is `type: {sink_type}, …, {sink_block}`;
    - `files(table)` lists the table root's `dt=` files ending `.jsonl.gz`, sorts them by file
      name (sequence first), gunzips each and parses its lines.
- [ ] **Step 4: Run the tests and gates.**
  - `cargo test -p data-avalanche --lib`;
  - `DATA_AVALANCHE_BLESS=1 cargo test -p data-avalanche-api`, then `cargo xtask docs`;
  - in `ui/`: `npm run check`, `npm test`, `npm run build`;
  - the E2E, `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_SKIP_GCS=1 cargo test -p data-avalanche
    --features e2e-hooks --test e2e files::`, then again with `DATA_AVALANCHE_E2E_SOURCE=mysql`
    (not at once), and `changelog::` once for the harness change.
- [ ] **Step 5: Commit**: `feat(data-avalanche): object_store pipelines run; the table page and the console name their sink`.

### Task 6: The docs, and Hop 3c

**Files:**
- Modify: `docs/src/content/docs/configuration/sink.md`, `architecture/delivery.md`
- Modify: `doc/research/Type_Mapping.md`

**Interfaces:** none.

- [ ] **Step 1: Write the sink page's section "The object-store sink"**, after "Changelog mode".
  It covers:
  - what it writes, and `write_mode` (V-089);
  - the YAML example;
  - the layout, and the marker ("read `dt=*/` only");
  - the types (D-M19e.1);
  - **Reading:** the DuckDB query (`read_parquet(…/dt=*/*.parquet, hive_partitioning = true,
    union_by_name = true) ORDER BY _lsn, _seq`); Spark's `mergeSchema`; the CSV and Avro caveats
    in Spark (Q-M19e-3); CSV's `escape='"'`; DuckDB's `local-timestamp-micros` refusal;
  - **What a lister sees:** the reader's rule;
  - **Schema changes** (D-M19e.5), and another pipeline's table (`SINK_REJECTED`);
  - **Cost and housekeeping:** one file per table per flush; raising `flush.seconds`; compaction
    and expiry are the operator's.

  The page's intro and description name both sinks.
- [ ] **Step 2: Write the delivery page's section "Object-store files"**: the marker, the intent
  and commit CAS, the fence, the cleanup, and what a lister may see.
- [ ] **Step 3: Amend Type_Mapping Hop 3c:**
  - the `uuid` row's Parquet cell is `STRING`, the text;
  - the `time` row's Avro and Parquet cells are `STRING`;
  - the "Parquet and Avro" note and the reader caveat name D-M19e.1;
  - Avro's compression names D-M19e.6.
- [ ] **Step 4: Build**: `npm run build` in `docs/`. Expected: complete, no broken link.
- [ ] **Step 5: Commit**: `docs: the object-store sink — layout, reading, what a lister sees; Hop 3c's portable types`.

## After the last task

- **Pause** for the whole-branch review (CLAUDE.md).
- **After its fixes:** push, open the PR (`1.3.0 M19e: the object-store sink — change files in the
  bucket`), and don't merge.
- **At the merge:** the tracker's section marks DA-SINK-18 ✅ (the sink, the protocol of D-M19e.3,
  the reader's rule) and DA-CFG-11 🔄 (the object-store block done; bucketless sinks and a
  non-database source wait for 1.4.0 and 1.5.0).

## Deviations during execution

- **Task 1:** a second commit (`2542075`), the task review's fix round. The day-split test now
  runs day 19,699 → 19,700 → 19,699 (two files, ids `[1, 3]` and `[2]`). A NULL `_ts` → `Shape`
  is a unit test in `row.rs` (`by_day` isn't re-exported, and a log's `_ts` can't be NULL). The
  Parquet test asserts the logical tags `uuid` and `time` on the read-back fields.
- **Task 2:** a second commit (`1013d64`), the task review's fix round. Two holes in D-M19e.3 as
  planned:
  - **A lost commit CAS keeps files it may have committed.** Storage's `Contention` leaves the
    outcome unknown. So a stored document that differs from ours no longer proves our commit
    didn't land: a newer owner's intent may have followed it. Our files are deleted only when
    the re-read marker's `sequence` is below ours, since the sequence only grows. Otherwise the
    attempt retries (`SkippedCovered` if ours landed, `Fenced` for a newer owner). Pinned by
    `a_lost_commit_that_landed_keeps_its_files`.
  - **A commit without files (a reposition) keeps the sequence** and returns `Committed {
    version: sequence }`. A sequence with no file of its own would let a zombie's late file of
    that sequence pass the reader rule. Spec patch S-M19e.5 (the realization's diagram and its
    item 2, the lost commit) approved and applied (Oleksii, 2026-12-18).
  - Also in the round: the brief's missing assertions (rename, drop texts, the `note` file, the
    `.zst` read-back, the commit and partition refusal texts, the reposition's pin), the crate's
    description, `PinDoc`/`StepDoc` re-exported, a same-epoch retry test, a failed multipart
    upload aborted.
- **The reader rule** holds per sequence across every day: a sequence's committed files are the
  ones of its highest epoch. Task 6's docs say "the files", not "the one".
- **The whole-branch review** found the pending cleanup unfenced: an append deleted
  `doc.pending`'s files before any marker write, so an older writer's commit CAS, landing late on
  the same marker version (`Timeouts::DATA` outlasts the lease), could count files already
  deleted. D-M19e.3 step 3 and D-M19e.9 ("the lease is the fence") don't hold for this step. The
  fix wave claims the marker first: a CAS of the new owner epoch, the pending kept, then the
  delete; the same on the guard-skip and reposition paths. Spec patch S-M19e.6 (the
  realization's item 2, and Phase 4 contract item 2: the object store's commit point is the
  marker's commit CAS) approved and applied (Oleksii, 2026-12-18).
- **Fix wave 1's re-review** found the claim no fence on S3 for one epoch: a same-epoch claim is
  the read document byte for byte, and an S3 version (ETag) is the content's hash, so our own
  late commit CAS (answered `Transient`, landing after the retry deleted the files) still matched.
  D-M19e.2's marker gains `claims`, a count every claim raises and every later write carries.
  Spec patch S-M19e.7 (the realization's items 1 and 2) approved and applied (Oleksii,
  2026-12-22).
- **Fix wave 2's re-review** found a reposition able to repeat an earlier document: it writes no
  claim and keeps the sequence, so two opposite repositions in one epoch (p1 → p2 → p1) rewrite
  the bytes of the first, and on S3 a delayed reposition CAS could land and move the position
  back. A reposition raises the claim count too. Spec patch S-M19e.8 (item 1) approved and
  applied (Oleksii, 2026-12-22).
