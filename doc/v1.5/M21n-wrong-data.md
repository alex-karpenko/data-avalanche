---
updated: 2027-01-02
domain: Data Flow
tags: [v1.5, implementation-plan, m21n, code-review, postgresql, mysql, kafka-source, toast]
resolves: [DA-SRC-52, DA-SRC-53, DA-SRC-54, DA-SRC-55, DA-SRC-56, DA-SRC-57, DA-SRC-58, DA-SRC-59, DA-FLOW-11, DA-FLOW-12, DA-SINK-27, DA-TYPE-9, DA-SNAP-34, DA-SNAP-36]
---

# M21n — Wrong Data — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 1.5.3's first milestone (Oleksii, 2027-01-01: "agree, commit review report and your conclusions,
start 1.5.3 planning"). It fixes every finding of the code review of 1.5.2 that puts a wrong value, a wrong
key or a wrong order in the lake, and the inputs that stop a pipeline where they should halt one table.
- **DA-SRC-52** (C-12, 🟡): a PostgreSQL key with `INCLUDE` columns is read with them, so an update of an
  included column adds a second row.
- **DA-SRC-53** (C-13, D-9, 🟡): from a Kafka source, five of Debezium's placeholder forms land as data.
- **DA-SRC-54** (C-3, D-6, 🟡): in a binlog file past 4 GiB, later changes sort before earlier ones.
- **DA-FLOW-11** (C-23, 🟡): a large value the source left out, and the lake never held, becomes NULL unsaid.
- **DA-SINK-27** (C-18, and found by this plan, 🟡): our Kafka sink writes NULL for an unchanged `uuid[]` or
  `bytea[]`, where Debezium writes its placeholder.
- **DA-SRC-55** (C-16, 🟢): a registry's refusal is kept until the pipeline restarts.
- **DA-SRC-56** (C-6, C-7, C-17, C-20, 🟢): a crafted or odd input overflows, panics or takes gigabytes.
- **DA-SRC-57** (C-19, 🟢): a table's columns and its key are read at two moments.
- **DA-TYPE-9** (C-22, 🟢): a 32-bit float inside JSON reads `1.100000023841858` for `1.1`.
- No gap ID: A-4 (SQLSTATE read out of a text), A-6 (the calendar twice), T-9 (untested MySQL columns).

**Architecture:**
- PostgreSQL's catalog read becomes one statement, with an index's own key columns. **A table whose cached
  key isn't the catalog's halts at the start**, so an upgrade stops the wrong writes at once.
- One function of the codec knows the placeholder's forms, for every encoding.
- The Delta sink reports the rows it inserted without a value, through `CommitCost`, to a metric and a warning.

**Tech Stack:** Rust 1.101, no new dependency. Astro Starlight in `docs/`, Grafana JSON in `deploy/`.

**Spec:**
- `doc/specs/Data-Flow.md` (TOAST columns; Phase 2b), `System-Overview.md` (metrics),
  `Schema_Change_Detection_and_Evolution.md` (§7.1, §8.2). **Patches S-M21n.1–7 below are approved and applied.**
- `doc/research/Type_Mapping.md` (the placeholder's forms).
- `doc/reviews/code-review-full-20261231.md` and its triage: the findings. Evidence: V1–V9 below.

## Global Constraints

- **No new config key, V-rule, halt code, event kind or persisted field.** One new metric,
  `data_avalanche_sink_rows_missing_values_total`.
- Nothing that 1.5.2 recorded changes its form: a rollback needs no step, with one exception. A table with
  `INCLUDE` columns that was copied again on 1.5.3 is cached with its right key, which 1.5.2 takes for a key
  change: its next rescan halts the table.
- A table halts alone. Only what the source can't serve at all ends the pipeline.
- A `COLUMN_TYPE`, a topic's name and a message's fields are input: no `unwrap`, index or unchecked
  arithmetic on them.
- Every fix has a test that fails without it.

## Review Focus

1. **A real key change, made while the pipeline was down.** The start halts the table too, before the
   stream reaches the change; nothing is lost, as the change halts it there anyway. The other tables go on.
   Pinned: `a_changed_identifier_halts_at_the_start`.
2. **A document that only names the placeholder** (`{"__debezium_unavailable_value": "x"}`) is data. Pinned:
   `a_value_that_names_the_placeholder_is_data`.
3. **A healthy table with large values must not warn.** Masked updates of rows the lake holds, mixed with
   inserts, count nothing. Pinned: `a_commit_counts_the_rows_it_left_without_a_value`.
4. **A binlog header the count disagrees with** is still believed, as today. Pinned:
   `offsets_go_on_past_4_gib`.
5. **DDL running while the catalog is read.** Pinned: `a_rename_never_splits_a_table_s_description`.

## Decisions and rulings

- **D-M21n.1 — A table with a wrong key halts at the upgrade (Oleksii agreed the halt and the upgrade page,
  2027-01-01; where it halts is Claude's).** `UNSAFE_DDL`, at the first start. Without the check, a start
  compares columns alone, keeps the old key and goes on writing under it until the hourly rescan (never,
  with `rescan_interval: 0`). The operator moves the sink table aside and copies the table: every sink
  records the key and refuses another. No automatic rebuild.
- **D-M21n.2 — What the lake can't know is counted from below (Claude).** A MERGE counts its inserts, not which
  rows they were, and asking the table first would cost a second scan at every flush. So the count is the
  larger of two bounds: the rows an update moved to a new key (known exactly in the buffer), and the
  inserts beyond the rows that came whole. It never counts a healthy row. It can miss a masked update of a
  row never copied when the same flush also carries whole updates of rows the lake holds. The metric's
  text says "at least".
- **D-M21n.3 — The moved row's old value isn't copied (Claude).** The spec says so already, and the two ways out
  (`REPLICA IDENTITY FULL`, `re_query`) exist.
- **D-M21n.4 — A placeholder's text form counts in any text column (Claude).** Protobuf has no semantic types,
  so an `hstore` arrives there as plain text, and a `uuid[]` as a list of strings.
- **D-M21n.5 — Our Kafka sink writes the same two forms (Claude).** It wrote NULL for an unchanged `uuid[]` and
  `bytea[]` because probe K7 hadn't measured them. `smallint[]`, `numeric[]`, `real[]`, `float8[]`,
  `boolean[]` and the timestamps' stay NULL: Debezium writes NULL too.
- **D-M21n.6 — The registry's answers aren't kept, a schema's are (Claude).** A 404 or a 401 is asked again at
  the next message of a table that isn't halted; a schema that doesn't parse never is.
- **D-M21n.7 — A decimal's scale is bounded by PostgreSQL's own limits (Claude)**, −131072…16383, not the
  −1000…16383 of the triage: a wider bound costs 131 kB of text at most, and refuses no real value.
- **D-M21n.8 — A dump by file past 4 GiB is refused (Claude).** `COM_BINLOG_DUMP` holds 32 bits and the client
  cuts the rest off. Until now our position wrapped with the header, so the request named another event.
  With C-3 fixed the position is right, and only `replication_type: binlog` can meet this, when it stops
  between a huge transaction and the file's end. `binlog_purge_action` then decides. D-6's advice on
  `max_binlog_cache_size` isn't needed.
- **D-M21n.9 — C-18 is defence in depth.** The buffers halt a table on an unchanged key before the codec sees
  it, so only a future caller could meet it.

**Not included:** M21o's and M21p's findings; row values in error texts (A-5, M21p); copying a moved row's
value inside the lake; Debezium's own NULLs, which no reader can tell from real ones (D-9: documented).

## Spec patches (approved 2027-01-01, applied)

- **S-M21n.1 — `Data-Flow.md`, TOAST columns, step 4.** "writes NULL and increments a metric. This includes"
  becomes:
  > writes NULL; `data_avalanche_sink_rows_missing_values_total` counts such rows, at least (a MERGE counts
  > its inserts, not which rows they were), and the status warns once per table. This includes
- **S-M21n.2 — `System-Overview.md`, the metrics' Sink row.** After "…`merge_concurrency`), ":
  > `data_avalanche_sink_rows_missing_values_total` (rows inserted with NULL for a large value the source left
  > out and the table doesn't hold; at least),
- **S-M21n.3 — `Schema_Change_Detection_and_Evolution.md`, §8.2.** After "drift check only (§0, §3-A).":
  > One drift halts the table there and then: the same columns under another identifier. The change is
  > Unsafe wherever it is found (§7.1), and until then rows would go on under the old key.
- **S-M21n.4 — `Data-Flow.md`, Phase 2b, the file-and-position checks.** Before "└─► COM_BINLOG_DUMP at
  <file>:<pos>":
  > ├─► <pos> past 4 GiB: the command holds 32 bits, so the server can't serve it:
  > │     binlog_purge_action

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-source-pg/src/catalog.rs`, `tests/pg/resolve.rs` | 1 | `describe`, one statement |
| `crates/data-avalanche-pipeline/src/worker.rs` | 1 | `same_key`; the halt in `phase_0` |
| `crates/data-avalanche-source-pg/src/{error,connect,connector,slot,snapshot,value}.rs` | 2 | `SqlFailure`; core's calendar |
| `crates/data-avalanche-codec/src/decode/connect.rs`, `tests/decode.rs` | 3 | the placeholder's forms, the scale, the float |
| `crates/data-avalanche-codec/src/{debezium,debezium_json}.rs` | 3 | the two forms written; the unknown key refused |
| `crates/data-avalanche-source-kafka/src/{kafka_decoder,stream,template}.rs` | 3 | refusals, timestamps, names |
| `crates/data-avalanche-core/src/{change_set,sink}.rs` | 4 | `moved_unchanged`, `rows_missing` |
| `crates/data-avalanche-pipeline/src/{buffer,status}.rs`, `sink-delta/src/{write,sink}.rs` | 4 | the count and the warning |
| `crates/data-avalanche-{cluster,telemetry}/src/`, `deploy/` (the pipeline dashboard, twice) | 4 | the metric and its panel |
| `crates/data-avalanche-source-mysql/src/{binlog,stream,types}.rs`, `tests/mysql/stream.rs` | 5 | offsets, the dump, `members`, T-9 |
| `crates/data-avalanche/tests/e2e/{kafka_source,toast}.rs` | 3, 4 | one scenario each |
| `docs/src/content/docs/`, `doc/research/Type_Mapping.md` | 1, 3, 4, 5 | the pages of what each task changes |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md` | 6 | §126, the index, the notes |

## Verification (where the code came from)

Claude built every task in a scratch worktree at `13ebc4e` (1.5.2 and the review), 2027-01-01, on macOS with
`test-infra`'s servers. The code of the tasks is that worktree's, described here, not copied.

- **V1 — Each test fails without its fix.** With the fixes taken out and the tests left in, 17 tests fail, at
  least one for each finding of Tasks 1, 3, 4 and 5 but T-9. Not shown this way:
  `a_quoted_sqlstate_isnt_the_errors_own` (it doesn't compile without the type), the status and telemetry
  tests of Task 4, and the two that pin what is already right (`a_value_that_names_the_placeholder_is_data`, T-9's).
- **V2 — PostgreSQL's catalog.** `--test pg` passes on 15, 18 and 19 without its `tls::` tests (the worktree
  has no certificates) and the streaming-replica test. CI runs both.
- **V3 — Real Debezium 3.8**, PostgreSQL 19: without the fix the `hstore` in the lake becomes the placeholder's
  object. With it all eight columns keep their values, in JSON, Avro and Protobuf.
- **V4 — The lost value.** Without the fix the E2E scenario times out on the metric; with it, the two rows, the
  metric and the warning are as the plan says. The standing TOAST scenario passes.
- **V5 — T-9** passes on MySQL 9.7 and MariaDB 12.3 with the code of 1.5.2: no bug was there.
- **V6 — The upgrade page's query** finds the table on PostgreSQL 19.
- **V7 — The sinks' own keys.** Delta (mirror and changelog), the files and Kafka each record the key and refuse
  another, read in the code: so "start the table afresh" is the advice for all.
- **V8 — The whole workspace**, hermetic: 62 test binaries, 2,639 tests, no failure. `cargo fmt --check`; clippy on
  the workspace, with `e2e-hooks`, and without default features.
- **V9 — E2E**, PostgreSQL 19: `kafka_source::` and `schema::` (and one of `kafka::`): 17 scenarios, all
  pass; `toast::` ran in V4.

**Not run:** the docs pages' new texts and their build, `promtool` on the dashboards, the full E2E suite, E2E from
MySQL and MariaDB, a real upgrade from 1.5.2, and a binlog file really past 4 GiB (the unit tests feed
the headers). Tasks 1 to 6 run the first two; CI and the release's verification run the others, but for the
last.

## Tasks

### Task 1: A table's key is its index's key, and a changed one halts at the start (C-12, C-19)

**Interfaces — Produces:** `catalog::describe(&Client, &[u32]) -> Result<BTreeMap<u32, Described>,
tokio_postgres::Error>`, unchanged for its callers; `worker.rs`: `fn same_key(cached: &TableSchema,
now: &TableSchema, fold: bool) -> bool`.

- [ ] **Step 1: Write the failing tests.**
  - `resolve.rs`, `an_index_s_included_columns_arent_its_key`. `t (id int, name text, PRIMARY KEY (id)
    INCLUDE (name))`, `name` nullable: nothing halted, the identifier `["id"]`. `k`, whose replica identity
    is a unique index on `(region, code COLLATE "POSIX") INCLUDE (note)` with `tables.primary_key` on both:
    `["region", "code"]`.
  - `resolve.rs`, `a_rename_never_splits_a_table_s_description`. A task renames the key column `id` ↔ `key`
    without a pause, while the connector resolves 300 times: no read halts the table, and each identifier is
    one of its columns.
  - `worker.rs`, `a_changed_identifier_halts_at_the_start`. Tables `a` and `b`, `a` keyed `(id, doc)`. A first
    run ends. The catalog's key becomes `(id)`, and one transaction inserts row 7 into `a` and row 8 into
    `b`. The next run: `a` has no row 7 and is halted `UnsafeDdl`, its detail naming `(id)` and
    `(id, doc)`; `b` has row 8.
- [ ] **Step 2: Run them.** `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-pg --test pg resolve::`
  and `cargo test -p data-avalanche-pipeline --lib a_changed_identifier`. Expected: a halt
  `IDENTIFIER_NOT_USABLE` for the nullable `name`; a halt within the 300 reads; row 7 in `a`.
- [ ] **Step 3: Implement `describe`** as one statement: `pg_class` with its namespace, `CROSS JOIN LATERAL`
  the columns as parallel arrays in `attnum` order, `LEFT JOIN LATERAL` the primary and the identity
  index, each with its key's names and the names and collations of those sorted otherwise, all over
  `WHERE ord <= i.indnkeyatts`. A table gives one row per index, or one with NULLs.
- [ ] **Step 4: Implement the halt** in `phase_0`'s schema match, after the arm for `cleared`, for
  `Plan::Resume` with `same_columns` and not `same_key`:
  `HaltReason::UnsafeDdl { detail: "its identifier is (<now>) now, and the sink's rows are keyed by (<cached>):
  start the table afresh" }`, the names joined by `, `. `same_key` folds case as `same_columns` does.
- [ ] **Step 5: Run** both crates' suites, and `--test pg` on PostgreSQL 15 and 18 too
  (`DATA_AVALANCHE_PG_PORT=55415`, `55418`).
- [ ] **Step 6: The pages.**
  - `runbooks/upgrade.md`, "From 1.5.2 to 1.5.3: PostgreSQL keys with `INCLUDE` columns". Until 1.5.3 an index's
    included columns were taken for key columns, so an update of one added a row beside the old one. The
    first start on 1.5.3 halts such a table (`UNSAFE_DDL`). Find them before the upgrade:
    `SELECT i.indrelid::regclass FROM pg_index i WHERE i.indisprimary AND i.indnatts > i.indnkeyatts;`.
    Then move the sink table aside and copy it (the halted-table page's "Start a table afresh"). A table with
    `tables.primary_key` isn't affected. One that halted `IDENTIFIER_NOT_USABLE` for a nullable included
    column only needs a snapshot job.
  - `runbooks/halted-table.md`, `UNSAFE_DDL`'s cause: a key change found at a start too.
- [ ] **Step 7: Gates and commit.** `fix(source-pg): an index's INCLUDE columns aren't key columns, and a changed
  key halts at the start (DA-SRC-52, DA-SRC-57)`

### Task 2: PostgreSQL's errors carry their code (A-4, A-6)

**Interfaces — Produces** (crate-private, `error.rs`):
```rust
pub(crate) struct SqlFailure { pub code: Option<Box<str>>, pub error: SourceError }
impl From<SqlFailure> for SourceError;   // the class
impl From<SourceError> for SqlFailure;   // a failure of the client's own: no code
pub(crate) fn sql_error(e: tokio_postgres::Error) -> SqlFailure;
pub(crate) fn server_error(code: &str, message: &str, detail: Option<&str>, hint: Option<&str>) -> SqlFailure;
```
`Connector::{command, bounded, read}` return `SqlFailure`; `snapshot.rs`'s `dropped` and `chunk_error` take one.
`Box<str>`, not `String`: clippy refuses the larger `Err`.

- [ ] **Step 1: Write the failing test.** `snapshot.rs`, `a_quoted_sqlstate_isnt_the_errors_own`: a client failure
  `"TLS: a proxy said (SQLSTATE 42501)"` passes `chunk_error` unchanged; an `XX000` whose hint says
  `(SQLSTATE 42P01)` stays permanent. The three standing tests build their errors with `server_error`.
- [ ] **Step 2: Run it.** Expected: it doesn't compile (no `SqlFailure`).
- [ ] **Step 3: Implement.** `chunk_error` halts on `table_scoped`, else answers as `dropped`. `sqlstate(text)`
  stays for the replication connection alone, whose crate gives a text only.
- [ ] **Step 4: The calendar.** `value.rs` takes `civil_from_days` and `days_from_civil` from core and drops its
  own; `date_text` keeps its ` BC`. The standing round-trip property covers it.
- [ ] **Step 5: Run** the crate's suite, with `DATA_AVALANCHE_IT=1`; gates; commit.
  `fix(source-pg): a query's error carries its SQLSTATE; one calendar`

### Task 3: What a Kafka message says is what lands (C-13, C-16, C-17, C-18, C-20, C-22, C-6, D-9)

**Interfaces — Produces:** `decode/connect.rs`: `SCALES: RangeInclusive<i64> = -131_072..=16_383`;
`fn placeholder(s: &str) -> bool`; `fn widened(f: f32) -> f64`. `debezium.rs`: `pub(crate) const
UNAVAILABLE_UUID: [u8; 16]`, `b68a35a7-17ad-35b3-af2a-ae46edb4545a`.

- [ ] **Step 1: Write the failing tests.**
  - `decode.rs`, `every_type_s_placeholder_is_unchanged`. In JSON, each `Unchanged`: an `hstore` as
    `{"<p>":"<p>"}` in a `Json` string and in a plain one; as a map of that pair; `uuid[]` and a plain list
    with `["b68a35a7-17ad-35b3-af2a-ae46edb4545a"]`; `bytea[]` with the placeholder's bytes; `jsonb[]` with
    it bare and in JSON quotes.
  - `decode.rs`, `a_value_that_names_the_placeholder_is_data`: `{"<p>":"x"}`, `{"<p>":"<p>","k":"v"}` and
    `["<p>"]` in a `Json` column read as they are.
  - `connect.rs`, `a_variable_decimal_s_scale_is_bounded`: −131072 and 16383 read; −131073, 16384, `i64::MAX` and
    `i64::MIN` are `DecodeError::Value`. `a_float32_in_json_prints_its_own_digits`: `[1.1, NaN]` gives
    `[1.1, "NaN"]`.
  - `debezium_json.rs`, `an_unchanged_uuid_or_bytea_array_is_the_placeholder`; a `float8[]` beside them is null.
    `a_masked_key_isnt_a_key_change`'s second half: without a before-image, `CodecError::Value` names `k`.
  - `kafka_decoder.rs`, `a_registry_s_refusal_is_asked_again`: two messages ask twice after a 404, and after a 500.
    `a_schema_that_doesnt_parse_is_kept`: once; and a message read after a 401 was repaired decodes.
  - `stream.rs`, `a_message_s_timestamp_saturates`. `template.rs`, `a_name_that_isnt_ascii_fills_the_template`:
    `shop.público.órdenes`.
  - `e2e/kafka_source.rs`, `debezium_s_placeholders_keep_every_type_s_value`. Real Debezium in JSON, Avro (with
    `hstore.handling.mode: map`) and Protobuf. One row with `hstore`, `uuid[]`, `bytea[]`, `jsonb[]`, `jsonb`,
    `text`, `text[]` and `int[]`, each `STORAGE EXTERNAL` and past 2,000 bytes. An update of another column
    leaves all eight in the lake as they were.
- [ ] **Step 2: Run them.** Expected: the five forms read as data; the others fail as the findings say; the
  scenario fails at `json.h became {"__debezium_unavailable_value":…}`.
- [ ] **Step 3: Implement the codec.** `placeholder(s)`: bare; or, when `s` is at most three times as long as it
  and contains it, a JSON string of it or an object of the one pair. Nothing else is parsed: this runs for
  every text value. `unavailable` uses it for text, for `json` and for a one-element list, and knows the
  map, the bytes and the UUID.
- [ ] **Step 4: Implement the source.** `parsed` and `parse_new` keep only a schema or why it doesn't parse;
  `registry_failure`'s answers pass through. `micros(ms)` saturates, at the three places that multiplied.
  `fill` splits with `split_at_checked`.
- [ ] **Step 5: Run** the two crates' suites and the scenario (test-infra's profile `connect`,
  `DATA_AVALANCHE_E2E_CONNECT=1`, `--test-threads=1`).
- [ ] **Step 6: The pages.**
  - `configuration/kafka-source.md`, "Debezium's placeholder", and `limitations.md`: it keeps the sink's value in
    every form Debezium gives it. **Debezium itself sends NULL** for an unchanged array of `smallint`,
    `numeric`, `real`, `double precision`, `boolean` or a timestamp, and for a `varbit`: nothing tells it
    from a real NULL, so the lake's value becomes NULL. `REPLICA IDENTITY FULL` on the table avoids it.
  - `Type_Mapping.md`: both lists of the placeholder's forms.
- [ ] **Step 7: Gates and commit.** `fix(codec): every form of Debezium's placeholder keeps the value
  (DA-SRC-53, DA-SRC-55, DA-SRC-56, DA-SINK-27, DA-TYPE-9)`

### Task 4: A value the lake never held is counted and said (C-23)

**Interfaces — Produces:** `TableChangeSet.moved_unchanged: usize`; `CommitCost.rows_missing: u64`;
`CollapsedRow.moved: bool`; `write.rs`: `pub fn rows_missing(cs: &TableChangeSet, inserted: u64) -> u64`;
`Written.rows_missing: u64`.

- [ ] **Step 1: Write the failing tests.**
  - `buffer.rs`, `a_moved_row_still_masked_is_counted`. `moved_unchanged` after: a key change with the value left
    out, 1; then a masked update, 1; moved twice, 1; then a whole update, 0; a key change of a row the buffer
    holds whole, 0; a masked update without a key change, 0.
  - `sink-delta/src/sink.rs`, `a_commit_counts_the_rows_it_left_without_a_value`. `rows_missing` of five commits
    in turn: two whole rows, 0; a masked update of a stored row with a whole insert, 0; masked updates of two
    rows the table lacks, 2; a moved row (`moved_unchanged` 1) with a whole update of a stored one, 1; the
    same again, 0.
  - `status.rs`, `rows_without_a_value_warn_once_a_table`. `telemetry/tests/`: the family, its `table` label and
    its removal; 42 families.
  - `e2e/toast.rs`, `a_value_the_lake_never_held_is_null_and_said`. `mode: never`, a 100 kB value in row 1 before
    the start. Row 1 updated, then row 2 inserted, flushed and moved to 3: both hold NULL, the metric reads 2,
    and the log has `table <schema>.blobs: rows hold NULL`.
- [ ] **Step 2: Run them.** Expected: they don't compile.
- [ ] **Step 3: Implement the count.** With `masked` the upserts that have any mask set and `whole` the others:
  `max(min(moved_unchanged, inserted), inserted − whole)`, no less than 0. Every other sink reports 0: a Kafka mirror
  writes the placeholder, and a changelog lists the columns.
- [ ] **Step 4: Implement the rest.** `WorkerStatus::committed` warns when `rows_missing > 0`, without the
  number, so `warn` shows it once a table. The metric `sink_rows_missing_values`, per table as the MERGE's
  are, and in the same three places of its removal. The panel "Rows missing a value" in
  `deploy/grafana/data-avalanche-pipeline.json` and its copy under `deploy/helm/`, beside "MERGE wait".
  `cargo xtask docs`.
- [ ] **Step 5: Run** the crates' suites and `e2e toast::`.
- [ ] **Step 6: The pages.** `configuration/sources.md`, "Large values": `carry_forward` has no value to keep for a
  row the lake doesn't hold (`snapshots.mode: never`, then an update) or under a changed key. The row gets
  NULL, the status warns, the metric counts. `REPLICA IDENTITY FULL` or `re_query` avoids it; a snapshot job
  fills the rows. `deployment/observability.md`: the Sink row.
- [ ] **Step 7: Gates and commit.** `feat(sink-delta): rows left without a large value are counted and said
  (DA-FLOW-11)`

### Task 5: MySQL's offsets past 4 GiB, and its odd columns (C-3, C-7, D-6, T-9)

**Interfaces — Produces:** `stream.rs`: `fn dump_pos(p: &BinlogFilePos) -> Result<u64, SourceError>`.

- [ ] **Step 1: Write the failing tests.**
  - `binlog.rs`, `offsets_go_on_past_4_gib`. From 4294967200: `log_pos` 4294967290, size 90; then `log_pos` 94,
    size 100, ends at 4294967390; an unset one counts on; a `log_pos` of 5000 the count disagrees with is
    taken.
  - `stream.rs`, `a_file_dump_past_4_gib_is_refused`: 4294967295 passes, 4294967296 is `PositionUnreachable`.
  - `types.rs`, `members_of_a_malformed_type_dont_panic`: `enum`, `a)b(c`, `enum(`, `)(`, `enum('a'`.
  - `tests/mysql/stream.rs`, `generated_and_invisible_columns_are_read` (T-9: it passes as the code is). A
    `VIRTUAL`, a `STORED` and an `INVISIBLE` column, and on MySQL a generated invisible primary key: the same
    values in a chunk and in a change.
- [ ] **Step 2: Run them.** Expected: 94; the position passes, cut; a panic.
- [ ] **Step 3: Implement.** `Offsets::event` keeps its own count when the count's low 32 bits are the header's.
  `dump_pos` goes through `purge_action`, as the other refusals of `open_stream` do. `members` splits at the
  first `(` and the last `)` after it.
- [ ] **Step 4: Run** the crate's suite, and the T-9 test on `mysql-97` and `mariadb-123`.
- [ ] **Step 5: The page.** `configuration/sources.md`, `binlog`: a position past 4 GiB in a file, which only a
  transaction that large makes, can't be resumed from; `binlog_purge_action` decides.
- [ ] **Step 6: Gates and commit.** `fix(source-mysql): offsets go on past 4 GiB (DA-SRC-54)`

### Task 6: The tracker and the index

- [ ] **Step 1:** §126's rows ✅, each with its test; `updated:`. 1.5.3 rows, not counted.
- [ ] **Step 2:** `doc/v1.5/README.md`: this milestone's row; "For the 1.5.3 release notes": the keys with
  `INCLUDE` columns and the upgrade page first, then the placeholder's forms, the offsets, the new metric.
- [ ] **Step 3:** `npm run build` in `docs/`; `cargo xtask docs --check`; `promtool` and the packaging tests for
  the dashboards.
- [ ] **Step 4: Commit.** `docs: M21n's tracker rows and notes`

## Deviations

What execution, the reviews and the rulings changed, by task. Rulings are Claude's unless said otherwise.

**The run.** Oleksii, during Task 1: all tasks without pauses, then the branch review and the PR. Tasks 4b,
4c and 4d were added for bugs found on the way, each older than this milestone; DA-SRC-58 and DA-FLOW-12
were fixed inside Tasks 3 and 4. The task reviews left minors for the whole-branch review's fix wave.

Task 1 (`3269df2`):
- `runbooks/upgrade.md` says a `tables.primary_key` entry that names an included column halts
  `IDENTIFIER_NOT_IN_REPLICA_IDENTITY`. Step 6 said such a table "isn't affected" (measured).

Task 2 (`4e1a2c2`):
- A read connection the server refuses with a table-scoped code (`CONNECT` revoked) ends the pipeline, not
  one table: a refused connection is the source's.

Task 3 (`c84a2a4`, `9223437`, `725a4ac`):
- The stream, not the decoder, remembers a table's refusal, until it reopens or a replay of the table
  starts (D-M21n.6's place). A refusal past a replay's end isn't kept.
- Our Kafka sink writes `date[]`'s placeholder too, as day numbers, as Debezium does (D-M21n.5).
- The review's minors and the `binary.handling.mode` question were taken in the first fix round. Measured:
  `hex` and `base64` send NULL for an unchanged `bytea[]`, and `base64` for `bytea` too.
- **DA-SRC-58:** a job's copy outside the config ignored its halt (`session.rs`, outside the task's files).

Task 4 (`4b858a6`, `50dbe30`, `7bb5d5c`):
- The plan's reference code counted a healthy row (a key moved away and back); the buffer's own image answers
  first.
- **DA-FLOW-12:** a value that would come from a deleted row is written NULL and counted.
- Nothing is counted or warned of while a table is copied in chunks. A Kafka replay's rows are counted, so
  D-M21n.2's "never" isn't strictly true.
- A Debezium key changed and changed back within one flush becomes NULL, counted: a `d` and a `c` can't be
  told from a new row.

Task 4b, added (`1e6a400`, `3416d5c`): **DA-SNAP-34**, a masked update inside a chunk's window.
- The emitted image is always whole: a value an earlier logged writer sent is filled from the image before.
- A move onto a key bars filling only for a read that missed the move.
- A fix in the testkit: `FakeTxn::update_key` keeps the moved row's value.
- A masked move during a copy can leave a NULL that nothing counts: a sentence in `configuration/sources.md`,
  not a count (a later chunk may fill the row, so counting would raise false alarms).
- A chunk read again twice in a row adds a status warning.
- **DA-SNAP-35** stays open: the narrow fix trades 2 wrong values for 46 silent NULLs in 40,000 histories
  and is incomplete at the last chunk. **DA-SNAP-37** (the log's memory) goes to 1.6.0's M22b.

Task 4c, added (`52fde1f`, `bfd26a7`): **DA-SNAP-36**, a chunk that waited for a table rewrite.
- The chunk takes `ACCESS SHARE` before its snapshot. A role with grants on the columns alone takes no lock,
  as today, and `source-privileges.mdx` says what it can lose.
- The chunk also reads its columns' types, one catalog statement in the same round trip: some type changes
  decoded silently wrong.
- A toast E2E's window is now a hook point (`HookPoint::ChunkRead`, `DATA_AVALANCHE_E2E_HOLD`), since the
  lock closed the old one.

Task 4d, added (`1576943`): **DA-SRC-59**, `re_query` over an older row.
- `default_transaction_isolation` isn't a session option (a pooler may refuse it). The re-read sets READ
  COMMITTED in its own transaction; other catalog reads follow the role's default, as before.

Task 5 (`341894b`, `7347bad`, `5c4aafc`):
- MariaDB leaves `ANNOTATE_ROWS` out of a dump, so the count falls short there. The end offset is the value
  nearest to the count with the header's low 32 bits. This replaces Review Focus 4 ("a header the count
  disagrees with is still believed") and Step 1's "a `log_pos` of 5000 … is taken". Its limit: 2 GiB of
  left-out events in a row.
- After a GTID reconnect inside a file past 4 GiB, `_seq` offsets can be 4 GiB or more short (documented).
- On MariaDB a position past 4 GiB isn't asked of `BINLOG_GTID_POS`, so D-M21n.8's refusal is reached.

The whole-branch review's fix wave:
- **A new position past 4 GiB waits** (without GTIDs). `re_snapshot` ran in a loop without a delay: the new
  position was in the same file, and refused again. It is now a transient failure at the four places that take
  a new position (`reset_position`, a first start, a lost position, a changed server), all through one function
  (`a_new_position_past_4_gib_waits`), since the server starts its next file by itself once the large
  transaction is written. This corrects an earlier ruling, an error
  that stops the pipeline.
- **The upgrade page:** upgrade first, let the table halt, then move the sink table aside (1.5.2 would make it
  again under the wrong key). It also names the other tables that halt at the first start. For a Kafka topic
  whose writers use different key schemas, the way out is the old key in `tables.primary_key`, and the
  halt says so (`a_halted_key_named_in_the_config_is_copied_again`,
  `a_configured_key_wins_over_the_newest_message_s`).
- **`re_query` waits for the commit it reads**, up to a second, before the read counts as failed: a commit is
  usually visible within milliseconds, and the retry's backoff held the stream for half a second or more.
  The stream waits meanwhile, so after a wait in vain the next ones last 100 ms, until one sees its commit:
  a standby that stays away costs each commit little.
- **A narrow step back from 1.5.2, left** (DA-FLOW-12): after a crash between the sink's commit and the
  checkpoint, a replay flushed at other bounds can write NULL over a right value: insert row 2 whole, delete
  key 1, move row 2 to key 1 with its value left out. 1.5.2 kept the value there. It is counted and warned of.
- Only the Delta sink counts rows without a value. A Kafka mirror also writes NULL for a row moved onto a
  deleted key, and nothing counts it: the pages say so.
- Debezium's NULLs, measured: arrays of `time` too, and `base64-url-safe` behaves as `base64`. An `interval[]`
  column isn't in Debezium's messages.

**Tests run** (the task reports). The last workspace run, after both fix waves: 2,681 passed, and
`cargo test -p data-avalanche --features e2e-hooks --lib` 43, which the gates now count beside it. Not run
locally: PostgreSQL 16 and 17, and 15 and 18 after Task 1 (`weekly.yml` runs 15–18, not the pull request);
`promtool` (`ci.yml` runs it); the TLS and Azurite tests (`ci.yml`'s `integration` job runs them); a real
binlog file past 4 GiB.

**The E2E suite**, whole, on the first fix wave's code (`ab6ec32`, 2027-01-01): PostgreSQL 19, MySQL 9.7 and
MariaDB 12.3, 106 of 107 passed on each. The one that failed each time sends its traces to Jaeger, whose
container wasn't running; with it running, that test passed on all three, on the second wave's code
(`1d9f00f`). The second wave changes only a halt's text, comments and documents, so the suite wasn't
repeated whole.

## Spec patches found in execution

Proposed 2027-01-01, approved by Oleksii and applied 2027-01-02, all in `doc/specs/Data-Flow.md`.
- **S-M21n.5**, TOAST columns, step 3, appended:
  > The target's row must be the changed row: where the same flush deletes the key and moves another row onto
  > it, the column is written NULL, and counted by the Delta sink as in step 4.

  and step 4, at its end (first put after "…warns once per table.", moved with Oleksii's approval):
  > While a table is copied in chunks, nothing is counted or said for it.
- **S-M21n.6**, Phase 1 step 2c, after "the stream already has the newer change.":
  > Where the logged changes left a large value out (TOAST columns, Phase 2a) that the chunk's row holds, the
  > row as those changes made it is emitted in its place, with that value filled in, unless the value was
  > another row's.
- **S-M21n.7**, Phase 1 step 2b: "(PG: `pg_current_snapshot()`)" becomes
  > (PG: the table's ACCESS SHARE lock, then `pg_current_snapshot()`: a snapshot older than a table rewrite
  > would read the table as empty)
