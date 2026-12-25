---
updated: 2026-12-25
domain: Sink
tags: [v1.4, implementation-plan, m20g, kafka, e2e, docs, console, api]
resolves: [DA-API-24]
---

# M20g — Delivery for the Kafka Sink — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the Kafka sink (M20c–M20f) gets what a release needs around it:
- the E2E suite runs it end to end on PostgreSQL and MySQL/MariaDB, and the CI jobs that run
  the suite start Kafka and its registry;
- the docs site has a page for it;
- the console speaks of each sink's tables in that sink's terms (DA-API-24);
- the API refuses a truncating snapshot job on a Kafka mirror pipeline, before anything is
  recorded;
- the carry-overs from M20c, M20d and M20f.

**Architecture:**
- **No new runtime path.** A Kafka mirror's truncate halts its table (M20f). The API refuses
  such a job up front (`422`), so the halt only comes from the stream. The API's pipeline list
  names each sink's `write_mode`, so the console can tell a Kafka mirror from a changelog.
- **The console** takes its per-sink text from one module, `ui/src/model/sinks.ts`. It holds
  one set of words per sink and mode: Delta mirror, Delta changelog, object store, Kafka
  changelog, Kafka upsert topic. The table page, the pipeline's copy dialog, the job page and
  the Tables page read that module.
- **The E2E harness** gains a Kafka sink line (`Options.kafka`), each test's own topic prefix,
  explicit state (a Kafka pipeline has no bucket) and topic cleanup. A `topics.rs` module reads
  the topics as a `read_committed` consumer would.
- **The Kafka sink's reader** (the API's table page) shares one read of the markers topic
  among the calls made at once (M20c's carry-over).
- **The xtask docs generator** links every key a rule's field text lists, not only the leading
  one (M20d's carry-over).

**Tech Stack:** Rust 1.100.1. `rdkafka` and `reqwest` become dev-dependencies of
`data-avalanche` (both are in the workspace already; the lock gains two lines). Svelte 5 and
vitest in `ui/`, Astro Starlight in `docs/`. The E2E runs use test-infra's `kafka` (apache/kafka
4.4.0) and `schema-registry` (Confluent 8.4.1), with `postgres-19`, `mysql-97`,
`mysql-97-nogtid` and `mariadb-123`.

**Spec:**
- `doc/specs/Data-Flow.md`, Phase 4 (the Kafka realization's mirror items 2 and 5) and the
  On-Demand Snapshot Flow's step 1: **patched**, S-M20g.1–3 (below).
- `doc/specs/Configuration_Specification.md` §9.4.5, §13 (V-159), §15: **patched**,
  S-M20g.4–6.
- `doc/specs/System-Overview.md`, the API table's Request snapshot row: **patched**, S-M20g.7.
- Design records:
  - `doc/v1.4/M20c-kafka-sink.md` (D-M20c.12, Kafka in test-infra; the Review Focus and
    Deviations: what the docs must say, and the reader's reads);
  - `M20d-kafka-registry.md` (the subject strategies; restart after moving a registry;
    `named_paths`);
  - `M20f-kafka-upsert.md` (D-M20f.2, a truncate halts the table; Deviations: the three spec
    wordings, and the refusal ruled out of M20f);
  - `doc/v1.3/M19g-console-sink-labels.md` (Q-M19g-1: the console's other Delta-only words, for 1.4.0).
- The gap tracker: DA-API-24 (§98.1).
- Research: `doc/research/Sources_and_Sinks_Expansion.md` §5 (the Kafka pitfalls the docs
  must name: K-P1 `read_committed`, K-P4 the message size, K-P6 the registry), and
  `doc/research/Type_Mapping.md` Hop 3c (the divergences the Debezium table lists).
- Evidence: the verification below (V1–V10).

## Global Constraints

- **The refusal (API):**
  - `snapshots.rs`: `pub(crate) const NO_TRUNCATE: &str` and
    `pub(crate) fn may_truncate(p: &Pipeline) -> bool` (false only for
    `SinkType::Kafka` with `WriteMode::Mirror`).
  - `start_job` checks it before any read or write: `422` (`UNPROCESSABLE_ENTITY`), as the
    endpoint's other body refusals are.
  - It covers `POST /v1/pipelines/{id}/snapshots` and `POST /v1/snapshots/{job_id}/retry`.
- **The texts** (verbatim; the tests match on their parts):
  - **`NO_TRUNCATE` (API):** "a Kafka mirror pipeline's tables are upsert topics, which can't be
    emptied: ask the job without truncate. To start a table's topic afresh, delete the topic and
    create it again, compacted, then copy the table (on a topic tables share, every table on
    it)".
  - **The OpenAPI 422 answers:**
    - snapshot.start's gains "; or it truncates the tables of a Kafka mirror pipeline, upsert
      topics Kafka can't empty";
    - retry's becomes "the body isn't of that form; or the job truncates the tables of a Kafka
      mirror pipeline, upsert topics Kafka can't empty".
    - In both, the note's sentence follows.
  - **The mirror truncate's halt (sink):** "table {table}: a truncate can't be written to its
    upsert topic {topic}: Kafka can't clear a topic, and the sink doesn't know every key it holds.
    To start the topic afresh, delete it and create it again, compacted, then copy the table with
    a snapshot job without truncate (on a topic tables share, every table on it)".
  - **V-159's rule text:** "… the prefix names the tables' schemas,
    <prefix>.<schema>.<table>.Envelope, or .Value in mirror (an Avro record's full name, a
    Protobuf package)." (S-M20g.5).
  - **The console's `NO_TRUNCATE`:** "An upsert topic can't be emptied, so the job doesn't
    truncate. To start a topic afresh, delete it and create it again, compacted, first (on a
    topic tables share, every table on it)."
- **The pipeline list's sink:** `{"type", "write_mode", "bucket", "prefix"}`, with `write_mode`
  set by `WriteMode::as_str` (`"mirror"` or `"changelog"`). The console's
  `SinkAt.write_mode?: WriteMode` is optional: a node before 1.4.0 doesn't send it, and
  `modeOf` then takes the type's default (Delta: mirror; the object store and Kafka: changelog).
- **The console's words** (`ui/src/model/sinks.ts`, exported):
  - `interface SinkWords` with `none`, `notYet`, `unknown`, `readers`, `keeps(it)`,
    `truncates: ((it) => string) | null` (`null` where a job can't truncate), `deleted`,
    `emptied(many)` and `fixes: Record<string, string>`;
  - `sinkWords(type?, mode?) -> SinkWords`, `modeOf(sink?) -> WriteMode` and `NO_TRUNCATE`.
  - Delta mirror's words are today's texts, unchanged. `view.ts`' `FIXES` becomes
    `DELTA_FIXES`.
- **The reader's shared read (sink):**
  - a field `last_read: tokio::sync::Mutex<Option<(Instant, Arc<Markers>)>>`, where
    `type Markers = BTreeMap<TableRef, MarkerRecord>`;
  - a reader's call takes the last read when it ended at or after the call began; otherwise it
    reads the markers topic again;
  - a writer's markers are unchanged: its cache, or a fresh read once fenced;
  - a test counter, `#[cfg(test)] markers_reads: AtomicUsize`, bumped in `read_markers`.
- **The E2E harness:**
  - `pub const KAFKA: &str = "127.0.0.1:59092"`;
  - `Options.kafka: Option<&str>` (more `sink.kafka` entries, each starting with `, `;
    `Some("")` for the defaults);
  - `E2e::topic_prefix()`, `e2e_<test>_<12 hex digits of the run>`;
  - `E2e::topic(table)`, `<prefix>.<schema>.<table>`;
  - the Kafka pipeline's state is `state: { bucket: <store bucket>, prefix: <run>/state }`.
  - `cleanup()` deletes the run's topics.
  - `topics.rs`: `REGISTRY`, `Raw`, `raw`, `payload`, `json`, `events`, `last`,
    `cleanup_policy`, `delete_topics`, `registry`.
- **Gates** (before each commit):
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`.
  - Task 2: `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka`, with test-infra's
    `kafka` and `schema-registry` up.
  - Task 4: `npm run check`, `npm test` and `npm run build` in `ui/`.
  - Task 5: the Kafka E2E run on each source (Step 4).
  - Tasks 1 and 6: `cargo xtask docs` and `npm run build` in `docs/`.
  - One commit per task, plus the plan and spec commits.
- **The TLS tests in a worktree.** Tests that read `test-infra/.tls/` fail in any checkout
  but the one that started test-infra (V8). The executor records them as the environment's,
  and doesn't fix them.
- **The branch builds in a target directory of its own** (M20f's deviation: a shared
  `CARGO_TARGET_DIR` ran another worktree's `xtask`). The main checkout's `target/` may hold
  binaries built elsewhere.

## Review Focus

1. **A job recorded before the refusal, or by hand.** The refusal is at the API.
   - A truncating job already recorded for a Kafka mirror table would still reach the worker.
     There M20f's loop halts the table `SINK_REJECTED` and goes on.
   - The console's job page shows no truncate box for such a job (`words.truncates === null`),
     and a retry sends `truncate: false`.
   - The emptied-words still say what a log's truncate leaves.
   - Pinned: M20f's pipeline test, and
     `speaks of the job's tables in their sink's words: a Kafka mirror's retry takes no truncate`.
2. **A console against an older node.** A node before 1.4.0 sends no `write_mode` (and before
   1.3.0 no `type`). Then `modeOf` takes the type's default, and a missing type is Delta. So a
   Delta table keeps today's words, and the object store's are a changelog's. Pinned:
   `takes a sink's write mode, else its type's default: a node before 1.4.0 names none`.
3. **Calls the reader can't share.** Two table pages a second apart must not see a stale
   marker. Only a call that began before the last read ended takes that read; a later call
   reads again. A failed read is not kept. Pinned:
   `a_reader_s_calls_made_at_once_share_one_markers_read` (two joined calls read once; the next
   call reads again).
4. **The E2E's state and topics.**
   - A Kafka pipeline's state is explicit, not beside a lake. A helper that read the co-located
     state would see no halts and no jobs (found in verification, V5).
   - Every run's topics carry the run's own prefix, so a re-run never reads an older run's
     messages.
   - `cleanup()` deletes the run's topics at the test's end, as it deletes the lake's
     objects. A failed test leaves its topics, under a prefix no later run reuses.
   - Pinned: the four scenarios (`e.halts()` in the truncate scenario).
5. **A truncate's way out, as the texts give it.**
   - The API's refusal, the halt's detail, the console and the runbook all say the same thing:
     delete the topic, create it again compacted, then copy without truncate.
   - With the marker kept, a topic deleted and not re-created comes back when the next message
     is produced: the broker's `auto.create.topics.enable` defaults to true, and so does the
     producer's `allow.auto.create.topics`. It then comes back with the broker's defaults, not
     compacted. That is why the texts say "create it again, compacted".
   - For a schema the table can't keep (the runbook's "Start a table afresh"), the marker
     record goes too, since it holds the table's schema. The sink then creates the topic.
   - Both procedures were run (V6).
   - Pinned: `a_truncate_halts_its_upsert_topic_s_table_alone`, and the halt's text in
     `a_truncate_halts_a_mirror_table_and_writes_nothing`.

## Decisions and rulings

- **D-M20g.1 — Four representative E2E scenarios, on both sources (decided by Oleksii,
  2026-12-25, as recommended).**
  - The scenarios:
    - changelog JSON across a crash: each event once;
    - Avro through the registry, with a column added;
    - a mirror upsert topic: an update, a delete's tombstone, a key change;
    - a truncate that halts only its table.
  - The integration job runs them on PostgreSQL. `up.sh` already starts Kafka and the registry.
  - The e2e-mysql jobs (`ci.yml`) run them on MySQL 9.7, MySQL 9.7 without GTIDs and MariaDB
    12.3, and the weekly jobs (`weekly.yml`) on the older servers. Each of those jobs now
    starts `kafka` and `schema-registry`.
  - The cloud and k3s jobs run named subsets, without these.
  - The codec's and the sink's own tests keep the encodings' and settings' breadth (X-P7).
- **D-M20g.2 — A Kafka mirror's truncating job is refused up front (decided by Oleksii,
  2026-12-25, as recommended).**
  - M20f ruled this out of its scope ("new API surface"). It is in M20g's.
  - The answer is `422`, not the `400` the question named: the endpoint answers every body
    refusal with `422` (a ruling).
  - The pipeline list's sink gains `write_mode`, and `openapi.json` changes.
  - The console doesn't offer the truncate box for those tables, and says why
    (`NO_TRUNCATE`).
- **D-M20g.3 — The docs page (decided by Oleksii, 2026-12-25, as recommended).**
  - `docs/src/content/docs/configuration/kafka.md` is a page of its own, the sidebar's sixth.
  - The other pages link to it and give their Kafka facts: the sink, the storage, the runbooks
    and the architecture pages.
- **D-M20g.4 — The carry-overs (decided by Oleksii, 2026-12-25, as recommended).**
  - One shared markers read for the API's table page (M20c).
  - The generator's `named_paths` (M20d).
  - The docs' carry-overs from M20c, M20d and M20f:
    - `read_committed`;
    - `tombstones: false` for Debezium's JDBC sink;
    - a moved `markers_topic` or `sink.prefix` repeats events;
    - V-155's limit;
    - restart after moving a registry;
    - the subject strategies;
    - mirror mode, and Debezium's JSON delete;
    - the uncompacted topic's warning;
    - the truncate's way out.
- **D-M20g.5 — The three spec wordings of #113 (Oleksii, 2026-12-25: "Yes", with the plan).**
  They are S-M20g.1, S-M20g.2 and S-M20g.5. The refusal adds S-M20g.3, 4, 6 and 7.
- **D-M20g.6 — The console's words go beyond DA-API-24's list (a ruling).**
  - DA-API-24 names the header, the columns, the halts' fixes, the copy dialog, the Tables
    footnote and the "Costly MERGE" chip.
  - The job page's cancel and retry dialogs carry the same Delta words, "lake readers" and
    "emptied", so they take the sink's words too.
  - So does a changelog's copy: its rows are appended as snapshot events, not replaced. That
    holds in Delta's changelog mode as well.
  - The Tables footnote names what "Fresh as of" means for the sinks listed. The chip shows
    only while a Delta table is listed.
- **D-M20g.7 — A correction to M20d's carry-over note (a ruling, found in planning).**
  - `doc/v1.4/README.md` says the API's table reads wait behind a registry that doesn't
    answer. They don't: the API's table page uses `factory.reader(p)`, a reader without the
    writer's lock.
  - What does wait is the flush. A registry call holds the writer's state lock for up to 30
    seconds, and the flush is then retried.
  - The README's note (corrected in the plan commit) and the docs say so.
- **D-M20g.8 — Not in M20g:**
  - a cleanup of topics left by a failed test (they carry the run's prefix, as a failed run's
    lake objects do);
  - the Kafka scenarios in the cloud and k3s jobs;
  - a console page of topic facts (partitions, offsets);
  - a test of the image's `--no-default-features` build. The release's checklist builds the
    image.

## Spec patches (approved 2026-12-25; applied in the spec commit after the plan's)

The patches are also a script that applies each one to copies of the three specs. Each old text
occurs exactly once: `/private/tmp/claude-501/s/285969122695/scratchpad/m20g-spec.py`, with its
diff in `…/m20g-spec.diff`.

- **S-M20g.1 — Data-Flow, Phase 4, the Kafka realization, mirror item 2.** "The way out is a
  new topic and a re-seed." becomes: "A snapshot job that truncates is refused before it is
  recorded (On-Demand Snapshot Flow, step 1), so the truncate that halts a table is the stream's.
  The way out: delete the table's topic and create it again, compacted, then copy the table with
  a snapshot job without `truncate`, which clears the halt (on a topic tables share, every table
  on it)."
- **S-M20g.2 — Data-Flow, mirror item 5.** "**A set without rows** (a reposition, or every
  change already covered) writes the marker record alone." becomes: "**A set without rows** (a
  reposition, say) writes the marker record alone. A set whose position the stored marker covers
  writes nothing (`SkippedCovered`)."
- **S-M20g.3 — Data-Flow, On-Demand Snapshot Flow, step 1.** "Validate: tables list non-empty,
  no globs." gains: "; no `truncate` on a Kafka mirror pipeline, whose upsert topics can't be
  emptied (`422`; the way out is the Kafka realization's mirror item 2)."
- **S-M20g.4 — Configuration §9.4.5, the intro.** "a truncate halts the table (`SINK_REJECTED`:
  Kafka can't clear a topic)" gains ", and a snapshot job that truncates is refused (`422`)".
- **S-M20g.5 — Configuration §13, V-159's text.** "<prefix>.<schema>.<table>.Envelope (an Avro
  record's full name, a Protobuf package)" becomes "<prefix>.<schema>.<table>.Envelope, or .Value
  in mirror (an Avro record's full name, a Protobuf package)".
- **S-M20g.6 — Configuration §15**, item 38: "**M20g planning (2026-12-25, S-M20g.4–6)** — a
  Kafka mirror's snapshot job that truncates is refused (§9.4.5); **V-159**'s text names
  mirror's `.Value`."
- **S-M20g.7 — System-Overview, the API table, Request snapshot.** "which empties each sink
  table first." gains "; on a Kafka mirror pipeline, whose upsert topics can't be emptied,
  `truncate: true` is refused (`422`)". The Retry row is asked "as `Request snapshot` is", so it
  needs no change.
- The three specs' `updated:` is already 2026-12-25.

## File map

| File | Task | Change |
|---|---|---|
| `xtask/src/rules.rs` | 1 | `named_paths` lists every item; `list_items`, `leading_paths`, `placed`; the test |
| `crates/data-avalanche-config/src/registry.rs` | 1 | V-159's text (S-M20g.5) |
| `docs/src/content/docs/reference/{configuration,validation-rules}.md` | 1 | regenerated |
| `crates/data-avalanche-sink-kafka/src/{sink,markers,tests}.rs`, `src/tests/mirror.rs` | 2 | the reader's shared read; the truncate's text; the tests |
| `crates/data-avalanche-api/src/{snapshots,pipelines,lib}.rs`, `openapi.json` | 3 | the refusal; `write_mode`; the 422 answers; blessed |
| `docs/public/openapi.json`, `docs/src/content/docs/reference/api.md` | 3 | regenerated |
| `ui/src/model/{sinks (new),sinks.test (new),types}.ts` | 4 | the words per sink and mode; `SinkAt.write_mode` |
| `ui/src/tables/{view,rows}.ts`, `{Table,Tables}.svelte` and their tests | 4 | the words; the footnote; the chip |
| `ui/src/pipelines/Pipeline.svelte`, `ui/src/snapshots/{Job.svelte,actions.ts}` and their tests | 4 | the copy, cancel and retry dialogs |
| `crates/data-avalanche/Cargo.toml`, `Cargo.lock` | 5 | `rdkafka`, `reqwest` as dev-dependencies |
| `crates/data-avalanche/tests/e2e/{harness,main}.rs`, `{kafka,topics} (new).rs`, `tests/load/main.rs` | 5 | the Kafka sink line, state and cleanup; the four scenarios; `topics.rs` in the load target |
| `.github/workflows/{ci,weekly}.yml` | 5 | `kafka` and `schema-registry` in the E2E jobs |
| `docs/src/content/docs/configuration/kafka.md` (new) and the other pages of Task 6 | 6 | the page; the links and Kafka facts |
| `doc/v1.4/README.md` | plan | the index row; the registry note's correction (D-M20g.7) |
| `doc/specs/*` | spec | S-M20g.1–7, after approval |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | merge | M20g recorded, DA-API-24 closed (its own gap PR) |

## Verification (where the code came from)

Replayed 2026-12-25 in a scratch worktree detached at `origin/main` (`34c0ff0`), nothing pushed.
Tasks 1–6 were applied together: 50 files changed, 6 of them new. The patch is
`/private/tmp/claude-501/s/285969122695/scratchpad/m20g-verify.patch`. Test-infra was up.

- **V1, the generator:** `a_rule_names_its_key_its_block_or_neither` passed. `cargo xtask docs`
  rewrote `reference/configuration.md` (11 insertions, 7 deletions): V-065, V-149, V-151 and
  V-157 now link each key they list.
- **V2, the reader:**
  - `a_reader_s_calls_made_at_once_share_one_markers_read` passed against the broker: 1 read
    for the two joined calls, 2 after the next call;
  - so did M20c's reader tests;
  - `a_truncate_halts_a_mirror_table_and_writes_nothing` asserts the new text.
- **V3, the API:** 250 passed, `a_kafka_mirror_pipeline_takes_no_truncating_job` among them.
  The OpenAPI test failed until `DATA_AVALANCHE_BLESS=1` rewrote the two 422 answers. The
  pipeline list's sink isn't typed in the document, so `write_mode` doesn't change it.
- **V4, the console:** `npm run check` 0 errors; `npm test` all passed (the new
  `sinks.test.ts` among them); `npm run build` passed.
- **V5, the E2E, PostgreSQL:** the four scenarios passed in 53.3 s.
  - The first runs found two things:
    - the mirror scenario copied nothing, because the default `snapshots.mode` is `never`, so
      it sets `mode: initial`;
    - `e.halts()` read the co-located state, so `state_root()` takes a Kafka pipeline's
      explicit state.
- **V6, the way-outs:** two temporary scenarios, not kept, passed in 40.0 s on PostgreSQL.
  - **A mirror truncate halts:**
    - then the topic was deleted and created again, compacted, with the marker kept;
    - then a job without truncate ran: `completed`;
    - the topic held the source's rows (`{4, 5}` after the stream resumed), still `compact`;
    - no halt was left.
  - **A changelog type change** (int → text) halts `UNSAFE_DDL`, in the core before the sink:
    - then the topic was deleted;
    - then the documented `kafka-console-producer.sh` line wrote the marker's tombstone
      (through `docker exec`);
    - then a job ran: `completed`;
    - the sink created the topic again (`cleanup.policy` `delete`) and copied both rows, the
      second with `n: "two"`.
- **V7, the E2E, MySQL and MariaDB:** the four scenarios passed on `mysql-97` (51.5 s),
  `mysql-97-nogtid` (52.6 s) and `mariadb-123` (50.0 s).
- **V8, the gates:**
  - `cargo fmt --all --check` and both clippy runs are clean. The one note is a
    future-incompatibility warning for `proc-macro-error2`, which `main` has too.
  - `cargo test --workspace --no-fail-fast` with `DATA_AVALANCHE_IT=1`: 2,260 passed, 8 failed.
    None of the 8 is in code M20g touches:
    - seven TLS tests of the MySQL and PostgreSQL sources read `test-infra/.tls/`. Those files
      exist only in the checkout that started the servers, as does the TLS material of the Kafka
      sink's `each_security_protocol_commits` (skipped here), which failed for the same reason
      in M20e and M20f;
    - `a_waiting_chunk_read_holds_up_no_other_read` counted 16 connections where 17 were wanted,
      under the run's load. It passed 3 of 3 on its own.
- **V8b, the failing-first checks:** with each piece of new code disabled in turn, its test
  failed as each task's Step 2 says:
  - the reader's shared read: `left: 2, right: 1`;
  - the API's refusal: `202` where `422` was wanted;
  - `kafka.md`'s example without `state`: V-145.
  The scratch tree was then the saved patch again, byte for byte.
- **V9, the docs:** `npm run build` in `docs/`: 34 pages with `kafka.md` (33 source pages plus the 404
  page; 33 on `main`, built the same way). The three build
  warnings (the `i18n` collection, the 404 entry, the chunk size) are `main`'s too. The examples
  test validates `kafka.md`'s YAML.
- **V10, the spec patches:** the script applied all 7 replacements to copies of the three
  specs, each old text found exactly once.

## Tasks

### Task 1: The generated reference — every key a rule lists; V-159's text

**Files:** `xtask/src/rules.rs`, `crates/data-avalanche-config/src/registry.rs`, the two
generated pages.

**Interfaces:**
- Consumes: `rules.rs`' `targets()` and `RuleTarget::{Key, Block, Elsewhere}`; the registry's
  field texts.
- Produces: `named_paths(field) -> Vec<Vec<Vec<String>>>`, where the levels are the
  alternatives (split at ` / `), the list items (split at `, ` outside braces) and the
  spellings.

- [ ] **Step 1: Write the failing test.** In `a_rule_names_its_key_its_block_or_neither`, add:
  - V-157:
    - the keys `schema_registry.url`, `.user`, `.password` and `.credentials_file` under
      `pipelines.*.sink.kafka`;
    - the Block `pipelines.*.sink.kafka.schema_registry.tls`.
  - V-148: `security_protocol`, `sasl.mechanism`, `compression`, `encoding` and
    `schema_registry.subject_strategy`.
  - V-065: the Blocks `globals.api`, `pipelines.*.source` and
    `pipelines.*.sink.iceberg.catalog.hive`.
  - V-159: `pipelines.*.sink.prefix` alone. The condition after the list names nothing.
  - V-135: `globals.console.enabled`.
  - V-068: `Elsewhere`. Its first item names no key, so it places nothing.
- [ ] **Step 2: Run it to see it fail:** `cargo test -p xtask rules`. V-157 yields only the
  leading `url`.
- [ ] **Step 3: Implement.**
  - **`named_paths`:** each list item gets its own paths. A later item without a parent is read
    beside the first item's parent path (`placed()` adds `pipelines.*.`).
  - **`targets()`:** a list whose first item names no key or block places nothing.
  - **V-159:** S-M20g.5's text.
  - Then run `cargo xtask docs`.
- [ ] **Step 4: Run it to see it pass,** then the gates (`npm run build` in `docs/`).
- [ ] **Step 5: Commit.** `fix(xtask): the reference links every key a rule lists; V-159 names mirror's .Value`.

### Task 2: The Kafka sink — one markers read for calls made at once; the truncate's way out

**Files:** `crates/data-avalanche-sink-kafka/src/{sink,markers,tests}.rs`, `src/tests/mirror.rs`.

**Interfaces:**
- Consumes: `KafkaSink::with_markers`, `read_markers`, `facts`, `table_state`; `src/tests.rs`'
  `reader`, `items`, `bound`.
- Produces: the shared read (Global Constraints). Nothing public changes.

- [ ] **Step 1: Write the failing tests.**
  - `tests.rs`, `a_reader_s_calls_made_at_once_share_one_markers_read`:
    - a writer creates `items`;
    - a reader runs `tokio::join!(r.facts(&t), r.table_state(&t))`, and both return `Ok`;
    - `markers_reads` is 1;
    - a later `r.facts(&t)` makes it 2.
  - `tests/mirror.rs`: the truncate's assertion also wants "create it again, compacted".
- [ ] **Step 2: Run them to see them fail:** `markers_reads` doesn't exist. Once it does, the
  count is 2 where 1 is wanted, and the text lacks "create it again".
- [ ] **Step 3: Implement.**
  - `last_read`, the alias `Markers` and the counter.
  - `with_markers` for a reader keeps the time the call began. Under `last_read`'s lock, it
    takes the kept read if that read ended at or after then. Otherwise it reads, and keeps the
    new read with the time it ended.
  - The `writes` doc and `with_markers`' doc say so.
  - The truncate's text is the one in Global Constraints.
- [ ] **Step 4: Run them to see them pass:** the gates, then `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche-sink-kafka` with `docker compose -f test-infra/compose.yaml up -d --no-deps
  --wait kafka schema-registry`.
- [ ] **Step 5: Commit.** `feat(sink-kafka): a reader's calls made at once share one markers read`.

### Task 3: The API — no truncating job on a Kafka mirror; the sink's write mode

**Files:** `crates/data-avalanche-api/src/{snapshots,pipelines,lib}.rs`, `openapi.json`, and
the docs' copies (`docs/public/openapi.json`, `reference/api.md`).

**Interfaces:**
- Consumes: `start_job`, `Failure`, `crate::test_support::lone_with`, `Holder`,
  `PipelineDocs::{snapshot_jobs, update_snapshot_job}`; `WriteMode::as_str` (M20f).
- Produces: `NO_TRUNCATE` and `may_truncate`; the pipeline list's `sink.write_mode`. Task 4
  and Task 5 rely on both.

- [ ] **Step 1: Write the failing tests.**
  - `snapshots.rs`, `a_kafka_mirror_pipeline_takes_no_truncating_job`:
    - **The config:** the test `CONFIG`, plus two Kafka pipelines, `upserts` (mirror) and
      `events` (changelog). Each has `state: { bucket: app-state }` and
      `kafka: { brokers: ["k:9092"], security_protocol: plaintext }`. Leases are held for both.
    - **upserts:**
      - `truncate: true` → `422`, `error == NO_TRUNCATE`, and no job recorded;
      - without truncate → `202`;
      - that job marked completed, then retried with `{"tables": "all", "truncate": true}`
        → `422`.
    - **events** with `truncate: true` → `202`.
  - `pipelines.rs`: the two expectations of a pipeline's sink gain `"write_mode": "mirror"`.
- [ ] **Step 2: Run them to see them fail:** `cargo test -p data-avalanche-api`. The truncating
  job gets `202`, and the sink lacks `write_mode`.
- [ ] **Step 3: Implement.**
  - The constant and the check in `start_job`, before the read.
  - The sink's `write_mode`.
  - The two 422 answers in `lib.rs` (Global Constraints).
  - Then `DATA_AVALANCHE_BLESS=1 cargo test -p data-avalanche-api openapi`, and
    `cargo xtask docs`.
- [ ] **Step 4: Run them to see them pass,** then the gates.
- [ ] **Step 5: Commit.** `feat(api): a Kafka mirror pipeline takes no truncating job; the sink names its write mode`.

### Task 4: The console — each sink's tables in its own words (DA-API-24)

**Files:** the `ui/` files of the file map.

**Interfaces:**
- Consumes: the pipeline list's `sink.write_mode` (Task 3); `view.ts`' `tableHeader`,
  `haltPanel`, `columnRows`, `copyLines`; `actions.ts`' `cancelLines`, `retryLines`;
  `rows.ts`' `TableRow`.
- Produces: `sinks.ts`' exports (Global Constraints).
  - `tableHeader`, `haltPanel`, `columnRows` and `copyLines` take `words: SinkWords`.
  - `cancelLines(j, node, words)` and `retryLines(…, words)`.
  - `TableRow.sink`, and `footnote(all: TableRow[]) -> string`.

- [ ] **Step 1: Write the failing tests.**
  - **`model/sinks.test.ts`:**
    - `takes a sink's write mode, else its type's default: a node before 1.4.0 names none`:
      `modeOf` of `{type: 'kafka', write_mode: 'mirror'}`, of `{type: 'kafka'}`, of
      `{type: 'delta'}` and of `undefined`;
    - `speaks of each sink and mode in its own terms; only a Kafka mirror's job takes no
      truncate`: `truncates` is `null` only for `sinkWords('kafka', 'mirror')`; Delta mirror's
      `notYet` is "not in Delta yet"; Kafka's `readers` is "consumers"; the files' `none` is
      "no files yet".
  - **`tables/view.test.ts`:**
    - the existing tests pass `sinkWords('delta')`;
    - `speaks of a Kafka table in Kafka's terms: its messages, its fixes, a mirror's copy
      without truncate`: `copyLines` ends with `NO_TRUNCATE`;
    - `speaks of a changelog's copy as events appended, not rows replaced`.
  - **`tables/Table.test.ts`** (a `mode` option):
    `offers a Kafka mirror table's copy no truncate, and says why; its words are Kafka's`.
  - **`pipelines/Pipeline.test.ts`** (a `mode` option): `offers a Kafka mirror's snapshot no
    truncate, saying why; a changelog's says what its truncate appends`.
  - **`snapshots/actions.test.ts`:** `speaks of the job's tables in their sink's words: a Kafka
    mirror's retry takes no truncate`.
  - **`tables/Tables.test.ts`:** `says what 'Fresh as of' means for the sinks listed, and offers
    'Costly MERGE' only while a Delta table is`.
- [ ] **Step 2: Run them to see them fail:** `npm test`. `../model/sinks` doesn't exist.
- [ ] **Step 3: Implement.**
  - **`sinks.ts`:** the five word sets, sharing the fixes every sink has.
    - The Delta mirror's texts are today's.
    - The object store's and Kafka's fixes say "start the table afresh". For the files: "move
      its folder aside, its marker with it". For Kafka: "the runbook says how".
    - The Kafka changelog's truncate says "A compacted topic takes no truncate event: it is
      left out, with a warning." (M20c: such a truncate is skipped with a warning, not halted).
  - **`Table.svelte`, `Pipeline.svelte` and `Job.svelte`:**
    - the words come from the pipeline list's sink;
    - the truncate checkbox shows only when `words.truncates !== null`;
    - a job's `truncate` is `false` when it doesn't.
  - **`Tables.svelte`:** the footnote is `footnote(all)`, and the "Costly MERGE" chip shows only
    while a Delta table is listed.
- [ ] **Step 4: Run them to see them pass:** `npm run check`, `npm test`, `npm run build`, then
  the gates.
- [ ] **Step 5: Commit.** `feat(ui): each sink's tables in its own words`.

### Task 5: The E2E — the Kafka sink on both sources; the CI jobs

**Files:** the E2E, load and workflow files of the file map; `Cargo.toml` and the lock.

**Interfaces:**
- Consumes: the harness's `E2e::new`, `start`, `streaming`, `exec`, `halts`, `eventually`,
  `Proc::{ready, call, send, terminate, crash points}`; `data_avalanche_storage::explicit_state`;
  `arrow-avro`'s `ReaderBuilder` and `SchemaStore`; Task 3's refusal.
- Produces: the harness names of Global Constraints.

- [ ] **Step 1: Write the failing tests** (`tests/e2e/kafka.rs`, `mod kafka; mod topics;`).
  - **`a_kafka_pipeline_writes_each_event_once_across_a_crash`:**
    - the setup: `max_transaction_batch_rows: 40` and the crash point `sink_committed:1`;
    - the workload: one transaction of 100 inserts, 33 updates and 10 deletes, on 101 rows (one
      inserted before);
    - after the restart, the events are each once and in source order: `c` 101, `u` 33, `d` 10;
    - there are 10 tombstones, each after its delete;
    - the API's table page has `sink_type` `kafka`, `location` the topic, and `version` ≥ 5.
  - **`an_avro_pipeline_registers_the_value_s_next_schema_for_an_added_column`:**
    - `encoding: avro` and the registry;
    - a row, `ALTER TABLE … ADD COLUMN notes text`, then a row with notes;
    - the value subject's versions are `[1, 2]` and the key's `[1]`;
    - each message, decoded with its schema, gives `notes == [None, Some("n")]`.
  - **`a_mirror_pipeline_keeps_an_upsert_topic`:**
    - `snapshots: { mode: initial }` and `write_mode: mirror`;
    - rows copied, then an update, a delete and a key change (`id` 3 → 30);
    - the last values are `{1: changed, 2: None, 3: None, 30: row}`;
    - the old key's tombstone comes before the new row;
    - `cleanup.policy` is `compact`, and the API's `sink.write_mode` is `mirror`.
  - **`a_truncate_halts_its_upsert_topic_s_table_alone`:**
    - two mirror tables, then `TRUNCATE items`: items halts `SINK_REJECTED`, alone, and
      `others` goes on;
    - the items topic still holds its one message;
    - a truncating job → `422`, its error containing "upsert topics";
    - a job without truncate → `202` and `completed`, and no halt is left;
    - an insert into items streams again.
- [ ] **Step 2: Run them to see them fail:** `Options` has no `kafka`, and `crate::topics`
  doesn't exist.
- [ ] **Step 3: Implement.**
  - **The harness:**
    - `sink_line(o)` writes the Delta, object-store or Kafka sink line, and Kafka's `state`
      line before it;
    - `topic_prefix`, `topic`;
    - `state_root()` (explicit for Kafka), used by `docs()` and `wipe_state()`;
    - `cleanup()` deletes the topics.
  - **`topics.rs`:** a `read_committed` consumer of partition 0 up to the end. It asserts that
    the topic has one partition, and it reads an absent topic as empty.
  - **The load target** includes `topics.rs` by `#[path]`, with `#[allow(dead_code)]` (the
    harness names it).
  - **The workflows:** `ci.yml`'s e2e-mysql job and `weekly.yml`'s postgres and e2e-mysql jobs
    start and log `kafka schema-registry`, with a comment naming `kafka.rs`.
- [ ] **Step 4: Run them to see them pass,** one run at a time (never two E2E runs at once):
  - `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche --features e2e-hooks --test e2e -- kafka::
    --test-threads=1`;
  - the same with `DATA_AVALANCHE_E2E_SOURCE=mysql` and each `DATA_AVALANCHE_MYSQL` of
    `mysql-97`, `mysql-97-nogtid` and `mariadb-123`;
  - then the gates.
- [ ] **Step 5: Commit.** `test(e2e): the Kafka sink end to end on both sources; Kafka in the E2E jobs`.

### Task 6: The docs site — the Kafka page and the other pages' Kafka facts

**Files:** `docs/src/content/docs/configuration/kafka.md` (new); `configuration/{examples,sink,
storage}.md`, `index.md`, `runbooks/{halted-table,snapshot-jobs}.md`, `architecture/{delivery,
data-path,overview,schema-changes}.md`, `deployment/container.md`.

**Interfaces:**
- Consumes: the texts of Tasks 2 and 3; the docs examples test
  (`every_config_example_in_the_docs_validates`, `xtask/tests/docs.rs`), which validates every
  YAML block on a page that starts with `config_version:`.
- Produces: the page, at `/data-avalanche/configuration/kafka/`.

- [ ] **Step 1: Write the failing check.**
  - The page's example is a `config_version:` YAML block of a Kafka changelog pipeline in Avro,
    with explicit state.
  - `cargo test -p xtask --test docs every_config_example` runs it against the validator. It
    fails until the block validates, for example while it lacks `state.bucket` (V-145).
- [ ] **Step 2: Run it to see it fail** on the incomplete block.
- [ ] **Step 3: Write the pages.** `kafka.md`, in this order:
  1. a table of what the sink writes in each mode;
  2. the example;
  3. **Brokers and security:** the protocols, and SASL over TLS;
  4. **Topics:**
     - the template;
     - created topics, compacted in mirror;
     - the markers topic: one per pipeline, V-155 and its limit;
     - a moved `markers_topic` or `sink.prefix` repeats the events since the checkpoint;
  5. **Change events:** one transaction per table, `read_committed`, the tombstones (`false`
     for Debezium's JDBC sink, K7);
  6. **Encodings and the schema registry:**
     - the subject strategies;
     - restart the pipelines after moving or replacing a registry;
     - while the registry doesn't answer, the flush waits up to 30 seconds a call, then is
       retried (D-M20g.7);
  7. **Mirror mode: upsert topics:**
     - the value is the row;
     - a delete is a tombstone, where Debezium's JSON delete has a null payload;
     - an existing topic that isn't compacted warns;
     - a truncate halts, and a truncating job is refused, with the way out;
  8. **What consumers need:** `read_committed`; `REPLICA IDENTITY FULL` or `re_query` for TOAST;
  9. **Debezium compatibility:** the divergences of Hop 3c, as a table;
  10. **Schema changes:** linking `/runbooks/halted-table/#start-a-table-afresh`.

  The other pages:
  - **`halted-table.md`:**
    - the codes' Kafka and object-store causes and fixes;
    - a section "Start a table afresh", before "3. Copy the table again". For Delta: drop or
      move the table. For the object store: move the folder aside. For Kafka: delete the topic,
      the subjects if the registry wouldn't take the schema, and the marker's tombstone through
      `kafka-console-producer.sh` (V6's command, with `--producer.config` for a secured broker);
    - the caution box covers changelogs and upsert topics.
  - **`snapshot-jobs.md`:** the `422`; "To make a Delta mirror table an exact copy"; what a
    changelog's and a topic's copy write.
  - **The architecture pages:** delivery's "Kafka topics" section; the data path's TRUNCATE per
    sink; the overview's diagram and its sink line; the schema changes of the files and
    topics.
  - **`container.md`:** librdkafka is linked in, and `--no-default-features` builds without it.
  - **`sink.md`, `storage.md`, `index.md`, `examples.md`:** the links, the explicit state, and
    the sidebar order.
- [ ] **Step 4: Run it to see it pass:** `cargo test -p xtask --test docs`, `npm run build` in
  `docs/` (34 pages), then the gates.
- [ ] **Step 5: Commit.** `docs(site): the Kafka sink's page; each page's Kafka facts`.

## After the last task

Pause (CLAUDE.md), unless Oleksii has asked, for this milestone, to go on without pauses (he did: see
the Deviations). The whole-branch review, its fixes, then push and open the PR
`1.4.0 M20g: delivery for the Kafka sink`. After the merge, the gap PR records M20g and closes
DA-API-24. The release (`v1.4.0-release.md`) comes next.

## Deviations during execution

Oleksii asked (2026-12-25) for all six tasks, the whole-branch review and the PR without pauses, for this
milestone only. Each task was implemented from the verified patch's slice, test-first, with one reviewer per
task; then a whole-branch review; then two fix waves, each with a scoped re-review, and a last
wording fix of this record.

1. **Page counts (V9).** The docs build makes 34 pages with `kafka.md` (33 source pages plus the 404 page);
   `main` makes 33. V9 had counted one fewer on both sides.
2. **A `git stash` in Task 2.** Task 2's implementer split its failing-first run from the code with a temporary
   `git stash`, which this project forbids (the stash list is shared with the other checkouts). It dropped only
   its own entry; the two older entries were left as they were. Later tasks split with `git apply
   --include/--exclude` or by hand.
3. **The test Kafka recreated from the worktree (Task 5).** The implementer ran `docker compose -f
   test-infra/compose.yaml up -d --no-deps --wait kafka schema-registry` from the branch's worktree, as Task 2's
   Step 4 (and the task dispatches) suggested without saying where to run it. Compose recreated the shared
   `kafka` container with the worktree's bind mounts (its `kafka-tls.sh` and git-ignored `.tls`, which got a
   fresh throwaway CA), and the registry lost its `_schemas` topic; the Avro scenario failed until the registry
   was restarted. Then the controller recreated `kafka` from the main checkout's `test-infra` and restarted the
   registry; the four PostgreSQL scenarios passed again (4/4, 58.7 s). A plan defect: such a command runs from
   the main checkout only (shared compose project `data-avalanche-test`).
4. **Task 6, one fix round.** The page's example was a JSON pipeline; the brief asked for Avro with the
   registry. The example gained `encoding: avro` and `schema_registry.url`.
5. **Review Focus 1 corrected.** It said the emptied-words "still say what a log's truncate leaves". On an
   upsert topic a truncate halts the table and writes nothing, so a Kafka mirror's words say that instead.
6. **The way out on a shared topic.** The docs now pause the pipeline before deleting a topic:
   otherwise the other tables on it keep producing, the broker auto-creates the topic uncompacted, and the
   create fails. Pausing narrows that window, it doesn't close it (a paused pipeline keeps its producer), so
   the topic is created again right after the delete, with a `kafka-configs.sh` fallback if it came back. The product's texts (API, sink, console) and the spec's wording (S-M20g.1) are unchanged; the
   spec's wording could take the same step (to propose separately).
7. **The whole-branch review** found no Critical issue; one Important (this record) and minors (the console's
   words: an upsert topic's emptied text, "each of each table's", the running job card's "lake readers", no
   truncate before a Kafka table's mode is known, a stale ticked truncate; tests: a failed markers read isn't
   kept, the retry's 422 text, the Job page; the E2E: registry subjects left behind, a topic already deleted,
   halts checked at once; docs: the doubled link, "re-seed"). They were fixed in the first wave, the
   re-review's leftovers in the second (item 9).
   The wave's UI tests and the failed-markers-read test were written after their code (the latter pins
   behaviour that already held). A registry subject left by earlier Avro runs was deleted by hand from
   the test registry; the harness now deletes its own.
8. **Environment, as the Global Constraints expected:** the TLS tests that read `test-infra/.tls/` fail in the
   worktree (`each_security_protocol_commits` among them).
9. **Fix wave 2** (from the scoped re-review): a stale ticked truncate is not sent (tests for the pipeline's and
   the table's dialogs); the copy dialog claims no write mode until the list names a Kafka table's; a timed-out
   topic read is retried, not counted as a short one; the docs' re-seed wording gave the wrong order, and a
   mirror's topic is created again compacted right after its delete, with a `kafka-configs.sh` fallback if the
   producer got there first (pausing narrows the window, it doesn't close it: a paused pipeline keeps its
   producer).
