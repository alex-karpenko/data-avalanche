---
updated: 2026-12-27
domain: Data Flow
tags: [v1.5, implementation-plan, m21d, kafka-source, debezium, e2e, docs, schema-evolution]
resolves: [DA-SRC-44]
---

# M21d — Delivery of the Kafka Source — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the fourth milestone of 1.5.0 (`doc/v1.5/README.md` item 4). The Kafka source (M21a–M21c)
gets what a release needs around it:
- the E2E suite runs it end to end: Debezium (in JSON, Avro and Protobuf) into Delta, our own
  Kafka sink's upsert topic into the object store, the registry down and back, a broker that
  denies the consumer group;
- test-infra gains Debezium Connect, and its broker ACLs;
- the docs site has a page for it, and the runbooks its recoveries;
- DA-SRC-44 is fixed: an older writer read late from another partition no longer flaps the
  table's schema;
- the carry-overs from M21b and M21c.

**Architecture:**
- **DA-SRC-44, in the stream** (`source-kafka/src/stream.rs`). A live message's writer columns are
  compared with the table's three ways now: the same; **held** by them (each writer column one of
  the table's, of its type or one it widens, nullable only where the table's is, and each column
  the writer lacks none of the table's identifier columns), its rows then read into the table's
  columns as a replay's are; or changed, a schema signal of the writer's columns and the table's
  non-identifier ones it lacks, kept nullable. An upstream drop is therefore never signalled, and
  the table's columns only grow (S-M21d.1, S-M21d.3).
- **The conversion plan, in the codec** (M21c's carried minor). A registry writer's value schema
  keeps its conversion plans (each row column's `ColumnSchema` and `Conv`) inside its parsed
  `AvroSchema` or `ProtobufSchema` message, one per table's `DecodeOptions`. A message no longer
  clones its Connect schema or builds its columns: `ChangeMessage.columns` becomes the plan's
  `Arc<[ColumnSchema]>`, which the stream's pointer check compares first. `KafkaDecoder`'s own
  columns cache goes.
- **The E2E** gains a Kafka source line (`Options.kafka_source`), `@TOPICS@` for an upstream
  pipeline's prefix, a Connect client (`connect.rs`) and six scenarios (`kafka_source.rs`).
  test-infra gains a `connect` service (profile `connect`), which only the e2e-postgres job starts
  (`DATA_AVALANCHE_E2E_CONNECT=1`); its broker turns ACLs on.
- **No new runtime path** beyond DA-SRC-44: no config key, no API, no `HaltReason`.

**Tech Stack:** Rust 1.100.1. No new crate in the lockfile. test-infra: `quay.io/debezium/connect:3.8.0.Final`
with Confluent's Avro and Protobuf converters 8.4.1 (`test-infra/manual/connect/Dockerfile`, as
probes K7 and K12 ran it), `apache/kafka:4.4.0` (with `StandardAuthorizer`),
`confluentinc/cp-schema-registry:8.4.1`, `postgres-19`, `mysql-97`, `rustfs`. Astro Starlight in
`docs/`.

**Spec:**
- `doc/specs/Data-Flow.md` Phase 2c, "Schemas": **patched**, S-M21d.1–2 (below), on approval;
  S-M21d.3 (below) after the whole-branch review.
- Design records:
  - `doc/v1.5/M21c-kafka-decode.md` (D-M21c.5–7; its Carried "To M21d");
  - `doc/v1.5/M21b-kafka-consumer.md` (R11 and its Carried "To M21d");
  - `doc/research/Sources_and_Sinks_Expansion.md` §7 and §7.0 (KS-P1, KS-P9, KS-P10), §7.1;
  - `doc/research/Type_Mapping.md`, Hop 1 for a Kafka source (Protobuf's losses, DA-SRC-44's limit);
  - `doc/v1.4/M20g-kafka-delivery.md` (the shape of this milestone; its harness).
- The gap tracker: DA-SRC-44 (§112.1, §86.1).
- Evidence: the verification below (V1–V10).

## Global Constraints

- **The hold rule** (`stream.rs`, S-M21d.1, S-M21d.3), exact:
  - `fn holds(known: &[ColumnSchema], identifier: &[String], writer: &[ColumnSchema]) -> bool`:
    every writer column `w` has a known column `k` with `k.name == w.name`, `k.nullable ||
    !w.nullable`, and either (`k.value_type == w.value_type && k.logical == w.logical`) or
    `widens(&w.value_type, &k.value_type)`; and every known column no writer column names is
    none of `identifier` (whatever its nullability: S-O makes every other target column
    nullable). Was (S-M21d.1): every such column nullable, the whole-branch review's I1.
  - `fn signalled(current: &TableSchema, writer: &[ColumnSchema]) -> Vec<ColumnSchema>`, the
    signal's columns (S-M21d.3, the review's I2): `current`'s columns in their order, one the
    writer has staying `current`'s when its type holds the writer's (nullable if either is),
    else the writer's (`augment` classifies the type change); one the writer lacks kept with
    `nullable: true`, unless an identifier column (left out, so `TableSchema::new` refuses the
    schema and the table halts); then the writer's columns `current` lacks, in the writer's order.
    Was: the writer's columns, so a held drop was dropped at the next signal.
  - `fn widens(from, to) -> bool`: `Int16 → Int32 | Int64`, `Int32 → Int64`, `Float32 → Float64`
    (the pairs `project` already widens).
  - `enum Fit { Same, Held, Changed { hint: SchemaHint, then: Box<Fit> } }`; `compared` keeps
    `(Arc<[ColumnSchema]>, Fit)` per topic, a pointer-equal writer taking its kept `Fit`. After a
    signal the writer's `Fit` is `Same` when the new schema's columns are its own, else `Held`:
    the signalled message (`then`) and the writer's later ones are read into the new schema.
  - A held change's `before` and `after` go through `project` (D-M21c.7's), into the table's
    schema; a held truncate passes as it is.
- **The plans** (`codec/src/decode/mod.rs`, crate-private):
  - `struct Plans(Mutex<Vec<(DecodeOptions, Arc<Plan>)>>)`, `Default`; a manual `Clone` (an empty
    cache), `PartialEq` (always equal: a cache, not the schema's meaning) and `Debug`.
  - `struct Plan { columns: Arc<[ColumnSchema]>, convs: Vec<Conv>, skip: Option<usize> }`, `skip`
    the index of `__deleted` in an upsert row (read, then left out).
  - `AvroSchema` gains `plans: Plans`; `ProtobufSchema` gains `plans: HashMap<String, Plans>`,
    one per message, keyed by full name as `schemas` is.
  - `message(key, value, opts, plans: Option<&Plans>)`, `Side<'a> = Option<(&'a ConnectSchema,
    Datum)>` (borrowed, never cloned). JSON passes `None`: each message carries its own schemas.
  - **Public change:** `ChangeMessage.columns: Option<Arc<[ColumnSchema]>>` (was `Vec`).
    `avro_message` and `protobuf_message` take `Option<(&'a Schema, &[u8])>` with one lifetime.
- **The E2E harness:**
  - `Options.kafka_source: Option<&str>`: `source.type: kafka`, the inside of `source.kafka`'s
    flow map beside `prefix` (`E2e::topic_prefix`); the main pipeline's `include` is then
    `<schema>.*` on either database.
  - `@TOPICS@` in `Options.pipelines` is `E2e::topic_prefix`; `E2e.kafka` (cleanup deletes the
    topics and subjects) is also set by `kafka_source` and by `@TOPICS@`.
  - `E2e::new` drops the slots and publications of `Options.pipelines`' `@SOURCE(<suffix>)@`
    sources too, as `cleanup` does: a failed run leaves them (found in V5).
  - `connect.rs`: `CONNECT = "http://127.0.0.1:58083"`; `available(test) -> bool`
    (`DATA_AVALANCHE_E2E_CONNECT=1`, else a "skipped" line); `enum Converter { Json, Avro,
    Protobuf }` (Protobuf at its defaults); `debezium(e, converter, partitions: u32, extra: Value,
    tables: &[&str])`; `remove(e)`. The connector is named `E2e::topic_prefix`, its slot
    `<schema>_dbz`, its publication `<schema>_dbz_pub` (`publication.autocreate.mode: filtered`,
    `schema.include.list` the test's schema), its PostgreSQL `postgres-<port − 55400>:5432`.
    `debezium` deletes connectors named `e2e_<test>_*` first, and returns once the task runs and
    each of `tables` has a message in its topic.
  - `topics.rs` gains `REGISTRY_IN_DOCKER = "http://schema-registry:8081"`, `KAFKA_CONTAINER =
    "data-avalanche-test-kafka-1"`, `REGISTRY_CONTAINER =
    "data-avalanche-test-schema-registry-1"`, `docker(args) -> String`, `acls(args)`, `count(topic)
    -> i64` (high watermarks over every partition) and `RegistryDown` (stopped until dropped).
- **test-infra:**
  - `compose.yaml` `connect`: `profiles: [connect]`, `build: ./manual/connect` with `CONFLUENT:
    "8.4.1"`, `image: data-avalanche-test-connect:3.8.0`, port `58083:8083`, `BOOTSTRAP_SERVERS:
    kafka:19094`, `GROUP_ID: data-avalanche-test-connect`, storage topics `connect_configs`,
    `connect_offsets`, `connect_statuses`, a healthcheck on `/connector-plugins`.
  - `kafka-tls.sh` gains `authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer`,
    `allow.everyone.if.no.acl.found=true`, `super.users=User:ANONYMOUS`.
  - `down.sh` takes `--profile connect`.
- **CI** (`ci.yml`, e2e-postgres): the reserved ports `58080-58083`; a step `docker compose -f
  test-infra/compose.yaml --profile connect up -d --wait connect` after the replica pairs;
  `DATA_AVALANCHE_E2E_CONNECT: "1"` on the E2E step; the failure logs with `--profile connect`.
- **The texts** (verbatim; the tests match on their parts):
  - `acls`' precondition: "test-infra's kafka runs without an authorizer: start it again from a
    checkout with M21d's kafka-tls.sh".
  - The ACL scenario waits for the log to contain "Group authorization failed".
- **Gates** (before each commit): `cargo fmt --all --check`; `cargo clippy --workspace --all-targets
  -- -D warnings`; `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D
  warnings`; `cargo clippy --workspace --all-targets --no-default-features -- -D warnings`;
  `cargo test --workspace`.
  - Tasks 1–2: `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-codec -p data-avalanche-source-kafka`.
  - Task 3: the E2E runs of its Step 4.
  - Task 4: `cargo test -p xtask --test docs` and `npm run build` in `docs/`.
  - One commit per task, plus the plan and spec commits.
- **Containers.** Never run `docker compose` from a worktree: it recreates the shared project's
  containers with the worktree's bind mounts (M20g's deviation 3). Start them from the main
  checkout, or `docker run` the one container a check needs. The TLS tests that read
  `test-infra/.tls/` fail in a worktree (the environment's, not fixed).
- **The branch builds in a target directory of its own.**

## Review Focus

1. **An upstream column dropped stays.** Under the hold rule a writer without a column the table
   has is held, so the column is never dropped: it fills with nulls. Delta's mirror did keep a
   dropped column (soft-drop), but the object store and Kafka sinks wrote the drop before. The docs
   say so (Task 4). Pinned: `the_table_s_columns_hold_an_older_writer_s_not_a_newer_one_s` (a
   subset is held) and `an_older_writer_is_read_into_the_table_s_schema_without_a_signal`.
2. **A writer that lacks a NOT NULL column, or is nullable where the table isn't, is not held.**
   It is signalled, so an identifier column dropped still halts (`TableSchema::new` refuses it), and
   a NULL now allowed upstream still evolves the table. Pinned: the unit test's `!holds` cases.
3. **A plan per options, and only while the schema lives.** A table's options change when its
   identifier resolves (the scalar key): the parsed schema then holds two plans, each shared. A
   plan is never kept for a JSON message. Pinned: `a_writer_s_messages_share_their_columns` (two
   options, two `Arc`s, each reused; JSON's never shared).
4. **The E2E's leftovers.** A failed run leaves its connector, its slot `<schema>_dbz`, its
   upstream's slot `<schema>_up`, its topics and subjects, and in the ACL scenario a DENY ACL.
   `debezium` and `E2e::new` clear the first three at the next run; topics carry the run's prefix;
   a DENY added again is the same ACL. Pinned: the scenarios run twice in V6.
5. **A broker without the authorizer.** A developer's test-infra started before M21d has no ACLs:
   the ACL scenario must fail saying so, not pass or hang. Pinned: V6 (its text).

## Decisions and rulings

- **D-M21d.1 — The E2E's producers (decided by Oleksii, 2026-12-27, as recommended).** Debezium
  Connect in test-infra (`connect`, profile `connect`, built from the manual setup's Dockerfile),
  started only by the e2e-postgres job; upsert topics and the other scenarios' topics from our own
  Kafka sink, as an upstream pipeline in the same config.
- **D-M21d.2 — The scenarios (decided by Oleksii, 2026-12-27, as recommended).** PostgreSQL as
  Debezium's database; MySQL's Debezium shapes stay the codec's golden files'.
  - Debezium JSON into a Delta mirror across a crash;
  - Debezium Avro with a column added, read behind on two partitions (DA-SRC-44 end to end);
  - Debezium Protobuf at the converter's defaults, with a NULL decimal (M21c's carried capture);
  - an upsert topic (our sink's mirror) into an object-store changelog;
  - the registry stopped and started again, nothing lost;
  - a broker that denies the consumer group (M21b's R11, 🧪 until now).

  The last three need no Connect and run in every E2E job (the e2e-mysql jobs start Kafka and the
  registry already). The three Debezium ones skip without `DATA_AVALANCHE_E2E_CONNECT=1` or on
  MySQL.
- **D-M21d.3 — DA-SRC-44 fixed in M21d (decided by Oleksii, 2026-12-27, as recommended).** The
  hold rule (Global Constraints), spec patch S-M21d.1, completed by S-M21d.3 (decided by Oleksii,
  2026-12-27, after the whole-branch review). Its cost, accepted: an upstream drop isn't
  signalled, not at its message nor at a later signal: the drop never lands, and the table's
  columns only grow (a rename adds the new name; the old one stays, null).
- **D-M21d.4 — The docs page (decided by Oleksii, 2026-12-27, as recommended).**
  `configuration/kafka-source.md`, the sidebar's seventh (`examples.md` moves to eighth); the
  other pages link to it.
- **D-M21d.5 — The conversion plan lives in the parsed schema (a ruling).** Keyed by the table's
  `DecodeOptions`, so the codec's API changes only in `ChangeMessage.columns`. Measured (V2): the
  PostgreSQL golden capture's Avro messages, 17 columns, 28.1 µs → 9.6 µs a message (release).
  The alternative, a plan the caller keys by `(table, id, message)`, would move the cache into
  `KafkaDecoder` and widen the codec's API; this keeps both smaller.
- **D-M21d.6 — A topic created after the start (a ruling, found in verification).** The tables are
  resolved at start: a pattern no topic fills yet warns, and the table comes with the next start.
  A restart (`POST /v1/pipelines/<id>/restart`) resolves again (V5). M21d documents it (S-M21d.2,
  the docs), and records a new gap, DA-SRC-45 🆕 🟥 🟢 (the topics found mid-stream), for a later
  release. Debezium creates a topic at its snapshot's first message, so `connect::debezium` waits
  for it; the scenarios whose upstream is our sink restart the Kafka pipeline once its topic
  exists.
- **D-M21d.7 — The ACLs in test-infra's broker (a ruling).** `rdkafka` has no ACL admin calls and
  its FFI needs `unsafe`, which the workspace forbids, so the scenario sets the ACL with
  `kafka-acls.sh` through `docker exec`, in the E2E (which drives containers already). The broker
  allows everything where no ACL is set, and `ANONYMOUS` (the PLAINTEXT listeners, the controller)
  is a super user: no other test changes (V7).
- **D-M21d.8 — The Connect gate (a ruling).** `DATA_AVALANCHE_E2E_CONNECT=1`, a row in
  `doc/v1.0/README.md`'s test gates. `CLAUDE.md`'s list of gates is the release's docs check's to
  update.
- **D-M21d.9 — Not in M21d:** Debezium's MySQL and MariaDB connectors in the E2E; the Kafka source
  in the cloud and k3s jobs (`weekly.yml` runs the whole E2E suite, so the three scenarios that need
  no Debezium already run weekly); the topics found mid-stream (DA-SRC-45); M21c's "past 1.5.0"
  list.

## Spec patches (for approval; applied in the spec commit after the plan's)

The patches are also a script that applies them to a copy of the spec, each old text found once:
`/private/tmp/claude-501/s/285969122695/scratchpad/m21d-spec.py`, its diff `…/m21d-spec.diff`.

**S-M21d.1–2 — Data-Flow, Phase 2c, "Schemas".** From "A topic with neither is skipped with a
warning." to the paragraph's end becomes:

> A topic with neither is skipped with a warning. The tables are resolved at start, so a topic
> created later is read from the pipeline's next start (a restart). The identifier is
> `tables.primary_key`, else the key schema's fields; without one, the table halts
> `NO_IDENTIFIER` in a mirror pipeline and is read keyless in a changelog one.
>
> Mid-stream, a message whose writer columns the table's schema holds is read into the schema, as
> a replayed message is (below): each of its columns is one of the schema's, by name, of the same
> type or one the schema's widens (a narrower integer, `float32` into `float64`), and nullable
> only where the schema's is; and each column it lacks is nullable. That is an older writer's
> message read late, from a partition that passed an upstream change at a later offset than
> another. A message of any other writer is preceded, in its transaction, by a schema signal of its
> columns, and the stream reads on with them. So a column dropped upstream is never signalled: it
> stays in the table, null in the rows written since. Columns match by name: a rename is a drop and
> an add.

The spec's `updated:` becomes 2026-12-27.

**S-M21d.3 — Data-Flow, Phase 2c (the whole-branch review's I1 and I2).** Approved by Oleksii,
2026-12-27, applied in `2d245c8`. From "and each column it lacks is nullable." to the paragraph's
end becomes:

> and each column it lacks is none of the table's identifier columns (any other target column
> takes a null, S-O). That is an older writer's message read late, from a partition that passed
> an upstream change at a later offset than another. A message of any other writer is preceded, in
> its transaction, by a schema signal of its columns and of the schema's non-identifier columns it
> lacks, those kept and nullable, and the stream reads on with them. So a column dropped upstream
> is never signalled: it stays in the table, null in the rows written since, and the table's
> columns only grow. Columns match by name: a rename adds the new name, and the old one stays,
> null.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-source-kafka/src/stream.rs` | 1 | `Fit`, `holds`, `widens`, `read_into`; `writer_changed` returns a `Fit`; its unit test |
| `crates/data-avalanche-source-kafka/src/tests.rs` | 1 | the signal test split; three new broker tests |
| `crates/data-avalanche-codec/src/decode/{mod,avro,protobuf,json}.rs` | 2 | `Plans`, `Plan`, `planned`; borrowed sides; `ChangeMessage.columns` an `Arc` |
| `crates/data-avalanche-codec/tests/decode.rs` | 2 | `a_writer_s_messages_share_their_columns`; two column reads |
| `crates/data-avalanche-source-kafka/src/kafka_decoder.rs` | 2 | the columns cache and `Writer` removed; `read` returns the message |
| `crates/data-avalanche/tests/e2e/{harness,topics,main}.rs`, `{connect,kafka_source} (new).rs` | 3 | the Kafka source line, `@TOPICS@`, the `_up` slots; the helpers; the six scenarios |
| `test-infra/{compose.yaml,kafka-tls.sh,down.sh,README.md}`, `test-infra/manual/connect/Dockerfile` | 3 | `connect`; the authorizer; the profile; the rows; the Dockerfile's comment |
| `.github/workflows/ci.yml`, `doc/v1.0/README.md` | 3 | Connect in e2e-postgres; the gate's row |
| `docs/src/content/docs/configuration/kafka-source.md` (new), and Task 4's pages | 4 | the page; the links and facts |
| `doc/research/{Sources_and_Sinks_Expansion,Type_Mapping}.md`, `doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md` | 5 | the records |
| `doc/v1.5/README.md` | plan | M21c merged; the M21d row |
| `doc/specs/Data-Flow.md` | spec | S-M21d.1–2, after approval |

## Verification (where the code came from)

Replayed 2026-12-27 in a scratch worktree detached at `origin/main` (`d22fa32`), nothing pushed.
Tasks 1–4 together: 29 files changed, 3 of them new, in
`/private/tmp/claude-501/s/285969122695/scratchpad/m21d-verify.patch`. The test containers were
the shared project's (`kafka`, `schema-registry`, `postgres-19`, `mysql-97`, `rustfs`), started from
the main checkout; Connect ran as a container of the same image (`docker run` on the project's
network, ports and settings as `compose.yaml`'s), since compose doesn't run from a worktree.

- **V1, the hold rule:**
  - `the_table_s_columns_hold_an_older_writer_s_not_a_newer_one_s` passed;
  - against the broker, `debezium_json::` 10/10, the four new among them;
  - failing first (the rule disabled): four of them failed, the interleaved one with
    `left: 4, right: 1` (signals).
- **V2, the plans:**
  - a throwaway release-build timing (not kept) of the PostgreSQL golden capture's four Avro
    messages × 20,000, 17 columns: 28,115 ns a message before, 9,564 ns after;
  - the codec's `decode` tests 20/20, `a_writer_s_messages_share_their_columns` among them;
  - the codec's and the source's tests with `DATA_AVALANCHE_IT=1`: all passed but
    `a_partition_added_is_streamed_from_its_start` (a send to a partition just added failed under
    the run's load), which passed 3 of 3 on its own.
- **V3, Debezium end to end** (PostgreSQL 19):
  - JSON across the crash, 20 s; Protobuf, 12 s, the lake's rows `[1, NULL, a]`, `[2, NULL, ""]`,
    `[3, 0.00, z]`, `[4, NULL, d]`: under `optional.for.nullables=false` a NULL decimal is null
    and a NULL text `""` (M21c's 🧪 capture, confirmed);
  - Avro read behind on two partitions, 13–15 s, one `schema.applied` event. With the rule
    disabled it failed twice of two: `["schema.applied", "schema.degraded", "schema.applied"]`
    (the column added, soft-dropped and added again). A pause instead of the stop didn't
    interleave (the pipeline met the messages as Debezium wrote them), so the scenario stops and
    starts the process.
- **V4, our sink upstream:** the upsert topic into the object store, 15 s (the replay's three
  rows in the upstream copy's order, then `D 3` before `U 2`: the sink writes a flush's deletes
  first); the registry down and back, about 30 s.
- **V5, found on the way:**
  - `topics::raw` reads one partition, so the two-partition topic is counted by watermarks;
  - a pipeline started beside its upstream resolved no topic (`tables.include e2e_ksrc_upsert.*
    matches no topic`) and never read one; `POST …/restart` once the topic exists reads it
    (D-M21d.6);
  - the Debezium scenarios passed alone and failed after another scenario: Debezium creates its
    topic at its snapshot's first message, so `debezium` waits for it;
  - a failed run's `<schema>_up` slot stopped the next run's upstream as an orphan, so `E2e::new`
    drops it.
- **V6, the whole set:** `kafka` (M20g's four and these six) 9/10 on the shared broker; the tenth,
  the ACL scenario, failed with its text, the broker having no authorizer. On MySQL 9.7 the upsert
  and registry scenarios passed, the Debezium ones skipped.
- **V7, the broker with ACLs:** the shared broker stopped, a throwaway one ran the branch's
  `kafka-tls.sh` on its ports and network alias (its TLS material in the scratchpad), then the
  shared one started again, with the registry and Connect:
  - the ACL scenario passed, 68 s, the warning "Group authorization failed" in the log;
  - the Kafka crates' tests against it (`-kafka`, `-sink-kafka`, `-source-kafka`): all passed but
    `each_security_protocol_commits`, which reads `test-infra/.tls/` (the environment's).
- **V8, the docs:** `npm run build` in `docs/`, 35 pages (34 on `main`); the anchors the page and the
  runbooks link to exist in the build. `cargo test -p xtask --test docs` 2/2; failing first, the
  example with a `host` line failed with V-162.
- **V9, the gates:** `cargo fmt --all --check` and the three clippy runs clean; `cargo test
  --workspace` 2,443 passed, 0 failed. `docker compose -f test-infra/compose.yaml --profile connect
  config --quiet` (a parse, nothing started) and `ci.yml` parse.
- **V10, the spec patches:** the script applied both to a copy of `Data-Flow.md`, each old text
  found once.

## Tasks

### Task 1: The stream reads an older writer into the table's schema (DA-SRC-44)

**Files:** `crates/data-avalanche-source-kafka/src/stream.rs`, `src/tests.rs`.

**Interfaces:**
- Consumes: `KafkaStream::{emit, writer_changed}`, `same_columns`, `project`; the tests'
  `debezium_json` module (`event`, `insert`, `send_dbz`, `resolved`, `replaying`,
  `replayed_rows`, `transaction`, `three_messages`, `OLD`, `NEW`).
- Produces: the hold rule (Global Constraints). Nothing public changes.

- [ ] **Step 1: Write the failing tests.**
  - `stream.rs`' unit test `the_table_s_columns_hold_an_older_writer_s_not_a_newer_one_s`, the
    table `[id Int64 NOT NULL, n Int64, f Float64, v Text]`:
    - held: the table's own columns; `[id, v]`; `[id, n Int32, f Float32, v Text NOT NULL]`;
    - not held: `[id, w Int32]` (a column it lacks); `[id, n Text]` (another type); `[id nullable,
      v]`; `[v]` (lacks the NOT NULL `id`); and `[id, n Int32]` against a table whose `n` is
      `Int16` (a narrowing).
  - In `debezium_json`, `a_changed_writer_schema_is_signalled_before_its_change` becomes two:
    - `an_older_writer_is_read_into_the_table_s_schema_without_a_signal`: `three_messages`, the
      table `[id, v, w]`; an update of the `OLD` writer streams `[Begin, Change, Commit]`, its
      after-image `[id 3, v "d", w NULL]`, in the table's column order;
    - `a_writer_the_table_can_t_hold_is_signalled_before_its_change`: one `OLD` insert, then a
      `NEW` one streams `[Begin, SchemaSignal, Change, Commit]`; an `OLD` insert after it streams
      without a signal, `w` null; `augment` of the hint is `[AddColumn(w)]`, and its schema the
      hint's columns with the identifier `[id]`.
  - `interleaved_writers_across_partitions_signal_once`: a topic of two partitions, two `OLD`
    inserts replayed; then `NEW` 3 (partition 0), `OLD` 4 (1), `NEW` 5 (0), `OLD` 6 (1). Over the
    four transactions: one signal, and `w` is `{3: 3, 4: NULL, 5: 5, 6: NULL}`.
  - `an_older_narrower_writer_is_widened_not_signalled`: the table from a writer whose `w` is
    `int64`; a `NEW` message (`w` `int32`, 7) streams without a signal, `w` `Int64(7)`.
- [ ] **Step 2: Run them to see them fail:** `holds` doesn't exist; with it returning `false`, the
  four broker tests fail (V1).
- [ ] **Step 3: Implement** the hold rule in `writer_changed` and `emit` (Global Constraints):
  `Same` emits the change; `Held` emits `read_into(topic, decoded)`, whose projection failure is
  the table's halt; `Changed(hint)` the signal first, as before. The doc comments of `compared`,
  `emit` and `writer_changed` say what is held.
- [ ] **Step 4: Run them to see them pass,** then the gates, with the broker
  (`DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-source-kafka`).
- [ ] **Step 5: Commit.** `fix(source-kafka): an older writer's message is read into the table's schema, not signalled (DA-SRC-44)`.

### Task 2: A writer's conversion plan, built once

**Files:** `crates/data-avalanche-codec/src/decode/{mod,avro,protobuf,json}.rs`,
`tests/decode.rs`; `crates/data-avalanche-source-kafka/src/kafka_decoder.rs`.

**Interfaces:**
- Consumes: `decode::{message, debezium, upsert, columns, column, convert}`, `AvroSchema`,
  `ProtobufSchema::{schemas, schema_of, message}`; `KafkaDecoder::{read, decode, schema,
  columns_of}`.
- Produces: the plans (Global Constraints), and `ChangeMessage.columns` as an `Arc`.

- [ ] **Step 1: Write the failing test.** `tests/decode.rs`,
  `a_writer_s_messages_share_their_columns`, on the `debezium/pg` golden set:
  - `read_avro`'s messages with columns all share one `Arc` (`Arc::ptr_eq`, pairwise);
  - `read`'s (JSON) don't;
  - one `AvroSchema` read twice with `DecodeOptions::default()` and twice with a
    `column_types` override of `id` to `string`: two `Arc`s, different, each the same on its
    second read. A helper `avro_lines(dir) -> Vec<Vec<u8>>` gives the set's values.
- [ ] **Step 2: Run it to see it fail:** `cargo test -p data-avalanche-codec --test decode`;
  `columns` is a `Vec`, not an `Arc`.
- [ ] **Step 3: Implement.**
  - **The codec:** `Plans` and `Plan` (Global Constraints). `Plan::of(row, opts, skip: Option<&str>)`
    builds a row schema's columns, leaving out the field named `skip`; `Plan::row(values)` reads
    a row's fields, removing `skip`'s first, and refuses another field count with the message the
    old `row` gave. `planned(plans, row, opts, skip)` takes the kept plan, else builds one (kept
    when `plans` is given; a failure isn't kept). `debezium` plans its `after` (else `before`)
    schema, its truncate's columns too; `upsert` plans the value's schema with
    `skip: Some(DELETED_FIELD)`, reading `__deleted` from the values first. `row_columns` and an
    upsert tombstone's key are as they were.
  - **The callers:** `avro_message` passes the value schema's plans, `protobuf_message` the
    value message's (`plans.get(desc.full_name())`), `json_message` none.
  - **The decoder:** `Reading.columns` is `read.columns`; the `columns` field, `ColumnsById`,
    `Writer` and `columns_of` go; `read` returns the `ChangeMessage`; `schema` takes the columns'
    `to_vec()` for `TableSchema::new`.
  - The two `decode.rs` reads of `columns` iterate it by reference.
- [ ] **Step 4: Run it to see it pass,** then the gates and both crates' tests with the broker
  (`the_columns_are_the_messages_of_a_schema_id` keeps a Protobuf file's two messages apart).
- [ ] **Step 5: Commit.** `feat(codec): a writer schema's conversion plan is built once and its columns shared`.

### Task 3: The E2E — the Kafka source end to end; Connect and ACLs in test-infra; the CI

**Files:** the E2E, test-infra and CI files of the file map; `doc/v1.0/README.md`.

**Interfaces:**
- Consumes: the harness's `E2e::{new, start, topic, topic_prefix, mirrored, try_rows, ids, files,
  halts, cleanup}`, `Proc::{ready, ask, call, exit, terminate, log}`, `eventually`,
  `postgres_only!`, `Source::Postgres`; `topics::{raw, REGISTRY, delete_topics, delete_subjects}`;
  `GET /v1/events?kind=schema&object=<id>`; the crash point `sink_committed:1`.
- Produces: the harness names of Global Constraints.

- [ ] **Step 1: Write the failing tests** (`tests/e2e/kafka_source.rs`, `mod connect; mod
  kafka_source;`), each with `PLAINTEXT = brokers: ["127.0.0.1:59092"], security_protocol:
  plaintext` and `snapshots: { mode: initial }`, ending with no halt (`e.halts().tables` empty):
  - `upstream(test, kafka, sink) -> String`: a pipeline `<test>_up` from `@SOURCE(_up)@` into a
    Kafka sink of prefix `@TOPICS@`, its state `@PREFIX@/state_up`, with these `sink.kafka`
    entries and `sink` keys. `started_after_the_topic(e, table) -> Proc`: start, wait for a
    message in the table's topic, then `POST …/restart` (`202`).
  - **`debezium_json_into_a_delta_mirror_across_a_crash`:** `items (id bigint PRIMARY KEY, doc
    text, n numeric(10,2))` with 20 rows; Debezium JSON; updates (`id % 3 = 0`), deletes
    (`id % 5 = 0`) and an insert; the pipeline started with `sink_committed:1` exits unsuccessful;
    restarted, `mirrored(items, [id, doc, n])`; then `n = NULL` on 1 and a delete of 2, mirrored
    again.
  - **`debezium_avro_adds_a_column_read_behind_on_two_partitions`:** 40 rows, Debezium Avro into
    topics of 2 partitions; mirrored; the process stopped; `doc = 'before'` on the even ids, `ADD
    COLUMN notes text`, `doc = 'after', notes = 'n' || id` on the odd ones; `count(topic) >= 80`;
    started again: mirrored on `[id, doc, notes]`, and the pipeline's `schema` events are exactly
    `["schema.applied"]`.
  - **`debezium_protobuf_at_the_converter_s_defaults_reads_a_null_decimal_as_null`:** `prices
    (id bigint PRIMARY KEY, amount numeric(10,2), note text)`, rows `(1, 1.50, 'a')`, `(2, NULL,
    NULL)`, `(3, 0, 'z')`; Debezium Protobuf at its defaults; then `amount = NULL` on 1 and
    `(4, NULL, 'd')`: the lake's `[id, amount, note]` are `[1, NULL, a]`, `[2, NULL, ""]`,
    `[3, 0.00, z]`, `[4, NULL, d]`.
  - **`an_upsert_topic_into_an_object_store_changelog`:** rows 1–3; `envelope: upsert` into
    `object_store: { encoding: jsonl }`, the upstream in mirror mode; started after the topic;
    after an update of 2 and a delete of 3: the first three events, sorted, are `U 1, U 2, U 3`, the
    last two, sorted, `D 3, U 2`, and the update's `doc` is `changed`.
  - **`the_registry_down_and_back_loses_nothing`:** Avro both ways; mirrored; paused (`202`);
    `ADD COLUMN notes`, a row 3 with notes, seen in the topic; with `RegistryDown` held, resumed
    (`202`), and 10 s later no halt and the lake's ids still `[1, 2]`; dropped (the registry
    answers again): mirrored on `[id, doc, notes]`.
  - **`a_denied_consumer_group_doesn_t_stop_the_reads`:** `acls(--list)` first; a DENY of `All` on
    the group `data-avalanche.ksrc_acl` for `User:avalanche`; the source on `127.0.0.1:59093`,
    `sasl_plaintext`, SCRAM-SHA-512 `avalanche`; mirrored, an insert mirrored again, and the log
    names "Group authorization failed"; the ACL removed at the end.
- [ ] **Step 2: Run them to see them fail:** `Options` has no `kafka_source`, `crate::connect`
  doesn't exist.
- [ ] **Step 3: Implement** the harness, `connect.rs`, `topics.rs` and test-infra, CI and
  `doc/v1.0/README.md` of Global Constraints. The test-infra README's table gains `connect` (port
  58083, profile `connect`) and says the broker's ACLs are on and the registry serves the source
  too; the compose file's header names the profile; the manual Dockerfile's comment names both
  users. The workflow comments name `kafka_source.rs`.
- [ ] **Step 4: Run them to see them pass,** one E2E run at a time, from containers the main
  checkout started (Global Constraints), with `DATA_AVALANCHE_IT=1` and the `e2e-hooks` feature:
  - `-- kafka --test-threads=1` with `DATA_AVALANCHE_E2E_CONNECT=1` and Connect up: every
    scenario but the ACL one, unless the broker runs this branch's `kafka-tls.sh`;
  - the ACL scenario against a broker with the authorizer (V7 shows how without compose in a
    worktree);
  - `-- kafka_source:: --test-threads=1` with `DATA_AVALANCHE_E2E_SOURCE=mysql`;
  - then the gates.
- [ ] **Step 5: Commit.** `test(e2e): the Kafka source end to end — Debezium in JSON, Avro and Protobuf, an upsert topic, the registry down, a denied group`.

### Task 4: The docs site — the Kafka source's page and the other pages' facts

**Files:** `docs/src/content/docs/configuration/kafka-source.md` (new); `configuration/{sources,
examples}.md`, `index.md`, `runbooks/{halted-table.md,position-lost.mdx,upgrade.md}`,
`architecture/{overview,schema-changes}.md`.

**Interfaces:**
- Consumes: the docs examples test (`xtask/tests/docs.rs`), which validates every YAML block that
  starts with `config_version:`; the reference page's anchor `#pipelinesnamesourcekafka`.
- Produces: the page, at `/data-avalanche/configuration/kafka-source/`, and the anchors
  `#keys`, `#schemas-and-their-changes`, `#positions-retention-and-recovery`,
  `#what-halts-and-how-to-recover`; the runbook's `#a-kafka-topic-changed-or-its-messages-expired`.

- [ ] **Step 1: Write the failing check.** The page's example: a pipeline `billing` reading
  Debezium's Avro topics of prefix `billing` over SASL_SSL with `${KAFKA_PASSWORD}`, the registry,
  `include: [public.invoices, public.payments]`, `snapshots: { mode: initial }`, into Delta.
- [ ] **Step 2: Run it to see it fail** while the block is wrong (a `host` line fails V-162).
- [ ] **Step 3: Write the pages.** `kafka-source.md`, order 7, in this order:
  1. what it reads (Debezium's topics or a Kafka sink's), `read_committed`, its own offsets, the
     `kafka` feature; the example;
  2. **Brokers and security:** the sink's keys; `Describe` and `Read` on the topics,
     `DescribeConfigs` helping; the group only for commits, a denied one a warning;
  3. **Topics and tables:** the template and `prefix`, MySQL's database as `{schema}`, the
     markers never; a topic created after the start read from the next (`restart`); partitions
     added at each `heartbeat`; a topic deleted `TABLE_DROPPED`;
  4. **What the topics hold:** the envelopes (a table), the encodings (`schemas.enable`; the
     registry, `subject_strategy`), `tables.column_type_overrides` (the mapped type, `string`, a decimal or a lossless conversion;
     any other `SCHEMA_MISMATCH`, so no string read as `uuid`), the link to Hop 1; Protobuf's
     losses and `optional.for.nullables`; Debezium's placeholder, V-168;
  5. **Schemas and their changes:** at start; mid-stream; an older writer held, an upstream drop
     staying (Review Focus 1);
  6. **Keys:** `tables.primary_key`, the key schema, `NO_IDENTIFIER` and keyless, a scalar key,
     `NULL_IDENTIFIER`; a key in two partitions (KS-P1's halt and its way out);
  7. **Snapshots:** the re-read; `initial` and `never`; a job, the replay's past versions; what the
     topic holds and `"truncate": true`; a truncate and a column added in a replay;
  8. **Positions, retention and recovery:** the three checks, `KAFKA_SOURCE_CHANGED` and
     `KAFKA_OFFSET_OUT_OF_RANGE`, `offset_reset_action`; the fingerprint's limits (M21b's Carried);
     retention against lag, a table excluded and included again (KS-P10), producers'
     transactions, MirrorMaker;
  9. **What halts, and how to recover:** a table of codes; a registry down halts nothing;
  10. **Upgrades:** no rollback to 1.4 with a Kafka source in the config.

  The other pages: `position-lost.mdx` a Kafka tab, "A Kafka topic changed, or its messages
  expired"; `upgrade.md` "From 1.4 to 1.5: the Kafka source"; `halted-table.md` the Kafka source's
  causes of `NO_IDENTIFIER` and `TABLE_NOT_REPLICABLE`; `sources.md` and `index.md` the link;
  `overview.md` Kafka among the sources in the diagram and the reader's line;
  `schema-changes.md` the source's paragraph; `examples.md` order 8.
- [ ] **Step 4: Run it to see it pass:** `cargo test -p xtask --test docs`, `npm run build` in
  `docs/` (35 pages), then the gates.
- [ ] **Step 5: Commit.** `docs(site): the Kafka source's page; each page's Kafka source facts`.

### Task 5: The records

**Files:** `doc/research/Sources_and_Sinks_Expansion.md`, `doc/research/Type_Mapping.md`,
`doc/analysis/CDC_Design_Gap_Analysis_v1.md`, `doc/v1.5/README.md`, this plan.

- [ ] **Step 1:** `Sources_and_Sinks_Expansion.md`: §7.0's DA-SRC-44 limit becomes the hold rule
  as built (S-M21d.1); KS-P9's 🧪 becomes verified (M21d, V7); the "A topic created after the start"
  limit (DA-SRC-45); §12's M21d line as built. `updated:`.
- [ ] **Step 2:** `Type_Mapping.md`, Hop 1 for a Kafka source: the interleaved writers' limit
  replaced by the hold rule; the Protobuf NULL decimal under the defaults confirmed (V3);
  `updated:`.
- [ ] **Step 3:** the gap tracker:
  - §113 "1.5.0 M21d: the Kafka source delivered (2026-12-27)": the scenarios, Connect and the
    ACLs, the plans, the docs;
  - DA-SRC-44 ✅ (§112.1, §86.1: S-M21d.1, Task 1);
  - §113.1, DA-SRC-45 🆕 🟥 🟢 "Kafka source: a topic created after the start is read only from
    the next start" (D-M21d.6), also in §86.1;
  - the dashboard's line, the counts' entry and `updated:`.
- [ ] **Step 4:** the v1.5 index's M21d row: the plan as executed.
- [ ] **Step 5: Commit** `research: the Kafka source delivered — §7.0, Hop 1; gap: v1 §113 — M21d`.
  It carries no `[skip ci]`: it may be the head of a PR with code.

## Deviations found during execution

- **Task 1's review:** `interleaved_writers_across_partitions_signal_once` is order-independent: an
  absent `w` counts as null, since the partitions' order isn't fixed (`bc7f6a5`).
- **Task 3:** the ACL scenario wasn't re-run against a broker with an authorizer in the task: V7 ran
  it on the spike. A developer's shared broker started before M21d has no authorizer, and there the
  scenario fails with its precondition's text; every CI E2E job starts the broker from the
  branch's `kafka-tls.sh`, so in the jobs it runs and must pass.
- **Task 4's review:** a truncate met in a replay: the docs now say a snapshot job meets it too,
  and the table waits for the topic's retention to pass it (`ff09680`), plus three wording fixes.
- **The whole-branch review, fix wave 2 (S-M21d.3):** the review found DA-SRC-44's fix incomplete.
  I1: an older writer lacking a NOT NULL column (every added column under Protobuf at the
  converter's defaults, or `ADD COLUMN … NOT NULL DEFAULT`) wasn't held, so the add, soft-drop,
  add flap remained. I2: a signal's hint was the new writer's columns alone, so a column whose
  drop was held was dropped at the next `ALTER`. Oleksii chose a spec patch (S-M21d.3, above) over
  stating the limits. `holds` takes the identifier, `signalled` builds the union hint, and a
  signalled writer whose columns aren't the new schema's is read into it (`Fit::Changed { then }`).
  Tested: the unit test's new cases, `a_signal_keeps_the_table_s_columns_and_adds_the_writer_s`,
  and the broker tests `an_older_writer_without_a_required_column_is_held` and
  `a_held_drop_stays_through_the_next_change`. The docs, the research and the tracker state the
  new rule. No existing test's expectation changed.

## After the last task

Pause (CLAUDE.md). The whole-branch review and its fix waves when Oleksii asks, then push and open
the PR `1.5.0 M21d: delivery of the Kafka source`. M21e (the console's sink and source facts)
comes next.

## Carried

- **Past 1.5.0:** DA-SRC-45 (topics found mid-stream); Debezium's MySQL and MariaDB connectors in
  the E2E; the Kafka source in the cloud and k3s jobs (`weekly.yml` already runs the three
  scenarios that need no Debezium); M21c's list (the `source` block's
  order, a truncate applied in a replay, the upstream's `source` block passed through, Protobuf's
  lost types read back, Debezium's transaction topic).
- **To M21e:** the console's Kafka source detail.
