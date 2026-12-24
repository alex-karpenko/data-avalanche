---
updated: 2026-12-24
domain: Sink
tags: [v1.4, implementation-plan, m20d, kafka, avro, schema-registry, debezium, config]
---

# M20d — The Schema Registry and Avro for the Kafka Sink — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `sink.kafka.encoding: avro`. A Kafka pipeline writes each table's change events as
Debezium writes them through Confluent's `AvroConverter`: in Confluent's wire format (`0x00`, the
4-byte schema id, the datum), the key's and the value's schemas registered with a schema registry
under the subjects Confluent's serializers name (`topic`, `record` or `topic_record`). The
registry's compatibility check decides whether a table's new schema is taken. A schema it refuses
halts the table, and a registry that doesn't answer is retried. JSON stays the default.
Protobuf is M20e's (D-M20d.1).

**Architecture:**
- **The codec has the Avro writer already** (M20b: `debezium_avro_schemas`, `debezium_avro`,
  golden-tested against Debezium 3.8 through `AvroConverter`). M20d gives it a shared topic's key
  (`__dbz__physicalTableIdentifier`, as JSON has since M20c) and the records' full names, which
  the record strategies use as subjects.
- **A registry client in the sink crate,** `registry.rs`: Confluent Schema Registry's REST API
  (`POST /subjects/<subject>/versions`), which Karapace and Apicurio's compatibility API speak
  too. It sends basic authentication and uses TLS with a CA and a client certificate. Registering
  is idempotent: the same schema under the same subject answers the id it was given first
  (measured, V3). So each (subject, schema) pair is asked once per process and its id kept.
- **An Avro append** (the M20c protocol otherwise unchanged): the guard → the column check → the
  log's key and value schemas (`debezium_avro_schemas`) → each registered (or found in the cache) →
  `debezium_avro` with the ids → the size check → the transaction. Every registry call comes before
  `begin_transaction`. So a refusal or an outage writes nothing, and no transaction is open while
  the registry answers (X-P3).
- **A table keeps its encoding.** The marker record holds it. Another one in the config halts the
  table, as a moved topic does (D-M20d.4).
- **The config:** `sink.kafka.encoding` and the `sink.kafka.schema_registry` block, V-148's values,
  and V-156 to V-160. The registry joins test-infra: Confluent Schema Registry 8.4.1, the one
  probe K6 measured.

**Tech Stack:** Rust 1.100.1. No new crate in the lock. The sink crate gains `reqwest` 0.13.5
(the workspace's: rustls on aws-lc-rs, as the API and `object_store` build it) and `thiserror`;
its tests gain `rcgen` and `arrow-avro`. Crates: `-config`, `-codec`, `-sink-kafka`, `-testkit` (a
fake HTTP server), the binary (`wiring.rs`), `xtask`, `docs/` (generated pages), `test-infra/`,
`.github/workflows/ci.yml` (a reserved port). Test registry: `confluentinc/cp-schema-registry:8.4.1`
in `test-infra/compose.yaml`, its schemas in the test broker's `_schemas` topic.

**Spec:**
- `doc/specs/Configuration_Specification.md` §9.4, §9.4.5, §13: **patched**, S-M20d.1–3
  (approved by Oleksii, 2026-12-24, with the plan).
- `doc/specs/Data-Flow.md` Phase 4 (the Kafka realization): **patched**, S-M20d.4.
- `doc/specs/Schema_Change_Detection_and_Evolution.md` §7.1.4: **patched**, S-M20d.5.
- Design records: `doc/research/Sources_and_Sinks_Expansion.md` §4 (Avro on Kafka), §5 (the
  config sketch's `schema_registry`, K-P6), §11.2 (K6), §13 (Q-SS-3, Q-SS-5);
  `prototypes/stream-capability/README.md` (K6, "what it means for M20d"); `doc/research/Type_Mapping.md`
  Hop 3c (Avro); `doc/v1.4/M20b-kafka-probes.md` (D-M20b.3–9); `doc/v1.4/M20c-kafka-sink.md`
  (D-M20c.15, the shared topic).
- Evidence: the verification below (V1–V8).

## Global Constraints

- **Names (sink crate, every public type re-exported at its root):**
  - `registry.rs`: `pub const REGISTRY_TIMEOUT: Duration = Duration::from_secs(30)`;
    `SubjectStrategy { Topic (default), Record, TopicRecord }` with
    `subject(self, topic: &str, record: &str, key: bool) -> String` (`<topic>-key` /
    `<topic>-value`; the record's full name; `<topic>-<record>`); `BasicAuth { user, password }`
    (no password in `Debug`); `RegistryConfig { url: String, auth: Option<BasicAuth>, tls: Tls,
    subject_strategy: SubjectStrategy }` with `RegistryConfig::new(url)` (no auth, the system's
    roots, `Topic`); `RegistryError` (`thiserror`): `Client(String)`, `Unreachable { url, detail }`,
    `Refused { subject, status: u16, message }`, `Failed { subject, status: u16, message }`, with
    `is_transient(&self) -> bool` (`Unreachable` and `Failed`); `SchemaRegistry::new(&RegistryConfig)
    -> Result<Self, RegistryError>`, `strategy(&self) -> SubjectStrategy`, `async
    register(&self, subject: &str, schema: &str) -> Result<u32, RegistryError>`.
  - `config.rs`: `MessageEncoding { Json (default), Avro(RegistryConfig) }` with `name(&self) ->
    &'static str` (`"json"`, `"avro"`); `KafkaSinkConfig.encoding: MessageEncoding` (after
    `schemas`), `Json` in `KafkaSinkConfig::new`.
  - `record.rs`: `MarkerRecord.encoding: String` (after `identifier`, required; `MARKER_VERSION`
    stays 1, D-M20d.12); `MarkerRecord::new(pipeline, topic, encoding: &str, schema, identifier)`.
- **Names (elsewhere):**
  - codec: `DebeziumAvro.table_in_key: bool`; `AvroSchemas.key_name: Option<String>` and
    `AvroSchemas.value_name: String` (`<prefix>.<schema>.<table>.Key` / `.Envelope`);
    `debezium_avro_schemas(log, source, table_in_key: bool)`.
  - config: `KafkaEncoding { Json => "json", Avro => "avro" }` and `SubjectStrategy { Topic =>
    "topic", Record => "record", TopicRecord => "topic_record" }` (both V-148); `RawSchemaRegistry
    { url, user, password, credentials_file, tls: Option<RawKafkaTls>, subject_strategy }`;
    `resolved::SchemaRegistry { url: String, credentials: Option<Credentials>, tls: KafkaTls,
    subject_strategy: SubjectStrategy }`; `Kafka.encoding: KafkaEncoding` and
    `Kafka.schema_registry: Option<SchemaRegistry>` (after `schemas`; set iff `avro`).
  - testkit: `fake_http(answer: Answer, tls: Option<ServerTls>) -> (String,
    mpsc::Receiver<HttpRequest>)`; `type Answer = Box<dyn Fn(&HttpRequest) -> (u16, String) +
    Send>`; `HttpRequest { method, path, headers, body }` with `header(&str)`; `ServerTls {
    cert_pem, key_pem, client_ca_pem: Option<String> }`.
  - the binary: `wiring::kafka_config` maps `encoding` and `schema_registry` (a private
    `registry_config`).
- **Config defaults (S-M20d.1):** `encoding: json`; `schema_registry.subject_strategy: topic`;
  no authentication; the system's roots.
- **V-rules (S-M20d.3, texts verbatim in `registry.rs`):** V-148 gains `encoding` and
  `schema_registry.subject_strategy`; V-156 (the registry iff Avro), V-157 (its URL, credentials
  and TLS), V-158 (a warning: credentials over `http://`), V-159 (the prefix's parts Avro names,
  with Avro), V-160 (a shared topic needs a record strategy, with Avro). `RULES.len()` 149 → 154.
- **Error mapping (D-M20d.6):** `Refused` (any 4xx but 429) → `Permanent`: the table halts
  `SINK_REJECTED`, and a 409 adds "The registry's compatibility check refused the table's new
  schema: make the change compatible, or set the subject's compatibility level". `Unreachable`,
  `Failed` (5xx, 429, a 2xx without an id) → `Transient`. `Client` → `Permanent` at the table's first
  append. A codec refusal (a name that isn't an Avro name) → `Permanent`.
- **The test registry:** `schema-registry` in `test-infra/compose.yaml`, host port 58081 (HTTP, no
  authentication), its store the broker's new `DOCKER` listener (`kafka:19094`, plaintext, not
  published). The Avro broker tests run under `DATA_AVALANCHE_IT`. Basic authentication and TLS
  are tested hermetically against `fake_http`.
- **Gates** (before each commit): `cargo fmt --all --check`; `cargo clippy --workspace
  --all-targets -- -D warnings`; `cargo clippy -p data-avalanche --features e2e-hooks
  --all-targets -- -D warnings`; `cargo test --workspace`. Task 1: `cargo xtask docs`, `npm run
  build` in `docs/`. Task 3: `DATA_AVALANCHE_IT=1 cargo test -p data-avalanche-sink-kafka` (the
  broker and the registry started first, Task 3 Step 1). One commit per task, plus the plan and
  spec commits.

## Review Focus

1. **A registry wiped or replaced while a pipeline runs.** The sink keeps each (subject, schema)
   pair's id for the process's life. A new registry hands out ids afresh, so a kept id can name
   another schema there, or none, and consumers fail on it until the pipeline restarts and
   registers again. Not handled, since the registry is the operator's system of record. The docs
   (M20g) say to restart the pipelines after moving a registry. Not tested.
2. **A subject under another compatibility level** (FORWARD, FULL, the transitive ones, or one
   with an earlier, foreign version). The registry decides. A refusal halts the table, quoting the
   registry's rule and field (K6), with a hint to make the change compatible or relax the subject.
   The sink never sets a subject's level. Under the default BACKWARD every evolution the sink
   allows passes: an added column is a nullable union with a `null` default (S-O: only the
   identifier is non-null), a drop and a rename pass, and a type change halts earlier, at `evolve`.
   Pinned: `a_schema_the_registry_refuses_halts_the_table_and_writes_nothing`.
3. **A registry that is down at a flush.** Every call to it comes before the transaction. A
   refusal or an outage writes nothing and opens nothing; an outage is `Transient`, and the
   pipeline is DEGRADED and retries. Pinned:
   `a_registry_that_doesnt_answer_is_retried_and_nothing_is_written` and the hermetic
   `a_refusal_is_permanent_and_a_failure_transient`.
4. **Credentials that travel.** Basic authentication goes with every request. Redirects and proxies
   aren't followed, so a redirect never carries the credentials to another host. `http://` with
   credentials warns (V-158). `tls.ca` replaces the system's roots, as librdkafka's
   `ssl.ca.location` does. Pinned: `basic_authentication_goes_with_every_request`,
   `over_tls_it_trusts_the_ca_and_presents_its_certificate`, V-158's cases.
5. **A keyless table, a truncate, a shared topic.** A keyless table has no key schema: only its
   value's subject is registered, and its messages have a null key. A truncate's message has a
   null key in any table. On a shared topic each key carries the table's name, and the subjects
   are the records' names. Pinned: `a_keyless_avro_table_registers_its_value_schema_alone`,
   `tables_sharing_a_topic_register_under_their_records_names`.

## Decisions and rulings

- **D-M20d.1 — Protobuf is its own milestone, M20e (Q-M20d-1, decided by Oleksii, 2026-12-24, as
  recommended).** Being readable by consumers (Q-SS-3) needs a probe of Confluent's
  `ProtobufConverter` on Debezium, an encoder, and the registry's framing with message indexes: a
  milestone the size of M20b's Avro work. The later milestones move down one letter: mirror
  upsert topics are M20f, delivery M20g (`README.md`). The enum leaves room: `encoding` gains
  `protobuf` there.
- **D-M20d.2 — No batch messages in 1.4.0 (Q-M20d-2, decided by Oleksii, 2026-12-24, as
  recommended).** Q-SS-5 allowed JSON lines and JSON arrays as Kafka messages, opt-in; no Debezium
  consumer reads them, and the object-store sink writes those files. One event per message.
  Parquet stays refused, since the enum doesn't have it. The backlog keeps them (the gap PR).
- **D-M20d.3 — Basic authentication and TLS (Q-M20d-3, decided by Oleksii, 2026-12-24, as
  recommended).** `user` and `password`, or `credentials_file` (Confluent Cloud's API key and
  secret, Karapace, Apicurio), plus `tls.ca` and an optional client certificate. No bearer tokens.
- **D-M20d.4 — A table keeps its encoding (Q-M20d-4, decided by Oleksii, 2026-12-24, as
  recommended).** The marker record holds the encoding the table was created with. A config that
  now says another halts the table (`Permanent`, `SINK_REJECTED`): its topic would mix formats
  that no one consumer reads. To switch, use another `sink.prefix` or topic.
- **D-M20d.5 — `encoding: json | avro`, JSON the default.** A config without the key writes what
  1.4's M20c wrote. `schemas` applies to JSON only. With Avro no rule refuses it, since a
  `defaults` block may set it for every pipeline; it is ignored, and the field docs say so.
- **D-M20d.6 — Register at the append, before the transaction.** The schemas a table's messages
  carry are the log's (`debezium_avro_schemas` of the log being written). So the sink registers
  them at the append that writes them: not at `ensure_table`, since a table may never write, and
  not at `evolve`. The marker's schema is a superset there: a dropped column stays in it, while the
  log's schema lacks it. The ids are kept per (subject, schema text) for the process. A refusal
  halts the table with the registry's reason; an outage is retried (Global Constraints). The sink
  never sets a subject's compatibility level, which is the operator's.
- **D-M20d.7 — Subjects.** `topic` (the default, Confluent's `TopicNameStrategy`) names them after
  the table's actual topic, `<topic>-key` and `<topic>-value`. With the default template that is
  `debezium_topic`'s name, as M20b recorded. `record` uses the records' full names,
  `<prefix>.<schema>.<table>.Key` and `.Envelope`; `topic_record` uses `<topic>-<record>`. Tables
  that share a topic need `record` or `topic_record` (V-160). Measured (V5): under BACKWARD the
  registry takes another table's schema as the next version of one `-value` subject, so the topic
  strategy wouldn't fail there. Each table's next schema would be checked against another
  table's, which is wrong in silence. The config refuses it.
- **D-M20d.8 — A shared topic's Avro key names its table,** with `__dbz__physicalTableIdentifier`
  after the key's columns, a required string valued with the table's `<prefix>.<schema>.<table>`.
  That is the JSON key's field since M20c (D-M20c.15), Debezium's router field. M20c's README
  note ("the Avro writer has no `__dbz__physicalTableIdentifier` yet") is closed here.
- **D-M20d.9 — Avro names.** The prefix names the records, so V-159 checks each of its
  dot-separated parts at config time: the prefix set, or by default the pipeline's id. V-055 allows
  `-` and a leading digit in an id, which Avro doesn't (M20b). A schema, table or column that isn't
  an Avro name halts its table at its first append (the codec's refusal, M20b's
  `a_column_that_isnt_an_avro_name_is_refused`). Debezium would replace the characters; we halt,
  as for topic names (D-M20c.3).
- **D-M20d.10 — The registry client.** `reqwest`, the workspace's (no new crate): rustls with
  aws-lc-rs, no redirects, no proxy, a 30 s timeout per request. With `tls.ca` it trusts that CA
  alone (`tls_certs_only`), and a CA text with no certificate in it is a `Client` error (it would
  trust nothing, V6). Without `tls.ca` it uses the system's roots (`rustls-platform-verifier`). The
  client is built with the sink, so `KafkaSink::new` stays infallible. A config it can't build
  halts each table at its first append. The config's load already checks the PEMs, so this is a
  second line. A reader (`KafkaSink::reader`) builds no registry client.
- **D-M20d.11 — The test registry.** Confluent Schema Registry 8.4.1, the probe's. Its store is
  the test broker's `_schemas` topic, through a new plaintext `DOCKER` listener (`kafka:19094`). The
  broker's other listeners advertise `localhost`, which a container beside it can't reach. Plain
  HTTP without authentication. Basic authentication and TLS (a throwaway CA from `rcgen`, a server
  certificate, and a client certificate the server requires) are tested against the test kit's
  `fake_http`. That keeps test-infra's registry as simple as the probe's.
- **D-M20d.12 — The marker record's `encoding` is required, its version still 1.** No release
  wrote a record (1.4.0 isn't tagged), so no record lacks the field.
- **D-M20d.13 — Not in M20d:** Protobuf (M20e); `auto.register.schemas=false`-style lookups (the
  sink always registers; a registry that refuses writes refuses the table); bearer and OAuth
  tokens; a subject's compatibility level set by the sink; the registry's schema references and
  contexts.

## Spec patches (approved by Oleksii, 2026-12-24; applied in the spec commit after the plan's)

- **S-M20d.1 — Configuration §9.4.5 `sink.kafka`.**
  - The intro's first sentence: "Every change as a Debezium message (JSON or Avro, the `debezium`
    envelope, `Type_Mapping.md` Hop 3c) in the table's topic, changelog mode only (…)".
  - The `topic` row, appended: "With `encoding: avro` such tables need
    `schema_registry.subject_strategy` `record` or `topic_record` (V-160)."
  - The `schemas` row's notes: "With `encoding: json`: each key and value wrapped with its Connect
    schema (`JsonConverter`'s `schemas.enable`). Avro messages carry their schemas' registry ids
    instead."
  - New rows after `schemas`, every field PR:

    | Field | Type | Required | Default | Notes |
    |---|---|---|---|---|
    | `encoding` | enum `json`\|`avro` | no | `json` | The messages' format: `json` (Debezium's `JsonConverter`), or `avro` (Confluent's `AvroConverter`: `0x00` and the schema's registry id before each datum), which needs `schema_registry` (V-156). A table's encoding doesn't change: another one halts the table (`SINK_REJECTED`). V-148. |
    | `schema_registry.url` | string | with `avro` | — | The registry's REST API (Confluent Schema Registry, or one that speaks its API): an absolute `http://` or `https://` URL, a path allowed, no user information, query or fragment (V-157). Each table's key and value schemas are registered at its first append and whenever they change; a schema the registry refuses (its compatibility check) halts the table (`SINK_REJECTED`, the registry's reason), and a registry that doesn't answer is retried. |
    | `schema_registry.user` / `password` / `credentials_file` | credentials (§4.6) | no | none | Basic authentication: user and password, or a credentials file, not both (V-157). The password is a secret. Over `http://` a warning (V-158). |
    | `schema_registry.tls.ca` / `tls.cert` / `tls.key` | PEM (§4.4) | no | the system's roots / none | Only with an `https://` URL; `cert` and `key` together (V-157). `ca` replaces the system's roots. |
    | `schema_registry.subject_strategy` | enum `topic`\|`record`\|`topic_record` | no | `topic` | The subjects, as Confluent's serializers name them: `<topic>-key` and `<topic>-value`; the records' full names (`<prefix>.<schema>.<table>.Key` and `.Envelope`); or `<topic>-<record name>`. V-148, V-160. |
- **S-M20d.2 — Configuration §9.4, the `prefix` row,** appended after "(V-147)": "With
  `sink.kafka.encoding: avro` the prefix also names the Avro schemas, so each of its dot-separated
  parts is an Avro name (V-159)."
- **S-M20d.3 — Configuration §13.**
  - §13.3, V-148's row: the field `sink.kafka.security_protocol`, `sasl.mechanism`,
    `compression`, `encoding`, `schema_registry.subject_strategy`; the rule "… compression ∈
    {none, gzip, snappy, lz4, zstd}; encoding ∈ {json, avro}; schema_registry.subject_strategy ∈
    {topic, record, topic_record}."
  - New rows (each `pipeline` scope), in §13.4 unless noted:

    | ID | Field | Rule | Severity |
    |---|---|---|---|
    | V-156 (§13.2) | `sink.kafka.schema_registry` | Required with encoding avro; not allowed with encoding json (the default). | error |
    | V-157 | `sink.kafka.schema_registry.url`, `user`, `password`, `credentials_file`, `tls` | url is required: an absolute http:// or https:// URL, a path allowed, with no user information (user@), query or fragment. user and password together, or credentials_file, or neither, not both. tls only with an https:// url; cert and key go together. | error |
    | V-158 | `sink.kafka.schema_registry` credentials with an `http://` url | Warns: basic authentication sends the password in every request, so without TLS it crosses the network unencrypted. | warning |
    | V-159 | `sink.prefix`, when `sink.kafka.encoding = avro` | Each dot-separated part of the prefix (by default the pipeline's id) is an Avro name, a letter or '_' then letters, digits and '_': the prefix names the tables' Avro schemas, <prefix>.<schema>.<table>.Envelope. | error |
    | V-160 | `sink.kafka.schema_registry.subject_strategy` with tables sharing a topic | With encoding avro and a topic template without {schema} or {table}, subject_strategy is record or topic_record: under topic (the default) every table's schemas would be versions of one subject. | error |
- **S-M20d.4 — Data-Flow, Phase 4, the Kafka realization.**
  - Item 1, the record's value: "… and the table's topic, key, encoding and schema."
  - Item 4, "Messages", its first sentence replaced: "`debezium_json`, or with `encoding: avro`
    `debezium_avro` (Hop 3c), the `source` block from the source's facts (Phase 0, step 4). In
    Avro the log's key and value schemas are registered first, under the subjects
    `schema_registry.subject_strategy` names, each (subject, schema) pair once per process; every
    registry call comes before `begin_transaction`. A schema the registry refuses halts the table
    (`SINK_REJECTED`, the registry's reason); a registry that doesn't answer is retried. A table's
    encoding doesn't change: another one halts it." The rest of item 4 is unchanged.
- **S-M20d.5 — Schema_Change §7.1.4,** its first sentence and a new last paragraph: "Each message
  carries its own schema (with `sink.kafka.schemas: true`), or in Avro its schemas' registry ids;
  the table's marker record keeps the table's (…)." … "In Avro the table's next append registers
  the changed schema, and the registry's compatibility check decides. Under BACKWARD (the
  registry's default) the add (a nullable field with a `null` default), the drop and the rename
  above pass (probe K6). A schema the registry refuses halts the table (`SINK_REJECTED`, the
  registry's reason)."

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-config/src/{enums,raw,merge,resolved,build,mask,registry,field_docs}.rs`, `src/rules/{structure,domain,cross}.rs` | 1 | `encoding`, `schema_registry`, V-148, V-156–V-160 |
| `crates/data-avalanche-config/tests/{load.rs,rules/domain.rs}` | 1 | tests |
| `xtask/src/config.rs`, `docs/src/content/docs/reference/{configuration,validation-rules}.md` | 1 | the registry's blocks; regenerated |
| `crates/data-avalanche-codec/src/debezium_avro.rs`, `tests/debezium_golden.rs` | 2 | `table_in_key`, the records' names |
| `crates/data-avalanche-testkit/src/{fake_http,lib}.rs` | 2 | `fake_http` (new) |
| `crates/data-avalanche-sink-kafka/Cargo.toml`, `src/{registry,lib}.rs`, `Cargo.lock` | 2 | the registry client (new); `reqwest`, `thiserror`, `rcgen` |
| `crates/data-avalanche-sink-kafka/src/{config,record,sink,tests}.rs`, `src/tests/avro.rs` (new), `Cargo.toml` | 3 | `MessageEncoding`, the record's encoding, the Avro append; `arrow-avro` for the tests |
| `crates/data-avalanche/src/wiring.rs` | 3 | `encoding` and `schema_registry` mapped; a test |
| `test-infra/{compose.yaml,kafka-tls.sh,README.md}`, `.github/workflows/ci.yml` | 3 | the registry, the `DOCKER` listener, port 58081 reserved |
| `doc/specs/*` | plan | S-M20d.1–5, after approval |
| `doc/v1.4/M20d-kafka-registry.md`, `doc/v1.4/README.md` | plan | this plan; the index and the milestone list (M20e Protobuf, M20f mirror, M20g delivery) |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | merge | the registry and Avro recorded, Q-SS-5's batch messages kept in the backlog (its own gap PR) |

## Verification (where the code came from)

Replayed 2026-12-24 in a scratch worktree detached at `origin/main` (`0ffdfb9`), nothing
committed; Tasks 1–3 applied together (the patch:
`/private/tmp/claude-501/s/285969122695/scratchpad/m20d-verify.patch`, 34 files). The test broker
was recreated from the scratch worktree with the `DOCKER` listener (`docker compose up -d --no-deps
--wait kafka`), and the registry started beside it (`… schema-registry`). Results:

- **V1, the gates:** `cargo fmt --all --check`, both clippy runs: clean. `cargo test --workspace`:
  2,195 passed, 0 failed (M20c's head: 2,180). `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche-sink-kafka`: 53 lib tests (M20c's 41, the registry's 6 hermetic ones, the 6 Avro
  broker tests), the crash property, all passed. `cargo xtask docs` rewrote both reference pages;
  `npm run build` in `docs/`: 33 pages.
- **V2, the registry container:** `confluentinc/cp-schema-registry:8.4.1` with
  `SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: PLAINTEXT://kafka:19094` is healthy about 10 s
  after the broker; `GET /subjects` answers `[]`; `GET /config` answers `BACKWARD`.
- **V3, registering (curl against it):** a schema's first registration answers `{"id":1,"version":1,…}`
  (200). The same schema again answers the same id and version. The same schema under another
  subject answers the same id (ids are by content). An invalid schema answers 422 (`error_code`
  42201), and a missing subject's lookup 404 (40401).
- **V4, a refusal:** a version adding a required field answers 409, `error_code` 40901, `message`
  "Schema being registered is incompatible with an earlier schema for subject \"…\", details:
  [{errorType:\"READER_FIELD_MISSING_DEFAULT_VALUE\", description:\"The field 'x' at path
  '/fields/1' in the new schema has no default value and is missing in the old schema\", …},
  {oldSchemaVersion: 2}, …, {validateFields: 'false', compatibility: 'BACKWARD'}]". The sink
  quotes `message`.
- **V5, one subject, two tables:** under BACKWARD the registry takes another record's schema
  (`v.public.b.Envelope` after `v.public.a.Envelope`) as version 2 of one subject. Through the
  sink, two tables on `{prefix}.all` under the topic strategy both committed, with the value
  subject's versions `[1,2]` (D-M20d.7: V-160 refuses the config).
- **V6, the client (`fake_http`):** the request is `POST /subjects/<subject>/versions` with
  `content-type: application/vnd.schemaregistry.v1+json` and `{"schema": "<text>"}`, asked once
  for two calls. Basic authentication arrives as `Basic base64(user:password)`. With a CA from
  `rcgen` and a server that requires a client certificate: with the CA and the certificate, the
  call succeeds; without the certificate, or without the CA, the handshake fails and no request
  arrives (`Unreachable`). `reqwest::Certificate::from_pem_bundle("not a certificate")` answers
  `Ok([])`, not an error, hence D-M20d.10's check.
- **V7, the wire (Task 3's tests):** each key starts `00` and the `-key` subject's latest id, each
  value the `-value` subject's. `arrow-avro`'s reader, given the registry's schemas by id, decodes
  the ops `c, u, d`. An added nullable column registers version 2 of `-value` under a new id, and
  the key's id stays. A pre-registered empty `Envelope` makes the append fail with
  `READER_FIELD_MISSING_DEFAULT_VALUE`, nothing written.
- **V8, Confluent's own consumer:** `kafka-avro-console-consumer` (in the registry's container,
  `--bootstrap-server kafka:19094`, `isolation.level=read_committed`, `print.key=true`) read a
  topic the sink wrote, 4 messages: `{"id":1}` and the `c`, `u` and `d` envelopes (`after` as
  `{"<prefix>.public.items.Value": {"id": 1, "doc": {"string": "a"}}}`, the source block with
  `"version": "3.8.0.Final"`), then `{"id":1}` with `null`, the tombstone. "Processed a total of 4
  messages", exit 0.

## Tasks

### Task 1: The config — `sink.kafka.encoding`, the `schema_registry` block, V-156–V-160

**Files:** the config files of the file map, its two test files, `xtask/src/config.rs`, the two
generated pages.

**Interfaces:**
- Consumes: M20c's `resolved::Kafka`, `KafkaTls`, `Credentials`, `RawKafkaTls`; `build.rs`'s
  `or`, `req`, `pem`, `credentials`, `touch`; the rules' `missing`, `val`, `http_url`,
  `has_userinfo`.
- Produces: `KafkaEncoding`, `SubjectStrategy` (config), `resolved::SchemaRegistry`,
  `Kafka.encoding`, `Kafka.schema_registry` (Global Constraints), which Task 3 maps.

- [ ] **Step 1: Write the failing tests.**
  - `tests/rules/domain.rs`: helpers `avro()` (`pg_kafka()` with `encoding: avro` and
    `schema_registry: {url: "http://registry:8081"}`) and `registry(key, value)`. Cases:
    - V-148: `encoding: protobuf` and `subject_strategy: record_name` → Error;
      `topic_record` → Silent.
    - V-156: `encoding: avro` without a registry; the registry with the default encoding; the
      registry with `json` → Error; `avro()` → Silent.
    - V-157: no `url`; `url: "registry:8081"`; `"https://cdc:pw@registry"`;
      `"https://registry/?x=1"`; `user` without `password`; a pair and a `credentials_file`;
      `tls` with the `http://` URL; an `https://` URL with `tls.cert` and no `key` → Error.
      `"https://registry.example/apis/ccompat/v7"` → Silent.
    - V-158: `user` and `password` over `http://` → Warning; over `https://` → Silent.
    - V-159: `prefix: shop-eu`; `prefix: prod.1shop`; no prefix and `id: shop-eu` → Error.
      `prefix: prod.shop_eu` → Silent; `prefix: shop-eu` with JSON → Silent.
    - V-160: `topic: cdc.events` with the default strategy → Error; with `record` → Silent;
      `avro()` (a topic per table) → Silent.
  - `tests/load.rs`: `a_kafka_sink_writing_avro_resolves_its_registry`: MINIMAL with a Kafka sink,
    `encoding: avro`, `schema_registry: {url: "https://registry:8081", user: sr, password:
    "${SR}"}`; no warning; `encoding == KafkaEncoding::Avro`; the URL; `subject_strategy ==
    SubjectStrategy::Topic`; the credentials' user `sr` and password `sr-secret` (from `SR`);
    `tls == KafkaTls::default()`.
  - `mask.rs`: `a_kafka_registrys_password_and_key_are_masked` (the password and an inline
    `tls.key` body absent from the output; `user: sr` kept).
  - `field_docs.rs`: MINIMAL gains an `avro` pipeline (a Kafka sink with `encoding: avro` and
    `schema_registry: {url: "https://r"}`), so every documented default is checked against a
    resolved one.
- [ ] **Step 2: Run them to see them fail.** `cargo test -p data-avalanche-config`: the unknown
  keys fail every new case, and the registry test counts 149.
- [ ] **Step 3: Implement.**
  - The enums: `KafkaEncoding` and `SubjectStrategy`, rule V-148. The raw types:
    `RawKafka.encoding` and `.schema_registry` after `schemas`, and `RawSchemaRegistry`, in
    `merge_struct!`'s order (the field docs follow it). The resolved types.
  - `build.rs`: `encoding` defaults to `json`. With `avro`, `schema_registry(…)`: `url` through
    `req`; credentials only when a user, password or file is given; the PEMs only for an
    `https://` URL, else touched; `subject_strategy` defaults to `topic`. Otherwise
    `touch_registry` touches every leaf (V-063).
  - The rules:
    - `structure.rs`'s `fn kafka` calls `schema_registry(k, at, ctx)` first, for V-156 and the
      presence and consistency parts of V-157 (a missing `url`; the credential pair;
      `tls` with `http://`; `cert` without `key`), and the V-158 warning.
    - `domain.rs`'s `fn kafka` checks V-148's two values and V-157's URL shape: `http_url`, no
      `?` or `#`, no user info.
    - `cross.rs`'s `fn pipeline` calls `kafka_avro(name, p, s, at, ctx)` for a Kafka sink with
      Avro. It runs V-159 on the prefix set, or on the id (else the pipeline's name) when none
      is, with `avro_name`. It runs V-160 on the template (default `KAFKA_TOPIC_DEFAULT`),
      shared when it lacks `{schema}` or `{table}`, with the strategy unset or `topic`.
    - The messages say what the rule texts say. V-159's names the id when it is the default
      ("set sink.prefix"). V-160's names the template and both record strategies.
  - The registry rows: the texts of S-M20d.3, verbatim, with V-148's row updated.
  - The field docs: one row per new key, by S-M20d.1, with `schemas`' row amended.
  - `mask.rs`: `sink.kafka.schema_registry.password` (`Pem::No`) and `.tls.key` (`Pem::Inline`).
  - `xtask`: the blocks `pipelines.*.sink.kafka.schema_registry` ("The schema registry, for
    `encoding: avro`.") and `….schema_registry.tls` ("TLS material (PEM) for an `https://`
    registry.").
- [ ] **Step 4: Run them to see them pass,** `cargo xtask docs`, then the gates (`docs/`
  included).
- [ ] **Step 5: Commit.** `feat(config): sink.kafka.encoding and schema_registry, V-156–V-160`.

### Task 2: The registry client, and a shared topic's Avro key

**Files:** `crates/data-avalanche-codec/src/debezium_avro.rs`, `tests/debezium_golden.rs`;
`crates/data-avalanche-testkit/src/{fake_http,lib}.rs`; `crates/data-avalanche-sink-kafka/
{Cargo.toml,src/registry.rs,src/lib.rs}`; `Cargo.lock`.

**Interfaces:**
- Consumes: the codec's `Envelope::key_schema(table_in_key)` (M20c) and `TABLE_KEY_FIELD`; the
  sink crate's `Tls`.
- Produces: `DebeziumAvro.table_in_key`, `AvroSchemas.key_name` and `.value_name`,
  `debezium_avro_schemas(log, source, table_in_key)`; the `registry.rs` names (Global
  Constraints); the test kit's `fake_http`, which Task 3 doesn't need but M20e's Protobuf may.

- [ ] **Step 1: Write the failing tests.**
  - `debezium_avro.rs`: `a_shared_topic_s_key_names_its_table`. A keyed log of one insert:
    - `debezium_avro_schemas(&l, &pg(), true)` has `key_name == Some("srv.public.t.Key")`,
      `value_name == "srv.public.t.Envelope"`, and the key's fields `["id", TABLE_KEY_FIELD]`,
      the second `"type": "string"`.
    - With `table_in_key: true` the first key is `[0, 0, 0, 0, 7, 2, 24]` then `b"srv.public.t"`:
      the id 7, `id` 1 zigzag, the topic's length zigzag and its bytes.
    - With `false` the key's schema lacks the field.
    - The existing tests pass `false` (and `table_in_key: false` in `opts`), and so does the
      golden test.
  - `registry.rs`'s tests, against `fake_http`:
    - `each_strategy_names_its_subjects`: `Topic` gives `shop.public.t-value` and
      `shop.public.t-key`; `Record` gives the record's name; `TopicRecord` gives
      `cdc.events-shop.public.t.Envelope`. `path_segment("a/b c") == "a%2Fb%20c"`.
    - `a_schema_is_registered_once_and_its_id_kept`: a server answering 200 `{"id":5,…}`, a URL
      with a trailing `/`. Two calls answer `Ok(5)` and the server takes one request:
      `POST /subjects/shop.public.t-value/versions`, its `content-type`, the body `{"schema":
      "\"long\""}`, no `authorization`.
    - `basic_authentication_goes_with_every_request`: `authorization` is `Basic
      base64("sr:sr-secret")`; the client's `Debug` lacks the password.
    - `a_refusal_is_permanent_and_a_failure_transient`: 409 (a 40901 body naming
      `READER_FIELD_MISSING_DEFAULT_VALUE`), 422 and 401 are permanent; 500, 429 and a 200
      without an id are transient. Each error's text has the body's `message` (or the text), and
      nothing is kept.
    - `a_registry_that_isnt_there_is_unreachable`: a closed port → `Unreachable`, transient.
    - `over_tls_it_trusts_the_ca_and_presents_its_certificate`: a `pki()` of an `rcgen` CA
      (`CertifiedIssuer::self_signed`, `IsCa::Ca(Unconstrained)`) and two leaves it signs
      (`localhost`, and a client). The server requires a client certificate from the CA:
      - with the CA and the client's pair → `Ok(3)`;
      - without the pair, or with neither → `Unreachable`, and no request arrives;
      - `tls.ca: "not a certificate"` → `RegistryError::Client`.
- [ ] **Step 2: Run them to see them fail.** `cargo test -p data-avalanche-codec` (no
  `table_in_key`) and `-p data-avalanche-sink-kafka --lib registry` (no module).
- [ ] **Step 3: Implement.**
  - The codec:
    - `schemas(env, table_in_key)` takes the key's schema with `table_in_key`, and the names
      from the key's and the value's `ConnectSchema.name`. A value schema without a name is
      `CodecError::Shape`.
    - `debezium_avro` appends `Cell::Text(&env.topic)` to each key row when `table_in_key`.
  - `fake_http`: a `std::thread` server on `127.0.0.1:0`. Each request (the request line,
    headers lowercased, a `content-length` body) goes to the `Answer`, which gives the status and
    body; the reply carries `content-type: application/vnd.schemaregistry.v1+json` and
    `connection: close`. With `ServerTls`, a rustls `ServerConfig` on aws-lc-rs, the server
    certificate, and with `client_ca_pem` a `WebPkiClientVerifier`. A failed handshake drops the
    connection. The URL is `http://127.0.0.1:<port>` or `https://localhost:<port>`. It follows
    `otlp.rs`'s shape.
  - `registry.rs`:
    - The client by D-M20d.10: `redirect::Policy::none()`, `no_proxy()`,
      `timeout(REGISTRY_TIMEOUT)`; `tls_certs_only` from `tls.ca` (none parsed: `Client`);
      `Identity::from_pem(cert + "\n" + key)`. The URL is kept without a trailing `/`.
    - `register`: the cache by `(subject, schema)`, then the POST with `basic_auth` when set. A
      send or body error is `Unreachable` (with its sources). 2xx parses `{"id"}`, else `Failed`;
      429 is `Failed`; any other 4xx is `Refused`; the rest is `Failed`. `message` is the body's
      JSON `message`, else its first 512 characters. Only a success is kept.
    - The subject is one percent-encoded path segment (everything but `A-Za-z0-9-._~`).
  - `Cargo.toml`: `reqwest`, `thiserror`; dev `rcgen`.
- [ ] **Step 4: Run them to see them pass,** then the gates.
- [ ] **Step 5: Commit.** `feat(sink-kafka): the schema registry client, a shared topic's Avro key`.

### Task 3: The sink writes Avro

**Files:** `crates/data-avalanche-sink-kafka/{Cargo.toml,src/config.rs,src/record.rs,src/sink.rs,
src/lib.rs,src/tests.rs,src/tests/avro.rs}`; `crates/data-avalanche/src/wiring.rs`;
`test-infra/{compose.yaml,kafka-tls.sh,README.md}`; `.github/workflows/ci.yml`.

**Interfaces:**
- Consumes: Task 1's resolved `encoding` and `schema_registry`; Task 2's `SchemaRegistry`,
  `RegistryConfig`, `RegistryError`, `debezium_avro_schemas(…, table_in_key)`, `AvroSchemas`'
  names, `DebeziumAvro.table_in_key`.
- Produces: `MessageEncoding`, `KafkaSinkConfig.encoding`, `MarkerRecord.encoding`; the sink's
  Avro append.

- [ ] **Step 1: Start the test registry.** Add the broker's `DOCKER` listener to `kafka-tls.sh`:
  - `DOCKER://:19094` in `listeners`;
  - `DOCKER://kafka:19094` in `advertised`;
  - `DOCKER:PLAINTEXT` in the protocol map;
  - the header comment says what it is for.

  Add `schema-registry` to `compose.yaml` after `kafka`:
  - `confluentinc/cp-schema-registry:8.4.1`, `depends_on: kafka: service_healthy`, ports
    `["58081:8081"]`;
  - `SCHEMA_REGISTRY_HOST_NAME: schema-registry`, `SCHEMA_REGISTRY_LISTENERS:
    http://0.0.0.0:8081`, `SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: PLAINTEXT://kafka:19094`;
  - the health check is the probe's (`python3 -c 'import urllib.request as u;
    u.urlopen("http://localhost:8081/subjects")'`), `start_period: 20s`, `interval: 2s`,
    `retries: 60`;
  - a comment: D-M20d.11.

  Then:
  - `README.md`'s table gains the row `schema-registry (the Kafka sink's Avro schemas) |
    confluentinc/cp-schema-registry:8.4.1 | 58081 (HTTP) | none | default`.
  - `ci.yml`'s reserved ports become `58080-58081`.
  - Run `docker compose -f test-infra/compose.yaml up -d --no-deps --wait kafka`, then the same
    for `schema-registry`. Never a full `up` from a worktree: it shares the compose project with
    the main checkout. `curl -s localhost:58081/subjects` answers a JSON list.
- [ ] **Step 2: Write the failing tests.**
  - `src/tests/avro.rs` (a child of `tests.rs`, `mod avro;`, using its helpers), under
    `require_it!()`:
    - Helpers:
      - `REGISTRY = "http://localhost:58081"` and `avro_config(prefix, RegistryConfig)`;
      - `raw(topic)`, the committed messages as bytes (`type Raw`);
      - `id_of(bytes)`, which asserts the magic byte and reads the big-endian id;
      - `get(path)` and `latest(subject)`: the registry's id and schema, through `reqwest` and
        `serde_json`, since the workspace's `reqwest` has no `json` feature;
      - `avro_ops(values)`, which decodes with `arrow-avro`'s reader and a `SchemaStore` of the
        ids the values carry.
    - `an_avro_table_s_messages_carry_the_ids_of_its_registered_schemas`: a log `[(10, [INS 1 a,
      UPD 1 c]), (20, [DEL 1])]`.
      - Four messages, the fourth a tombstone.
      - Every key framed with `<topic>-key`'s latest id, the values with `<topic>-value`'s.
      - The key's schema is `Key` in namespace `<topic>`, the value's `Envelope`.
      - The ops are `c, u, d`.
      - Then `evolve` adds `note` (`Applied`) and a log with `note` (INS 2) appends. The value's
        latest id is new, the fifth key keeps the key's id, and the ops are `c, u, d, c`.
    - `tables_sharing_a_topic_register_under_their_records_names`: template `{prefix}.all`,
      `SubjectStrategy::Record`, `items` and `other` one insert each.
      - Each message is framed with `<prefix>.public.<table>.Key`'s and `.Envelope`'s latest ids.
      - The key schema's second field is `TABLE_KEY_FIELD`.
      - The key's bytes after the id are `[2, len*2]` then the table's `<prefix>.public.<table>`.
    - `a_schema_the_registry_refuses_halts_the_table_and_writes_nothing`: first register
      `{"type":"record","name":"Envelope","namespace":"<topic>","fields":[]}` under
      `<topic>-value`. The append is `Permanent`, its reason holds
      `READER_FIELD_MISSING_DEFAULT_VALUE` and `compatibility check`. No marker, no message.
    - `a_registry_that_doesnt_answer_is_retried_and_nothing_is_written`: a closed port. The
      append is `Transient` ("doesn't answer"), with no marker and no message.
    - `a_table_s_encoding_doesn_t_change`: a JSON sink creates the table. An Avro sink on the
      same prefix fails `ensure_table` with `Permanent` ("are json", "encoding doesn't change"),
      and its append is `Permanent` too.
    - `a_keyless_avro_table_registers_its_value_schema_alone`: keyless, `[(10, [INS 1 a,
      TRUNC])]`. Two messages with no key, framed with `<topic>-value`'s id. `<topic>-key`'s
      lookup answers `error_code` 40401. The ops are `c, t`.
  - `record.rs`: the existing tests pass `"json"` to `MarkerRecord::new`.
  - `wiring.rs`: `an_avro_kafka_sink_takes_its_registry`. Without `encoding` it is
    `MessageEncoding::Json`. With `encoding: avro` and `schema_registry: {url:
    "https://sr:8081", user: sr, password: srpw, subject_strategy: topic_record}` it is
    `Avro(r)`, with the URL, `BasicAuth` `sr`/`srpw`, `Tls::default()` and `TopicRecord`. The
    factory builds the writer and the reader.
- [ ] **Step 3: Run them to see them fail.** `cargo test -p data-avalanche-sink-kafka`: no
  `MessageEncoding`.
- [ ] **Step 4: Implement.**
  - `config.rs`: `MessageEncoding` and `KafkaSinkConfig.encoding` (Global Constraints).
  - `record.rs`: `encoding` in the record and in `new`; the module doc names it.
  - `sink.rs`:
    - `KafkaSink.registry: Result<Option<SchemaRegistry>, RegistryError>`, built in `build` for an
      Avro writer only.
    - `ensure_table`'s new record takes `self.config.encoding.name()`.
    - `check_record` also refuses another encoding. The text names the record's encoding and the
      config's ("its messages in topic … are json, and sink.kafka.encoding is avro: a table's
      encoding doesn't change, since its consumers read one format (set sink.kafka.encoding back,
      or write to another sink.prefix or topic)").
    - A new `messages(&self, log, topic)` makes the append's messages.
      - JSON is `debezium_json` as before.
      - Avro: the registry (an `Err` is `Permanent`); `debezium_avro_schemas(log, source,
        shares_topics())`; the key's subject (when a key schema exists) and the value's, through
        `strategy().subject(topic, name, key)`, each `register`ed; then `debezium_avro` with the
        ids and `table_in_key`.
      - A codec error is `Permanent`, a registry error `registry_error(table, &e)` (Global
        Constraints, with the 409 hint).
    - `append` calls `messages` where it called `debezium_json`, before the size check and the
      transaction.
  - `lib.rs`: export `MessageEncoding` and `registry.rs`'s names.
  - `Cargo.toml`: dev `arrow-avro`.
  - `wiring.rs`: `kafka_config` sets `out.encoding`. `json` gives `Json`; `avro` with a registry
    gives `Avro(registry_config(r))`; `avro` without one is an `Err` naming the pipeline (V-156
    makes it unreachable). `registry_config` maps the URL, the credentials into `BasicAuth`, the
    PEMs' texts into `Tls`, and the strategy.
- [ ] **Step 5: Run them to see them pass:** `DATA_AVALANCHE_IT=1 cargo test -p
  data-avalanche-sink-kafka` (M20c's tests too, on the broker with its new listener), then the
  gates.
- [ ] **Step 6: Commit.** `feat(sink-kafka): Avro messages through the schema registry`.

## After the last task

Pause (CLAUDE.md). The whole-branch review starts when Oleksii asks. Then push and open the PR
`1.4.0 M20d: the schema registry and Avro for the Kafka sink`. After the merge, the gap PR records
the registry and Avro (the K-P6 pitfall handled), M20e–g's new names, and Q-SS-5's batch messages
kept in the backlog. It also recreates the test broker from the main checkout, which then has the
listener.

## Deviations during execution

- **Task 1** (`78a8b8a`, review fixes `77c78f7`, `37a4d98`).
  - The review added what the plan's field docs lacked: the `topic` and `prefix` rows' Avro notes (S-M20d.1, S-M20d.2), and the `url` row in S-M20d.1's words.
  - V-157 checks the URL as written: surrounding whitespace is refused, not trimmed.
  - V-157's two TLS checks report both problems. V-160 is silent when V-156 already reports a missing registry. V-159 points at the id's line when the prefix is the id.
  - Two items aren't as planned:
    - The generated configuration page links V-157 from no key row: the generator's `named_paths` reads only a rule's leading key, so a comma-listed field text (V-157's, as V-151's) matches none. The generator is unchanged.
    - V-063 can't be tested on a registry block under `encoding: json`: V-156 refuses the block in Phase 1, before substitution. It is tested under Avro, and V-156 under json.
  - The workspace tests: 2,186 passed.
- **Task 2** (`a51f538`, review fixes `02ec4d9`, `4bc34dd`).
  - A 3xx answer is `Refused`, not `Failed` as the brief's "the rest is `Failed`" had it. Redirects aren't followed, so a retry can't succeed. The error names the redirect's target, without userinfo (`shown_location`), and says to set `schema_registry.url` to the registry's own address.
  - The client refuses half a client pair (`tls.cert` without `tls.key`, or the reverse) as `Client`. The config's load refuses it first (V-157), so this is a second line.
  - The registry's `message` is capped at 512 characters, whether it comes from the JSON body or the text. `Unreachable`'s detail drops reqwest's copy of the URL (`without_url`).
  - `fake_http` answers a malformed request with 400 instead of panicking, and gives each connection a 10 s read timeout.
  - The workspace tests: 2,196 passed.
- **Task 3** (`b9435dc`, review fixes `f21df52`).
  - Two broken invariants halt the table (`Permanent`) instead of panicking: an Avro writer without a registry client, and a key schema without a name.
  - The review added two broker tests: `a_registry_client_that_cant_be_built_halts_the_table` (D-M20d.10's `Client` route) and `a_registry_s_server_error_is_retried` (a 5xx is `Transient`, through `fake_http`). Both assert no marker and no message.
  - The wiring's PEM reading is one private fn, shared by the broker's TLS and the registry's.
  - The workspace tests: 2,205 passed. The broker run (`DATA_AVALANCHE_IT=1`): 57 lib tests and the property.
- **The whole-branch review** (four fix waves; `4a3aedf`, `3ba0d5a`, `715441a`, `e6fccdd`, `04a09d3`, `6d5004b`).
  - V-159 waits for a templated `sink.prefix` or `id`: an explicit prefix not yet known never falls back to the id, so a `${VAR}` prefix is judged once resolved, not refused in the structural pass.
  - Diagnostics show a templated value as its `${VAR}` text (Configuration §11.1), in V-159 and V-160 and, found by an audit of V-142–V-160, in V-143, V-147, V-149, V-153, V-154 and V-155. V-147 and V-153–V-155 came with M20c. V-153 gives a fixed reason for a templated topic, since its detailed reason quoted the resolved text.
  - V-155 (M20c's) leaves out a pipeline whose prefix, markers topic or prefix-less id isn't known yet in the structural pass, as V-159 does. It used to refuse a valid templated config there.
  - The registry client refuses a URL that doesn't parse, or a scheme other than http and https, as `Client` (the table halts) instead of retrying it. A redirect's target is shown as its scheme, host, port and path only.
  - The rules page links a rule whose field text lists keys (`a, b, …`) from its leading key: V-065, V-125, V-149, V-151, V-157 and V-159 gained links. A field text's other keys still aren't linked (a generator limit, for the gap tracker).
  - Kept as they are: the registry calls hold the writer's state lock, as the Kafka calls already do (for M20g's docs); V-155's message can show the other pipeline's literal topic, which equals the hidden value (config text, and a collision means they're equal).
  - The workspace tests: 2,217 passed. The broker run (`DATA_AVALANCHE_IT=1`): 58 lib tests and the property. The docs site: 33 pages.
