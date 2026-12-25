---
updated: 2026-12-25
domain: Architecture
tags: [v1.4, implementation-plan, index, changelog, kafka, debezium]
resolves: []
---

# v1.4 planning artifacts

This folder holds the plans for building 1.4.0. 1.4.0 is a minor release: the Kafka sink, the
Debezium envelope beside it, and the changelog's tables without a primary key. The research
behind it is `doc/research/Sources_and_Sinks_Expansion.md` (§5 the Kafka sink, §11 the probes,
§12 the rollout); its decisions are Q-SS-1…11 (Oleksii, 2026-12-13). The backlog is the gap
tracker's §99. When a plan and a spec disagree, the spec wins: stop and raise it.

The plans follow `doc/v1.0/README.md`. How they are written and run, the test gates, the release
checklist (its docs-consistency step included) and the commit conventions all apply unchanged.
1.4.0 is one release built as several milestones, each on its own branch with its own PR, and
nothing is tagged until the last one merges.

## Index

| File | What it is | Status |
|---|---|---|
| [`../research/Sources_and_Sinks_Expansion.md`](../research/Sources_and_Sinks_Expansion.md) | New sinks and sources, the changelog path, exactly-once for append sinks, the serialization layer, the probes, the rollout | Done 2026-12-13 (#67); Q-SS-1…11 decided. 1.3.0 built its first part (`doc/v1.3/`) |
| [`M20a-keyless-tables.md`](M20a-keyless-tables.md) | Tables without a primary key in changelog mode (DA-SINK-15): logged from the stream on, never copied (D-M20a.1, Oleksii, 2026-12-23); PostgreSQL needs `REPLICA IDENTITY FULL` | **Merged** 2026-12-23 (#100; gap §100: DA-SINK-15 ✅, DA-SNAP-24 found and fixed, DA-SNAP-25 and 26 open): 3 tasks, reviewed one by one, then the whole branch. Spec patches S-M20a.1–6 approved and applied. Two came from the final review: S-M20a.5 lets a job clear a keyless table's halt without a copy, and S-M20a.6 adds `dumps.json`, so that a table switched from a dump mode is copied again or warned. Q-M20a-1 decided as recommended (keyless tables tracked automatically). The final review took four fix waves, which also cover the gap warning and a keyless table's reposition after a source change (plan, Deviations) |
| [`M20b-kafka-probes.md`](M20b-kafka-probes.md) | Probes K1–K7 and the `debezium` envelope (DA-SINK-17, DA-SINK-19) | **Merged** 2026-12-23 (#103; gap §101: DA-SINK-19 ✅, DA-SINK-17 advanced): 7 tasks; no spec patch; Q-M20b-1 decided (B): the `source` block's MySQL server id and binlog name are per-source settings, PostgreSQL's `txId` null. **Tasks 1–7 done** (2026-12-23): K1–K7 measured (transactions and fencing on Kafka 4.4.0, 3.9.2 and Redpanda; markers, timeout, size and compression; registry compatibility and Avro framing; Debezium 3.8's JSON and Avro captured as golden files, and its JDBC sink rebuilding tables from our topic), and the `debezium` envelope built in JSON and Avro, with the divergences listed in `Type_Mapping.md`'s Hop 3c asserted by name (D-M20b.3 amended). The results are in `Sources_and_Sinks_Expansion.md` §11.2 and `Type_Mapping.md`'s Hop 3c. **Whole-branch review done** (2026-12-23, one fix wave: `debezium_topic` public, probe K7's cleanup runs every step, M20c's and M20d's facts recorded). |
| [`M20c-kafka-sink.md`](M20c-kafka-sink.md) | The Kafka sink: the producer, transactions, markers and topics; `sink.type: kafka` without a bucket (DA-SINK-17, DA-DEP-7, DA-CFG-11) | **Merged** 2026-12-24 (#105; gap §102: DA-SINK-17, DA-DEP-7 and DA-CFG-11 ✅): 5 tasks, reviewed one by one, then the whole branch (three fix waves, the third from the PR's first CI run: the test broker runs as root on Linux). Spec patches S-M20c.1–9 and, from the final review, S-M20c.10–12 (V-150 refuses librdkafka's aliases and TLS-weakening keys, V-151's bound is librdkafka's, a markers topic that deletes and two tables filling one topic are refused). Found in review and fixed: a cancelled append left a stale cache and its replay wrote twice; the start-up markers read stopped at the last stable offset; a fence first seen in `ensure_table` never cleared (plan, Deviations). **Plan approved** 2026-12-24 (written 2026-12-23): 5 tasks, replayed in a scratch worktree; spec patches S-M20c.1–9 proposed; Q-M20c-1–4 decided (one transaction per table append, tombstones on, a keyless table refused on a compacted topic, TLS and SASL with a TLS test broker). Kafka joins test-infra here, not in M20f (D-M20c.12). **Revised** 2026-12-24 with Oleksii's five decisions (D-M20c.14–18): SASL over TLS with SCRAM-SHA-512 by default; a topic template, tables sharing a topic with Debezium's router key field; one markers topic per pipeline, named or by default, shared by no two pipelines on one cluster (V-155); a table's topic never moves; the client's settings shaped for the 1.5 Kafka source. V-152–V-155 added |
| [`M20d-kafka-registry.md`](M20d-kafka-registry.md) | The schema registry and Avro for the Kafka sink: `sink.kafka.encoding: avro`, the `schema_registry` block, V-156–V-160 | **Merged** 2026-12-24 (#107; gap §103: DA-CFG-12 🆕 ✅): 3 tasks, reviewed one by one, then the whole branch (four fix waves). Found in review and fixed: config diagnostics showed env-resolved values (Configuration §11.1), and V-159 and V-155 refused a templated prefix before it resolved (DA-CFG-12; V-147 and V-153–V-155 were M20c's); a registry URL that doesn't parse, half a client pair and a redirect halt the table (plan, Deviations). **Plan approved** 2026-12-24, with spec patches S-M20d.1–5 (applied): 3 tasks, replayed in a scratch worktree (V1–V8: Confluent Schema Registry 8.4.1 in test-infra, Confluent's own console consumer reads the sink's topic). Q-M20d-1–4 decided by Oleksii as recommended: Protobuf is its own milestone (M20e), no batch messages in 1.4.0, basic authentication and TLS, a table keeps its encoding |
| [`M20e-kafka-protobuf.md`](M20e-kafka-protobuf.md) | Protobuf for the Kafka sink: `sink.kafka.encoding: protobuf`, probe K12 of Confluent's `ProtobufConverter` on Debezium 3.8 (golden files), a hand-written writer, the registry's `PROTOBUF` schemas (D-M20d.1) | **Merged** 2026-12-24 (#109; gap §104, no change): 4 tasks, reviewed one by one, then the whole branch (one fix wave). The review found that a column added before the last renumbers fields like a drop, and that a null array reads as `[]`: the docs and spec patches S-M20e.6–7 (approved, applied) say both. **Plan approved** 2026-12-24, with spec patches S-M20e.1–5 (applied): 4 tasks, replayed in a scratch worktree (V1–V8; K12 captured). Four questions decided by Oleksii as recommended: nullable columns `optional`, an array holding a null halts the table, a hand-written writer, a new probe (D-M20e.1–4). Q-M20e-1 decided (A): fields numbered by position, as the converter numbers them, so a drop that shifts a field onto another type's number halts the table |
| [`M20f-kafka-upsert.md`](M20f-kafka-upsert.md) | Mirror upsert topics for the Kafka sink: `write_mode: mirror` on `kafka`, each row keyed by its identifier, its value the row as Debezium's `ExtractNewRecordState` writes it, a delete a tombstone; probe K13 (golden files in JSON, Avro and Protobuf); V-161 | **Merged** 2026-12-25 (#113; gap §106, no change): 4 tasks, reviewed one by one, then the whole branch (one fix wave). Found in review and fixed: a truncating snapshot job on a Kafka mirror table put the whole pipeline in ERROR, where the spec halts the table; `commit` copied `append`'s steps; three spec wordings proposed, not applied (plan, Deviations). **Plan approved** 2026-12-25, with spec patches S-M20f.1–7 (applied): 4 tasks, replayed in a scratch worktree (V1–V8; K13 captured). Four questions decided by Oleksii as recommended (D-M20f.1–4): Debezium's unwrapped record, a truncate halts the table, the TOAST placeholder, created topics compacted. Found in verification: a row's value has the set's own columns, not the table's, so a dropped column leaves later rows (D-M20f.5); and Debezium's JSON delete isn't a tombstone, where ours is (a new divergence) |
| [`M20g-kafka-delivery.md`](M20g-kafka-delivery.md) | Delivery for the Kafka sink: four E2E scenarios on PostgreSQL and MySQL/MariaDB, Kafka in the E2E jobs; the docs site's Kafka page; the console's words per sink and mode (DA-API-24); the API refuses a Kafka mirror's truncating job (`422`); the carry-overs (one markers read for the table page, the generator's `named_paths`) | **Merged** 2026-12-25 (#115; gap §107: DA-API-24 ✅): 6 tasks, reviewed one by one, then the whole branch (two fix waves, then a wording fix of the record). **Plan approved** 2026-12-25, with spec patches S-M20g.1–7 (applied; the three wordings of #113 among them): 6 tasks, replayed in a scratch worktree (V1–V10). Four questions decided by Oleksii as recommended (D-M20g.1–4). Found in verification: the E2E's halts and jobs are in a Kafka pipeline's explicit state; a truncate's way out keeps the marker, and the texts say to create the topic again compacted, since the producer would bring it back uncompacted |
| [`v1.4.0-release.md`](v1.4.0-release.md) | The `1.4.0` release by `doc/v1.0/README.md`'s checklist, with a new step: the open Dependabot alerts triaged at every release (Oleksii, 2026-12-25) | **Released** 2026-12-25: merged (#117), `v1.4.0` tagged on `d3081b6`, `release.yml` run 51834744256 published the images, the chart and the GitHub release (gap §108). **Executed** 2026-12-25 on its branch: the refresh (`pgwire-replication` 0.6.0, `serde-saphyr` 3.2.0; Rust held at 1.100.1, its image not yet published), 29 of 35 Dependabot alerts fixed (6 left, the prototypes', with reasons), the verification (E2E 83/83 on PostgreSQL 19 and MySQL 9.7, bench and chaos on both, `cloud.yml` and the `release.yml` dry run green), the docs, the bump. **Plan approved** 2026-12-25 (Q-1.4.0-1–3 as recommended: `pgwire-replication` 0.6.0, the docs site's `svgo` override, bench and chaos on both sources): the refresh measured (`pgwire-replication` 0.6.0, Rust 1.101.0 if its image is out, 35 Dependabot alerts: 20 closed by moves, 9 by the override, 6 left open with reasons) |

The file names are working names; each plan settles its own. M20d split Protobuf off as M20e
(D-M20d.1), so mirror upsert topics became M20f and delivery M20g; the merged M20c plan and the
tracker's §102 still call them M20e and M20f.

## For 1.4.0

Built as seven plans, each on its own branch with its own PR, then the release record:

1. **M20a, tables without a primary key in changelog mode** (DA-SINK-15, deferred from M19a by
   Q-M19a-1, Oleksii, 2026-12-14). Every append sink gains them, so they come first. More than
   lifting one check (`doc/v1.3/M19a-changelog-core.md`, Q-M19a-1):
   - `TableSchema::new` refuses an empty identifier (`HaltReason::NoIdentifier`), and the buffers
     and the guard assume a key;
   - the incremental snapshot chunks by keyset, so a keyless table needs another chunking or a
     whole-table read;
   - on PostgreSQL an UPDATE or DELETE of a published table without a replica identity fails at
     the source: `REPLICA IDENTITY FULL`, a preflight check and a doc.
   Mirror mode is out of scope: a mirror merges by key.
2. **M20b, the Kafka probes and the Debezium envelope** (DA-SINK-17, DA-SINK-19).
   - Probes K1–K7 (research §11) in `prototypes/stream-capability/`: transactional produce and
     `read_committed`, zombie fencing (Kafka 3.9 and 4.x, KRaft only, Q-SS-11), markers in a
     compacted topic, the transaction timeout and LSO stalls, message size, the schema registry,
     Debezium parity. Kafka, a registry and Debezium join the probes' compose.
   - The `debezium` envelope in `data-avalanche-codec`, with K7's golden tests against real
     Debezium 3.x for PostgreSQL and MySQL, JSON and Avro (Q-SS-3; moved from M19d, Oleksii,
     2026-12-18). Its `source` block's facts the log doesn't carry (the topic prefix, the claimed
     Debezium version, MySQL's server id and binlog base name) are per-source settings,
     `DebeziumSource` (Q-M20b-1, decided B); PostgreSQL's `txId` is null.
3. **M20c, the Kafka sink** (DA-SINK-17, DA-DEP-7, the rest of DA-CFG-11).
   - `sink.type: kafka`, `rdkafka` behind a Cargo feature (Q-SS-2).
   - One transactional producer per pipeline; each flush one transaction, its markers in the
     same transaction; `init_transactions` fences a zombie.
   - Topics created or checked; `state.bucket` for a sink without a bucket (a new V-rule).
   - librdkafka built statically into the image and CI; OpenSSL beside rustls in `cargo audit`.
   - From M20b (probe README; `Sources_and_Sinks_Expansion.md` §5, §11.2; `Type_Mapping.md`
     Hop 3c, "For the sink that produces them"):
     - a fenced commit is a fatal `Fenced`, and a late send's delivery error
       `InvalidProducerEpoch` is fencing too: both map to `CommitOutcome::Fenced` (K2);
     - the message count isn't the log's event count: an update that changes the key is a `d`
       and a `c` (with the old key's tombstone between them when tombstones are on, three
       messages), and each delete of a keyed table adds a tombstone when they're on;
     - the envelope writes no Debezium headers (`KafkaMessage` has none);
     - the tombstone default is M20c's to decide: Debezium's JDBC sink failed on MySQL with our
       tombstones and rebuilt PostgreSQL (K7, D-M20b.7);
     - a truncate's message and a keyless table's events have a null key, which Kafka refuses on
       a compacted topic (Kafka's documented rule, not measured);
     - in Avro the topic prefix (`DebeziumSource.name`), schema, table and columns must be Avro
       names, so a prefix defaulted to a pipeline id with `-` or a leading digit (V-055 allows
       both) would be refused;
     - the topic is the codec's `debezium_topic`; `DebeziumSource.version` claims
       `"3.8.0.Final"`, the release the envelope is checked against (a recommendation).
4. **M20d, the schema registry and Avro.** Confluent framing, subject strategies,
   compatibility failures halting the table. From M20b: the subjects are `debezium_topic`'s
   `<topic>-key` and `<topic>-value`; Avro needs the topic prefix, schema, table and columns to
   be Avro names (`debezium_avro_schemas` refuses others; Hop 3c); K6's BACKWARD answers.
   Parquet is refused on Kafka; JSON lines and JSON arrays as batch messages stay out of 1.4.0
   (D-M20d.2; Q-SS-5 allowed them as an opt-in).
5. **M20e, Protobuf** (D-M20d.1). `sink.kafka.encoding: protobuf`: a probe of what Debezium writes
   through Confluent's `ProtobufConverter` (golden files, as K7 did for Avro), the encoder, the
   registry's framing with message indexes, and the `schema_registry` block M20d built.
6. **M20f, mirror upsert topics.** `write_mode: mirror` on Kafka: the key is the primary key, the
   value the row, a delete a tombstone.
7. **M20g, delivery** (DA-API-24).
   - E2E for the sink on PostgreSQL and MySQL, the CI legs (Kafka joined `test-infra/compose.yaml`
     in M20c, D-M20c.12).
   - The docs: the sink's page, "consumers read `read_committed`", the Debezium compatibility table.
   - The console's text per sink (DA-API-24, Q-M19g-1): "not in Delta yet", "Delta's unknown",
     the halts' fixes, the copy dialog, the Tables footnote and the "Costly MERGE" chip, for the
     object-store sink and Kafka.
   - From M20c (the plan's Review Focus and Deviations):
     - the docs say: consumers read `read_committed`; `tombstones: false` for Debezium's JDBC
       sink (K7); a changed `markers_topic` or `sink.prefix` is a new, empty markers topic, so
       the events since the checkpoint are written twice: move either only with a re-seed; two
       pipelines on one cluster whose `brokers` share no broker can't be refused by V-155: give
       them their own markers topics, since a shared one slows each one's start-up read;
     - a reader (the API's table page) reads the markers topic afresh at every call, twice per
       table page (the API caches the result): one shared read is M20g's;
     - a shared topic (a template without `{schema}` or `{table}`) needs a record-name subject
       strategy in M20d's registry, and the Avro writer has no `__dbz__physicalTableIdentifier`
       yet (D-M20c.15; both done in M20d); mirror (M20f) is refused at start by the capability
       check (D-M20c.9).
   - From M20d: the docs say to restart the pipelines after moving or replacing a schema
     registry (its ids are kept per process), and the subject strategies on the sink's page;
     the registry calls hold the writer's state lock while they run (up to 30 s each, as the
     Kafka calls do), so the flush waits behind a registry that doesn't answer, then is retried
     (the API's table page has a reader of its own, without that lock: D-M20g.7);
     the generated configuration page links a rule whose field text lists keys from its leading
     key only (V-065's `source` isn't linked; V-125's text was rewritten with `/` in #110, gap
     §105): `xtask/src/rules.rs`'s `named_paths`.
8. **The release** (`v1.4.0-release.md`), by `doc/v1.0/README.md`'s checklist:
   - the dependency refresh, the holds re-checked (RustFS 1.0.7 among them, §99);
   - the docs-consistency check: `README.md`, `CLAUDE.md`, the docs site, the `doc/` indexes;
   - the open Dependabot alerts triaged, a step every release now takes (Oleksii, 2026-12-25);
   - the verification, the bump and the tag.

Not in 1.4.0: DA-SINK-22 (a changelog append halts when the Delta log no longer holds its
marker) waits for delta-rs to write the `domainMetadata` feature. The Kafka source is 1.5.0's
(research §12: M21a–d).

## For the 1.4.0 release notes

Collected at the release (`v1.4.0-release.md`, R-1.4.0.7):

- **The Kafka sink** (M20b–M20g): `sink.type: kafka` writes each table's changes to a Kafka topic
  (one per table, or a topic template that tables share), each table's append in one Kafka
  transaction with its marker, so a consumer reading `read_committed` sees each change once. The
  messages are Debezium's envelope in JSON, Avro or Protobuf (`sink.kafka.encoding`; Avro and
  Protobuf through a schema registry, `schema_registry`); with `write_mode: mirror` the topic is an
  upsert topic instead, each row keyed by its identifier and a delete a tombstone. TLS and SASL
  (SCRAM-SHA-512 by default). The docs site's
  [Kafka page](https://alex-karpenko.github.io/data-avalanche/configuration/kafka/) says what a
  consumer must do (`read_committed`; `tombstones: false` for Debezium's JDBC sink) and where the
  messages differ from Debezium's.
- **Tables without a primary key in changelog mode** (M20a): tracked from the stream on, never
  copied; on PostgreSQL with `REPLICA IDENTITY FULL` (or `USING INDEX`).
- **The console and the API** (M20g): each sink's tables in its own words; a Kafka mirror
  pipeline is offered no truncate, and the API refuses one (`422`).
- **Upgrading from 1.3** (`runbooks/upgrade.md`, "From 1.3 to 1.4"): a rolling restart. Keyless
  tables and `dumps.json` as the runbook says; add a Kafka pipeline once every node runs 1.4, and
  remove it before going back to 1.3.
- **Dependencies:** `pgwire-replication` 0.6.0 and the rest at their newest; Rust stays at 1.100.1
  until its image is published (`v1.4.0-release.md`, §1). Of the 35 open Dependabot alerts, the
  29 in the docs site and the prototypes are fixed; the 6 left are the prototypes', which never
  ship.
