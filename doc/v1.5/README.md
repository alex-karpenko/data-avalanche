---
updated: 2026-12-27
domain: Architecture
tags: [v1.5, implementation-plan, index, kafka-source, debezium, console, docs]
resolves: []
---

# v1.5 planning artifacts

This folder holds the plans for building 1.5.0. 1.5.0 is a minor release: the Kafka source,
reading Debezium's (or our own) change topics into any sink, the console's facts about each
pipeline's sink beside its source, and an audit of the user-facing documentation. The research behind the source is
`doc/research/Sources_and_Sinks_Expansion.md` (§7 the Kafka source, §11 the probes, §12 the
rollout); its decisions are Q-SS-1…11 (Oleksii, 2026-12-13). The console milestone (DA-API-25) and
the documentation audit (DA-OPS-16) are Oleksii's requests of 2026-12-25. The backlog is the gap tracker's §108. When a plan and a spec
disagree, the spec wins: stop and raise it.

The plans follow `doc/v1.0/README.md`. How they are written and run, the test gates, the release
checklist (its docs-consistency and Dependabot steps included) and the commit conventions all
apply unchanged. 1.5.0 is one release built as several milestones, each on its own branch with
its own PR, and nothing is tagged until the last one merges.

## Index

| File | What it is | Status |
|---|---|---|
| [`../research/Sources_and_Sinks_Expansion.md`](../research/Sources_and_Sinks_Expansion.md) | New sinks and sources, the changelog path, the serialization layer, the probes, the rollout | Done 2026-12-13 (#67); Q-SS-1…11 decided. 1.3.0 and 1.4.0 built its sinks (`doc/v1.3/`, `doc/v1.4/`); §7 is this release's |
| [`M21a-source-capabilities.md`](M21a-source-capabilities.md) | M21a: `SourceCapabilities`, and a log source's snapshot replayed in its stream (DA-SRC-42; D-M21a.2, the rewind) | Merged 2026-12-26 (#122) |
| [`M21b-kafka-consumer.md`](M21b-kafka-consumer.md) | M21b: the Kafka source up to the decoder: `source.type: kafka`, the consumer, `SourcePosition::Kafka` with fingerprints, the start's checks, the replay, partitions added, `SourceDetail::Kafka`; the start refused until M21c (DA-SRC-43; D-M21b.1, D-M21b.2; probe K8) | Merged 2026-12-26 (#123); spec patches S-M21b.1–7 applied |
| [`M21c-kafka-decode.md`](M21c-kafka-decode.md) | M21c: the decoders and the registry: Debezium's envelope and upsert topics in JSON (with its schemas), Avro and Protobuf; the schema at start and its changes signalled; the replay read into the table's schema; the start lifted (DA-SRC-42, DA-SRC-43; D-M21c.1, D-M21c.12) | Merged 2026-12-27 (#125); spec patches S-M21c.1–4 applied. Gap v1 §112 |
| [`M21d-kafka-source-delivery.md`](M21d-kafka-source-delivery.md) | M21d: the Kafka source delivered: the E2E (Debezium in JSON, Avro and Protobuf into Delta; an upsert topic into the object store; the registry down and back; a denied consumer group), Debezium Connect and ACLs in test-infra, the docs site's page and runbooks; DA-SRC-44 fixed (an older writer read into the table's schema); a writer's conversion plan built once (D-M21d.1–9) | Merged 2026-12-27 (#126); spec patches S-M21d.1–3 applied (S-M21d.3 from the review). Gap v1 §113 |
| [`M21e-console-facts.md`](M21e-console-facts.md) | M21e: the console's sink and source facts: the sink's config (`sink.detail`) and live figures (`Sink::detail`, in the heartbeat), a table's facts in its sink's terms, routes that say where the data goes, the lists' sink columns; PostgreSQL's WAL status and restart LSN, MySQL's server, GTID mode and row image, the Kafka source's partitions (DA-API-25; D-M21e.1–11) | Executed 2026-12-27 (tasks 1–4) on `feat/claude/m21e-console-facts`; the whole-branch review's two fix waves recorded in it; spec patches S-M21e.1–3 applied. Gap v1 §114 |

Each plan is written, replayed in a scratch worktree and approved before it runs
(`doc/v1.0/README.md`).

## For 1.5.0

Built as six plans, each on its own branch with its own PR, then the release record. The names
are working names; each plan settles its own.

1. **M21a, `SourceCapabilities`** (DA-SRC-42). `SourceConnector` is database-shaped: a Kafka
   source has no keyset snapshot (`read_chunk`), no `fetch_rows`, no catalog and no server-side
   acknowledgment. Each source declares what it can do, as sinks do (`SinkCapabilities`), and the
   start refuses what its source can't: `re_query` where rows can't be read back. A snapshot of a
   log source is the full re-read of its topic inside the stream (Q-SS-7, D-M21a.2, D-M21a.6),
   every mode and job included.
2. **M21b, the consumer, offsets and positions** (DA-SRC-43). Probe K8 first (assign and seek,
   `OffsetOutOfRange`, a topic created again, a partition added). `rdkafka` (the sink's client,
   its settings shaped for the source in M20c, D-M20c.18), manual `assign` and `seek` with no
   consumer-group rebalancing, `read_committed`. `SourcePosition::Kafka` (per-partition offsets;
   pointwise covers, union and intersect), `SourceSeq::Kafka`, `ServerIdentity::Kafka` (cluster id,
   topic ids); a checkpoint document for the offsets. `_seq` across partitions (KS-P1): the
   Debezium `source` block's order, or a halt on a key seen in two partitions. The source's
   `SourceDetail::Kafka` for the console (per-partition position, high watermark and lag; the
   last stable offset), read at each heartbeat like PostgreSQL's and MySQL's.
3. **M21c, the decode and the registry.** Debezium's envelope (JSON, Avro, Protobuf) and the
   `upsert` envelope into `CdcEvent`: the inverse of `Type_Mapping.md`'s Hop 3c (KS-P4), the
   codec's golden files read back. Schemas from the registry (the sink's client, M20d) or the
   JSON message's own; no declared columns (D-M21c.1); schemaless inference refused (KS-P3); the
   key from the registry or `tables.primary_key` (KS-P5). A message whose writer's columns
   differ from the stream's is a schema signal.
4. **M21d, delivery of the source.** E2E Debezium → Delta (and → object store), the compose's
   Debezium Connect for the tests, the CI legs, the docs site's Kafka source page, the upgrade
   runbook.
5. **M21e, the console's sink and source facts** (DA-API-25; Oleksii, 2026-12-25: one milestone,
   last, so that it reads M21b's `SourceDetail::Kafka`; the config facts plus a light live
   status). The pipeline's and table's pages show today only the source's side: the route
   `→ Kafka <prefix>`, no sink panel, and a Kafka or object-store table's header only its topic or
   folder and its marker's sequence named "version".
   - **The sink's config** (`/v1/pipelines/{id}`'s `sink.detail`, no secret in it), a **Sink**
     panel beside the Source panel:
     - Delta: the tables' root, the write mode, the partitioning, the checkpoint interval;
     - object store: the location, encoding, compression, envelope, the layout
       (`dt=<day>/part-…`), the marker's path;
     - Kafka: the brokers, the security protocol and SASL mechanism (never a user or password),
       the topic template, the markers topic, encoding, envelope, compression, tombstones, the
       partitions and replication factor of created topics, the registry's URL (credentials
       stripped, as the sink's `shown_location` does) and subject strategy, the
       `transactional.id`;
     - every sink: where the pipeline's state lives (`state.bucket` and prefix).
   - **The sink's live status**, a `SinkDetail` in the heartbeat beside `SourceDetail`: the last
     commit or append and its sequence; Kafka's transactions committed and aborted, its last
     fence or error, the registry reached or not; the object store's last file.
   - **A table's sink facts**, read on request as `TableFacts` are now (D-M20g.8's "console page
     of topic facts"): Kafka's topic, its partitions, end offsets and message count,
     `cleanup.policy`, the registry's subject and latest version; the object store's folder, last
     file, and the day's files and bytes; "version" in each sink's words.
   - **The route and the lists:** the header's route says where the data goes (`→ Kafka
     kafka:9092 {prefix}.{schema}.{table}`, `→ s3://lake/shop (parquet)`); the pipelines list and
     a pipeline's tables list gain a sink column.
   - **The source's facts reviewed:** PostgreSQL's slot `wal_status` (red when `lost`, orange when
     `unreserved`) and `restart_lsn`, already in the API, not shown; MySQL and MariaDB: the GTID
     mode and dialect, `binlog_row_image`, the server id; the Kafka source (M21b): its brokers and
     topics, each partition's position, high watermark and lag, a last-stable-offset stall, the
     consumer group when offsets are committed, the registry.
   - `openapi.json`, `doc/research/Admin_Console.md` (§4 and its mockups 06 and 07) and the docs
     site's console page.
6. **M21f, the user-facing documentation audited and fixed** (DA-OPS-16; Oleksii, 2026-12-25: a
   deep gap analysis of correctness, completeness and coverage, the last milestone, so it covers
   the Kafka source and the console as built). The docs grew a page or a section per milestone;
   nothing has checked them whole against what the product does.
   - **What is audited:** `README.md`, the docs site (`docs/`: getting started, architecture,
     configuration, deployment, runbooks, reference), the Helm chart's `README.md` and
     `values.yaml` comments, the console's help texts, and the generated reference pages (config
     keys, V-rules, the API) for what their sources' doc comments leave out.
   - **Against what:** the code and the specs as they are: every config key and its default, every
     V-rule, every halt code and its way out, every API route and error, every metric and event,
     the type mapping per source and sink (Hop 1 to Hop 3c), each sink's and source's capabilities
     and refusals, the supported servers and versions (and what the CI runs), the privileges and
     server settings each source needs, the behaviour under failure (failover, fencing, replays,
     retention lost, a truncate, a schema change per sink), the delivery guarantees each sink
     gives and what a reader must do, the limits (sizes, timeouts, memory) and the upgrade and
     rollback rules.
   - **Three questions per fact:** is it right (correctness), is it said where a user looks
     (completeness), and is every feature, requirement, restriction and behaviour documented
     somewhere (coverage). Seen at a glance, to confirm: no page of limitations, no type-mapping
     reference for users, no list of supported versions, no metric or halt-code reference of its
     own.
   - **The output:** a coverage matrix (each fact, where it is documented, the verdict) in the
     plan, then the fixes: pages corrected, sections and pages added, and what can be generated
     generated (`cargo xtask docs`) so it can't drift again; each fix checked against the code or
     a run, not against another doc.
7. **The release** (`v1.5.0-release.md`), by `doc/v1.0/README.md`'s checklist: the dependency
   refresh (Rust 1.101 once its image is published, §108), the holds re-checked, the Dependabot
   triage, the docs-consistency check, the verification, the bump and the tag.

Carried, not planned:
- **DA-SINK-22** (a changelog append halts when the Delta log no longer holds its marker) waits
  for delta-rs to write the `domainMetadata` feature.
- **D-M20g.8's other items:** a cleanup of the topics a failed test leaves, the Kafka scenarios in
  the cloud and k3s jobs, a test of the image's `--no-default-features` build.
- **S-M20g.1's pause step** (a shared topic's way out pauses the pipeline first): a spec wording
  to propose separately.
- **Probe K10** (MSK IAM, Event Hubs transactions) needs the clouds; not in 1.5.0.
