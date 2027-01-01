---
title: Limitations
description: What data-avalanche doesn't do, per sink and per source, and the bounds it holds to.
sidebar:
  order: 2
---

What data-avalanche doesn't do, gathered in one place. Each line links the page that says more.

## Not built

- **Apache Iceberg** is designed but ships in v2. A pipeline with `sink.type: iceberg` validates,
  and is refused at start while the other pipelines run
  ([its keys](/data-avalanche/reference/configuration/#pipelinesnamesinkiceberg-v2)).

## Across tables

- **No atomicity across tables.** Each table commits on its own: a Delta commit, a marker and its
  files, or a Kafka transaction per table. A source transaction that wrote two tables may be seen
  in one before the other
  ([what a reader can rely on](/data-avalanche/architecture/delivery/#what-a-reader-can-rely-on)).

## Per sink

What each sink takes. A config that asks for more is refused
([V-089](/data-avalanche/reference/validation-rules/#v-089) for the write mode,
[V-086](/data-avalanche/reference/validation-rules/#v-086) for partitioning), and a pipeline's start
checks its sink again.

| | Delta Lake (`delta`) | Change files (`object_store`) | Kafka (`kafka`) |
|---|---|---|---|
| `sink.write_mode` | `mirror`, `changelog` | `changelog` only | `mirror`, `changelog` |
| Schema change applied in place | add a column | add a column | add a column |
| `tables.partitioning` | `identity` only | none | none |

- **Other schema changes** aren't applied as such: a dropped column is kept (Delta) or
  missing from later changes (files, Kafka), a rename adds the new name, and a type change halts
  the table ([schema changes](/data-avalanche/architecture/schema-changes/#what-the-delta-table-does)).
- **A Kafka mirror can't take a TRUNCATE.** Kafka can't empty a topic: the table halts
  `SINK_REJECTED`, and a snapshot job with `"truncate": true` is refused
  ([mirror mode](/data-avalanche/configuration/kafka/#mirror-mode-upsert-topics)).
- **A table keeps its write mode.** A pipeline whose `write_mode` differs from its table's halts
  that table ([changelog mode](/data-avalanche/configuration/sink/#changelog-mode)).

## Per source

PostgreSQL, MySQL and MariaDB copy a table's rows in keyset chunks: beside the stream, or alone
under a `dump_*` snapshot mode, which streams nothing after the copy. The Kafka source differs:

- **Its snapshot is a replay.** It has no table to copy: a snapshot reads the topic again from
  its earliest retained message, so the copy holds what the topic still holds
  ([snapshots](/data-avalanche/configuration/kafka-source/#snapshots)).
- **No `toast_strategy: re_query`.** It can't read rows back by key, so the setting is refused
  ([V-168](/data-avalanche/reference/validation-rules/#v-168)). A value Debezium left out
  (`__debezium_unavailable_value`) keeps the table's earlier value, in every form Debezium gives
  it ([what the topics hold](/data-avalanche/configuration/kafka-source/#what-the-topics-hold)).
- **Debezium itself sends NULL** for some large (TOAST) values that a PostgreSQL update didn't
  change: an array of `smallint`, `numeric`, `real`, `double precision`, `boolean`, `time` or a
  timestamp, and a `varbit`. Nothing tells it
  from a real NULL, so the table's value becomes NULL (from Protobuf, which can't say a list is
  null, an array becomes an empty one). The same goes for a `bytea` under the connector's
  `binary.handling.mode: base64` or `base64-url-safe`, and for a `bytea[]` under those or `hex`.
  `REPLICA IDENTITY FULL` on the upstream table avoids it.

PostgreSQL, MySQL and MariaDB resolve their tables when the pipeline starts:

- **A table created after the start is read from the next start.** Restart the pipeline
  (`POST /v1/pipelines/<id>/restart`) once the table exists. Under `snapshots.mode: never`, the
  default, the table is only streamed: rows written before the point the stream resumes from may
  not be read. The start that takes it warns and records a `table.gap` event, so ask for a
  [snapshot job](/data-avalanche/architecture/snapshots/#snapshot-jobs) for the table. The
  pipeline doesn't look for new tables by itself: online schema-change tools (gh-ost,
  pt-online-schema-change) create short-lived tables such as `_orders_new`, which a pattern like
  `public.*` would take as soon as they appeared, each with a target of its own.

They also refuse what they can't read whole:

- **A PostgreSQL database must be `UTF8`.** The start refuses any other encoding
  ([PostgreSQL](/data-avalanche/configuration/sources/#postgresql)).
- **`UNLOGGED` tables aren't replicated**: PostgreSQL doesn't publish them. A pattern skips one
  with a warning; one named in `tables.include` halts `TABLE_NOT_REPLICABLE`.
- **A row filter or a column list halts the table.** Under `slot_management: require_existing`, or
  a publication `FOR ALL TABLES`, a tracked table published with either (PostgreSQL 15 and later)
  halts `TABLE_NOT_REPLICABLE`: the changes the filter drops never reach the stream
  ([what the publication publishes](/data-avalanche/configuration/sources/#postgresql)).
- **MySQL and MariaDB read the UTF-8 family, `latin1` and `binary`.** A character column in any
  other character set halts its table `SCHEMA_MISMATCH`
  ([type mapping](/data-avalanche/reference/type-mapping/#mysql-and-mariadb)).
- **A MySQL or MariaDB position past 4 GiB in one binlog file can't be resumed from without
  GTIDs** (`replication_type: binlog`). Only a transaction that large makes one
  ([MySQL](/data-avalanche/configuration/sources/#mysql)).
- **No two-phase XA.** An `XA PREPARE` that holds rows of tracked tables stops the pipeline: the
  rows can still roll back after they are logged
  ([the binlog stops that carry no code](/data-avalanche/runbooks/halted-table/#the-binlog-stops-that-carry-no-code)).

A copy of a PostgreSQL table that is changed meanwhile has two rare gaps:

- **With grants on a table's columns only**, a table altered during its copy can lose rows, or get a
  wrong value. Grant `SELECT` on the table
  ([source privileges](/data-avalanche/runbooks/source-privileges/)).
- **A row whose key changes during the copy**, by an update that leaves a large value out, can be left
  with NULL for that value or, rarely, with another row's. `REPLICA IDENTITY FULL` on the table avoids it
  ([large values](/data-avalanche/configuration/sources/#postgresql)).

## Tables without a key

- **Mirror mode doesn't track them.** On PostgreSQL, MySQL and MariaDB a pattern skips such a
  table, and one named in `tables.include` halts `NO_IDENTIFIER`. A Kafka source's table halts
  `NO_IDENTIFIER` when its messages' key has no fields
  ([keys](/data-avalanche/configuration/kafka-source/#keys)). A `tables.primary_key` entry gives
  either a key.
- **Changelog mode logs them from the stream on.** The existing rows aren't copied: a snapshot
  can't line a copied row up with the stream without a key. On PostgreSQL the table needs
  `REPLICA IDENTITY FULL` (or `USING INDEX`)
  ([tables without a primary key](/data-avalanche/configuration/sink/#tables-without-a-primary-key)).
- **The Kafka sink can't write one to a compacted topic**, which refuses a message without a key:
  the table halts `SINK_REJECTED`
  ([change events](/data-avalanche/configuration/kafka/#change-events)).

## Maintenance

- **OPTIMIZE and VACUUM are left to you**, with your Delta engine (Spark, Databricks, Trino,
  delta-rs tooling). data-avalanche writes Delta checkpoints and cleans up the expired
  transaction log, nothing more ([Delta settings](/data-avalanche/configuration/sink/#delta-settings)).
- **Change files are never compacted or expired.** That's a bucket lifecycle rule or a job of
  yours ([the object-store sink](/data-avalanche/configuration/sink/#the-object-store-sink)).

## Security

- **No Kerberos (GSSAPI) or OAUTHBEARER for Kafka**, AWS MSK's IAM sign-in among them. SASL is
  `plain`, `scram-sha-256` or `scram-sha-512`, and `properties` can't set another SASL key
  ([brokers and security](/data-avalanche/configuration/kafka/#brokers-and-security)).

## Limits

The fixed bounds (connections, request bodies, the live stream, the schema registry, the type
grammar) and what happens past each are in the [limits reference](/data-avalanche/reference/limits/).
