---
title: The Kafka source
description: Change topics as tables, Debezium's or a Kafka sink's, in JSON, Avro or Protobuf; the topics and their schemas, keys, snapshots, positions, and what halts and how to recover.
sidebar:
  order: 7
---

`source.type: kafka` (from 1.5) reads change topics, each topic a table, into any sink, Kafka
included: the topics Debezium writes from a database data-avalanche has no source for, or another
pipeline's [Kafka sink](/data-avalanche/configuration/kafka/). Into a
[Kafka sink](#into-a-kafka-sink), give the sink a `prefix` of its own.
The source reads with `isolation.level=read_committed`, assigns its partitions itself (it never
joins a consumer group's rebalancing: the pipeline's lease decides where it runs), and resumes from
offsets the pipeline's own state keeps. Into a Delta mirror each change lands once: the offsets are
exact positions and the MERGE replays idempotently.

The source is in the image's `kafka` feature, as the sink is; a binary built without it refuses a
Kafka source at start.

```yaml
config_version: 1
globals:
  cloud: aws
  state:
    bucket: example-cdc-state
pipelines:
  billing:
    id: billing
    source:
      type: kafka
      kafka:
        brokers: ["kafka-1.example.internal:9093", "kafka-2.example.internal:9093"]
        sasl:
          user: cdc
          password: ${KAFKA_PASSWORD}
        prefix: billing
        encoding: avro
        schema_registry:
          url: https://schema-registry.example.internal:8081
    tables:
      include: [public.invoices, public.payments]
      snapshots:
        mode: initial
    sink:
      type: delta
      bucket: example-lake
      prefix: billing
```

This pipeline reads `billing.public.invoices` and `billing.public.payments`, which a Debezium
connector with `topic.prefix: billing` and Confluent's `AvroConverter` writes, over SASL_SSL with
SCRAM-SHA-512 (the defaults), and mirrors them into Delta tables. A Kafka source has no `host`,
`port`, `db` or database credentials (V-162). Every key is in the
[configuration reference](/data-avalanche/reference/configuration/#pipelinesnamesourcekafka).

## Brokers and security

`brokers`, `security_protocol`, `sasl` and `tls` are the sink's: `plaintext`, `ssl`,
`sasl_plaintext` or `sasl_ssl` (the default), SASL `plain`, `scram-sha-256` or `scram-sha-512`,
and PEM material for TLS. The source's user needs `Describe` and `Read` on its topics, and
`DescribeConfigs` helps: the source reads each topic's `cleanup.policy` with it, and without it a
fingerprint that doesn't match on a compacted topic can't be told from compaction
([below](#positions-retention-and-recovery)); the start only warns. The
consumer group (`group_id`, by default `data-avalanche.<id>`) is only where the source commits
its durable offsets so that lag tools see its progress (`commit_offsets`, on by default): the
reads never need it. A broker that denies the group logs a warning at each commit and reads on.

## Topics and tables

A topic is a table when its name fills `topic`, a template of `{prefix}`, `{schema}` and
`{table}`, by default `{prefix}.{schema}.{table}`, Debezium's topic names; `prefix` is the
connector's `topic.prefix`, or the sink's `sink.prefix`. `tables.include` and `exclude` select
topics by the `schema.table` they name: Debezium's MySQL and MariaDB topics name the database
where the template says `{schema}`. A topic with `_data_avalanche_` in its name, a Kafka sink's
markers topic, is never a table.

- **A topic created after the start** is found at a `heartbeat` (60 s), once it holds a message
  with a value (or, in Avro and Protobuf, its schema is registered), and read without a restart:
  the pipeline makes what it read durable and runs its start again, a pause of seconds for its
  other tables. The tables it already had go on from where they were and aren't copied again,
  under `always` and `dump_always` too (a copy that was running resumes). A pattern no topic fills
  yet still warns at the start (`tables.include … matches no topic`). A paused pipeline looks once
  it is resumed; a `dumped` one doesn't look. With `avro` or `protobuf`, each heartbeat asks the
  registry about every selected topic that has neither such a message nor a registered schema yet.
- **Partitions added** to a topic are found at each `heartbeat` (60 s) and read from their start.
- **A topic deleted** is the table dropped: it halts `TABLE_DROPPED`.

## Lag behind a pipeline that writes the topics

A pipeline's lag counts from the source database's commit, which a change event in Debezium's
envelope carries. Reading another data-avalanche pipeline's changelog topics, its lag therefore
includes that pipeline's. At the default 30 s flush on both it peaks at about 60 s, the default
`lag_target`: the console may show its tables stale for moments, and
[`DataAvalancheReplicationLag`](/data-avalanche/runbooks/alerts/#dataavalanchereplicationlag), which
fires once the lag stays above the target for 5 minutes, has less room to spare than on a single
pipeline. Set the reading pipeline's `lag_target` to the sum of what the two pipelines may each
take, or shorten a `sink.flush`.

An upsert topic's message carries no commit time: there the lag counts from when the message was
written to the topic, and leaves out what the writing pipeline took.

## Into a Kafka sink

A Kafka source goes into a [Kafka sink](/data-avalanche/configuration/kafka/) in either write mode:
to change the topics' encoding, say, or to keep an upsert topic of a changelog.

```yaml
config_version: 1
globals:
  cloud: aws
  state:
    bucket: example-cdc-state
pipelines:
  billing-rows:
    id: billing-rows
    source:
      type: kafka
      kafka:
        brokers: ["kafka-1.example.internal:9093", "kafka-2.example.internal:9093"]
        sasl:
          user: cdc
          password: ${KAFKA_PASSWORD}
        prefix: billing
        encoding: avro
        schema_registry:
          url: https://schema-registry.example.internal:8081
    tables:
      include: [public.invoices, public.payments]
      snapshots:
        mode: initial
    state:
      bucket: example-cdc-state
    sink:
      type: kafka
      write_mode: mirror
      prefix: billing_rows
      kafka:
        brokers: ["kafka-1.example.internal:9093", "kafka-2.example.internal:9093"]
        sasl:
          user: cdc
          password: ${KAFKA_PASSWORD}
```

This pipeline reads Debezium's `billing.public.invoices` and writes `billing_rows.public.invoices`,
an upsert topic in JSON.

**Give the sink topics of its own**, a `sink.prefix` (or a `sink.kafka.topic`) that isn't the
source's. `sink.prefix` is the pipeline's id by default, so a pipeline with the id `billing` that
reads the prefix `billing` on the same cluster would read what it writes, without end. The config
refuses the same topics when the two `brokers` lists share a broker
([V-169](/data-avalanche/reference/validation-rules/#v-169)). It compares the two topic templates with
their prefixes filled, so it doesn't catch a template that differs and still names a topic the source
would read: `topic: "billing.public.{table}"` here names each table's own topic, and under a
pattern such as `include: ['public.*']`, `topic: "billing.{schema}.{table}_v2"` names a topic that
is a table to the source, whose own `_v2` would come next. The pipeline does, where the two lists share a broker: a topic its own sink writes for
one of its tables is no table. The start leaves it out with a warning (`topic … is the one the
pipeline's own Kafka sink writes table … to: it is left out`), no `heartbeat` takes it, and a
snapshot job fails it. Under a template that names each table's own topic, that is every table.

What the pipeline can't see is yours to avoid:
- **two lists with no broker in common that reach one cluster**: the topics written are tables like any
  other;
- **a topic written for a table it no longer reads** (excluded since, or its topic deleted): the
  sink doesn't write it any more, so it is a table again. Exclude it too, or delete it.

In a changelog, each event's `source` block
[names the message it was read from](/data-avalanche/configuration/kafka/#from-a-kafka-source). A
mirror's messages are rows, without a `source`.

## What the topics hold

`envelope` says what a message is:

| `envelope` | A message | A delete |
|---|---|---|
| `debezium` (the default) | Debezium's change event (`op`, `before`, `after`, `source`): `c` an insert, `u` an update, `d` a delete, `r` a row of Debezium's own snapshot, `t` a truncate | the event `d`; the tombstone after it is skipped |
| `upsert` | an upsert topic's row, as Debezium's `ExtractNewRecordState` or a Kafka sink's `mirror` writes it | a tombstone, or a row whose `__deleted` is `"true"` (`delete.handling.mode: rewrite`) |

`encoding` says how it is written, and where its schema is:
- **`json`** (the default): Kafka Connect's `JsonConverter` with its schemas in each message
  (`key.converter.schemas.enable` and `value.converter.schemas.enable`, `true`). A message without
  its schema halts its table (`TABLE_NOT_REPLICABLE`, naming `schemas.enable`): the source doesn't
  guess types.
- **`avro`** and **`protobuf`**: Confluent's `AvroConverter` and `ProtobufConverter`. Each message
  names its writer's schema by its id in `schema_registry` (V-156), which the source reads and
  keeps. `subject_strategy` says how the writers named their subjects (`topic` by default, as
  Debezium does); the source reads a subject only for a table whose topic holds no message yet.

`tables.column_type_overrides` applies as for any source: the override is the type the writer's
schema maps the column to, `string` (the value's text), a `decimal(P,S)` on a decimal column, or a
lossless conversion (`int32` → `int64`, `float32` → `float64`, a `date` → `timestamp_tz`, …). Any
other halts the table (`SCHEMA_MISMATCH`): a string can't be read as a `uuid` or a `json`. How
each Kafka Connect type lands in a column is the
[type mapping](/data-avalanche/reference/type-mapping/#kafka-source)'s "Kafka source" table. Things to
know:
- **Protobuf loses Debezium's semantic types:** a `date` arrives as an integer, timestamps as
  integers, and `timestamptz`, `uuid` and `jsonb` as strings, and they land as those types. At the
  converter's default `optional.for.nullables=false` a NULL becomes its type's default (`0`, `""`,
  an empty array); a NULL decimal stays null. Set `optional.for.nullables=true` for nullable
  columns.
- **Debezium's placeholder** for a value it didn't read (a PostgreSQL TOAST column under
  `REPLICA IDENTITY DEFAULT`, `__debezium_unavailable_value`) keeps the sink's earlier value, in
  every form Debezium gives it. Only Debezium's default `unavailable.value.placeholder` is
  recognised: leave that connector setting alone. `toast_strategy: re_query` is refused (V-168): a
  Kafka source can't read rows back. In a Delta mirror, a row whose earlier message is gone from the
  topic (compacted or expired), and that the Delta table doesn't hold either, gets NULL, and
  `data_avalanche_sink_rows_missing_values_total` counts it.
- **Debezium itself sends NULL** for some large (TOAST) values that an update didn't change: an array
  of `smallint`, `numeric`, `real`, `double precision`, `boolean`, `time` or a timestamp, and a
  `varbit`. Nothing tells it from a real NULL, so the sink's value becomes NULL (from Protobuf, which
  can't say a list is null, an array becomes an empty one). The same goes for a `bytea` under the
  connector's `binary.handling.mode: base64` or `base64-url-safe`, and for a `bytea[]` under those or
  `hex`. `REPLICA IDENTITY FULL` on the table avoids it.

## Schemas and their changes

**At start**, a table's columns are its topic's newest message's writer schema (each partition's
last message with a value, the newest by timestamp across them), else, in Avro and Protobuf, the
registry's latest version of the topic's value subject. A topic with neither is skipped with a
warning; a later [heartbeat](#topics-and-tables) finds it once it has one of them.

**Mid-stream**, a message whose writer the table holds is read into the table's schema without a
change: each of its columns is one of the table's, by name, of the same type or a narrower
integer or float, and nullable only where the table's is; and the columns it lacks are none of the
table's key columns (they take a null, whether the source declares them `NOT NULL` or not). That
is an older writer's message read late, which a topic of several partitions gives when it is read
behind an upstream `ALTER` that its partitions passed at different offsets.

A message of any other writer changes the table's schema before its change, and the sink evolves
as it does for any source ([Schema changes](/data-avalanche/architecture/schema-changes/)). That
is a writer with:
- a column the table lacks;
- a column of a type the table's can't hold (not the same, nor a narrower integer or float);
- or a column nullable where the table's isn't.

A writer without one of the table's key columns, or with a key column nullable, halts the table
instead: the identifier can't be missing or nullable.

The new schema is the table's columns in order (a column whose type the table holds keeps the
table's type, nullable if either side is; one of another type takes the writer's; one the writer
lacks is kept, nullable), then the writer's new columns, so **the table's columns only grow**. A column dropped upstream stays in the table, null
in the rows written since, as Delta's mirror keeps a dropped column; drop it from the sink by hand
if it should go. Columns match by name: a rename adds the new name, and the old one stays, null.

## Keys

A mirror pipeline needs each table's identifier: its `tables.primary_key` entry, else the fields of
the messages' key schema (Debezium's key is the table's primary key). A table with neither halts
`NO_IDENTIFIER`; in a changelog pipeline it is read without a key. A scalar key (an upsert topic
after `ExtractField$Key`) names no field: name its column in `tables.primary_key`, and a tombstone
is then a delete of that column's value. A change whose key column is null halts its table
(`NULL_IDENTIFIER`).

**A key in two partitions.** A message's place orders it only within its partition. When a key's
changes arrive on two partitions (a topic whose partitions were added, a key whose value moved),
their order is unknown, and a mirror table halts `TABLE_NOT_REPLICABLE` rather than guess. A
snapshot job reads the same messages again, so it doesn't clear it: mirror the table from a topic
that keeps each key in one partition, or replicate it with `sink.write_mode: changelog`.

## Snapshots

A Kafka source has no table to copy: its snapshot is the topic read again from its earliest
retained message, inside the stream, in log order.

- **The first start** under `snapshots.mode: initial` reads each table's topic from its start,
  then streams it; under `never` (the default) it starts at each partition's end. A topic new to a
  running pipeline, or first added to `tables.include` later, is read from its oldest retained
  message under every mode.
- **A snapshot job** reads the table's topic again. While it replays, the table shows the topic's
  past versions of each row, and its live changes wait; the other tables stream on.
- **Where a copy ends.** For a table the pipeline streams, the replay ends where the stream opened,
  and the stream goes on from there. For one it doesn't stream (a `dump_*` table, or a snapshot
  job's table the config doesn't replicate), it ends at the topic's end when the replay opened, so
  each new dump or job copies what the topic got since the last one.
- **A table copied without being streamed, then streamed** under `never`, goes on from where the
  last copy that was read to its end stopped (one the replay itself halted, at a truncate or a
  message it couldn't read, doesn't count), or, if none was, from its oldest retained message. A
  table that a `dump_*` mode copied still gets the start's warning and `table.gap` event, as on any
  source; one that halted stays halted. A table that only snapshot jobs copied gets them when the
  pipeline halted its last copy (a sink's rejection, `timeouts.snapshot`): ask for a snapshot job
  for it.
- **What the topic still holds** is what the copy holds. A topic with time retention has lost its
  older messages: a mirror then keeps rows whose last change expired. Ask the job with
  `"truncate": true` for exactly what the topic holds. A compacted topic holds each key's last
  message, a full copy, and recent tombstones.
- **A truncate (`op` `t`) in the replayed messages halts the table** (`TABLE_NOT_REPLICABLE`): the
  replay can't apply it in order, and a snapshot job is itself a replay of the same topic, so it
  halts at the same message. The table stays halted until the topic's retention has passed the
  truncate; then a snapshot job copies it. Until then, exclude the table to let it go.
- **A column added while the table replays** halts it (`SCHEMA_MISMATCH`): the replay reads the
  schema the table resolved. Ask a snapshot job again, which resolves it anew.

## Positions, retention and recovery

The stored position is each partition's next offset, with a fingerprint: the timestamp of the last
message read before it. At start the source checks, in order:
1. the cluster's id against the recorded one;
2. each partition against its log: an offset past the log's end, or a partition gone, means the
   topic was deleted and created again (or an unclean leader election truncated its log); an
   offset before the log's start means retention deleted messages not yet read;
3. each fingerprint: the message before the position is read again and must carry the same
   timestamp.

A failed check puts the pipeline in error, `KAFKA_SOURCE_CHANGED` (another cluster, a topic created
again) or `KAFKA_OFFSET_OUT_OF_RANGE` (retention), under `offset_reset_action: error`, the
default. `re_snapshot` reads each table's topic again from its start instead, as `snapshots.mode`
says for a recovery ([A lost position](/data-avalanche/runbooks/position-lost/#a-kafka-topic-changed-or-its-messages-expired)).

**A halted table's topic isn't checked:** its offsets stand still while it is halted, and retention
may pass them. When a [snapshot job](/data-avalanche/runbooks/halted-table/#3-copy-the-table-again)
brings the table back, what expired meanwhile is no error: the job copies what the topic still holds,
and the stream goes on from there. A keyless table, which isn't copied, streams from there. A topic
deleted and created again is still checked then: the job's start puts the pipeline in error
(`KAFKA_SOURCE_CHANGED`), or reads every table again under `re_snapshot`. To leave the table halted,
cancel the job and restart the pipeline.

The fingerprint can't decide in every case, and then the start warns and resumes: a message
compaction removed; more than one offset without a message before the position (an aborted
transaction's records, or two commit markers); a compacted topic created again and written past
the position before the start; a topic whose `cleanup.policy` can't be read. A partition without a
fingerprint isn't checked.

**Limits:**
- **Retention against lag:** a pipeline stopped longer than its topics' retention has lost
  messages, which the start finds (step 2).
- **A table excluded, then included again** after retention passed keeps its old offsets: the
  start's check then puts the whole pipeline in error, and `re_snapshot` reads every table again,
  where the one table's copy would do.
- **Producers' transactions:** an open transaction holds back every `read_committed` reader at its
  first record until it commits or times out; the source shows each partition's last stable
  offset beside its high watermark.
- **MirrorMaker:** a mirrored cluster has its own id and its own offsets, so a pipeline pointed
  at it is another source (step 1), read again from the start under `re_snapshot`.

## What halts, and how to recover

| Code | Cause | Fix |
|---|---|---|
| `TABLE_NOT_REPLICABLE` | a message that doesn't decode (JSON without its schema, bytes not in the topic's format, a registry that refuses its schema id); a truncate met in a replay; a mirror's key seen in two partitions | fix the producer's converter or `encoding`, then [copy the table](/data-avalanche/runbooks/halted-table/#3-copy-the-table-again); a truncate met in a replay: a snapshot job once the topic's retention has passed it; see [Keys](#keys) for the last |
| `SCHEMA_MISMATCH` | a value its column can't take; a column added while the table replayed | a snapshot job |
| `NO_IDENTIFIER`, `NULL_IDENTIFIER` | no key schema and no `tables.primary_key`; a null key column | name the key in `tables.primary_key` (reload) |
| `NUMERIC_OVERFLOW` | a decimal beyond 38 digits under `numeric_overflow_action: error` | `numeric_overflow_action: string` |
| `TABLE_DROPPED` | the table's topic was deleted | once it is back, a snapshot job (for a topic created again, read [this](#positions-retention-and-recovery) first) |

A registry that doesn't answer halts nothing: the stream ends, and it reopens from the durable
position until the registry is back. The other codes are the
[halted table](/data-avalanche/runbooks/halted-table/) runbook's.

## Upgrades

A Kafka source pipeline goes in a config reloaded once every node runs 1.5: 1.4 doesn't know
`source.type: kafka` ([Upgrades](/data-avalanche/runbooks/upgrade/)). To go back to 1.4, remove
such pipelines from the config first. Their state stays where it was, and the topics are
the producers'.
