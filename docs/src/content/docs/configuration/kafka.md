---
title: The Kafka sink
description: Change events in Kafka topics as Debezium writes them, or upsert topics, each change once; brokers, topics, the encodings and the schema registry, and what consumers need.
sidebar:
  order: 6
---

`sink.type: kafka` (from 1.4) writes each table's changes to a Kafka topic in Debezium's format,
so the consumers built for Debezium (its JDBC sink, Flink's `debezium-json` and
`debezium-avro-confluent` formats, ClickHouse, Materialize) read them. Each change lands once: a
flush writes a table's messages and its marker record in one Kafka transaction. `write_mode`
chooses what a topic holds:

| `write_mode` | The table's topic |
|---|---|
| `changelog` (the default) | every change as a Debezium change event: `before`, `after`, `source`, `op` |
| `mirror` | an upsert topic: each row change one message keyed by the row's key, its value the row alone, a delete a tombstone ([below](#mirror-mode-upsert-topics)) |

The sink writes topics, not files, so it takes no `sink.bucket` (V-146): the pipeline's state
needs a `state.bucket` of its own (V-145).

```yaml
config_version: 1
globals:
  cloud: aws
  state:
    bucket: example-cdc-state
pipelines:
  shop:
    id: shop
    source:
      host: shop-db.example.internal
      db: shop
      user: cdc
      password: ${SHOP_DB_PASSWORD}
      postgres:
        publication: shop_pub
        slot: shop_slot
    tables:
      include: [public.orders, public.order_lines]
    state:
      bucket: example-cdc-state
    sink:
      type: kafka
      kafka:
        brokers: ["kafka-1.example.internal:9093", "kafka-2.example.internal:9093"]
        sasl:
          user: cdc
          password: ${KAFKA_PASSWORD}
        encoding: avro
        schema_registry:
          url: https://schema-registry.example.internal:8081
```

The topics here are `shop.public.orders` and `shop.public.order_lines`, written over SASL_SSL with
SCRAM-SHA-512, the defaults, in Avro, with the schemas registered in the registry at `schema_registry.url`
(Avro needs one, V-156). Every key is in the
[configuration reference](/data-avalanche/reference/configuration/).

## Brokers and security

`brokers` lists the bootstrap brokers. `security_protocol` is `sasl_ssl` by default; the others
are `ssl`, `sasl_plaintext` and `plaintext` (a broker without authentication needs `plaintext`
set). SASL takes `sasl.user` and `sasl.password`, or `sasl.credentials_file`, with
`sasl.mechanism` `scram-sha-512` (the default), `scram-sha-256` or `plain`; `plain` over
`sasl_plaintext` sends the password unencrypted, and warns (V-152). Kerberos (GSSAPI) and
OAUTHBEARER, AWS MSK's IAM sign-in among them, aren't supported. Over TLS the broker's
certificate is checked against the system's roots, or `tls.ca`; `tls.cert` and `tls.key` give a
client certificate.

`properties` passes other librdkafka settings. The ones the sink sets, their aliases, every key
with `sasl` or `ssl` in its name, and `plugin.library.paths` are refused (V-150). librdkafka is
built into the binary, with the OpenSSL it uses for Kafka's TLS.

## Permissions

On a cluster with an authorizer, the sink's user needs these ACLs, and none on the Cluster
resource. Each follows from a call the sink makes and Kafka's authorization of it. Without one:

- `Describe` or `Write` on the transactional id: the start fails for good, naming the
  authorization, and the pipeline goes into `error`.
- `Read` on the markers topic, or `Describe` on the markers group: a new pipeline starts and
  appends, since its markers topic is still empty and nothing is read back. Every later start of
  the producer reads the markers, and fails naming the authorization: a restart, a failover, or
  the rebuild after a failed append. So check these two before the first restart, not by starting
  a new pipeline.
- `DescribeConfigs` on the markers topic: every start fails after 30 s with `no cleanup.policy`,
  which doesn't name the authorization.
- `Write` on a table's topic: its appends fail with `the transaction failed with
  TopicAuthorizationFailed: … Topic authorization failed`, and commit nothing.
- `Write` on the markers topic: every transaction writes a marker record, so every one fails the
  same way: a new table's at the start, any table's append.

All but the first are retried until the ACL is granted, and the pipeline then goes on by itself.
Meanwhile its status carries the last error as `degraded` (the `pipeline.degraded` event, and the
console's pipeline page): a start keeps the pipeline `starting`, a failing append keeps it
`running` with nothing committed ([A pipeline that retries](/data-avalanche/runbooks/halted-table/#a-pipeline-that-retries)).
For a denied `Read` or group `Describe`, the node's log also carries librdkafka's warning naming
the authorization.

| Resource | Operations | For |
|---|---|---|
| Topic: each table's topic and the markers topic | `Describe` | the metadata the sink reads to find a topic and its partitions, and their offsets (the table's page) |
| | `Create` | creating a missing topic, with `create_topics` (the default); not needed with `false` |
| | `DescribeConfigs` | each topic's `cleanup.policy`: the markers topic must be compacted, and a keyless table can't write to a compacted topic |
| | `Write` | the transactional writes of the table's messages and its marker record |
| Topic: the markers topic | `Read` | reading the markers back at the writer's start, and for the table's page |
| TransactionalId: `data-avalanche-<pipeline id>` | `Describe`, `Write` | the producer's transactions: finding their coordinator, `init_transactions`, each transaction's writes and commit |
| Group: `data-avalanche-<pipeline id>-markers` | `Describe` | the markers' reader names this group and commits no offsets to it, but the client looks up a named group's coordinator, which Kafka authorizes with `Describe` |

With Avro or Protobuf the registry's user registers the key's and value's schemas under the
table's subjects (`POST /subjects/<subject>/versions`), so it needs write on them; the table's page
reads the value subject's latest version, and with `topic_record` the subject list.

## Topics

Each table's topic is `topic`, a template of `{prefix}`, `{schema}` and `{table}`, by default
`{prefix}.{schema}.{table}`. `{prefix}` is `sink.prefix`, by default the pipeline's id; on MySQL
and MariaDB `{schema}` is the database. A template without `{schema}` or `{table}` puts several
tables in one topic, and each key then carries `__dbz__physicalTableIdentifier`, the table's
`<prefix>.<schema>.<table>`, as Debezium's topic router writes it; in Avro and Protobuf such a
topic needs `schema_registry.subject_strategy` `record` or `topic_record` (V-160). A table's
topic never changes: a template that now names another topic halts the table.

A pipeline that also reads Kafka must not write the topics it reads: give its sink a `prefix` of
its own. The config refuses the same topic template on a shared broker
([V-169](/data-avalanche/reference/validation-rules/#v-169)), which doesn't catch every case
([Into a Kafka sink](/data-avalanche/configuration/kafka-source/#into-a-kafka-sink)).

With `create_topics` (the default) the sink creates a missing topic, with `partitions`,
`replication_factor` (the broker's defaults when unset) and `topic_config`. With `false` a
missing table topic halts its table, and a missing markers topic halts every table. Messages are
keyed by the table's primary key and partitioned by the Java client's hash (murmur2), so each
key's changes stay in order within a partition, whichever client produced the topic's other
messages. Adding partitions to a topic moves keys between partitions: consumers then see a key's
later changes on another partition.

A message is at most `max_message_bytes` (1 MiB); a larger one halts its table
(`SINK_REJECTED`) before anything is written, and the topic's own `max.message.bytes` must allow
it too. `compression` is the producer's, `zstd` by default.

**The markers topic.** Each table's marker record, the position its last append covers, its
encoding, mode and columns, is in the pipeline's markers topic: `markers_topic`, by default
`<prefix>._data_avalanche_markers`, compacted, one partition. The record and the table's messages
commit in one transaction, which is what makes each change land once. No two pipelines on one
Kafka cluster may share a markers topic: V-155 refuses two whose `brokers` share a broker, and
two that reach one cluster through different broker lists each need a `markers_topic` of their
own. A changed `markers_topic` or `sink.prefix` is a new, empty markers topic: the pipeline then
writes the changes since its checkpoint again. After moving either, copy every table with a
snapshot job, or accept the events repeated since the checkpoint.

## Change events

In changelog mode each change is a Debezium 3.8 change event. The key is `<topic>.Key`, the
table's primary key columns. The value is `<topic>.Envelope`: `before` and `after` (the row as it
was and as it is), `source` (the connector's block: the PostgreSQL LSN, or the MySQL binlog file,
offset and GTID; `ts_ms` the commit time; for a Kafka source, a block of
[data-avalanche's own](#from-a-kafka-source)), `op`, and `ts_ms`, the time the message was written.

| `op` | The change |
|---|---|
| `c`, `u`, `d` | an insert, an update, a delete |
| `r` | a snapshot's row (`source.snapshot` is `incremental`) |
| `t` | a truncate: a null key, no `before` or `after` |

- After each delete comes a tombstone, the key with a null value, so a compacted topic drops the
  key (`tombstones`, on by default). Debezium's JDBC sink failed to rebuild MySQL tables from a
  topic with tombstones in our tests: set `tombstones: false` for it.
- An update that changes the key is a `d` under the old key, its tombstone, and a `c` under the
  new key.
- A table without a primary key has null keys, spread over the partitions; on a compacted topic
  such a table halts. A truncate's message is left out of a compacted topic, with a warning.
  Debezium skips truncates by default; the sink keeps them, as the changelog keeps every change.
- PostgreSQL leaves a large (TOAST) value out of an update that didn't change it. Its column then
  holds Debezium's placeholder `__debezium_unavailable_value`, in the column type's form (a `date[]`
  holds its bytes as day numbers). An array of `smallint`, `numeric(p,s)`, `real`,
  `double precision`, `boolean`, `time` or a timestamp has none: the sink writes NULL, as Debezium
  does. `REPLICA IDENTITY FULL`, or `source.toast_strategy: re_query`, avoids both. In mirror mode,
  when one flush deletes a key and then moves another row to it with such a value left out, the
  column is NULL: the placeholder would keep the deleted row's value. Nothing counts such a row: the
  metric for it is the Delta sink's.

### From a Kafka source

No Debezium connector reads from Kafka, so the `source` block of an event read from a
[Kafka source](/data-avalanche/configuration/kafka-source/) (1.5) is data-avalanche's own,
`io.data_avalanche.connector.kafka.Source`. It names the message the event was read from, not the
database behind it:

| Field | Value |
|---|---|
| `connector`, `version` | `kafka`, and the data-avalanche version that wrote the event |
| `name` | `sink.prefix`, as for the other connectors |
| `db` | the source's `prefix`; empty when it has none |
| `ts_ms`, `ts_us`, `ts_ns` | the upstream event's commit time (its own `source.ts_us` or `ts_ms`); from an upsert topic, or an event without one, the message's timestamp |
| `snapshot` | `incremental` for a row of the upstream's snapshot (`op` `r`), else `false` |
| `sequence` | null |
| `schema`, `table` | the table |
| `topic`, `partition`, `offset` | the message the event was read from |

- **A snapshot job reads the topic again**, so its events repeat the `topic`, `partition` and
  `offset` of the ones already written. Each keeps its `op`: an update read again is a `u`, and its
  `snapshot` is `false`.
- **The truncate a job writes first** (`"truncate": true`) comes from no message: its `partition`
  and `offset` are null, and its `ts_ms` is the time the job made it. A truncate read from the topic
  has all three from its message.
- **Two events can name one message**: an update that changes a key column the upstream's own key
  doesn't have (`tables.primary_key` names it) is read as one `u` and written as a `d` and a `c`.

## Encodings and the schema registry

| `encoding` | Each message | |
|---|---|---|
| `json` (the default) | JSON, as Debezium's `JsonConverter` writes it | with `schemas` (on by default), each key and value wrapped with its Connect schema (`schemas.enable`) |
| `avro` | `0x00`, the schema's registry id, the Avro datum | as Confluent's `AvroConverter` |
| `protobuf` | `0x00`, the id, the message index `0`, the message | as Confluent's `ProtobufConverter` with `optional.for.nullables` |

Avro and Protobuf need `schema_registry` (V-156): `url`, the registry's REST API (Confluent
Schema Registry, or one that speaks its API); basic authentication with `user` and `password`, or
`credentials_file` (over `http://` a warning, V-158); `tls` with an `https://` URL. Each table's
key and value schemas are registered at its first append and whenever they change, under
`subject_strategy`'s subjects: `topic` (the default) `<topic>-key` and `<topic>-value`, `record`
the records' full names, `topic_record` both. A schema the registry refuses (its compatibility
check) halts the table (`SINK_REJECTED`, the registry's reason). The registry calls come before
the table's transaction opens, so a refusal or an outage writes nothing; a registry that doesn't
answer holds the flush up for 30 seconds a call, and the flush is then retried.

A node keeps the ids it registered for as long as it runs: after moving or replacing the
registry, restart the pipelines. A table's encoding doesn't change: a pipeline whose `encoding`
differs from its table's halts the table (`SINK_REJECTED`). Write to another `sink.prefix`
instead.

In Protobuf a nullable column is an `optional` field and an array a `repeated` one: a null array
reads as an empty one, and an array holding a null halts the table. Fields are numbered by their
place in the table, as Confluent's converter numbers Debezium's, so a dropped column, or one added
before the last (MySQL's `ADD COLUMN … FIRST` or `AFTER`), renumbers the fields after it: a field
that takes another type's number is refused by the registry, and the table halts.

## Mirror mode: upsert topics

With `write_mode: mirror` a table's topic is an upsert topic, as Debezium writes it through its
`ExtractNewRecordState` transform at its defaults:

- each row change is one message, keyed by the row's key (`<topic>.Key`), its value the row alone
  (`<topic>.Value`, the source's columns without lineage);
- a delete is a tombstone, the key and a null value, so `tombstones: false` is an error (V-161);
- a key change is the old key's tombstone, then the new key's row;
- a row has the columns the source had at its change: after a dropped column, later rows lack it;
- a value PostgreSQL left out (unchanged TOAST) holds `__debezium_unavailable_value`.

A topic the sink creates is compacted (`cleanup.policy: compact`) unless `topic_config` sets
`cleanup.policy`; an existing topic that isn't compacted is used, with a warning. A table needs a
primary key, or a `tables.primary_key` entry.

**A truncate.** Kafka can't empty a topic, and the sink doesn't know every key a topic holds: a
TRUNCATE at the source halts the table (`SINK_REJECTED`), and a snapshot job with
`"truncate": true` is refused (`422`). To start a table's topic afresh, pause the pipeline first
(`POST /v1/pipelines/{id}/pause`), delete the topic, and create it again, compacted, at once. Pausing
narrows a race rather than closing it: the other tables on a shared topic keep producing, and the
producer or the broker may create the deleted topic again, uncompacted, before your create (a paused
pipeline keeps its producer). If the create fails because the topic exists, set it compacted with
`kafka-configs.sh --alter` (`cleanup.policy=compact`). Then resume the pipeline and copy the table
with a snapshot job without truncate. On a topic tables share, that clears every table on it: copy
each of them. The commands are in
[a halted table](/data-avalanche/runbooks/halted-table/#start-a-table-afresh). From a Kafka source
whose topic still holds the truncate, the job meets it again and halts the table: copy it once
that topic's retention has passed the truncate
([Snapshots](/data-avalanche/configuration/kafka-source/#snapshots)).

A table keeps the write mode it was created with: a pipeline whose `write_mode` differs from its
table's halts the table (`SINK_REJECTED`). Write to another `sink.prefix` instead.

## What consumers need

- **Read with `isolation.level=read_committed`.** A crashed or fenced writer's messages are left
  in the topic, aborted: a `read_uncommitted` consumer sees them, and the same changes again when
  the new writer commits them.
- **An open transaction holds consumers back.** A `read_committed` consumer waits at a
  transaction that is still open on its partition, at most `transaction_timeout` (60 s), after
  which the broker aborts it.
- **Order is per key.** A key's changes are in order within its partition. Each table commits in
  its own transaction: a source transaction that wrote two tables reaches their topics apart.

## Debezium compatibility

The messages match Debezium 3.8.0.Final's own, field by field, for PostgreSQL and MySQL in JSON,
Avro and Protobuf (checked against its captured output), apart from these:

| Column or case | Debezium | The sink |
|---|---|---|
| MySQL `bigint unsigned` | `int64`: values over 2^63 wrap | `decimal(20,0)`: the exact value |
| a time type of precision 0–3 | milliseconds (`adaptive` mode) | microseconds at every precision |
| PostgreSQL `numeric` without precision | `VariableScaleDecimal` | its text |
| PostgreSQL `jsonb` | PostgreSQL's spaced text | compact text, the same JSON |
| MySQL `tinyint(1)` | `int8` | `boolean` |
| MySQL `tinyint` | `int8` | `int16` |
| MySQL `set` | `EnumSet` text, `a,b` | an array of strings |
| MySQL `enum`, `bit(n)`, `year` | `Enum`, `Bits`, `Year` | a plain string, bytes, `int32`: the same values |
| a `NOT NULL` column in a key-only `before` | its type's fallback (`0`, `[]`), required | null, optional |
| a delete in mirror mode, in JSON | the value's schema with a null payload, which compaction keeps | a tombstone, as in Avro and Protobuf |
| headers | `__debezium.newkey`, `__debezium.oldkey`, `__debezium.context.*` | none |

## Schema changes

Each message carries its schema, or in Avro and Protobuf its schema's id, so a topic follows the
source's changes as Debezium's do:

| Source change | Later messages |
|---|---|
| add a column | carry it; in Avro and Protobuf the value's next schema is registered |
| drop a column | lack it (a degraded change, with a warning) |
| rename a column | carry the new name (degraded) |
| change a column's type | **halt** the table |

Under the registry's BACKWARD check (its default) the add, the drop and the rename pass in Avro.
How to start a halted table afresh in Kafka is in
[A halted table](/data-avalanche/runbooks/halted-table/#start-a-table-afresh).
