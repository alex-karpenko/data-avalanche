---
title: A halted table
description: A table that stopped replicating while its pipeline goes on, a pipeline in error, and one that retries.
sidebar:
  order: 2
---

**Symptom:** `DataAvalancheTablesHalted` fires, `data_avalanche_halted_tables` is above 0, or a table
stops changing in the lake.

A table halts when a change can't be applied correctly. The pipeline records the halt with its
reason, keeps what the sink holds of the table as it was (its Delta rows, its files, its topic),
and goes on with its other tables. It drops the
halted table's later changes, so the table can't simply resume: a **snapshot job** copies it afresh
once the cause is fixed. The halt stays across restarts and failovers until then.

## 1. Find the reason

```sh
curl -s https://cdc.example.internal/v1/pipelines/shop
```

Its `halted_tables` lists each halted table with its code, a detail, and `since`, when it halted.
A halt recorded before 1.1.0 has none, and keeps none while it halts for the same reason; it
gets one if it halts again for another. Without `since` the table has no `fresh_as_of` either.
The table's page,
`GET /v1/pipelines/shop/tables/public.orders`, adds its columns at the source against its sink's and
the jobs that copied it ([A pipeline's tables and figures](/data-avalanche/runbooks/pipeline-figures/)).

## 2. Fix the cause

| Code | Cause | Fix |
|---|---|---|
| `UNSAFE_DDL` | a schema change the table can't follow: a type change, a key change (also one found at a start), `ENUM` or `SET` members reordered, removed or renamed, a partition operation, an unparsable DDL | decide whether the table can keep its history in the sink; if not, [start it afresh](#start-a-table-afresh). For a key change whose old columns still identify each row (a Kafka topic whose writers use different key schemas, for one), you can instead name the old key, which a start's halt gives in its detail, in `tables.primary_key` (reload) and go on to step 3: nothing is moved aside |
| `EVOLUTION_UNSUPPORTED` | a change the sink can't apply: in Delta, widening a column, or a column added or renamed to a name that differs from a Delta column's by case alone (Delta folds Unicode case), the detail naming both; in the object store and Kafka, a column's type change | as for `UNSAFE_DDL`; for a case-only clash, rename the source column, or start the table afresh |
| `EVOLUTION_DISABLED` | any schema change, with `schema_evolution.enabled: false` | enable it, or accept the change by hand |
| `TABLE_DROPPED` | the table was dropped, or renamed away, at the source; on MySQL and MariaDB also a lost `SELECT` on it, when the user holds no other privilege on the table (`information_schema` then hides it). Where the server refuses to read such a table (`1142`), the pipeline's status carries a warning naming `1142`: the server hides whether the table was dropped or the user lost `SELECT` | check the grants first on MySQL and MariaDB (`SHOW GRANTS`): for a lost `SELECT`, grant it again and go on to step 3; otherwise remove it from the config (reload), or, if it was created again, go on to step 3 |
| `RESERVED_COLUMN_COLLISION` | a column named `_op`, `_ts`, `_lsn`, `_seq`, `_source_db`, `_pipeline` or `__data_avalanche_…` | rename the column at the source |
| `NO_IDENTIFIER` | no primary key and no `tables.primary_key`; for a Kafka source, no key schema in the topic's messages | add a primary key, or a `tables.primary_key` entry (reload), or run the table in a changelog pipeline |
| `IDENTIFIER_NOT_USABLE` | a key column that is nullable, floating-point, or not a plain column; on PostgreSQL also a `bit`, `varbit` or PostGIS key column, which can't resume a snapshot | choose other columns in `tables.primary_key`; for a `bit`, `varbit` or PostGIS key, read the column as text with `column_type_overrides: { <schema.table.column>: string }`, then copy the table again (its Delta column becomes `string`: drop or move the Delta table first) |
| `IDENTIFIER_NOT_IN_REPLICA_IDENTITY` | PostgreSQL: the key isn't in the table's `REPLICA IDENTITY` | `ALTER TABLE … REPLICA IDENTITY …` to cover it |
| `NULL_IDENTIFIER` | a row arrived with a NULL key column | fix the source rows, or the key |
| `TABLE_NOT_REPLICABLE` | a Kafka source's message that doesn't decode, a truncate in its replay, or a mirror's key in two partitions ([The Kafka source](/data-avalanche/configuration/kafka-source/#what-halts-and-how-to-recover)); an `UNLOGGED` PostgreSQL table, or a table the source can't stream; a PostgreSQL table without a primary key in a changelog pipeline, whose `REPLICA IDENTITY` is neither `FULL` nor `USING INDEX` (the detail says it needs it); a PostgreSQL table its publication publishes with a row filter or a column list (some of its changes never reach the stream); a table whose snapshot read fails for a reason of its own, such as a lost `SELECT` or a type or collation error (the detail names it) | make it logged, or drop it from the config; for a table without a key, `ALTER TABLE … REPLICA IDENTITY FULL` (or `USING INDEX`), then ask a snapshot job for the table: it clears the halt and streams the table from then on, with nothing copied (a tracked table whose identity goes back to the default fails its own UPDATEs and DELETEs at the source: see [Changelog mode](/data-avalanche/configuration/sink/#tables-without-a-primary-key)); publish the table whole in one transaction (`BEGIN; ALTER PUBLICATION … DROP TABLE …; ALTER PUBLICATION … ADD TABLE …; COMMIT;`), then copy it again; for a failed read, fix the cause the detail names (grant `SELECT` again) |
| `NUMERIC_OVERFLOW` | a value that doesn't fit its decimal type | widen the type with `tables.column_type_overrides`, or `numeric_overflow_action: string` |
| `INVALID_DATE_VALUE` | MySQL: a zero or invalid date such as `2024-00-15` | override the column to `string`, or fix the rows |
| `SCHEMA_MISMATCH` | a column whose type the stream and the table disagree on, or an override that can't apply; on PostgreSQL, a Delta column that matches a source column by case alone (Delta names are case-insensitive), the detail naming both spellings (on MySQL and MariaDB, whose column names are case-insensitive too, it is the same column, and keeps the Delta table's spelling); or a Delta table the pipeline meets for the first time (left by a state that's gone, or made by a job's copy) holding a non-null column the source lacks | correct the `column_type_overrides` entry; for a case-only match or a non-null column the source lacks, start the table afresh |
| `SINK_REJECTED` | Delta refused the table's changes for good, for example a MERGE over `merge_memory_limit`; a table whose two source columns differ by case alone, which a Delta table can't hold; a table whose reposition after a source change Delta refused (the detail says `its reposition fails`); or a table a truncating job asked for whose Delta table is keyed otherwise than the pipeline's, by other columns or the same spelled otherwise (the detail says `a truncating job`), which isn't emptied; a table made for the other `sink.write_mode` (the detail says `a table keeps its write mode`); or a changelog table whose log no longer holds the pipeline's last commit to it, after log cleanup (the detail says `could repeat events`). In the object store: another pipeline's marker, or the other write mode. In Kafka: a message over `max_message_bytes`; a schema the registry refuses (the detail gives its reason); another `encoding` or `write_mode` than the table's; a topic template that now names another topic, or a topic another table has; a table without a key on a compacted topic; a TRUNCATE of a mirror's table, which an upsert topic can't take | the detail names it: raise the limit, or lower the `flush` bounds; rename one of the two source columns; for a truncating job's table, drop or move the Delta table, then ask the job again; for a refused reposition, fix what the detail names, or drop or move the Delta table, then copy the table again; for a write mode or a changelog table's lost commit, move the Delta table aside (its events stay there) or point the pipeline at another `sink.prefix`, then copy the table again. In Kafka: raise `max_message_bytes` (and the topic's `max.message.bytes`); make the change one the registry's compatibility check takes, or start the table afresh; set `encoding`, `write_mode` or `topic` back, or write to another `sink.prefix`; for a mirror's truncate, pause the pipeline, delete the table's topic and create it again, compacted, at once, resume, then copy the table without truncate (on a topic tables share, copy each of them; see [Start a table afresh](#start-a-table-afresh)). A table the pipeline doesn't replicate is repositioned at that start (and again at a later source change, which doesn't end the halt), not at a later start from the same server, so its halt stays while the lake holds its Delta table: drop or move that table (the next start clears the halt), or add the table to the config and copy it again |
| `SNAPSHOT_TIMEOUT` | the table's snapshot ran past `source.timeouts.snapshot` | raise the timeout |
| `COPY_CANCELLED` | a snapshot job of the table was cancelled before its copy completed (the detail names the job), and only a whole copy puts the table right. The job was bringing it back from a halt, had emptied it first, or had begun to read its Kafka topic again over a mirror: rows may be missing or hold older values | copy the table again (step 3), or retry the job (`POST /v1/snapshots/{job_id}/retry`, see [Snapshot jobs](/data-avalanche/runbooks/snapshot-jobs/#retry-a-job)) |

A config fix goes through `POST /v1/config/reload`; most of these keys restart the pipeline.

## Start a table afresh

When a table can't keep its history in the sink (a type change, a key change), move it aside
there, then copy it (step 3): the job writes the table anew, with the source's schema.

- **Delta**: drop or move the Delta table, `<sink.bucket>/<sink.prefix>/<schema>/<table>/`.
- **The object store**: move the table's folder aside, `<sink.prefix>/<schema>/<table>/` in the
  bucket, its `_data_avalanche/marker` with it.
- **Kafka**: the table's marker record holds its schema, so remove the record, and the topic
  too, unless its consumers should keep the old messages. The job's restart reads the markers topic
  again, and the sink then creates the table's topic, if it's gone. The other tables on a topic
  they share keep producing, and the producer or the broker may create the topic again, uncompacted,
  between your delete and your create. Pausing the pipeline narrows that window (a paused pipeline
  keeps its producer, so it doesn't close it): pause first, and create a mirror's topic again at once.
  1. [Pause the pipeline](/data-avalanche/runbooks/pipeline-commands/): `POST /v1/pipelines/{id}/pause`.
  2. Delete the topic, unless its consumers should keep the old messages (the sink then writes to
     the topic as it is): `kafka-topics.sh --bootstrap-server … --delete --topic shop.public.orders`.
     A mirror's topic (an upsert topic: after a truncate's halt, or any other) is created again
     compacted, right after the delete: `kafka-topics.sh --bootstrap-server … --create --topic
     shop.public.orders --config cleanup.policy=compact`. If that fails because the topic exists
     (it was created again automatically), set it compacted: `kafka-configs.sh --bootstrap-server …
     --alter --entity-type topics --entity-name shop.public.orders --add-config
     cleanup.policy=compact`.
  3. In Avro or Protobuf, when the registry wouldn't take the new schema as the subject's next
     version, delete the table's subjects too (with the default `topic` strategy
     `<topic>-key` and `<topic>-value`): `DELETE /subjects/<subject>`, then
     `DELETE /subjects/<subject>?permanent=true`.
  4. Write a tombstone under the table's key in the markers topic, `["<pipeline>","<schema>","<table>"]`:

     ```sh
     echo '["shop","public","orders"]|NULL' | kafka-console-producer.sh \
       --bootstrap-server … --topic shop._data_avalanche_markers \
       --reader-property parse.key=true --reader-property 'key.separator=|' \
       --reader-property null.marker=NULL
     ```

     Add `--producer.config` with the broker's security settings.
  5. Resume the pipeline (`POST /v1/pipelines/{id}/resume`), then copy the table (step 3 below).
     From a Kafka source, after a truncate's halt, wait until the retention of the topic it reads
     has passed the truncate: until then the copy halts at it again
     ([Snapshots](/data-avalanche/configuration/kafka-source/#snapshots)).

## 3. Copy the table again

```sh
curl -s -X POST https://cdc.example.internal/v1/pipelines/shop/snapshots \
  -H 'content-type: application/json' -d '{"tables": ["public.orders"]}'
```

The job clears the halt, takes the table's schema from the source's catalog, copies the table, and
streams it again. Follow it with `GET /v1/snapshots/<job_id>` (see
[Snapshot jobs](/data-avalanche/runbooks/snapshot-jobs/)). A changelog pipeline's table without a
primary key is the exception: the job clears its halt and streams it without a copy, and fails it
in the job (its log lacks the changes made while it was halted). From a Kafka source the job copies
what the table's topic still holds: what its retention deleted while the table was halted can't
come back ([Positions, retention and recovery](/data-avalanche/configuration/kafka-source/#positions-retention-and-recovery)).

:::caution[Rows deleted while the table was halted]
A job upserts every row it reads. A row deleted at the source while the table was halted stays in
the Delta table, unless the job is asked with `"truncate": true`: it empties the Delta table before
its copy, so readers see it empty, then partly copied, until the job completes. In a changelog
(Delta's changelog mode, the object store, a Kafka changelog topic) the copy appends the rows as
snapshot events, and `"truncate": true` appends a truncate event first. A Kafka upsert topic keeps a
deleted row's last message, and takes no truncating job: start the table afresh instead.
:::

:::note[A table created again while the pipeline was down]
If the table was dropped and created again while the pipeline was stopped, its first job halts it
`TABLE_DROPPED` at the job's start and fails. Start a second job: it clears the halt and copies the
new table.
:::

## A pipeline in error

**Symptom:** `DataAvalanchePipelineError`, or `actual_state: error`. Unlike a halted table, the
whole pipeline has stopped and waits for an operator. `GET /v1/pipelines/<id>` gives the reason;
the common ones:

- the source server changed (`WAL_SOURCE_CHANGED` on PostgreSQL, `BINLOG_SOURCE_CHANGED` under a
  file-and-position MySQL or MariaDB pipeline), or the position was purged (see [A lost position](/data-avalanche/runbooks/position-lost/));
- a Kafka source's cluster or topic changed (`KAFKA_SOURCE_CHANGED`), or retention deleted messages
  it hadn't read (`KAFKA_OFFSET_OUT_OF_RANGE`), under `offset_reset_action: error`, the default (see [A Kafka topic changed, or its messages expired](/data-avalanche/runbooks/position-lost/#a-kafka-topic-changed-or-its-messages-expired));
- the slot is missing, invalidated or orphaned, and the settings say not to recover by themselves;
- the WAL behind the slot passed `max_wal_lag_bytes`;
- a transaction passed `max_transaction_buffer_bytes`;
- the server is refused at the start: a PostgreSQL standby, or a Galera node without
  `log_slave_updates`;
- a MySQL or MariaDB binlog transaction the source can't read whole (`BINLOG_PAYLOAD_INVALID`, below);
- the sink's table is missing, or a commit failed in a way a retry won't fix.

Fix the cause, then `POST /v1/pipelines/<id>/restart` (or a `stop` and a `resume`). A pipeline in
`retrying` needs nothing: it hit an error worth another try, and tries again by itself.

Each pipeline code is listed with the others in the [halt codes](/data-avalanche/reference/halt-codes/).

### `BINLOG_PAYLOAD_INVALID`

A compressed binlog transaction (MySQL's `binlog_transaction_compression`, MariaDB's
`log_bin_compress`) yielded fewer bytes than its size says. The source can't move past a
transaction it didn't read whole, so the pipeline stops, and nothing of the transaction reaches the
sink. The message names the file and offset.

1. `POST /v1/pipelines/<id>/restart`. A transaction a fault on the wire cut short is read again,
   whole, and the pipeline goes on.
2. If it stops at the same offset again, the server wrote the transaction short. Look at the
   server's binlog around the offset in the message (`mysqlbinlog`). The source can't skip the
   transaction, so the only way past it is to copy the tables again from a position after it. The
   source takes that path when it finds its position purged, with `binlog_purge_action: re_snapshot`
   set (a reload applies it): it then streams from the server's position now and copies the tables
   as `snapshots.mode` says (see [A lost position](/data-avalanche/runbooks/position-lost/#the-binlog-was-purged)).
   What counts as purged depends on the position's kind:
   - **File and position** (`replication_type: binlog`): the checkpoint's file is gone from the
     server's binlog list. If the transaction is in the active file, `FLUSH BINARY LOGS` first, then
     `PURGE BINARY LOGS TO '<the next file>'`, so the checkpoint's file goes.
   - **GTID, MySQL**: the checkpoint doesn't cover `gtid_purged`. Purging the binlog files that hold
     the transaction (the same `FLUSH` and `PURGE`) moves `gtid_purged` past it.
   - **GTID, MariaDB**: the oldest binlog must start after the checkpoint. On MariaDB's InnoDB-based
     binlog don't purge by hand (see [A lost position](/data-avalanche/runbooks/position-lost/#the-binlog-was-purged)): wait for the server's own expiry, or
     start the pipeline again from the new position by another route.

   Copying the tables again is the cost of this step: the pipeline doesn't resume where it stopped.

### The binlog stops that carry no code

The source also stops the pipeline, with a message that starts as below and no code, where it can't
tell which rows stand or can't read an event:

| The message starts | Cause |
|---|---|
| `an XA PREPARE at <file>:<offset> holds rows of tracked tables` | a two-phase XA transaction with rows of tracked tables: they can still roll back, and the source doesn't replicate two-phase XA |
| `an incident event at <file>:<offset>` | the server logged that it lost events it didn't log |
| `a binlog event of type <n> at <file>:<offset>, which the source doesn't read` | an event type the source has no reader for |

The source can't tell which rows stand after any of these, so it stops, and nothing past the offset
reaches the sink. Look at what the server did at that offset (`mysqlbinlog`). A restart reads the
same event and stops again. To go on, the position must pass the event, which means copying the
tables again: have the server purge the binlog file that holds it (`FLUSH BINARY LOGS`, then
`PURGE BINARY LOGS TO '<the next file>'`; on MariaDB's InnoDB-based binlog, wait for the server's
own expiry), and start the pipeline with `binlog_purge_action: re_snapshot`. It streams from the
server's position now and copies the tables as `snapshots.mode` says.

## A pipeline that retries

**Symptom:** a `pipeline.degraded` event, a pipeline that stays `starting`, or one `running` whose
sink receives nothing new.

A call that fails for a reason worth another try is retried without limit, with a backoff of 1 s
growing to 60 s: a source or sink call of the start (the source's checks, the sink's tables), a
commit, a state write. While it fails, `GET /v1/pipelines/<id>` gives its last error as
`degraded`, and the console's pipeline page says `Retrying: …` under its header. Once it goes
through, `degraded` clears and a `pipeline.recovered` event follows. A stream that lost its source
shows its error as `worker.reconnecting` in `GET /v1/pipelines/<id>/live` instead (the page says
`Reconnecting to the source: …`).

Nothing is committed while a call retries, and nothing read is lost: fix what the error names (a
broker or a store that doesn't answer, a permission, such as a Kafka ACL), and the pipeline goes on
by itself. Meanwhile the source keeps its log for the pipeline: a PostgreSQL slot holds its WAL
(bounded by `max_wal_lag_bytes`), and a MySQL binlog or a Kafka topic keeps only its retention.
