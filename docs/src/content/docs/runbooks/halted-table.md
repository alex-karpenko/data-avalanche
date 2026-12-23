---
title: A halted table
description: A table that stopped replicating while its pipeline goes on, and a pipeline in error.
sidebar:
  order: 2
---

**Symptom:** `DataAvalancheTablesHalted` fires, `data_avalanche_halted_tables` is above 0, or a table
stops changing in the lake.

A table halts when a change can't be applied correctly. The pipeline records the halt with its
reason, keeps the table's Delta rows as they were, and goes on with its other tables. It drops the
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
`GET /v1/pipelines/shop/tables/public.orders`, adds its columns at the source against Delta's and
the jobs that copied it ([A pipeline's tables and figures](/data-avalanche/runbooks/pipeline-figures/)).

## 2. Fix the cause

| Code | Cause | Fix |
|---|---|---|
| `UNSAFE_DDL` | a schema change the table can't follow: a type change, a key change, `ENUM` or `SET` members reordered, removed or renamed, a partition operation, an unparsable DDL | decide whether the Delta table can keep its history; if not, drop or move it |
| `EVOLUTION_UNSUPPORTED` | a change Delta can't apply, such as widening a column, or a column added or renamed to a name that differs from a Delta column's by case alone (Delta folds Unicode case), the detail naming both | as for `UNSAFE_DDL`; for a case-only clash, rename the source column, or drop the Delta table and copy the table again |
| `EVOLUTION_DISABLED` | any schema change, with `schema_evolution.enabled: false` | enable it, or accept the change by hand |
| `TABLE_DROPPED` | the table was dropped, or renamed away, at the source; on MySQL and MariaDB also a lost `SELECT` on it, when the user holds no other privilege on the table (`information_schema` then hides it). Where the server refuses to read such a table (`1142`), the pipeline's status carries a warning naming `1142`: the server hides whether the table was dropped or the user lost `SELECT` | check the grants first on MySQL and MariaDB (`SHOW GRANTS`): for a lost `SELECT`, grant it again and go on to step 3; otherwise remove it from the config (reload), or, if it was created again, go on to step 3 |
| `RESERVED_COLUMN_COLLISION` | a column named `_op`, `_ts`, `_lsn`, `_seq`, `_source_db`, `_pipeline` or `__data_avalanche_…` | rename the column at the source |
| `NO_IDENTIFIER` | no primary key and no `tables.primary_key` | add a primary key, or a `tables.primary_key` entry (reload), or run the table in a changelog pipeline |
| `IDENTIFIER_NOT_USABLE` | a key column that is nullable, floating-point, or not a plain column; on PostgreSQL also a `bit`, `varbit` or PostGIS key column, which can't resume a snapshot | choose other columns in `tables.primary_key`; for a `bit`, `varbit` or PostGIS key, read the column as text with `column_type_overrides: { <schema.table.column>: string }`, then copy the table again (its Delta column becomes `string`: drop or move the Delta table first) |
| `IDENTIFIER_NOT_IN_REPLICA_IDENTITY` | PostgreSQL: the key isn't in the table's `REPLICA IDENTITY` | `ALTER TABLE … REPLICA IDENTITY …` to cover it |
| `NULL_IDENTIFIER` | a row arrived with a NULL key column | fix the source rows, or the key |
| `TABLE_NOT_REPLICABLE` | an `UNLOGGED` PostgreSQL table, or a table the source can't stream; a PostgreSQL table without a primary key in a changelog pipeline, whose `REPLICA IDENTITY` is neither `FULL` nor `USING INDEX` (the detail says it needs it); a PostgreSQL table its publication publishes with a row filter or a column list (some of its changes never reach the stream); a table whose snapshot read fails for a reason of its own, such as a lost `SELECT` or a type or collation error (the detail names it) | make it logged, or drop it from the config; for a table without a key, `ALTER TABLE … REPLICA IDENTITY FULL` (or `USING INDEX`), then ask a snapshot job for the table: it clears the halt and streams the table from then on, with nothing copied (a tracked table whose identity goes back to the default fails its own UPDATEs and DELETEs at the source: see [Changelog mode](/data-avalanche/configuration/sink/#tables-without-a-primary-key)); publish the table whole in one transaction (`BEGIN; ALTER PUBLICATION … DROP TABLE …; ALTER PUBLICATION … ADD TABLE …; COMMIT;`), then copy it again; for a failed read, fix the cause the detail names (grant `SELECT` again) |
| `NUMERIC_OVERFLOW` | a value that doesn't fit its decimal type | widen the type with `tables.column_type_overrides`, or `numeric_overflow_action: string` |
| `INVALID_DATE_VALUE` | MySQL: a zero or invalid date such as `2024-00-15` | override the column to `string`, or fix the rows |
| `SCHEMA_MISMATCH` | a column whose type the stream and the table disagree on, or an override that can't apply; on PostgreSQL, a Delta column that matches a source column by case alone (Delta names are case-insensitive), the detail naming both spellings (on MySQL and MariaDB, whose column names are case-insensitive too, it is the same column, and keeps the Delta table's spelling); or a Delta table the pipeline meets for the first time (left by a state that's gone, or made by a job's copy) holding a non-null column the source lacks | correct the `column_type_overrides` entry; for a case-only match or a non-null column the source lacks, drop the Delta table and copy the table again |
| `SINK_REJECTED` | Delta refused the table's changes for good, for example a MERGE over `merge_memory_limit`; a table whose two source columns differ by case alone, which a Delta table can't hold; a table whose reposition after a source change Delta refused (the detail says `its reposition fails`); or a table a truncating job asked for whose Delta table is keyed otherwise than the pipeline's, by other columns or the same spelled otherwise (the detail says `a truncating job`), which isn't emptied; a table made for the other `sink.write_mode` (the detail says `a table keeps its write mode`); or a changelog table whose log no longer holds the pipeline's last commit to it, after log cleanup (the detail says `could repeat events`) | the detail names it: raise the limit, or lower the `flush` bounds; rename one of the two source columns; for a truncating job's table, drop or move the Delta table, then ask the job again; for a refused reposition, fix what the detail names, or drop or move the Delta table, then copy the table again; for a write mode or a changelog table's lost commit, move the Delta table aside (its events stay there) or point the pipeline at another `sink.prefix`, then copy the table again. A table the pipeline doesn't replicate is repositioned at that start (and again at a later source change, which doesn't end the halt), not at a later start from the same server, so its halt stays while the lake holds its Delta table: drop or move that table (the next start clears the halt), or add the table to the config and copy it again |
| `SNAPSHOT_TIMEOUT` | the table's snapshot ran past `source.timeouts.snapshot` | raise the timeout |
| `COPY_CANCELLED` | a snapshot job that was bringing the table back from a halt, or a truncating job that had begun to copy it, was cancelled before its copy completed (the detail names the job): the Delta table holds part of the table's rows | copy the table again (step 3), or retry the job (`POST /v1/snapshots/{job_id}/retry`, see [Snapshot jobs](/data-avalanche/runbooks/snapshot-jobs/#retry-a-job)) |

A config fix goes through `POST /v1/config/reload`; most of these keys restart the pipeline.

## 3. Copy the table again

```sh
curl -s -X POST https://cdc.example.internal/v1/pipelines/shop/snapshots \
  -H 'content-type: application/json' -d '{"tables": ["public.orders"]}'
```

The job clears the halt, takes the table's schema from the source's catalog, copies the table, and
streams it again. Follow it with `GET /v1/snapshots/<job_id>` (see
[Snapshot jobs](/data-avalanche/runbooks/snapshot-jobs/)). A changelog pipeline's table without a
primary key is the exception: the job clears its halt and streams it without a copy, and fails it
in the job (its log lacks the changes made while it was halted).

:::caution[Rows deleted while the table was halted]
A job upserts every row it reads. A row deleted at the source while the table was halted stays in
the Delta table, unless the job is asked with `"truncate": true`: it empties the Delta table before
its copy, so readers see it empty, then partly copied, until the job completes.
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
- the slot is missing, invalidated or orphaned, and the settings say not to recover by themselves;
- the WAL behind the slot passed `max_wal_lag_bytes`;
- a transaction passed `max_transaction_buffer_bytes`;
- the server is refused at the start: a PostgreSQL standby, or a Galera node without
  `log_slave_updates`;
- the sink's table is missing, or a commit failed in a way a retry won't fix.

Fix the cause, then `POST /v1/pipelines/<id>/restart` (or a `stop` and a `resume`). A pipeline in
`retrying` needs nothing: it hit an error worth another try, and tries again by itself.
