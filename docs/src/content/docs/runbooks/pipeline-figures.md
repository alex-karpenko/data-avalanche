---
title: A pipeline's tables and figures
description: What a pipeline's worker shows now, a table's page, and every pipeline's tables, asked of any node.
sidebar:
  order: 9
---

`GET /v1/pipelines/<id>` reads a pipeline's state from storage. The routes here show what its
worker holds in memory: they are answered by the node that holds the pipeline's lease. Any node
takes them, with the `viewer` role, and asks the holder with your own credentials.

## The worker, now

```sh
curl -s https://cdc.example.internal/v1/pipelines/shop/live
```

The answer names the `node` that runs the worker, its `actual` state and `owner_epoch`, and:

- `worker`: its `phase`, the positions it has `read` and made durable (`checkpoint`),
  `fresh_as_of` (what lake readers see: every change older than the oldest one not yet durable)
  and `lag_seconds` (its age), the rows read since it started, and its warnings. While the worker
  streams with nothing waiting, `fresh_as_of` is now. Through a source outage (`reconnecting`), a
  retry, an error, a pause or a stop it keeps the oldest change known to wait, else the last time
  the stream was caught up; both are `null` when neither is known.
- `source`: what the source keeps for the pipeline, read every heartbeat, with `read_at`.
  PostgreSQL: the server's write position (`head`), the slot (`active`, `confirmed_flush`,
  `restart_lsn`, `wal_held_bytes`, `wal_status`), `max_slot_wal_keep_size` (`null`: unlimited),
  and the publication with its table count. MySQL and MariaDB: the server's `head` (its GTID set,
  or binlog file and offset), `binlog_expire_seconds` (`null`: never expired), the `server`
  (`mysql` or `mariadb`), its `gtid_mode` (`null` on MariaDB, whose GTIDs are always on), its
  `binlog_row_image` and its own `server_id` (not the pipeline's `source.mysql.server_id`), and
  how far the stream reads behind (`behind_seconds`). Kafka: the `cluster_id`, the consumer
  `group` the stream commits its offsets to (`null` unless `source.kafka.commit_offsets`), and
  each topic with its table and partitions: the stream's `position`, the `low_watermark` and
  `high_watermark`, the `last_stable` offset a `read_committed` reader may read to, and `lag`
  (`last_stable` less `position`). The detail's `engine` says which (`postgres`, `mysql`,
  `kafka`).
- `sink`: what the sink knows of its own writing since the worker started, as `detail` (its
  `sink` says which); `detail` is `null` for Delta, whose figures are the tables'. The object store: its
  `last_file` written (the URL) and `last_file_at`. Kafka: the producer's `transactional_id`,
  the transactions `committed` and `aborted`, the `last_failure` (`at`, `error`, and `fenced`
  when a newer producer fenced this one) and the `registry`'s last answer.
- `tables`: each table the worker tracks, halts or copies, with its `state` (`streaming`,
  `halted`, `snapshot`, or `copied`: a `dump_*` table whose copy ended, or a `dump_initial` one
  the lake had at the start, which isn't streamed), the changes committed since the worker
  started, the changes of the last minute (`changes_per_minute`), its `last_commit` and sink
  `version`, the last Delta MERGE's `files_rewritten` against the table's `files` (a snapshot's
  commits don't count), and its `fresh_as_of`. A halted table's `halt` has its `code`, `detail`,
  the position its sink content ends at (`at`) and `since`; it is as fresh as its halt began,
  and a halt recorded before 1.1.0 has no `fresh_as_of`. A `copied` table has none. A snapshot
  job's table outside the config is listed while it copies; afterwards its job tells
  ([Snapshot jobs](/data-avalanche/runbooks/snapshot-jobs/)).

A streaming table is **stale** when its `fresh_as_of` is over 60 s old (the lag target) while the
pipeline should be replicating: running, reconnecting to its source, retrying, or in error. A
source outage makes its tables stale once it outlasts the target. A table is never stale while
the pipeline is paused, stopped or starting, nor when it is halted, copying or `copied`, nor when
its `fresh_as_of` is `null`.

Freshness carries across the pipeline's restarts on the node that holds it: a retry's new worker
keeps the last caught-up time. After a failover, or a restart of that node, the pipeline's earlier
freshness is gone, so until its new worker streams, `fresh_as_of` is `null` and nothing is stale.

Without a worker (a stopped pipeline, or one starting) the holder lists the pipeline's halted
tables from storage, as fresh as each halt began.

The figures start again with each worker: a restart or a failover sets the counts to zero.

| Answer | Why |
|---|---|
| `404` | no such pipeline in the config generation the node runs |
| `409` | no node holds the lease: nothing runs the pipeline |
| `503` | the holder can't be asked: it isn't a member this node sees, gossips no API address, or is this node before its worker starts (`node` names it); or the state storage can't be read |
| `502` | the holder didn't answer, its answer was broken, or it was over the size cap |
| `504` | the holder didn't answer within 3 s |
| `421` | a request forwarded to a node that no longer runs the worker: the lease moved; ask again |

## A table's page

```sh
curl -s https://cdc.example.internal/v1/pipelines/shop/tables/public.orders
```

Name the table as the pipeline's config does: `schema.table` for PostgreSQL, the table alone for
MySQL. The page names the pipeline's `sink_type` (`delta`, `object_store` or `kafka`) and brings
together:

- `live`: the table's row of the worker's figures above, or `live_error` with why there is none
  (its `code`, `error` and `node`);
- `halt`: its code, detail, the position its sink content ends at (`at`), `since`, when it
  halted (none for a halt recorded before 1.1.0), and `copy`: `true` for a snapshot job's copy of
  a table outside the config, which fails its job and isn't listed among the halted tables;
- `delta`: the table as its sink holds it, whatever the sink type (the name is Delta's, kept for
  the API), read by the node you ask when you ask, and kept 30 s; `delta_error` when it can't be
  read. Delta: the table's `location`, `version`, `files`, `bytes` and `rows` (from the files'
  statistics). The object store: the table's folder as `location`, its marker's sequence as
  `version`, and in `detail` the newest day's `last_file`, `today`'s folder with its
  `today_files` and `today_bytes`. Kafka: the topic as `location`, its marker's sequence as
  `version`, and in `detail` the `topic`, each partition's `low` and `high` offsets, their
  `offset_span` (an upper bound of its messages), its `cleanup_policy`, and the value's `subject`
  with its `subject_version`. The object store's listing and Kafka's topic are read within 5 s: a
  figure not read by then is left out of `detail`, and the rest is shown. The page waits 10 s for
  the read: past that, `delta_error` says `not read within 10 s`, and the read goes on, so a
  reload shortly after has it; a read ends within 30 s in all, so a store that doesn't answer
  holds it no longer, and the next request reads again;
- `columns`: each column at the source (as the pipeline last cached it) against the sink's.
  `state` is `kept`, `soft_dropped` (gone at the source, kept in the sink and written NULL),
  `not_in_delta` (not added yet, or the sink has no table yet), `lineage`, or `unknown` (the sink
  couldn't be read: see `delta_error`);
- `jobs`: the snapshot jobs that copied it, newest first, with what lake readers saw of it.

| Answer | Why |
|---|---|
| `400` | a table name not in the source's form |
| `404` | no such pipeline, or a table nothing knows of: no worker figures, halt, cached schema, sink table or snapshot job. A table whose sink read failed counts as unknown when it has none of the others |
| `503` | the pipeline's state, or its snapshot jobs, can't be read |

## Every pipeline's tables

```sh
curl -s 'https://cdc.example.internal/v1/tables?state=halted,stale'
```

Every pipeline's tables, worst first, each with its `pipeline`, `node` and `listed_as`:
`halted`, `stale`, `snapshot`, `costly` (a streaming table whose last MERGE rewrote more than half
its files: random-key churn, the cost driver), `streaming`, or `copied`. Filter with `state`
(comma-separated), `pipeline`, and `q` (text in the table's name, any case). `counts` gives how
many there are of each listed state, and `all`; they are counted after the `pipeline` and `q`
filters and before the `state` one, so they show what each state would list.

A pipeline whose holder can't be asked is named under `unreachable`, with its `code` (as the
holder's live figures would answer), `error` and the holder's `node` (`null` when none is known);
its halted tables are listed from storage, with `live: false`. When its halts can't be read
either, `error` gives both reasons and no table is listed. A state location that can't be built
is `503`, with no node.

| Answer | Why |
|---|---|
| `400` | a parameter given twice, an unknown parameter, or an unknown `state` |
| `404` | `pipeline` names no pipeline in the config generation the node runs |
