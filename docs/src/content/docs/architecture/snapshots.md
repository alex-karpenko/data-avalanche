---
title: Snapshots
description: "Copying a table's existing rows beside the live stream: the snapshot modes, how a snapshot resumes, and snapshot jobs."
sidebar:
  order: 6
---

A snapshot copies a table's existing rows into its Delta table. It never stops the stream and never
holds a long transaction: the pipeline streams first, and reads each table in short keyset chunks
between stream transactions.

## Modes

`tables.snapshots.mode` (per table with `snapshots.overrides`) decides what a pipeline start does:

| Mode | At a pipeline start |
|---|---|
| `never` (the default) | no snapshot: stream the changes from now on |
| `initial` | snapshot a table that has never been replicated, then stream; skip one that has |
| `always` | snapshot every table at every start, then stream |
| `dump_initial` | snapshot a table that has never been replicated, then stop streaming it |
| `dump_always` | snapshot every table at every start, and stream nothing |

A pipeline whose tables are all `dump_*` and done shows `actual_state: dumped`.

A table a `dump_*` mode copied or stopped hasn't streamed since, so switched to a mode that streams
it, it counts as never replicated: under `initial` (or `always`) the next start snapshots it again,
and under `never` the start streams it and warns that its changes before now are missing. A keyless
table (changelog mode) isn't copied either way: the start warns of the gap.

## How a snapshot reads

```mermaid
flowchart TB
  a[Stream established at position P] --> b[Read the next chunk:<br/>rows with key greater than the cursor,<br/>chunk_size of them, in a short transaction]
  b --> c[Drop the chunk's rows that a streamed<br/>transaction the read didn't see has changed]
  c --> d[Flush the stream's changes, then commit the chunk]
  d --> e[Checkpoint the cursor with the flush]
  e --> f{Last chunk?}
  f -- no --> b
  f -- yes --> g[Table done: it simply streams]
```

- Each chunk is `chunk_size` rows (10000) in key order. The cursor is checkpointed with the flush
  that commits the chunk, so a crash resumes at the next chunk, never at the first row.
- A copy does start over from the first row when rows before its cursor may have changed unread:
  after a lost position or a source change, a job's copy included; and on PostgreSQL, MySQL and
  MariaDB when the config left the table out meanwhile, or takes a table that a job is still
  copying (not under a `dump_*` mode: see
  [What a job does](/data-avalanche/runbooks/snapshot-jobs/#what-a-job-does)).
- A row the stream changes while the snapshot runs converges: the streamed change wins over the
  chunk's older copy. Where that change left a large value out (PostgreSQL), the value is taken from
  the chunk's copy.
- `parallelism` (1) tables are snapshotted at once; one table is read in order. On PostgreSQL each
  table being snapshotted holds about three connections: more than 4 at once warns (V-038). Each
  chunk read runs on a connection of its own, so a read that waits (on a lock, say) holds up
  neither the other tables' reads nor the stream's catalog queries.
- A snapshot doesn't hold the source's log back: the stream goes on beside it and its position
  advances with each flush, so the WAL or binlog a slow snapshot keeps is only what the stream
  hasn't flushed yet.
- `source.timeouts.snapshot` (6 h) bounds one table's snapshot in one run; past it the table halts
  `SNAPSHOT_TIMEOUT`. Raise it and start a job for the table.

### From a Kafka source

A [Kafka source](/data-avalanche/configuration/kafka-source/) has no table to read in keyset
chunks: its snapshot replays the table's topic from its earliest retained message, inside the
stream and in log order, up to where the stream opened (for a table that isn't streamed after it,
up to the topic's end when the replay opened). The replay is checkpointed in chunks too, so a crash
resumes after the last chunk committed. The copy holds what the topic still holds: a
topic with time retention has lost its older messages, a compacted one keeps each key's last.
While a table replays, its live changes wait; the other tables stream on. What halts a replay,
and how a snapshot job copies a topic, are on the Kafka source's page
([Snapshots](/data-avalanche/configuration/kafka-source/#snapshots)).

Under `never`, a database table that a later start takes for the first time, or takes back after
the config left it out, is streamed from then on, without what came before: `initial` or a
[snapshot job](#snapshot-jobs) copies its rows. The start warns and records a `table.gap` event, on
every database. Under `initial` such a table is copied whole. The copy only upserts, so a row
deleted at the source meanwhile stays in a mirror table: when the table must be exact, copy it with
a snapshot job asked with `"truncate": true`. A Kafka topic new to a running pipeline needs no
warning: the stream reads it from its oldest retained message, so none of the changes it holds is
missing.

A table switched to `never` before its copy finished keeps the rows copied so far and streams on:
the start warns and records a `table.gap` event, on every source, and a snapshot job copies the
rest. Until then a Kafka mirror table may also hold older values of rows the copy was replaying.

## Snapshot jobs

`POST /v1/pipelines/<id>/snapshots` with `{"tables": ["public.orders"]}` copies tables on demand,
named exactly as the config's per-table keys are (no patterns). The answer is `202` with the job's
id; `GET /v1/snapshots/<job_id>` follows it, `GET /v1/pipelines/<id>/snapshots` lists the
pipeline's jobs. Jobs are kept in the pipeline's state and survive restarts and failover.

- The pipeline restarts to take the job: its owner replays from its checkpoint and snapshots the
  job's tables from their first row, whatever their mode.
- A job's table that is halted has its halt cleared and its schema taken afresh from the catalog.
- A table the config doesn't replicate is copied once, and not streamed.
- A job **upserts**: a row deleted at the source while the table was halted, or not replicated,
  stays in the Delta table. Ask the job with `"truncate": true` to empty each of its Delta tables
  first; until the job completes, they are empty or partly copied.

[Snapshot jobs](/data-avalanche/runbooks/snapshot-jobs/) is the runbook.
