---
title: Sink and flushing
description: The Delta and object-store sinks' settings, when changes are committed, what a commit costs, and how source types land in the lake; the Kafka sink has a page of its own.
sidebar:
  order: 5
---

Every pipeline names its sink with `sink.type`, which has no default: Delta Lake tables (`delta`),
change files in the bucket (`object_store`, from 1.3: [below](#the-object-store-sink)), or Kafka
topics (`kafka`, from 1.4: [The Kafka sink](/data-avalanche/configuration/kafka/)).
`iceberg` is accepted by the config but refused at start ("the Iceberg sink ships in v2"), while
the other pipelines run.

## Flushing

A pipeline buffers changes in memory and commits them in a **flush**: one Delta MERGE per table that
changed (an append, for the other sinks and for changelog mode), each table committed atomically,
then the pipeline's checkpoint. A flush fires when the
first of its triggers is met, always at a source transaction boundary:

| `sink.flush` | Default | |
|---|---|---|
| `seconds` | `30` | the oldest buffered change is this old; `0` flushes at every transaction |
| `rows` | `100000` | this many rows are buffered |
| `bytes` | `512MiB` | the buffer holds this much |

Each trigger can be turned off with `null`, but not all three (V-035). `POST
/v1/pipelines/<id>/flush` flushes at once.

**What a flush costs.** A Delta MERGE rewrites every data file that holds a key the flush changed.
Changes to recent rows (appends, updates to new orders) touch a few files; updates spread over a
large table's whole key range touch most of its files, so each flush rewrites most of the table.
Measured on a table of a million keys (13 MB), updated at random keys at 1000 changes a second:
every 30 s flush replaced about six data files and wrote 13 to 15 MB, close to the whole table,
in a MERGE of 0.8 to 1.2 s. The rewrite grows with the table,
not with the changes. Watch `data_avalanche_sink_merge_files_rewritten_total` and
`data_avalanche_sink_merge_rows_copied_total`: when they grow much faster than the rows changed,
flush less often (raise `seconds` and `rows`), so each MERGE carries more changes for the same
rewrite. The cost of a lower bound is lag: the
[replication lag](/data-avalanche/deployment/observability/) is up to about the flush interval
at steady state.

**Large transactions.** A transaction is committed whole, so it is buffered whole:
`max_transaction_buffer_bytes` (1 GiB) caps it, and a bigger one halts the pipeline rather than
the process running out of memory. Set `max_transaction_batch_rows` to commit a large transaction
in slices instead: readers then see it in parts, and a crash replays it from its start.

**Back-pressure.** The buffer between reading and writing holds `buffer_capacity_rows` (200000)
rows. While the storage fails, the pipeline retries its commit with backoff and, once the buffer
is full, stops reading the source until the storage answers.

## Changelog mode

`sink.write_mode` chooses what a table holds:

| `write_mode` | The Delta table |
|---|---|
| `mirror` (the default) | the source's rows: each flush MERGEs the last state of every key it changed |
| `changelog` | every change, in the source's order: each flush appends its events, and nothing is updated or deleted |

A changelog table has the source's columns (every one nullable) and the lineage columns, then
two more:

- `__data_avalanche_before`: the row as it was before the change, a struct of the source's
  columns, when the source sent it. MySQL and MariaDB send it for every update and delete
  (`binlog_row_image = FULL`). PostgreSQL sends the whole row only under `REPLICA IDENTITY
  FULL`; under the default it sends the key columns, for a delete and for an update that changed
  the key, and otherwise nothing, so the before-image holds the key or is NULL.
- `__data_avalanche_unchanged`: the names of the columns whose value the source didn't send
  (PostgreSQL's unchanged TOAST values) and the before-image doesn't hold; their value is NULL.
  The list is NULL when there are none.

`_op` is `I`, `U`, `D` (a delete: its values are the before-image, which holds only what the
source sent), `r` (a snapshot row) or `T` (a truncate, with no values). On MySQL and MariaDB `_seq`
orders every event: it is `<binlog file index>:<end offset>:<index>`, the index being the change's
place among those that share an offset (a rows event's rows, a compressed payload's events, from
0), so every change has its own `_seq` and the order is total within one server's log (on
MariaDB's InnoDB binlog, within one connection to the server: see
[MariaDB](/data-avalanche/configuration/sources/#mariadb)). A snapshot
row (`r`) and the `T` a job with `"truncate": true` appends stand at the **frontier**: after every
change the pipeline had applied before them, before every later one. On MySQL and MariaDB that
is the last commit's `_seq` (a commit's `_seq` is its commit event's end, past its last change);
on PostgreSQL it is the LSN just before the frontier. Before the pipeline's first reported commit
on a server they stand at the lowest place: all zeros in GTID mode, `<file>:<offset>:0` of the
checkpoint in file mode; that can tie with the rows an earlier run wrote the same way, and a
restart on the InnoDB binlog (whose offsets belong to one connection) starts there too. Read MySQL and MariaDB tables in `_seq`
order. On PostgreSQL read in `_lsn` order, then `_seq`, compared as LSNs: `_seq` alone orders each
key's stream events, but a transaction that was open across a chunk's read (or a job's start)
commits after it with changes below it. At an equal place a job's `T` comes before its `r` rows.

Each event is appended **once**, across crashes and replays, and a split transaction's slices too
(`max_transaction_batch_rows`): each append records the source position it covers and, for a
transaction committed in slices, how many of its events the table holds (its pin), in the same
Delta commit, and a replay skips what that commit covers. A snapshot chunk is guarded by its step
rather than a position (its rows are read now): the append records the chunk's run, the rows that
run had read before it and the cursor after it, and a retry of a chunk the table already holds
appends nothing. A truncating job's `T` records the job's id, and a restart that repeats it finds
the table holds it. A restart whose saved snapshot state lags the table (a crash between a chunk's
append and the save of its cursor) resumes after that chunk instead of reading it again. An append rewrites no file, so a flush costs its own events, whatever the table's
size. The table grows with every change: compact and expire it with your own jobs, as for a
mirror table.

A table keeps the write mode it was created with. A pipeline whose `write_mode` differs from its
table's halts that table with `SINK_REJECTED`: point it at another `sink.prefix`, or drop the
table and snapshot it again. A snapshot (the first one, or a job) appends the table's rows again as
`r` events, and a job with `"truncate": true` appends a `T` event first.

### Tables without a primary key

A changelog pipeline logs a table without a primary key too. Its log starts where the stream first
tracks the table: the existing rows aren't copied, because a snapshot can't line a copied row up
with the stream without a key. A start that would copy such a table warns. After a gap in the
stream (the position lost, the source server changed), when the table is included again after the
config left it out, or when a PostgreSQL start adds it to its publication again, the warning says
its log lacks the changes made before that start that the stream didn't bring. Under a
`dump_always` or `dump_initial` snapshot mode the table is stopped with nothing copied, with the
start's warning; switched later to a mode that streams it, the start warns of the same gap. A
snapshot job fails it with `it has no primary key, so it isn't copied: its changelog holds the
changes the stream brought since the pipeline first tracked it`, and a job with `truncate: true`
doesn't empty it (no `T` is appended). A job that names such a table while it is halted, once the
table can be replicated again, clears its halt: the table streams from the job's start on, nothing
is copied, and the job fails it with `it has no primary key, so it isn't copied: its halt is
cleared, and its changelog lacks the changes made while it was halted`.

Copying the existing rows is yours to do: a one-off export of the source table, taken after the
pipeline's first start (that start creates the lake's table, which holds the changes, not a copy
of the rows). A row changed while the export runs can appear both in the export and in the log:
your reader reconciles the two, for example by the events' before and after images.

On PostgreSQL such a table needs `REPLICA IDENTITY FULL` (or `USING INDEX`). Without it the table is
skipped when a pattern matched it, and halts (`TABLE_NOT_REPLICABLE`) when `tables.include` names it
exactly; either way it is never added to the publication. If you set the identity of a tracked table
back to the default while the pipeline runs, that table's own UPDATEs and DELETEs fail at the
source until you restart the pipeline. The restart leaves the table out: it is skipped with a
warning if a pattern matched it, and halts with `TABLE_NOT_REPLICABLE` if `tables.include` names it
exactly. After fixing the identity, ask a snapshot job for a halted table to clear its halt.
MySQL and MariaDB need nothing extra. A table that gains a primary key later halts (`UNSAFE_DDL`);
a snapshot job then copies it. Mirror mode doesn't track such a table: a pattern skips it, and a
named one halts (`NO_IDENTIFIER`).

## The object-store sink

`sink.type: object_store` appends each table's changes to files in the bucket, in a format any
reader opens without a table format: the changelog of [Changelog mode](#changelog-mode), with the
same columns and the same once-only guarantee. It only appends, so `write_mode` is `changelog`,
its default here (`mirror` is refused, V-089).

```yaml
sink:
  type: object_store
  bucket: lake
  prefix: shop
  object_store:
    encoding: parquet   # parquet (the default) | jsonl | jsona | cbor | avro | csv
    compression: none   # none (the default) | gzip | zstd: jsonl, jsona, cbor and csv only (V-143)
```

Each append writes one file per UTC day of its changes' commit time (`_ts`):

```
<prefix>/<schema>/<table>/dt=<YYYY-MM-DD>/part-<sequence>-e<epoch>.<ext>[.gz|.zst]
<prefix>/<schema>/<table>/_data_avalanche/marker
```

The sequence (20 digits) counts the table's appends that wrote files, so the names sort in append
order; the epoch (10 digits) is the owner epoch the file was written under. It rises with every
new owner of the pipeline, and also every time the same node starts the pipeline's worker again.
All the files of one append share its sequence and epoch. Names are escaped as Delta table paths
are (`~XX`). The marker is a JSON document that records the pipeline that writes the table and the
table's last append: its sequence, the source position it covers, and the table's columns, plus a
claim count that every cleanup of a failed append and every reposition raises. It isn't data: read
`dt=*/` only.

Parquet files are zstd-compressed inside. Avro files are written uncompressed. `uuid` is written
as its text in Parquet (Spark refuses a file with Parquet's `UUID` type) and kept as Avro's `uuid`,
and `time` is always text, `HH:MM:SS.ffffff` (MySQL's `time` runs past a day, which no reader's
time type holds). `json` columns are marked as JSON (Parquet's `JSON` type).

**Reading.** DuckDB reads every encoding across days and added columns:

```sql
SELECT * FROM read_parquet('s3://lake/shop/public/orders/dt=*/*.parquet',
  hive_partitioning = true, union_by_name = true) ORDER BY _seq;
```

`_seq` is text made to sort in the source's order. Don't sort by `_lsn` as text: a MySQL `_lsn` is
a GTID or a binlog file and offset, and PostgreSQL's `X/Y` LSNs don't compare as text. On
PostgreSQL `_seq` alone orders each key's stream events; around a snapshot the full order also
compares `_lsn` as LSNs: see [Changelog mode](#changelog-mode).

An encoding change applies to the next file only; a table's earlier files keep theirs. After a
change the glob above misses the files of the other encodings, so read each encoding with its own
glob. A compressed text table's glob ends in its suffix (`*.jsonl.gz`, `*.jsonl.zst`): DuckDB's
`read_json` reads gzip and zstd by the extension.

Spark reads Parquet with `mergeSchema` (it takes the `dt=` folders as a partition column):

```python
spark.read.option("mergeSchema", "true").parquet("s3a://lake/shop/public/orders/")
```

Spark reads JSON lines as they are. Two readers go wrong across an
added column: Spark's CSV reader takes every file's columns from one header, so a later file's
values land in the wrong columns without an error, and Spark's Avro reader doesn't merge the
files' schemas: it reads every file with the schema of one of them, so an added column can be
missing from the result. Read CSV and Avro with DuckDB, or choose Parquet
or JSON lines. In CSV, JSON values are quoted with `"` (Spark: `escape='"'`). DuckDB refuses an
Avro file with a `timestamp without time zone` column (`local-timestamp-micros`).

**What a lister sees.** A file is visible once written, but the append commits only when the
marker is updated after it. A crash in between leaves files the marker doesn't count; the table's
next append deletes them and writes their events again. A worker that was cut off can also write a
file late, after those were cleaned up: on a stale node (one that lost its lease), or on a node
that has since started the worker again. That file stays, under a lower epoch than the current one.
A reader that lists the files may see such files, and their events twice. To read only what
committed, keep the files whose sequence is at most the marker's `sequence` and, of the files that
share a sequence (across every day), the ones with the highest epoch.

**Schema changes.** An added column is in the files written after it; earlier files lack it, and
readers that union by name read it as NULL there. A dropped column is missing from later files,
and a renamed one is written under its new name; both are reported as a degraded change. A type
change halts the table. A table belongs to one pipeline: another pipeline that finds its marker
halts the table with `SINK_REJECTED`.

**Cost and housekeeping.** An append writes only its own events, so a flush costs what it carries.
Every flush writes a file per table it changed (per day): raise `flush.seconds` for fewer, larger
files. Compacting and expiring old files are yours (a bucket lifecycle rule, a compaction job). The
table's page shows the table's root and its last sequence as its version. A reposition (moving the
pipeline's position without data) writes no file and leaves the sequence as it is.

## Delta settings

`sink.delta` applies when the sink creates a table; an existing table keeps its properties.

- `timestamp_ntz_as`: how a `timestamp without time zone` column is written. The default,
  `timestamp_ntz`, keeps its meaning but creates the table at reader version 3 and writer version 7
  (the `timestampNtz` table feature), which older readers can't open. `timestamp` writes the wall
  clock as a UTC instant at protocol 1/2; `string` writes its text.
- `checkpoint_interval` (10) and `log_retention` (30 days): Delta's own `delta.checkpointInterval`
  and `delta.logRetentionDuration`.
- `merge_memory_limit` caps the memory DataFusion tracks for one MERGE: its joins and sorts, not
  the files it reads and writes, which take most of a MERGE's memory (a 64 MiB limit on a
  million-row table's MERGE peaked at 361 MiB, and succeeded). A MERGE that needs more than the
  limit fails on every replay, so the table halts `SINK_REJECTED` naming the key: raise it or
  lower the flush bounds, then re-snapshot the table. To bound a node's memory, limit its MERGEs
  instead ([below](#a-nodes-merges)).
- `table_properties` passes table properties through; `delta.*` keys must be on the allow-list
  (V-093).
- `column_mapping: name` is refused in v1: delta-rs can't add a column to a column-mapped table.

Partitioning (`tables.partitioning`) takes `identity` fields only on Delta.

## A node's MERGEs

A pipeline MERGEs its tables one at a time, but a node's pipelines MERGE side by side, and a
MERGE's memory follows its table's size: changes spread over a table rewrite about all of it, so
a MERGE takes two to three times its table's size on storage. `globals.sink.delta.merge_concurrency`
limits how many MERGEs a node runs at once, over all its pipelines:

| `merge_concurrency` | |
|---|---|
| `auto` (the default) | as many as half the node's memory limit holds (the container's limit, else the machine's memory), each MERGE counted at three times its table's size on storage; a MERGE larger than that runs alone; when the node's memory can't be read, no limit, and the node warns at start |
| a number, 1 to 1024 | at most that many at once |
| `off` | no limit |

MERGEs are let in the order they come, so a large one isn't overtaken for ever. A waiting MERGE
delays its pipeline's flush, so its lag grows; `data_avalanche_sink_merge_wait_seconds_total`
counts the time they wait. A reload applies a new value to the MERGEs not yet let in.

```yaml
globals:
  sink:
    delta:
      merge_concurrency: 2   # or off, for no limit
```

## What lands in the table

Each table gets the source's columns, then six lineage columns:

| Column | |
|---|---|
| `_op` | `I` insert, `U` update, `r` a snapshot row (a delete removes the row) |
| `_ts` | the source transaction's commit time |
| `_lsn` | the source transaction: its commit LSN, or its GTID, or its binlog file and offset; a snapshot row: the frontier's place (on PostgreSQL the LSN before it), from 1.3 |
| `_seq` | the change's place in the source's order, as text that sorts the same way (on MariaDB's InnoDB binlog, within one connection to the server: see [MariaDB](/data-avalanche/configuration/sources/#mariadb)) |
| `_source_db` | `host/database` of the source |
| `_pipeline` | the pipeline's name |

A source column with one of these names (in any case), or starting `__data_avalanche_`, halts its
table with `RESERVED_COLUMN_COLLISION`: rename it at the source.

Identifier columns are `NOT NULL`; every other column is nullable, whatever the source says, so
that a column added later can be added.

Types Delta lacks are converted, and every column records its source's logical type in its Delta
metadata:

| Source | Delta |
|---|---|
| `uuid` | `string`, the canonical lower-case form |
| `time` | `string`, `HH:MM:SS.ffffff` |
| MySQL `BIGINT UNSIGNED`, PostgreSQL `oid8` (19 and later) | `decimal(20,0)` |
| PostgreSQL `numeric` wider than 38 digits | `string` (or a halt, `numeric_overflow_action: error`) |
| `json`, `jsonb`, `enum`, and most types with no native mapping | `string`, the source's text |
| PostgreSQL `±infinity` and dates outside 0001-01-01 … 9999-12-31 | clamped to that range |

The [type mapping](/data-avalanche/reference/type-mapping/) lists every source type's logical type
and each logical type's Delta type.

`tables.column_type_overrides` sets a column's type, in the sink-neutral grammar (`int64`,
`decimal(38,10)`, `string`, `timestamp_tz`, …). An override must be the column's own type, `string`,
or a lossless conversion (`int32` to `int64`, `timestamp_ntz` to `timestamp_tz`, …); any other
halts the table at start with `SCHEMA_MISMATCH`. On MySQL and MariaDB the key's column matches
without case, as the server matches column names. A key that names no column of its table changes
nothing, and warns when the pipeline resolves its tables ([V-127](/data-avalanche/reference/validation-rules/#v-127)): check its spelling.
