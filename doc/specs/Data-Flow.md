---
updated: 2027-01-02
domain: Architecture
tags: [architecture, data-flow, pipeline, cdc, iceberg, delta-lake, multi-sink, arrow, snapshot, replication]
sources: []
---

# Pipeline Data Flow

## Overview

Each pipeline moves data through four sequential stages:

1. **Source** — connect to the database and receive change events (WAL / binlog)
2. **Decode** — translate raw protocol messages into typed `CdcEvent` structs
3. **Accumulate** — batch row-oriented events into columnar Arrow `RecordBatch` objects and, at
   flush, **collapse** them per key into a sink-neutral `TableChangeSet`
4. **Sink** — commit each table's change set to the pipeline's target table format (`sink.type`:
   Iceberg or Delta Lake) in cloud storage, atomically per table

Two paths feed the accumulate stage: **streaming replication** (steady-state) and **snapshot** (initial load or on-demand). Both produce the same `CdcEvent` type so the rest of the pipeline is source-agnostic.

```
┌─────────────────────────────────────────────────────────────────────────┐
│  PIPELINE WORKER                                                        │
│                                                                         │
│  ┌──────────────┐     CdcEvent     ┌──────────────────┐                 │
│  │ Replication  │ ───mpsc──────►   │                  │  RecordBatch    │
│  │ Reader       │                  │  Batch           │ ───mpsc──────►  │
│  └──────────────┘                  │  Accumulator     │                 │
│  ┌──────────────┐     CdcEvent     │  (per-table      │                 │
│  │ Snapshot     │ ───mpsc──────►   │   builders)      │                 │
│  │ Reader       │                  │                  │                 │
│  └──────────────┘                  └──────────────────┘                 │
│                                                                         │
│   flush_lsn ◄──── flush_confirmation ◄──── Sink Writer    ◄───────────  │
└─────────────────────────────────────────────────────────────────────────┘
```

All tasks communicate via `tokio::sync::mpsc` channels. Backpressure is automatic: a slow sink writer fills the channel and stalls the accumulator, which stalls the replication reader, which stops advancing the source offset — no data is lost.

---

## Phase 0 — Pipeline Startup

On worker start (or when a pipeline is assigned via the consistent hash ring), the pipeline worker executes startup in this order:

```
1. Load pipeline state from cloud storage
   └── confirmed position: PG LSN / MySQL GTID set / MariaDB GTID position / binlog file:pos
   └── snapshot status per table (none | in-progress | completed | broken)
   └── replication slot name (if PG)

2. Evaluate snapshot_mode:
   ┌────────────────────────────────────────────────────────────────────────────┐
   │  snapshot_mode  │  table has confirmed offset?   │  action                 │
   ├────────────────────────────────────────────────────────────────────────────┤
   │  always         │  either                        │  snapshot, then stream  │
   │  never          │  either                        │  stream                 │
   │  initial        │  no                            │  snapshot, then stream  │
   │  initial        │  yes                           │  stream                 │
   │  dump_always    │  either                        │  snapshot, then stop    │
   |  dump_initial   |  no                            │  snapshot, then stop    │
   |  dump_initial   |  yes, and sink has table †     │  stop                   │
   |  dump_initial   |  yes, and sink lacks table †   |  snapshot, then stop    │
   └────────────────────────────────────────────────────────────────────────────┘
   † "sink has table" = catalog entry (Iceberg) / table metadata `_delta_log` (Delta, no catalog
     in v1) — reported by the sink's `table_state()`.
   ‡ A table a `dump_*` mode dumped or stopped at an earlier start has no confirmed offset: its
     changes weren't streamed since. A start that streams it under another mode treats it as added
     to the stream: `initial` snapshots it, and `never` warns that its changes before now are missing
     (a keyless table is warned of the gap and isn't copied). The tables are kept in `dumps.json`:
     recorded by the start that dumps or stops a table, dropped by the first start that streams it.
     A table an earlier start tracked and a later one leaves out (the config excludes it, or the
     source doesn't list it) is recorded there too, unless it is halted, where one position stands
     for every table (PostgreSQL, MySQL, MariaDB). A Kafka topic keeps its own offsets, and goes on
     from them.
   § Each warning a start raises that a table's changes before now are missing (`never` after a
     gap, a dump or an addition, for a table left out since an earlier start, for one a resume
     reads for the first time, or for one whose copy isn't finished; a keyless table's gap) is also
     recorded in the cluster's timeline
     as a `table.gap` event, written and awaited before the start persists its decisions (its halts,
     snapshot requests, `dumps.json`, schemas and checkpoint). A crash after it records it again at
     the next start: a warning may repeat, never be lost.
   ¶ A snapshot in progress resumes at its cursor only while the table's changes were streamed or
     its copy is all there is of it. It starts over when rows before the cursor may have changed
     unread: after a lost position or a source change (a `dump_initial` copy too), and, where one
     position stands for every table (PostgreSQL, MySQL, MariaDB), when the table was left out
     meanwhile or the config takes a table a job is still copying. A Kafka topic's copy goes on: the
     topic still holds what follows its cursor. A copy a cancelled job gives back to
     the pipeline follows the same rule.

3. Apply table include/exclude glob filters → resolved table set
   └── per resolved table: a source column named like a lineage column → halt that table
       (`RESERVED_COLUMN_COLLISION`, Configuration_Specification.md §5)

4. Source and sink preflight (per pipeline):
   ├── source capability assertion — the source states what it can do: how its snapshot reads a
   │   table (keyset chunks, or a replay of its log: Phase 1), and whether it reads rows back by
   │   key. `toast_strategy: re_query` on a source that may send an unchanged value and can't read
   │   the row back is refused ("toast_strategy re_query isn't supported by this source: it can't
   │   read rows back by key"); a source that sends none (MySQL) ignores it
   ├── capability assertion — the sink confirms it supports everything this pipeline's config
   │   needs (write mode, partition transforms); otherwise the pipeline is refused with the
   │   named capability (e.g. "Iceberg mirror mode requires a delete-capable commit action")
   ├── the source's server facts (`Preflight.origin`: engine, MySQL's `@@server_id` and binlog base
   │   name, a Kafka source's topic template) go to the sink (`bind_source`) before any table call
   │   that writes: the Kafka sink's Debezium `source` block names them. Every source gives them
   ├── per resolved table (a table-scoped problem halts that table only; other tables run):
   │   a column whose logical type the sink can't represent → `SINK_REJECTED` (the sink's
   │   reason names the column and type); a partition column the table doesn't have →
   │   `SCHEMA_MISMATCH`
   ├── v1: `sink.type: iceberg` → pipeline refused ("the Iceberg sink ships in v2"); other
   │   pipelines run
   ├── pipeline state's recorded `sink_type` must equal `sink.type` (a change re-seeds; §State Layout)
   └── each table root must not hold another format's metadata (no silent format mixing)

5. Start Snapshot Reader (if required) and/or Replication Reader
```

The resolved table set is the result of resolution of configured include filter, minus the exclude filter. Source of the full actual list of tables in the source database is the schema's data at the pipeline start moment. Glob patterns are evaluated against `schema.table` (e.g. `public.*`, `*.orders`).
Each time table set changes against current publication set, publication should be updated to reflect actual set.

A source may also find tables while it streams (Kafka: topics created since). At each heartbeat
it names the selected tables the last start didn't resolve and a start would now track or halt.
The session then makes everything read durable and ends, and Phase 0 runs again: it takes the
new tables as any start does, and the others go on from the checkpoint. `always` and
`dump_always` copy at the pipeline's start only: at this rerun they don't copy a table the last
start had. A paused pipeline doesn't look. A database's tables are resolved at start alone.

---

## Phase 1 — Snapshot (incremental chunked, stream-first)

Snapshot does **not** block the stream or hold a long transaction. Streaming is established first and
runs throughout; each table is captured in keyset **chunks** interleaved with the live stream and
reconciled by **position watermarks + PK-upsert idempotency**. The order is **stream-first,
snapshot-concurrent**. This supersedes the earlier blocking `EXPORT_SNAPSHOT` / `FLUSH TABLES WITH
READ LOCK` model (which could not resume mid-table — an exported snapshot dies with the worker). See
`research/Snapshot_Resumability_and_Consistency.md` (closes G-6/G-7/G-20).

```
1. Establish the stream:
   PG    — CREATE_REPLICATION_SLOT slot LOGICAL pgoutput; capture start_lsn (WAL retention begins);
           persist slot_name + start_lsn; stream from start_lsn.
   MySQL — position the binlog stream at the current position (gtid: COM_BINLOG_DUMP_GTID with
           gtid_executed; binlog: COM_BINLOG_DUMP at SHOW BINARY LOG STATUS file:pos); stream immediately.

2. Per table, ordered by the G-13 identifier — chunk loop, inside the stream session:
   a. wait until no transaction that was in flight when the session started still writes the
      table (PG: `pg_locks`, re-checked with backoff): its commit may precede the stream's start
      and still be invisible to a read
   b. read chunk: SELECT ... WHERE (key) > (cursor) ORDER BY (key) LIMIT chunk_size
                  in a SHORT repeatable-read txn that also records what it sees
                  (PG: the table's ACCESS SHARE lock, then pg_current_snapshot(): a snapshot
                  older than a table rewrite would read the table as empty); MySQL: a SHORT
                  read-committed txn whose read locks the rows (LOCK IN SHARE MODE), so it
                  waits for a writer of them still committing; buffer the rows
                  rows → CdcEvent { op: Snapshot (_op = r), after: Row, ... }
   c. reconcile, when the chunk is emitted (between stream transactions): every stream transaction
                 applied while the table is being snapshotted is logged with the keys it wrote. A
                 chunk row whose key a logged transaction wrote, where the read didn't see that
                 transaction, is dropped: the stream already has the newer change. Where the logged
                 changes left a large value out (TOAST columns, Phase 2a) that the chunk's row holds,
                 the row as those changes made it is emitted in its place, with that value filled in,
                 unless the value was another row's. A logged TRUNCATE
                 the read didn't see drops the chunk. A source that can't say what a read saw
                 (MySQL) uses the window: the transactions applied after the read was issued.
                 Its locking read already waited for a writer of its rows still committing:
                 a commit the binlog delivers before it is visible (semi-sync AFTER_SYNC
                 waiting for the replica ack, DA-SNAP-10, measured S-MY11).
   d. emit: flush the stream's buffered changes, then commit the chunk's surviving rows as their own
            change set, flagged `snapshot` (Phase 4: the position guard never skips it). Its rows
            stand at the frontier: after every change applied before them, before every later
            one (`_lsn`, `_seq`: Data Lineage). In changelog mode the append records the chunk's
            step (its run, the rows the run had read before it, the cursor after it), so a retry
            doesn't append it again (Phase 4).
   e. the cursor (last row's identifier tuple) is persisted with that flush's checkpoint, never
      before the rows are committed. In changelog mode a restart whose snapshot state lags the
      table (a crash between the append and that save) takes the cursor the table's marker
      records for the same run, starting where the state stands, and resumes after the chunk
      instead of reading it again. A snapshot that starts over takes a new run, saved before its
      first read.

3. Last chunk done ⇒ table fully captured (snapshot_status = completed); streaming simply continues.
```

**A source whose log is the table's history** (a Kafka topic) reads no chunk: its snapshot
replays the table's log inside the stream. The stream opens with the tables to snapshot, each
from its log's start, or after the cursor its last durable chunk left. It brings each table's
events in log order, in chunks of at most `chunk_size` events between stream transactions, up to
the position the stream opened at (for a table that position doesn't hold, or one not streamed
after its replay, a `dump_*` table's or a job's copy, the log's end when it opened). An empty last
chunk follows, then the table's live changes. A `dump_*` table's and a job's copy's live changes
aren't read.

Each chunk is emitted as step 2d emits a keyset chunk: a change set of its own at the frontier,
flagged `snapshot`. Its events keep their ops (a replayed set carries deletes) and their commit
times; in changelog mode its step records the source's cursor. The cursor is persisted as step 2e
persists a keyset cursor, and a restart resumes the replay after it. Steps 2a–2c don't apply: the
table's live changes come only after its replay, in the same order, so nothing is reconciled.

While a table replays, its mirror shows the row versions of the log's past until the replay
catches up (a `truncate` job rebuilds it from empty), and its live changes wait. Other tables
stream on.

In mirror mode, a table whose log is replayed at a start and then streamed, and that isn't emptied
first, gets its marker put back to the checkpoint (a reposition, Phase 4) when the marker is past
it: the replay writes row versions from before the marker, so the changes up to it must come live
again, where the guard would skip them. A changelog keeps its marker: it already holds those
changes.

**A keyless table** (changelog mode only) isn't snapshotted: without a key a chunk can't be
reconciled with the stream (2c). Where its `snapshot_mode` would snapshot it, it streams, with a
warning, and a dump mode stops it with nothing copied. Its log starts where the stream first
tracked it (S-M20a.4).

**Consistency is convergent, not a frozen instant.** Every table is PK-keyed and written as an upsert
with keep-last-by-`_seq` (G-13), so a snapshot row that races a concurrent change converges: within a
flush the streamed change carries the higher `_seq` and wins; across flushes the reconciliation (2c)
keeps a chunk from undoing a change already applied. **No global read lock, no long-held transaction,
no `EXPORT_SNAPSHOT`/`FLUSH TABLES`** — the snapshot needs only `SELECT` plus the existing replication
privileges (MySQL `RELOAD`/`LOCK TABLES` are no longer required).

**Cursor & resume.** The resume cursor is a typed identifier tuple; pagination is a keyset
comparison in the key's index order, `… ORDER BY c1,… LIMIT chunk_size`. PostgreSQL compares a row
value, `WHERE (c1,…) > (v1,…)`, a text key of a nondeterministic collation in `COLLATE "C"`. MySQL
spells the predicate out, `c1 > v1 OR (c1 = v1 AND c2 > v2) …`, each column in its own collation: a
binary collation has no index, and a row constructor walks the index from its start (measured,
D-M7a.12). Crash resume reopens from the
checkpointed cursor; re-reading the in-flight chunk is harmless (upsert idempotency).
`snapshot.chunk_size` defaults to 10000 (checkpoint per chunk). `parallelism` assigns disjoint tables
to parallel workers; keyset order is serial within a table.

---

## Phase 2a — Streaming Replication: PostgreSQL

```
Replication connection (replication protocol, not SQL)
│
├─► Session pinned at connect (startup options):
│       TimeZone=UTC, DateStyle=ISO, IntervalStyle=iso_8601, extra_float_digits=3
│
├─► START_REPLICATION SLOT <slot> LOGICAL <confirmed_flush_lsn>
│       (proto_version '1', publication_names '<pub>')
│
├─► Status timer (`source.postgres.heartbeat`, default 60s; idle wakeup = same interval)
│   └─► send StandbyStatusUpdate(write_lsn, flush_lsn, apply_lsn)
│       advancing confirmed_flush_lsn after each committed + flushed batch
│
└─► Event loop (tokio::select! over stream.next() and keepalive tick):
    │
    ├─► R (Relation message)
    │   └─► update local schema cache: relation_oid → (schema, table, columns)
    │
    ├─► B (Begin message)
    │   └─► record xid, commit_lsn, commit_ts for current transaction
    │
    ├─► I (Insert) / U (Update) / D (Delete) / T (Truncate)
    │   └─► decode using schema cache
    │   └─► emit CdcEvent to mpsc channel
    │
    └─► C (Commit message)
        └─► emit TransactionBoundary(commit_lsn, xid) to accumulator
            (accumulator uses this to decide if a batch can be safely flushed)
```

**REPLICA IDENTITY handling:**
- `DEFAULT` (PK only): UPDATE messages carry the new tuple + PK of the old row; DELETE carries only the PK. The full old image is not available.
- `FULL`: UPDATE and DELETE carry the complete old row image. Required for tables without a primary key.
- `NOTHING`: DELETE events are unusable — the sink cannot identify which row to delete. Pipelines should reject tables with `REPLICA IDENTITY NOTHING`.

**The server's identity (DA-SRC-20).** An LSN means something only on the server and the timeline
that wrote it. A start, and a stream reconnect, read the server's system identifier
(`pg_control_system()`) and its timeline (the current WAL file's, `pg_walfile_name(pg_current_wal_lsn())`), callable by the
replication role, and the checkpoint records them. A physical standby has its primary's system
identifier, so a failover to it shows as a new timeline; its slots stay behind unless synced.

```
Start with a checkpoint
├─► no identity recorded (a checkpoint from before it was) → take the connected server's
├─► the same system and timeline → the slot checks below, as before
├─► the same system on a later timeline, the slot here a failover slot synced from the old
│     primary, streaming, confirmed exactly at the checkpoint, with no lake marker past it →
│     continue the stream there (either action, a warning); the checkpoint records the new
│     server (DA-SRC-33). A running pipeline's reconnect to such a server reruns this start
│     (Source Disconnect), so a promotion is continued whether the pipeline was running or
│     stopped
└─► another system or timeline → source.postgres.source_change_action:
    ├─► error (default): halt the PIPELINE, WAL_SOURCE_CHANGED: "the checkpoint <lsn> was
    │     read on <old>, and the pipeline now reads <new>"
    └─► re_snapshot: a recovery from the new server's position — the slot is made there
          (managed) or the DBA's adopted (require_existing; refused if absent), every table's
          marker is reset (Phase 4, reposition), the tables snapshotted as snapshots.mode says
```

**Protocol and client (probe-verified, `prototypes/source-capability/` S-PG0…8):**
- The client crate (`pgwire-replication`) is transport only; **the pgoutput decoder is ours**.
- **`proto_version '1'`**, which the pinned crate sends, with no `streaming` option. A large
  transaction arrives whole at commit, and the server spills it past `logical_decoding_work_mem`.
  Without `streaming`, v1 and v2 carry the same messages. Oversized transactions are bounded on
  our side (Phase 3: transaction buffer limit, opt-in split commits).
- **Session pinning.** pgoutput's text values are rendered with the *walsender session's* settings,
  not the writer's. Pinning TimeZone, DateStyle, IntervalStyle and `extra_float_digits` makes
  decoding deterministic and float-exact.
- **Idle acks.** The client sends status on message arrival or on its idle wakeup, which defaults to
  10s in the crate. Setting the wakeup to the status interval bounds how late a quiet-period ack
  reaches the slot. This is slot lag, not a correctness issue.

**TOAST columns:** Unchanged large columns in UPDATE events arrive as an "unchanged TOAST" marker
(pgoutput `u`), not the value. `source.toast_strategy` chooses the handling:

- **`carry_forward` (default)** keeps the last known value without a source round-trip:
  1. The decoder marks the column in the row's *unchanged* mask instead of inventing a value.
  2. The collapse (keep-last per key) fills a masked column from an earlier image of the same key
     in the same batch (under the old key after a key change), then from the event's before-image
     when the source sent the column there (REPLICA IDENTITY FULL), or from the snapshot row it
     supersedes; the mask bit is then cleared.
  3. A column still masked at commit is written from the target: the Delta MERGE updates it with
     `CASE WHEN <mask> THEN t.col ELSE s.col END`, so the stored value is kept. The target's row
     must be the changed row: where the same flush deletes the key and moves another row onto it,
     the column is written NULL, and counted by the Delta sink as in step 4.
  4. An insert whose masked column cannot be resolved (no target row, e.g. `snapshot_mode: never`)
     writes NULL; `data_avalanche_sink_rows_missing_values_total` counts such rows, at least (a
     MERGE counts its inserts, not which rows they were), and the status warns once per table. This
     includes an UPDATE that changes the key when the old image is no longer buffered and the
     before-image doesn't carry the column (REPLICA IDENTITY DEFAULT or USING INDEX): the value is
     not copied from the old key's row. A table whose key can change and that has TOAST columns
     needs REPLICA IDENTITY FULL or `toast_strategy: re_query`. While a table is copied in chunks,
     nothing is counted or said for it.
- **`re_query`** re-fetches the row over the control connection (V-077 warns on heavy snapshots).
  A fetch that fails is tried three times in all, with backoff. If every attempt fails, the
  columns stay masked and are written as under `carry_forward` (steps 3–4: the sink keeps the
  value it holds; a row it doesn't hold, or a changed key, gets NULL). The status warns once per
  failure streak, naming the table. While a table's streak lasts, each further commit tries the
  fetch once, without backoff, so a fetch that keeps failing (e.g. the stream is behind a
  `DROP COLUMN`) doesn't stall the pipeline; the first success ends the streak. A fetch that
  finds the table gone halts the table; a permanent error ends the session.


---

## Phase 2b — Streaming Replication: MySQL

```
Replication connection (binlog dump; replication_type gtid (default) or binlog)
│
├─► Detect the server flavour at connect (`SELECT version()`) → GTID dialect
│
├─► binlog (file/position) mode — see "File/position mode" below
│
├─► MySQL:   COM_BINLOG_DUMP_GTID with the gtid_executed set from state storage
│   MariaDB: SET @mariadb_slave_capability=4, @slave_connect_state='<gtid_pos>',
│            @slave_gtid_strict_mode=1, then COM_BINLOG_DUMP
│   └─► the server streams only transactions not in the set (gap-free, position-independent)
│
├─► SET @master_heartbeat_period = source.mysql.heartbeat before the dump (idle-connection
│   liveness); register as replica source.mysql.server_id (a second dump under the same id
│   ends the first)
│
└─► Event loop:
    │
    ├─► GTID_LOG_EVENT (MySQL) / GTID_EVENT, type 162 (MariaDB — decoded by us:
    │   seq_no u64 LE, domain u32 LE, server_id from the event header)
    │   └─► record current_gtid for this transaction
    │
    ├─► TRANSACTION_PAYLOAD_EVENT (binlog transaction compression)
    │   └─► validate: header parses, decompressed length == uncompressed_size,
    │       ≥ 1 inner event; mismatch → halt the PIPELINE (BINLOG_PAYLOAD_INVALID,
    │       with binlog file/position + GTID)
    │   └─► process the inner events as below
    │
    ├─► QUERY_EVENT (BEGIN)
    │   └─► record transaction start
    │
    ├─► TABLE_MAP_EVENT
    │   └─► update table_id → (schema, table, column_types) mapping
    │       (mapping resets on ROTATE_EVENT; cache is file-scoped)
    │
    ├─► WRITE_ROWS_EVENT
    │   └─► decode after-image → CdcEvent { op: Insert, after: Row, lsn: current_gtid }
    │
    ├─► UPDATE_ROWS_EVENT
    │   └─► decode before + after images → CdcEvent { op: Update, before: Row, after: Row }
    │
    ├─► DELETE_ROWS_EVENT
    │   └─► decode before-image → CdcEvent { op: Delete, before: Row }
    │
    ├─► XID_EVENT
    │   └─► emit TransactionBoundary(current_gtid) to accumulator
    │   └─► update the local position (MySQL gtid_executed set / MariaDB gtid_binlog_pos /
    │       file/position mode: current file + the event's end_log_pos)
    │
    └─► ROTATE_EVENT
        └─► update current binlog filename; clear table_id cache
```

**Client (probe-verified, `prototypes/source-capability/` S-MY0…9):** `mysql_async` binlog stream for
MySQL 8.4 and MariaDB 11.4 (MariaDB is in v1 — D-V1.5). The payload check is ours because the pinned
crate **silently drops** a compressed transaction it cannot decompress (DA-SRC-12, D-V1.6). It halts the
pipeline, not the table: the position cannot advance past a transaction that was not read.

**File/position mode (`replication_type: binlog`, MySQL and MariaDB):**

```
Connect
├─► read the server identity: MySQL @@server_uuid / MariaDB @@server_id
├─► no stored position (first start):
│     record the identity and SHOW BINARY LOG STATUS (MySQL 8.4) / SHOW BINLOG STATUS (MariaDB)
│     as the start position; Phase 1 watermarks use the same statement
├─► stored position present:
│   ├─► another server's position → the position is lost; never resumed (a failover under
│   │   file/position mode would silently skip or repeat transactions). It is another server's
│   │   when:
│   │   ├─► the identity differs from the recorded one;
│   │   ├─► its file isn't in SHOW BINARY LOGS and couldn't have been purged there: another
│   │   │     base name, or a file after the server's newest (a purge removes the oldest only);
│   │   └─► (MariaDB, whose @@server_id can repeat) its file is in SHOW BINARY LOGS and
│   │         BINLOG_GTID_POS(<file>, <pos>) is NULL there (not an event boundary)
│   │   binlog_purge_action decides:
│   │   ├─► error: halt the PIPELINE (BINLOG_SOURCE_CHANGED): "binlog position <file>:<pos>
│   │   │     was recorded on server <old>, now connected to <new>; …"
│   │   └─► re_snapshot: a recovery from the new server's position; every table's marker is
│   │         reset (Phase 4, reposition), the tables snapshotted as snapshots.mode says
│   ├─► file no longer in SHOW BINARY LOGS, before the server's oldest → purged:
│   │     binlog_purge_action (error | re_snapshot, G-26)
│   ├─► <pos> past 4 GiB: the command holds 32 bits, so the server can't serve it:
│   │     binlog_purge_action
│   └─► COM_BINLOG_DUMP at <file>:<pos>; the dump's connection checks the same (identity,
│         file, boundary) first, so a reconnect to another server is caught: under error it
│         halts as above; under re_snapshot the pipeline reruns Phase 0, which plans the
│         recovery. Three Phase 0 reruns in a row for a server change, each within 10 minutes
│         of the one before and none with a durable checkpoint past its start, halt the pipeline
│         with the change's code, naming the alternation: the address reaches more than one
│         server (DA-SRC-34, DA-SRC-38)
└─► Event loop as above (GTID events ignored); the position after each XID_EVENT is
    (current file, end_log_pos); ROTATE_EVENT switches the file
```

Per-change order (`_seq`) in every MySQL mode is (binlog file index from the `.NNNNNN` suffix, the
event's end offset in that file, the change's index among the changes that share that offset: a
rows event's rows, a compressed payload's events, from 0). The offset is the event header's `end_log_pos` where the server
sets it; otherwise the last set position plus the sizes of the events since. MariaDB 11.4 and later
leave it 0 inside a transaction, and MySQL leaves it 0 for the events inside a compressed
transaction payload, which all take the payload's offset (measured, S-MY10). It is totally ordered
within one server's log. A commit's `_seq` is the commit event's end, past its last change: the
frontier's, where snapshot rows and a job's `T` stand.
On MariaDB's InnoDB binlog (`binlog_storage_engine = innodb`, `gtid` mode only) the file index is
0 and the offset counts from the start of the connection. The order holds within one connection; a
reconnect counts from 0 again, and since each connection starts a fresh buffer from the checkpoint,
no buffer holds changes from two connections.

---

## Phase 2c — Streaming: Kafka

```
Consumer (source.kafka; one per stream, its partitions assigned by hand)
│
├─► group.id = source.kafka.group_id, never joined (librdkafka needs one to assign); no
│   subscribe, no rebalance: the pipeline's lease is the assignment
├─► isolation.level=read_committed (aborted transactions are never read; an open one holds
│   the partition at its last stable offset), auto.offset.reset=error (a lost position is an
│   error, never a jump), no auto-commit
│
├─► assign each table's partitions at the checkpoint's next offsets (a topic the position
│   doesn't name: its oldest message; a partition it lacks in a topic it names: offset 0); a
│   table to snapshot is replayed from the earliest offset (Phase 1)
│
├─► each message is one transaction:
│   Begin   (txn = its partition at offset + 1)
│   SchemaSignal (the message's writer columns differ from the table's: before its change)
│   Change  (the decoder's: op, before, after, commit time — the source's, else the message's
│            timestamp), or a Truncate (Debezium's op t), or a skip (a Debezium tombstone:
│            the position advances), or the table's halt (a message that can't be decoded)
│   Commit  (the stream's position: every partition's next offset)
│
├─► each heartbeat: the cluster's metadata; a partition added to a topic is assigned from
│   offset 0 (a manually assigned consumer is told of none); a topic added since the start is
│   named to the pipeline (Phase 0) once it holds a message or a registered schema
│
└─► acknowledge: with commit_offsets, the durable position is committed to the group, for
    lag tools only
```

**Position.** For each partition of each topic: the next offset, and the timestamp of the last
message read before it, its **fingerprint**: `kafka:orders/0=42@1798274027656,…`. Past a
transaction's commit marker the offset moves on and the fingerprint stays the last message's; a
partition read from its end has none until its next message (or its replay's last). An absent
partition is at offset 0; one position covers another pointwise. The checkpoint is
`replication/position.json` with the cluster id.

**Decode.** A message is read in `source.kafka.envelope` and `encoding` through Kafka Connect's
model (`research/Type_Mapping.md`, Hop 1 for a Kafka source).
- `debezium`: `c`, `u`, `d` and `r` are an insert, an update, a delete and a snapshot row; `t`
  is a truncate; a tombstone is skipped. The commit time is `source.ts_us`, else `source.ts_ms`.
- `upsert`: a row is an upsert. A tombstone (its key's fields the before-image), or a row whose
  `__deleted` is `"true"`, is a delete.
- JSON carries its schemas (`schemas.enable`); a message without them halts its table
  (`TABLE_NOT_REPLICABLE`). An Avro or Protobuf message names its writer's schema by its
  registry id. A registry that can't answer ends the stream, which reopens from the durable
  position; one that refuses halts the table.

**Schemas.** A table's schema at start is its topic's newest message's (each partition's last
message with a value, the newest by timestamp across them). Without one it is the registry's
latest version of the topic's value subject. A topic with neither is skipped with a warning.
A topic created after the start is found at a heartbeat (Phase 0). Under `never` a topic new to the
checkpoint is read from its oldest message: none of its changes is missing, so nothing is warned
of. The identifier is `tables.primary_key`, else the key schema's fields; without one,
the table halts `NO_IDENTIFIER` in a mirror pipeline and is read keyless in a changelog one.
A topic the pipeline's own Kafka sink writes for one of its tables is never a table when source and
sink share a broker (compared as V-169 does): it is left out with a warning.

Mid-stream, a message whose writer columns the table's schema holds is read into the schema, as a
replayed message is (below): each of its columns is one of the schema's, by name, of the same type
or one the schema's widens (a narrower integer, `float32` into `float64`), and nullable only where
the schema's is; and each column it lacks is none of the table's identifier columns (any other
target column takes a null, S-O). That is an older writer's message read late, from a partition
that passed an upstream change at a later offset than another. A message of any other writer is
preceded, in its transaction, by a schema signal of its columns and of the schema's non-identifier
columns it lacks, those kept and nullable, and the stream reads on with them. So a column dropped
upstream is never signalled: it stays in the table, null in the rows written since, and the
table's columns only grow. Columns match by name: a rename adds the new name, and the old one
stays, null.

**Replay.** A replayed message is read into the table's schema as it resolved, by name:
- a column the message lacks is null, and one the schema lacks is left out;
- a narrower integer or float is widened, and another type halts the table (`SCHEMA_MISMATCH`).

If the replay's last message still carries a column the schema lacks, the column was added after
the resolve: the table halts (`SCHEMA_MISMATCH`), and a re-snapshot resolves it again. A truncate
met in a replay halts the table (`TABLE_NOT_REPLICABLE`).

**At start**, the stored position is checked, in order:
1. the cluster id against the recorded one;
2. each partition against its log: an offset past the log's end, or a partition the topic no
   longer has, means the topic was deleted and created again, or its log truncated (retention
   never shortens a log, and partitions are never removed); an offset before the log's start
   means retention deleted messages not yet read (not checked for a dump's table, which isn't
   read again);
3. each partition's fingerprint: the last message before `next` is read again — past a commit
   marker, the message before it — and another timestamp means the topic was deleted and created
   again (its offsets started over). Behind a marker with later messages after it, a mismatch
   decides only on a topic whose `cleanup.policy` has no `compact` (a compacted log can lose a
   message mid-log).

A halted table's partitions aren't checked: its offsets stand still while it is halted. When a
snapshot job brings it back, an offset before the log's start is no error: the job copies what the
topic still holds, and the stream goes on from there.

A topic created again is `KAFKA_SOURCE_CHANGED`, which wins over `KAFKA_OFFSET_OUT_OF_RANGE`: a
halt, or with `offset_reset_action: re_snapshot` a recovery from each partition's end, the tables
replayed. A fingerprint that can't decide (its message compacted away, more than one offset
without a message before the position, a partition without one, the topic's policy unreadable) is
a warning, and the start resumes. A read the brokers don't answer within `timeouts.command` is
retried. A stream that loses its position mid-stream (retention passed it) is the same
`KAFKA_OFFSET_OUT_OF_RANGE`: a halt, or under `re_snapshot` the recovery.

**Order.** `_seq` is `(partition, offset)` and orders only within a partition. The collapse
needs a key's changes ordered: a key whose buffered image and next change come from two partitions
of its topic (partitions added, or a key changed upstream) halts the table
(`TABLE_NOT_REPLICABLE`) rather than keep whichever arrived last. Across flushes the later
arrival wins. The halt says how to recover: mirror the table from a topic that keeps each key in
one partition, or replicate it in changelog mode, which appends each partition's changes in
order.

---

## CdcEvent Structure

Every source produces the same intermediate type. This is the boundary between source-specific and source-agnostic code:

```
CdcEvent {
    op:        Op,              // Insert | Update | Delete | Snapshot
    table:     TableRef,        // { schema: String, name: String }
    before:    Option<Row>,     // old image: present for Update (if FULL/PK) and Delete; carries only
                                // the columns the source sent (a PG key-only old tuple: the identity columns)
    after:     Option<Row>,     // new image: present for Insert, Update, Snapshot
    source_pos: SourcePosition, // the transaction's position: PG commit LSN; MySQL its GTID
                                // (gtid mode) or its start file:pos (binlog mode); Kafka its
                                // partition at offset + 1
    change_seq: SourceSeq,      // PER-CHANGE order: PG change-LSN / MySQL (file index, end offset)
                                // / Kafka (partition, offset).
                                // Finer than source_pos; the keep-last key for dedup (Ghost_Row §4).
    xid:       u64,             // transaction ID (xid in PG, seq-no in GTID for MySQL)
    commit_ts: DateTime<Utc>,   // server commit timestamp
}

Row = Vec<(column_name: String, value: ColumnValue)>

ColumnValue = Null
            | Bool(bool)
            | Int16(i16) | Int32(i32) | Int64(i64)
            | UInt64(u64)                                            // MySQL/MariaDB BIGINT UNSIGNED (Type_Mapping Gap C)
            | Float32(f32) | Float64(f64)
            | Numeric(Decimal)
            | Text(String)
            | Bytes(Vec<u8>)
            | Timestamp { micros: i64, with_tz: bool }              // µs since Unix epoch; with_tz distinguishes timestamp vs timestamptz (Gap A)
            | Date(i32)                                             // days since Unix epoch (= Arrow Date32 range; edge values clamp, Type_Mapping)
            | Time(NaiveTime)                                       // PG time / MySQL TIME, no date component (Gap D)
            | Uuid(Uuid)
            | Json(serde_json::Value)
            | Array { element_type: ColumnValueType, values: Vec<ColumnValue> }  // typed element for ListBuilder<T> (Gap B)

// element-type tag carried by Array so the accumulator can build a typed Arrow ListBuilder<T>
ColumnValueType = BoolType
                | Int16Type | Int32Type | Int64Type | UInt64Type
                | Float32Type | Float64Type | NumericType(u8, i8)
                | TextType | BytesType | TimestampType | DateType | TimeType
                | UuidType | JsonType | ArrayType(Box<ColumnValueType>)
```

The four extensions over the original enum — `UInt64`, the `with_tz` flag on `Timestamp`, `Time`, and
the typed `Array` — are required by the Hop-2 accumulator; see `research/Type_Mapping.md` §"ColumnValue
enum extensions" for the per-extension correctness rationale.

---

## Phase 3 — Batch Accumulation

The batch accumulator groups `CdcEvent` objects by table into per-table Arrow `RecordBatch` builders. It is source-agnostic — all source-specific logic has been resolved by Phase 2.

```
Accumulator state (per-table):
│
├─► SchemaBuilder         — builds Arrow schema from first event's column set
├─► Vec<ArrayBuilder>     — one Arrow array builder per column
├─► metadata columns:     _op, _ts, _lsn, _seq, _source_db, _pipeline
├─► row_count: usize
├─► byte_estimate: usize
└─► oldest_event_ts: Instant

For each incoming CdcEvent:
│
├─► Row conversion (row-oriented → columnar):
│   For each (column_name, value) in after (or before for deletes):
│   └─► append value to the corresponding ArrayBuilder
│
├─► Append metadata:
│   ├─► _op:        'I' | 'U' | 'D' | 'r'  (r = snapshot/read)
│   ├─► _ts:        commit_ts
│   ├─► _lsn:       the commit position, untagged
│   ├─► _seq:       change_seq in the fixed-width form (§Data Lineage)
│   ├─► _source_db: pipeline.source.host + '/' + pipeline.source.database
│   └─► _pipeline:  pipeline name
│
├─► Update row_count += 1
└─► Update byte_estimate += estimated_row_size

On TransactionBoundary(lsn):
└─► record last_complete_lsn = lsn  (only complete transactions can be safely flushed)
```

**Flush decision** — evaluated after each transaction boundary:

```
Flush trigger (OR semantics — first condition that fires):
│
├─► time:      now - oldest_event_ts  ≥  flush_interval      (default 30s)
├─► rows:      row_count              ≥  max_rows            (default 100,000)
└─► size:      byte_estimate          ≥  max_bytes           (default 512 MiB)

Note: flush only occurs on a transaction boundary — never mid-transaction.
This guarantees atomic transaction visibility in the committed table version.
If schema change was detected during batch accumulation, it forces flush of all data accumulated before change event.
```

**Collapse (sink-neutral, at flush).** Before a table's batch leaves the accumulator it is collapsed
per identifier tuple (inferred source PK, or `tables.primary_key`), keep-last by `change_seq`
(`_seq`) — `research/Ghost_Row_Dedup_and_Primary_Keys.md` §4. A Kafka source's `_seq` orders only
within a partition: a key whose two images can't be ordered halts the table (Phase 2c). The result
is the boundary type handed to the sink:

```
TableChangeSet {
    table:      TableRef,
    schema:     SchemaRef,          // canonical Arrow schema + logical-type field metadata
                                    // (`data-avalanche.logical` = uuid | time | json | uint64 | …)
    identifier: Vec<FieldName>,
    truncate:   bool,               // a TRUNCATE barrier precedes this set
    upserts:    Vec<RecordBatch>,   // ≤1 row per key: final image (I/U/r) + lineage columns
    deletes:    Vec<RecordBatch>,   // ≤1 row per key: identifier (+ before-image partition columns)
    position:   PositionRange,      // per-table source position covered (guard / HWM)
    split:      Option<SplitInfo>,  // oversized-transaction slice marker (checkpoint pinning)
    reposition: bool,               // a source-change recovery: no rows; the marker becomes position.end
}
```

A key appears in at most one of `upserts`/`deletes`; a PK-changing UPDATE is two keys
(delete(old) + upsert(new)). A DELETE is a delete only — **mirror semantics**, never a `D` data row.
Collapse is format-independent: every **mirror** sink receives an already-collapsed change set.

**Changelog (`write_mode: changelog`).** The accumulator keeps every event of a table, in source
order, uncollapsed, and hands the sink a `TableChangeLog`:

```
TableChangeLog {
    table, schema, identifier,      // as TableChangeSet's; the identifier empty for a keyless table
    events:     Vec<RecordBatch>,   // every change, in source order: the source columns
                                    // (nullable), the lineage columns, `__data_avalanche_before`
                                    // (the before-image the source sent, a struct; NULL if none),
                                    // unchanged masks
    txns:       Vec<LogTxn>,        // per transaction: its identity, its commit position (None: a
                                    // slice's open transaction), index of its first event here,
                                    // events
    position:   PositionRange,
    split:      Option<SplitInfo>,
    snapshot:   bool,
    reposition: bool,
    step:       Option<SnapshotStep>, // a snapshot log's: Truncate { job } | Chunk { run,
                                      // rows_before, cursor }
}
```

An event's values are the after-image (`I`, `U`, `r`), the before-image (`D`), or NULL (`T`, a
truncate). An unchanged (TOAST) value takes the before-image's where the source sent it, else it
stays masked. A TRUNCATE is an event in order, not a barrier.

**TRUNCATE barrier.** A TRUNCATE of a tracked table (PG `T` message; MySQL `QUERY_EVENT` classifier) is
sequenced like DDL: seal and flush the table's pre-truncate batch, then emit a change set with
`truncate = true` carrying the post-truncate changes. The sink clears the table before applying them
(Iceberg: overwrite-to-empty; Delta: delete-all, metadata-only). Idempotent under replay.

**Oversized transactions (opt-in split commits).** When `sink.max_transaction_batch_rows` is set and a
single source transaction exceeds it, the writer flushes **partial-transaction** sink commits
instead of waiting for the source `COMMIT`, but **pins the durable resume checkpoint at the
transaction's START** — `cdc.committed_position` does not advance past the txn until its `XID`/commit is
seen. A crash mid-split replays the whole transaction; already-flushed slices re-write as idempotent
upserts (no loss, no duplicate). In changelog mode a re-written slice would duplicate its events,
so the sink's marker also **pins** the open transaction: its identity and how many of its row
events (changes and truncates, never protocol messages) the table holds (`pin`). A replay of that
transaction, and of no other, skips that many: a transaction's row events replay in the same
order (probe K9). What the transaction writes after its last slice goes out with a later regular
flush. Default `null` = unlimited = strict atomic visibility (a sub-threshold
txn flushes as one commit). An absolute `sink.max_transaction_buffer_bytes` ceiling (default ~1 GiB)
halts the pipeline (never OOMs the worker) if an unsplittable txn exceeds it. See
`research/Large_Transaction_Handling.md` (G-29).

---

## Phase 4 — Sink Commit

When the accumulator triggers a flush, it hands each table's `TableChangeSet` (mirror) or `TableChangeLog`
(changelog) to the pipeline's sink
(`sink.type`). The sink is a trait with per-format realizations; everything upstream is identical for
every sink. See `research/Multi_Sink_Architecture_and_Delta_Lake.md` §6–§7.

### Sink contract (all sinks)

For every `TableChangeSet` the sink must:

1. **Commit atomically per table** — upserts and deletes land as one visible table version; a
   `truncate` clear precedes them in the same flush. Cross-table atomicity is not provided
   (per-table commits). The object-store sink commits a table by its marker: a reader that lists
   the files may see an uncommitted attempt's files until the table's next append deletes them
   (Object-store realization). Kafka's upsert topics can't be cleared: a `truncate` halts the
   table (Kafka realization, mirror mode).
2. **Be idempotent under replay.** Mirror (`commit`): applying the same change set twice yields the
   same table content (PK-upsert semantics); idempotency is the correctness basis, and the position
   guard is an optimization. Kafka's upsert topics append, so there the marker record in the
   transaction is the basis, as in changelog. Changelog (`append`): an append isn't idempotent, so the
   per-transaction guard below is the correctness basis, and the events and the marker land in one
   atomic commit (object store: the marker's commit CAS is the commit point; the files land before
   it. Kafka: the transaction holding the events and the marker record; its commit is the commit
   point).
3. **Fence zombies** — each commit carries a `CommitMarker { owner_epoch, committed_position,
   pipeline_id, pin, snapshot }` (`pin: Option<{ txn, events }>` and `snapshot: Option<SnapshotStep>`, changelog only); the commit is rejected (`Fenced`) if the table's latest **own** marker epoch is
   greater than `owner_epoch` (clustering sink-side fence, `Clustering_Architecture_Research.md` §5.5).
4. **Read markers from the latest commit authored by this application** — foreign commits (external
   compaction/OPTIMIZE, expire) carry no marker; reading "the latest commit" would silently disarm the
   fence (gap DA-X-10). Walk back to the last own commit, or use a carrier persisted in table state.
5. **Evolve schemas within declared capabilities** — `evolve(delta)` returns `Applied`, `Degraded`
   (e.g. Delta soft-drop, with warning + metric) or `Unsupported` (→ halt the table,
   `Schema_Change_Detection_and_Evolution.md` §7).
6. **Map logical → physical types** (Hop 3, `research/Type_Mapping.md`) inside the sink; the
   accumulator never knows the target format.
7. **Tolerate unmaintained tables** — never assume compaction/expiry has run.

Outcome per table: `Committed{version, cost}` | `SkippedCovered` (position guard) | `Fenced` (stop
the pipeline; lease lost). `cost` is the files the commit rewrote and the table's files after it, as
far as the sink counts them. On request, a sink also reads a table's facts: its version, files,
their size and its rows (Delta: from the files' statistics), for the table's page.

**Position guard (mirror: an optimization, not correctness):** before committing a table, the sink reads that
table's own `committed_position` marker — an **engine-tagged** value (PG LSN, or **canonical GTID-set**
string). If `committed_position.covers(flush.last_change_for_table)` (PG: `≥`; MySQL: GTID **subset**)
the table is already committed and is skipped. `last_change_for_table` is the commit position of the
flush's last transaction that wrote the table, not the flush frontier: a replay's flush may read past
the marker (a keep-alive, another table's transaction) while carrying only transactions the table has.
A snapshot change set (a chunk's rows, flagged
`snapshot`, or a job's `truncate` with no rows) is never skipped: its rows are read now, at a frontier the marker may already cover; the
fence still applies. A split slice (`split` set) ends at its transaction's
pinned start and carries the transaction's identity (`split.txn`); a slice is skipped only when
the stored position has landed that transaction (below). The pinned start and the stored position
are never compared with each other: both are frontiers a keep-alive may have moved (DA-SINK-20).
Re-applying a slice whose transaction hasn't landed is an idempotent upsert. On commit, the new value is the `union` of the prior value
and the flush's per-table position. A **reposition** change set (`reposition` set, no rows, no truncate, no split) is never skipped
either, and its commit stores its own position instead of the union: after a source change
(another PostgreSQL system or timeline, another MySQL server in file/position mode) the new
server's positions may sort below the stored markers, and the union would skip its changes.
A truncating job of a log source commits one per table it emptied (On-Demand Snapshot, step 2),
and a start of a log source one per mirror table it replays with the marker past the checkpoint
(Phase 1).
A recovery from a changed source commits one per table the sink holds, and per table the pipeline
resolves or has a cached schema for, under the key the table was made with; a table whose
reposition the sink refuses for good halts `SINK_REJECTED` (DA-SRC-32), and stays halted while the
sink holds it, tracked or not: no later start from the same server repositions it, so only a
snapshot job's copy of it, or the table gone from the sink, ends the halt (DA-SRC-37). Each is
fenced like any commit, before the checkpoint naming the new server is saved and the stream
starts. The pipeline **resume checkpoint** persisted to state storage is the
**laggard** across all tracked tables (PG `min` / MySQL set-intersection); tables ahead skip via the
guard or are absorbed by idempotency. The epoch rejects a zombie writer; the position skips done work.
See `research/Delivery_Guarantee_and_Position_Guard.md` (G-14).

**A transaction's identity, and when it has landed.** Every event carries its transaction's
identity (`CdcEvent.source_pos`), known from the transaction's first message: PostgreSQL its
commit LSN (`Begin.final_lsn`); MySQL and MariaDB with GTIDs its GTID; file/position mode its
start position. A stored position has **landed** a transaction when it is strictly past the
identity for PostgreSQL and file/position mode, and when the GTID is in the set with GTIDs.
Strictly: a delivered PostgreSQL transaction's commit position (`end_lsn`) equals the next one's
commit LSN whenever their commit records are adjacent (probe K11, DA-SINK-21), and in
file/position mode positions are contiguous; a stored position never falls inside a transaction. A slice's `txn_start` is
not an identity: it is the accumulator's frontier, which a keep-alive may have moved, and a replay
from an earlier checkpoint may see other keep-alives or none. This rests on the property the
committed-transaction guard already uses: a position the stream has passed covers every
transaction delivered before it and none delivered after it.

**Changelog guard (correctness, Q-SS-1).** `append` guards per transaction, after the fence:
- a transaction the stored position has landed is dropped, a slice's open transaction included;
- when the stored marker pins a transaction (`pin = { txn, events }`) and the log holds that
  transaction, its first `events` row events, counted from the transaction's first, are dropped.
  No other transaction is trimmed, whatever the log's range.

A reposition is never guarded. A snapshot log is guarded by its step, not its position (its rows
are read now): it is dropped whole when the stored marker's step covers it, the same job's `T` or
a chunk of the same run that doesn't start past the stored one's start. The stored step is the
last snapshot log's: an append without one carries it on. A log with nothing left is `SkippedCovered` and
changes nothing. Otherwise the stored position becomes the union of the prior one and the log's
end (a reposition: its own), and the pin becomes the log's open transaction, with its row events
up to the log's end, when the log ends in a slice, and none otherwise. A sink that doesn't declare
`changelog` refuses the pipeline at start (Phase 0).

### Iceberg realization (`sink.type: iceberg`)

> **Capability note.** Mirror mode needs a delete-capable Iceberg commit (row-delta / overwrite). No
> published iceberg-rust version provides one (gap DA-SINK-1i); until one does, the Iceberg sink does
> not declare the `mirror` write mode and an Iceberg `mirror` pipeline is refused at pipeline start.

```
For each TableChangeSet:
│
├─► Schema reconciliation: load current Iceberg schema; apply pending evolution via evolve()
│
├─► Parquet encoding (spawn_blocking — CPU-bound): zstd; row group aligned to batch size
│
├─► Object storage write (OpenDAL): PUT data/<uuid>.parquet (+ equality-delete files)
│
├─► Manifest entries: path, size, row count, per-column statistics
│
└─► Iceberg transaction commit (catalog CAS on the metadata pointer):
    REST: conditional HTTP PUT · Glue: UpdateTable with expected version ·
    file-based: atomic rename or conditional PUT → flush_confirmation(lsn)
```

Realization of the contract:

1. **Key** by `identifier-field-ids` (top-level, primitive, NOT NULL, non-floating;
   `research/Ghost_Row_Dedup_and_Primary_Keys.md`, G-13).
2. `upserts` → equality-delete(key) + one data record; `deletes` → equality-delete only.
3. **Sequence** the equality-delete file with the **enclosing commit's** data-sequence-number so the
   strictly-less-than rule purges prior-commit versions but spares the same-commit insert.
4. **Route partition-scoped deletes by the before-image** (old partition) when a partition-source
   column changes (`research/Iceberg_Partitioning_and_Layout_Evolution.md`, G-24).
5. **Marker carrier:** snapshot summary `cdc.owner_epoch` + `cdc.committed_position` + `cdc.pipeline`,
   re-asserted on every commit (summaries are per-snapshot, not inherited). The epoch is also written
   to the **`cdc.owner_epoch` table property in the same transaction**; the fence reads the **table
   property** (authoritative — survives foreign commits and snapshot expiry), falling back to the
   latest snapshot **authored by this application** if the property is absent. The position guard
   reads `cdc.committed_position` from the latest own snapshot (walk-back by `cdc.pipeline`); none
   retained ⇒ not covered (`Clustering_Architecture_Research.md` §5.5,
   `Delivery_Guarantee_and_Position_Guard.md` §3, gap DA-X-10).
6. **TRUNCATE:** overwrite-to-empty.
7. **Maintenance:** external (`research/Iceberg_Maintenance.md`, G-25).

### Delta Lake realization (`sink.type: delta`)

One **MERGE** per table per flush (delta-rs, DataFusion engine), proven by
`prototypes/delta-capability/` (P1–P7).

```
For each TableChangeSet:
│
├─► if truncate: DELETE (no predicate) — metadata-only removal of all files
│
├─► MERGE source = upserts ∪ deletes, with boolean __data_avalanche_del
│   (deletes carry identifier + before-image partition columns; other columns NULL)
│
├─► MERGE INTO target t USING source s ON t.<id cols> = s.<id cols>
│       [AND t.<part> IN (s.<old part>, s.<new part>) — pruning only, when partitioned]
│     WHEN MATCHED AND s.__data_avalanche_del          THEN DELETE
│     WHEN MATCHED AND NOT s.__data_avalanche_del      THEN UPDATE SET <all columns>
│     WHEN NOT MATCHED AND NOT s.__data_avalanche_del  THEN INSERT <all columns>
│
└─► commit (put-if-absent of _delta_log/<N>.json; conflict checker on retry) carrying:
      txn { app_id: "data-avalanche/<pipeline_id>/owner", version: owner_epoch }  ← fence carrier
      commitInfo { "data-avalanche.committed_position", "data-avalanche.owner_epoch",
                   "data-avalanche.pipeline" }                                   ← position carrier
    → flush_confirmation(lsn)
```

Realization of the contract:

1. **Fence:** pre-check the table's `txn` version for the owner `app_id`; `> owner_epoch` → `Fenced`.
   A concurrent commit carrying the same `app_id` makes a stale writer's commit fail
   (`ConcurrentTransaction`). The `txn` version lives in table state, so it survives foreign commits.
2. **Position:** read `data-avalanche.committed_position` from the latest own `commitInfo` (walk back).
3. **No ghost-row hazard:** Delta has no equality deletes; MERGE rewrites the touched files, so there is
   no sequence-number rule to engineer around. A PK-changing UPDATE is delete(old) + upsert(new) in the
   same MERGE; a partition-changing UPDATE is matched by key across partitions.
4. **Cost model:** each flush rewrites every data file whose key range contains a changed key —
   proportional to change volume for time/sequence-correlated keys, approaching a full-table rewrite
   for uniformly spread keys (probe P6: 1M rows / 40 files, 5k random updates → 40/40 files
   rewritten). v1 exposes `data_avalanche_sink_merge_files_rewritten` / `data_avalanche_sink_merge_rows_copied`; a
   deletion-vector writer is the post-v1 fix (D-MS.15).
5. **Table creation:** column mapping **off** (delta-rs 1.0 refuses ADD COLUMN under column mapping),
   deletion vectors off, `delta.checkpointInterval` / `delta.logRetentionDuration` from `sink.delta`.
6. **Maintenance:** checkpoints and expired-log cleanup as post-commit hooks (built-in);
   OPTIMIZE / VACUUM external.

**Changelog mode (`write_mode: changelog`).** One append per table per flush, no MERGE:

```
For each TableChangeLog (after the fence and the changelog guard):
│
└─► write(events, SaveMode::Append) — one commit (put-if-absent of _delta_log/<N>.json) holding
      the add actions,
      txn { app_id: "data-avalanche/<pipeline_id>/owner", version: owner_epoch }  ← fence
      commitInfo { "data-avalanche.committed_position", "data-avalanche.owner_epoch",
                   "data-avalanche.pipeline",
                   "data-avalanche.pin": { "txn", "events" },
                   "data-avalanche.snapshot": { "job" } | { "run", "rows_before", "cursor" } }
                                                        ← position, pin and snapshot step carrier
    (a log with no row left, a reposition: the txn and commitInfo alone)
```

1. **Table layout:** the source columns, all nullable; the lineage columns;
   `__data_avalanche_before`, a nullable struct of the source columns (the before-image the
   source sent); `__data_avalanche_unchanged`, `list<string>`, the columns still masked (their
   value NULL), NULL when none. The table property `data-avalanche.write_mode: changelog`
   records the mode; a table keeps it, and a commit or append of the other mode is refused
   (`SINK_REJECTED`).
2. **Marker:** the pin is written only with a position, on an append that ends in a slice. The
   snapshot step is written with a position too, and every later append carries it on. The
   walk-back reads both from the latest own `commitInfo`. When the log no longer holds an own
   commit (another writer's expired-log cleanup, or past the walk-back's 1000 commits), the append
   is refused (`SINK_REJECTED`): without the marker the guard can't tell what the table holds
   (DA-SINK-22; a `domainMetadata` carrier needs a writer feature delta-rs can't write yet, probe
   P12). A mirror MERGE goes on, being idempotent.
3. **Schema evolution:** an added column is added to the source columns and to the
   before-image struct, in one metadata-only commit; older files read NULL for it. Drop and rename
   as in mirror mode.
4. **Cost:** an append writes only its events: no file is read or rewritten, and the node's MERGE
   limit doesn't apply.

### Object-store realization (`sink.type: object_store`)

Change files in the bucket, changelog mode only (probes O1, O3; M19e). One append per table per
flush:

```
For each TableChangeLog (after the fence, the pending cleanup and the changelog guard):
│
├─► CAS marker: owner_epoch, pending { epoch, sequence + 1, files }   ← intent
├─► PUT <schema>/<table>/dt=<day>/part-<sequence+1>-e<epoch>.<ext>    ← one per UTC day of _ts
└─► CAS marker: sequence + 1, position, pin, snapshot, pending: none  ← commit point
    (a log with no row left: nothing; a reposition: the commit alone, its sequence unchanged)
```

1. **Marker:** `<schema>/<table>/_data_avalanche/marker`, a JSON document beside the data,
   written by compare-and-swap. It holds the pipeline, the owner epoch, the append sequence, the
   position, pin and snapshot step, the table's key and schema, the pending files, and a claim
   count, raised by every claim and every reposition: an S3 version is the content's hash, so
   neither may write bytes the document held before. A table holding another pipeline's marker is
   refused (`SINK_REJECTED`).
2. **Crash and zombie:** an append that finds the pending files of an earlier attempt first claims
   the marker (a CAS of its own owner epoch and a raised claim count, the pending kept), then
   deletes them, so no writer of an older epoch can still commit them. A commit CAS whose outcome
   is unknown deletes its files only when the marker's sequence is below its own: they may be
   committed. A file's name carries the writer's epoch, so a fenced writer's file never replaces
   the owner's. Each worker of a lease term has an epoch of its own: the controller raises the
   lease's before it starts another, so what a worker that was cut off still uploads never
   replaces a later one's file either (DA-SINK-28). A lister's committed files: those whose
   sequence is at most the marker's and, of those sharing a sequence, the highest epoch's. Atomic
   visibility is given to readers of the marker, not to readers that only list.
3. **Files:** the row envelope (Hop 3c) in `sink.object_store.encoding`. `time` is text in
   Parquet and Avro, and `uuid` is text in Parquet.
4. **Schema evolution:** an added column is in later files; drop and rename are `Degraded` (later
   files lack or rename the column); any other change halts.
5. **Cost:** an append writes its own events; no file is read or rewritten. Compaction and expiry
   are external.

### Kafka realization (`sink.type: kafka`)

Debezium change events in Kafka topics (probes K1–K5; M20c), or in mirror mode upsert topics
(probe K13; M20f). One Kafka transaction per table per flush:

```
For each TableChangeLog (after the fence and the changelog guard):
│
├─► begin_transaction
├─► the events → the table's topic (sink.kafka.topic filled in), in order
├─► the marker record → the markers topic, partition 0
├─► every delivery awaited
└─► commit_transaction                                                ← commit point
    (a log with no event left: nothing; a reposition: the record alone)
```

1. **Marker record:** in the pipeline's markers topic (`sink.kafka.markers_topic`, by default
   `<prefix>._data_avalanche_markers`), compacted, one partition, the pipeline's own. Its key is
   `["<pipeline>","<schema>","<table>"]`; its value a JSON record of the pipeline, the owner epoch,
   the append sequence, the position, pin and snapshot step, and the table's topic, key, encoding
   and schema.
   A table exists for the sink when its record does; another pipeline's records are skipped. A
   table's topic doesn't change: a template that now names another topic halts the table
   (`SINK_REJECTED`).
2. **Fencing:** one transactional producer per pipeline, `transactional.id =
   data-avalanche-<pipeline id>`. Its `init_transactions` at the writer's start fences every older
   producer of the pipeline and aborts its open transaction; a fenced producer's writes end
   `Fenced`. The record's owner epoch fences a restarted zombie.
3. **The start's read:** after `init_transactions`, the markers topic is read to its end with
   `read_committed` and kept while the producer lives (the pipeline writes one table at a time).
   Any failure in a transaction that isn't a fence or a refusal drops the producer: the next
   start's read says whether its commit landed, so a lost answer is `SkippedCovered`, not a
   duplicate. A reader (the API's table facts) never builds a producer, which would fence the
   writer: it reads the markers afresh.
4. **Messages:** `debezium_json`, or with `encoding: avro` `debezium_avro`, or with
   `encoding: protobuf` `debezium_protobuf` (Hop 3c), the `source` block from the source's facts
   (Phase 0, step 4). An event read from Kafka, which no Debezium connector writes, carries a
   block of our own, `io.data_avalanche.connector.kafka.Source`: connector `kafka`, `version` the
   data-avalanche that wrote it, Debezium's common fields (`db` the source's topic prefix), then
   `schema`, `table`, and the `topic`, `partition` and `offset` of the message it was read from. A
   snapshot job's truncate, which no message carried, has a null `partition` and `offset`.
   In Avro and Protobuf the log's key and value schemas are registered first
   (Protobuf's as `schemaType: PROTOBUF`), under the subjects `schema_registry.subject_strategy`
   names, each (subject, type, schema) once per process; every registry call comes before
   `begin_transaction`. A schema the registry refuses halts the table (`SINK_REJECTED`, the
   registry's reason); a registry that doesn't answer is retried. A table's encoding doesn't
   change: another one halts it. In Protobuf an array holding a null halts the table: a repeated
   field can't hold one. Per-key
   order within a partition (the Java client's murmur2 partitioner); a tombstone
   after each delete of a keyed table (`tombstones`); a keyless table's and a truncate's messages
   have a null key, which a compacted topic refuses: a keyless table on one halts, and a truncate
   isn't produced there. When tables share a topic (a template without `{schema}` or `{table}`),
   each key also carries `__dbz__physicalTableIdentifier`, the table's `<prefix>.<schema>.<table>`,
   as Debezium's topic router writes it. A message over `max_message_bytes` halts its table before
   the transaction.
5. **Schema evolution and cost:** each message carries its own schema (`schemas`;
   `Schema_Change_Detection_and_Evolution.md` §7.1.4). An append writes its own events; nothing is
   read or rewritten. Consumers read with `isolation.level=read_committed`, and an open
   transaction stalls them on its partitions for up to `transaction_timeout` (K4).

**Mirror mode (`write_mode: mirror`, M20f).** A `TableChangeSet` is committed as changelog's log
is appended: one transaction of the set's messages and the marker record, after the fence and the
guard (a marker that covers the set's position: `SkippedCovered`), items 1–3 and 5 unchanged.
1. **Messages:** `upsert_json`, `upsert_avro` or `upsert_protobuf` (Hop 3c, upsert topics): the
   deletes first, each a tombstone (the key, a null value), then each upserted row, keyed by its
   identifier, its value the row alone as Debezium's `ExtractNewRecordState` writes it at its
   defaults (`<topic>.Value`; in Avro and Protobuf registered as item 4 says). The value has the
   set's own columns: a column dropped since is no longer in it. A cell PostgreSQL left out
   (unchanged TOAST) carries `__debezium_unavailable_value`. No headers are written.
2. **Truncate:** a set that truncates, a snapshot job's truncate among them, halts the table
   (`SINK_REJECTED`) and writes nothing: Kafka can't clear a topic, and the sink doesn't know
   every key the topic holds. A snapshot job that truncates is refused before it is recorded
   (On-Demand Snapshot Flow, step 1), so the truncate that halts a table is the stream's. The
   way out: delete the table's topic and create it again, compacted, then copy the table with a
   snapshot job without `truncate`, which clears the halt (on a topic tables share, every table
   on it).
3. **Topics:** a table needs an identifier (a keyless one halts). A topic the sink creates is
   compacted (`cleanup.policy` `compact`) unless `topic_config` sets `cleanup.policy`; an existing
   topic that isn't compacted is used, with a warning.
4. **The mode is the table's:** the marker record keeps the write mode the table was created
   with (a record without one, written before M20f, is a changelog's), and a pipeline of the
   other mode halts the table (`SINK_REJECTED`).
5. **A set without rows** (a reposition, say) writes the marker record alone. A set whose
   position the stored marker covers writes nothing (`SkippedCovered`).

---

## Phase 5 — Offset Acknowledgment

After receiving `flush_confirmation(lsn)` from the sink writer:

**PostgreSQL:**
```
1. Update local confirmed_flush_lsn = lsn
2. Persist confirmed_flush_lsn to state storage
3. Send StandbyStatusUpdate to PostgreSQL:
   write_lsn  = lsn  (data written to local buffer)
   flush_lsn  = lsn  (data durably committed to the sink)
   apply_lsn  = lsn
4. PostgreSQL advances the slot's confirmed_flush_lsn
   → WAL before this point can now be reclaimed
```

Persist before acknowledging (Q-M5-14): the slot must never be confirmed past the persisted
checkpoint. A slot confirmed past it has released WAL the pipeline may still need, so the next
start treats the position as lost (`Postgres_Slot…` §1: re-snapshot under `managed`, refuse under
`require_existing`). A crash between steps 2 and 3 only re-sends the acknowledgment.

**MySQL / MariaDB:**
```
1. Update the local position to the flush frontier (MySQL gtid_executed set / MariaDB GTID
   position / binlog file:pos)
2. Persist it to state storage (replication/position.json)
   (the binlog has no server-side acknowledgment — the persisted position is the resume point)
```

**Kafka:**
```
1. Update the local position to the flush frontier (each partition's next offset and
   fingerprint)
2. Persist it to state storage (replication/position.json)
3. With source.kafka.commit_offsets, commit it to the consumer group (for lag tools; the
   persisted position is the resume point)
```

**Checkpoint rule (all sources).** The resume checkpoint is the **flush frontier**: the stream
position up to which every complete transaction was part of this flush. It is persisted only after
**every table in the flush** reports `Committed` or `SkippedCovered`; each table's
`committed_position` is set to that frontier, including tables no transaction touched. (Recording
only the positions of transactions that touched a table would let an idle table pin the resume
point forever and block PG WAL release.)

The state storage write (step 2 for every source) is the crash-safe checkpoint. On restart, the pipeline resumes streaming from the last persisted position, replaying any events not yet flushed. Idempotent sink commits (and the Phase 4 position guard) absorb the resulting duplicates.

**Only the owner writes the state.** Right before every state write, and after the read a conditional write
rests on, the worker asks whether it still holds the lease; once it doesn't, it writes nothing and stops. So a
former owner never replaces what its successor wrote, neither directly nor by trying a lost race again
(DA-CLUS-16).

---

## State Layout in Cloud Storage

Per-pipeline state is rooted at the **per-pipeline state location** — `state.prefix` (or `sink.prefix`),
which defaults to the pipeline `id` (see `Configuration_Specification.md` §10). The state is already
per-pipeline-scoped by that prefix, so there is **no** redundant `pipelines/<id>/` parent segment; the
files sit directly under the per-pipeline root. Cross-pipeline data (config generation, cluster anchor,
membership, the lease registry) lives separately under `globals.state` per
`research/Clustering_Architecture_Research.md` §12.

```
<per-pipeline state location>/                   (state.prefix | sink.prefix, defaults to pipeline id)
├── pipeline-state.json                          — overall pipeline state version + recorded `sink_type`
│                                                  (resume refuses a mismatch with `sink.type`)
├── status.json                                  — the owner's view: holder, owner epoch, actual state, error,
│                                                  halt code, degraded; written by the lease holder when it
│                                                  changes, read by every node's API under the live lease's epoch
├── requests.json                                — the last restart and the last flush asked through the API,
│                                                  each `{id, at}`; the owner takes an id it hasn't seen in its
│                                                  lease term
├── replication/
│   ├── slot.json                                — PG: slot name, confirmed_flush_lsn (`0/0`: the intent to
│   │                                              create the slot, written before a managed first start)
│   └── position.json                            — MySQL/MariaDB: tagged position (`mysql-gtid:…` /
│                                                  `mariadb-gtid:…` / `binlog:<file>:<pos>`) + the
│                                                  source server identity (file/position mode);
│                                                  Kafka: `kafka:<topic>/<partition>=<next>@<ms>,…`
│                                                  + the cluster id
├── schemas/
│   └── <schema>.<table>.json                    — the table's schema as of the checkpoint (columns, identifier,
│                                                  source id); written after the checkpoint that covers a
│                                                  change; finds a table dropped and re-created while down
├── halts.json                                   — halted tables: table, code, detail, `at` (the sink holds
│                                                  the table's changes through it), and when each halt
│                                                  began (`since`, written only when there is one);
│                                                  written before the next checkpoint; a halted table
│                                                  stays halted at start
├── dumps.json                                   — the tables a `dump_*` mode dumped or stopped, or a
│                                                  start left out, and no start has streamed since
│                                                  (Phase 0 step 2 ‡);
│                                                  written before the next checkpoint
└── snapshots/
    ├── <schema>.<table>.json                    — per-table snapshot state (a `.`, `/`, `%` or control character
    │                                              inside a name is escaped as `%XX` in the file name)
    │   {
    │     "version": 1,
    │     "table": { "schema": "public", "name": "orders" },   // verbatim
    │     "status": "in_progress",                // none | in_progress | completed | broken
    │     "start_position": "pg:0/1A2B3C4",       // tagged SourcePosition; MySQL/MariaDB forms too
    │     "cursor": {                             // resume point (Snapshot_Resumability §2);
    │       "key": [ {"col": "id", "val": 4530000, "type": "int8"} ],   // null before the first
    │       "chunk_size": 10000,                  //   chunk and once completed
    │       "rows_done": 4530000,
    │       "collation": null                     // pinned binary collation when a key column is text
    │     },
    │     "row_count": null,                      // set on completion
    │     "completed_at": null                    // set on completion
    │   }
    ├── ...
    └── jobs/<job_id>.json                        — on-demand snapshot jobs, id <pipeline_id>~<suffix>
                                                    (tables, each with its status, rows_done and
                                                    error; status; requested_at/by; finished_at;
                                                    error); survive restart and failover
```

---

## On-Demand Snapshot Flow

Triggered via the management REST API (`POST /v1/pipelines/{id}/snapshots`; see `System-Overview.md`
endpoint table):

```
Request payload: { tables: ["schema.orders", "schema.products"], truncate: false }
                  (exact table names, no globs; may include tables not in pipeline config;
                   truncate: empty each table's sink table first, default false)

1. Validate: tables list non-empty, no globs; no `truncate` on a Kafka mirror pipeline, whose
   upsert topics can't be emptied (`422`; the way out is the Kafka realization's mirror item 2).
   Persist a job record snapshots/jobs/<job_id>.json (status queued) and request a restart of the
   pipeline's worker under the job's id before responding.
2. The owner takes the restart at its next poll; the new worker's Phase 0 snapshots each table from
   its first row, a halted one with its halt cleared and its target baselined to the queried
   schema (Schema_Change_Detection_and_Evolution.md §8.2). The stream resumes from the confirmed
   position, as after any restart. For each table: run the Phase-1 chunk loop (watermark lw/hw +
   keyset chunks) WITHOUT pausing the stream. Tables already in the streaming set keep streaming;
   the snapshot reconciles against the live stream exactly as at startup. On a source whose snapshot
   replays its log (Phase 1), each table's log is replayed from its start instead, a copy's too,
   with no live changes after its replay. The start records, for each table it takes, when the
   copy began, the source's estimate of its rows (PostgreSQL
   `pg_class.reltuples`, MySQL `information_schema.TABLES.TABLE_ROWS`; none when the source has
   none or can't say, which doesn't fail the start) and the halt it cleared. A `truncate` job first
   empties each of its tables' sink table: a snapshot change set with `truncate` and no rows,
   committed (fenced) before the start records the table running, so a crash in between empties
   it again and a restart after it resumes the copy without emptying it. On a source whose snapshot
   replays its log, the emptied table's marker then goes back to the checkpoint (a reposition,
   Phase 4): the replay ends there, and the changes from there to the old marker come live, where the
   guard would skip them. In changelog mode the
   emptying is a `T` event recorded with the job's id: a restart that repeats it finds the table
   holds it and appends nothing (of two truncating jobs asking for a table, the lower id's). A
   keyless table isn't copied: the job fails it, clearing its halt if it had one: the table streams
   from the job's start, and its log lacks the changes made while it was halted. A `truncate` job
   doesn't empty it.
3. Tables not in the pipeline config: snapshot is written to the sink but the table is not added to
   the pipeline's streaming set. Such a table is described by its exact name and copied: read
   chunk by chunk, never streamed, so not reconciled.
4. Update snapshot_status = completed in state storage. The owner follows each table to completed
   or failed (a halt), from the table's snapshot state, and ends the job (completed, or failed with
   the error).
5. Return the snapshot job ID; status via GET /v1/snapshots/{job_id}, all jobs of a pipeline via
   GET /v1/pipelines/{id}/snapshots.
```

Jobs are persisted in the per-pipeline state location, so they are **listed after a restart or a
failover**. A job that was running continues on the (new) owner from the persisted per-table chunk
cursors, like the Phase-1 snapshot does after a crash.

**Cancel and retry.** `POST /v1/snapshots/{job_id}/cancel` records the cancel in the job (who,
their role, when, why) and asks the pipeline's worker to restart, as a job does; the job reads
`cancelling` until a start takes the cancel. That start's Phase 0 neither starts nor resumes the
job's tables. A queued table ends `cancelled`, as it was. A running table ends `cancelled` too, and
**a cancel puts it back where it was before the job; where it can't, the table halts**,
`COPY_CANCELLED`, naming the job, until a new job copies it:

- A table that was whole, and that the copy only wrote over, streams on. Its snapshot state is
  abandoned.
- A table the pipeline owed a copy of its own is copied on as its snapshot mode has it, from where
  the job got to (Phase 0 step 2 ¶), also when the job had emptied it. That is a first copy, or one
  after a gap, unfinished when the job took it over, or a table the config took while the job copied
  it. Under `never` its gap is told (§).
- A table whose copy took what only a whole copy gives back halts: one the job's start had brought
  back from a halt (its stream position may predate its rows); one that was whole and that a
  truncating job had begun to copy; and, in mirror mode on a source whose log is the table's
  history, one that was whole and that the job had begun to replay, which writes a row's past
  versions over its newer one. A second job that takes such a copy over answers for it: its cancel
  halts the table too.

Only a table the pipeline replicates halts. A job's copy of a table outside the config is abandoned;
where it left a table the pipeline had tracked, or a Kafka topic, incomplete, an unfinished snapshot
stays on record, so the start that takes the table into the config copies it, or, under `never`,
tells its gap. The start that begins a job's copy notes on the job what a cancel would do, before
the table's snapshot state changes.

A table whose copy completed before the start took
the cancel ends `completed`. With no worker running (a stopped pipeline, or one whose lease no
node holds), the next start takes the cancel. `POST /v1/snapshots/{job_id}/retry` asks a new job
of an ended job's tables, those that didn't complete unless it asks for all, and records the job
it retries.

There is **no stream pause and no `pause_lsn + 1` assumption**: watermarks reconcile re-snapshotted
rows against concurrent changes, and idempotent upserts mean re-reading existing keys re-writes the
same rows. A job without `truncate` never empties the target: a row deleted at the source while the
table wasn't streamed stays. With `truncate`, such a row goes, at a price: the sink table is empty,
then partly copied, until the job completes (DA-SNAP-15). This is also the mechanism for **re-snapshot-after-unsafe-DDL** (`Schema_Change_Detection_
and_Evolution.md` §8.2).

---

## Error Paths & Recovery

A failure worth another try is retried, and the pipeline's status says so while it is: a
Phase 0 source or sink call, a commit or a state write that fails transiently carries its last
error as the status's `degraded` (`status.json`, the API, the `pipeline.degraded` event) until
the call goes through, which clears it. A retry clears only the error it showed. A stream that
reconnects (below) shows its error in the worker's phase instead. A pause between two tries
ends once the worker is asked to drain: the worker then stops as drained, with what it saved.
A flush already handed to the sink is the exception: it goes on trying until the owner's drain timeout.

### Source Disconnect

```
Replication stream error / TCP timeout
│
├─► Close connection
├─► Exponential backoff (initial 1s, max 60s, jitter)
├─► Reconnect and re-authenticate
└─► Resume from last confirmed_flush_lsn (PG) or the persisted MySQL/MariaDB position
    ─ any events since last confirmed position are replayed
    ─ idempotent sink commits (+ Phase 4 position guard) absorb previously flushed events
    ─ file/position mode: a reconnect that reaches another server (Phase 2b) halts under
      binlog_purge_action: error, and reruns Phase 0 under re_snapshot
    ─ PostgreSQL: a reconnect that reaches another system, or an earlier timeline of the same
      one (Phase 2a), halts under source_change_action: error, and reruns Phase 0 under
      re_snapshot, before a lost slot is dropped or made again there; a reconnect to the same
      system on a later timeline reruns Phase 0 under either action: the start continues the
      stream there if the slot followed (DA-SRC-33), else halts (or recovers) as
      source_change_action says
    ─ Any source: three Phase 0 reruns in a row for a server change, each within 10 minutes of
      the one before and none with a durable checkpoint past its start, halt the pipeline with
      the change's code, naming the alternation: the address reaches more than one server
      (DA-SRC-34, DA-SRC-38)
```

### Sink Commit Failure

```
Sink commit error (network, commit conflict, storage/catalog error)
│
├─► Transient: retry with backoff (1 s → 60 s, jittered), without limit; status DEGRADED while
│   retrying; the full buffer (`buffer_capacity_rows`) stops reading the source meanwhile
├─► On commit conflict (concurrent writer):
│   ├─► Iceberg: re-load table metadata, re-check marker, re-pin, retry the commit
│   │   (the commit is pinned to the base the marker was read from — assert main unchanged;
│   │    iceberg-rust's own reload-and-reapply would rebase a stale zombie: DA-X-11)
│   └─► Delta:   re-load snapshot, re-check marker, retry the MERGE
│       (ConcurrentTransaction on the owner app_id ⇒ another owner committed ⇒ Fenced)
├─► On Fenced: stop the pipeline immediately (lease lost; Clustering §19)
├─► Permanent (the sink refuses the table's changes): halt that table (SINK_REJECTED), record the
│   halt before the next checkpoint; the other tables go on
├─► NoTable, or any other error: stop the pipeline; record the error
│   └─► Alert via metrics (pipeline_status gauge = error)
└─► On restart: replay from last confirmed_flush_lsn
```

### Worker Failure

```
Node dies (SWIM detects via failed probes → marks dead)
│
├─► Gossip propagates dead state to all peers
├─► All peers independently recompute consistent hash ring
│   └─► dead node's pipelines are distributed to next-clockwise live nodes
│
└─► New owner starts each inherited pipeline (Phase 0):
    ├─► Reads state from cloud storage
    └─► Resumes from last confirmed_flush_lsn / persisted MySQL position
        (a changed source server: source_change_action / binlog_purge_action, Phase 2a/2b)
        (worst-case replay = time since last checkpoint write)
```

**A panic** in a worker, or in a task of it, ends the worker. Its controller starts it again from the
checkpoint, after the restart backoff; the third such end in a row, none with a durable checkpoint past its
start, puts the pipeline in `ERROR` with the panic's message. A controller that ends on its own is started
again on its node: at once, then after a delay that grows to 60 s. A node whose gossip, reconciler, config
watch or API server ends on its own stops, as on a shutdown, and exits with `1`, for its supervisor to
start it again (DA-OPS-20). It hands off its pipelines where it still can: without its gossip it drains
and releases them at once, and without its reconciler their leases expire.

**Desired-state survives failover.** Each pipeline's `desired_state` (`RUNNING`/`PAUSED`/`STOPPED`) is
persisted in per-pipeline state. The new owner reads it and reconciles — a paused pipeline stays paused,
a stopped one stays stopped. `PAUSE` and `STOP` **flush to a clean transaction boundary and commit
before settling**, so there is **no in-memory buffer at risk** during failover or restart; a config
reload does **not** resurrect a paused/stopped pipeline (runtime desired-state wins). See
`research/Pipeline_Lifecycle_State_Machine.md` (G-NEW-15).

### Mid-Snapshot Crash

```
Worker killed during Phase 1 (snapshot)
│
└─► On restart:
    ├─► Load state: snapshot_status = in_progress for this table
    ├─► Restore cursor from state storage
    └─► Resume table scan from cursor (not from row 0)
        ─ completed tables skipped (snapshot_status = completed)
        ─ in-progress table resumes from last checkpointed page
        ─ changelog: past a chunk the table holds and the state doesn't record (its marker's step)
```

---

## Concurrency Model: Task Structure Per Pipeline

```
tokio runtime
│
└─► PipelineWorker task
    │
    ├─► SnapshotReader task (temporary, during snapshot phase)
    │   └─► one sub-task per table (parallel table snapshot)
    │
    ├─► ReplicationReader task (persistent, during streaming phase)
    │   └─► single task per pipeline source connection
    │
    ├─► BatchAccumulator task
    │   ├─► per-table RecordBatch builders (in-task state, not spawned)
    │   └─► flush timer (tokio::time::interval)
    │
    ├─► SinkWriter task
    │   └─► per-table commit of the TableChangeSet via the pipeline's sink
    │       (Iceberg: Parquet encode + object write, spawn_blocking for CPU work;
    │        Delta: DataFusion MERGE)
    │
    └─► StateCheckpointer task
        └─► periodic write of confirmed_lsn to cloud storage
            (decoupled from the hot path to avoid S3 write amplification)
```

Shutdown sequence (on SIGTERM or pipeline removal from config):
1. Send shutdown signal to `ReplicationReader` → it stops reading, closes connection
2. `BatchAccumulator` receives channel close → flushes any buffered data
3. `SinkWriter` processes remaining flush, sends final confirmation
4. `StateCheckpointer` writes final confirmed position

---

## Data Lineage Per Row

Every row written to the sink carries these metadata columns in addition to the source table columns:

| Column | Type | Content |
|---|---|---|
| `_op` | `CHAR(1)` | `I` insert, `U` update, `r` snapshot; in `changelog` mode also `D` delete (its values the before-image) and `T` truncate (no values). In mirror mode a delete removes the row. |
| `_ts` | `TIMESTAMP WITH TIME ZONE` | source database commit timestamp |
| `_lsn` | `VARCHAR` | the transaction: commit LSN (PG); its GTID in `gtid` mode (MySQL `uuid:n`, MariaDB `domain-server-seq`); its start position `file:pos` in `binlog` mode; Kafka: the message's partition and next offset (`<topic>/<p>=<o>`); an `r` row's and a job's `T`'s: the frontier's (PostgreSQL: the LSN just before it) |
| `_seq` | `VARCHAR` | per-change source order as fixed-width text that sorts like the source order: PostgreSQL `XXXXXXXX/XXXXXXXX` (upper-case hex, 8 + 8 digits), MySQL/MariaDB `<file index, 10 digits>:<end offset, 20 digits>:<index, 10 digits>` (the change's index among those at the offset) (Phase 2b; on MariaDB's InnoDB binlog it sorts within one connection only), Kafka `<partition, 10 digits>:<offset, 20 digits>` (it sorts within a partition only); an `r` row's and a job's `T`'s: the frontier's (PostgreSQL: the LSN just before it; MySQL/MariaDB: the last commit's); keep-last dedup key (G-13) |
| `_source_db` | `VARCHAR` | `host/database` from pipeline source config; Kafka: the first broker and the prefix |
| `_pipeline` | `VARCHAR` | pipeline name from config |

**Order.** MySQL and MariaDB: `_seq` orders every event. PostgreSQL: `_lsn`, then `_seq`,
compared as LSNs; `_seq` alone orders each key's stream events, but a transaction open across a
chunk's read or a job's start commits after it with changes below it. At an equal place a job's
`T` comes before its `r` rows. Kafka: `_seq` orders each partition's events; events of two
partitions have no order.

These columns enable downstream consumers to reconstruct point-in-time state, detect duplicates (via `_lsn`), and audit change provenance.

---

## Related Pages

- [[Architecture/System-Overview]] — high-level requirements and design decisions
- [[CDC/PostgreSQL-Replication]] — pgoutput protocol internals, slot management
- [[CDC/MySQL-Binlog]] — binlog event types, GTID positioning
- [[CDC/CDC-Overview]] — delivery guarantees, ghost-row hazards
- [[Iceberg/iceberg-rust]] — RecordBatch → Parquet → Iceberg write API
- [[Iceberg/Iceberg-Overview]] — snapshot model, catalog types, maintenance
- `research/Multi_Sink_Architecture_and_Delta_Lake.md` — sink abstraction, Delta Lake realization, capability probe
- [[Arrow/Arrow-Overview]] — RecordBatch structure and columnar format
- [[Distributed-Systems/Gossip-SWIM]] — failure detection and pipeline reassignment
- [[Rust-Infra/Tokio-Async]] — task structure and channel backpressure patterns

## Sources
