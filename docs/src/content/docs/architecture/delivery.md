---
title: Delivery guarantees
description: At-least-once delivery with an exactly-once effect, what makes a replay harmless, and what a reader of the tables can rely on.
sidebar:
  order: 4
---

data-avalanche delivers every change **at least once** and makes the result **as if once**: a
table always converges to the source's rows, however many times a change is replayed.

## Why a replay is harmless

A pipeline replays the changes since its last checkpoint after a crash, a failover, a restart, or
a lost connection. Three things make that safe, the first one alone sufficient:

1. **Idempotent writes.** In mirror mode every table is keyed by its primary key (or `tables.primary_key`), and a
   flush writes each key's last state: an upsert, or a delete. Writing the same change set twice
   leaves the same rows.
2. **The position guard.** Each of the pipeline's Delta commits records the source position it
   covers. Before a commit, the sink reads the table's last own commit (walking past commits other
   writers made, such as an `OPTIMIZE`) and skips a change set that commit already covers.
3. **The epoch fence.** Each commit also records the lease term that wrote it, and a commit from
   an older term is refused: a node that lost its lease while stalled can't write over its
   successor.

## What a reader can rely on

- **Each table's commit is atomic.** A reader sees all of a flush's changes to a table, or none.
- **Each table converges.** After the source stops changing and the pipeline has flushed, every
  table holds the source's rows.
- **No atomicity across tables.** A source transaction that wrote two tables is committed to each
  in its own Delta commit; a reader may see it in one before the other.
- **A row may be rewritten with the same values.** After a replay, a row's Delta file may change
  although its values don't; `_lsn` and `_seq` stay those of the source change.
- **A large transaction may be seen in parts** when `max_transaction_batch_rows` splits it.

## Changelog tables

A pipeline with `sink.write_mode: changelog` appends every change instead of writing each key's
last state ([Changelog mode](/data-avalanche/configuration/sink/#changelog-mode)). An append isn't
idempotent, so there the position guard is what makes a replay harmless: each append records the
source position it covers and, for a transaction committed in slices, how many of its events the
table holds, in the same Delta commit as the events. A replay skips what that commit covers, so
each stream event lands once. A snapshot chunk's append records its step instead (its run, the
rows the run had read before it, the cursor after it), and a truncating job's `T` records the job's
id: a retry of a chunk or a `T` the table already holds appends nothing, and a restart whose saved
cursor lags the table resumes after the chunk it holds.

That needs the pipeline's last commit to the table. A table that doesn't change for longer than
its log retention (`sink.delta.log_retention`, 30 days) while other writers commit to it (an
`OPTIMIZE` job) can lose that commit to their log cleanup; so can one with more than 1000 other
commits after it. Its next change then halts the table with `SINK_REJECTED` instead of risking a
duplicate ([A halted table](/data-avalanche/runbooks/halted-table/)). Keep the log retention of
changelog tables longer than their quietest stretch.

## Object-store files

The object-store sink ([The object-store sink](/data-avalanche/configuration/sink/#the-object-store-sink))
keeps each table's guard in a marker document beside its files. An append first records the files
it is about to write in the marker (a conditional write), then writes them, then records their
sequence and the source position they cover (a conditional write again). A replay skips what the
marker covers, as for a changelog table. A newer lease term's append refuses an older one: the
marker records the term, and a node whose conditional write finds a newer one stops.

The files of an append that didn't commit (a crash) are deleted by the table's next append. A
worker that was cut off can write a file late, after that cleanup: on a stale node that lost its
lease, or on a node that has since started the worker again. That file stays, under a lower epoch,
and the reader's rule excludes it: of the files that share a sequence, only the highest
epoch's count. Until the cleanup a reader that lists the files may see such files; the marker says
which sequence committed. A reposition writes no file and keeps the sequence.

## Kafka topics

The Kafka sink ([its page](/data-avalanche/configuration/kafka/)) commits each table's
messages and its marker record in one Kafka transaction, so a consumer that reads
`read_committed` sees both or neither. The marker records the source position the messages cover,
and a replay skips what it covers, as for a changelog table, in mirror mode too (an upsert topic
appends). The producer's transactional id is the pipeline's: a new owner's start fences the old
owner's producer and aborts its open transaction, and the marker records the lease term, so a
restarted older writer is refused. A commit whose answer is lost is read back from the markers
topic at the writer's next start, and isn't written again.

## From a Kafka source

A [Kafka source](/data-avalanche/configuration/kafka-source/) reads its topics `read_committed`:
a producer's aborted transaction is never read, and an open one is read once it commits. Its
position is each partition's offset, so the position guard skips what a replay of the topic has
already written, as for a database.

The source doesn't recognize a change sent to the topic twice: each message is a change of its
own, ordered by its offset. An upstream that delivers at least once can, after a restart of its
own, send changes again at new offsets:
- **A mirror table converges.** The repeated changes are applied again in their order, so the table
  ends on each row's last state; until the repeats catch up, a row may show an older version.
- **A changelog appends them again**: its readers see those changes twice.

An upstream that writes each change once avoids both: a transactional producer, such as a
data-avalanche [Kafka sink](#kafka-topics), whose consumers read `read_committed`.

## What stops a table instead

When a change can't be applied correctly (an unsafe schema change, a value the table can't hold,
a key column that is NULL) the pipeline **halts that table** and records why: the table keeps the
rows it had, and the pipeline's other tables go on. It never skips the change and carries on. See
[A halted table](/data-avalanche/runbooks/halted-table/).

## Snapshots

A snapshot row is written as an upsert too, and a change streamed while the snapshot runs wins over
the snapshot's copy of the same row (see [Snapshots](/data-avalanche/architecture/snapshots/)). A
snapshot never deletes: a row deleted at the source while its table wasn't being streamed stays in
the lake, through a copy too. To remove such rows, copy the table with a snapshot job asked with
`"truncate": true`, which empties the Delta table first. In a changelog the job's truncate is an
event, appended before the copy's rows; a Kafka upsert topic can't be emptied, so such a job is
refused there ([Snapshot jobs](/data-avalanche/runbooks/snapshot-jobs/)).
