---
title: Upgrades
description: Upgrading the nodes of a cluster, and what v1 does and doesn't promise across versions.
sidebar:
  order: 8
---

:::caution[Read every release's notes]
A release may still change the config, the state it writes to object storage, the management API
or its metrics: data-avalanche makes no compatibility promise across versions yet. Read the release
notes of every version between yours and the target, and the sections below for each, before
upgrading, and keep the old version's image and chart at hand.
:::

## Before

- Check `GET /v1/pipelines`: no pipeline in `error`, no halted table you haven't dealt with.
- Once the first node runs the new version, `POST /v1/config/validate` on it checks your config
  against the new version's rules, before the other nodes roll.

## Rolling the nodes

On Kubernetes, `helm upgrade` with the new chart (or `--set image.tag=<version>`) replaces the pods
one at a time, the highest ordinal first. Each pod hands its pipelines off before it exits, its
pipelines run on the others meanwhile, and they come back once the new pod has been a member for
`rebalance_stabilization`. The chart's `minReadySeconds` paces the rollout so that they have.

Outside Kubernetes do the same by hand: stop a node with `SIGTERM` (or
`POST /v1/admin/shutdown`), wait for it to exit, start it on the new version, wait until
`GET /v1/cluster/status` lists it and its pipelines are back, then the next node.

During the roll both versions run the cluster's one config generation and share its leases. If
the release notes say a version can't run beside its predecessor, stop every node first and start
them on the new version.

## From 1.0 to 1.1: stop every node first

A 1.1 node's gossip packets carry the API address and a keyed hash of the node's config file,
under a new MAC: a 1.0 node can't open them, nor a 1.1 node a 1.0 node's. Rolled one node at a
time, the two versions would see each other as gone, and each would place the pipelines among its
own members only. So stop every node, then start them all on 1.1:

- On Kubernetes, `kubectl scale statefulset <release>-data-avalanche --replicas=0` (the StatefulSet
  is named after the release alone when its name already contains `data-avalanche`), wait until
  its pods are gone, then `helm upgrade`: it scales the StatefulSet back to the chart's `replicas`.
- Outside Kubernetes, `SIGTERM` (or `POST /v1/admin/shutdown`) every node, wait for each to exit,
  then start them on 1.1.

The pipelines stop for as long as no node runs. Each one resumes from its committed position.

## From 1.2 to 1.3: `_seq` and snapshot rows

- A MySQL or MariaDB change's `_seq` gains a third part, `:<index>` (ten digits): the change's
  place among those that share a binlog offset. Rows written before the upgrade keep the two-part
  form, which sorts before any three-part one at the same place. A reader that parses `_seq`
  must accept both. The rows of one multi-row statement shared a `_seq` and now each has its
  own, so a table written by such statements compresses less: in the bench's churn (100 rows a
  statement) each MERGE wrote 14.5 MB instead of 11.1 MB, and took 1.0 s instead of 0.9 s.
- A snapshot row's `_lsn` and `_seq`, and a job's `T`, stand at the frontier (after the changes
  applied before them, before the later ones) instead of at the lowest value. This holds in
  mirror tables too: a row's lineage columns say where in the stream the snapshot read it.
  Rows written before the upgrade keep their old values.
- Mirror pipelines roll as usual, a 1.2 node and a 1.3 node running them side by side.
- A pipeline in changelog mode (`sink.write_mode: changelog`) or on the object-store sink
  (`sink.type: object_store`) goes in a config reloaded once every node runs 1.3 (below): 1.2
  refuses `changelog` (V-089) and doesn't know `object_store`. To go back to 1.2 later, remove
  such pipelines from the config first.

## From 1.3 to 1.4: tables without a primary key

This section applies to any upgrade from 1.3, to 1.4 or to a later release directly.

A changelog pipeline now tracks a table without a primary key. If a pipeline's `tables.include`
patterns match such a table, it starts tracking it after the upgrade, with a warning that the table
isn't copied. On PostgreSQL that happens only for a table with `REPLICA IDENTITY FULL` (or
`USING INDEX`); without it, a table a pattern matched is skipped with a warning, and one named
exactly in `tables.include` halts (`TABLE_NOT_REPLICABLE`). To track it, set the identity
(`ALTER TABLE … REPLICA IDENTITY FULL`): a skipped table is tracked from the next start, and for a
halted one ask a snapshot job for it, which clears the halt and streams the table, with nothing
copied. Mirror pipelines are unchanged.

A pipeline on the [Kafka sink](/data-avalanche/configuration/kafka/) (`sink.type: kafka`) goes in a
config reloaded once every node runs 1.4 (below): 1.3 doesn't know `kafka`. To go back to 1.3
later, remove such pipelines from the config first; their topics and their markers topic stay on
the Kafka cluster.

To go back to 1.3, first exclude those tables from the pipeline: a 1.3 node can't read a keyless
table's cached schema, so the pipeline doesn't start there. Then remove their schema documents under
the pipeline's state location, `schemas/`.

A table a `dump_*` snapshot mode copied or stopped is now recorded in `dumps.json` under the
pipeline's state location, and a start that streams it under another mode copies it again
(`initial`, `always`) or warns that its changes before now are missing (`never`). The file is new
and a 1.3 node never reads it, so a rollback leaves it in place without effect. If a table listed
there is switched to a streaming mode and streamed under 1.3, delete `dumps.json` (or remove the
table from it) before upgrading to 1.4 again: otherwise that start snapshots the table again under
`initial` (a changelog gets a second copy of its rows; a table without a primary key is only warned)
or warns falsely under `never`.

A table a 1.3 pipeline dumped and then already switched to a streaming mode before the upgrade
isn't caught, by 1.4 or any later release: 1.3 kept no record of its dumps, and a dump's snapshot
document looks like any other snapshot's. Its changes made while it was stopped are missing:
before the upgrade, list such tables (any table whose `snapshots.mode` or override was a `dump_*`
mode and isn't now), and after it copy each with a
[snapshot job](/data-avalanche/runbooks/snapshot-jobs/). One still under a dump mode at the upgrade
is recorded by its first start on the new release.

## From 1.4 to 1.5: the Kafka source

A pipeline that reads Kafka (`source.type: kafka`, [The Kafka source](/data-avalanche/configuration/kafka-source/))
goes in a config reloaded once every node runs 1.5: 1.4 doesn't know the source. To go back to
1.4, remove such pipelines from the config first; their state stays where it was, and their topics
are the producers'.

## From 1.5.0 to 1.5.1: tables that may lack rows

Until 1.5.1 a table could lack rows with nothing said. The upgrade doesn't bring back rows already
missed, so look for these tables:

- a database table that was excluded and then included again before the upgrade, on MySQL or
  MariaDB, or on PostgreSQL under `slot_management: require_existing` or a publication
  `FOR ALL TABLES`: it may lack the changes made meanwhile;
- a Kafka table that the pipeline doesn't stream (a `dump_*` table, or one the config doesn't
  replicate) and that was copied more than once, by snapshot jobs or `dump_always`: it may lack
  what its topic got after the first copy;
- a Kafka table that a snapshot job with `"truncate": true` copied right after a crash: it may
  lack the changes made just before the crash;
- a Kafka table in a mirror that was copied again right after a crash without `"truncate": true` (by
  a snapshot job, `snapshots.mode: always`, or a switch from a dump mode to `initial`): it may hold
  old versions of rows changed just before the crash;
- a Kafka table that was excluded while `offset_reset_action: re_snapshot` recovered the pipeline:
  once included again, it may lack messages from before the recovery;
- a table switched to `snapshots.mode: never` before its first copy finished: it lacks the rows the
  copy hadn't read;
- a database table whose copy was not finished when the config left it out and took it back, or
  when the config took it while a job was copying it, or a `dump_initial` table whose copy was
  running when the position was lost (shown `copied` with part of its rows): it may lack rows, or
  hold old versions of them.

A [snapshot job](/data-avalanche/runbooks/snapshot-jobs/) brings the rows the source still holds;
for a Kafka table, ask it once every node runs 1.5.1. A mirror keeps rows deleted meanwhile unless
the job has `"truncate": true` (a Kafka sink's mirror refuses it). A database table still excluded
at the upgrade needs none: the first start on 1.5.1 records it, and including it later copies it
(`initial`, `always`) or warns that its changes before now are missing (`never`). `dumps.json`
needs nothing at an upgrade or a rollback.

## From 1.5.1 to 1.5.2: tables a cancelled job left

Until 1.5.2, cancelling a snapshot job could leave a table wrong with nothing said. Now such a table is
copied on, or halts; under `snapshots.mode: never`, a gap is told instead of the copy
([Cancel a job](/data-avalanche/runbooks/snapshot-jobs/#cancel-a-job)). The upgrade doesn't put right
what an earlier cancel left. Look for these tables, which may lack rows or hold old values:

- a table whose own copy a job without `"truncate": true` had taken over when it was cancelled: the
  table's first copy, or its copy after a lost position, wasn't finished when the job began, or the
  config took the table while the job was copying it;
- under `snapshots.mode: never`, a table whose job began at the start that found the position lost, and
  was cancelled: no gap was told;
- a table that two jobs asked for at the same moment, one of them with `"truncate": true`, both
  cancelled;
- a Kafka table in a mirror whose job without `"truncate": true` was cancelled;
- a table the config left out, whose cancelled job had emptied it or was bringing it back from a halt,
  once the config takes it back: a Kafka table, or one under `dump_initial`;
- a Kafka table that the config took for the first time, under `never`, after a job copying it from
  outside the config was cancelled: if an earlier job had copied it whole, or if the cancelled copy had
  halted.

Once the config has the table, a new [snapshot job](/data-avalanche/runbooks/snapshot-jobs/) that
finishes puts it right (a Kafka table, with what its topic still holds). A mirror keeps rows deleted
meanwhile unless the job has `"truncate": true` (a Kafka sink's mirror refuses it).

Let a job that runs at the upgrade finish. 1.5.1 didn't record what its cancel would do, so a cancel on
1.5.2 can still leave a table as in the first three cases. A cancel can also halt a table that such a
job is copying (`COPY_CANCELLED`) until a new job copies it: a Kafka table in a mirror, or any table if
the job has `"truncate": true`.

A 1.5.1 node can't read a job in which 1.5.2 recorded what a cancel would do. After going back to
1.5.1, or on a 1.5.1 node while the others roll, such a job is missing from the lists, and asking for it by
its id answers 503. A copy it had begun goes on as the table's `snapshots.mode` says; tables it hadn't begun aren't copied, so ask for them again.
Under `never` the copy doesn't go on: the start warns and records a `table.gap` event, so copy the table
again. A table the config leaves out isn't copied further.

## From 1.5.2 to 1.5.3: tables whose key changed

From 1.5.3 a start compares each table's key with the key its rows were written under, and halts the
table (`UNSAFE_DDL`) when they differ. Three kinds of table can halt at the first start.

**A PostgreSQL primary key with `INCLUDE` columns.** Until 1.5.3 an index's included columns were
taken for key columns, so an update of one added a row beside the old one. (Under `REPLICA IDENTITY
FULL` it added none, but the table halts all the same.) Find such tables before the upgrade, and look
at each:

```sql
SELECT i.indrelid::regclass FROM pg_index i
WHERE (i.indisprimary OR i.indisreplident) AND i.indnatts > i.indnkeyatts;
```

- A table whose primary key has included columns, and that has no `tables.primary_key` entry, halts
  (`UNSAFE_DDL`). Upgrade first and let it halt. Then move its sink table aside and copy it
  ([Start a table afresh](/data-avalanche/runbooks/halted-table/#start-a-table-afresh)). Don't move it
  before: 1.5.2 would make it again under the wrong key.
- A table whose `tables.primary_key` entry names an included column halts
  `IDENTIFIER_NOT_IN_REPLICA_IDENTITY`, unless it has `REPLICA IDENTITY FULL`: an included column isn't
  part of the replica identity. Remove that column from the entry, then
  [start the table afresh](/data-avalanche/runbooks/halted-table/#start-a-table-afresh). Any other
  entry isn't affected.
- A table that halted `IDENTIFIER_NOT_USABLE` on 1.5.2 for a nullable included column only needs a
  [snapshot job](/data-avalanche/runbooks/snapshot-jobs/) after the upgrade.

**A key that changed while the pipeline kept the old one**, from any source: the table's primary key
was changed, or its `tables.primary_key` entry was edited or its columns reordered, and 1.5.2 hadn't
found the change yet. Start the table afresh once it has halted, or name the old key in
`tables.primary_key` as below, if its columns still identify each row.

**A Kafka topic whose writers use different key schemas**, without a `tables.primary_key` entry. The
table's key comes from the topic's newest message, so the table halts at a start that finds the other
writer's message newest. The halt's detail names the key its rows are written under. If that key's
columns still identify each row, don't start the table afresh: name them in `tables.primary_key`, reload
the config, and run a snapshot job for the table. Nothing is moved aside, and the table doesn't halt so
again. To avoid the halt, add the entry before the upgrade. On 1.5.2, the table's page in the console
marks the columns of that key with 🔑 (in `GET /v1/pipelines/{id}/tables/{table}`, they have
`"key": true` in `columns`). Neither shows the order of a key of several columns: if the table halts all
the same, take the order from the halt's detail.

**Going back to 1.5.2:** a table with `INCLUDE` columns that was copied again on 1.5.3 is keyed
rightly, which 1.5.2 takes for a key change: its next rescan halts the table (`UNSAFE_DDL`).

## From 1.5.2 to 1.5.3: a timer of zero

1.5.3 refuses a config whose `source.postgres.heartbeat` (V-170) or
`globals.cluster.lease_renewal_interval` (V-073) is zero, and a node that finds one in the cluster's
config doesn't start. On 1.5.2 the first ended its pipeline, and the second left a node that ran
nothing. Set a real value (the defaults are `60s` and `5s`) before the upgrade:

- `heartbeat`: reload the config.
- `lease_renewal_interval`: a plain reload refuses the change (V-061), since the key is applied at a
  node's start. Reload with `restart=accept`, then restart the nodes, or let the upgrade's restart do
  it ([Keys applied at the next start](/data-avalanche/runbooks/config-changes/#keys-applied-at-the-next-start)).

## A new config with the upgrade

`helm upgrade` doesn't apply a changed config (see
[Config changes](/data-avalanche/runbooks/config-changes/)). Upgrade first, then reload the new
config once every node runs the new version, so that every node can apply it.

## Changes that can halt a table or a pipeline after an upgrade

These take effect at the first start on the new version:

- **A PostgreSQL table keyed by a `bit`, `varbit` or PostGIS column** that is already replicating halts with
  `IDENTIFIER_NOT_USABLE`: its key can't resume a snapshot. Override the key column to `string`
  (`tables.column_type_overrides: { <schema.table.column>: string }`) and copy the table again. The
  override changes the Delta column from `binary` to `string`, so drop or move the Delta table
  before the copy. See [A halted table](/data-avalanche/runbooks/halted-table/).
- **A PostgreSQL standby** the pipeline read from is now refused, on every version, and the
  pipeline stops in `error`. Before, it wasn't checked. Point the pipeline at the primary.
- **A table the publication publishes with a row filter or a column list**, under
  `require_existing`, now halts with `TABLE_NOT_REPLICABLE`: it wasn't checked before. Publish it
  whole, then copy it again. A `managed` publication with a filter, a column list, a
  partition-root flag or stored generated columns is put right at the first start. When that
  changes what a tracked table's changes carried (a filter or a column list on a tracked table, the
  partition-root flag while a tracked table is a partition, stored generated columns while a tracked
  table has one), the pipeline re-snapshots its tables as `snapshots.mode` says.
- **A MariaDB Galera node** without `log_slave_updates = ON` is now refused, and the pipeline stops
  in `error`.
- **A PostgreSQL 19 table with an `oid8` or `oid8[]` column** that 1.1.x already copied halts at
  its first commit after the upgrade: 1.2.0 maps `oid8` to `decimal(20,0)`, where 1.1.x read it as a string, so the
  table's Delta column is `string` and the new type is refused. Keep the old mapping with
  `tables.column_type_overrides: { <schema.table.column>: string }` on that table, or drop the Delta
  table and copy it again. See [A halted table](/data-avalanche/runbooks/halted-table/).

## Rolling back

Roll the nodes back to the old version the same way. The state documents are strict: a version
refuses a document with a field it doesn't know, so state that a newer version wrote may stop an
older one. The release notes say when that happens.

### From 1.1 back to 1.0

Stop every node first, as for the upgrade: the two versions' gossip can't read each other. Then,
before starting the nodes on 1.0:

- **A table whose snapshot job was cancelled** is halted with `COPY_CANCELLED`, a halt 1.0 doesn't
  know: a 1.0 node refuses that pipeline's halts and its start fails. Retry the job first (the
  console's Retry, or `POST /v1/snapshots/{job_id}/retry`): the copy clears the halt. A 1.0 node also
  skips every job a 1.1 node asked.
- **A halted table** has `since` in its pipeline's `halts.json`, a field 1.0 refuses, so the
  pipeline's start fails on 1.0. Remove `since` from each such pipeline's `halts.json`; the halts
  stay.
- **The chart history** stays under `history/` in `globals.state`. A 1.0 node neither reads nor
  expires it: delete the folder, or leave it.
