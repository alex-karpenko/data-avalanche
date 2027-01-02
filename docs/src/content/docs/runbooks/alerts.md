---
title: Alerts
description: What each of the Prometheus alerts means, and what to look at first.
sidebar:
  order: 10
---

The rules are in
[`deploy/prometheus/alerts.yaml`](https://github.com/alex-karpenko/data-avalanche/blob/main/deploy/prometheus/alerts.yaml),
and the chart can install them ([Observability](/data-avalanche/deployment/observability/#alerts)).
Each alert's `runbook_url` points at its section here. `critical` wants someone now, `warning`
today, `info` when convenient. The lag and the WAL are compared with the thresholds the
pipelines' config sets (`lag_target`, `globals.console.attention`), so a reload moves the alerts
with the console; the other bounds are written in the rules, a starting point to tune. Two alerts
have a warning and a critical rule; Alertmanager can send only the critical one ([the inhibit
rule](/data-avalanche/deployment/observability/#alerts)).

The [Pipeline dashboard](/data-avalanche/deployment/observability/#dashboards) shows most of what
these sections ask you to look at, and the pipeline's log says why something failed.

## The cluster and its nodes

### DataAvalancheNodeDown

Prometheus hasn't scraped a node for 2 minutes. Its pipelines stop being renewed: once their
leases expire, the other nodes take them over ([A node died](/data-avalanche/runbooks/failover/#a-node-died)).
Look at the pod first (its status, its last log lines, an OOM kill). If the node runs and only the
scrape fails, the scrape's address, port or TLS is wrong.

### DataAvalancheAbsent

Prometheus has had no data-avalanche node to scrape for 5 minutes, so nothing is replicated, or
nothing tells. [DataAvalancheNodeDown](#dataavalanchenodedown) can't fire then: with the pod gone,
its target is gone too. Look whether the pods run (a StatefulSet scaled to zero, an image that
can't be pulled, no room on the nodes), then whether Prometheus finds them (the ServiceMonitor, its
labels). The rule looks for any node of the job: with two releases under one Prometheus it fires
once both are gone.

### DataAvalancheMembersMissing

A node has seen fewer members than the nodes Prometheus scrapes, for 5 minutes: its gossip doesn't
reach every node, and the cluster may be split into groups
([The nodes split into groups](/data-avalanche/runbooks/failover/#the-nodes-split-into-groups)).
Check that the gossip port (UDP, `memberlist.bind_port`) is open between the pods, and compare
`GET /v1/cluster/status` on the nodes. The rule compares a release's nodes, those of one job,
namespace and Service: two releases under one Prometheus don't mix.

### DataAvalancheConfigGenerationsDiffer

For 10 minutes, a node hasn't run the newest config generation of its release (the nodes of one
job, namespace and Service are compared). A reload reaches every node
through the cluster's state and gossip; a node that stays behind logs why (a config it can't
apply, a state location it can't read). See
[Change the config](/data-avalanche/runbooks/config-changes/#change-the-config).

### DataAvalancheEventsDropped

A node couldn't write events to the cluster's timeline in the last 15 minutes: the state store
kept failing, or events came faster than it writes them. The timeline has gaps
([When the timeline has gaps](/data-avalanche/deployment/events/#when-the-timeline-has-gaps)).

### DataAvalancheMemoryNearLimit

A node has used over 90% of its container's memory limit for 10 minutes, and the next OOM kill is
close. A node's memory follows the size of the tables it writes more than the rate of changes:
raise the limit, or spread the pipelines over more nodes
([Memory](/data-avalanche/deployment/kubernetes/#memory)). With
`globals.sink.delta.merge_concurrency` set to `off` or a large number, the node's pipelines MERGE
all at once: `auto`, the default, makes them take turns within half the limit, and they wait instead
([DataAvalancheMergeWait](#dataavalanchemergewait)). Linux only: the figures come from the cgroup.

### DataAvalancheGossipSuspicions

The other members suspected a node more than 3 times in 15 minutes: their probes of it went
unanswered. It refutes each, but its pipelines may move to other nodes. A node that pauses (CPU
throttled at its limit, `data_avalanche_process_cpu_limit_cores`) or drops packets does this;
look at its CPU and its network.

## Leases

### DataAvalancheLeaseDegraded

A pipeline's lease renewals have failed for 2 minutes, and the lease runs on its safety deadline:
the node stops the pipeline when the deadline passes
([A lease isn't renewed](/data-avalanche/runbooks/failover/#a-lease-isnt-renewed)). The state
store is slow or refuses the node's writes.

### DataAvalancheLeaseLost

A node that runs lost a pipeline's lease in the last 15 minutes: another node took it over after
its renewals failed, or the store refused it for good. The pipeline stopped on this node and runs
on the node that took the lease. Once is a failover; again and again, look at the store's latency
and at the node's pauses ([Nodes, leases and failover](/data-avalanche/runbooks/failover/)).

### DataAvalanchePipelineUnowned

For 5 minutes, the nodes of a release have owned fewer pipelines than its config has: some pipeline
runs nowhere, and its own series are gone with its owner. A paused, stopped, failed or completed
(dumped) pipeline keeps its lease and doesn't count. `GET /v1/cluster/status` lists each pipeline's
lease holder: look for a pipeline with none, or with a stale one.
[Nodes, leases and failover](/data-avalanche/runbooks/failover/#a-node-died) says what to check.

A node that runs but whose scrapes fail drops out of the sum, so the alert can also mean that the
node holding those pipelines isn't scraped
([DataAvalancheNodeDown](#dataavalanchenodedown) fires too).

Two kinds of node keep an old count in `data_avalanche_configured_pipelines`, so a pipeline removed
since then seems unowned. One is a node that left the cluster through the API and still runs: stop
it. The other is a node that can't apply a newer config generation (its log says why): fix that, and
the count follows.

The rule tells releases apart by the `namespace` and `service` labels. Without them (no Prometheus
Operator), two releases under one job merge into one group and can hide each other's unowned
pipelines: give each release labels of its own.

## Pipelines

### DataAvalancheReplicationLag

A pipeline's lag (the oldest change read and not yet in the sink) has been above its `lag_target`
for 5 minutes (`warning`), or above ten times it for 15 minutes (`critical`). The flushes don't
keep up: look at the commit time, the MERGEs' wait for their node and the rows copied per row
written ([DataAvalancheSlowCommits](#dataavalancheslowcommits),
[DataAvalancheMergeWait](#dataavalanchemergewait),
[DataAvalancheMergeAmplification](#dataavalanchemergeamplification)), at reconnects, and at a
transaction larger than the flush bounds. After a failover the lag counts from the oldest change
the earlier node left uncommitted, and comes back once the new node has read that far again. See
[Flushing](/data-avalanche/configuration/sink/#flushing) and
[The pipeline's figures](/data-avalanche/runbooks/pipeline-figures/).

### DataAvalanchePipelineError

A pipeline stopped on an error an operator must act on: its status says which
([A pipeline in error](/data-avalanche/runbooks/halted-table/#a-pipeline-in-error)).

### DataAvalanchePipelineNotRunning

A pipeline has been paused or stopped for an hour. Its source keeps the changes meanwhile: a
PostgreSQL slot holds WAL on the server's disk, a MySQL or MariaDB binlog may expire. Resume it,
or remove it ([Pipeline commands](/data-avalanche/runbooks/pipeline-commands/)).

### DataAvalancheTablesHalted

A pipeline halted a table (an unsupported schema change, an unknown type, a table dropped) and
goes on without it ([A halted table](/data-avalanche/runbooks/halted-table/)).

### DataAvalancheSourceReconnects

A pipeline's stream reopened more than 3 times in 15 minutes. Its log says why each session
ended: the server restarted or failed over, the network dropped it, or the server refused the
connection (its connection limit, a password changed, a privilege taken away:
[Source privileges](/data-avalanche/runbooks/source-privileges/)).

### DataAvalancheWalLag

A PostgreSQL slot has held more WAL than its threshold (`globals.console.attention`) for 10
minutes. The WAL fills the server's disk, or the server invalidates the slot past
`max_slot_wal_keep_size`
([The WAL a slot holds grows](/data-avalanche/runbooks/position-lost/#the-wal-a-slot-holds-grows)).

### DataAvalancheBinlogExpiring

A MySQL or MariaDB stream reads further behind than half (`warning`) or 80% (`critical`) of how
long the server keeps its binlogs (`binlog_expire_logs_seconds`). Once the lag reaches it, the
server purges binlogs the stream still needs, and the pipeline must copy its tables again
([The binlog was purged](/data-avalanche/runbooks/position-lost/#the-binlog-was-purged)). Find why
it is behind ([DataAvalancheReplicationLag](#dataavalanchereplicationlag)); to buy time, raise
`binlog_expire_logs_seconds` on the server. The bound is that setting: a MySQL that sets only the
deprecated `expire_logs_days`, or a managed service that keeps binlog retention elsewhere (RDS's
`binlog retention hours`), may export no expiry or the wrong one, and the alert is then silent or
compares with that value.

## The sink

### DataAvalancheCommitFailures

A pipeline's commits failed more than 5 times in 15 minutes, retried attempts included. A
transient failure (the store throttling, a commit that lost a race) is retried; a refusal halts
the table. The pipeline's log says which, and why.

### DataAvalancheSlowCommits

The slowest 1% of a pipeline's commits have taken over a minute for 15 minutes, retries, their
backoff and the MERGE's wait for its node included. A commit slower than the flush interval holds
the next flush back, and the lag grows. The usual cause is a MERGE that rewrites much of a large
table ([DataAvalancheMergeAmplification](#dataavalanchemergeamplification)); then a MERGE waiting
for its node ([DataAvalancheMergeWait](#dataavalanchemergewait)), and the store's latency.

### DataAvalancheMergeWait

For 15 minutes, a pipeline's MERGEs have waited over half the time for their node's
`globals.sink.delta.merge_concurrency`: the node's pipelines need more MERGEs at once than it lets in
([A node's MERGEs](/data-avalanche/configuration/sink/#a-nodes-merges)). Each wait delays a flush,
so the lag grows next. With `auto`, the node's memory limit is small for the tables it writes, or
one MERGE larger than half of it runs alone: raise the limit, or spread the pipelines over more
nodes ([Memory](/data-avalanche/deployment/kubernetes/#memory)). With a number, raise it if the
node's memory allows. The Cluster dashboard's MERGE wait by node shows which nodes wait.

### DataAvalancheMergeAmplification

For 30 minutes, a pipeline's MERGEs have copied over 100 unchanged rows for each row they wrote,
and over 10,000 rows a second: changes spread over large tables (random keys) rewrite most of
their files at each flush. A longer flush interval makes fewer, larger MERGEs, which rewrite the
same files once for more changes ([Flushing](/data-avalanche/configuration/sink/#flushing)); the
table's page shows which table costs most
([A table's page](/data-avalanche/runbooks/pipeline-figures/#a-tables-page)).

## Snapshots

### DataAvalancheSnapshotJobFailed

A snapshot job of a pipeline failed in the last 15 minutes. Its failed tables say why; retry it
once the cause is fixed ([Retry a job](/data-avalanche/runbooks/snapshot-jobs/#retry-a-job)). A job
that failed while its pipeline moved to another node may be counted before the new node's first
scrape, and then doesn't alert; the pipeline's events show it.

### DataAvalancheSnapshotStalled

A pipeline's table snapshots have run for 30 minutes and more without copying a row. A chunk read
that keeps failing logs why; a source that holds the read (a lock, a long query) shows in the
server's own activity ([Follow it](/data-avalanche/runbooks/snapshot-jobs/#follow-it)).

### DataAvalancheSnapshotWaiting

A pipeline has had table snapshots waiting for an hour: they read nothing until the transactions
open on the source when they started end, or until a schema change a rescan found is applied.
Look for a long-open transaction on the server (PostgreSQL's `pg_stat_activity`, MySQL's
`information_schema.innodb_trx`) ([Snapshots](/data-avalanche/architecture/snapshots/)).
