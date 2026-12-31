---
updated: 2026-12-31
domain: Architecture
tags: [admin-console, web-ui, management-api, auth, sessions, audit, metrics-history, prometheus, v1.1, v1.5]
---

# Admin Console — Design (1.1.0)

The web console built into data-avalanche: what it is for, what it shows, what it lets people do,
and how it is built. Written from the brainstorming of 2026-11-14 with Oleksii. Where a line is
Claude's call rather than Oleksii's decision, it says **(Claude's call)**; everything else was
decided or accepted in that conversation. The mockups it refers to are the accepted wireframes
(home page, pipeline page, lag chart v3).

## 1. Intent

Operators run data-avalanche today through `curl`, the REST API, Prometheus and logs. The console
gives them, and people who only need to look, one place to see whether anything is wrong, to dig
into the cluster, its pipelines, tables and snapshot jobs, and to act on them safely, with every
action attributed to the person who took it.

**Success:** during an incident the console is the fastest correct answer to "what is wrong, since
when, and what did anyone do about it".

**The failure to avoid (anti-goal, Oleksii):** slow pages or stale data during an incident. A
console that technically works but lags behind the cluster, or quietly shows old numbers as
current, has failed. §8 turns this into requirements.

## 2. Users and roles

The API's three roles, unchanged (`API_RBAC_and_Versioning.md` §1): `viewer` ⊂ `operator` ⊂
`admin`. A viewer sees everything the console shows and changes nothing; an operator acts on
pipelines, snapshot jobs and config reloads; an admin also acts on nodes. The console shows each
action only to roles that may take it, and the server enforces the same matrix whatever the page
shows.

## 3. Goals, non-goals

**Goals**
- Every everyday task Oleksii listed: the cluster at a glance and in detail (nodes, leases, each
  node's pipelines); soft node actions; pipelines at a glance and in detail (state, config,
  snapshots with history and estimates); soft pipeline actions and snapshot jobs; all snapshot jobs
  with their parameters, state and history; job actions; the cluster's fixed config, occasionally.
- Any other view or maintenance task on a CDC part the API can serve (Oleksii: "don't narrow your
  suggestions by my view").
- Metrics, charts and colour wherever they make state, lag or a problem stand out.
- Every sensitive or destructive action records who took it, their role, and an optional note.

**Non-goals**
- **Editing configuration.** The config stays in its files (Oleksii). The console shows it,
  validates a candidate, and applies reloads; it never writes config.
- **Several clusters in one console** (Claude's call). A console shows the cluster that serves it.
- **Restarting the process itself** (Claude's call). "Restart a node" is a graceful shutdown or
  leave; the supervisor (Kubernetes, systemd) starts it again, and the dialog says so.
- **Replacing Prometheus/Grafana** for long-term metrics; the console reads Prometheus when one is
  configured (§7).

**Off unless switched on (Oleksii).** The console is optional: `globals.console.enabled` in the
config file switches it on, and the default is `false`. While it's off, the console's paths
(`/ui/`, §10) and its sign-in pages and sessions (§9) don't exist (404); the rest of the
`globals.console` block is still validated. It is a reloadable setting: a reload turns the console
on or off without a restart. What the console *reads* is recorded whatever the switch
says (Claude's call): the events and attribution (§5, §6), the history (§7) and the new API
endpoints (§12) are part of the server, because a console on one node shows what every node
records, and the audit trail is useful through the API alone. The Helm chart follows (§11).

## 4. Information architecture

Top bar: the sections, the config generation, and the signed-in name and role. Sections are
cross-linked everywhere: a pipeline links its node, a table its pipeline, a job its pipeline and
tables, an event its object.

**The approved page designs are `doc/v1.1/mockups/`** (one file per page, approved by Oleksii on
2026-11-14); a page is built to its mockup, and where this section and a mockup differ, the mockup
wins. Across every list: clicking a row opens its object's page, and rows are real links (a new
tab, a copied link); filters and sort live in the address, so a link shows the same view; Back
keeps them; ↑/↓ and Enter move and open.

| Section | What it shows |
|---|---|
| **Overview** | Headline tiles (pipelines by state, worst lag vs target, nodes up, snapshots running/failed, WAL held by slots). **Needs attention** (§4.1). The pipelines with a lag sparkline, state, node and last commit. Recent events. |
| **Cluster** | Members and their state (alive, suspect, leaving), each node's config generation, leases with holder, ring owner, epoch and time to renewal. **Pipelines held away from their ring owner** stand out (Oleksii; no hash-ring drawing): a tile, a panel with holder, owner, since when, why and when each goes back, orange lease rows, and per node "held / owned". A node page: its pipelines, lease renewals, memory, CPU and gossip figures, node actions. |
| **Pipelines** | All pipelines with state, source → sink, node, lag, last commit, snapshot state, worst first; select several to act on them together (one at a time, stopping at the first failure). A pipeline page (accepted mockup): header with source, sink, node, lease; actions; lag chart; tables; source panel (PostgreSQL slot, WAL held vs `max_slot_wal_keep_size`, confirmed LSN, publication; MySQL binlog position or GTID and binlog lag); current snapshot with progress and ETA, earlier jobs; the pipeline's activity; its resolved config, secrets masked. |
| **Tables** | Every table across pipelines: state (running, halted with reason), changes per minute, last commit, Delta version, files rewritten per MERGE, schema changes (applied, soft-dropped columns, refused). A table page with its own charts and events. Also answers a lake reader's "how fresh is table X?" |
| **Snapshots** | All jobs, running and ended (each pipeline keeps its 100 newest ended jobs), with parameters, who started them and their note, progress, rows done vs estimate, rate, ETA, outcome; a 24 h timeline per pipeline. A job page: each table's progress and what lake readers see of it, the job's effect on lag. Job actions. A job is shown by the last 8 characters of its id's uuid, and copies the full id: the uuid is a v7, whose first characters are the time of asking, alike for every job asked within about 65 s, while its last are random. |
| **Events** | The cluster's timeline (§6), filterable by kind, object, actor and time. |
| **Config** | Four tabs: the running config (secrets masked); generations with a diff between any two, each change tagged with its class and what it did; Nodes: which generation each node runs, whether its own file matches it, restart-only changes waiting; Validate & reload: pick the node whose file to check (a reload publishes that node's file), the report and the changes, accept restart-only changes, a note. Reload only after the same file validated. |

### 4.1 Needs attention

One list, ordered red → orange → yellow, each line linking to where it's fixed. At least:

| Severity | Condition |
|---|---|
| red | a table halted (with its reason); a pipeline stopped by an error; a lease with no holder; a node down |
| orange | lag over target and rising; a slot's WAL held past a share of `max_slot_wal_keep_size`; repeated lease-renewal failures; a snapshot job failed; sink commit failures |
| yellow | nodes on different config generations; restart-only changes waiting; a pending removal (tombstone); a pipeline paused or stopped by a person for longer than a while |

The thresholds are config-free defaults (the builder picks them, and the page states each one).
As built in M15 (`ui/src/overview/attention.ts`), computed in the page from the `/v1` reads and the
live stream (Oleksii, 2026-11-25):

| Rule | Threshold |
|---|---|
| lag target | 60 s (the lag tile and the pipelines' lines show it too) |
| lag rising | higher now than 5 min ago |
| a slot's WAL | over 50% of `max_slot_wal_keep_size`, or over 16 GiB when the server sets none |
| a lease with no holder | none (or a holder that stopped renewing) for over 30 s: a rebalance hands leases over within that |
| lease renewal failures | a `lease.lost` or `lease.takeover` event in the last hour (the hour's lease events, read on their own) |
| a snapshot job failed | in the last 24 h |
| paused or stopped by a person | over 1 h ago (the newest accepted `action.pipeline.*` event names a person) |
| sink commit failures | the worker reports itself degraded |
| a node down | SWIM marks it suspect; a node the console's stream can't follow is orange |

A pending removal (tombstone) wasn't in M15's list: the API didn't expose `removals/` (DA-API-21).
M16b adds `GET /v1/cluster/removals` and the rule: a removal pending over 2 min is yellow (past
one 30 s round of every node's tombstone check and a teardown), linking the Cluster page. **1.1.1 (DA-OPS-15, M17a):** the thresholds are configurable, the
defaults above: each pipeline's `lag_target` (config §9.8) and the cluster's
`globals.console.attention` (§6.8, V-139, V-140), sent in `GET /v1/pipelines` and
`GET /v1/cluster/status`; the node that runs a pipeline exports its lag target and its slot's WAL
threshold beside the lag and the WAL, for the alerts.

### 4.2 Charts

The accepted lag chart is the pattern for every time series (lag, change rates, rows written,
WAL held, snapshot throughput, lease renewal latency): axes with units and times; the target as a
dashed line where one exists; events as thin dotted lines with short labels in the page's normal
small text, stacked when close; hovering a line or label highlights the event in the activity
list and the reverse; a crosshair with the time and value at the pointer. Colour is never the only
signal: states also carry a label or icon.

### 4.3 Pipelines as built (M16a)

Oleksii decided two things on 2026-11-25: M16 is built as four milestones (M16a the shared pieces
and Pipelines, M16b Cluster and nodes, M16c Tables and Snapshots, M16d Events and Config), and
**uPlot** draws the time series. The rest is Claude's call (`doc/v1.1/M16a-console-pipelines.md`).

- **Charts.** uPlot draws the line, the axes and the crosshair, loaded with the first chart in a
  file of its own; the page draws the target dashed and each event as a dotted line, its label a
  button above the plot, stacked on up to three lines. Hovering a label, or the plot within 4 px
  of a line, highlights the event in the page's list, and the reverse. Lag lines cover 6 hours at
  a minute a point.
- **Lists.** A list's filters and sort live in its address, changed in place, so Back leaves the
  list and comes back to it as it was; an unknown value is the default view.
- **Where the mockups and the server differ.** A pipeline never has a change waiting for its
  restart (a reload restarts it, config §12.4; only `globals` fields wait for a node's restart),
  so the Pipelines pages show no "restart pending"; the lease's header says when it expires (the
  cluster status gives `expires_at`), not when it renews; a restart's dialog says it drops what
  isn't committed and reads it again, as the API's restart does, rather than "flushes".

### 4.4 The Cluster as M16b builds it

Claude's calls (`doc/v1.1/M16b-console-cluster.md`), on mockups 03, 04 and 11:

- **The server's part.** The page's tiles and texts need what the config says of the cluster
  and each member's age: `GET /v1/cluster/status` adds the cluster's `settings` and each member's
  `started_at`. The pending removals get a route of their own: the status is read every few
  seconds while a page shows leases, and the tombstones, a list in storage that only the
  Cluster page and the Overview's rule need, needn't be read with it.
- **The Cluster page.** Tiles: members, leases, the config generation, the pipelines away from
  their owner, the cluster's settings. Members with their state (suspect stays in the ring;
  leaving while draining; out of the console's reach for how long), address, version,
  generation, pipelines held, slowest lease renewal in the last hour, and age. The pipelines
  away from their owner, while any: why comes from the hour's `lease.lost`/`lease.takeover`
  events, and when it goes back from `rebalance_stabilization` and `max_concurrent_handoffs`;
  red with no hand-off in the hour, or away over an hour. Every lease, the unheld first, each
  row toned by its state. The pending removals, while any, read again every 30 s until done (a
  removal can end without an event). The page reads the cluster again every 5 s: a renewal
  sends no event, and a lease's end is only what the last read saw.
- **A node's page.** Its header from its own detail, else the status, and "not a member" once
  the status no longer lists it; its pipelines with their
  lag; its lease renewal, memory and CPU over 6 hours; its activity; its gossip. Each part is
  read from the node through whichever node serves the page, and keeps what it had when a read
  fails.
- **Node actions.** Leave and Shut down, an admin's. The leave dialog lists what the node holds
  and says the ring places each pipeline (the console can't know where before it happens); a
  shutdown is confirmed by the node's name typed (§5's second confirmation: the console can't
  bring a node back); when the console's stream comes through that node, the dialog says what
  follows: a leave keeps that node answering, out of the cluster, so the console stays there
  until opened through another node; after a shutdown the page reconnects through the address
  it was opened at, which reaches another node only behind a load balancer. There is no
  in-place restart.
- **The console's status** (user menu, §7): live updates and through which node, the nodes the
  console follows, the built-in history's retention and last sample, Prometheus (`not
  configured`, `ok`, or `failing` with its error and when the node last asked it: the node keeps
  only its last read's outcome, so not "since when"), and the event store; opening the menu reads
  Prometheus's state and the events again.
- **Where the mockups and the server differ.** A lease shows when it *expires*, not when it
  renews; the renewal column is the hour's slowest, not a p99 (the history keeps each step's
  maximum); the node header has no pod name or incarnation, which the API doesn't have as such.

### 4.5 The Tables and Snapshots as M16c builds them

Claude's calls (`doc/v1.1/M16c-console-tables.md`), on mockups 07 and 08:

- **The server's part.** The table list draws every table's changes over 6 hours; read a table
  at a time it would ask the history hundreds of times on each open. `GET /v1/history` takes
  `table=*`: every table of the pipelines asked, each series naming its table as the API does.
- **The table list.** Worst first (halted, stale, being copied, costly, streaming, copied). How
  fresh each is for a lake reader (the source time of the newest change committed; a halted
  table's, how far behind), its changes over 6 hours, Delta version, the last MERGE's files
  rewritten of the table's (costly over half, D-MS.15), its schema (a halted table's halt, else
  the day's change, else the soft-dropped columns). A pipeline whose figures couldn't be read is
  named, and only its halted tables, which storage keeps, are listed: no stale "streaming" row.
- **A table's page.** Drawn at once from what the console knows of the table (its figures, its
  halt, its Delta version), then from its detail, whose Delta log read can take most of a second:
  the columns and jobs say they are being read until it comes. The halt with since when, the code's fix in short and the runbook; three
  charts over a day (changes, files rewritten, commit time) with the table's events; its columns
  at the source against Delta's; the jobs that copied it; its history (the pipeline's events
  that name it: MySQL's events name a table with its database). Copy again opens the new job's
  page, and waits while the pipeline isn't running.
- **The snapshot jobs.** The running jobs as cards (progress against the estimate, rate, ETA,
  node, who asked, what lake readers see meanwhile), the queued, the last 24 hours a lane a
  pipeline (SVG: the console's CSP takes no `style` attribute), every job with its filters in
  the address. A job's progress comes on no event, so while one runs or waits the jobs are read
  again every 5 s, and a job's page reads its job every 5 s until it ends.
- **A job's page.** Each table's rows against its estimate and what lake readers see, the rows
  a second and the pipeline's lag from 10 min before the job, its parameters (the job it retries
  and those retrying it, who cancelled it), its events, its full id to copy.
- **Job actions.** Cancel (running or waiting) and Retry (ended), an operator's. The cancel's
  dialog says what becomes of each table (the API's `if_cancelled`, from 1.5.2): copied stays copied;
  one being brought back from a halt, or emptied first, halts (`COPY_CANCELLED`) and lake readers see
  it partly copied until a new job copies it; a Kafka table replayed partway over a mirror halts too,
  as its rows may be missing or old; one whose own copy the job had taken over is copied on by the
  pipeline, or, under `never`, its gap is told; the rest stay as they were; the pipeline restarts on
  its node to end the job and keeps streaming. The retry copies the tables not copied (or all), truncating as the job
  did unless changed, and is blocked when nothing is left to copy; its page opens.
- **Where the mockups and the server differ.** The server gives a job's rate and ETA, not each
  table's; the list's schema chip covers a day (the schema events read), not a week; a column's
  type refusal has no date.
- **Another sink's tables (1.3.0, M19g).** An object-store table rewrites no files: the
  pipeline's page and the table list head its version `Version` (the list once any such table is
  listed), and leave out the last MERGE's files (the list's cell empty), and its page draws no
  files-rewritten chart.

### 4.6 The Events and Config as M16d builds them

Claude's calls (`doc/v1.1/M16d-console-events-config.md`), on mockups 09 and 10, with two of
Oleksii's (2026-12-01): the Events page's data lives in the page, and the Overview's "who paused
it" follows the events' pages.

- **The Events page's data.** No new server work. The page reads `GET /v1/events` page after
  page, newest first, and holds at most 5 000 events. The histogram and the chips' counts come
  from those. A range with more says where the list stops. The server filters the span, object,
  actor, node and text; the chips (problems, people's actions, cluster, config, snapshots, schema)
  filter in the page, so each shows its count. The view lives in the address, a narrowed span too.
- **New events wait.** While the range ends now, events the stream brings wait above the list
  ("↑ 3 new events") until asked, so the list doesn't move under the reader.
- **An event opened** shows what was recorded of it, links to its objects (pipeline, job, node,
  table) and the events around it: within 15 min, naming the same pipeline or object.
- **The export** is built in the browser, CSV or JSON, named for its span. When the page holds
  only the range's newest 5 000, the range is read again in full, at most 100 000. A CSV field
  that a spreadsheet would run as a formula (`=`, `+`, `-`, `@`, a tab, a carriage return first)
  is prefixed with `'`.
- **Who paused it.** The server stops a page of events at 5 000 objects scanned. The Overview's
  paused and stopped rows read the actions on, page after page, while one has no action found, at
  most 20 pages.
- **The Config section.** Four tabs at their own addresses:
  - The running generation and its text as the server masks it.
  - The generations, 20 at a time, the newest two compared by default; a shift-click keeps the
    other end. Each change says what a reload of it did: applied in place, restarted the
    pipeline, restart pending on which nodes, or taken at each node's next start.
  - Which generation each node runs and whether its file is the cluster's, read again on each
    visit (the file's hash comes with the gossip, with no event). A node whose file differs links
    its check.
  - Validate & reload, an operator's: the tab is the action's dialog.
- **Validate & reload.** A node's file is checked through that node; pasted YAML is checked as it
  is and never reloaded, since a reload publishes a node's file. The report, what a reload would
  change a line a field, restart-only changes accepted, a note, the line it will be recorded as.
  "Reload only after the same file validated": the page can't read a node's file, so the reload
  checks it again and publishes nothing when the check says otherwise (the text's hash,
  generation, warnings or changes), showing the new one. The reload then names the check's hash
  (`?hash=`), and the node publishes no other text (412): a value edited again after its check,
  which leaves the changes the same, is caught too (M16d's D-M16d.11, 2026-12-02). The hash is
  the node file's fingerprint under the cluster's key, never its plain hash, and a pasted body's
  check names none: either would let a reader check a guessed secret. It also names the
  generation its check was against (`?against=`): a generation another node published since,
  even in the moment between the second check and the reload, refuses it (412, the generation
  now), so the file never replaces a generation nobody compared it with (Task 6c, after the
  whole-branch review).
- **Where the mockups and the server differ.** The diff is one list, not side by side: the server
  sends changes, not lines. A node's time behind and a "ConfigMap updated" hint aren't shown: the
  server says neither.
- **An address that names no page** says "Not found", where before it showed the Overview or "not
  in this build yet".

### 4.7 The sink's and source's facts as M21e builds them (1.5.0)

DA-API-25. Oleksii's calls (2026-12-27): the sink's live status is the sink's memory (no I/O on a
heartbeat); mockups 05, 06 and 07 are updated; a topic's message count is an offset span,
labelled as one. The rest is Claude's (`doc/v1.5/M21e-console-facts.md`).

- **The config facts.** `GET /v1/pipelines` and `/v1/pipelines/{id}` give `source.detail` and
  `sink.detail`, built from the resolved config by any node: no I/O, no credentials (a SASL or
  registry user and password, a TLS key, and a Kafka client's free-form `properties` are left
  out; a registry URL loses any userinfo, query and fragment). Per sink: Delta its root, the
  tables with a partitioning entry, its checkpoint interval; the object store its location,
  encoding, compression, layout and marker path; Kafka its brokers, security protocol and SASL
  mechanism, topic template, markers topic, `transactional.id`, encoding, compression,
  tombstones, created topics' partitions and replicas, the registry and its subject strategy.
  Every sink: where the state lives. A Kafka source: its brokers, topic, prefix, the consumer
  group when offsets are committed, envelope, encoding, registry.
- **The sink's live figures.** A `Sink::detail()` with no I/O, read at each heartbeat into the
  worker's status beside the source's: Kafka's transactions committed and aborted since the
  worker started (a marker-only transaction counts too; a `begin_transaction` that failed began
  none, so it is a failure, not an abort), its last failure (fenced or not: a transaction the
  broker aborted for its timeout is no fence), the registry's last answer (the last request the
  client sent, answered or failed: an id it holds sends none); the object store's last file and
  when. Delta has none: its tables'
  figures (version, last commit) say it.
- **A table's sink facts** come with its `TableFacts` (`detail`), read on request: a topic's
  partitions with their low and high offsets, its messages as "up to N (offsets)" (a commit
  marker or an aborted message takes an offset too), `cleanup.policy` (orange for an upsert
  topic not compacted), the registry's value subject and its latest version (the `record`
  strategy names no subject per topic: none shown); an object store's newest file (the newest
  day's last) and today's folder with its files and bytes, counting only the files a reader keeps
  (a sequence up to the marker's, and of the files that share a sequence the highest epoch's: an
  uncommitted attempt's file and a stale node's late write aren't counted). Beyond the marker
  they are best-effort, read within 5 s: a figure the cluster, the registry or the bucket doesn't
  give in time (or a topic listed with an error) is left out with a warning in the log, and the
  table's location and version, the marker's, are shown whatever happens. "Version" is in the
  sink's words: Delta's version, the object store's file sequence, Kafka's marker sequence.
- **The pages.** As M21e built it, the route said where the data goes (`Kafka kafka:9092
  shop.{schema}.{table}`, `files lake/shop (parquet)`) and, for a Kafka source, its prefix at its
  first broker. M21i took the addresses out of the route (§4.8). The
  pipelines list splits it into Source and Sink columns. A pipeline's page has a Sink panel under
  the Source panel, and its tables a Topic or Folder column (a folder's names escaped as the sinks
  escape them, `~XX`). The Source panel adds PostgreSQL's
  WAL status (red when `lost`, orange when `unreserved`) and restart LSN; MySQL's server and
  server id, GTID mode (MySQL only) and row image (red unless `FULL`); a Kafka source's cluster,
  brokers, group, registry and each topic's partitions and lag, orange while an open transaction
  holds a partition's last stable offset behind its high watermark.

### 4.8 Sources and sinks shown alike, as M21i builds them (1.5.0)

DA-API-26, from Oleksii's manual tests (2026-12-28). The decisions are Claude's calls
(`doc/v1.5/M21i-console-consistency.md`), approved with the plan. Only `ui/` changed: no API,
config, metric or event. Mockups 01, 05 and 06 are updated to it.

- **A list shows a name, not an address (D-M21i.1).** `Kafka dbz` → `Kafka shop`. The first broker
  with `+2` was rejected (still 45 characters), and so were the brokers on hover (the finding asks
  for them in the panels only). Two pipelines on two clusters with one prefix look alike in these
  columns; their ids tell them apart.
- **Full type names (D-M21i.2).** `PostgreSQL`, `MySQL`, `Kafka`; `Delta`, `Iceberg`, `Object
  store`, `Kafka`, from two tables, `SOURCE_NAMES` and `SINK_NAMES` (`ui/src/model/facts.ts`).
  Titles, filters, lists and the Overview read them. Without the address there is room, and a
  filter's words are then its column's words.
- **A filter offers the types in use (D-M21i.3),** and the one the address asks for, in the name
  table's order. A new type can't be missing, and Iceberg isn't offered when nothing uses it. The
  sink filter is new (`?sink=`).
- **A panel's title is the config's type (D-M21i.4).** A MariaDB source reads `Source · MySQL`
  (`source.type: mysql`), as in the filter; its Server line says `MariaDB`. The title doesn't
  change when a worker stops.
- **The header loses the address too, and the Source panel gains it (D-M21i.5):** `Database shop at
  <host>:<port>`, or a Kafka source's brokers one a line, with Security, Topics, Group and
  Registry, from the config, whether or not a worker runs the pipeline.
- **A long value has room, or is cut in a list only.** In the panels, the database's address, the
  brokers, the registry and each topic's line take the whole width, under their label: beside it, at
  1280 px, a broker's name broke at a hyphen, the registry's URL inside its port, and a long topic
  name left its values 45 px. On the page, a table's name, its topic or folder and a topic's line
  wrap at their joints (after `.`, `_`, `/` and `-`, by `<wbr>`, so that they copy as written), and
  anywhere only in a part wider than its column; of the table's headings, `Delta v` alone is held on
  one line. In the list, the Source and Sink columns are 12% and 21% of the table, not the room the
  others leave, and a name longer than its column is cut (whole in its `title`). They have a floor
  (14 and 23 characters' width): a narrower window scrolls sideways. A list of names with a fixed
  widest width (32 characters) still scrolled sideways with the sparklines drawn.
- **A state's note has a line of its own (2026-12-29),** under its pipeline's row, from the state to
  the table's edge; a click on it opens the pipeline, and ↑ and ↓ pass it. In a column of its own
  (the mockup's last) its longest word widened the table: an error with a database's whole host
  name made the list 1533 px wide at 1280 px and 1601 px at 1440 px, with nodes named as pods. The
  columns are now as wide with notes as without. Under the state, in its cell, was the other choice:
  an error would wrap there over many lines.
- **A long pipeline id wraps in a narrow window (2026-12-29):** an id over 20 characters wraps at its
  joints. Held on one line, ids of 36 characters made the list 1371 px wide at 1280 px. It wraps below
  1600 px, not 1440: a Linux system font (DejaVu Sans; Verdana is as wide) is wider than macOS's,
  and there the list was 50 px too wide at 1280 px in CI, and 1518 px at 1440 px on Verdana. For the
  same reason `away` is under the node's name below 1440 px, and the lag's heading may wrap; the
  other headings hold their columns still while the values tick.
- **A row's height doesn't follow its lag.** The value is beside the sparkline, or under it below
  1440 px: by the window's width alone, never by the value's length (tables stay still while their
  values tick). The snapshot's progress and a state's note still wrap.

The project's rules for the console (`CLAUDE.md`, "Console rules") come from these findings, each
from why it happened:

- *No list of types written by hand:* the source filter's choices were written out, and `kafka`
  wasn't added to them.
- *A new type reaches every page in its milestone:* no list fixture had a Kafka source, so no test
  saw the filter.
- *Lists name, panels detail:* one route text served the list and the page, and it carried the
  address.
- *Source and sink are twins:* the Sink panel was added with its type in the title and its config
  always shown; the older Source panel was left as it was, and there was no sink filter.
- *Look at the page with real lengths:* the fixtures' and the manual setup's hosts were short
  (`k1:9092`, `kafka:9092`), and jsdom has no layout.

## 5. Actions

Every action opens one dialog: what it does, to what, and its effect (for example: "The pipeline
stops on node-b, flushes, and starts from its committed position. Nothing is lost or replayed
twice. Applies the waiting `sink.prefix`. Lag rises for about 30 s"); an optional note; and the line
it will be recorded as ("restarted by Oleksii (operator)"). Destructive actions are styled as such
and need a second confirmation where they can't be undone.

| Object | Actions | Role | API today |
|---|---|---|---|
| Pipeline | pause, resume, stop, restart, flush | operator | yes |
| Pipeline | start a snapshot job (tables, options) | operator | yes |
| Pipelines (several) | the same actions on a selection | operator | composed |
| Snapshot job | cancel (a table the job was bringing back from a halt halts again, reason "copy cancelled", Oleksii; from 1.5.2 also one it emptied or half replayed over a mirror, and a table whose own copy it took over is copied on) | operator | **new** |
| Snapshot job | retry (a new job with the same parameters) | operator | **new** (or composed from the existing create) |
| Node | leave, shut down | admin | only on the node receiving the call: **new**, any node forwards to the target |
| Config | validate, reload (with `?restart=accept`) | operator | yes |

**Attribution covers the API, not only the console** (Claude's call): every mutating API call,
from the console or `curl`, records the caller's name, role and an optional `note` field in its
request. The name and role come from the server's own verification (§9), never from the page.
The `note` field is optional, so existing callers keep working unchanged.

## 6. Events and audit trail

One durable timeline per cluster, in the cluster's object storage (under `globals.state`),
readable from any node and kept for a configurable retention (default 30 days, Claude's call).
An event has: time, kind, object (cluster, node, pipeline, table, job, config), node, actor name and
role when a person or token caused it, note, and outcome. It records at least: every action of §5
(accepted, then its outcome); lease hand-offs and failovers; config reloads and generations; halts
and schema changes (applied, degraded, refused); the gaps a start warns of (`table.gap`: a table's
changes before now are missing, Data-Flow Phase 0 step 2 §); snapshot job lifecycle; nodes joining, leaving,
going suspect; removals and their teardown; **refused attempts** (a 403 on a mutating call), so the
trail shows attempts as well as successes. The Events page filters by time, kind, object, actor and
node, narrows by dragging across a histogram, and exports CSV or JSON.

Events name people and describe pipelines, so the docs say to keep `globals.state` where lake
readers can't read it; the same applies to the history of §7.

Object storage has no append: the builder chooses the layout (for example one small object per
event under a per-day prefix, listed by time), which must stay cheap to list for a day and to
expire.

## 7. History for charts

- **Built in, always.** Each node samples the series it owns (§4.2) and keeps them for a
  configurable retention, **24 hours by default** (Oleksii). Samples are written to object storage
  in compact chunks, so a pipeline's history follows it across a failover and survives a restart.
  Resolution and chunking are the builder's (15 s samples is the working assumption).
- **Prometheus, optional.** When configured, ranges older than the built-in retention come from
  Prometheus. The settings: URL and scheme, authentication, TLS, and **an optional set of extra
  label matchers added to every query** (Oleksii), because a collector can add or rename labels
  (for example `cluster="prod-eu"`), and so another cluster's series never mix in.
- **Without a Prometheus config,** the console uses built-in history only: no warning, no error,
  nothing marked missing (Oleksii).
- **Configured but failing** (unreachable, or no series for the labels): charts fall back to the
  built-in range and mark the gap; the console's status shows the Prometheus connection failing.

## 8. Freshness and speed (the anti-goal as requirements)

- **Live by push.** Open pages receive state changes over server-sent events; live values are at
  most a few seconds behind the cluster.
- **Age is visible.** Every panel shows how old its data is and turns plainly stale when updates
  stop. Old data is never shown as current.
- **Degraded, not blank.** Live state comes from the nodes' memory and gossip, not object storage.
  A node down or storage slow shows as "node-c unreachable" in its place; every section has its own
  time limit, so one slow source never holds a page.
- **Now first, history second.** A page renders current state at once and adds chart history when
  it arrives.
- **Budgets, measured in CI:** first page drawn under 1 s; moving between pages under 300 ms; with
  50 pipelines on the E2E cluster.
- **Replication first.** The console's work never slows the pipelines: lower priority, its own
  request limits.

### 8.1 The live stream (M13f)

`GET /v1/stream` (viewer) is the push above. Oleksii decided three things on 2026-11-19: it sends
**values as they change** (not "something changed, read again"), the **figures every 5 s**, and
**no replay** (a page reads the current state, then applies what follows). The rest is Claude's
call.

- **Each node publishes its own, from memory.** A pipeline's `pipeline` state (looked at every
  second, sent on a change of state, error or lease term; `standby` once when the node stops
  running it), its `figures` (the live answer, the halts' start times left out: they are in
  storage), the node's own `node` figures, each chart `samples` as taken, each `event` once
  written. Nothing is built while no stream is open on the node; a stream that opens gets every
  state again within a second. A node killed sends no `standby`: when two nodes name the same
  pipeline as theirs, the one with the higher `owner_epoch` runs it.
- **The node asked merges the others.** It follows each other member with an API address, with
  the caller's own credentials and the target and forwarded-by headers of §10's forwarding, and
  passes their messages on as sent; a stream asked for by another node is that node's own alone.
  `peer` says when a member is followed (`following`) and when it can't be (`unreachable`, with
  why: it can't be reached, it is full of streams, "it answered 503", or it refuses credentials
  the node asked still takes, "it answered 401" on other auth settings), retried after 1, 2, 5,
  then every 10 s; `members` says when the members or their phases change. Every message's data
  names the node that sent it. A member followed again sends its states again (its stream is a
  new one), but not its events from the gap: a page reads `GET /v1/events` for the gap.
- **The caller is checked by the node asked, at the open and before each follow again.** Its
  credentials kept (its `Authorization` alone, never logged) are verified again, as the route
  does, before a member is followed again; once they no longer verify (a token expired, a
  password changed, a role taken away), the stream is sent `reset` (`credentials`) and ends, and
  the page opens it again with fresh credentials. How a stream ends with its session is M14's.
- **A stream another node asked for takes what its node doesn't know.** The node asked checked
  the query against its own generation, maybe newer: a pipeline the node followed doesn't run is
  accepted (nothing about it passes until it runs it), a kind or a parameter it doesn't know is
  skipped, and it reads no config; a parameter given twice is still `400`. So a healthy member a
  generation behind is followed, not `unreachable` with a `404`.
- **Bounded.** 64 streams a node, its peers' included (`503` with `Retry-After` past that): each
  page holds a place on every node, so a node full of streams shows on other pages as
  `unreachable`, "it answered 503". A stream more than 1024 messages behind is sent `reset`
  (`lagged`, with `missed`) and reads again; a followed stream silent for 45 s (three
  keep-alives) is dropped and followed again; a followed message over 1 MiB ends that follow, and
  a refusal is read to 8 KiB, its reason clipped. A slow page holds only its own stream.
- **It never holds a node's stop.** A node ends its streams before its server's graceful stop.
- **Filters:** `pipeline` (ids) and `kind`; the control messages (`hello`, `members`, `peer`,
  `reset`) are always sent. A `pipeline` filter drops the messages that name no pipeline
  (`node`, a node's `samples`, events without a pipeline). A pipeline the generation doesn't
  have is `404`; a kind or a parameter that isn't one, or one given twice or empty, `400`. The
  filters go to the followed nodes with the request.

## 9. Sign-in and sessions

One sign-in page; what follows depends on `globals.api.auth`:

| Mode | Sign-in |
|---|---|
| `none` | Straight in as `admin`, with a permanent banner: the cluster has no authentication. |
| `basic` | A form (not the browser's popup, so sign-out works). The server checks the credentials and starts a session. Attempts are rate-limited. |
| `oauth2` | Authorization code with PKCE against the cluster's identity provider; the server exchanges the code. Needs a new `client_id` (registered with the provider); the cluster has no client today, only token verification. Refresh tokens are used when the provider issues them. The sign-in page goes to the provider by itself after 5 s, unless the person stays, and not after a sign-out or a failed sign-in (no loop); it names the provider by `oauth2.idp_name`, or the issuer's host name (Oleksii). |
| `jwt` | **No sign-in page and no session** (Oleksii): every request must carry `Authorization: Bearer` (a proxy in front sends it). Without one, or with one refused, the "No valid token" page says why. |

- **Session** (`basic` and `oauth2`; best practice: tokens and passwords never reach page JavaScript): an encrypted,
  `HttpOnly`, `Secure`, `SameSite=Strict` cookie, readable by every node so a load balancer can
  send any request anywhere. **The key comes from configuration** (Oleksii):
  `globals.console.session_key`, set through `${ENV}` to the same value on every node, required
  when the console is enabled with `auth` `basic` or `oauth2` (a validation rule, so a config without it
  is refused at start and on reload). It is never kept in object storage, because people who may read the
  lake's bucket must not be able to mint an admin session. Every request is still verified the
  way the API verifies a bearer token today; the role and the recorded name always come from that
  verification.
- **Name shown and recorded:** a configurable claim, `preferred_username` by default, falling back
  to `sub`; `basic` uses the configured user; `none` records `anonymous (admin)` (Claude's call).
- **The console's public address:** `oauth2` needs the exact redirect URI the provider registered,
  which a node behind a proxy can't work out safely from forwarded headers. A
  `globals.console.public_url` setting gives it, required when `auth = oauth2` (Claude's call).
- **Not signed in or expired** (401): "Your session has ended", saying why, with a sign-in button
  back to the page the person was on; with `jwt`, "No valid token" and no button. **Not allowed**
  (403): "Forbidden", naming the role needed, the role held and, with tokens, which roles mapped to
  it. The pages are captioned in words, not status codes (Oleksii).
- **Sign-out** clears the session and, with `oauth2`, signs out at the provider when it offers an
  end-session endpoint.
- **Same origin:** the console and the API share one listener, so no CORS opens. Mutating
  requests carry an anti-forgery check besides `SameSite`. A strict Content-Security-Policy, no
  framing.
- **Plain HTTP:** `Secure` cookies work on `localhost`; elsewhere TLS is expected (on the listener
  or a proxy in front, as V-052 already assumes).

### 9.1 Sessions as built (M14)

Oleksii decided three things on 2026-11-24: a session lasts `session_ttl` **from sign-in**, however
it is used (the config spec says so since S-M14.1); the sign-in and error pages are **rendered by
the server** (M15's app links to them); and failed basic sign-ins are counted **per client
address**. The rest is Claude's call.

- **The cookie.** `__Host-da_session` (the prefix means a sibling subdomain can't plant one),
  AES-256-GCM under a key derived from `session_key`, the key's id
  beside the ciphertext so a changed key is told from an altered cookie; `HttpOnly`, `Secure`,
  `SameSite=Strict`, `Path=/`, no `Domain`. One too long for a cookie (a provider's long tokens)
  goes on in `__Host-da_session.1` … `.3`; one longer starts no session. It holds when the person signed in, the
  anti-forgery token, and what verifies them: the basic user and a keyed fingerprint of the
  password, or the provider's access token and its refresh token. Nothing is kept server-side.
- **Every request verifies it again**, as the API verifies credentials: a basic session's user and
  password must still be the configured ones; an `oauth2` session's access token verifies as a
  bearer token does (issuer, audience, signature, roles). It ends `session_ttl` after sign-in, or
  sooner when that fails, when `session_key` or `auth` changes, or when the console is switched
  off. A request with `Authorization` is taken by its credentials, never its cookie. A session
  under inconsistent settings, or a token that can't be checked now (the provider's keys are
  unreachable), answers 503, not 401. While sessions are on, a 401 for a request without
  `Authorization` carries `WWW-Authenticate: Session realm="data-avalanche"`, so a browser never
  shows its credentials popup; a request that sent `Authorization` gets `Basic` or `Bearer`; the
  console's own 401 pages carry `Session` (`Bearer` under `jwt`), never `Basic`.
- **The API takes it too**, so the console's app calls `/v1` with no token in page JavaScript. A
  request the session authenticates that changes something sends the session's anti-forgery token
  (`X-CSRF-Token`, from `GET /ui/session`): `403` without it, before its role is looked at.
- **Peers open it** (M13f's carry-in): a node passes a caller's session cookies and anti-forgery
  token on with its `Authorization` (node actions, another node's detail, a stream's follows), and
  the peer verifies them with the key every node has.
- **A stream ends with it** (M13f's carry-in): every open stream, one another node asked for too
  (the header saying so is one any client can send), checks its caller every minute and a second
  after the credentials' expiry; once they no longer verify it is sent `reset` (`credentials`) and
  ends, and the page opens it again.
- **`oauth2`.** Authorization code with PKCE (`S256`) and a new state, kept in a sealed
  `__Host-da_oauth2` cookie (`SameSite=Lax`, `Path=/` as the prefix requires, 10 min; the prefix
  means a sibling subdomain can't plant a sign-in of its own, a login CSRF); the code exchanged with
  the console's client (`client_secret_basic`, or `client_secret_post` when that is all the provider
  takes); the token verified before a session starts, so a token whose roles map to nothing is
  "Forbidden" at sign-in. The callback answers a page that goes on to `next` from the console's own
  origin, since a `Strict` cookie doesn't follow a redirect the provider began; it answers 503 when
  the token can't be checked now, and a callback whose state isn't the browser's own sign-in shows
  nothing from the provider. A session whose token expires within a minute is refreshed by the next
  page asked for, or by `POST /ui/session/refresh` (the app's, with the anti-forgery token; it
  refreshes whenever called, with no expiry check); a session past its end is never refreshed (it
  ends when it would have). A provider that refuses the refresh (a 4xx other than 408 and 429:
  `invalid_grant`, a revoked token) ends the session: the app's refresh answers 401, a page too once
  the token has expired. One that can't be reached (a transport error, a timeout, a 408, a 429, a
  5xx, its discovery unreadable) answers the app's refresh 503 with `Retry-After`, the cookies kept,
  so M15's app tries again rather than signing in; a page answers 503 only once the token has
  expired (before that the old token verifies and the page is served). One node makes one refresh
  per refresh token at a time and gives its outcome to the same token: a new token or a refusal for
  30 s, since a provider that rotates refresh tokens refuses one used twice; an outage for 5 s, as
  long as a failed discovery is remembered, then it asks again. Failed discoveries, code exchanges
  and refreshes are logged with the provider's error, never a token. The ID token is kept in
  `da_id`, sent only to the sign-out, for the provider's `id_token_hint`.
- **The routes under `/ui/`:** `GET /ui/sign-in` (the form, or the way to the provider),
  `POST /ui/sign-in` (basic), `GET /ui/oauth2/start`, `GET /ui/oauth2/callback`,
  `POST /ui/sign-out`, `GET /ui/session`, `POST /ui/session/refresh`, `/ui/assets/…`, and every
  other page (M15's app; until then, who is signed in). A page asked for with no credentials goes
  to the sign-in; with credentials that no longer verify it is the 401 page, saying why.
- **No path prefix.** The console and `/v1` are served at the root of one host: every redirect and
  route is an absolute `/ui/…` path, and `public_url` is the origin with no path.
- **Hardening.** A Content-Security-Policy that runs no inline script or style
  (`script-src 'self'`, `form-action 'self'` and the provider's origins, `frame-ancestors
  'none'`), `X-Frame-Options: DENY`, `nosniff`, `Referrer-Policy: no-referrer`, `no-store`; a page
  on a node that hasn't discovered the provider yet discovers it first, so `form-action` names its
  end-session origin. A form posted to `/ui/` from another site (`Sec-Fetch-Site`, else `Origin`
  against `Host` or `public_url`'s origin) is refused.
  `next` is always a path under `/ui/` with no `.` or `..` segment (encoded ones too), else
  `/ui/`.
- **Failed basic credentials** are limited per client address (an IPv6 address by its /64), on the
  sign-in form and on the API's `Authorization: Basic` (and the console's pages that take Basic).
  After 5 failures in a row the address waits 1 minute on that node: `429` with `Retry-After`, even
  for the right password; a success starts the count again. Bearer tokens and sessions aren't
  counted. A node keeps at most 10 000 addresses; when its table is full, a new address's failures
  aren't counted, so a flood never locks anyone else out. A request forwarded by another node counts
  against that node's address (during a password rotation a peer may refuse one node's forwarded
  Basic requests for up to a minute). Behind a proxy every client shares the proxy's address
  (forwarded headers aren't trusted). The OpenAPI document lists `429` on every operation.
- **Signing out** removes the cookies; with `oauth2` it goes on to the provider's end-session
  endpoint, when it has one. Since nothing is kept server-side, a copy of the cookie taken before
  works until the session ends: a short `session_ttl`, or a new `session_key`, bounds that.

## 10. Front end and serving

All Claude's calls, "follow best practices" (Oleksii):

- **Svelte 5 + TypeScript, built by Vite**, as a single-page app under `ui/` in the repository.
  Small bundles and no runtime framework weight suit an app embedded in a Rust binary.
- **uPlot** for time series: small, fast with long series, and able to draw the event lines,
  labels, crosshair and hover links of §4.2.
- **Embedded in the binary,** built in CI and in the Dockerfile before `cargo build`. A plain
  `cargo build` without it serves a "console not built" page, so Rust-only work needs no Node
  (Node 26 is already in the repository for the docs site). Nothing is fetched from the internet
  at runtime.
- **Served from the API listener** under the path prefix **`/ui/`** (Oleksii), every node serving
  it. While the console is on, `/` answers `308 Permanent Redirect` to `/ui/` (Oleksii, 1.1.0), so
  the host's own address opens it; off, `/` stays a 404. The console's own server routes (sign-in,
  sign-out, the OAuth2 callback) are under `/ui/` too; the data it reads and the actions it takes go through the versioned API under `/v1/`, which
  `curl` can use as well. Node-targeted actions and another node's live detail are fetched by the serving node
  from the target node, each with its own time limit. The serving node passes the caller's own
  credentials through, so the target verifies the caller itself and records the same name; no
  node-to-node trust is added (Claude's call). Each node's API address travels in its gossip
  metadata if it doesn't already. While a console is connected, the serving node follows its peers'
  live changes and merges them into the one stream the page reads (Claude's call; the mechanism is
  the builder's).
- **Light and dark** themes: Auto follows the system setting; Light or Dark can be chosen in the
  user menu, kept in the browser's local storage (per browser and per address, no API) and set before the page
  draws by `/ui/assets/theme.js`, the sign-in pages too (1.2.0, M18c).
- **Tests:** Vitest for components; Playwright for real flows against the E2E cluster, including
  every sign-in mode, the 401/403 pages, the actions' attribution, the §8 budgets, and a cluster
  with the console disabled serving none of it.
- **Accessibility:** keyboard navigation, labels on every state, contrast in both themes.

## 11. Configuration surface

In `doc/specs/Configuration_Specification.md` §6.3.1 and §6.8 (approved 2026-11-14, with the
follow-up for `idp_name` and `session_key` in `basic` and `oauth2` only):

- `globals.api.oauth2.client_id` (and optional `client_secret`, `scopes`): the console's client for
  `oauth2`; `idp_name` (optional): the provider's name on the sign-in page.
- `globals.console`: `enabled` (default `false`, Oleksii; reloadable, §3); `session_key`
  (`${ENV}`, required when enabled with `basic` or `oauth2`, §9); `public_url` (required when enabled
  with `oauth2`); `session_ttl` (default 8 h, Claude's call);
  `username_claim` (default `preferred_username`); `history.retention` (default 24 h);
  `events.retention` (default 30 d); `prometheus` (optional: `url`, `auth`, `tls`,
  `extra_labels`).

**Helm chart** (Oleksii: "adapt helm chart accordingly"): the switch lives in the config, which the
chart already renders from `config`, so the chart gains no switch of its own. The session key and
any OAuth2 client secret reach the pods through the chart's existing `env`/`envFrom`; `NOTES.txt`
gives the console's address (`/ui/`) when the config map enables it; the values file's comments
show the console block; the chart's `ci/` values gain a console-on case. The console is
served on the API's Service. The chart had no Ingress at first (Claude's call); 1.1.0 adds one, off
by default (Oleksii): `/` exactly, `/ui` and `/v1` by prefix, and `/metrics` only on request (each
scrape through it lands on a random pod, so Prometheus should scrape the pods).

Docs touched besides the spec (Oleksii: don't forget the documentation site):
`API_RBAC_and_Versioning.md` §2 (the new endpoints and their roles),
`Observability_Metrics_and_Tracing.md` (the history store), the gap tracker, the chart's
README, and the docs site: a console page (switching it on, sign-in per mode, what it shows),
`reference/configuration` (`globals.console`, `oauth2.client_id`), `reference/api` (the new
endpoints, the `note` field), `deployment/kubernetes` and
`deployment/container` (switching the console on, the session key's secret), `deployment/observability` (history and Prometheus), and
the runbooks pointing at the console where it does the job.

## 12. New server work this needs

- The event store and its writers (§6); attribution on every mutating call (§5).
- The history sampler and store, and the Prometheus reader (§7).
- API: events (list, filter), history (series, range), a live stream (SSE), tables per pipeline
  and across pipelines, source detail (slot, WAL held, binlog position), all snapshot jobs, job
  cancel and retry, node leave and shutdown through any node, config generations and diff.
- Sign-in, sessions, the 401/403 pages (§9).
- New figures: process memory and CPU, gossip (peers seen, last probe, suspicions), and each node's
  file against the running generation (§4).
- A halt reason for a cancelled copy ("copy cancelled", §5), in the halted-table runbook too.
- Recording refused attempts (§6).
- Serving the embedded app under `/ui/` (§10), behind `globals.console.enabled` (§3).

## 13. Left to the builder

The attention thresholds; the event and history layouts in object storage; sampling resolution;
the exact paths of the new `/v1/` endpoints (they go into the spec's endpoint table with the first
server plan) and of the routes under `/ui/`; the SSE message shapes (settled in §8.1); how the
milestones split this (likely: server foundations — events, attribution, history, new endpoints;
sign-in and sessions; the console shell and Overview; the detail pages and actions).

## 14. Delivery

All of it ships as **1.1.0** (Oleksii): one release, built as several milestones (one branch and
one PR each, as `CLAUDE.md` sets out), with nothing tagged until the last one merges. The 1.1.0
release follows the release rule of 1.0.1: dependencies refreshed and both gates passing.
