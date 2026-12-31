---
title: Web console
description: Switching the web console on, what it shows, how people sign in under each API auth mode, and what a session is.
sidebar:
  order: 5
---

The web console is served by every node, on the API's listener, under `/ui/`. It is off until
`globals.console.enabled: true`, and a reload turns it on or off. People sign in as the API's
auth mode (`globals.api.auth`) says, and get the same role there as through the API. While it is
on, the root `/` redirects to `/ui/` (`308`), so the host's own address opens it.

## Switching it on

```yaml
globals:
  console:
    enabled: true
    session_key: ${CONSOLE_SESSION_KEY}    # basic and oauth2
    public_url: https://cdc.example.com    # oauth2
```

`session_key` encrypts the console's session cookie. Give every node the same value, at least 32
bytes, from the environment or a secret; it is never kept in object storage. Changing it signs
everyone out. Make one with `openssl rand -base64 48`.

Serve the console over HTTPS, on the listener (`globals.api.tls`) or on a proxy in front of it: its
cookies are `Secure`, which browsers send over plain HTTP only to `localhost`.

## What it shows

Every page has the same top bar: the sections, the live connection's state, the cluster's config
generation, and who is signed in, with their role and the sign-out. The sections are the
**Overview**, the **Cluster**, the **Pipelines**, the **Tables**, the **Snapshots**, the **Events**
and the **Config**. An address under `/ui/` that names no page says so.

The page shows the cluster as it is when it opens, then follows the cluster's live updates
(`GET /v1/stream`) through whichever node served it, so it changes as things happen without a
reload. The bar says `live`, `reconnecting` with how long since the last update, or, after 30 s
without one, the page says it is offline since then and that everything shown is as of that time,
with a way to retry at once. The connection comes back by itself.

The **Overview** answers "is anything wrong?":

- tiles: the pipelines by state, the worst lag (the pipeline furthest over its own target), the nodes
  up and their config generation, the snapshots running (and those failed within
  `failed_jobs_within`), and the WAL the PostgreSQL slots hold;
- **Needs attention**: what is wrong now, red first, then orange, then yellow, the newest first,
  each with a link to where it's dealt with;
- every pipeline, the worst first, with its source's and sink's types and how many tables it has,
  its state, node, lag over the last hour against the target, and last commit;
- the newest events.

What needs attention, at the default thresholds (the foot of the page states the ones in force):

| | |
|---|---|
| Red | A table halted; a pipeline stopped by an error; a pipeline no node has held for over 30 s; a node the others' probes get no answer from |
| Orange | A pipeline's lag over its target (60 s) and higher than 5 min ago; a slot holding WAL past 50% of `max_slot_wal_keep_size` (16 GB when the server sets none); a lease lost or taken over in the last hour; a snapshot job failed in the last 24 h; a node the console can't follow; a pipeline that retries a failing call (its last error) |
| Yellow | A node on another config generation; a restart-only change waiting on a node; a pipeline paused or stopped by a person over 1 h ago; a removed pipeline whose teardown hasn't finished after 2 min |

### Thresholds

Each pipeline's lag target is its `lag_target` (60 s by default; `defaults.lag_target` sets it for
every pipeline). The others are the cluster's, in `globals.console.attention`:

```yaml
globals:
  console:
    attention:
      lag_rising_over: 5m        # over its target and higher than this long ago
      wal_share: 0.5             # of the server's max_slot_wal_keep_size…
      wal_without_limit: 16GiB   # …or this, when the server sets none
      paused_for: 1h
      failed_jobs_within: 24h
      lease_losses_within: 1h
      unheld_for: 30s
      removal_pending_for: 2m
defaults:
  lag_target: 60s
```

A reload applies them without a restart, and the console reads them again when a generation is
published. The node that runs a pipeline exports its lag target and its slot's WAL threshold
(`data_avalanche_lag_target_seconds`, `data_avalanche_wal_lag_threshold_bytes`), so an alert can
compare with the same values ([Observability](/data-avalanche/deployment/observability/#metrics)).
The bounds are in the [configuration reference](/data-avalanche/reference/configuration/)
([V-139](/data-avalanche/reference/validation-rules/#v-139),
[V-140](/data-avalanche/reference/validation-rules/#v-140)).

A node the console can't follow shows its pipelines as last known, marked with how long it has been
out of reach.

### The cluster

**Cluster** shows the members and the leases:

- tiles: the members by state, the leases held, the config generation (and the nodes on another),
  the pipelines away from their ring owner, and the cluster's settings (tokens, lease duration,
  lock backend);
- every member: its state (`alive`, `suspect` when the others' probes miss it, which keeps it in
  the ring, `leaving` while it hands off, `joining`), its address, version, config generation, the
  pipelines it holds, its slowest lease renewal in the last hour, and how long it has been up;
- the pipelines **away from their owner** after a failover, each with why (the lease lost or taken
  over in the last hour, from the events) and when it goes back: the ring owner takes it back once
  the membership has been stable for `rebalance_stabilization`, `max_concurrent_handoffs` at a
  time. One away for over an hour, or with no hand-off recorded, is red;
- every lease: its holder, ring owner, owner epoch, when it expires, and its state (held, away
  from owner, not renewing, no holder), the row coloured by it: orange away from its owner, red
  with no holder or not renewing, those with no holder or not renewed first;
- the **pending removals**, while any: a pipeline removed from the config whose teardown (its
  slot, its state) hasn't finished, the generation that removed it, and since when
  (`GET /v1/cluster/removals`).

A node's page (`/ui/cluster/nodes/<name>`, from its row) has its state, its API and gossip
addresses, version, config generation and when it started; the pipelines it holds, with their lag;
its lease renewals, memory (against its limit) and CPU over 6 hours; what it recorded; and what its
gossip sees: its peers and their states, its last probe, and the suspicions of the last day. Each part is read from the node itself, through whichever
node served the page.

### Acting on nodes

An `admin` sees two actions on a node's page:

- **Leave**: the node hands its pipelines to the others, one at a time, and leaves the ring. The
  process keeps running, out of the cluster, until it is stopped or restarted. Each hand-off pauses
  its pipeline for a while; a running snapshot goes on from its last chunk where its pipeline goes.
- **Shut down**: a leave, then the process exits. A supervisor such as Kubernetes starts it
  again and it rejoins; without one, nothing restarts it. The dialog asks for the node's name typed
  before it acts.

There is no in-place restart. Each dialog names the pipelines the node holds, takes a note, and
shows the line it will be recorded as (`n2 left the cluster, asked by Oleksii (admin)`); the node
acted on checks the role again and records it. When the console's live updates come through that
node, the dialog says what follows: after a leave the console stays on that node, out of the
cluster, so open it through another; after a shutdown it reconnects through the address it was
opened at, which reaches another node only behind a load balancer. An `operator` or a `viewer`
sees no node actions.

### The console's status

The user menu (a click on your name) holds the theme and shows the console's own state:

| | |
|---|---|
| Live updates | `connected` and through which node, or `reconnecting` / `offline` with the last update's age |
| Nodes answering | how many members the console follows, and for how long each other one has been out of reach |
| Built-in history | its retention (`globals.console.history`) and when the last sample came |
| Prometheus | `not configured`, `ok`, or `failing` with its error, and when the node last asked it; read again as the menu opens |
| Event store | `ok` with its retention (`globals.console.events`), or `failing` with why; read again as the menu opens |

**Theme**: Auto follows the system's light or dark setting; Light or Dark holds whatever the system
says. The choice is kept in this browser's local storage, which is per origin: per browser and per
address the console is opened at, not per user. Every node serves the console, so another node's
address (or another host name for the same node) starts at Auto. Nothing is sent to the cluster.
The sign-in page follows the choice too. Clearing the site's data returns to Auto.

### The pipelines

**Pipelines** lists every pipeline, the worst first: its state, its source and its sink (a column
each), the node that runs it (`away` when that isn't its owner on the ring, after a failover), its
lag over 6 hours against its target, its changes a minute, its last commit, its tables (how many are
halted), and its snapshot (the running job's progress and ETA, else the last job's outcome). A state
that needs a reason has it on a line under the row: the error, who paused or stopped the pipeline
and when, or which node can't be reached.

The Source column names the source's type and the database (`PostgreSQL shop`; a MariaDB source
reads `MySQL shop`), or a Kafka source's prefix (its topic template when it has no prefix). The Sink
column names the sink and its bucket and prefix (`Delta lake/shop`, with the encoding for the object
store: `Object store lake/shop (parquet)`), or a Kafka sink's prefix (its topic template when that
has no `{prefix}`). Neither shows a host, a broker or a URL: the addresses are on the pipeline's
page. Each of the two columns has a set share of the table, and a longer name is cut: hovering over
it shows it whole. In a narrow window they keep the type and some of the name, and the page scrolls
sideways. The lag's value is beside its line, and `away` beside its node, in a wide window; in one
narrower than 1440 px they are under them. A long pipeline id wraps in a window narrower than
1600 px, and the snapshot's progress wraps when a row runs out of room.

The filters (by state, node, source type, sink type and name) and the sort (a column's heading) are
kept in the page's address, so a link shows the same view and Back returns to it. The source and
sink filters offer the types the pipelines have, and the one the address asks for. A click anywhere
on a row opens it; ↑ and ↓ move between rows and Enter opens one.

A pipeline's page names its source and sink in its header as the list does, without their addresses
(`Kafka dbz → Kafka shop`), with its node and lease. It has its lag over 6 hours with the events
that marked it (actions, halts, failovers, snapshot jobs) drawn on the chart, its snapshot jobs, and
what happened to it. Hovering an event on the chart highlights it in the list below, and the reverse. Under its header it says why it retries, when it does:
`Reconnecting to the source: …` while its stream reconnects, `Retrying: …` while a call fails and
is retried (a commit, a state write, or a call of its start).

Its tables are listed with their topic or folder, changes, version (`Delta v` for Delta, else the
sink's word: `Sequence` for the object store and Kafka, its file sequence and its marker sequence),
files rewritten by the last MERGE (Delta's only: another sink rewrites no files, so the column is
left out) and last schema change.

The Source panel's title names the source's type: `Source · PostgreSQL`, `Source · MySQL` (a
MariaDB source too) or `Source · Kafka`. It says first where the source is, from the config, whether
or not a worker runs it:

- PostgreSQL, MySQL and MariaDB: the database and its address (`shop at <host>:<port>`).
- Kafka: the brokers, one a line; the security protocol and SASL mechanism; the topics, with
  `{prefix}` filled in, their envelope and encoding; the consumer group, or that offsets are kept in
  the pipeline's state only; and the schema registry with its subject strategy, when one is set.

Under that comes what the source keeps for the pipeline, as the node that runs it last read it.
PostgreSQL: the slot, the WAL it holds against `max_slot_wal_keep_size`, the slot's WAL status (red
when `lost`, orange when `unreserved`), the restart and confirmed LSNs, and the publication. MySQL:
the server and its server id, the position, the GTID mode, the row image (red unless `FULL`), how
long the server keeps binlogs, and how far behind the stream reads. A Kafka source: its cluster, and
each topic's partitions and lag, orange while an open transaction holds a partition back.

In both panels, a database's address, the brokers, the registry and each topic of a Kafka source
take the panel's whole width, under their label.

The Sink panel's title names the sink's type (`Sink · Delta`, `Sink · Object store`, `Sink ·
Kafka`). The panel says what the sink's config says, with no user, password or key: Delta's root,
partitioned tables and checkpoint interval; the object store's location, encoding, layout and
marker; Kafka's brokers, one a line, its security protocol and SASL mechanism, its topics (with
`{prefix}` filled in), markers topic, `transactional.id` and registry; and, for every sink, where
the pipeline's state lives. Then come the sink's own figures since its worker started. Kafka: its
transactions committed and aborted, its last failure, or its fence in red (a transaction the broker
aborted for its timeout is a failure, not a fence), and when the registry last answered a request (a
schema id the worker already holds asks it nothing). The object store: the last file it wrote.

A table of a Kafka or object-store sink has a panel of its own: a topic's partitions with their
offsets, its messages (`up to 54 k (offsets)`: a transaction's commit marker, and an aborted
message, take an offset too), its cleanup policy (orange for an upsert topic not compacted) and
the registry's subject and version; an object store's newest committed file and today's files and
bytes. These are read within a few seconds: a figure the cluster, the registry or the bucket
doesn't give in time is left out, and the table's location and version are shown regardless.

Every part of the page says how old its data is. A part that couldn't be read keeps what it had and
says so with its age and the server's reason (`Couldn't be read; showing what was last read: the
snapshot jobs (the request timed out), last read 20 min ago`, or `…, never read`), on every page,
the source's panel
says when it was read (`read 40 s ago`), and while the live connection is stale every panel is
dimmed and the banner says for how long (`Not current: as of 14:02:00 · 34 s old`, or `Not current:
no live update yet` before the first message). The lease line counts down to the lease's end
(`expires in 8 s`) and says `expired 3 s ago` when the end has passed without a renewal, and `lease
released` once its holder let go; a pipeline's page reads the cluster again every 5 s while it is
shown. While the cluster can't be read, the lease line counts nothing down (its end is only what
the last read saw), and the page's notice names the cluster.

### Acting on pipelines

An `operator` or an `admin` sees the actions a pipeline's state takes: flush (of a running pipeline:
a paused one was flushed by its pause), pause, resume, restart, stop, and a snapshot of chosen tables (truncated first, or not). Each opens a dialog that
says what it does and to what, takes an optional note (up to 500 characters), and shows the line
it will be recorded as: `restarted by Oleksii (operator)`. The server checks the role again and
records the action, with the note, in the cluster's events, whatever the page shows. A `viewer`
sees no actions.

On **Pipelines**, select several to act on them together: the dialog names each one and its node,
and those the action doesn't apply to (a paused pipeline isn't restarted). They are asked one at a
time, in order; a failure stops the rest, and the dialog says which failed, why, and which weren't
asked. While the page is offline, actions wait.

An action on the list reaches only the selected pipelines the filters show. Those a filter hides
stay ticked and come back, selected, when the filter is cleared.

### The tables

**Tables** lists every pipeline's tables, the halted first: the state (`halted` with its code,
`stale`, `snapshot` with its progress, `running`), the pipeline, how fresh it is for a lake
reader (the source time of the newest change committed; a halted table's says how far behind),
its changes a minute over 6 hours, its version (headed `Delta version` while every table listed is
Delta's, else `Version`), the files the last MERGE rewrote against the table's (orange when over
half of them; empty for another sink's table, and left out when no Delta table is listed), and its
schema (its halt first, else the last day's change, else its
soft-dropped columns). The chips show the halted, the stale (older than the lag target while the
source changes it), those whose schema changed in the last 24 hours, those with a costly MERGE and
those being copied. The filters (chip, pipeline, name) and the sort are kept in the page's address,
as on **Pipelines**. A pipeline whose figures couldn't be read is named at the top, and only its
halted tables (from storage) are listed.

A table's page has its state and pipeline, its halt (since when, what fixes it, a link to the
runbook, and what happens to changes meanwhile), its changes a minute, MERGE cost (a Delta
table's) and commit time over 24 hours with the events that marked them, its columns against the
source's (soft-dropped ones marked), its jobs, and what happened to it. An `operator` or an
`admin` can copy it again, truncated first or not, while its pipeline runs: the new job's page
opens.

### Snapshot jobs

**Snapshots** shows the jobs running now (each one's progress against the source's row estimate,
its node, who asked and what lake readers see meanwhile), the queued ones, the last 24 hours as a
timeline (a job's bar from its start to its end, coloured by how it ended), and every job, the
newest first, with filters by state, pipeline and who asked, kept in the address.

A job's page has its tables, each with its rows against the estimate and what lake readers see,
its rows a second and the pipeline's lag over the job, its parameters (who asked and why, its
options, the job it retries or that retried it, who cancelled it), and its events. While a job
runs the page reads it again every 5 s.

An `operator` or an `admin` can cancel a job that runs or waits, and retry one that ended. The
cancel's dialog says what becomes of each table. One copied stays copied. One that isn't whole
without the job's copy is copied on by the pipeline, once the config has it, or, under snapshot mode
`never`, gets a gap warning. Of the other tables, one that the job was bringing back from a halt, had
emptied, or was reading again from its Kafka topic over a mirror halts (`COPY_CANCELLED`) until a new
job copies it. The rest stay as they were. The pipeline restarts on its node to end the job, and keeps
streaming. The retry copies the tables not copied (or all of them), truncated first or not, as a new
job that names the one it retries; its page opens.

### Events

**Events** is the cluster's timeline and audit trail: what happened, to what, who did it and why,
refused attempts included. It shows the last 24 hours by default, or the last hour, 7 days, 30 days,
or a span you pick, filtered by object, actor, node and text in the event or its note; chips show
everything, the problems (warnings and errors), people's actions, the cluster's own events
(members, leases, pipelines), config, snapshot jobs and schema changes, each with its count. The
view is kept in the address, so a link shows the same events.

Above the list a histogram counts the span's events a bar a few minutes (a bar every 15 min over a
day), red errors, orange warnings, blue people's actions; drag across it to narrow the list to
those times. An event opens for what was recorded of it, links to its pipeline, table, job or node,
and the events within 15 minutes that name the same thing. Events that happen while the page is
open wait above the list until you show them, so the list doesn't move while you read it.

The page reads at most 5 000 events of a span; past them it says how far back it got, and a
narrower span or filter shows the rest. **Export CSV** and **Export JSON** save what the list shows
(the chip and the narrowing included) as a file, read again in full when the page didn't hold all
of it, up to 100 000 events. In the CSV a value a spreadsheet would take for a formula starts with
`'`. Events are kept for `globals.console.events.retention` (30 days by default).

### Config

**Config** never edits the config; it shows it, and checks and reloads a node's own file.

- **Running config**: the generation the cluster runs, who published it, when, why and from which
  node's file, and its text with the secrets masked (a `${VAR}` as written, a literal as the start
  of its fingerprint).
- **Generations**: every generation, the newest first, with who published it and its note. Click
  one to compare it with the one before, shift-click another to compare those two. Each change says
  what a reload of it did: applied in place, restarted the pipeline, or a restart-only change taken
  at each node's next start (with the nodes still waiting on it). A changed secret shows as a changed
  fingerprint.
- **Nodes**: the generation each node runs, whether its own file is the running generation (a link
  checks one that differs), and the restart-only changes waiting on it. A node checks its file every
  15 s, so a file changed under a running node shows here within that.
- **Validate & reload** (an `operator`'s or an `admin`'s): pick the node whose file you changed, or
  paste YAML, and **Validate**: the errors and warnings with their rule (`V-052`), and what a reload
  would change and how (in place, a pipeline restart, a node restart). A node's file that passed can
  be reloaded as the next generation, with a note kept with it; a restart-only change must be
  accepted first, and each node takes it at its next start. Pasted YAML is checked only. **Reload**
  checks the file again first and names the text its check hashed: a file changed since, by a byte,
  is shown checked again, and nothing is published. It names the generation its check was
  against too: one another node published since refuses the reload the same way.

## Signing in

| `globals.api.auth` | What a person sees |
|---|---|
| `none` | No sign-in: everyone is `admin`, and every page says the cluster has no authentication. |
| `basic` | A sign-in form for the configured user. Failed passwords are limited per address (see below). |
| `oauth2` | "Continue with" the provider (`oauth2.idp_name`, else the issuer's host); the page goes there by itself after 5 s, unless the person stays, or just signed out, or the sign-in failed. |
| `jwt` | No sign-in and no session: a proxy in front of the console sends a bearer token with every request. Without a valid one, the page says "No valid token" and why. |

A person whose roles map to no role on the cluster sees "Forbidden", with the roles their token
carried; with `oauth2` that happens at sign-in.

### Failed passwords with `basic`

Failed basic credentials are counted per client address (an IPv6 address by its /64), on the
sign-in form and on the API's `Authorization: Basic` (and the console's pages that take Basic).
The API's limit applies whenever `auth` is `basic`, with or without the console. After 5 failures in a row the address waits 1 minute: `429` with `Retry-After`, even for the right
password. A success starts the count again. Bearer tokens and sessions aren't counted.

- Each node counts for itself, in memory. A request forwarded by another node counts against that
  node's address, so during a password rotation a peer may refuse one node's forwarded Basic
  requests for up to a minute.
- A node keeps at most 10 000 addresses. When its table is full, a new address's failures aren't
  counted, so a flood never locks anyone else out.
- Behind a proxy every client shares the proxy's address: forwarded headers aren't trusted. Five
  failures from one person make the proxy's address wait for everyone.

### With `oauth2`

Register the console as a client at the provider:

- `client_id` (`globals.api.oauth2.client_id`), and `client_secret` only for a confidential client;
- the redirect URI `<public_url>/ui/oauth2/callback`;
- the sign-out's return address `<public_url>/ui/sign-in?signed_out`, where the provider allows one.

The console signs in with the authorization code flow and PKCE, and exchanges the code itself. The
provider's endpoints come from its discovery document (`discovery_url`, else the issuer's
`/.well-known/openid-configuration`), so the node must reach the provider. The access token it
gets is verified as any API token is: its signature, expiry, issuer, audience and roles.

When the provider issues refresh tokens, a session's token is refreshed by the next console page
asked for once the token expires within a minute (or already has, while the session lasts), or by
the app's `POST /ui/session/refresh`. `/v1` calls with the cookie don't refresh. A node makes one
refresh per refresh token at a time and gives its outcome (a new token or a refusal) to the same
token for 30 s, since a provider that rotates refresh tokens refuses one used twice. That is per
node: behind a load balancer two nodes may refresh one session at once, so a provider that rotates
refresh tokens should allow a short reuse window. A session past its end is never refreshed: it
ends when it would have.

A provider that refuses a refresh (a 4xx other than 408 and 429: a revoked or spent refresh token)
ends the session: the app's refresh answers 401 at once, and a page says so (401) once the token has
expired. A provider that can't be reached (no connection, a timeout, a 408, a 429, a 5xx, its
discovery document unreadable) doesn't end it: the app's refresh answers 503 with `Retry-After`,
"try again in a moment", and so does a page once the token has expired; before that the old token
still verifies and the page is served. The session's cookies are kept. A node remembers an outage
(and a failed discovery) for 5 s, so requests in that time get the same answer without asking the
provider, then asks it again. If the provider's token can't be checked at the moment (its keys are
unreachable), the sign-in callback answers 503; the person tries again. Failed sign-ins and
refreshes are also logged with the provider's error, never a token. Signing out removes the
session's cookies and, when the provider has an end-session endpoint, signs out there (see
Sessions).

## Sessions

With `basic` and `oauth2`, signing in starts a session: an encrypted cookie that every node reads,
so a load balancer may send each request anywhere. It ends `session_ttl` after sign-in (8 h by
default), however it is used, and sooner when:

- the basic user or password changes;
- the provider's token expires and the provider refuses its refresh;
- `session_key` or `globals.api.auth` changes;
- the console is switched off.

A provider token whose roles no longer map is refused ("Forbidden", 403) rather than ending the
session.

An ended session's page says why (the console's own 401 pages carry `Session` in
`WWW-Authenticate`, `Bearer` under `jwt`, never `Basic`), with a way to sign in again and come back. Where a sign-in
returns (`next`) is always a path under `/ui/`, with no `.` or `..` segment; any other value
returns to `/ui/`.

The cookie is `__Host-da_session`: `HttpOnly`, `Secure`, `SameSite=Strict`, `Path=/`, and no
`Domain`, so a sibling subdomain can't plant one. A session too long for one cookie (a provider's
long tokens) goes on in `__Host-da_session.1` to `.3`. With `oauth2`, two more are set:
`__Host-da_oauth2`, the sign-in in progress (`Path=/`, `SameSite=Lax` so the provider's redirect
back brings it, 10 min), and `da_id`, the ID token for the sign-out (sent only to `/ui/sign-out`).

A request that has a session but whose settings are inconsistent, or whose token can't be
checked at the moment, answers 503, not 401.

Signing out removes the browser's cookie. The cluster keeps no list of sessions, so a copy of the
cookie taken before the sign-out still works until the session ends: keep `session_ttl` short where
that matters, or change `session_key` to end every session at once.

The API takes the session as it takes credentials, when a request has no `Authorization` header.
A request that changes something sends the session's anti-forgery token in `X-CSRF-Token`
(`GET /ui/session` gives it); without it the answer is `403`. A live stream (`GET /v1/stream`)
ends with its session, with a `reset` message, and the page opens it again.

## Behind a proxy

- Serve the console and `/v1` at the root of one host, with no path prefix: the console's redirects
  and routes are absolute `/ui/…` paths, the `__Host-` cookies must be `Path=/`, and the provider
  returns to `public_url` + `/ui/oauth2/callback`. `globals.console.public_url` is that origin, with
  no path. Route `/` (exactly), `/ui` and `/v1` to the nodes; on Kubernetes the chart's Ingress
  does ([Kubernetes](/data-avalanche/deployment/kubernetes/#ingress)).
- Terminate TLS in front or on the listener (see above), and pass `Host` through: when a browser
  doesn't say where a form came from (`Sec-Fetch-Site`), the console compares the form's `Origin`
  with `Host`, or with `public_url`'s origin when it is set, so a proxy that rewrites `Host` needs
  `public_url`.
- Don't strip or rewrite the `Cookie` and `Set-Cookie` headers, and don't add a `Domain`.
- Every client shares the proxy's address for the password limit above.
- A session long enough to need three or more cookies (a provider's long tokens) makes a `Cookie`
  header that can exceed a proxy's default header limit. nginx's `large_client_header_buffers` is 8 KB
  by default: raise it in front of the console.
- Without `Authorization`, an API 401 carries `WWW-Authenticate: Session realm="data-avalanche"`
  while the console's sessions are on, so a browser shows no credentials popup. Pass it through.

## Building it from source

The console is built into the binary: the release images carry it. A binary built from a checkout
carries it when `ui/` was built first, with Node.js (the version in `ui/.nvmrc`):

```sh
cd ui && npm ci && npm run build && cd ..
cargo build --release -p data-avalanche
```

Without that, the console's pages say the app isn't built into this binary, and the sign-in and
the API work as before. Set `DATA_AVALANCHE_UI=required` to make the build fail instead.
