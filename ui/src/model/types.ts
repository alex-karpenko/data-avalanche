// What the console reads from `/v1` and the live stream: the fields it uses, as the server sends
// them (the API's reference names the rest).

export type Actual = 'starting' | 'running' | 'paused' | 'stopped' | 'dumped' | 'retrying' | 'error';
export type Desired = 'running' | 'paused' | 'stopped';

/** Where a pipeline reads: its config's `source`. */
export interface SourceAt {
  type: 'postgres' | 'mysql';
  host: string;
  port: number;
  db: string;
}

/** Where a pipeline writes: its config's `sink`. */
export interface SinkAt {
  type: 'delta' | 'iceberg' | 'object_store' | 'kafka';
  /** Its `sink.write_mode`; absent from a node before 1.4.0 (the sink's default: [`modeOf`]). */
  write_mode?: WriteMode;
  /** `null` for Kafka, which writes topics (from 1.4.0). */
  bucket: string | null;
  prefix: string;
}

/** What a sink's tables hold: each row's last state, or every change (`sink.write_mode`). */
export type WriteMode = 'mirror' | 'changelog';

/** `GET /v1/pipelines`'s rows. */
export interface PipelineItem {
  id: string;
  name: string;
  desired_state: Desired;
  actual_state: Actual | null;
  /** Its `lag_target`; absent from a node before 1.1.1. */
  lag_target_seconds?: number;
  holder: string | null;
  holder_stale: boolean;
  source: SourceAt;
  sink: SinkAt;
}

/** A member as `GET /v1/cluster/status` lists it. */
export interface Member {
  node: string;
  /** Its gossip address. */
  addr?: string;
  phase: string;
  suspect: boolean;
  config_generation: number | null;
  build?: string;
  api_url?: string | null;
  /** When its process started (RFC 3339). */
  started_at?: string | null;
}

/** The cluster's settings a console states (`GET /v1/cluster/status`'s `settings`). */
export interface ClusterSettings {
  tokens: number;
  lock_backend: string;
  lease_seconds: number;
  rebalance_stabilization_seconds: number;
  max_concurrent_handoffs: number;
  drain_timeout_seconds: number;
  history_retention_seconds: number;
  events_retention_seconds: number;
  /** `globals.console.attention`; absent from a node before 1.1.1. */
  attention?: AttentionSettings;
}

/** `globals.console.attention` as `GET /v1/cluster/status` sends it (DA-OPS-15). */
export interface AttentionSettings {
  lag_rising_over_seconds: number;
  wal_share: number;
  wal_without_limit_bytes: number;
  paused_for_seconds: number;
  failed_jobs_within_seconds: number;
  lease_losses_within_seconds: number;
  unheld_for_seconds: number;
  removal_pending_for_seconds: number;
}

/** `GET /v1/cluster/status`. */
export interface ClusterStatus {
  node: string;
  members: Member[];
  settings?: ClusterSettings;
  pipelines: {
    id: string;
    holder: string | null;
    holder_stale: boolean;
    owner_epoch: number;
    /** When the lease ends unless renewed (RFC 3339). */
    expires_at: string | null;
    /** The node the ring gives it to: a holder that isn't it holds it away from its owner. */
    ring_owner: string | null;
  }[];
}

/** `GET /v1/config/nodes`. */
export interface ConfigNodes {
  generation: number;
  nodes: {
    node: string;
    generation: number | null;
    file: string;
    /** `null`, with an `error`, for a node that doesn't answer or gossips no API address. */
    restart_pending: string[] | null;
    error?: string;
  }[];
}

export interface Halt {
  code: string;
  detail: string;
  since: string | null;
}

/** A table as `GET /v1/tables` lists it, and as a pipeline's `figures` show it. */
export interface TableItem {
  pipeline: string;
  table: string;
  /** `streaming`, `halted`, `snapshot` or `copied`. */
  state: string;
  halt: Halt | null;
  snapshot: { rows_done: number; waiting: boolean } | null;
  /** The stream's changes committed in the last minute. */
  changes_per_minute: number;
  last_commit: string | null;
  /** The Delta table's version after the last commit. */
  version: number | null;
  /** The last MERGE's files rewritten, of the table's `files`. */
  files_rewritten: number | null;
  files: number | null;
  /** The sink's columns the source no longer has, kept and written NULL. */
  soft_dropped: number;
  /** What lake readers see: the source time of the newest change committed. */
  fresh_as_of: string | null;
  stale: boolean;
}

/** A pipeline whose holder couldn't be asked for its tables: its halted ones come from storage. */
export interface Unreachable {
  pipeline: string;
  error: string;
  code?: number;
  /** The holder asked, `null` when none is known. */
  node?: string | null;
}

/** `GET /v1/tables`. */
export interface Tables {
  as_of: string;
  tables: TableItem[];
  unreachable: Unreachable[];
}

export type JobStatus = 'queued' | 'running' | 'cancelling' | 'completed' | 'failed' | 'cancelled';

/** A job's table: its copy's progress, and what lake readers see of it. */
export interface JobTable {
  table: string;
  status: 'queued' | 'running' | 'completed' | 'failed' | 'cancelled';
  rows_done: number;
  /** The source's row estimate. */
  estimate: number | null;
  started_at: string | null;
  ended_at: string | null;
  /** The halt the job brings it back from. */
  from_halt: string | null;
  lake: 'complete' | 'partial' | 'empty' | 'as_before';
  error: string | null;
}

/** A snapshot job, as `GET /v1/snapshots` and `GET /v1/snapshots/{job_id}` show it. */
export interface Job {
  /** `<pipeline>~<uuid>`. */
  job_id: string;
  pipeline: string;
  status: JobStatus;
  tables: JobTable[];
  rows_done: number;
  /** Every table's estimate summed; `null` while one has none. */
  estimate: number | null;
  /** Rows a second, observed, once it has run a minute. */
  rate: number | null;
  /** Seconds left at the observed rate, `null` until there is one. */
  eta_seconds: number | null;
  requested_at: string;
  requested_by: string;
  requested_role: string | null;
  note: string | null;
  /** The job it retries. */
  retry_of: string | null;
  truncate: boolean;
  cancel: { by: string; role: string | null; at: string; note: string | null } | null;
  finished_at: string | null;
  error: string | null;
}

/** PostgreSQL's source detail; MySQL's has no slot. */
export interface SourceDetail {
  engine: 'postgres' | 'mysql';
  /** The server's write position, tagged: `pg:3/A41C2B10`. */
  head?: string;
  slot?: {
    name: string;
    wal_held_bytes: number | null;
    active?: boolean;
    confirmed_flush?: string | null;
  } | null;
  max_slot_wal_keep_size?: number | null;
  publication?: { name: string; tables: number } | null;
  /** MySQL: how long the server keeps a binlog; `null` when it never expires them. */
  binlog_expire_seconds?: number | null;
}

/** A pipeline's live figures: `GET /v1/pipelines/{id}/live`, and the stream's `figures`. */
export interface Figures {
  id: string;
  node: string;
  owner_epoch: number;
  actual: Actual;
  as_of: string;
  error: string | null;
  /** `null` without a worker: the pipeline is stopped, or starting. */
  source: {
    detail: SourceDetail | null;
    read_at?: string | null;
    /** MySQL: how far the stream reads behind the source's newest change. */
    behind_seconds?: number | null;
  } | null;
  tables: Omit<TableItem, 'pipeline'>[];
  worker: { lag_seconds: number | null; degraded: string | null } | null;
}

/** An event, as `GET /v1/events` lists it and the stream's `event` sends it. */
export interface EventItem {
  key: string;
  at: string;
  kind: string;
  node: string;
  pipeline?: string;
  /** What else it concerns, by name: a table, a job id, a node. */
  object?: string;
  severity: 'info' | 'warning' | 'error';
  text: string;
  actor?: { name: string; role: string };
  note?: string;
  /** How an action ended: `accepted`, `unchanged`, `refused`, `denied`. */
  outcome?: string;
  /** What else was recorded of it, by name (`why`, `lease`, `resumed from`). */
  detail?: Record<string, string>;
}

/** `GET /v1/config/generations`' generation: who published it, from which node's file, and why. */
export interface Generation {
  generation: number;
  /** Its text's fingerprint under the cluster's key; `null` when which text it is can't be said. */
  hash: string | null;
  /** The generation the cluster runs. */
  current: boolean;
  /** The node whose file it is; none of these for a generation nothing recorded. */
  node?: string;
  at?: string;
  /** Who asked for it; `null` for a bootstrap. */
  by?: { name: string; role: string } | null;
  note?: string | null;
  /** What it changed (`2 pipelines changed · 1 restart pending`), or `bootstrap`. */
  summary?: string | null;
}

/** `GET /v1/config/generations/{generation}`: one generation and its text, secrets masked. */
export interface GenerationText extends Generation {
  text: string;
}

/** What a reload of a change does (`GET /v1/config/diff`). */
export type ChangeClass = 'in_place' | 'tables' | 'pipeline_restart' | 'node_restart' | 'fixed';

/** `GET /v1/config/diff`: what differs between two generations as written, secrets masked. */
export interface ConfigDiff {
  from: number;
  to: number;
  pipelines: { added: string[]; removed: string[] };
  /** Outside the pipelines added and removed; a path names a pipeline by its id. */
  changes: { path: string; class: ChangeClass; before: string | null; after: string | null }[];
}

/** A changed field as a check reports it: `r` in place, `pr` a pipeline restart, `proc` a node's. */
export interface FieldChange {
  path: string;
  class: 'r' | 'pr_if_table_set_changes' | 'pr' | 'proc';
}

/** A pipeline a reload adds, removes or changes. */
export type PipelineChange =
  | { change: 'added'; id: string; name: string }
  | { change: 'removed'; id: string; name: string }
  | { change: 'modified'; id: string; name: string; renamed_from: string | null; restart: boolean; fields: FieldChange[] };

/** One problem a check found: its rule (`V-052`), where, and why. */
export interface Diagnostic {
  path: string;
  rule: string;
  severity: 'error' | 'warning';
  loc?: { line: number; column: number };
  message: string;
}

/** `POST /v1/…/config/validate`'s 200: the file loads; what a reload of it would change. */
export interface Checked {
  valid: true;
  against_generation: number;
  warnings: Diagnostic[];
  /** Whether its secrets were compared with the running ones (a node's file), or not (a body). */
  secrets_compared: boolean;
  changes: { globals: FieldChange[]; pipelines: PipelineChange[] };
  /** The node's file's fingerprint under the cluster's key (`blake3:…`), null for pasted YAML: a reload that names it publishes only that text. */
  hash: string | null;
}

/** A refused check or reload's body (422): why, and the report. */
export interface Refused {
  error: string;
  report?: { valid: false; errors: Diagnostic[]; warnings: Diagnostic[] };
}

/** `GET /v1/history`'s series: points `[unix seconds, value]`, oldest first. */
export interface Series {
  name: string;
  pipeline?: string;
  /** A table's series: the table, as its config key. */
  table?: string;
  node?: string;
  points: [number, number][];
}

/** `GET /v1/pipelines/{id}`: the pipeline, its lease and its halted tables, from storage. */
export interface PipelineDetail {
  id: string;
  name: string;
  desired_state: Desired;
  actual_state: Actual | null;
  source: SourceAt;
  sink: SinkAt;
  error: string | null;
  degraded: string | null;
  holder: {
    node: string;
    owner_epoch: number;
    renewed_at: string;
    released: boolean;
    stale: boolean;
    suspect: boolean;
  } | null;
  /** The committed position, tagged. */
  position: string | null;
  halted_tables: { table: string; code: string; detail: string; since: string | null }[];
}

/** A removal not torn down yet (`GET /v1/cluster/removals`, DA-API-21). */
export interface Removal {
  id: string;
  /** The last config generation that had the pipeline. */
  generation: number;
  removed_at: string;
}

/** A node's process, as its detail and its live `node` message show it. */
export interface Process {
  memory_bytes: number | null;
  memory_limit_bytes: number | null;
  cpu_seconds: number | null;
  cpu_cores: number | null;
  cpu_limit_cores: number | null;
}

/** What a node's gossip saw: its peers, its last probe, the suspicions of the last day. */
export interface Gossip {
  peers: { node: string; state: 'alive' | 'suspect'; phase: string }[];
  last_probe: { node: string; at: string } | null;
  probe_rtt_ms: number | null;
  suspicions: {
    raised: { node: string; at: string }[];
    received: number;
    raised_more: number;
    received_more: number;
  };
}

/** The stream's `node` message: a node's own figures, sent every 5 s. */
export interface NodeFigures {
  node: string;
  at: string;
  phase: string | null;
  process: Process;
  gossip: Gossip;
  /** The pipelines it runs. */
  pipelines: string[];
}

/** `GET /v1/nodes/{node}`: a node's detail, from the node itself. */
export interface NodeDetail {
  node: string;
  api_url: string | null;
  gossip_addr: string | null;
  build: string | null;
  incarnation: number | null;
  started_at: string | null;
  phase: string | null;
  config_generation: number;
  /** Its own file against its generation (keyed fingerprints). */
  file: { hash: string | null; generation_hash: string | null; matches: boolean | null };
  restart_pending: string[];
  process: Process;
  gossip: Gossip;
  /** The pipelines whose lease it holds; `null` when the leases couldn't be read. */
  pipelines: { id: string; owner_epoch: number; ring_owner: string | null }[] | null;
}

/** How the node's Prometheus last answered a chart's read (`GET /v1/history`); absent when no
 * Prometheus is configured. */
export interface PrometheusStatus {
  state: 'unasked' | 'ok' | 'failing';
  at?: string;
  error?: string | null;
}

/** A table's column at the source against Delta's. */
export interface Column {
  name: string;
  /** Its type at the source; `null` for a column only Delta has. */
  source: string | null;
  /** Its type in Delta; `null` when Delta hasn't it. */
  delta: string | null;
  /** A key column. */
  key: boolean;
  /** `kept`; `not_in_delta`; `soft_dropped` (gone from the source, kept and written NULL); `lineage`;
   * `unknown` while Delta's can't be read. */
  state: 'kept' | 'not_in_delta' | 'soft_dropped' | 'lineage' | 'unknown';
}

/** A job that copied the table, and how its copy went. */
export interface TableJob {
  job_id: string;
  status: JobStatus;
  requested_at: string;
  requested_by: string;
  note: string | null;
  truncate: boolean;
  table: Pick<JobTable, 'status' | 'rows_done' | 'started_at' | 'ended_at' | 'lake'>;
}

/** `GET /v1/pipelines/{id}/tables/{table}`. */
export interface TableDetail {
  pipeline: string;
  table: string;
  as_of: string;
  /** The node that runs the pipeline; `null` when it couldn't be asked. */
  node: string | null;
  /** The worker's figures of it; `null` without a worker, or when its node couldn't be asked. */
  live: Omit<TableItem, 'pipeline'> | null;
  live_error: { code?: number; error: string; node?: string | null } | null;
  /** Its recorded halt; `copy` for a halt a job's copy caused. */
  halt: { code: string; detail: string; at: string; since: string | null; copy: boolean } | null;
  /** The pipeline's `sink.type`; absent from a node before 1.3.0 (Delta's). */
  sink_type?: SinkAt['type'];
  /** The sink's table (named `delta` for every sink type), read on request (kept 30 s); `null` when there is none, or it couldn't be read. */
  delta: {
    location: string | null;
    version: number;
    files: number | null;
    bytes: number | null;
    /** `null` unless every data file records its count. */
    rows: number | null;
    read_at: string;
  } | null;
  delta_error: string | null;
  columns: Column[];
  /** The jobs that copied it, newest first. */
  jobs: TableJob[];
}
