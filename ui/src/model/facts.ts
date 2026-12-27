// What the console knows, from its reads and the stream, and what follows from it for one
// pipeline.

import type {
  ClusterStatus,
  ConfigNodes,
  EventItem,
  Figures,
  Job,
  NodeFigures,
  PipelineItem,
  PrometheusStatus,
  Removal,
  SinkAt,
  SourceAt,
  TableItem,
  Unreachable,
} from './types';

export interface Facts {
  pipelines: PipelineItem[];
  cluster: ClusterStatus | null;
  config: ConfigNodes | null;
  jobs: Job[];
  /** The pipelines whose jobs couldn't be read, and why. */
  jobsUnreadable: { pipeline: string; error: string }[];
  /** Every pipeline's tables, as `GET /v1/tables` read them. */
  tables: TableItem[];
  /** The pipelines whose holder couldn't be asked for their tables: only their halts are listed. */
  tablesUnreachable: Unreachable[];
  /** Each pipeline's live figures, from the node that runs it. */
  figures: Record<string, Figures>;
  /** Each pipeline's lag over the last hour: `[unix seconds, seconds]`, oldest first. */
  lag: Record<string, [number, number][]>;
  /** The newest events, newest first. */
  events: EventItem[];
  /** Each pipeline's newest accepted pause, stop or resume. */
  actions: Record<string, EventItem>;
  /** The leases lost or taken over in the last hour, newest first. */
  leaseLosses: EventItem[];
  /** The nodes the stream can't follow, since when (ms). */
  unreachable: Record<string, number>;
  /** The pipelines whose lease no node holds (or renews), since when the page saw it (ms). */
  unheld: Record<string, number>;
  /** The removals not torn down yet, oldest first (DA-API-21). */
  removals: Removal[];
  /** Each member's own figures, as the stream last sent them. */
  nodes: Record<string, NodeFigures>;
  /** How the node's Prometheus last answered; `null` when none is configured (or not read). */
  prometheus: PrometheusStatus | null;
  /** When the stream's newest chart sample was taken (ms); `null` before the first. */
  lastSample: number | null;
}

export function empty(): Facts {
  return {
    pipelines: [],
    cluster: null,
    config: null,
    jobs: [],
    jobsUnreadable: [],
    tables: [],
    tablesUnreachable: [],
    figures: {},
    lag: {},
    events: [],
    actions: {},
    leaseLosses: [],
    unreachable: {},
    unheld: {},
    removals: [],
    nodes: {},
    prometheus: null,
    lastSample: null,
  };
}

/**
 * Every pipeline's tables: from its live figures where the stream sent them, else as read. A
 * pipeline whose holder couldn't be asked is as read: the figures it left behind are old.
 */
export function tablesOf(f: Facts): TableItem[] {
  const silent = new Set(f.tablesUnreachable.map((u) => u.pipeline));
  const live = new Set(Object.keys(f.figures).filter((id) => !silent.has(id)));
  return [
    ...f.tables.filter((t) => !live.has(t.pipeline)),
    ...Object.values(f.figures)
      .filter((fig) => live.has(fig.id))
      .flatMap((fig) => fig.tables.map((t) => ({ ...t, pipeline: fig.id }))),
  ];
}

/** A pipeline's lag now: its live figures', else the last sample's; `null` when unknown. */
export function lagOf(f: Facts, id: string): number | null {
  const live = f.figures[id]?.worker?.lag_seconds;
  if (live !== undefined && live !== null) return live;
  const points = f.lag[id];
  return points !== undefined && points.length > 0 ? points[points.length - 1][1] : null;
}

/** When an RFC 3339 time is (ms), `null` for none. */
export function at(t: string | null | undefined): number | null {
  if (t === null || t === undefined) return null;
  const ms = Date.parse(t);
  return Number.isNaN(ms) ? null : ms;
}

const SHORT = {
  postgres: 'PG',
  mysql: 'MY',
  delta: 'Δ',
  iceberg: 'Iceberg',
  object_store: 'files',
  kafka: 'Kafka',
} as const;
const LONG = {
  postgres: 'PostgreSQL',
  mysql: 'MySQL',
  delta: 'Delta',
  iceberg: 'Iceberg',
  object_store: 'Object store',
  kafka: 'Kafka',
} as const;

/** A sink type's name: `Delta`, `Object store`. */
export function sinkName(type: SinkAt['type']): string {
  return LONG[type];
}

/**
 * Whether a sink reports what its commits rewrite: Delta's MERGE (D-MS.15). Another sink only adds
 * files, so it has no such cost, and its version isn't Delta's. A node before 1.3.0 names no type:
 * Delta's.
 */
export function reportsMergeCost(type: SinkAt['type'] | undefined): boolean {
  return (type ?? 'delta') === 'delta';
}

const trim = (s: string) => s.replace(/^\/+|\/+$/g, '');

/** Where a pipeline reads: `PG shop@pg-prod`; a Kafka source its topics' prefix (else their
 * pattern) at its first broker, `Kafka dbz@kafka:9092`. */
export function sourceRoute(s: SourceAt, long = false): string {
  const n = long ? LONG : SHORT;
  if (s.type !== 'kafka') return `${n[s.type]} ${s.db}@${s.host}`;
  const d = s.detail;
  if (d === undefined) return n.kafka;
  const what = d.prefix ?? d.topic ?? '';
  const broker = d.brokers?.[0];
  return `${n.kafka} ${what}${broker === undefined ? '' : `@${broker}`}`;
}

/** Where a pipeline writes: `Δ lake/orders`; Kafka its first broker and topic template (the prefix
 * filled in), `Kafka kafka:9092 shop.{schema}.{table}`; the object store its encoding too. A node
 * before 1.5.0 sends no facts: the bucket and prefix, or Kafka's prefix, alone. */
export function sinkRoute(s: SinkAt, long = false): string {
  const n = long ? LONG : SHORT;
  const d = s.detail;
  const lake = [s.bucket ?? '', trim(s.prefix)].filter((x) => x !== '').join('/');
  if (s.type === 'kafka' && d?.topic !== undefined) {
    const broker = d.brokers?.[0];
    return `${n.kafka}${broker === undefined ? '' : ` ${broker}`} ${d.topic.replaceAll('{prefix}', s.prefix)}`;
  }
  if (s.type === 'object_store' && d?.encoding != null) {
    const where = long && d.location != null ? trim(d.location) : lake;
    return `${n.object_store} ${where} (${d.encoding})`;
  }
  return `${n[s.type]} ${lake}`;
}

/** Where a pipeline reads and writes: `PG orders@pg-prod → Δ lake/orders`, the engines' names
 * written out with `long`. */
export function route(p: { source: SourceAt; sink: SinkAt }, long = false): string {
  return `${sourceRoute(p.source, long)} → ${sinkRoute(p.sink, long)}`;
}

/**
 * A name as one segment of a table's folder, as the sinks escape it (the storage crate's
 * `escape_table_segment`): `%`, `/`, `~` and control characters become `~XX` per UTF-8 byte, and a
 * name of `.` or `..` has its dots escaped.
 */
export function tableSegment(name: string): string {
  if (name === '.' || name === '..') return name.replaceAll('.', '~2E');
  let out = '';
  for (const c of name) {
    const code = c.codePointAt(0) ?? 0;
    const control = code < 0x20 || (code >= 0x7f && code <= 0x9f);
    if (c === '%' || c === '/' || c === '~' || control) {
      for (const b of new TextEncoder().encode(c)) out += `~${b.toString(16).toUpperCase().padStart(2, '0')}`;
    } else out += c;
  }
  return out;
}

/**
 * Where a table goes in its sink: Kafka its topic (the template filled in; a topic's name is never
 * escaped), the object store and Delta its folder under the sink's root, `public/orders`, each name
 * escaped as the sinks do (a schema named `.pipeline-state` is `~2Epipeline-state`). A bare (MySQL)
 * table's schema is the source's database; `null` without the sink's facts (a node before 1.5.0).
 */
export function tableSink(p: { source: SourceAt; sink: SinkAt }, table: string): string | null {
  const dot = table.indexOf('.');
  const schema = dot === -1 ? (p.source.db ?? '') : table.slice(0, dot);
  const name = dot === -1 ? table : table.slice(dot + 1);
  const d = p.sink.detail;
  if (d === undefined) return null;
  if (p.sink.type === 'kafka') {
    if (d.topic === undefined) return null;
    return d.topic.replaceAll('{prefix}', p.sink.prefix).replaceAll('{schema}', schema).replaceAll('{table}', name);
  }
  const folder = tableSegment(schema);
  return `${folder === '.pipeline-state' ? '~2Epipeline-state' : folder}/${tableSegment(name)}`;
}
