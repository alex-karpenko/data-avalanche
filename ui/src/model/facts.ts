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

/** Where a pipeline reads and writes: `PG orders@pg-prod → Δ lake/orders`, the engines' names
 * written out with `long`. Kafka has no bucket: its prefix is the topics'. */
export function route(p: { source: SourceAt; sink: SinkAt }, long = false): string {
  const n = long ? LONG : SHORT;
  const lake = [p.sink.bucket ?? '', p.sink.prefix.replace(/^\/+|\/+$/g, '')]
    .filter((s) => s !== '')
    .join('/');
  return `${n[p.source.type]} ${p.source.db}@${p.source.host} → ${n[p.sink.type]} ${lake}`;
}
