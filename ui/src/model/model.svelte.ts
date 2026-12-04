// What every page knows of the cluster (Admin_Console §8): read at once, each part within its own
// time limit, then kept current by the live stream. A part that can't be read keeps what it last
// had and says why. One for the app: moving between pages reads nothing again.

import type { Client } from '../lib/api';
import type { Live } from '../lib/live.svelte';
import { thresholds } from '../overview/attention';
import { at, empty, type Facts } from './facts';
import type {
  Actual,
  ClusterStatus,
  ConfigNodes,
  EventItem,
  Figures,
  Job,
  NodeFigures,
  PipelineItem,
  PrometheusStatus,
  Removal,
  Series,
  Tables,
} from './types';

/** The events the Overview lists. */
export const EVENTS_SHOWN = 8;
/** The newest events read, and kept. */
export const EVENTS_READ = 100;
/** The span of the pipelines' lag lines. */
export const LAG_SPAN_S = 3600;
/** A burst of events reads their parts again once, after this. */
export const REREAD_AFTER_MS = 1_000;
/**
 * A pipeline's page, the Cluster page and a node's page read the cluster again this often: a
 * lease's renewals send no event, and its end (`expires_at`) is only what the last read saw.
 */
export const CLUSTER_REREAD_MS = 5_000;
/**
 * While any removal is listed, the removals are read again this often (the tombstone sweep's
 * cadence): one the next generation undoes is marked done by the sweep, with no event.
 */
export const REMOVALS_REREAD_MS = 30_000;
/**
 * The pages of the pipelines' actions read at most, each up to the server's scan limit, while a
 * paused or stopped pipeline's newest action isn't found yet (who paused it, and when).
 */
export const ACTIONS_PAGES = 20;

export type Part =
  | 'pipelines'
  | 'cluster'
  | 'config'
  | 'jobs'
  | 'tables'
  | 'events'
  | 'actions'
  | 'leases'
  | 'lag'
  | 'removals';
export const PARTS: Part[] = [
  'pipelines',
  'cluster',
  'config',
  'jobs',
  'tables',
  'events',
  'actions',
  'leases',
  'lag',
  'removals',
];

/** Each part as people read it, for the notices that say which couldn't be read. */
export const PART_NAMES: Record<Part, string> = {
  pipelines: 'the pipelines',
  cluster: 'the cluster',
  config: "the nodes' config",
  jobs: 'the snapshot jobs',
  tables: 'the tables',
  events: 'the events',
  actions: "the pipelines' last actions",
  leases: "the hour's lease hand-offs",
  lag: 'the lag lines',
  removals: 'the pending removals',
};

/** When a part was last read (ms), and why its last read failed. */
export interface Read {
  at: number | null;
  error: string | null;
}

const ACTIONS = 'action.pipeline.pause,action.pipeline.stop,action.pipeline.resume';
const LEASES = 'lease.lost,lease.takeover';

/** An action that was carried out: a refused one is recorded under the same kind. */
const accepted = (e: EventItem) => ACTIONS.split(',').includes(e.kind) && e.outcome === 'accepted';

/** Keeps `e` as its pipeline's action when it is newer than the one kept. */
function keepNewest(actions: Record<string, EventItem>, e: EventItem): void {
  if (!accepted(e) || e.pipeline === undefined) return;
  const had = actions[e.pipeline];
  if (had === undefined || (at(had.at) ?? 0) < (at(e.at) ?? 0)) actions[e.pipeline] = e;
}

/** `r` with only the keys in `keep`. */
function only<T>(r: Record<string, T>, keep: Set<string>): Record<string, T> {
  return Object.fromEntries(Object.entries(r).filter(([k]) => keep.has(k)));
}

/** The parts an event's kind changes. */
function partsOf(kind: string): Part[] {
  if (kind.startsWith('job.')) return ['jobs'];
  // A reload may change the thresholds (`cluster`), a pipeline's lag target (`pipelines`) and the
  // lease losses' window (`leases`).
  if (kind.startsWith('config.')) return ['config', 'removals', 'cluster', 'pipelines', 'leases'];
  if (kind === 'pipeline.removed') return ['pipelines', 'removals'];
  if (kind.startsWith('lease.')) return ['cluster', 'pipelines', 'leases', 'tables'];
  if (kind.startsWith('member.')) return ['cluster', 'pipelines', 'tables'];
  if (kind.startsWith('table.') || kind.startsWith('schema.')) return ['tables'];
  if (kind.startsWith('pipeline.')) return ['pipelines'];
  if (kind.startsWith('action.snapshot.')) return ['jobs'];
  if (kind.startsWith('action.pipeline.')) return ['pipelines'];
  return [];
}

export class Model {
  facts = $state<Facts>(empty());
  read = $state<Record<Part, Read>>(
    Object.fromEntries(PARTS.map((p) => [p, { at: null, error: null }])) as Record<Part, Read>,
  );

  #api: Client;
  #pending = new Set<Part>();
  #timer: ReturnType<typeof setTimeout> | undefined;
  /** The pipelines' read under way, which the actions' read waits for before reading on. */
  #pipelines: Promise<void> | null = null;
  /** The cluster's read under way, whose thresholds the lease losses' read waits for. */
  #cluster: Promise<void> | null = null;

  constructor(api: Client) {
    this.#api = api;
  }

  /** Reads `parts` (every part by default), each on its own. */
  async load(parts: Part[] = PARTS): Promise<void> {
    await Promise.all(
      parts.map((p) => {
        const read = this.#loadPart(p);
        if (p === 'pipelines') this.#pipelines = read;
        if (p === 'cluster') this.#cluster = read;
        return read;
      }),
    );
  }

  /** Follows `live`; returns the way to stop. */
  follow(live: Live): () => void {
    const stops = [
      live.onResync(() => void this.load()),
      live.on('pipeline', (d) => this.pipeline(d as PipelineMsg)),
      live.on('figures', (d) => this.figures(d as Figures)),
      live.on('samples', (d) => this.samples(d as SamplesMsg)),
      live.on('event', (d) => this.event(d as EventItem)),
      live.on('members', () => this.#reread(['cluster'])),
      live.on('peer', (d) => this.peer(d as PeerMsg)),
      live.on('node', (d) => this.node(d as NodeFigures)),
    ];
    const removals = setInterval(() => {
      if (this.facts.removals.length > 0) void this.load(['removals']);
    }, REMOVALS_REREAD_MS);
    return () => {
      for (const stop of stops) stop();
      clearInterval(removals);
      clearTimeout(this.#timer);
    };
  }

  /** A node's own figures, every 5 s: the newest it sent wins. */
  node(m: NodeFigures): void {
    const had = this.facts.nodes[m.node];
    if (had !== undefined && (at(had.at) ?? 0) > (at(m.at) ?? 0)) return;
    this.facts.nodes[m.node] = m;
  }

  /** A pipeline's state changed on the node that runs it; `standby` when it stopped running it. */
  pipeline(m: PipelineMsg): void {
    const p = this.facts.pipelines.find((x) => x.id === m.pipeline);
    if (p === undefined || m.actual === 'standby') return;
    const current = this.facts.figures[m.pipeline];
    if (current !== undefined && current.owner_epoch > m.owner_epoch) return;
    p.actual_state = m.actual;
    p.holder = m.node;
    if (current !== undefined) {
      current.actual = m.actual;
      current.error = m.error;
    }
  }

  /** A pipeline's figures: the newest owner's win (a node killed sends no `standby`). */
  figures(m: Figures): void {
    const current = this.facts.figures[m.id];
    if (current !== undefined && current.owner_epoch > m.owner_epoch) return;
    this.facts.figures[m.id] = m;
  }

  /** A chart sample: when it was taken; a pipeline's lag joins its line, which keeps the last hour. */
  samples(m: SamplesMsg): void {
    this.facts.lastSample = Math.max(this.facts.lastSample ?? 0, m.at * 1000);
    const lag = m.series?.lag_seconds;
    if (m.scope !== 'pipeline' || m.pipeline === undefined || lag === undefined) return;
    const points = [...(this.facts.lag[m.pipeline] ?? []), [m.at, lag] as [number, number]];
    this.facts.lag[m.pipeline] = points.filter(([t]) => t > m.at - LAG_SPAN_S);
  }

  /** An event, once written: the newest first, and the parts it changes read again. */
  event(e: EventItem): void {
    if (LEASES.split(',').includes(e.kind) && !this.facts.leaseLosses.some((x) => x.key === e.key)) {
      this.facts.leaseLosses = [e, ...this.facts.leaseLosses];
    }
    if (this.facts.events.some((x) => x.key === e.key)) return;
    this.facts.events = [e, ...this.facts.events].slice(0, EVENTS_READ);
    keepNewest(this.facts.actions, e);
    this.#reread(partsOf(e.kind));
  }

  /** Another node followed again, or not reachable. */
  peer(m: PeerMsg): void {
    if (m.state === 'unreachable') {
      this.facts.unreachable[m.peer] ??= Date.now();
    } else if (m.peer in this.facts.unreachable) {
      delete this.facts.unreachable[m.peer];
      // Its events of the gap aren't sent again (Admin_Console §8.1): they are read.
      this.#reread(['events', 'pipelines', 'cluster', 'leases', 'removals']);
    }
  }

  #reread(parts: Part[]): void {
    for (const p of parts) this.#pending.add(p);
    if (this.#timer !== undefined || this.#pending.size === 0) return;
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      const parts = [...this.#pending];
      this.#pending.clear();
      void this.load(parts);
    }, REREAD_AFTER_MS);
  }

  async #loadPart(part: Part): Promise<void> {
    try {
      const f = this.facts;
      switch (part) {
        case 'pipelines': {
          f.pipelines = (await this.#api.get<{ pipelines: PipelineItem[] }>('/v1/pipelines')).pipelines;
          // A removed pipeline's figures, lag and actions go with it.
          const ids = new Set(f.pipelines.map((p) => p.id));
          f.figures = only(f.figures, ids);
          f.lag = only(f.lag, ids);
          f.actions = only(f.actions, ids);
          f.unheld = only(f.unheld, ids);
          break;
        }
        case 'cluster': {
          f.cluster = await this.#api.get<ClusterStatus>('/v1/cluster/status');
          const unheld: Record<string, number> = {};
          for (const l of f.cluster.pipelines) {
            if (l.holder === null || l.holder_stale) unheld[l.id] = f.unheld[l.id] ?? Date.now();
          }
          f.unheld = unheld;
          // A member removed gets no more `peer`: it is out of reach no longer.
          const members = new Set(f.cluster.members.map((m) => m.node));
          f.unreachable = only(f.unreachable, members);
          f.nodes = only(f.nodes, members);
          break;
        }
        case 'config':
          f.config = await this.#api.get<ConfigNodes>('/v1/config/nodes');
          break;
        case 'jobs': {
          const read = await this.#api.get<{ jobs: Job[]; unreadable: Facts['jobsUnreadable'] }>('/v1/snapshots');
          f.jobs = read.jobs;
          f.jobsUnreadable = read.unreadable;
          break;
        }
        case 'tables': {
          const read = await this.#api.get<Tables>('/v1/tables');
          f.tables = read.tables;
          f.tablesUnreachable = read.unreachable;
          break;
        }
        case 'events':
          f.events = (
            await this.#api.get<{ events: EventItem[] }>(`/v1/events?limit=${EVENTS_READ}`)
          ).events;
          break;
        case 'actions': {
          // A page stops at the server's scan limit and names where to go on: read on while a
          // paused or stopped pipeline's action isn't found, the first page drawn already.
          const read = `/v1/events?kind=${ACTIONS}&limit=1000`;
          let page = await this.#api.get<{ events: EventItem[]; next?: string | null }>(read);
          for (const e of page.events) keepNewest(f.actions, e);
          await this.#pipelines;
          const missing = () =>
            f.pipelines.some(
              (p) => (p.desired_state === 'paused' || p.desired_state === 'stopped') && f.actions[p.id] === undefined,
            );
          for (let pages = 1; pages < ACTIONS_PAGES && page.next != null && missing(); pages++) {
            page = await this.#api.get(`${read}&after=${encodeURIComponent(page.next)}`);
            for (const e of page.events) keepNewest(f.actions, e);
          }
          break;
        }
        case 'leases': {
          await this.#cluster;
          const since = new Date(Date.now() - thresholds(f).leaseLossWithinS * 1000).toISOString();
          const { events } = await this.#api.get<{ events: EventItem[] }>(
            `/v1/events?kind=${LEASES}&since=${since}&limit=1000`,
          );
          f.leaseLosses = events;
          break;
        }
        case 'removals':
          f.removals = (await this.#api.get<{ removals: Removal[] }>('/v1/cluster/removals')).removals;
          break;
        case 'lag': {
          const { series, prometheus } = await this.#api.get<{ series: Series[]; prometheus?: PrometheusStatus }>(
            '/v1/history?series=lag_seconds',
          );
          f.prometheus = prometheus ?? null;
          f.lag = Object.fromEntries(
            series.filter((s) => s.pipeline !== undefined).map((s) => [s.pipeline!, s.points]),
          );
          break;
        }
      }
      this.read[part] = { at: Date.now(), error: null };
    } catch (e) {
      this.read[part] = { at: this.read[part].at, error: e instanceof Error ? e.message : String(e) };
    }
  }
}

/** The stream's `pipeline` message. */
export interface PipelineMsg {
  pipeline: string;
  actual: Actual | 'standby';
  error: string | null;
  node: string;
  owner_epoch: number;
}

/** The stream's `samples` message. */
export interface SamplesMsg {
  scope: 'pipeline' | 'node';
  pipeline?: string;
  at: number;
  series?: Record<string, number>;
  /** A pipeline's tables' values, by table as the history keeps it (`schema.table`). */
  tables?: Record<string, Record<string, number>>;
}

/** The stream's `peer` message. */
export interface PeerMsg {
  peer: string;
  state: 'following' | 'unreachable';
  error?: string;
}
