// The snapshot jobs (mockup 08): the running ones with their progress, the queued ones, the last
// 24 hours a lane a pipeline, then every job the newest asked first. The list's filters live in
// the address, as every list's.

import { clock, duration, stamp } from '../lib/format';
import { compact } from '../lib/series';
import { at, type Facts } from '../model/facts';
import { modeOf, sinkWords } from '../model/sinks';
import type { Job, JobStatus } from '../model/types';
import { shortJob } from '../overview/attention';
import type { Tone } from '../overview/derive';

/** The timeline's span. */
export const TIMELINE_S = 86_400;
/**
 * While a job runs or waits, the jobs are read again this often: a job's progress comes on no
 * event, only its end does.
 */
export const JOBS_REREAD_MS = 5_000;
/** The narrowest bar drawn, so a short job stays one to hover and click. */
const MIN_BAR = 2;

export const jobHref = (id: string) => `/ui/snapshots/${encodeURIComponent(id)}`;
const pipelineHref = (id: string) => `/ui/pipelines/${encodeURIComponent(id)}`;

const TONES: Record<JobStatus, Tone> = {
  queued: 'grey',
  running: 'blue',
  cancelling: 'orange',
  completed: 'green',
  failed: 'red',
  cancelled: 'grey',
};

/** Its share copied: `41%`, `null` without every table's estimate. */
function share(j: Job): string | null {
  return j.estimate ? `${Math.min(99, Math.floor((j.rows_done / j.estimate) * 100))}%` : null;
}

/** Its state: `running 41%`, `cancelling`, `failed`. */
export function jobState(j: Job): { label: string; tone: Tone } {
  const pct = j.status === 'running' ? share(j) : null;
  return { label: pct === null ? j.status : `${j.status} ${pct}`, tone: TONES[j.status] };
}

/** Its tables: one by name, more by their count. */
export const tablesOf = (j: Job) => (j.tables.length === 1 ? j.tables[0].table : `${j.tables.length} tables`);

/** Its rows copied against the source's estimate: `2.6 M / ~4.2 M`. */
function rowsOf(j: Job): string {
  if (j.status === 'queued') return '—';
  return `${compact(j.rows_done)}${j.estimate === null ? '' : ` / ~${compact(j.estimate)}`}`;
}

/** Who cancelled it, and why. */
const cancelOf = (j: Job) =>
  j.cancel === null ? null : `cancelled by ${j.cancel.by}${j.cancel.note === null ? '' : ` "${j.cancel.note}"`}`;

export interface JobRow {
  id: string;
  short: string;
  href: string;
  pipeline: string;
  pipelineHref: string;
  tables: string;
  status: JobStatus;
  state: { label: string; tone: Tone };
  /** When it was asked. */
  started: string;
  /** Who asked, and why. */
  by: string;
  requestedBy: string;
  rows: string;
  /** How long it took, or its ETA while it runs. */
  took: string;
  /** Truncate, its error, who cancelled it, the job it retries. */
  options: string;
}

/** Every job, the newest asked first. */
export function jobRows(f: Facts, now: number): JobRow[] {
  return [...f.jobs]
    .sort((a, b) => (at(b.requested_at) ?? 0) - (at(a.requested_at) ?? 0) || b.job_id.localeCompare(a.job_id))
    .map((j) => {
      const asked = at(j.requested_at) ?? now;
      const ended = at(j.finished_at);
      const options = [
        j.truncate ? 'truncate' : null,
        j.error,
        cancelOf(j),
        j.retry_of === null ? null : `retries ${shortJob(j.retry_of)}`,
      ].filter((o) => o !== null);
      return {
        id: j.job_id,
        short: shortJob(j.job_id),
        href: jobHref(j.job_id),
        pipeline: j.pipeline,
        pipelineHref: pipelineHref(j.pipeline),
        tables: tablesOf(j),
        status: j.status,
        state: jobState(j),
        started: stamp(asked, now),
        by: `${j.requested_by}${j.note === null ? '' : ` "${j.note}"`}`,
        requestedBy: j.requested_by,
        rows: rowsOf(j),
        took:
          ended !== null
            ? duration((ended - asked) / 1000)
            : j.eta_seconds !== null
              ? `ETA ${duration(j.eta_seconds)}`
              : '—',
        options: options.join(' · '),
      };
    });
}

/** The node that runs a pipeline: its live figures', else its lease holder. */
export function nodeOf(f: Facts, pipeline: string): string | null {
  return f.figures[pipeline]?.node ?? f.pipelines.find((p) => p.id === pipeline)?.holder ?? null;
}

export interface Card {
  short: string;
  href: string;
  /** `b9cf79cb · customers · 3 tables · truncate · on n1`. */
  title: string;
  /** `41% · table 2 of 3 · 1.1 M of ~2.7 M rows · 18 k rows/s · ETA 22m 0s`. */
  progress: string;
  /** `by ci-bot 13:30 "why"`. */
  by: string;
  /** The tables lake readers see empty or partly copied until it ends; `null` for none. */
  lake: string | null;
}

/** The running jobs (and those cancelling), the newest asked first. */
export function runningCards(f: Facts, now: number): Card[] {
  return [...f.jobs]
    .filter((j) => j.status === 'running' || j.status === 'cancelling')
    .sort((a, b) => (at(b.requested_at) ?? 0) - (at(a.requested_at) ?? 0))
    .map((j) => {
      const node = nodeOf(f, j.pipeline);
      const title = [shortJob(j.job_id), j.pipeline, tablesOf(j), j.truncate ? 'truncate' : null, node === null ? null : `on ${node}`];
      const done = j.tables.filter((t) => t.status === 'completed').length;
      const progress = [
        j.status === 'cancelling' ? 'cancelling' : share(j),
        j.tables.length > 1 ? `table ${Math.min(done + 1, j.tables.length)} of ${j.tables.length}` : null,
        `${compact(j.rows_done)}${j.estimate === null ? '' : ` of ~${compact(j.estimate)}`} rows`,
        j.rate === null ? null : `${compact(j.rate)} rows/s`,
        j.eta_seconds === null ? null : `ETA ${duration(j.eta_seconds)}`,
      ];
      const seen = j.tables.filter((t) => t.lake === 'empty' || t.lake === 'partial');
      const sink = f.pipelines.find((p) => p.id === j.pipeline)?.sink;
      const readers = sinkWords(sink?.type, modeOf(sink)).readers;
      const lake =
        seen.length === 0
          ? null
          : seen.length === 1
            ? `${seen[0].table} is ${seen[0].lake === 'empty' ? 'empty' : 'partly copied'} for ${readers} until it ends.`
            : `${seen.map((t) => t.table).join(', ')} are empty or partly copied for ${readers} until it ends.`;
      return {
        short: shortJob(j.job_id),
        href: jobHref(j.job_id),
        title: title.filter((p) => p !== null).join(' · '),
        progress: progress.filter((p) => p !== null).join(' · '),
        by: `by ${j.requested_by} ${stamp(at(j.requested_at) ?? now, now)}${j.note === null ? '' : ` "${j.note}"`}`,
        lake,
      };
    });
}

/** The queued jobs, waiting for their pipeline's owner to take them, the oldest first. */
export function queuedLines(f: Facts, now: number): { short: string; href: string; text: string }[] {
  return [...f.jobs]
    .filter((j) => j.status === 'queued')
    .sort((a, b) => (at(a.requested_at) ?? 0) - (at(b.requested_at) ?? 0))
    .map((j) => ({
      short: shortJob(j.job_id),
      href: jobHref(j.job_id),
      text: `${j.pipeline} · ${tablesOf(j)}, waiting for the pipeline's owner to take it (asked ${stamp(at(j.requested_at) ?? now, now)})`,
    }));
}

export interface Bar {
  short: string;
  href: string;
  x: number;
  w: number;
  tone: Tone;
  /** `8996abb4 failed · asked by Oleksii`. */
  title: string;
}

export interface Timeline {
  /** A pipeline's jobs of the day, the pipeline whose first began earliest first. */
  lanes: { pipeline: string; bars: Bar[] }[];
  /** The edges' labels lean inwards, so neither is cut off. */
  ticks: { x: number; label: string; anchor: 'start' | 'middle' | 'end' }[];
}

/** The pipelines' names column, left of the lanes (CSS pixels). */
export const TIMELINE_NAMES = 120;
/** Before the panel is measured: the width the timeline had when it was drawn stretched. */
const PLOT_UNMEASURED = 720;
const PLOT_MIN = 240;
/** A name's characters that fit the names column at 11 px. */
const NAME_FITS = 18;

/** The lanes' width in a panel `box` wide: what the names leave, at least 240. */
export const plotWidth = (box: number): number => (box > 0 ? Math.max(PLOT_MIN, box - TIMELINE_NAMES) : PLOT_UNMEASURED);

/** A pipeline's name as the names column shows it; one too long ends in "…" (its title says it all). */
export const laneName = (pipeline: string): string =>
  pipeline.length <= NAME_FITS ? pipeline : `${pipeline.slice(0, NAME_FITS - 1)}…`;

/** The last 24 hours, `width` wide: each job a bar from its ask to its end (or now). */
export function timeline(jobs: Job[], now: number, width: number): Timeline {
  const from = now - TIMELINE_S * 1000;
  const x = (t: number) => ((t - from) / (TIMELINE_S * 1000)) * width;
  const by = new Map<string, { start: number; bars: Bar[] }>();
  for (const j of jobs) {
    const asked = at(j.requested_at) ?? now;
    const ended = at(j.finished_at) ?? now;
    if (ended < from) continue;
    const start = Math.max(asked, from);
    const lane = by.get(j.pipeline) ?? { start, bars: [] };
    lane.start = Math.min(lane.start, start);
    lane.bars.push({
      short: shortJob(j.job_id),
      href: jobHref(j.job_id),
      x: x(start),
      w: Math.max(MIN_BAR, x(ended) - x(start)),
      tone: TONES[j.status],
      title: `${shortJob(j.job_id)} ${jobState(j).label} · asked by ${j.requested_by}`,
    });
    by.set(j.pipeline, lane);
  }
  const lanes = [...by.entries()]
    .sort(([a, x], [b, y]) => x.start - y.start || a.localeCompare(b))
    .map(([pipeline, l]) => ({ pipeline, bars: l.bars.sort((a, b) => b.x - a.x) }));
  const day = new Date(now).toDateString();
  const ticks = [0, 1, 2, 3].map((k) => {
    const t = from + k * 6 * 3_600_000;
    return { x: x(t), label: `${new Date(t).toDateString() === day ? '' : 'yesterday '}${clock(t)}`, anchor: k === 0 ? ('start' as const) : ('middle' as const) };
  });
  return { lanes, ticks: [...ticks, { x: width, label: 'now', anchor: 'end' }] };
}

export type Show = 'all' | 'running' | 'queued' | 'failed' | 'cancelled' | 'completed';
export const SHOWS: { id: Show; label: string }[] = [
  { id: 'all', label: 'All' },
  { id: 'running', label: 'Running' },
  { id: 'queued', label: 'Queued' },
  { id: 'failed', label: 'Failed' },
  { id: 'cancelled', label: 'Cancelled' },
  { id: 'completed', label: 'Completed' },
];

/** The list's view, as its address keeps it. */
export interface JobsQuery {
  show: Show;
  pipeline: string | null;
  /** Who asked. */
  by: string | null;
}

export function parseQuery(q: URLSearchParams): JobsQuery {
  const show = q.get('show');
  return {
    show: SHOWS.some((s) => s.id === show) ? (show as Show) : 'all',
    pipeline: q.get('pipeline') || null,
    by: q.get('by') || null,
  };
}

/** The query of `l`, `''` for the default view. */
export function queryString(l: JobsQuery): string {
  const q = new URLSearchParams();
  if (l.show !== 'all') q.set('show', l.show);
  if (l.pipeline !== null) q.set('pipeline', l.pipeline);
  if (l.by !== null) q.set('by', l.by);
  const s = q.toString();
  return s === '' ? '' : `?${s}`;
}

/** A cancel asked and not yet done is running still. */
function shows(r: JobRow, show: Show): boolean {
  return show === 'all' || r.status === show || (show === 'running' && r.status === 'cancelling');
}

export function counts(all: JobRow[]): Record<Show, number> {
  return Object.fromEntries(SHOWS.map((s) => [s.id, all.filter((r) => shows(r, s.id)).length])) as Record<Show, number>;
}

/** The rows `l` shows, the newest asked first. */
export function view(all: JobRow[], l: JobsQuery): JobRow[] {
  return all.filter(
    (r) => shows(r, l.show) && (l.pipeline === null || r.pipeline === l.pipeline) && (l.by === null || r.requestedBy === l.by),
  );
}
