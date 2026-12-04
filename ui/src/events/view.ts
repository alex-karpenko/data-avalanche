// The Events page's view (Admin_Console §4, §6; mockup 09): the range and the filters in the
// address, what each chip shows, each event's tag, the histogram's bars, the days, and the events
// around one. The server filters by time, object, actor, node and text; the chips and the
// histogram's narrowing are the page's own, over the events it read.

import { at } from '../model/facts';
import type { EventItem } from '../model/types';
import { clock } from '../lib/format';

const MIN = 60_000;
const HOUR = 60 * MIN;
const DAY = 24 * HOUR;

/** The ranges a click picks, ending now; `custom` is `since` (and `until`) as times. */
export const RANGES = [
  { id: '1h', label: '1 h', ms: HOUR, bucket: MIN },
  { id: '24h', label: '24 h', ms: DAY, bucket: 15 * MIN },
  { id: '7d', label: '7 d', ms: 7 * DAY, bucket: 2 * HOUR },
  { id: '30d', label: '30 d', ms: 30 * DAY, bucket: 6 * HOUR },
] as const;
export type RangeId = (typeof RANGES)[number]['id'];
export const DEFAULT_RANGE: RangeId = '24h';

export const SHOWS = [
  { id: 'all', label: 'Everything' },
  { id: 'problems', label: 'Problems' },
  { id: 'people', label: "People's actions" },
  { id: 'cluster', label: 'Cluster' },
  { id: 'config', label: 'Config' },
  { id: 'snapshots', label: 'Snapshots' },
  { id: 'schema', label: 'Schema' },
] as const;
export type Show = (typeof SHOWS)[number]['id'];

/** The page's view, as its address says it. Times are ms. */
export interface EventsQuery {
  /** A range ending now, or `null` for `since` and `until` as times. */
  range: RangeId | null;
  since: number | null;
  until: number | null;
  /** The histogram's narrowing: only the events in `[from, to)`. */
  from: number | null;
  to: number | null;
  show: Show;
  object: string | null;
  actor: string | null;
  node: string | null;
  q: string | null;
  /** The event opened, by its key. */
  event: string | null;
}

const time = (v: string | null): number | null => {
  if (v === null || v === '') return null;
  const t = Date.parse(v);
  return Number.isNaN(t) ? null : t;
};
const text = (v: string | null): string | null => (v === null || v.trim() === '' ? null : v);

export function parseQuery(p: URLSearchParams): EventsQuery {
  const since = p.get('since');
  const range = RANGES.find((r) => r.id === since)?.id ?? null;
  const show = SHOWS.find((s) => s.id === p.get('show'))?.id ?? 'all';
  const custom = range === null ? time(since) : null;
  return {
    range: range ?? (custom === null ? DEFAULT_RANGE : null),
    since: custom,
    until: custom === null ? null : time(p.get('until')),
    from: time(p.get('from')),
    to: time(p.get('to')),
    show,
    object: text(p.get('object')),
    actor: text(p.get('actor')),
    node: text(p.get('node')),
    q: text(p.get('q')),
    event: text(p.get('event')),
  };
}

const iso = (ms: number) => new Date(ms).toISOString();

/** The query part of the page's address: what differs from the default view. */
export function queryString(q: EventsQuery): string {
  const p = new URLSearchParams();
  if (q.range !== null && q.range !== DEFAULT_RANGE) p.set('since', q.range);
  if (q.range === null && q.since !== null) p.set('since', iso(q.since));
  if (q.range === null && q.until !== null) p.set('until', iso(q.until));
  if (q.from !== null && q.to !== null) {
    p.set('from', iso(q.from));
    p.set('to', iso(q.to));
  }
  if (q.show !== 'all') p.set('show', q.show);
  for (const k of ['object', 'actor', 'node', 'q', 'event'] as const) {
    const v = q[k];
    if (v !== null) p.set(k, v);
  }
  const s = p.toString();
  return s === '' ? '' : `?${s}`;
}

/** The span the page reads: `[since, until)`, ending now for a range. */
export function spanOf(q: EventsQuery, now: number): { since: number; until: number } {
  if (q.range !== null) return { since: now - RANGES.find((r) => r.id === q.range)!.ms, until: now };
  const until = q.until ?? now;
  return { since: q.since ?? until - DAY, until };
}

/** What the server reads: the span and the filters it applies (`limit` and `after` are added). */
export function serverFilter(q: EventsQuery, span: { since: number; until: number }): string {
  const p = new URLSearchParams();
  p.set('since', iso(span.since));
  if (q.range === null) p.set('until', iso(span.until));
  for (const k of ['object', 'actor', 'node', 'q'] as const) {
    const v = q[k];
    if (v !== null) p.set(k, v);
  }
  return p.toString();
}

/** The read the address asks of the server: the page reads again when it changes. */
export function serverKey(q: EventsQuery): string {
  return JSON.stringify([q.range, q.since, q.until, q.object, q.actor, q.node, q.q]);
}

const family = (kind: string) => kind.split('.')[0];

/** Whether `e` is one chip `show` shows. */
export function shows(e: EventItem, show: Show): boolean {
  const f = family(e.kind);
  switch (show) {
    case 'all':
      return true;
    case 'problems':
      return e.severity !== 'info';
    case 'people':
      return e.actor !== undefined;
    case 'cluster':
      return f === 'lease' || f === 'member' || f === 'pipeline';
    case 'config':
      return f === 'config';
    case 'snapshots':
      return f === 'job' || e.kind.startsWith('action.snapshot.');
    case 'schema':
      return f === 'schema' || f === 'table';
  }
}

/** How many of `events` each chip shows. */
export function counts(events: EventItem[]): Record<Show, number> {
  return Object.fromEntries(SHOWS.map((s) => [s.id, events.filter((e) => shows(e, s.id)).length])) as Record<Show, number>;
}

/** The events the page lists: the chip's, inside the histogram's narrowing; newest first. */
export function view(events: EventItem[], q: EventsQuery): EventItem[] {
  return events.filter((e) => {
    const t = at(e.at) ?? 0;
    return shows(e, q.show) && (q.from === null || q.to === null || (t >= q.from && t < q.to));
  });
}

/** An event's tag, its family then what happened: `cluster · takeover`, `action · snapshot`. */
export function tagOf(kind: string): string {
  const [first, second, ...rest] = kind.split('.');
  const last = rest.at(-1) ?? second ?? '';
  if (first === 'action') return `action · ${second ?? ''}`;
  if (first === 'lease' || first === 'member') return `cluster · ${second ?? ''}`;
  if (first === 'job') return `snapshot · ${second ?? ''}`;
  if (kind === 'config.published') return 'config · generation';
  return `${first} · ${last}`;
}

/** An event's colour on the histogram and in its row: red, orange, a person's blue, or none. */
export type Tone = 'red' | 'orange' | 'blue' | 'neutral';
export function toneOf(e: EventItem): Tone {
  if (e.severity === 'error') return 'red';
  if (e.severity === 'warning') return 'orange';
  return e.actor === undefined ? 'neutral' : 'blue';
}

export const TONES: Tone[] = ['red', 'orange', 'blue', 'neutral'];

export interface Bar {
  /** Its bucket, `[start, end)` in ms. */
  start: number;
  end: number;
  /** Each tone's count. */
  n: Record<Tone, number>;
  total: number;
}

export interface Histogram {
  bars: Bar[];
  bucket: number;
  /** The tallest bar's count, at least 1. */
  max: number;
  /** A label every few bars: `x` is the share of the span from its start. */
  ticks: { x: number; label: string }[];
}

/** A time label's width a character, at the histogram's 11 px text (digits and a colon). */
export const HISTOGRAM_CHAR_PX = 6.5;

/** The ticks whose label fits inside a histogram `width` pixels wide: a label starts at its
 * bar, so one too near the right edge is left out rather than cut off. */
export function ticksThatFit(ticks: Histogram['ticks'], width: number): Histogram['ticks'] {
  return ticks.filter((k) => k.x * width + k.label.length * HISTOGRAM_CHAR_PX <= width);
}

/** A custom span's bucket: about 96 bars, on a whole minute, quarter hour, hour or day. */
function bucketOf(span: number): number {
  const steps = [MIN, 5 * MIN, 15 * MIN, HOUR, 2 * HOUR, 6 * HOUR, DAY];
  return steps.find((s) => span / s <= 120) ?? DAY;
}

/** The events of `span` a bucket a bar, each bar's count by tone. */
export function histogram(events: EventItem[], q: EventsQuery, span: { since: number; until: number }): Histogram {
  const bucket = RANGES.find((r) => r.id === q.range)?.bucket ?? bucketOf(span.until - span.since);
  const first = Math.floor(span.since / bucket) * bucket;
  const bars: Bar[] = [];
  for (let s = first; s < span.until; s += bucket) {
    bars.push({ start: s, end: s + bucket, n: { red: 0, orange: 0, blue: 0, neutral: 0 }, total: 0 });
  }
  for (const e of events) {
    if (!shows(e, q.show)) continue;
    const t = at(e.at);
    if (t === null || t < first || t >= span.until) continue;
    const b = bars[Math.floor((t - first) / bucket)];
    b.n[toneOf(e)] += 1;
    b.total += 1;
  }
  const max = Math.max(1, ...bars.map((b) => b.total));
  const whole = span.until - first;
  const every = Math.max(1, Math.round(bars.length / 5));
  const ticks = bars
    .filter((_, i) => i % every === 0)
    .map((b) => ({ x: (b.start - first) / whole, label: tick(b.start, span.until - span.since) }));
  return { bars, bucket, max, ticks };
}

function tick(t: number, span: number): string {
  if (span <= 2 * DAY) return clock(t);
  const d = new Date(t);
  return `${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
}

/** The time at a share `x` (0–1) of the histogram's width. */
export function timeAt(h: Histogram, x: number): number {
  const first = h.bars[0]?.start ?? 0;
  const last = h.bars.at(-1)?.end ?? first;
  return Math.round(first + Math.min(1, Math.max(0, x)) * (last - first));
}

/** `events` under each day's heading, newest first: `Today`, `Yesterday`, then `11-24`. */
export function days(events: EventItem[], now: number): { day: string; events: EventItem[] }[] {
  const out: { day: string; events: EventItem[] }[] = [];
  const today = new Date(now).toDateString();
  const yesterday = new Date(now - DAY).toDateString();
  for (const e of events) {
    const d = new Date(at(e.at) ?? 0);
    const s = d.toDateString();
    const day =
      s === today
        ? 'Today'
        : s === yesterday
          ? 'Yesterday'
          : `${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
    const last = out.at(-1);
    if (last?.day === day) last.events.push(e);
    else out.push({ day, events: [e] });
  }
  return out;
}

/** How near in time an event is to another to be listed beside it. */
export const RELATED_WITHIN_MS = 15 * MIN;
/** The most events listed beside one. */
export const RELATED_SHOWN = 8;

/** What an event names: its pipeline and its object. */
const names = (e: EventItem) => [e.pipeline, e.object].filter((n): n is string => n !== undefined);

/** The events within 15 min of `e` that name what it names, oldest first. */
export function related(e: EventItem, events: EventItem[]): EventItem[] {
  const t = at(e.at) ?? 0;
  const mine = new Set(names(e));
  return events
    .filter((x) => x.key !== e.key && Math.abs((at(x.at) ?? 0) - t) <= RELATED_WITHIN_MS)
    .filter((x) => names(x).some((n) => mine.has(n)))
    .sort((a, b) => (at(a.at) ?? 0) - (at(b.at) ?? 0))
    .slice(0, RELATED_SHOWN);
}

/** An opened event's lines: what was recorded of it, then who recorded it. */
export function details(e: EventItem): [string, string][] {
  const out: [string, string][] = Object.entries(e.detail ?? {}).map(([k, v]) => [k.charAt(0).toUpperCase() + k.slice(1), v]);
  if (e.actor !== undefined) out.push(['By', `${e.actor.name} (${e.actor.role})`]);
  if (e.note !== undefined) out.push(['Note', e.note]);
  out.push(['Recorded by', e.node]);
  return out;
}

/** Where an event's objects are shown: its pipeline's page, its job's, its node's, its table's. */
export function links(e: EventItem, nodes: string[]): { label: string; href: string }[] {
  const out: { label: string; href: string }[] = [];
  const enc = encodeURIComponent;
  if (e.pipeline !== undefined) out.push({ label: e.pipeline, href: `/ui/pipelines/${enc(e.pipeline)}` });
  const o = e.object;
  if (o === undefined || o === e.pipeline) return out;
  if (o.includes('~')) out.push({ label: `job ${o.slice(o.lastIndexOf('~') + 1).slice(-8)}`, href: `/ui/snapshots/${enc(o)}` });
  else if (nodes.includes(o)) out.push({ label: o, href: `/ui/cluster/nodes/${enc(o)}` });
  else if (e.pipeline !== undefined) out.push({ label: o, href: `/ui/tables/${enc(e.pipeline)}/${enc(o)}` });
  return out;
}
