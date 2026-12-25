// The table list (mockup 07): every table across pipelines, worst first, with what a lake reader
// asks of it: how fresh it is. Its filters and sort live in the address, as the pipeline list's.

import { ago, clock, duration } from '../lib/format';
import { at, reportsMergeCost, tablesOf, type Facts } from '../model/facts';
import type { EventItem, SinkAt, TableItem } from '../model/types';
import type { Tone } from '../overview/derive';

/** A table as the server lists it (`GET /v1/tables`' `listed_as`), worst first. */
export type Listed = 'halted' | 'stale' | 'snapshot' | 'costly' | 'streaming' | 'copied';
const LISTED: Listed[] = ['halted', 'stale', 'snapshot', 'costly', 'streaming', 'copied'];
/** A schema change shows for this long. */
export const SCHEMA_SHOWN_S = 86_400;

/** Whether the last MERGE rewrote over half the table's files (D-MS.15). */
const costlyOf = (t: Pick<TableItem, 'files_rewritten' | 'files'>) =>
  t.files_rewritten !== null && t.files !== null && t.files > 0 && t.files_rewritten * 2 > t.files;

/**
 * `merges`: whether the table's sink reports a MERGE's cost (`reportsMergeCost`); `true` is
 * Delta's.
 */
export function listedAs(t: TableItem, merges = true): Listed {
  if (t.halt !== null || t.state === 'halted') return 'halted';
  if (t.stale) return 'stale';
  if (t.state === 'snapshot') return 'snapshot';
  if (t.state === 'copied') return 'copied';
  return merges && costlyOf(t) ? 'costly' : 'streaming';
}

export type Show = 'all' | 'halted' | 'stale' | 'schema' | 'costly' | 'snapshot';
export const SHOWS: { id: Show; label: string }[] = [
  { id: 'all', label: 'All' },
  { id: 'halted', label: 'Halted' },
  { id: 'stale', label: 'Stale' },
  { id: 'schema', label: 'Schema changed, 24 h' },
  { id: 'costly', label: 'Costly MERGE' },
  { id: 'snapshot', label: 'Snapshotting' },
];

export type Column = 'table' | 'pipeline' | 'fresh' | 'changes' | 'version';
const COLUMNS: Column[] = ['table', 'pipeline', 'fresh', 'changes', 'version'];
/** The columns sorted biggest first on their first click: the most behind, the busiest. */
const NUMERIC: Column[] = ['fresh', 'changes', 'version'];

/** The list's view, as its address keeps it. */
export interface TablesQuery {
  show: Show;
  pipeline: string | null;
  text: string;
  /** `null`: worst first. */
  sort: Column | null;
  desc: boolean;
}

export function parseQuery(q: URLSearchParams): TablesQuery {
  const show = q.get('show');
  const sort = q.get('sort');
  return {
    show: SHOWS.some((s) => s.id === show) ? (show as Show) : 'all',
    pipeline: q.get('pipeline') || null,
    text: q.get('q') ?? '',
    sort: COLUMNS.includes(sort as Column) ? (sort as Column) : null,
    desc: q.has('desc'),
  };
}

/** The query of `l`, `''` for the default view. */
export function queryString(l: TablesQuery): string {
  const q = new URLSearchParams();
  if (l.show !== 'all') q.set('show', l.show);
  if (l.pipeline !== null) q.set('pipeline', l.pipeline);
  if (l.text !== '') q.set('q', l.text);
  if (l.sort !== null) q.set('sort', l.sort);
  if (l.sort !== null && l.desc) q.set('desc', '');
  const s = q.toString().replace(/desc=(&|$)/, 'desc$1');
  return s === '' ? '' : `?${s}`;
}

/** The view after a click on `column`'s heading: sorted by it, the other way on a second click. */
export function sortBy(l: TablesQuery, column: Column): TablesQuery {
  if (l.sort === column) return { ...l, desc: !l.desc };
  return { ...l, sort: column, desc: NUMERIC.includes(column) };
}

/** A table's key in the lines: its pipeline and its name. */
export const lineKey = (pipeline: string, table: string) => `${pipeline}/${table}`;
export const tableHref = (pipeline: string, table: string) =>
  `/ui/tables/${encodeURIComponent(pipeline)}/${encodeURIComponent(table)}`;

/**
 * Whether an event's object names `table`: MySQL's events name a table with its database, its
 * rows without (PostgreSQL's are `schema.table` everywhere).
 */
export function names(mysql: boolean, object: string | undefined, table: string): boolean {
  if (object === undefined) return false;
  const dot = object.indexOf('.');
  return (mysql && dot !== -1 ? object.slice(dot + 1) : object) === table;
}

export interface TableRow {
  key: string;
  pipeline: string;
  table: string;
  href: string;
  pipelineHref: string;
  listed: Listed;
  /** Its place worst first. */
  order: number;
  state: { label: string; tone: Tone };
  /** What lake readers see: `8 s ago`, or a halted table's `13:41 · 26m 0s behind`. */
  fresh: string;
  /** Seconds since what lake readers see; `null` when unknown. */
  behind: number | null;
  /** Its changes in the last minute; `null` when its pipeline's holder couldn't be asked. */
  changes: number | null;
  /** Its changes a minute over 6 hours. */
  points: [number, number][];
  version: number | null;
  /** The last MERGE's files rewritten, of the table's; `null` for a sink without a MERGE. */
  files: string | null;
  costly: boolean;
  /** Its sink reports a MERGE's cost and a Delta version (Delta's); `false` for another sink. */
  merges: boolean;
  /** Its pipeline's sink type (Delta's for a node before 1.3.0). */
  sink: SinkAt['type'];
  schema: string;
  /** Its schema changed in the last 24 h. */
  changed: boolean;
}

const plural = (n: number, one: string) => `${n} ${one}${n === 1 ? '' : 's'}`;

function stateOf(t: TableItem, listed: Listed, f: Facts): TableRow['state'] {
  switch (listed) {
    case 'halted':
      return { label: `halted ${t.halt?.code ?? ''}`.trim(), tone: 'red' };
    case 'stale':
      return { label: 'stale', tone: 'orange' };
    case 'snapshot': {
      const copy = f.jobs
        .filter((j) => j.pipeline === t.pipeline && j.finished_at === null)
        .flatMap((j) => j.tables)
        .find((jt) => jt.table === t.table && jt.estimate);
      const done = t.snapshot?.rows_done ?? copy?.rows_done ?? 0;
      const pct = copy?.estimate ? ` ${Math.min(99, Math.floor((done / copy.estimate) * 100))}%` : '';
      return { label: `snapshot${pct}`, tone: 'green' };
    }
    case 'copied':
      return { label: 'copied', tone: 'grey' };
    default:
      return { label: 'running', tone: 'green' };
  }
}

/** Every table's row, worst first: from its pipeline's live figures where the stream sent them. */
export function tableRows(
  f: Facts,
  schema: EventItem[],
  lines: Record<string, [number, number][]>,
  now: number,
): TableRow[] {
  const mysql = new Set(f.pipelines.filter((p) => p.source.type === 'mysql').map((p) => p.id));
  const unreachable = new Set(f.tablesUnreachable.map((u) => u.pipeline));
  const sinks = new Map(f.pipelines.map((p) => [p.id, p.sink.type]));
  const recent = schema.filter((e) => e.kind.startsWith('schema.') && now - (at(e.at) ?? 0) < SCHEMA_SHOWN_S * 1000);
  // Each pipeline's changes, newest first, found once a call and not once a table.
  const byPipeline = new Map<string, EventItem[]>();
  for (const e of recent) {
    const list = byPipeline.get(e.pipeline ?? '');
    if (list === undefined) byPipeline.set(e.pipeline ?? '', [e]);
    else list.push(e);
  }
  const rank = (l: Listed) => LISTED.indexOf(l);
  return tablesOf(f)
    .map((t) => {
      const merges = reportsMergeCost(sinks.get(t.pipeline));
      return { t, merges, listed: listedAs(t, merges) };
    })
    .sort(
      (a, b) =>
        rank(a.listed) - rank(b.listed) ||
        a.t.pipeline.localeCompare(b.t.pipeline) ||
        a.t.table.localeCompare(b.t.table),
    )
    .map(({ t, merges, listed }, order) => {
      const fresh = at(t.fresh_as_of);
      const behind = fresh === null ? null : Math.max(0, (now - fresh) / 1000);
      const change = byPipeline.get(t.pipeline)?.find((e) => names(mysql.has(t.pipeline), e.object, t.table));
      const schemaText =
        t.halt !== null
          ? t.halt.detail
          : change !== undefined
            ? change.text
            : t.soft_dropped > 0
              ? plural(t.soft_dropped, 'soft-dropped column')
              : 'unchanged';
      return {
        key: lineKey(t.pipeline, t.table),
        pipeline: t.pipeline,
        table: t.table,
        href: tableHref(t.pipeline, t.table),
        pipelineHref: `/ui/pipelines/${encodeURIComponent(t.pipeline)}`,
        listed,
        order,
        state: stateOf(t, listed, f),
        fresh:
          fresh === null
            ? '—'
            : listed === 'halted'
              ? `${clock(fresh)} · ${duration(behind!)} behind`
              : ago(fresh, now),
        behind,
        changes: unreachable.has(t.pipeline) ? null : t.changes_per_minute,
        points: lines[lineKey(t.pipeline, t.table)] ?? [],
        version: t.version,
        files:
          !merges || t.files_rewritten === null ? null : `${t.files_rewritten}${t.files === null ? '' : ` of ${t.files}`}`,
        costly: merges && costlyOf(t),
        merges,
        sink: sinks.get(t.pipeline) ?? 'delta',
        schema: schemaText,
        changed: change !== undefined,
      };
    });
}

function shows(r: TableRow, show: Show): boolean {
  switch (show) {
    case 'all':
      return true;
    case 'halted':
    case 'stale':
    case 'snapshot':
      return r.listed === show;
    case 'schema':
      return r.changed;
    case 'costly':
      return r.costly;
  }
}

/** Where each sink keeps a table, for the footnote. */
const PLACES: Record<SinkAt['type'], string> = {
  delta: 'its Delta table',
  iceberg: 'its Iceberg table',
  object_store: 'its files',
  kafka: 'its topic',
};

/**
 * The list's footnote (DA-API-24): what "Fresh as of" means for the sinks listed, and the costly
 * MERGE's note while a Delta table is listed. Taken over all the rows, as the columns are.
 */
export function footnote(all: TableRow[]): string {
  const delta = all.length === 0 || all.some((r) => r.merges);
  const sinks = [...new Set(all.map((r) => r.sink))].sort();
  const fresh =
    sinks.length === 0 || sinks.every((k) => k === 'delta')
      ? '"Fresh as of" is the source time of the newest change committed to the Delta table: what a lake reader sees.'
      : `"Fresh as of" is the source time of the newest change committed to the table in ${places(sinks.map((k) => PLACES[k]))}: what its readers see.`;
  const costly = delta
    ? ` Costly MERGE: the last MERGE rewrote over half the table's files (random-key churn, the cost on the bill)${sinks.every((k) => k === 'delta') ? '' : "; Delta's tables only"}.`
    : '';
  return `${fresh} Stale: older than its pipeline's lag target while the source changes it.${costly} The filters and sort stay in the address, so a link shows the same view.`;
}

/** `a`, `a or b`, `a, b or c`. */
function places(ps: string[]): string {
  return ps.length < 2 ? ps.join('') : `${ps.slice(0, -1).join(', ')} or ${ps[ps.length - 1]}`;
}

/** How many rows each filter shows. */
export function counts(all: TableRow[]): Record<Show, number> {
  return Object.fromEntries(SHOWS.map((s) => [s.id, all.filter((r) => shows(r, s.id)).length])) as Record<Show, number>;
}

const KEY: Record<Column, (r: TableRow) => number | string> = {
  table: (r) => r.table,
  pipeline: (r) => r.pipeline,
  fresh: (r) => r.behind ?? -1,
  changes: (r) => r.changes ?? -1,
  version: (r) => r.version ?? -1,
};

/** The rows `l` shows, in its order: worst first unless sorted by a column. */
export function view(all: TableRow[], l: TablesQuery): TableRow[] {
  const text = l.text.trim().toLowerCase();
  const out = all.filter(
    (r) =>
      shows(r, l.show) &&
      (l.pipeline === null || r.pipeline === l.pipeline) &&
      (text === '' || r.table.toLowerCase().includes(text) || r.pipeline.toLowerCase().includes(text)),
  );
  if (l.sort === null) return out;
  const key = KEY[l.sort];
  const sign = l.desc ? -1 : 1;
  return out.sort((a, b) => {
    const [x, y] = [key(a), key(b)];
    const c = typeof x === 'number' && typeof y === 'number' ? x - y : String(x).localeCompare(String(y));
    return sign * c || a.order - b.order;
  });
}
