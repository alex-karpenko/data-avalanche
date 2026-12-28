// A table's page (mockup 07), worked out from its detail: the header, the halt and how to fix it,
// its columns at the source against Delta's, the jobs that copied it, and what copying it again
// does.

import { ago, bytes, clock, duration, plural } from '../lib/format';
import { compact } from '../lib/series';
import { at, SINK_NAMES, tablesOf, type Facts } from '../model/facts';
import { SITE } from '../model/site';
import { NO_TRUNCATE, sinkWords, type SinkWords } from '../model/sinks';
import type { Column, TableDetail, TableJob, WriteMode } from '../model/types';
import { shortJob } from '../overview/attention';
import type { Tone } from '../overview/derive';
import { jobHref } from '../snapshots/rows';

/** The site's runbook for a halted table: each code's cause and fix. */
export const RUNBOOK = `${SITE}/runbooks/halted-table/`;

export interface TableHeader {
  state: { label: string; tone: Tone };
  /** `in orders-pg (on n2) · Delta s3://… · version 2210 · 1.9 M rows · 412 files, 3.1 GB · key id`. */
  where: string;
}

/**
 * What the console knows of a table before its detail is read (§8, now first): its figures, its
 * halt, its Delta version and files; no columns or jobs yet. `null` for a table it doesn't know.
 */
export function seedDetail(f: Facts, pipeline: string, table: string): TableDetail | null {
  const t = tablesOf(f).find((x) => x.pipeline === pipeline && x.table === table);
  if (t === undefined) return null;
  const fig = f.figures[pipeline];
  return {
    pipeline,
    table,
    as_of: fig?.as_of ?? '',
    node: fig?.node ?? f.pipelines.find((p) => p.id === pipeline)?.holder ?? null,
    live: { ...t },
    live_error: null,
    halt: t.halt === null ? null : { ...t.halt, at: '', copy: false },
    sink_type: f.pipelines.find((p) => p.id === pipeline)?.sink.type,
    delta: t.version === null ? null : { location: null, version: t.version, files: t.files, bytes: null, rows: null, read_at: '' },
    delta_error: null,
    columns: [],
    jobs: [],
  };
}

/** The name of the table's sink: `Delta` (a node before 1.3.0 says none), `Object store`. */
export function sinkOf(d: TableDetail): string {
  return SINK_NAMES[d.sink_type ?? 'delta'];
}

/** The words for the table in its sink, in its pipeline's `mode` (DA-API-24). */
export function wordsOf(d: TableDetail, mode: WriteMode): SinkWords {
  return sinkWords(d.sink_type, mode);
}

export function tableHeader(d: TableDetail, words: SinkWords): TableHeader {
  const live = d.live;
  const state: TableHeader['state'] =
    live === null
      ? d.halt !== null
        ? { label: 'halted', tone: 'red' }
        : { label: 'not streamed now', tone: 'grey' }
      : live.halt !== null || live.state === 'halted'
        ? { label: 'halted', tone: 'red' }
        : live.stale
          ? { label: 'stale', tone: 'orange' }
          : live.state === 'snapshot'
            ? { label: 'snapshot', tone: 'green' }
            : live.state === 'copied'
              ? { label: 'copied', tone: 'grey' }
              : { label: 'running', tone: 'green' };
  const parts = [`in ${d.pipeline}${d.node === null ? '' : ` (on ${d.node})`}`];
  const lake = d.delta;
  const sink = sinkOf(d);
  if (lake !== null) {
    parts.push(lake.location === null ? sink : `${sink} ${lake.location}`, `${words.version} ${lake.version}`);
    if (lake.rows !== null) parts.push(`${compact(lake.rows)} rows`);
    if (lake.files !== null) parts.push(`${plural(lake.files, 'file')}${lake.bytes === null ? '' : `, ${bytes(lake.bytes)}`}`);
  } else {
    parts.push(d.delta_error === null ? words.none : `${sink} couldn't be read: ${d.delta_error}`);
  }
  const keys = d.columns.filter((c) => c.key).map((c) => c.name);
  if (keys.length > 0) parts.push(`key ${keys.join(', ')}`);
  return { state, where: parts.join(' · ') };
}

export interface FactLine {
  label: string;
  value: string;
  tone: Tone;
}

/**
 * The table in its sink's own terms (`delta.detail`): a topic's partitions, their offsets and its
 * messages (an offset span: commit markers and aborted messages take offsets too, so "up to"), its
 * cleanup policy (orange for an upsert topic not compacted, in `mode`; `null`, a mode not known
 * yet, warns of nothing) and registry subject; an object store's newest file and today's files.
 * Empty for Delta, whose header says it all, and from a node before 1.5.0.
 */
export function sinkFacts(d: TableDetail, mode: WriteMode | null): FactLine[] {
  const f = d.delta?.detail ?? null;
  if (f === null) return [];
  const line = (label: string, value: string, tone: Tone = 'normal') => ({ label, value, tone });
  if (f.sink === 'kafka') {
    return [
      line('Topic', f.topic),
      line(
        'Partitions',
        f.partitions.length === 0 ? 'none: the topic is gone' : f.partitions.map((p) => `p${p.partition} ${p.low}–${p.high}`).join(' · '),
        f.partitions.length === 0 ? 'red' : 'normal',
      ),
      line('Messages', `up to ${compact(f.offset_span)} (offsets)`),
      // An upsert topic keeps each key's last message only once it is compacted.
      mode === 'mirror' && f.cleanup_policy !== null && !f.cleanup_policy.includes('compact')
        ? line('Cleanup policy', `${f.cleanup_policy}: an upsert topic is compacted`, 'orange')
        : line('Cleanup policy', f.cleanup_policy ?? '—'),
      ...(f.subject === null ? [] : [line('Subject', f.subject_version === null ? f.subject : `${f.subject} · version ${f.subject_version}`)]),
    ];
  }
  return [
    line('Newest file', f.last_file ?? 'none yet'),
    line('Today', `${f.today} · ${plural(f.today_files, 'file')}${f.today_files === 0 ? '' : `, ${bytes(f.today_bytes)}`}`),
  ];
}

export interface HaltPanel {
  /** `Halted at 13:41 · UNSAFE_DDL · 26m 0s · survives restarts and failovers`. */
  title: string;
  detail: string;
  fix: string;
  /** What its halt means for its changes, and what a copy brings back. */
  dropped: string;
}

export function haltPanel(d: TableDetail, now: number, words: SinkWords): HaltPanel | null {
  const h = d.halt ?? (d.live?.halt ? { ...d.live.halt, at: '', copy: false } : null);
  if (h === null) return null;
  const since = at(h.since);
  return {
    title:
      since === null
        ? `Halted · ${h.code} · survives restarts and failovers`
        : `Halted at ${clock(since)} · ${h.code} · ${duration((now - since) / 1000)} · survives restarts and failovers`,
    detail: h.detail,
    fix: words.fixes[h.code] ?? 'See the runbook for this code.',
    dropped: `Changes to this table since ${since === null ? 'its halt' : clock(since)} are dropped, not queued: a copy is what brings it back. ${words.deleted}`,
  };
}

export interface ColumnRow {
  name: string;
  key: boolean;
  source: string;
  delta: string;
  state: { label: string; tone: Tone };
}

/** Each column state's label in the sink's words. */
function columnStates(words: SinkWords): Record<Column['state'], { label: string; tone: Tone }> {
  return {
    kept: { label: '', tone: 'normal' },
    not_in_delta: { label: words.notYet, tone: 'orange' },
    soft_dropped: { label: 'soft-dropped: kept, written NULL', tone: 'grey' },
    lineage: { label: 'lineage', tone: 'grey' },
    unknown: { label: words.unknown, tone: 'grey' },
  };
}

/** Its columns at the source against the sink's, in the server's order. */
export function columnRows(columns: Column[], words: SinkWords): ColumnRow[] {
  const states = columnStates(words);
  return columns.map((c) => ({
    name: c.name,
    key: c.key,
    source: c.source ?? '—',
    delta: c.delta ?? '—',
    state: states[c.state],
  }));
}

export interface Copy {
  job: string;
  href: string;
  text: string;
}

const MARKS: Record<TableJob['status'], string> = {
  queued: 'queued',
  running: 'running',
  cancelling: 'cancelling',
  completed: '✓',
  failed: '✕ failed',
  cancelled: 'cancelled',
};

/** The jobs that copied it, newest first: how each went, its rows, who asked and why. */
export function copies(jobs: TableJob[], now: number): Copy[] {
  return jobs.map((j) => {
    const began = at(j.table.started_at);
    const ended = at(j.table.ended_at);
    const parts = [`${MARKS[j.status]} ${ago(at(j.requested_at) ?? now, now)}`, `${compact(j.table.rows_done)} rows`];
    if (j.status === 'completed' && began !== null && ended !== null) parts.push(`took ${duration((ended - began) / 1000)}`);
    if (j.truncate) parts.push('truncate');
    parts.push(`by ${j.requested_by}${j.note === null ? '' : ` "${j.note}"`}`);
    return { job: shortJob(j.job_id), href: jobHref(j.job_id), text: parts.join(' · ') };
  });
}

/** What copying it again does: a halted table's halt is cleared; truncate or not, in the sink's
 * words; a sink that takes no truncating job (a Kafka mirror) says why it isn't offered. */
export function copyLines(d: TableDetail, truncate: boolean, words: SinkWords): string[] {
  const on = d.node === null ? '' : ` on ${d.node}`;
  const halted = d.halt !== null || d.live?.halt != null;
  return [
    halted
      ? `The job clears the halt, takes ${d.table}'s schema from the source and copies the table; ${d.pipeline} restarts${on} to take it, then keeps streaming.`
      : `A job copies ${d.table} again from the source; ${d.pipeline} restarts${on} to take it, then keeps streaming.`,
    truncate && words.truncates !== null ? words.truncates('the table') : words.keeps('the table'),
    ...(words.truncates === null ? [NO_TRUNCATE] : []),
  ];
}
