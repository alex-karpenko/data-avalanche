// A table's page (mockup 07), worked out from its detail: the header, the halt and how to fix it,
// its columns at the source against Delta's, the jobs that copied it, and what copying it again
// does.

import { ago, bytes, clock, duration } from '../lib/format';
import { compact } from '../lib/series';
import { at, sinkName, tablesOf, type Facts } from '../model/facts';
import type { Column, TableDetail, TableJob } from '../model/types';
import { shortJob } from '../overview/attention';
import type { Tone } from '../overview/derive';
import { jobHref } from '../snapshots/rows';

/** The site's runbook for a halted table: each code's cause and fix. */
export const RUNBOOK = 'https://alex-karpenko.github.io/data-avalanche/runbooks/halted-table/';

/** Each halt code's fix, in short (the runbook's "Fix the cause"). */
export const FIXES: Record<string, string> = {
  UNSAFE_DDL: 'decide whether the Delta table can keep its history; if not, drop or move it. Then copy the table again.',
  EVOLUTION_UNSUPPORTED:
    "as for UNSAFE_DDL; for a column whose name differs from a Delta column's by case alone, rename it at the source, or drop the Delta table. Then copy the table again.",
  EVOLUTION_DISABLED: 'enable schema_evolution, or accept the change by hand; then copy the table again.',
  TABLE_DROPPED:
    'on MySQL and MariaDB check the grants first (SHOW GRANTS); remove the table from the config, or, if it was created again, copy it again.',
  RESERVED_COLUMN_COLLISION: 'rename the column at the source, then copy the table again.',
  NO_IDENTIFIER: 'add a primary key, or a tables.primary_key entry (reload); then copy the table again.',
  IDENTIFIER_NOT_USABLE: 'choose other columns in tables.primary_key, or read the key column as text; then copy the table again.',
  IDENTIFIER_NOT_IN_REPLICA_IDENTITY: 'ALTER TABLE … REPLICA IDENTITY … to cover the key; then copy the table again.',
  NULL_IDENTIFIER: 'fix the source rows, or the key; then copy the table again.',
  TABLE_NOT_REPLICABLE:
    'make the table logged and published whole, or drop it from the config; for a failed read, fix what the detail names. Then copy it again.',
  NUMERIC_OVERFLOW: 'widen the type with tables.column_type_overrides, or numeric_overflow_action: string; then copy the table again.',
  INVALID_DATE_VALUE: 'override the column to string, or fix the rows; then copy the table again.',
  SCHEMA_MISMATCH: 'correct the column_type_overrides entry, or drop the Delta table; then copy the table again.',
  SINK_REJECTED: "fix what the detail names (a limit, a column, the Delta table's key), then copy the table again.",
  SNAPSHOT_TIMEOUT: 'raise source.timeouts.snapshot, then copy the table again.',
  COPY_CANCELLED: 'copy the table again, or retry the job that was cancelled.',
};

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
  return sinkName(d.sink_type ?? 'delta');
}

export function tableHeader(d: TableDetail): TableHeader {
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
    parts.push(lake.location === null ? sink : `${sink} ${lake.location}`, `version ${lake.version}`);
    if (lake.rows !== null) parts.push(`${compact(lake.rows)} rows`);
    if (lake.files !== null) parts.push(`${lake.files} files${lake.bytes === null ? '' : `, ${bytes(lake.bytes)}`}`);
  } else {
    parts.push(d.delta_error === null ? `no ${sink} table yet` : `${sink} couldn't be read: ${d.delta_error}`);
  }
  const keys = d.columns.filter((c) => c.key).map((c) => c.name);
  if (keys.length > 0) parts.push(`key ${keys.join(', ')}`);
  return { state, where: parts.join(' · ') };
}

export interface HaltPanel {
  /** `Halted at 13:41 · UNSAFE_DDL · 26m 0s · survives restarts and failovers`. */
  title: string;
  detail: string;
  fix: string;
  /** What its halt means for its changes, and what a copy brings back. */
  dropped: string;
}

export function haltPanel(d: TableDetail, now: number): HaltPanel | null {
  const h = d.halt ?? (d.live?.halt ? { ...d.live.halt, at: '', copy: false } : null);
  if (h === null) return null;
  const since = at(h.since);
  return {
    title:
      since === null
        ? `Halted · ${h.code} · survives restarts and failovers`
        : `Halted at ${clock(since)} · ${h.code} · ${duration((now - since) / 1000)} · survives restarts and failovers`,
    detail: h.detail,
    fix: FIXES[h.code] ?? 'See the runbook for this code.',
    dropped: `Changes to this table since ${since === null ? 'its halt' : clock(since)} are dropped, not queued: a copy is what brings it back. Rows deleted at the source meanwhile stay in Delta unless the copy truncates first.`,
  };
}

export interface ColumnRow {
  name: string;
  key: boolean;
  source: string;
  delta: string;
  state: { label: string; tone: Tone };
}

const COLUMN_STATES: Record<Column['state'], { label: string; tone: Tone }> = {
  kept: { label: '', tone: 'normal' },
  not_in_delta: { label: 'not in Delta yet', tone: 'orange' },
  soft_dropped: { label: 'soft-dropped: kept, written NULL', tone: 'grey' },
  lineage: { label: 'lineage', tone: 'grey' },
  unknown: { label: "Delta's unknown", tone: 'grey' },
};

/** Its columns at the source against Delta's, in the server's order. */
export function columnRows(columns: Column[]): ColumnRow[] {
  return columns.map((c) => ({
    name: c.name,
    key: c.key,
    source: c.source ?? '—',
    delta: c.delta ?? '—',
    state: COLUMN_STATES[c.state],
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

/** What copying it again does: a halted table's halt is cleared; truncate or not. */
export function copyLines(d: TableDetail, truncate: boolean): string[] {
  const on = d.node === null ? '' : ` on ${d.node}`;
  const halted = d.halt !== null || d.live?.halt != null;
  return [
    halted
      ? `The job clears the halt, takes ${d.table}'s schema from the source and copies the table; ${d.pipeline} restarts${on} to take it, then keeps streaming.`
      : `A job copies ${d.table} again from the source; ${d.pipeline} restarts${on} to take it, then keeps streaming.`,
    truncate
      ? 'Truncate empties the table first: lake readers see it empty or partly copied until its copy ends.'
      : 'Without truncate, lake readers see the table as it is while it copies; rows deleted at the source meanwhile stay in Delta.',
  ];
}
