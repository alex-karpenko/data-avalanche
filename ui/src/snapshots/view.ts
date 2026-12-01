// A job's page (mockup 08), worked out from the job: the header, each table's copy and what lake
// readers see of it, and its parameters.

import { clock, duration, stamp } from '../lib/format';
import { compact } from '../lib/series';
import { at, type Facts } from '../model/facts';
import type { Job, JobTable } from '../model/types';
import { shortJob } from '../overview/attention';
import type { Tone } from '../overview/derive';
import { tableHref } from '../tables/rows';
import { jobHref, jobState, nodeOf } from './rows';

const plural = (n: number, one: string) => `${n} ${one}${n === 1 ? '' : 's'}`;
/** Who asked, by role when it is known: `ci-bot (operator)`. */
const who = (name: string, role: string | null) => (role === null ? name : `${name} (${role})`);

export interface JobHeader {
  title: string;
  state: { label: string; tone: Tone };
  /** `customers on n1 · started 13:30 by ci-bot (operator) · options: truncate · 3 tables`. */
  where: string;
}

export function jobHeader(j: Job, f: Facts, now: number): JobHeader {
  const node = nodeOf(f, j.pipeline);
  const ended = at(j.finished_at);
  const parts = [
    `${j.pipeline}${node === null ? '' : ` on ${node}`}`,
    `started ${stamp(at(j.requested_at) ?? now, now)} by ${who(j.requested_by, j.requested_role)}`,
    ended === null ? null : `ended ${stamp(ended, now)}`,
    j.truncate ? 'options: truncate' : null,
    plural(j.tables.length, 'table'),
  ];
  return { title: `Job ${shortJob(j.job_id)}`, state: jobState(j), where: parts.filter((p) => p !== null).join(' · ') };
}

export interface JobTableRow {
  table: string;
  href: string;
  state: { label: string; tone: Tone };
  /** Its rows copied against the source's estimate. */
  rows: string;
  /** How long its copy took, since when it copies, or why it failed. */
  copy: string;
  /** What lake readers see of it now. */
  lake: { label: string; tone: Tone };
}

const TABLE_STATES: Record<JobTable['status'], { label: string; tone: Tone }> = {
  queued: { label: 'waiting', tone: 'grey' },
  running: { label: 'copying', tone: 'blue' },
  completed: { label: 'copied', tone: 'green' },
  failed: { label: 'failed', tone: 'red' },
  cancelled: { label: 'cancelled', tone: 'grey' },
};

const LAKE: Record<JobTable['lake'], { label: string; tone: Tone }> = {
  complete: { label: 'complete', tone: 'normal' },
  partial: { label: 'partly copied', tone: 'orange' },
  empty: { label: 'empty', tone: 'orange' },
  as_before: { label: 'as before the job', tone: 'normal' },
};

/** Each table of the job, in its order. */
export function jobTables(j: Job): JobTableRow[] {
  return j.tables.map((t) => {
    const s = TABLE_STATES[t.status];
    const began = at(t.started_at);
    const ended = at(t.ended_at);
    const done = t.status === 'queued' ? '—' : compact(t.rows_done);
    return {
      table: t.table,
      href: tableHref(j.pipeline, t.table),
      state: { label: t.from_halt === null ? s.label : `${s.label} · from ${t.from_halt}`, tone: s.tone },
      rows: t.status === 'completed' || t.estimate === null ? done : `${done} / ~${compact(t.estimate)}`,
      copy:
        t.status === 'completed' && began !== null && ended !== null
          ? `took ${duration((ended - began) / 1000)}`
          : t.status === 'running' && began !== null
            ? `since ${clock(began)}`
            : t.status === 'failed'
              ? (t.error ?? 'failed')
              : t.status === 'cancelled'
                ? 'cancelled'
                : '—',
      lake: LAKE[t.lake],
    };
  });
}

export interface Parameter {
  label: string;
  value: string;
  href: string | null;
}

/** Its parameters, the jobs it retries and that retry it, who cancelled it, its error, its id. */
export function parameters(j: Job, all: Job[], now: number): Parameter[] {
  const p = (label: string, value: string, href: string | null = null): Parameter => ({ label, value, href });
  const out = [
    p('Tables', j.tables.map((t) => t.table).join(', ')),
    p('Truncate', j.truncate ? 'yes' : 'no'),
    p('Asked by', who(j.requested_by, j.requested_role)),
  ];
  if (j.note !== null) out.push(p('Note', j.note));
  if (j.retry_of !== null) out.push(p('Retries', shortJob(j.retry_of), jobHref(j.retry_of)));
  if (j.cancel !== null) {
    const c = j.cancel;
    out.push(p('Cancelled', `by ${who(c.by, c.role)} ${stamp(at(c.at) ?? now, now)}${c.note === null ? '' : ` "${c.note}"`}`));
  }
  for (const r of all.filter((x) => x.retry_of === j.job_id)) out.push(p('Retried by', shortJob(r.job_id), jobHref(r.job_id)));
  if (j.error !== null) out.push(p('Error', j.error));
  out.push(p('Full id', j.job_id));
  return out;
}
