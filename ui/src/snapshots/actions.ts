// What the console lets an operator do to a snapshot job (Admin_Console §5, mockup 08): cancel it
// while it runs or waits, retry it once it ended. Each dialog says what becomes of each table; the
// server checks the role again and records the action.

import type { Session } from '../lib/session';
import { NO_TRUNCATE, sinkWords, type SinkWords } from '../model/sinks';
import type { Job, JobTable } from '../model/types';
import { shortJob } from '../overview/attention';

export type JobVerb = 'cancel' | 'retry';
/** Which tables a retry copies (`POST /v1/snapshots/{job_id}/retry`'s `tables`). */
export type Which = 'not_copied' | 'all';

/** A job running or waiting can be cancelled; one being cancelled already can't again. */
export const canCancel = (j: Job) => j.status === 'queued' || j.status === 'running';
/** A job that ended can be retried. */
export const canRetry = (j: Job) => j.finished_at !== null;

/** The line an action will be recorded as: `cancelled by Oleksii (operator)`. */
export function retried(verb: JobVerb, s: Pick<Session, 'name' | 'role'>): string {
  return `${verb === 'cancel' ? 'cancelled' : 'retried'} by ${s.name} (${s.role})`;
}

const list = (ts: JobTable[]) => ts.map((t) => t.table).join(', ');
const began = (t: JobTable) => t.started_at !== null || t.status === 'running';

/** What a cancel does: the pipeline restarts to end the job; what becomes of each table, in its
 * sink's words. */
export function cancelLines(j: Job, node: string | null, words: SinkWords = sinkWords('delta')): string[] {
  const copied = j.tables.filter((t) => t.status === 'completed');
  const open = j.tables.filter((t) => t.status !== 'completed');
  const back = open.filter((t) => t.from_halt !== null);
  const own = open.filter((t) => t.from_halt === null && t.if_cancelled === 'own_copy');
  const emptied = open.filter((t) => t.from_halt === null && !own.includes(t) && j.truncate && began(t));
  const changed = open.filter((t) => t.from_halt === null && !emptied.includes(t) && t.if_cancelled === 'halts');
  const kept = open.filter((t) => ![back, own, emptied, changed].some((ts) => ts.includes(t)));
  const one = (ts: JobTable[], single: string, many: string) => (ts.length === 1 ? single : many);
  const out = [
    node === null
      ? `${j.pipeline} ends it at its next start: no node runs it now.`
      : `${j.pipeline} restarts on ${node} to end it: its copy stops at once, and the pipeline keeps streaming.`,
  ];
  if (copied.length > 0) out.push(`${list(copied)} ${one(copied, 'stays', 'stay')} copied.`);
  if (back.length > 0) {
    out.push(
      `${list(back)} ${one(back, 'halts', 'halt')} again (COPY_CANCELLED): the job was bringing ${one(back, 'it', 'them')} back from a halt.`,
    );
  }
  if (emptied.length > 0) {
    out.push(
      `${list(emptied)} ${one(emptied, 'halts', 'halt')} (COPY_CANCELLED): ${words.emptied(emptied.length > 1)}.`,
    );
  }
  if (changed.length > 0) {
    out.push(
      `${list(changed)} ${one(changed, 'halts', 'halt')} (COPY_CANCELLED): until a new job copies ${one(changed, 'it', 'them')}, rows may be missing or hold older values.`,
    );
  }
  if (own.length > 0) {
    out.push(
      `${list(own)} ${one(own, "isn't", "aren't")} whole without the job's copy: the pipeline goes on copying ${one(own, 'it', 'them')}, or, under snapshot mode never, warns of the gap. A table the config leaves out waits until it is back.`,
    );
  }
  if (kept.length > 0) {
    out.push(`${list(kept)} ${one(kept, 'stays as it was', 'stay as they were')} before the job.`);
  }
  out.push('Retry later starts a new job of the tables not copied, with the same options.');
  return out;
}

/** The tables a retry copies. */
export function retryTables(j: Job, which: Which): string[] {
  return j.tables.filter((t) => which === 'all' || t.status !== 'completed').map((t) => t.table);
}

/** What a retry does: a new job of the tables, its pipeline restarted to take it, the two linked;
 * truncate or not in the sink's words, and why a sink that takes no truncating job offers none. */
export function retryLines(
  j: Job,
  which: Which,
  truncate: boolean,
  node: string | null,
  words: SinkWords = sinkWords('delta'),
): string[] {
  const tables = retryTables(j, which);
  return [
    tables.length === 0
      ? 'No table is left to copy: every one was copied.'
      : `A new job copies ${tables.join(', ')} again; ${j.pipeline} restarts${node === null ? '' : ` on ${node}`} to take it, then keeps streaming.`,
    truncate && words.truncates !== null ? words.truncates('each table') : words.keeps('each table'),
    ...(words.truncates === null ? [NO_TRUNCATE] : []),
    `It is recorded as retrying ${shortJob(j.job_id)}, and its page links the two.`,
  ];
}
