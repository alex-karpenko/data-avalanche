import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { HttpError, type Client } from '../lib/api';
import { event, iso, NOW } from '../model/fixtures';
import { REREAD_AFTER_MS } from '../model/model.svelte';
import { jobEvents, jobs } from './fixtures';
import { EFFECT_LEAD_S, JobPage } from './page.svelte';
import { JOBS_REREAD_MS } from './rows';

const MIN = 60_000;
const ID = 'customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60';
const JOB = `/v1/snapshots/${ID}`;
const HISTORY = `/v1/history?pipeline=customers&series=snapshot_rows_per_second,lag_seconds&since=${iso(NOW - 32 * MIN - 600_000)}`;
const EVENTS = `/v1/events?object=${ID}&limit=50`;

function api(answers: Record<string, unknown>): Client & { asked: string[] } {
  const asked: string[] = [];
  return {
    asked,
    get: async <T,>(path: string) => {
      asked.push(path);
      const a = answers[path];
      if (a instanceof HttpError) throw a;
      if (a === undefined) throw new HttpError(503, `${path} is unavailable`);
      return a as T;
    },
    send: async () => {
      throw new Error('nothing is sent');
    },
  };
}

const ANSWERS = () => ({
  [JOB]: jobs()[1],
  [HISTORY]: {
    series: [
      { name: 'snapshot_rows_per_second', pipeline: 'customers', points: [[NOW / 1000 - 60, 18_000]] },
      { name: 'lag_seconds', pipeline: 'customers', points: [[NOW / 1000 - 60, 9]] },
    ],
  },
  [EVENTS]: { events: jobEvents() },
});

const live = () => {
  const handlers: Record<string, ((d: unknown) => void)[]> = {};
  return {
    on: (kind: string, f: (d: unknown) => void) => ((handlers[kind] ??= []).push(f), () => {}),
    onResync: () => () => {},
    emit: (kind: string, d: unknown) => handlers[kind]?.forEach((f) => f(d)),
  };
};

describe("a job's page's reads", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(NOW);
  });
  afterEach(() => vi.useRealTimers());

  it('reads the job, its effect on the pipeline from 10 min before it, and what was recorded of it', async () => {
    expect(EFFECT_LEAD_S).toBe(600);
    const client = api(ANSWERS());
    const p = new JobPage(client, ID);
    await p.load();
    expect(client.asked).toEqual([JOB, HISTORY, EVENTS]);
    expect(p.job?.status).toBe('running');
    expect(Object.keys(p.series)).toEqual(['snapshot_rows_per_second', 'lag_seconds']);
    expect(p.events).toHaveLength(1);
    // An ended job's range ends with it.
    const ended = jobs()[3];
    const c = api({});
    const q = new JobPage(c, ended.job_id, ended);
    await q.load(['history']);
    expect(c.asked).toEqual([
      `/v1/history?pipeline=inventory&series=snapshot_rows_per_second,lag_seconds&since=${iso(NOW - 840 * MIN - 600_000)}&until=${iso(NOW - 840 * MIN + 31 * MIN)}`,
    ]);
  });

  it('skips its 5 s reread while the document is hidden', async () => {
    const client = api(ANSWERS());
    const p = new JobPage(client, ID, jobs()[1]);
    const stop = p.follow(live() as never);
    vi.stubGlobal('document', { hidden: true });
    await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
    expect(client.asked).toEqual([]);
    vi.stubGlobal('document', { hidden: false });
    await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
    expect(client.asked).toEqual([JOB]);
    stop();
    vi.unstubAllGlobals();
  });

  it('says when no pipeline of the generation has the job', async () => {
    const p = new JobPage(api({ [JOB]: new HttpError(404, 'no job') }), ID);
    await p.load();
    expect(p.missing).toBe(true);
    expect(p.read.history).toEqual({ at: null, error: null });
  });

  it('reads the job again every 5 s until it ends, and what is recorded of it, once', async () => {
    const answers = ANSWERS();
    const client = api(answers);
    const p = new JobPage(client, ID, jobs()[1]);
    const l = live();
    const stop = p.follow(l as never);
    // Its pipeline's samples join its charts while it runs.
    l.emit('samples', { scope: 'pipeline', pipeline: 'customers', at: NOW / 1000, series: { snapshot_rows_per_second: 17_000, lag_seconds: 8 } });
    l.emit('samples', { scope: 'pipeline', pipeline: 'inventory', at: NOW / 1000, series: { lag_seconds: 99 } });
    expect(p.series).toEqual({ snapshot_rows_per_second: [[NOW / 1000, 17_000]], lag_seconds: [[NOW / 1000, 8]] });
    await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
    expect(client.asked).toEqual([JOB]);
    answers[JOB] = { ...jobs()[1], status: 'completed', finished_at: iso(NOW) };
    await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
    await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
    expect(client.asked).toEqual([JOB, JOB]);
    const done = event({ kind: 'job.completed', at: iso(NOW), pipeline: 'customers', object: ID, text: 'snapshot job 7c3a9d5e of customers completed' });
    l.emit('event', done);
    l.emit('event', done);
    l.emit('event', event({ kind: 'job.completed', at: iso(NOW), pipeline: 'customers', object: 'customers~other', text: 'another' }));
    expect(p.events.map((e) => e.text)).toEqual(['snapshot job 7c3a9d5e of customers completed']);
    await vi.advanceTimersByTimeAsync(REREAD_AFTER_MS);
    expect(client.asked).toEqual([JOB, JOB, JOB]);
    // Ended, its charts take no more samples.
    l.emit('samples', { scope: 'pipeline', pipeline: 'customers', at: NOW / 1000 + 5, series: { lag_seconds: 2 } });
    expect(p.series.lag_seconds).toEqual([[NOW / 1000, 8]]);
    stop();
  });
});
