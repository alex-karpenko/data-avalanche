import { describe, expect, it } from 'vitest';
import { stamp } from '../lib/format';
import { iso, NOW } from '../model/fixtures';
import { jobFacts, jobs } from './fixtures';
import { counts, jobRows, parseQuery, queryString, runningCards, queuedLines, timeline, view, TIMELINE_S } from './rows';

const MIN = 60_000;
const HOUR = 60 * MIN;

describe('the snapshot jobs', () => {
  it('lists every job, the newest asked first, with its progress, who asked and its options', () => {
    const rows = jobRows(jobFacts(), NOW);
    expect(rows.map((r) => [r.short, r.pipeline, r.tables, r.state.label, r.state.tone, r.started, r.by, r.rows, r.took, r.options])).toEqual([
      ['5e2f0a1b', 'billing-mysql', 'invoices', 'queued', 'grey', stamp(NOW - MIN, NOW), 'Oleksii', '—', '—', ''],
      ['7c3a9d5e', 'customers', '3 tables', 'running 41%', 'blue', stamp(NOW - 32 * MIN, NOW), 'ci-bot', '1.1 M / ~2.7 M', 'ETA 22m 0s', 'truncate'],
      ['0192f0c4', 'orders-pg', 'public.order_items', 'running 61%', 'blue', stamp(NOW - 52 * MIN, NOW), 'Oleksii "backfill after the 12:40 outage"', '2.6 M / ~4.2 M', 'ETA 7m 0s', ''],
      ['a41c2b10', 'inventory', 'public.items', 'failed', 'red', stamp(NOW - 14 * HOUR, NOW), 'Oleksii', '400 k / ~1.1 M', '31m 0s', 'public.items: SNAPSHOT_TIMEOUT'],
      ['9d5e2f0a', 'customers', 'public.contacts', 'cancelled', 'grey', stamp(NOW - 20 * HOUR, NOW), 'Oleksii', '100 k / ~300 k', '4m 0s', 'cancelled by Oleksii "wrong table"'],
      ['019aa0a1', 'orders-pg', 'public.order_items', 'completed', 'green', stamp(NOW - 50 * HOUR, NOW), 'Oleksii', '4.1 M / ~4 M', '1h 0m', 'retries 01914c2b'],
    ]);
    expect(rows[1].href).toBe('/ui/snapshots/customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60');
    expect(rows[1].pipelineHref).toBe('/ui/pipelines/customers');
  });

  it('shows the running jobs with their progress and what lake readers see, and the queued ones', () => {
    expect(runningCards(jobFacts(), NOW)).toEqual([
      {
        short: '7c3a9d5e',
        href: '/ui/snapshots/customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60',
        title: '7c3a9d5e · customers · 3 tables · truncate · on n1',
        progress: '41% · table 2 of 3 · 1.1 M of ~2.7 M rows · 18 k rows/s · ETA 22m 0s',
        by: `by ci-bot ${stamp(NOW - 32 * MIN, NOW)}`,
        lake: 'public.entries is partly copied for lake readers until it ends.',
      },
      {
        short: '0192f0c4',
        href: '/ui/snapshots/orders-pg~0192f0c47d5e7d5e8f0a1b2c3d4e5f60',
        title: '0192f0c4 · orders-pg · public.order_items · on n2',
        progress: '61% · 2.6 M of ~4.2 M rows · 41 k rows/s · ETA 7m 0s',
        by: `by Oleksii ${stamp(NOW - 52 * MIN, NOW)} "backfill after the 12:40 outage"`,
        lake: null,
      },
    ]);
    expect(queuedLines(jobFacts(), NOW)).toEqual([
      {
        short: '5e2f0a1b',
        href: '/ui/snapshots/billing-mysql~5e2f0a1b7d5e7d5e8f0a1b2c3d4e5f60',
        text: `billing-mysql · invoices, waiting for the pipeline's owner to take it (asked ${stamp(NOW - MIN, NOW)})`,
      },
    ]);
  });

  it('dates a running job asked days ago and a queued one that has waited days, by their day too', () => {
    const f = jobFacts();
    const long = NOW - 3 * 24 * HOUR;
    f.jobs = f.jobs.map((j) => (j.status === 'running' || j.status === 'queued' ? { ...j, requested_at: iso(long) } : j));
    expect(stamp(long, NOW)).toMatch(/^\d\d-\d\d \d\d:\d\d/);
    expect(runningCards(f, NOW).every((c) => c.by.includes(` ${stamp(long, NOW)}`))).toBe(true);
    expect(queuedLines(f, NOW)[0].text).toContain(`(asked ${stamp(long, NOW)})`);
  });

  it('draws the last 24 hours a lane a pipeline, each job a bar from its ask to its end', () => {
    expect(TIMELINE_S).toBe(86_400);
    const t = timeline(jobs(), NOW, 1000);
    expect(t.lanes.map((l) => l.pipeline)).toEqual(['customers', 'inventory', 'orders-pg', 'billing-mysql']);
    const customers = t.lanes[0].bars;
    expect(customers.map((b) => [b.short, b.tone, Math.round(b.x), Math.round(b.w)])).toEqual([
      ['7c3a9d5e', 'blue', 978, 22],
      ['9d5e2f0a', 'grey', 167, 3],
    ]);
    expect(customers[0].title).toBe('7c3a9d5e running 41% · asked by ci-bot');
    // A bar shorter than 2 is drawn 2 wide: it stays one to hover and click.
    expect(t.lanes[3].bars.map((b) => [b.short, b.w])).toEqual([['5e2f0a1b', 2]]);
    expect(t.ticks.map((k) => k.label)).toEqual([...t.ticks.slice(0, -1).map((k) => k.label), 'now']);
    expect(t.ticks.every((k) => k.x >= 0 && k.x <= 1000)).toBe(true);
  });

  it('keeps its view in the address: a status, a pipeline, who asked', () => {
    const q = parseQuery(new URLSearchParams('show=failed&pipeline=inventory&by=Oleksii'));
    expect(q).toEqual({ show: 'failed', pipeline: 'inventory', by: 'Oleksii' });
    expect(queryString(q)).toBe('?show=failed&pipeline=inventory&by=Oleksii');
    expect(queryString(parseQuery(new URLSearchParams('show=nope')))).toBe('');
    const all = jobRows(jobFacts(), NOW);
    expect(counts(all)).toEqual({ all: 6, running: 2, queued: 1, failed: 1, cancelled: 1, completed: 1 });
    expect(view(all, q).map((r) => r.short)).toEqual(['a41c2b10']);
    expect(view(all, { show: 'all', pipeline: null, by: 'ci-bot' }).map((r) => r.short)).toEqual(['7c3a9d5e']);
    // A cancel asked and not yet done is running still, and says so.
    const f = jobFacts();
    f.jobs[2] = { ...f.jobs[2], status: 'cancelling', cancel: { by: 'Oleksii', role: 'operator', at: iso(NOW - MIN), note: null } };
    const cancelling = jobRows(f, NOW).find((r) => r.short === '0192f0c4')!;
    expect([cancelling.state, cancelling.options]).toEqual([{ label: 'cancelling', tone: 'orange' }, 'cancelled by Oleksii']);
    expect(counts(jobRows(f, NOW)).running).toBe(2);
  });
});
