import { describe, expect, it } from 'vitest';
import { clock, stamp } from '../lib/format';
import { NOW } from '../model/fixtures';
import { jobFacts, jobs } from './fixtures';
import { jobHeader, jobTables, parameters } from './view';

const MIN = 60_000;
const HOUR = 60 * MIN;
const running = () => jobs()[1];

describe("a job's page", () => {
  it('says in its header where the job runs, who asked and with what options', () => {
    expect(jobHeader(running(), jobFacts(), NOW)).toEqual({
      title: 'Job 7c3a9d5e',
      state: { label: 'running 41%', tone: 'blue' },
      where: `customers on n1 · started ${stamp(NOW - 32 * MIN, NOW)} by ci-bot (operator) · options: truncate · 3 tables`,
    });
    const failed = jobs()[3];
    expect(jobHeader(failed, jobFacts(), NOW).where).toBe(
      `inventory on n3 · started ${stamp(NOW - 14 * HOUR, NOW)} by Oleksii (operator) · ended ${stamp(NOW - 14 * HOUR + 31 * MIN, NOW)} · 1 table`,
    );
  });

  it("lists each table's copy and what lake readers see of it", () => {
    expect(jobTables(running())).toEqual([
      {
        table: 'public.accounts',
        href: '/ui/tables/customers/public.accounts',
        state: { label: 'copied', tone: 'green' },
        rows: '220 k',
        copy: 'took 6m 0s',
        lake: { label: 'complete', tone: 'normal' },
      },
      {
        table: 'public.entries',
        href: '/ui/tables/customers/public.entries',
        state: { label: 'copying', tone: 'blue' },
        rows: '900 k / ~1.9 M',
        copy: `since ${clock(NOW - 26 * MIN)}`,
        lake: { label: 'partly copied', tone: 'orange' },
      },
      {
        table: 'public.balances',
        href: '/ui/tables/customers/public.balances',
        state: { label: 'waiting', tone: 'grey' },
        rows: '— / ~600 k',
        copy: '—',
        lake: { label: 'as before the job', tone: 'normal' },
      },
    ]);
    // A table it brings back from a halt says so; a failed one says why.
    const failed = { ...jobs()[3], tables: [{ ...jobs()[3].tables[0], from_halt: 'TABLE_DROPPED', error: 'SNAPSHOT_TIMEOUT: past 30m' }] };
    expect(jobTables(failed)[0]).toMatchObject({
      state: { label: 'failed · from TABLE_DROPPED', tone: 'red' },
      copy: 'SNAPSHOT_TIMEOUT: past 30m',
    });
  });

  it('lists its parameters: the job it retries, those retrying it, who cancelled it and why', () => {
    const cancelled = jobs()[4];
    const retry = { ...jobs()[1], job_id: 'customers~1b2c3d4e7d5e', retry_of: cancelled.job_id };
    expect(parameters(cancelled, [...jobs(), retry], NOW)).toEqual([
      { label: 'Tables', value: 'public.contacts', href: null },
      { label: 'Truncate', value: 'no', href: null },
      { label: 'Asked by', value: 'Oleksii (operator)', href: null },
      { label: 'Cancelled', value: `by Oleksii (operator) ${stamp(NOW - 20 * HOUR + 4 * MIN, NOW)} "wrong table"`, href: null },
      { label: 'Retried by', value: '1b2c3d4e', href: '/ui/snapshots/customers~1b2c3d4e7d5e' },
      { label: 'Full id', value: cancelled.job_id, href: null },
    ]);
    const done = jobs()[5];
    expect(parameters({ ...done, note: 'after the outage', error: null }, jobs(), NOW).map((p) => [p.label, p.value, p.href])).toEqual([
      ['Tables', 'public.order_items', null],
      ['Truncate', 'no', null],
      ['Asked by', 'Oleksii (operator)', null],
      ['Note', 'after the outage', null],
      ['Retries', '01914c2b', '/ui/snapshots/orders-pg~01914c2b7d5e7d5e8f0a1b2c3d4e5f60'],
      ['Full id', done.job_id, null],
    ]);
    expect(parameters(jobs()[3], jobs(), NOW).find((p) => p.label === 'Error')?.value).toBe('public.items: SNAPSHOT_TIMEOUT');
  });
});
