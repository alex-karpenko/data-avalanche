// The tests' snapshot jobs: mockup 08's, on the tests' cluster, in the API's shapes.

import type { Facts } from '../model/facts';
import { event, facts, iso, job, jobTable, NOW } from '../model/fixtures';
import type { EventItem, Job } from '../model/types';

const MIN = 60_000;
const HOUR = 60 * MIN;

/** Two running, one queued, one failed and one cancelled within the day, one completed before it. */
export function jobs(): Job[] {
  return [
    job({
      job_id: 'billing-mysql~5e2f0a1b7d5e7d5e8f0a1b2c3d4e5f60',
      pipeline: 'billing-mysql',
      status: 'queued',
      tables: [jobTable('invoices')],
      requested_at: iso(NOW - MIN),
    }),
    job({
      job_id: 'customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60',
      pipeline: 'customers',
      status: 'running',
      truncate: true,
      requested_by: 'ci-bot',
      requested_at: iso(NOW - 32 * MIN),
      tables: [
        jobTable('public.accounts', { status: 'completed', rows_done: 220_000, estimate: 220_000, started_at: iso(NOW - 32 * MIN), ended_at: iso(NOW - 26 * MIN), lake: 'complete' }),
        jobTable('public.entries', { status: 'running', rows_done: 900_000, estimate: 1_900_000, started_at: iso(NOW - 26 * MIN), lake: 'partial' }),
        jobTable('public.balances', { estimate: 600_000 }),
      ],
      rows_done: 1_120_000,
      estimate: 2_720_000,
      rate: 18_000,
      eta_seconds: 1320,
    }),
    job({
      job_id: 'orders-pg~0192f0c47d5e7d5e8f0a1b2c3d4e5f60',
      status: 'running',
      requested_at: iso(NOW - 52 * MIN),
      note: 'backfill after the 12:40 outage',
      tables: [jobTable('public.order_items', { status: 'running', rows_done: 2_600_000, estimate: 4_200_000, started_at: iso(NOW - 51 * MIN), lake: 'as_before' })],
      rows_done: 2_600_000,
      estimate: 4_200_000,
      rate: 41_000,
      eta_seconds: 420,
    }),
    job({
      job_id: 'inventory~a41c2b107d5e7d5e8f0a1b2c3d4e5f60',
      pipeline: 'inventory',
      status: 'failed',
      requested_at: iso(NOW - 14 * HOUR),
      finished_at: iso(NOW - 14 * HOUR + 31 * MIN),
      error: 'public.items: SNAPSHOT_TIMEOUT',
      tables: [jobTable('public.items', { status: 'failed', rows_done: 400_000, estimate: 1_100_000, started_at: iso(NOW - 14 * HOUR), ended_at: iso(NOW - 14 * HOUR + 31 * MIN) })],
      rows_done: 400_000,
      estimate: 1_100_000,
    }),
    job({
      job_id: 'customers~9d5e2f0a7d5e7d5e8f0a1b2c3d4e5f60',
      pipeline: 'customers',
      status: 'cancelled',
      requested_at: iso(NOW - 20 * HOUR),
      finished_at: iso(NOW - 20 * HOUR + 4 * MIN),
      cancel: { by: 'Oleksii', role: 'operator', at: iso(NOW - 20 * HOUR + 4 * MIN), note: 'wrong table' },
      tables: [jobTable('public.contacts', { status: 'cancelled', rows_done: 100_000, estimate: 300_000 })],
      rows_done: 100_000,
      estimate: 300_000,
    }),
    job({
      job_id: 'orders-pg~019aa0a1b2c37d5e8f0a1b2c3d4e5f60',
      status: 'completed',
      requested_at: iso(NOW - 50 * HOUR),
      finished_at: iso(NOW - 49 * HOUR),
      retry_of: 'orders-pg~01914c2b7d5e7d5e8f0a1b2c3d4e5f60',
      tables: [jobTable('public.order_items', { status: 'completed', rows_done: 4_100_000, estimate: 4_000_000, lake: 'complete' })],
      rows_done: 4_100_000,
      estimate: 4_000_000,
    }),
  ];
}

/** The tests' cluster with mockup 08's jobs. */
export function jobFacts(): Facts {
  const f = facts();
  f.jobs = jobs();
  return f;
}

/** What was recorded of the running truncating job: its ask, and a table copied. */
export function jobEvents(): EventItem[] {
  const id = 'customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60';
  return [
    event({
      kind: 'action.snapshot.start',
      at: iso(NOW - 32 * MIN),
      pipeline: 'customers',
      object: id,
      text: `started job 7c3a9d5e on customers`,
      actor: { name: 'ci-bot', role: 'operator' },
      outcome: 'accepted',
    }),
  ];
}
