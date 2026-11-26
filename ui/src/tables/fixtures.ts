// The tests' tables: mockup 07's list, in the API's shapes.

import { event, facts, iso, job, jobTable, NOW, table } from '../model/fixtures';
import type { Facts } from '../model/facts';
import type { EventItem } from '../model/types';

const MIN = 60_000;

/** The cluster's tables as `GET /v1/tables` listed them, with no live figures streamed. */
export function tableFacts(): Facts {
  const f = facts();
  f.figures = {};
  f.tables = [
    table('orders-pg', 'public.orders', {
      changes_per_minute: 1840,
      last_commit: iso(NOW - 8_000),
      version: 18044,
      files_rewritten: 6,
      files: 820,
      fresh_as_of: iso(NOW - 8_000),
    }),
    table('orders-pg', 'public.refunds', {
      state: 'halted',
      halt: { code: 'UNSAFE_DDL', detail: 'amount changed int → text', since: iso(NOW - 26 * MIN) },
      version: 2210,
      fresh_as_of: iso(NOW - 26 * MIN),
    }),
    table('customers', 'public.customers', {
      state: 'snapshot',
      snapshot: { rows_done: 62, waiting: false },
      soft_dropped: 1,
      fresh_as_of: iso(NOW - 4_000),
    }),
    table('billing-mysql', 'invoices', {
      stale: true,
      changes_per_minute: 1120,
      version: 9812,
      files_rewritten: 310,
      files: 340,
      fresh_as_of: iso(NOW - 94_000),
    }),
    table('inventory', 'public.items', { files_rewritten: 300, files: 400, fresh_as_of: iso(NOW - 8_000) }),
  ];
  f.jobs = [
    job({
      job_id: 'customers~019ab5d07c3a7d5e8f0a1b2c3d4e5f60',
      pipeline: 'customers',
      status: 'running',
      tables: [jobTable('public.customers', { status: 'running', rows_done: 50, estimate: 100 })],
    }),
  ];
  return f;
}

/** The schema changes of the last day, and one older. */
export function schemaEvents(): EventItem[] {
  return [
    event({
      kind: 'schema.applied',
      at: iso(NOW - 40 * MIN),
      pipeline: 'orders-pg',
      object: 'public.orders',
      text: 'orders-pg: public.orders evolved: column reason added',
    }),
    // MySQL's events name the table with its database; its rows, without.
    event({
      kind: 'schema.degraded',
      at: iso(NOW - 120 * MIN),
      pipeline: 'billing-mysql',
      object: 'billing.invoices',
      severity: 'warning',
      text: 'billing-mysql: billing.invoices evolved in part: column note added; its default is dropped',
    }),
    event({ kind: 'schema.applied', at: iso(NOW - 25 * 60 * MIN), pipeline: 'inventory', object: 'public.items', text: 'inventory: public.items evolved: column sku added' }),
  ];
}
