// The tests' tables: mockup 07's list, in the API's shapes.

import { event, facts, iso, job, jobTable, NOW, table } from '../model/fixtures';
import type { Facts } from '../model/facts';
import type { EventItem, TableDetail } from '../model/types';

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
      job_id: 'customers~019ab5d07c3a7d5e8f0a1b2c6e1d2c3b',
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

const GIB = 1024 ** 3;
const DAY = 86_400_000;
const REFUSED = "ALTER TABLE public.refunds ALTER COLUMN amount TYPE text: a type change the Delta table can't follow (integer → text)";

/** Mockup 07's halted table, as `GET /v1/pipelines/orders-pg/tables/public.refunds` answers. */
export function tableDetail(over: Partial<TableDetail> = {}): TableDetail {
  const since = iso(NOW - 26 * MIN);
  return {
    pipeline: 'orders-pg',
    table: 'public.refunds',
    as_of: iso(NOW),
    node: 'n2',
    live: {
      table: 'public.refunds',
      state: 'halted',
      halt: { code: 'UNSAFE_DDL', detail: REFUSED, since },
      snapshot: null,
      changes_per_minute: 0,
      last_commit: iso(NOW - 27 * MIN),
      version: 2210,
      files_rewritten: 3,
      files: 412,
      soft_dropped: 1,
      fresh_as_of: since,
      stale: false,
    },
    live_error: null,
    halt: { code: 'UNSAFE_DDL', detail: REFUSED, at: 'pg:3/A41C2B10', since, copy: false },
    delta: {
      location: 's3://lake/orders/public/refunds',
      version: 2210,
      files: 412,
      bytes: 3.1 * GIB,
      rows: 1_900_000,
      read_at: iso(NOW - 5_000),
    },
    delta_error: null,
    columns: [
      { name: 'id', source: 'bigint', delta: 'long', key: true, state: 'kept' },
      { name: 'order_id', source: 'bigint', delta: 'long', key: false, state: 'kept' },
      { name: 'amount', source: 'text', delta: 'integer', key: false, state: 'kept' },
      { name: 'reason', source: 'varchar(200)', delta: null, key: false, state: 'not_in_delta' },
      { name: 'legacy_flag', source: null, delta: 'boolean', key: false, state: 'soft_dropped' },
      { name: '_op', source: null, delta: 'string', key: false, state: 'lineage' },
    ],
    jobs: [
      {
        job_id: 'orders-pg~0192aa527d5e7d5e8f0a1b2c19b35e98',
        status: 'completed',
        requested_at: iso(NOW - 58 * DAY),
        requested_by: 'Oleksii',
        note: null,
        truncate: false,
        table: {
          status: 'completed',
          rows_done: 1_700_000,
          started_at: iso(NOW - 58 * DAY),
          ended_at: iso(NOW - 58 * DAY + 6 * MIN),
          lake: 'complete',
        },
      },
      {
        job_id: 'orders-pg~01914c2b7d5e7d5e8f0a1b2cd0e14adb',
        status: 'cancelled',
        requested_at: iso(NOW - 74 * DAY),
        requested_by: 'ci-bot',
        note: 'wrong table',
        truncate: true,
        table: { status: 'cancelled', rows_done: 120_000, started_at: iso(NOW - 74 * DAY), ended_at: iso(NOW - 74 * DAY + MIN), lake: 'partial' },
      },
    ],
    ...over,
  };
}

/** What the table's history recorded: its halt, a column added, a column soft-dropped. */
export function tableEvents(): EventItem[] {
  return [
    event({ kind: 'table.halted', at: iso(NOW - 26 * MIN), pipeline: 'orders-pg', object: 'public.refunds', severity: 'error', text: 'public.refunds halted: UNSAFE_DDL: amount integer → text' }),
    event({ kind: 'schema.applied', at: iso(NOW - 55 * DAY), pipeline: 'orders-pg', object: 'public.refunds', text: 'orders-pg: public.refunds evolved: column reason added' }),
    event({ kind: 'schema.applied', at: iso(NOW - 57 * DAY), pipeline: 'orders-pg', object: 'public.refunds', text: 'orders-pg: public.refunds evolved: column legacy_flag soft-dropped' }),
  ];
}
