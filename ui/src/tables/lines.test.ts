import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { HttpError, type Client } from '../lib/api';
import { event, iso, NOW } from '../model/fixtures';
import { schemaEvents } from './fixtures';
import { SCHEMA_SINCE_S, SPAN_S, STEP_S, TableLines } from './lines.svelte';

const LINES = `/v1/history?table=*&series=changes_per_minute&since=${iso(NOW - SPAN_S * 1000)}&step=${STEP_S}`;
const SCHEMA = `/v1/events?kind=schema&since=${iso(NOW - SCHEMA_SINCE_S * 1000)}&limit=1000`;

function api(answers: Record<string, unknown>): Client & { asked: string[] } {
  const asked: string[] = [];
  return {
    asked,
    get: async <T,>(path: string) => {
      asked.push(path);
      if (!(path in answers)) throw new HttpError(503, `${path} is unavailable`);
      return answers[path] as T;
    },
    send: async () => {
      throw new Error('nothing is sent');
    },
  };
}

const sources = (id: string) => (id === 'billing-mysql' ? 'mysql' : 'postgres') as 'mysql' | 'postgres';

describe("the tables' lines and schema changes", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(NOW);
  });
  afterEach(() => vi.useRealTimers());

  it("reads every table's changes over 6 hours at 5 min a point, once, and again after a failure", async () => {
    expect([SPAN_S, STEP_S, SCHEMA_SINCE_S]).toEqual([6 * 3600, 300, 86_400]);
    const answers: Record<string, unknown> = {
      [SCHEMA]: { events: schemaEvents() },
    };
    const client = api(answers);
    const l = new TableLines(client, sources);
    await l.ensure();
    expect(l.read.lines.error).toBe(`${LINES} is unavailable`);
    expect(l.schema).toHaveLength(3);
    answers[LINES] = {
      series: [
        { name: 'changes_per_minute', pipeline: 'orders-pg', table: 'public.orders', points: [[NOW / 1000 - 300, 1800]] },
        { name: 'changes_per_minute', pipeline: 'billing-mysql', table: 'invoices', points: [[NOW / 1000 - 300, 900]] },
      ],
    };
    await l.ensure();
    expect(l.read.lines).toEqual({ at: NOW, error: null });
    expect(l.lines).toEqual({
      'orders-pg/public.orders': [[NOW / 1000 - 300, 1800]],
      'billing-mysql/invoices': [[NOW / 1000 - 300, 900]],
    });
    await l.ensure();
    expect(client.asked.filter((p) => p === LINES)).toHaveLength(2);
  });

  it("joins each table's sample to its line, a MySQL table named without its database", () => {
    const l = new TableLines(api({}), sources);
    const at = NOW / 1000;
    l.sample({ scope: 'pipeline', pipeline: 'billing-mysql', at, series: {}, tables: { 'billing.invoices': { changes_per_minute: 5 } } });
    l.sample({ scope: 'pipeline', pipeline: 'orders-pg', at, series: {}, tables: { 'public.orders': { files_rewritten: 3 } } });
    l.sample({ scope: 'node', at, series: {} });
    expect(l.lines).toEqual({ 'billing-mysql/invoices': [[at, 5]] });
    l.sample({ scope: 'pipeline', pipeline: 'billing-mysql', at: at + SPAN_S, tables: { 'billing.invoices': { changes_per_minute: 6 } } });
    expect(l.lines['billing-mysql/invoices']).toEqual([[at + SPAN_S, 6]]);
  });

  it('keeps each schema change the stream sends, once, and no other event', () => {
    const l = new TableLines(api({}), sources);
    const change = schemaEvents()[0];
    l.event(change);
    l.event(change);
    l.event(event({ kind: 'table.halted', at: iso(NOW), pipeline: 'orders-pg', object: 'public.refunds' }));
    expect(l.schema).toEqual([change]);
  });
});
