import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { HttpError, type Client } from '../lib/api';
import { event, figures, iso, NOW, table } from '../model/fixtures';
import { REREAD_AFTER_MS } from '../model/model.svelte';
import { tableDetail, tableEvents } from './fixtures';
import { HISTORY_SINCE_S, TABLE_EVENTS_READ, TABLE_SERIES, TablePage } from './page.svelte';

const DETAIL = '/v1/pipelines/orders-pg/tables/public.refunds';
const HISTORY = `/v1/history?pipeline=orders-pg&table=public.refunds&series=changes_per_minute,files_rewritten,commit_seconds&since=${iso(NOW - 86_400_000)}`;
const EVENTS = '/v1/events?object=orders-pg&q=public.refunds&limit=200';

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
  [DETAIL]: tableDetail(),
  [HISTORY]: {
    series: TABLE_SERIES.map((name) => ({ name, pipeline: 'orders-pg', table: 'public.refunds', points: [[NOW / 1000 - 60, 1]] })),
  },
  // The pipeline's events whose text names the table: those about another one are left out.
  [EVENTS]: {
    events: [...tableEvents(), event({ kind: 'table.halted', at: iso(NOW), pipeline: 'orders-pg', object: 'public.refunds_2024', text: 'public.refunds_2024 halted' })],
  },
});

describe("a table's page's reads", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(NOW);
  });
  afterEach(() => vi.useRealTimers());

  it('reads its detail, its charts over a day and its history, each on its own', async () => {
    expect([HISTORY_SINCE_S, TABLE_EVENTS_READ, TABLE_SERIES]).toEqual([86_400, 200, ['changes_per_minute', 'files_rewritten', 'commit_seconds']]);
    const client = api(ANSWERS());
    const p = new TablePage(client, 'orders-pg', 'public.refunds');
    await p.load();
    expect(p.detail?.halt?.code).toBe('UNSAFE_DDL');
    expect(Object.keys(p.series)).toEqual(['changes_per_minute', 'files_rewritten', 'commit_seconds']);
    expect(p.events.map((e) => e.text)).toEqual(tableEvents().map((e) => e.text));
    expect(Object.values(p.read).every((r) => r.at === NOW && r.error === null)).toBe(true);
    const { [HISTORY]: _, ...without } = ANSWERS();
    const later = new TablePage(api(without), 'orders-pg', 'public.refunds');
    later.series = { commit_seconds: [[1, 2]] };
    await later.load();
    expect(later.read.history.error).toBe(`${HISTORY} is unavailable`);
    expect(later.series).toEqual({ commit_seconds: [[1, 2]] });
  });

  it("says when the pipeline has no trace of the table", async () => {
    const p = new TablePage(api({ ...ANSWERS(), [DETAIL]: new HttpError(404, 'orders-pg has no table public.nope') }), 'orders-pg', 'public.refunds');
    await p.load();
    expect(p.missing).toBe(true);
  });

  it("names a MySQL table's events by its database, and its figures without", async () => {
    const answers = {
      '/v1/events?object=billing-mysql&q=invoices&limit=200': {
        events: [
          event({ kind: 'table.halted', at: iso(NOW), pipeline: 'billing-mysql', object: 'billing.invoices', text: 'billing.invoices halted' }),
          event({ kind: 'table.halted', at: iso(NOW), pipeline: 'billing-mysql', object: 'billing.invoices_old', text: 'billing.invoices_old halted' }),
        ],
      },
    };
    const p = new TablePage(api(answers), 'billing-mysql', 'invoices');
    await p.load(['events']);
    expect(p.events.map((e) => e.text)).toEqual(['billing.invoices halted']);
  });

  it("follows its pipeline's figures and the events naming it, and reads its detail again after one", async () => {
    const client = api(ANSWERS());
    const p = new TablePage(client, 'orders-pg', 'public.refunds');
    await p.load();
    const { pipeline: _p, ...live } = table('orders-pg', 'public.refunds', { changes_per_minute: 7 });
    p.figuresMsg(figures({ id: 'orders-pg', node: 'n2', tables: [live] }));
    expect(p.detail?.live?.changes_per_minute).toBe(7);
    // Figures arriving clear the note that the node couldn't be asked.
    p.detail!.live_error = { error: "n2 doesn't answer" };
    p.figuresMsg(figures({ id: 'orders-pg', node: 'n2', tables: [live] }));
    expect(p.detail?.live_error).toBeNull();
    p.figuresMsg(figures({ id: 'inventory', node: 'n3', tables: [{ ...live, changes_per_minute: 9 }] }));
    expect(p.detail?.live?.changes_per_minute).toBe(7);
    const resumed = event({ kind: 'table.resumed', at: iso(NOW + 1_000), pipeline: 'orders-pg', object: 'public.refunds', text: 'public.refunds runs again' });
    p.event(resumed);
    p.event(resumed);
    p.event(event({ kind: 'table.halted', at: iso(NOW), pipeline: 'customers', object: 'public.refunds', text: 'another pipeline' }));
    expect(p.events[0]).toEqual(resumed);
    expect(p.events.filter((e) => e.key === resumed.key)).toHaveLength(1);
    expect(p.events.some((e) => e.text === 'another pipeline')).toBe(false);
    await vi.advanceTimersByTimeAsync(REREAD_AFTER_MS);
    expect(client.asked.filter((a) => a === DETAIL)).toHaveLength(2);
  });
});
