import { describe, expect, it } from 'vitest';
import { clock } from '../lib/format';
import { NOW, event, iso } from '../model/fixtures';
import { counts, listedAs, parseQuery, queryString, sortBy, tableRows, view } from './rows';
import { schemaEvents, tableFacts } from './fixtures';

const MIN = 60_000;

describe('the table list', () => {
  it("leaves Delta's MERGE files out of another sink's tables, and never calls them costly", () => {
    const f = tableFacts();
    f.pipelines.find((p) => p.id === 'billing-mysql')!.sink.type = 'object_store';
    expect(tableRows(f, [], {}, NOW).map((r) => [r.key, r.files, r.costly, r.merges])).toEqual([
      ['orders-pg/public.refunds', null, false, true],
      ['billing-mysql/invoices', null, false, false],
      ['customers/public.customers', null, false, true],
      ['inventory/public.items', '300 of 400', true, true],
      ['orders-pg/public.orders', '6 of 820', false, true],
    ]);
  });

  it('lists every table worst first, as fresh as what lake readers see', () => {
    const rows = tableRows(tableFacts(), [], {}, NOW);
    expect(rows.map((r) => [r.key, r.state.label, r.state.tone, r.fresh])).toEqual([
      ['orders-pg/public.refunds', 'halted UNSAFE_DDL', 'red', `${clock(NOW - 26 * MIN)} · 26m 0s behind`],
      ['billing-mysql/invoices', 'stale', 'orange', '1 min ago'],
      // The worker's rows copied, against the job's estimate.
      ['customers/public.customers', 'snapshot 62%', 'green', '4 s ago'],
      ['inventory/public.items', 'running', 'green', '8 s ago'],
      ['orders-pg/public.orders', 'running', 'green', '8 s ago'],
    ]);
    expect(rows[0].href).toBe('/ui/tables/orders-pg/public.refunds');
    expect(rows[0].pipelineHref).toBe('/ui/pipelines/orders-pg');
    // A MERGE that rewrote over half the table's files is costly, whatever else the table is.
    expect(rows.map((r) => [r.files, r.costly])).toEqual([
      [null, false],
      ['310 of 340', true],
      [null, false],
      ['300 of 400', true],
      ['6 of 820', false],
    ]);
    expect(rows.map((r) => r.listed)).toEqual(['halted', 'stale', 'snapshot', 'costly', 'streaming']);
  });

  it("names a halt's reason, a schema change of the last 24 h and the columns soft-dropped", () => {
    const rows = tableRows(tableFacts(), schemaEvents(), {}, NOW);
    expect(rows.map((r) => [r.table, r.schema, r.changed])).toEqual([
      ['public.refunds', 'amount changed int → text', false],
      ['invoices', 'billing-mysql: billing.invoices evolved in part: column note added; its default is dropped', true],
      ['public.customers', '1 soft-dropped column', false],
      ['public.items', 'unchanged', false],
      ['public.orders', 'orders-pg: public.orders evolved: column reason added', true],
    ]);
  });

  it("names a halted table's halt, not the day's change to it", () => {
    const refused = event({
      kind: 'schema.refused',
      at: iso(NOW - 26 * MIN),
      pipeline: 'orders-pg',
      object: 'public.refunds',
      severity: 'error',
      text: 'orders-pg: public.refunds refused: amount changed int → text',
    });
    const rows = tableRows(tableFacts(), [...schemaEvents(), refused], {}, NOW);
    expect(rows.find((r) => r.table === 'public.refunds')).toMatchObject({
      schema: 'amount changed int → text',
      changed: true,
    });
  });

  it("says nothing of the changes of a pipeline whose holder couldn't be asked: only its halts are listed", () => {
    const f = tableFacts();
    f.tablesUnreachable = [{ pipeline: 'orders-pg', error: "n2 doesn't answer", code: 503, node: 'n2' }];
    const rows = tableRows(f, [], {}, NOW);
    expect(rows.filter((r) => r.pipeline === 'orders-pg').map((r) => r.changes)).toEqual([null, null]);
    expect(rows.find((r) => r.table === 'invoices')?.changes).toBe(1120);
  });

  it("lists a silent holder's halted tables from storage, never the figures it left behind", () => {
    const f = tableFacts();
    f.figures['orders-pg'] = {
      id: 'orders-pg',
      node: 'n2',
      owner_epoch: 2,
      actual: 'running',
      as_of: new Date(NOW - 600_000).toISOString(),
      error: null,
      source: null,
      tables: [{ ...f.tables[0], changes_per_minute: 2000 }],
      worker: { lag_seconds: 1, degraded: null },
    };
    f.tablesUnreachable = [{ pipeline: 'orders-pg', error: "n2 doesn't answer", code: 503, node: 'n2' }];
    const rows = tableRows(f, [], {}, NOW).filter((r) => r.pipeline === 'orders-pg');
    expect(rows.map((r) => [r.table, r.state.label, r.changes])).toEqual([
      ['public.refunds', 'halted UNSAFE_DDL', null],
      ['public.orders', 'running', null],
    ]);
  });

  it("draws each table's line, the stream's figures over the list's", () => {
    const f = tableFacts();
    const line: [number, number][] = [
      [NOW / 1000 - 600, 10],
      [NOW / 1000 - 300, 20],
    ];
    f.figures['orders-pg'] = {
      id: 'orders-pg',
      node: 'n2',
      owner_epoch: 2,
      actual: 'running',
      as_of: new Date(NOW).toISOString(),
      error: null,
      source: null,
      tables: [{ ...f.tables[0], changes_per_minute: 2000 }],
      worker: { lag_seconds: 1, degraded: null },
    };
    const rows = tableRows(f, [], { 'orders-pg/public.orders': line }, NOW);
    const orders = rows.find((r) => r.key === 'orders-pg/public.orders')!;
    expect(orders.points).toEqual(line);
    expect(orders.changes).toBe(2000);
    // The live figures list the pipeline's tables: a table they don't name isn't its any more.
    expect(rows.some((r) => r.key === 'orders-pg/public.refunds')).toBe(false);
  });

  it('keeps its view in the address: a state, a schema change, a pipeline, a name, a sort', () => {
    const q = parseQuery(new URLSearchParams('show=schema&pipeline=orders-pg&q=ORD&sort=changes&desc'));
    expect(q).toEqual({ show: 'schema', pipeline: 'orders-pg', text: 'ORD', sort: 'changes', desc: true });
    expect(queryString(q)).toBe('?show=schema&pipeline=orders-pg&q=ORD&sort=changes&desc');
    expect(queryString(parseQuery(new URLSearchParams('show=bogus&sort=nope')))).toBe('');
    const all = tableRows(tableFacts(), schemaEvents(), {}, NOW);
    expect(counts(all)).toEqual({ all: 5, halted: 1, stale: 1, schema: 2, costly: 2, snapshot: 1 });
    expect(view(all, q).map((r) => r.key)).toEqual(['orders-pg/public.orders']);
    const byChanges = sortBy(parseQuery(new URLSearchParams('')), 'changes');
    expect(byChanges).toMatchObject({ sort: 'changes', desc: true });
    // Equal ones keep their place worst first.
    expect(view(all, byChanges).map((r) => r.table)).toEqual([
      'public.orders',
      'invoices',
      'public.refunds',
      'public.customers',
      'public.items',
    ]);
    expect(view(all, sortBy(byChanges, 'changes')).map((r) => r.table)[0]).toBe('public.refunds');
    // The most behind first, the fresh last.
    const behind = view(all, sortBy(parseQuery(new URLSearchParams('')), 'fresh')).map((r) => r.table);
    expect(behind.slice(0, 2)).toEqual(['public.refunds', 'invoices']);
    expect(view(all, { ...q, show: 'all', pipeline: null, text: 'invoic', sort: null }).map((r) => r.table)).toEqual(['invoices']);
  });

  it("ranks another sink's table by its state, never as a costly MERGE", () => {
    const t = tableFacts().tables.find((x) => x.files_rewritten === 300 && x.files === 400)!;
    expect(t.state).toBe('streaming');
    expect(listedAs(t)).toBe('costly');
    expect(listedAs(t, false)).toBe('streaming');
  });

  it('ranks a table as the server lists it', () => {
    const t = tableFacts().tables;
    expect(t.map((x) => listedAs(x))).toEqual(['streaming', 'halted', 'snapshot', 'stale', 'costly']);
  });
});
