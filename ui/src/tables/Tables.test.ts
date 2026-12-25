import { flushSync, mount, unmount } from 'svelte';
import { afterEach, describe, expect, it } from 'vitest';
import type { Client } from '../lib/api';
import { clock } from '../lib/format';
import { Router } from '../lib/router.svelte';
import { facts, NOW } from '../model/fixtures';
import { Model } from '../model/model.svelte';
import { schemaEvents, tableFacts } from './fixtures';
import { TableLines } from './lines.svelte';
import Tables from './Tables.svelte';

let mounted: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (mounted !== undefined) unmount(mounted);
  mounted = undefined;
});

const client: Client = {
  get: async <T,>() => ({ series: [], events: [] }) as T,
  send: async <T,>() => ({}) as T,
};

function render(
  over: { path?: string; read?: Partial<Model['read']>; unreachable?: boolean; stale?: boolean; objectStore?: string[] } = {},
) {
  history.replaceState(null, '', over.path ?? '/ui/tables');
  const router = new Router();
  const model = new Model(client);
  model.facts = tableFacts();
  for (const p of model.facts.pipelines) if (over.objectStore?.includes(p.id)) p.sink.type = 'object_store';
  if (over.unreachable) model.facts.tablesUnreachable = [{ pipeline: 'inventory', error: "n3 doesn't answer", code: 503, node: 'n3' }];
  Object.assign(model.read, over.read ?? {});
  const lines = new TableLines(client, () => 'postgres');
  lines.schema = schemaEvents();
  lines.lines = { 'orders-pg/public.orders': [[NOW / 1000 - 600, 1700], [NOW / 1000 - 300, 1840]] };
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(Tables, { target, props: { model, lines, router, now: NOW, stale: over.stale ?? false, last: NOW - 15_000 } });
  flushSync();
  return { t: target, router };
}

const cells = (tr: Element) => [...tr.querySelectorAll('td')].map((td) => td.textContent?.replace(/\s+/g, ' ').trim());

describe('the Tables page', () => {
  it('lists every table worst first, each linking its page and its pipeline, with its line', () => {
    const { t } = render();
    const rows = [...t.querySelectorAll('tbody tr')];
    expect(rows.map((r) => r.querySelector('a.open')?.getAttribute('href'))).toEqual([
      '/ui/tables/orders-pg/public.refunds',
      '/ui/tables/billing-mysql/invoices',
      '/ui/tables/customers/public.customers',
      '/ui/tables/inventory/public.items',
      '/ui/tables/orders-pg/public.orders',
    ]);
    expect(cells(rows[1])).toEqual(['invoices', 'billing-mysql', 'stale', '1 min ago', '1120', '9812', '310 of 340', expect.stringContaining('evolved in part')]);
    expect(rows[1].querySelector('td.files')?.classList.contains('orange')).toBe(true);
    expect(rows[0].querySelector('a[href="/ui/pipelines/orders-pg"]')).not.toBeNull();
    expect(rows[4].querySelector('svg polyline')).not.toBeNull();
    expect([...t.querySelectorAll('.chips a')].map((a) => a.textContent?.replace(/\s+/g, ' ').trim())).toEqual([
      'All 5',
      'Halted 1',
      'Stale 1',
      'Schema changed, 24 h 2',
      'Costly MERGE 2',
      'Snapshotting 1',
    ]);
  });

  it('shows the view its address names, and changes the address in place', () => {
    const { t, router } = render({ path: '/ui/tables?show=halted' });
    expect(t.querySelectorAll('tbody tr')).toHaveLength(1);
    [...t.querySelectorAll<HTMLAnchorElement>('.chips a')].find((a) => a.textContent?.startsWith('Stale'))!.click();
    flushSync();
    expect(router.path).toBe('/ui/tables?show=stale');
    const select = t.querySelector<HTMLSelectElement>('select[name="pipeline"]')!;
    select.value = 'billing-mysql';
    select.dispatchEvent(new Event('change', { bubbles: true }));
    flushSync();
    expect(router.path).toBe('/ui/tables?show=stale&pipeline=billing-mysql');
    expect([...t.querySelectorAll('tbody a.open')].map((a) => a.textContent)).toEqual(['invoices']);
  });

  it("says which pipelines' holders couldn't be asked: only their halted tables are listed", () => {
    const { t } = render({ unreachable: true });
    expect(t.querySelector('.unreachable')?.textContent?.replace(/\s+/g, ' ').trim()).toBe(
      "inventory: n3 doesn't answer. Only its halted tables are listed.",
    );
  });

  it("says which parts couldn't be read and how old what it shows is", () => {
    const { t } = render({ read: { tables: { at: NOW - 60_000, error: 'the server answered 503' } }, stale: true });
    const notices = [...t.querySelectorAll('.notice')].map((n) => n.textContent?.trim());
    expect(notices).toEqual([
      `Not current: as of ${clock(NOW - 15_000, true)} · 15 s old`,
      "Couldn't be read; showing what was last read: the tables (the server answered 503), last read 1 min ago",
    ]);
  });

  it("names the version a sink's, and leaves Delta's MERGE files out of another sink's tables", () => {
    const heads = (t: HTMLElement) => [...t.querySelectorAll('thead th')].map((h) => h.textContent?.trim());
    let { t } = render({ objectStore: ['billing-mysql'] });
    expect(heads(t)).toEqual(['Table', 'Pipeline', 'State', 'Fresh as of', 'Changes/min, 6 h', 'Version', 'Files rewritten / MERGE', 'Schema']);
    const rows = [...t.querySelectorAll('tbody tr')];
    expect(cells(rows[1])).toEqual(['invoices', 'billing-mysql', 'stale', '1 min ago', '1120', '9812', '—', expect.stringContaining('evolved in part')]);
    expect(rows[1].querySelector('td.files')?.classList.contains('orange')).toBe(false);
    expect(cells(rows[3])[6]).toBe('300 of 400');
    unmount(mounted!);
    ({ t } = render({ objectStore: facts().pipelines.map((p) => p.id) }));
    expect(heads(t)).toEqual(['Table', 'Pipeline', 'State', 'Fresh as of', 'Changes/min, 6 h', 'Version', 'Schema']);
    expect([...t.querySelectorAll('tbody tr')].map((r) => r.querySelectorAll('td').length)).toEqual([7, 7, 7, 7, 7]);
  });

  it('keeps the columns of the whole list when a filter shows no table', () => {
    const heads = (t: HTMLElement) => [...t.querySelectorAll('thead th')].map((h) => h.textContent?.trim());
    const empty = (t: HTMLElement) => {
      const rows = [...t.querySelectorAll('tbody tr')];
      expect(rows).toHaveLength(1);
      const tds = rows[0].querySelectorAll('td');
      expect(tds).toHaveLength(1);
      return [tds[0].getAttribute('colspan'), tds[0].textContent?.trim()];
    };
    let { t } = render({ path: '/ui/tables?q=no-such-table', objectStore: facts().pipelines.map((p) => p.id) });
    expect(heads(t)).toHaveLength(7);
    expect(heads(t)).not.toContain('Files rewritten / MERGE');
    expect(empty(t)).toEqual(['7', 'No table shown: change the filters.']);
    unmount(mounted!);
    ({ t } = render({ path: '/ui/tables?q=no-such-table', objectStore: ['billing-mysql'] }));
    expect(heads(t)).toHaveLength(8);
    expect(heads(t)).toContain('Files rewritten / MERGE');
    expect(empty(t)).toEqual(['8', 'No table shown: change the filters.']);
  });

  it("says what 'Fresh as of' means for the sinks listed, and offers 'Costly MERGE' only while a Delta table is", () => {
    const chips = (t: HTMLElement) => [...t.querySelectorAll('.chips a')].map((a) => a.textContent?.replace(/\s+/g, ' ').trim().split(' ')[0]);
    const foot = (t: HTMLElement) => t.querySelector('p.foot')?.textContent?.trim();
    let { t } = render({ objectStore: facts().pipelines.map((p) => p.id) });
    expect(chips(t)).not.toContain('Costly');
    expect(foot(t)).toMatch(/^"Fresh as of" is the source time of the newest change committed to the table in its files: what its readers see\./);
    expect(foot(t)).not.toContain('MERGE');
    unmount(mounted!);
    ({ t } = render({ objectStore: ['billing-mysql'] }));
    expect(chips(t)).toContain('Costly');
    expect(foot(t)).toContain('committed to the table in its Delta table or its files');
    expect(foot(t)).toContain("Delta's tables only.");
  });

  it("shows every table for ?show=costly while no Delta table is listed, as the hidden chip can't be cleared", () => {
    const every = facts().pipelines.map((p) => p.id);
    const rows = (t: HTMLElement) => t.querySelectorAll('tbody tr').length;
    const all = render({ objectStore: every });
    const n = rows(all.t);
    unmount(mounted!);
    const { t } = render({ path: '/ui/tables?show=costly', objectStore: every });
    expect(rows(t)).toBe(n);
    expect(n).toBeGreaterThan(0);
    expect([...t.querySelectorAll('.chips a[aria-current="true"]')].map((a) => a.textContent?.trim().split(' ')[0])).toEqual(['All']);
  });
});
