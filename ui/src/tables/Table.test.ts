import { flushSync, mount, tick, unmount } from 'svelte';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Client } from '../lib/api';
import { Router } from '../lib/router.svelte';
import type { Role, Session } from '../lib/session';
import type { SinkAt } from '../model/types';
import { facts, NOW } from '../model/fixtures';
import { Model } from '../model/model.svelte';
import { tableDetail, tableEvents, tableFacts } from './fixtures';
import { TablePage } from './page.svelte';
import Table from './Table.svelte';
import { seedDetail } from './view';

vi.mock('uplot', () => ({
  default: class {
    bbox = { left: 0, top: 0, width: 600, height: 180 };
    ctx = { save() {}, restore() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() {}, setLineDash() {}, lineWidth: 0, strokeStyle: '' };
    cursor = { idx: null, left: -10 };
    valToPos(v: number) {
      return v % 600;
    }
    setData() {}
    setScale() {}
    setSize() {}
    redraw() {}
    destroy() {}
  },
}));

let mounted: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (mounted !== undefined) unmount(mounted);
  mounted = undefined;
});

const session = (role: Role): Session => ({ name: 'Oleksii', role, auth: 'basic', expires: null, signed_in: null, csrf: 't' });

function client(): Client & { sent: unknown[][] } {
  const sent: unknown[][] = [];
  return {
    sent,
    get: async <T,>() => ({}) as T,
    send: async <T,>(method: string, path: string, body?: unknown) => {
      sent.push([method, path, body]);
      return { job_id: 'orders-pg~019abc0d7d5e7d5e8f0a1b2cadaca2c1', status: 'queued' } as T;
    },
  };
}

function render(
  over: {
    role?: Role;
    missing?: boolean;
    read?: Partial<TablePage['read']>;
    offline?: boolean;
    desired?: 'running' | 'paused';
    /** Only what the console knew before the detail was read. */
    seed?: boolean;
    /** Its detail failed to read, or isn't read yet. */
    noDetail?: boolean;
    sink?: SinkAt['type'];
    /** Only the pipeline list's sink type, not the table's detail. */
    listSink?: SinkAt['type'];
    /** The pipeline list's write mode. */
    mode?: SinkAt['write_mode'];
    /** The pipeline list isn't read yet. */
    noList?: boolean;
  } = {},
) {
  history.replaceState(null, '', '/ui/tables/orders-pg/public.refunds');
  const router = new Router();
  const api = client();
  const model = new Model(api);
  model.facts = facts();
  model.facts.pipelines[0].desired_state = over.desired ?? 'running';
  if (over.sink !== undefined) model.facts.pipelines[0].sink.type = over.sink;
  if (over.listSink !== undefined) model.facts.pipelines[0].sink.type = over.listSink;
  if (over.mode !== undefined) model.facts.pipelines[0].sink.write_mode = over.mode;
  if (over.noList) model.facts.pipelines = [];
  const page = new TablePage(api, 'orders-pg', 'public.refunds');
  page.detail = over.missing || over.noDetail ? null : over.seed ? seedDetail(tableFacts(), 'orders-pg', 'public.refunds') : tableDetail();
  if (over.sink !== undefined && page.detail !== null) page.detail.sink_type = over.sink;
  page.missing = over.missing ?? false;
  page.events = tableEvents();
  Object.assign(page.read, over.read ?? {});
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(Table, {
    target,
    props: { page, model, session: session(over.role ?? 'operator'), api, router, now: NOW, stale: false, last: NOW, offline: over.offline ?? false },
  });
  flushSync();
  return { t: target, api, router, model };
}

const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();

describe("a table's page", () => {
  it("disables 'Copy again…' while the table's detail isn't there", () => {
    const { t } = render({ noDetail: true, read: { detail: { at: null, error: "the server answered 503" } } });
    const b = [...t.querySelectorAll('button')].find((x) => x.textContent?.trim() === 'Copy again…');
    expect(b?.disabled).toBe(true);
  });

  it('shows its header, its halt, its charts, its columns, its history and the jobs that copied it', () => {
    const { t } = render();
    expect(text(t.querySelector('h2'))).toBe('public.refunds halted');
    expect(text(t.querySelector('.where'))).toContain('in orders-pg (on n2) · Delta s3://lake/orders/public/refunds');
    expect(t.querySelector('.where a[href="/ui/pipelines/orders-pg"]')).not.toBeNull();
    expect(text(t.querySelector('.halt h3'))).toMatch(/^Halted at \d\d:\d\d · UNSAFE_DDL · 26m 0s · survives restarts and failovers$/);
    expect(text(t.querySelector('.halt'))).toContain('To fix: decide whether the Delta table can keep its history');
    expect(t.querySelector('.halt a[href$="/runbooks/halted-table/"]')).not.toBeNull();
    expect([...t.querySelectorAll('figure.chart figcaption')].map((c) => c.textContent?.split(' ·')[0].trim())).toEqual([
      'Changes/min, 24 h',
      'Files rewritten / MERGE, 24 h',
      'Commit duration, 24 h',
    ]);
    const columns = [...t.querySelectorAll('.columns tbody tr')].map((r) => [...r.querySelectorAll('td')].map((d) => text(d)));
    expect(columns[0]).toEqual(['id 🔑', 'bigint', 'long', '']);
    expect(columns[3]).toEqual(['reason', 'varchar(200)', '—', 'not in Delta yet']);
    expect(text(t.querySelector('.history'))).toContain('public.refunds halted: UNSAFE_DDL');
    expect([...t.querySelectorAll('.copies a')].map((a) => a.getAttribute('href'))).toEqual([
      '/ui/snapshots/orders-pg~0192aa527d5e7d5e8f0a1b2c19b35e98',
      '/ui/snapshots/orders-pg~01914c2b7d5e7d5e8f0a1b2cd0e14adb',
    ]);
  });

  it("shows a Kafka table's topic facts in a panel of their own; a Delta table has none", () => {
    let { t } = render();
    expect([...t.querySelectorAll('h3')].map((h) => h.textContent)).not.toContain('In Delta');
    unmount(mounted!);
    mounted = undefined;
    ({ t } = render({ sink: 'kafka', mode: 'mirror' }));
    expect([...t.querySelectorAll('h3')].map((h) => h.textContent)).not.toContain('In Kafka');
    unmount(mounted!);
    history.replaceState(null, '', '/ui/tables/orders-pg/public.refunds');
    const api = client();
    const model = new Model(api);
    model.facts = facts();
    model.facts.pipelines[0].sink = { type: 'kafka', write_mode: 'mirror', bucket: null, prefix: 'shop' };
    const page = new TablePage(api, 'orders-pg', 'public.refunds');
    const d = tableDetail();
    d.sink_type = 'kafka';
    d.delta = {
      ...d.delta!,
      detail: { sink: 'kafka', topic: 'shop.public.refunds', partitions: [{ partition: 0, low: 0, high: 7 }], offset_span: 7, cleanup_policy: 'delete', subject: null, subject_version: null },
    };
    page.detail = d;
    const target = document.createElement('div');
    document.body.replaceChildren(target);
    mounted = mount(Table, { target, props: { page, model, session: session('viewer'), api, router: new Router(), now: NOW, stale: false, last: NOW, offline: false } });
    flushSync();
    const panel = [...target.querySelectorAll('section')].find((x) => x.querySelector('h3')?.textContent === 'In Kafka');
    expect(panel).toBeDefined();
    expect([...panel!.querySelectorAll('dd')].map((x) => [x.textContent, x.classList[0]])).toEqual([
      ['shop.public.refunds', 'normal'],
      ['p0 0–7', 'normal'],
      ['up to 7 (offsets)', 'normal'],
      ['delete: an upsert topic is compacted', 'orange'],
    ]);
    expect(text(target.querySelector('.where'))).toContain('marker sequence');
  });

  it('copies the table again through its dialog, and opens the job', async () => {
    const { t, api, router } = render();
    [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === 'Copy again…')!.click();
    flushSync();
    const dialog = t.querySelector('[role="dialog"]')!;
    expect(text(dialog.querySelector('h3'))).toBe('Copy public.refunds again?');
    expect(text(dialog)).toContain('The job clears the halt');
    expect(text(dialog)).toContain('Recorded as: snapshot started by Oleksii (operator)');
    dialog.querySelector<HTMLInputElement>('input[type="checkbox"]')!.click();
    flushSync();
    expect(text(dialog)).toContain('Truncate empties the table first');
    const note = dialog.querySelector('textarea')!;
    note.value = 'after the type change';
    note.dispatchEvent(new Event('input', { bubbles: true }));
    dialog.querySelector<HTMLButtonElement>('button.go')!.click();
    for (let i = 0; i < 4; i++) await tick();
    expect(api.sent).toEqual([
      ['POST', '/v1/pipelines/orders-pg/snapshots', { tables: ['public.refunds'], truncate: true, note: 'after the type change' }],
    ]);
    expect(router.path).toBe('/ui/snapshots/orders-pg~019abc0d7d5e7d5e8f0a1b2cadaca2c1');
  });

  it('offers a viewer no copy, and keeps one from being asked of a pipeline not running', () => {
    expect(render({ role: 'viewer' }).t.querySelector('.actions')).toBeNull();
    unmount(mounted!);
    mounted = undefined;
    const { t, api } = render({ desired: 'paused' });
    [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === 'Copy again…')!.click();
    flushSync();
    expect(text(t.querySelector('[role="dialog"]'))).toContain('orders-pg is paused: resume it first, then copy the table.');
    expect(t.querySelector<HTMLButtonElement>('[role="dialog"] button.go')?.disabled).toBe(true);
    expect(api.sent).toEqual([]);
  });

  it('draws its header and halt before its detail is read; its columns and jobs say they are being read', () => {
    const { t } = render({ seed: true });
    expect(text(t.querySelector('h2 .chip'))).toBe('halted');
    expect(text(t.querySelector('.halt h3'))).toContain('UNSAFE_DDL');
    expect(text(t.querySelector('table.columns tbody'))).toBe('Reading its columns…');
    expect(text(t.querySelector('.copies'))).toBe('Reading its jobs…');
  });

  it("says when the pipeline has no trace of the table", () => {
    const { t } = render({ missing: true });
    expect(text(t.querySelector('[role="alert"]'))).toBe('orders-pg has no trace of a table public.refunds: none is configured, halted, copied or in its sink.');
  });

  it("says which parts couldn't be read", () => {
    const { t } = render({ read: { history: { at: NOW - 60_000, error: 'the server answered 503' } } });
    expect(text(t.querySelector('.notice.failing'))).toBe(
      "Couldn't be read; showing what was last read: its charts (the server answered 503), last read 1 min ago",
    );
  });

  it("draws Delta's MERGE files only for a Delta table, before its detail is read too", () => {
    const captions = (t: HTMLElement) => [...t.querySelectorAll('figure.chart figcaption')].map((c) => c.textContent?.split(' ·')[0].trim());
    let { t } = render({ sink: 'object_store' });
    expect(captions(t)).toEqual(['Changes/min, 24 h', 'Commit duration, 24 h']);
    unmount(mounted!);
    ({ t } = render({ sink: 'object_store', noDetail: true }));
    expect(captions(t)).toEqual(['Changes/min, 24 h', 'Commit duration, 24 h']);
  });

  it("takes the sink type from the table's detail over the pipeline list", () => {
    const captions = (t: HTMLElement) => [...t.querySelectorAll('figure.chart figcaption')].map((c) => c.textContent?.split(' ·')[0].trim());
    let { t } = render({ sink: 'object_store', listSink: 'delta' });
    expect(captions(t)).toEqual(['Changes/min, 24 h', 'Commit duration, 24 h']);
    unmount(mounted!);
    ({ t } = render({ sink: 'delta', listSink: 'object_store' }));
    expect(captions(t)).toEqual(['Changes/min, 24 h', 'Files rewritten / MERGE, 24 h', 'Commit duration, 24 h']);
  });

  it("offers a Kafka mirror table's copy no truncate, and says why; its words are Kafka's", async () => {
    const { t, api } = render({ sink: 'kafka', mode: 'mirror' });
    [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === 'Copy again…')!.click();
    flushSync();
    const dialog = t.querySelector('[role="dialog"]')!;
    expect(dialog.querySelector('input[type="checkbox"]')).toBeNull();
    expect(text(dialog)).toContain("An upsert topic can't be emptied, so the job doesn't truncate.");
    expect(text(dialog)).toContain("their keys' latest messages");
    expect(text(t.querySelector('.halt'))).toContain('start the table afresh in Kafka');
    dialog.querySelector<HTMLButtonElement>('button.go')!.click();
    for (let i = 0; i < 4; i++) await tick();
    expect(api.sent).toEqual([['POST', '/v1/pipelines/orders-pg/snapshots', { tables: ['public.refunds'], truncate: false }]]);
  });

  it("offers a Kafka table no truncate until the list names its pipeline: its mode isn't known", async () => {
    const { t, api } = render({ sink: 'kafka', noList: true });
    [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === 'Copy again…')!.click();
    flushSync();
    expect(t.querySelector('[role="dialog"] input[type="checkbox"]')).toBeNull();
    // Its words claim no mode: the one line is what the job does of the table, nothing of the log.
    expect(text(t.querySelector('[role="dialog"]'))).not.toMatch(/snapshot events|truncate event|latest message/);
    t.querySelector<HTMLButtonElement>('[role="dialog"] button.go')!.click();
    for (let i = 0; i < 4; i++) await tick();
    expect(api.sent[0][2]).toEqual({ tables: ['public.refunds'], truncate: false });
  });

  it("sends no truncate when the box was ticked and the list then says it is a Kafka mirror's", async () => {
    const { t, api, model } = render({ sink: 'kafka', mode: 'changelog' });
    [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === 'Copy again…')!.click();
    flushSync();
    t.querySelector<HTMLInputElement>('[role="dialog"] input[type="checkbox"]')!.click();
    flushSync();
    model.facts.pipelines[0].sink.write_mode = 'mirror';
    flushSync();
    expect(t.querySelector('[role="dialog"] input[type="checkbox"]')).toBeNull();
    t.querySelector<HTMLButtonElement>('[role="dialog"] button.go')!.click();
    for (let i = 0; i < 4; i++) await tick();
    expect(api.sent[0][2]).toEqual({ tables: ['public.refunds'], truncate: false });
  });

  it("offers a Kafka changelog table's copy its truncate once the list says so, and sends it", async () => {
    const { t, api } = render({ sink: 'kafka', mode: 'changelog' });
    [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === 'Copy again…')!.click();
    flushSync();
    const box = t.querySelector<HTMLInputElement>('[role="dialog"] input[type="checkbox"]')!;
    box.click();
    flushSync();
    t.querySelector<HTMLButtonElement>('[role="dialog"] button.go')!.click();
    for (let i = 0; i < 4; i++) await tick();
    expect(api.sent[0][2]).toEqual({ tables: ['public.refunds'], truncate: true });
  });
});
