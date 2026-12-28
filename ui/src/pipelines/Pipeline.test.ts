import { flushSync, mount, tick, unmount } from 'svelte';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Client } from '../lib/api';
import type { Role, Session } from '../lib/session';
import type { SinkAt } from '../model/types';
import { facts, NOW } from '../model/fixtures';
import { Model } from '../model/model.svelte';
import { detail, events, jobs, liveFigures } from './fixtures';
import { PipelinePage } from './page.svelte';
import Pipeline from './Pipeline.svelte';

// The chart's uPlot: a second a pixel, drawing its hooks once.
vi.mock('uplot', () => ({
  default: class {
    bbox = { left: 0, top: 0, width: 600, height: 180 };
    ctx = { save() {}, restore() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() {}, setLineDash() {}, lineWidth: 0, strokeStyle: '' };
    cursor = { idx: null, left: -10 };
    #opts: { hooks: { draw: ((u: unknown) => void)[] } };
    constructor(opts: never) {
      this.#opts = opts;
      this.redraw();
    }
    valToPos(v: number) {
      return v % 600;
    }
    setData() {}
    setScale() {}
    setSize() {}
    redraw() {
      for (const h of this.#opts.hooks.draw) h(this);
    }
    destroy() {}
  },
}));

let mounted: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (mounted !== undefined) unmount(mounted);
  mounted = undefined;
});

function client(): Client & { sent: unknown[][] } {
  const sent: unknown[][] = [];
  return {
    sent,
    get: async <T,>() => ({}) as T,
    send: async <T,>(method: string, path: string, body?: unknown) => {
      sent.push([method, path, body]);
      return {} as T;
    },
  };
}

const session = (role: Role): Session => ({ name: 'Oleksii', role, auth: 'basic', expires: null, signed_in: null, csrf: 't' });

async function render(
  over: { role?: Role; offline?: boolean; missing?: boolean; stale?: boolean; last?: number | null; read?: Partial<PipelinePage['read']>; cluster?: Model['read']['cluster']; api?: Client; sink?: SinkAt['type']; mode?: SinkAt['write_mode'] } = {},
) {
  const api = over.api ?? client();
  const page = new PipelinePage(api, 'orders-pg', liveFigures(), () => NOW);
  page.detail = detail(over.sink === undefined ? {} : { sink: { ...facts().pipelines[0].sink, type: over.sink, write_mode: over.mode } });
  page.jobs = jobs();
  page.events = events();
  page.missing = over.missing ?? false;
  Object.assign(page.read, over.read ?? {});
  const model = new Model(api);
  model.facts = facts();
  if (over.sink !== undefined) model.facts.pipelines[0].sink.type = over.sink;
  if (over.cluster !== undefined) model.read.cluster = over.cluster;
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(Pipeline, {
    target,
    props: { page, model, session: session(over.role ?? 'operator'), api, now: NOW, stale: over.stale ?? false, last: over.last === undefined ? NOW : over.last, offline: over.offline ?? false },
  });
  await vi.dynamicImportSettled();
  await tick();
  flushSync();
  return Object.assign(target, { page });
}

const settle = async () => {
  for (let i = 0; i < 5; i++) await tick();
  flushSync();
};

function button(t: HTMLElement, text: string): HTMLButtonElement {
  return [...t.querySelectorAll<HTMLButtonElement>('button')].find((b) => b.textContent?.trim() === text)!;
}

describe("a pipeline's page", () => {
  it("reads the cluster's leases again every 5 s while shown, and stops when it goes", async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    try {
      const asked: string[] = [];
      const api: Client = { ...client(), get: async <T,>(path: string) => (asked.push(path), {} as T) };
      await render({ api });
      expect(asked).toEqual([]);
      vi.advanceTimersByTime(5_000);
      expect(asked).toEqual(['/v1/cluster/status']);
      vi.advanceTimersByTime(10_000);
      expect(asked).toHaveLength(3);
      unmount(mounted!);
      mounted = undefined;
      vi.advanceTimersByTime(10_000);
      expect(asked).toHaveLength(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it('shows its header, tables, source, snapshot and activity', async () => {
    const t = await render();
    expect(t.querySelector('h2')?.textContent).toContain('orders-pg');
    expect(t.querySelector('h2 .chip')?.textContent).toBe('1 table halted');
    expect(t.querySelector('.where')?.textContent).toBe(
      'PostgreSQL orders → Delta lake/orders-pg · on n2 · away from owner n1 · lease epoch 2, expires in 8 s',
    );
    expect([...t.querySelectorAll('tbody tr td:first-child a')].map((a) => a.textContent)).toEqual(['public.refunds', 'public.orders']);
    expect(t.textContent).toContain('da_orders · 14 tables');
    expect(t.textContent).toContain('61% · 2.6 M of ~4.2 M rows · ETA 7m 0s · 41 k rows/s');
    expect(t.querySelectorAll('.activity li')).toHaveLength(7);
  });

  it('offers an operator the actions its state takes, and a viewer none', async () => {
    let t = await render();
    expect([...t.querySelectorAll('.actions button')].map((b) => b.textContent?.trim())).toEqual([
      'Flush',
      'Pause',
      'Restart',
      'Stop',
      'Snapshot…',
    ]);
    unmount(mounted!);
    t = await render({ role: 'viewer' });
    expect(t.querySelector('.actions')).toBeNull();
  });

  it('says what a restart does to it, and sends the note', async () => {
    const api = client();
    const t = await render({ api });
    button(t, 'Restart').click();
    flushSync();
    const dialog = t.querySelector('[role="dialog"]')!;
    expect(dialog.textContent).toContain('orders-pg stops on n2,');
    expect(dialog.textContent).toContain('Its running snapshot 3d4e5f60 carries on from its last chunk.');
    expect(dialog.textContent).toContain('Recorded as: restarted by Oleksii (operator)');
    const area = dialog.querySelector('textarea')!;
    area.value = 'apply sink.prefix';
    area.dispatchEvent(new Event('input'));
    dialog.querySelector<HTMLButtonElement>('.go')!.click();
    await settle();
    expect(api.sent).toEqual([['POST', '/v1/pipelines/orders-pg/restart', { note: 'apply sink.prefix' }]]);
    expect(t.querySelector('[role="dialog"]')).toBeNull();
  });

  it('starts a snapshot job of the tables chosen, truncating them when asked', async () => {
    const api = client();
    const t = await render({ api });
    button(t, 'Snapshot…').click();
    flushSync();
    const dialog = t.querySelector('[role="dialog"]')!;
    expect(dialog.querySelector<HTMLButtonElement>('.go')!.disabled).toBe(true);
    expect(dialog.textContent).toContain('Choose the tables to copy.');
    const boxes = dialog.querySelectorAll<HTMLInputElement>('input[type="checkbox"]');
    boxes[0].click();
    boxes[boxes.length - 1].click();
    flushSync();
    expect(dialog.textContent).toContain('Truncate empties each table first');
    dialog.querySelector<HTMLButtonElement>('.go')!.click();
    await settle();
    expect(api.sent).toEqual([['POST', '/v1/pipelines/orders-pg/snapshots', { tables: ['public.refunds'], truncate: true }]]);
  });

  it('opens the snapshot dialog with nothing chosen, whatever a cancelled one had', async () => {
    const t = await render();
    button(t, 'Snapshot…').click();
    flushSync();
    let dialog = t.querySelector('[role="dialog"]')!;
    dialog.querySelectorAll<HTMLInputElement>('input[type="checkbox"]').forEach((b) => b.click());
    flushSync();
    expect(dialog.textContent).toContain('Truncate empties each table first');
    button(t, 'Cancel').click();
    flushSync();
    button(t, 'Snapshot…').click();
    flushSync();
    dialog = t.querySelector('[role="dialog"]')!;
    expect([...dialog.querySelectorAll<HTMLInputElement>('input[type="checkbox"]')].map((b) => b.checked)).toEqual([false, false, false]);
    expect(dialog.textContent).toContain('Choose the tables to copy.');
  });

  it("highlights an event on the chart while its activity line is hovered", async () => {
    const t = await render();
    const takeover = t.querySelectorAll('.activity li')[0];
    takeover.dispatchEvent(new MouseEvent('mouseenter'));
    flushSync();
    expect(t.querySelector('.label.on')?.textContent).toBe('failover');
    expect(takeover.classList.contains('on')).toBe(true);
  });

  it('keeps its actions from being taken while offline', async () => {
    const t = await render({ offline: true });
    expect(button(t, 'Restart').disabled).toBe(true);
  });

  it("says when its source's detail isn't read yet, apart from when no worker runs it", async () => {
    const api = client();
    const page = new PipelinePage(api, 'orders-pg', { ...liveFigures(), source: { detail: null, read_at: null } }, () => NOW);
    const model = new Model(api);
    model.facts = facts();
    const target = document.createElement('div');
    document.body.replaceChildren(target);
    mounted = mount(Pipeline, {
      target,
      props: { page, model, session: session('operator'), api, now: NOW, stale: false, last: NOW, offline: false },
    });
    flushSync();
    expect(target.querySelector('aside')?.textContent).toContain("Not read yet: the node that runs it reads the source's detail at each heartbeat");
    page.figures = { ...liveFigures(), source: null, worker: null };
    flushSync();
    expect(target.querySelector('aside')?.textContent).toContain('No worker runs it now');
  });

  it("links the error's halt code to the reference, and shows nothing without one", async () => {
    const t = await render();
    expect(t.querySelector('.code')).toBeNull();
    t.page.detail = detail({ error: 'WAL_SOURCE_CHANGED: the checkpoint moved', code: 'WAL_SOURCE_CHANGED' });
    await settle();
    const a = t.querySelector<HTMLAnchorElement>('.code a')!;
    expect(t.querySelector('.code')?.textContent?.trim()).toBe('See WAL_SOURCE_CHANGED in the halt codes.');
    expect(a.href).toBe('https://alex-karpenko.github.io/data-avalanche/reference/halt-codes/#wal_source_changed');
    expect(a.target).toBe('_blank');
    t.page.detail = detail({ error: 'the sink is gone', code: null });
    await settle();
    expect(t.querySelector('.code')).toBeNull();
  });

  it('says why it retries, under its header, and nothing once it no longer does', async () => {
    const t = await render();
    expect(t.querySelector('.retrying')).toBeNull();
    t.page.figures = { ...liveFigures(), actual: 'starting', worker: { lag_seconds: null, degraded: 'transient sink failure: Topic authorization failed' } };
    await settle();
    expect(t.querySelector('.retrying')?.textContent).toBe('Retrying: transient sink failure: Topic authorization failed');
    expect(t.querySelector('.retrying')?.getAttribute('role')).toBe('status');
    t.page.figures = liveFigures();
    await settle();
    expect(t.querySelector('.retrying')).toBeNull();
    // In error, the text its last status kept is no retry.
    t.page.figures = { ...liveFigures(), actual: 'error', worker: { lag_seconds: null, degraded: 'transient sink failure: Topic authorization failed' } };
    await settle();
    expect(t.querySelector('.retrying')).toBeNull();
  });

  it('says when the generation has no such pipeline', async () => {
    const t = await render({ missing: true });
    expect(t.querySelector('[role="alert"]')?.textContent).toBe('There is no pipeline orders-pg in the generation this node runs.');
  });

  it('says how old a part that failed to read is: its last read, which the page keeps', async () => {
    const t = await render({ read: { jobs: { at: NOW - 20 * 60_000, error: 'HTTP 503' } } });
    expect(t.querySelector('.notice.failing')?.textContent).toBe(
      "Couldn't be read; showing what was last read: its snapshot jobs (HTTP 503), last read 20 min ago",
    );
  });

  it("says when the cluster's leases couldn't be read, and counts its lease down no more", async () => {
    const t = await render({ cluster: { at: NOW - 30_000, error: 'HTTP 503' } });
    expect(t.querySelector('.notice.failing')?.textContent).toBe(
      "Couldn't be read; showing what was last read: the cluster (HTTP 503), last read 30 s ago",
    );
    expect(t.querySelector('.where')?.textContent).toContain('lease epoch 2');
    expect(t.querySelector('.where')?.textContent).not.toMatch(/expire/);
  });

  it('says a part that failed and was never read is never read', async () => {
    const t = await render({ read: { events: { at: null, error: 'HTTP 503' } } });
    expect(t.querySelector('.notice.failing')?.textContent).toContain('its activity (HTTP 503), never read');
  });

  it('says when no live update came at all, instead of an age since the epoch', async () => {
    const t = await render({ stale: true, last: null });
    expect(t.querySelector('.notice')?.textContent).toBe('Not current: no live update yet');
  });

  it('dims every panel while the stream is stale, the snapshot and the activity too', async () => {
    const t = await render({ stale: true });
    const panel = (title: string) => [...t.querySelectorAll('section')].find((s) => s.querySelector('h3')?.textContent?.startsWith(title));
    for (const title of ['Tables', 'Source', 'Snapshot', 'Activity']) {
      expect(panel(title)?.classList.contains('stale'), title).toBe(true);
    }
  });

  it("shows how old the source's read is, under its lines", async () => {
    const t = await render();
    expect(t.querySelector('aside')?.textContent).toContain('read 4 s ago');
  });

  it("shows another sink's tables by their version, without Delta's MERGE files", async () => {
    const heads = (t: HTMLElement) => [...t.querySelectorAll('.cols table thead th')].map((h) => h.textContent);
    let t = await render();
    expect(heads(t)).toEqual(['Table', 'State', 'Changes/min', 'Last commit', 'Delta v', 'Files / MERGE', 'Schema']);
    unmount(mounted!);
    t = await render({ sink: 'object_store' });
    expect(heads(t)).toEqual(['Table', 'State', 'Changes/min', 'Last commit', 'Sequence', 'Schema']);
    expect([...t.querySelectorAll('.cols table tbody tr')].map((r) => r.querySelectorAll('td').length)).toEqual([6, 6]);
  });

  it("shows a Sink panel from the sink's facts, and each table's folder", async () => {
    const t = await render({ sink: 'object_store', mode: 'changelog' });
    expect([...t.querySelectorAll('aside h3')].map((h) => h.textContent)).toEqual(['Source · PostgreSQL', 'Snapshot']);
    unmount(mounted!);
    const api = client();
    const page = new PipelinePage(api, 'orders-pg', liveFigures(), () => NOW);
    page.detail = detail({
      sink: {
        type: 'object_store',
        write_mode: 'changelog',
        bucket: 'lake',
        prefix: 'orders-pg',
        detail: { state: 's3://lake/orders-pg/.pipeline-state/', location: 's3://lake/orders-pg/', encoding: 'parquet', compression: 'zstd', layout: 'L', marker: 'M' },
      },
    });
    const model = new Model(api);
    model.facts = facts();
    const target = document.createElement('div');
    document.body.replaceChildren(target);
    mounted = mount(Pipeline, { target, props: { page, model, session: session('viewer'), api, now: NOW, stale: false, last: NOW, offline: false } });
    await tick();
    flushSync();
    expect([...target.querySelectorAll('aside h3')].map((h) => h.textContent)).toEqual(['Source · PostgreSQL', 'Sink · Object store', 'Snapshot']);
    const panel = [...target.querySelectorAll('aside section')][1];
    expect([...panel.querySelectorAll('dt')].map((d) => d.textContent)).toEqual(['Location', 'Write mode', 'Files', 'Layout', 'Marker', 'State']);
    expect([...target.querySelectorAll('.cols table thead th')].map((h) => h.textContent)).toContain('Folder');
    expect([...target.querySelectorAll('.cols table tbody tr')][0].textContent).toContain('public/refunds');
  });

  it("says no worker runs the sink only once its figures say so, not before they're read", async () => {
    const api = client();
    const page = new PipelinePage(api, 'orders-pg', null, () => NOW);
    page.detail = detail({
      sink: { type: 'object_store', write_mode: 'changelog', bucket: 'lake', prefix: 'orders-pg', detail: { state: 's3://s/', location: 's3://lake/orders-pg/' } },
    });
    const model = new Model(api);
    model.facts = facts();
    const target = document.createElement('div');
    document.body.replaceChildren(target);
    mounted = mount(Pipeline, { target, props: { page, model, session: session('viewer'), api, now: NOW, stale: false, last: NOW, offline: false } });
    await tick();
    flushSync();
    const sinkPanel = () => [...target.querySelectorAll('aside section')].find((s) => s.querySelector('h3')?.textContent?.startsWith('Sink'));
    expect(sinkPanel()?.textContent).not.toContain('No worker runs it now');
    // The Source panel too: before the first read it says nothing misleading.
    expect(target.querySelector('aside')?.textContent).not.toContain('No worker runs it now');
    expect(target.querySelector('aside')?.textContent).toContain('Not read yet');
    page.figures = { ...liveFigures(), source: null, worker: null };
    flushSync();
    expect(target.querySelector('aside')?.textContent).toContain("No worker runs it now: the source's detail");
    expect(sinkPanel()?.textContent).toContain("No worker runs it now: the sink's own figures come from the node that runs it.");
  });

  it("offers a Kafka mirror's snapshot no truncate, saying why; a changelog's says what its truncate appends", async () => {
    const api = client();
    let t = await render({ api, sink: 'kafka', mode: 'mirror' });
    button(t, 'Snapshot…').click();
    flushSync();
    let dialog = t.querySelector('[role="dialog"]')!;
    const boxes = dialog.querySelectorAll<HTMLInputElement>('input[type="checkbox"]');
    expect(boxes).toHaveLength(2);
    expect(dialog.textContent).toContain("An upsert topic can't be emptied, so the job doesn't truncate.");
    boxes[0].click();
    flushSync();
    dialog.querySelector<HTMLButtonElement>('.go')!.click();
    await settle();
    expect(api.sent).toEqual([['POST', '/v1/pipelines/orders-pg/snapshots', { tables: ['public.refunds'], truncate: false }]]);
    unmount(mounted!);
    t = await render({ sink: 'kafka', mode: 'changelog' });
    button(t, 'Snapshot…').click();
    flushSync();
    dialog = t.querySelector('[role="dialog"]')!;
    const all = dialog.querySelectorAll<HTMLInputElement>('input[type="checkbox"]');
    all[all.length - 1].click();
    flushSync();
    expect(dialog.textContent).toContain('Truncate first writes a truncate event (op t)');
  });

  it("sends no truncate when the box was ticked and the pipeline then turns out a Kafka mirror", async () => {
    const api = client();
    const t = await render({ api, sink: 'kafka', mode: 'changelog' });
    button(t, 'Snapshot…').click();
    flushSync();
    const dialog = t.querySelector('[role="dialog"]')!;
    const all = dialog.querySelectorAll<HTMLInputElement>('input[type="checkbox"]');
    all[all.length - 1].click();
    flushSync();
    t.page.detail!.sink.write_mode = 'mirror';
    flushSync();
    expect(dialog.querySelectorAll('input[type="checkbox"]').length).toBeLessThan(all.length);
    dialog.querySelectorAll<HTMLInputElement>('input[type="checkbox"]')[0].click();
    flushSync();
    dialog.querySelector<HTMLButtonElement>('.go')!.click();
    await settle();
    expect(api.sent[0][2]).toEqual({ tables: ['public.refunds'], truncate: false });
  });
});
