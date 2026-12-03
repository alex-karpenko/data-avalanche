import { flushSync, mount, unmount } from 'svelte';
import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest';
import type { Client } from '../lib/api';
import { Router } from '../lib/router.svelte';
import { event, facts, iso, NOW } from '../model/fixtures';
import { Model } from '../model/model.svelte';
import Events from './Events.svelte';
import { timeline } from './fixtures';
import { EventsPage } from './page.svelte';

let mounted: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (mounted !== undefined) unmount(mounted);
  mounted = undefined;
});

const client: Client = {
  get: async <T,>() => ({ events: [] }) as T,
  send: async <T,>() => ({}) as T,
};

function render(over: { path?: string; capped?: boolean; error?: string; complete?: boolean; api?: Client; empty?: boolean } = {}) {
  history.replaceState(null, '', over.path ?? '/ui/events');
  const router = new Router();
  const model = new Model(client);
  model.facts = facts();
  const page = new EventsPage(client, () => NOW);
  page.events = over.empty ? [] : timeline();
  page.read = { at: NOW, error: over.error ?? null };
  page.capped = over.capped ?? false;
  page.complete = over.complete ?? true;
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(Events, { target, props: { page, model, api: over.api ?? client, router, now: NOW, stale: false, last: NOW } });
  flushSync();
  return { t: target, router, page };
}

const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
const rows = (t: HTMLElement) => [...t.querySelectorAll('button.row')].map((r) => text(r.querySelector('.text')));

describe('the Events page', () => {
  it('lists the range by day, each event with its tag, who did it and how it ended, the chips counting', () => {
    const { t } = render();
    expect([...t.querySelectorAll('.events h3')].map(text)).toEqual(
      [...new Set(timeline().map((e) => (new Date(Date.parse(e.at)).toDateString() === new Date(NOW).toDateString() ? 'Today' : 'Yesterday')))],
    );
    const first = t.querySelector('button.row')!;
    expect(text(first.querySelector('.chip'))).toBe('action · snapshot');
    expect(first.querySelector('.chip')!.classList.contains('blue')).toBe(true);
    expect(text(first.querySelector('.actor'))).toBe('Oleksii (operator)');
    expect(text(first.querySelector('.outcome'))).toBe('accepted');
    expect([...t.querySelectorAll('.chips a')].map(text)).toEqual([
      'Everything 8',
      'Problems 5',
      "People's actions 4",
      'Cluster 2',
      'Config 1',
      'Snapshots 3',
      'Schema 1',
    ]);
    expect(t.querySelectorAll('svg.histogram g')).toHaveLength(97);
    // Drawn at its size, not stretched to the panel; no label runs past its right edge.
    const svg = t.querySelector('svg.histogram')!;
    expect([svg.getAttribute('width'), svg.getAttribute('viewBox')]).toEqual(['720', '0 0 720 64']);
    const ticks = [...svg.querySelectorAll('text.tick')];
    expect(ticks.length).toBeGreaterThan(0);
    expect(ticks.every((k) => Number(k.getAttribute('x')) + (k.textContent ?? '').length * 6 <= 720)).toBe(true);
  });

  it('keeps its chip, filters and range in the address, changed in place', () => {
    const { t, router } = render({ path: '/ui/events?show=problems' });
    expect(rows(t)).toHaveLength(5);
    (t.querySelector('.chips a') as HTMLAnchorElement).click();
    expect(router.path).toBe('/ui/events');
    const actor = t.querySelector<HTMLSelectElement>('select[name="actor"]')!;
    expect([...actor.options].map((o) => o.value)).toEqual(['', 'ci-bot', 'Oleksii']);
    actor.value = 'ci-bot';
    actor.dispatchEvent(new Event('change', { bubbles: true }));
    expect(router.path).toBe('/ui/events?actor=ci-bot');
    (t.querySelector('.ranges a') as HTMLAnchorElement).click();
    expect(router.path).toBe('/ui/events?since=1h&actor=ci-bot');
    // An actor the events read don't name stays chosen, not blank.
    const { t: other } = render({ path: '/ui/events?actor=nobody' });
    expect(other.querySelector<HTMLSelectElement>('select[name="actor"]')!.value).toBe('nobody');
  });

  it('narrows the list to a drag across the histogram, and says so until it is cleared', () => {
    const { t, router } = render();
    const svg = t.querySelector('svg.histogram') as SVGSVGElement;
    svg.getBoundingClientRect = () => ({ left: 0, width: 970, top: 0, height: 64, right: 970, bottom: 64, x: 0, y: 0, toJSON: () => ({}) });
    const at = (x: number) => new PointerEvent('pointerdown', { clientX: x, button: 0, pointerId: 1, bubbles: true });
    svg.dispatchEvent(at(940));
    svg.dispatchEvent(new PointerEvent('pointermove', { clientX: 960, pointerId: 1, bubbles: true }));
    svg.dispatchEvent(new PointerEvent('pointerup', { clientX: 960, pointerId: 1, bubbles: true }));
    flushSync();
    expect(router.query.get('from')).not.toBeNull();
    expect(rows(t).length).toBeLessThan(8);
    const clear = [...t.querySelectorAll('button')].find((b) => text(b) === 'Show the whole range')!;
    clear.click();
    flushSync();
    expect(router.path).toBe('/ui/events');
    // A click isn't a drag.
    svg.dispatchEvent(at(500));
    svg.dispatchEvent(new PointerEvent('pointerup', { clientX: 501, pointerId: 1, bubbles: true }));
    expect(router.path).toBe('/ui/events');
  });

  it('opens an event: what was recorded of it, its objects and the events around it', () => {
    const { t, router } = render();
    const takeover = [...t.querySelectorAll('button.row')][1] as HTMLButtonElement;
    takeover.click();
    flushSync();
    expect(router.path).toBe('/ui/events?event=e2');
    expect(takeover.getAttribute('aria-expanded')).toBe('true');
    const detail = t.querySelector('.detail')!;
    expect([...detail.querySelectorAll('dt')].map(text)).toEqual(['Why', 'Lease', 'Recorded by']);
    expect([...detail.querySelectorAll('p a')].map((a) => a.getAttribute('href'))).toEqual(['/ui/pipelines/orders-pg']);
    const around = detail.querySelector('.related button') as HTMLButtonElement;
    expect(text(around)).toContain('public.refunds in orders-pg');
    around.click();
    flushSync();
    expect(router.path).toBe('/ui/events?event=e4');
  });

  it('holds new events above the list until asked, and says where a capped read stopped', () => {
    const { t, page } = render({ capped: true });
    page.fresh = [event({ key: 'new', kind: 'member.alive', at: iso(NOW) })];
    flushSync();
    const fresh = t.querySelector('button.fresh') as HTMLButtonElement;
    expect(text(fresh)).toBe('↑ 1 new event');
    expect(rows(t)).toHaveLength(8);
    fresh.click();
    flushSync();
    expect(rows(t)).toHaveLength(9);
    expect(t.querySelector('button.fresh')).toBeNull();
    expect(text(t.querySelector('.events .notice'))).toContain('Showing the newest 5,000 events of the range, back to');
  });

  it("says why the events couldn't be read, and how long they are kept", () => {
    const { t } = render({ error: 'HTTP 503' });
    expect(text(t.querySelector('.notice.failing'))).toBe(
      "Couldn't be read; showing what was last read: the events (HTTP 503), last read 0 s ago",
    );
    expect(text(t.querySelector('.foot'))).toContain('Kept 30d 0h (globals.console.events.retention).');
  });

  it('exports what it lists as a file, CSV or JSON, named for its span', async () => {
    const files: { name: string; blob: Blob }[] = [];
    let blob: Blob | null = null;
    // jsdom has no object URLs: the page's are stood in for, and taken away after.
    Object.assign(URL, { createObjectURL: (b: Blob) => ((blob = b), 'blob:events'), revokeObjectURL: () => {} });
    onTestFinished(() => {
      Reflect.deleteProperty(URL, 'createObjectURL');
      Reflect.deleteProperty(URL, 'revokeObjectURL');
    });
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
      files.push({ name: this.download, blob: blob! });
    });
    const { t } = render({ path: '/ui/events?show=problems' });
    [...t.querySelectorAll('button')].find((b) => text(b) === 'Export CSV')!.click();
    await vi.waitFor(() => expect(files).toHaveLength(1));
    flushSync();
    expect(files[0].name).toBe('events-20261124T1402Z-20261125T1402Z.csv');
    expect(files[0].blob.type).toBe('text/csv;charset=utf-8');
    expect((await files[0].blob.text()).trim().split('\r\n')).toHaveLength(6);
    expect(text(t.querySelector('.exported'))).toBe('Exported 5 events.');
    [...t.querySelectorAll('button')].find((b) => text(b) === 'Export JSON')!.click();
    await vi.waitFor(() => expect(files).toHaveLength(2));
    expect(JSON.parse(await files[1].blob.text())).toHaveLength(5);
    click.mockRestore();
  });

  describe('the export', () => {
    function stub() {
      const files: { name: string; blob: Blob }[] = [];
      let blob: Blob | null = null;
      Object.assign(URL, { createObjectURL: (b: Blob) => ((blob = b), 'blob:events'), revokeObjectURL: () => {} });
      onTestFinished(() => {
        Reflect.deleteProperty(URL, 'createObjectURL');
        Reflect.deleteProperty(URL, 'revokeObjectURL');
      });
      const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
        files.push({ name: this.download, blob: blob! });
      });
      onTestFinished(() => click.mockRestore());
      return files;
    }
    const csv = (t: HTMLElement) => [...t.querySelectorAll('button')].find((b) => text(b) === 'Export CSV')!;
    const range = [event({ key: 'r1', kind: 'member.alive', at: iso(NOW - 1000) }), event({ key: 'r2', kind: 'member.alive', at: iso(NOW - 2000) })];

    it('reads the range in full when the page is still reading it', async () => {
      const files = stub();
      const asked: string[] = [];
      const api: Client = { ...client, get: async <T,>(path: string) => (asked.push(path), { events: range, next: null } as T) };
      const { t } = render({ complete: false, api });
      csv(t).click();
      await vi.waitFor(() => expect(files).toHaveLength(1));
      flushSync();
      expect(asked).toHaveLength(1);
      expect(text(t.querySelector('.exported'))).toBe('Exported 2 events.');
    });

    it('reads the range in full when a later page of the page failed', async () => {
      const files = stub();
      const asked: string[] = [];
      const api: Client = { ...client, get: async <T,>(path: string) => (asked.push(path), { events: range, next: null } as T) };
      const { t } = render({ complete: false, error: 'HTTP 503', api });
      csv(t).click();
      await vi.waitFor(() => expect(files).toHaveLength(1));
      expect(asked).toHaveLength(1);
    });

    it('writes what a complete read holds without a second read', async () => {
      const files = stub();
      const asked: string[] = [];
      const api: Client = { ...client, get: async <T,>(path: string) => (asked.push(path), { events: [] } as T) };
      const { t } = render({ api });
      csv(t).click();
      await vi.waitFor(() => expect(files).toHaveLength(1));
      expect(asked).toEqual([]);
    });

    it('names the file for the span its content was read over, though the range moves meanwhile', async () => {
      const files = stub();
      let release: () => void = () => {};
      const gate = new Promise<void>((r) => (release = r));
      const api: Client = { ...client, get: async <T,>() => (await gate, { events: range, next: null } as T) };
      const { t, router } = render({ complete: false, api });
      csv(t).click();
      router.replace('/ui/events?since=7d');
      flushSync();
      release();
      await vi.waitFor(() => expect(files).toHaveLength(1));
      expect(files[0].name).toBe('events-20261124T1402Z-20261125T1402Z.csv');
    });
  });

  it("doesn't say no event matches beside a read that failed", () => {
    const { t } = render({ empty: true, error: 'HTTP 503' });
    expect(text(t.querySelector('.events'))).toContain("The events couldn't be read.");
    expect(text(t.querySelector('.events'))).not.toContain('No event in this range matches');
    const { t: ok } = render({ empty: true });
    expect(text(ok.querySelector('.events'))).toContain('No event in this range matches.');
  });
});
