import { flushSync, mount, unmount } from 'svelte';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Client } from '../lib/api';
import { Router } from '../lib/router.svelte';
import { NOW } from '../model/fixtures';
import { Model } from '../model/model.svelte';
import { jobFacts } from './fixtures';
import { JOBS_REREAD_MS } from './rows';
import Snapshots from './Snapshots.svelte';

let mounted: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (mounted !== undefined) unmount(mounted);
  mounted = undefined;
});

const asked: string[] = [];
const client: Client = {
  get: async <T,>(path: string) => {
    asked.push(path);
    return { jobs: jobFacts().jobs, unreadable: [] } as T;
  },
  send: async <T,>() => ({}) as T,
};

function render(over: { path?: string; read?: Partial<Model['read']>; unreadable?: boolean; ended?: boolean } = {}) {
  history.replaceState(null, '', over.path ?? '/ui/snapshots');
  const router = new Router();
  const model = new Model(client);
  model.facts = jobFacts();
  if (over.ended) model.facts.jobs = model.facts.jobs.filter((j) => j.finished_at !== null);
  if (over.unreadable) model.facts.jobsUnreadable = [{ pipeline: 'inventory', error: 'the state location: down' }];
  Object.assign(model.read, over.read ?? {});
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(Snapshots, { target, props: { model, router, now: NOW, stale: false, last: NOW } });
  flushSync();
  return { t: target, router };
}

const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();

describe('the Snapshots page', () => {
  it('shows the running jobs, the queued ones, the day a lane a pipeline, then every job', () => {
    const { t } = render();
    expect(text(t.querySelector('.running h3'))).toBe('Running now · 2 · queued 1');
    expect([...t.querySelectorAll('.running .card a.open')].map((a) => a.getAttribute('href'))).toEqual([
      '/ui/snapshots/customers~7c3a9d5e7d5e7d5e8f0a1b2cb9cf79cb',
      '/ui/snapshots/orders-pg~0192f0c47d5e7d5e8f0a1b2c3d4e5f60',
    ]);
    expect(text(t.querySelector('.running .card .lake'))).toBe('public.entries is partly copied for lake readers until it ends.');
    expect(text(t.querySelector('.queued'))).toContain("billing-mysql · invoices, waiting for the pipeline's owner to take it");
    expect([...t.querySelectorAll('.timeline .lane-name')].map((n) => n.textContent)).toEqual(['customers', 'inventory', 'orders-pg', 'billing-mysql']);
    // Drawn at its size, not stretched to the panel: its text stays the size of the other charts'.
    const svg = t.querySelector('svg.timeline')!;
    expect([svg.getAttribute('width'), svg.getAttribute('viewBox')]).toEqual(['840', '0 0 840 90']);
    expect([...t.querySelectorAll('.timeline .lane-name')].map((n) => n.parentElement?.querySelector('title')?.textContent)).toEqual([
      'customers',
      'inventory',
      'orders-pg',
      'billing-mysql',
    ]);
    expect([...t.querySelectorAll('.timeline .tick')].map((k) => k.getAttribute('text-anchor'))).toEqual(['start', 'middle', 'middle', 'middle', 'end']);
    const bar = t.querySelector('.timeline a[href="/ui/snapshots/inventory~a41c2b107d5e7d5e8f0a1b2c8996abb4"]');
    expect(bar?.querySelector('rect')?.classList.contains('red')).toBe(true);
    expect(bar?.querySelector('title')?.textContent).toBe('8996abb4 failed · asked by Oleksii');
    const rows = [...t.querySelectorAll('.jobs tbody tr')];
    expect(rows.map((r) => r.querySelector('a.open')?.textContent)).toEqual(['f130cc92', 'b9cf79cb', '3d4e5f60', '8996abb4', '34564c36', 'b1b41e71']);
    expect([...t.querySelectorAll('.chips a')].map((a) => text(a))).toEqual([
      'All 6',
      'Running 2',
      'Queued 1',
      'Failed 1',
      'Cancelled 1',
      'Completed 1',
    ]);
    expect(text(t.querySelector('.foot'))).toContain('each pipeline keeps its 100 newest ended jobs');
  });

  it("keeps the width of a column whose value ticks: a job's state, rows and time (app.css .tick)", () => {
    const { t } = render();
    const fixed = [...t.querySelectorAll('thead th')]
      .filter((h) => h.classList.contains('tick'))
      .map((h) => [text(h), h.className.replace(/\s*svelte-\S+/, '')]);
    expect(fixed).toEqual([
      ['State', 'tick w14'],
      ['Rows', 'tick w14'],
      ['Took / ETA', 'tick w12'],
    ]);
    const first = t.querySelector('tbody tr');
    expect([4, 7, 8].map((n) => first?.querySelector(`td:nth-child(${n})`)?.classList.contains('tick'))).toEqual([true, true, true]);
  });

  it('shows the view its address names, and changes the address in place', () => {
    const { t, router } = render({ path: '/ui/snapshots?show=running' });
    expect(t.querySelectorAll('.jobs tbody tr')).toHaveLength(2);
    const by = t.querySelector<HTMLSelectElement>('select[name="by"]')!;
    expect([...by.options].map((o) => o.value)).toEqual(['', 'ci-bot', 'Oleksii']);
    by.value = 'ci-bot';
    by.dispatchEvent(new Event('change', { bubbles: true }));
    flushSync();
    expect(router.path).toBe('/ui/snapshots?show=running&by=ci-bot');
    expect([...t.querySelectorAll('.jobs tbody a.open')].map((a) => a.textContent)).toEqual(['b9cf79cb']);
  });

  it('reads the jobs again every 5 s while one runs or waits, and not once none does', async () => {
    expect(JOBS_REREAD_MS).toBe(5_000);
    vi.useFakeTimers();
    try {
      asked.length = 0;
      render();
      await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
      expect(asked).toEqual(['/v1/snapshots']);
      unmount(mounted!);
      mounted = undefined;
      await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
      expect(asked).toHaveLength(1);
      render({ ended: true });
      await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
      expect(asked).toHaveLength(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it('skips its reread while the document is hidden', async () => {
    vi.useFakeTimers();
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true);
    try {
      asked.length = 0;
      render();
      await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
      expect(asked).toEqual([]);
      hidden.mockReturnValue(false);
      await vi.advanceTimersByTimeAsync(JOBS_REREAD_MS);
      expect(asked).toEqual(['/v1/snapshots']);
    } finally {
      hidden.mockRestore();
      vi.useRealTimers();
    }
  });

  it("says which pipelines' jobs couldn't be read, and which parts", () => {
    const { t } = render({ unreadable: true, read: { jobs: { at: NOW - 60_000, error: 'the server answered 503' } } });
    expect(text(t.querySelector('.unreadable'))).toBe("inventory: the state location: down. Its jobs aren't listed.");
    expect(text(t.querySelector('.notice.failing'))).toContain('the snapshot jobs (the server answered 503), last read 1 min ago');
  });
});
