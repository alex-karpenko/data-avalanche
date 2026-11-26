import { flushSync, mount, tick, unmount } from 'svelte';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Client } from '../lib/api';
import { NOW } from '../model/fixtures';
import { Model } from '../model/model.svelte';
import { jobEvents, jobFacts, jobs } from './fixtures';
import Job from './Job.svelte';
import { JobPage } from './page.svelte';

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
  vi.unstubAllGlobals();
});

const client: Client = { get: async <T,>() => ({}) as T, send: async <T,>() => ({}) as T };

function render(over: { missing?: boolean; read?: Partial<JobPage['read']> } = {}) {
  const model = new Model(client);
  model.facts = jobFacts();
  const page = new JobPage(client, jobs()[1].job_id, over.missing ? null : jobs()[1]);
  page.missing = over.missing ?? false;
  page.events = jobEvents();
  Object.assign(page.read, over.read ?? {});
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(Job, { target, props: { page, model, now: NOW, stale: false, last: NOW } });
  flushSync();
  return target;
}

const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();

describe("a job's page", () => {
  it('shows its header, its tables, its effect on the pipeline, its parameters and what was recorded', () => {
    const t = render();
    expect(text(t.querySelector('h2'))).toBe('Job 7c3a9d5e running 41%');
    expect(text(t.querySelector('.where'))).toContain('customers on n1 · started');
    expect(t.querySelector('.where a[href="/ui/pipelines/customers"]')).not.toBeNull();
    expect([...t.querySelectorAll('.tables tbody a')].map((a) => a.getAttribute('href'))).toEqual([
      '/ui/tables/customers/public.accounts',
      '/ui/tables/customers/public.entries',
      '/ui/tables/customers/public.balances',
    ]);
    expect(text(t.querySelector('.tables tbody tr:nth-child(2) td.orange'))).toBe('partly copied');
    expect([...t.querySelectorAll('figure.chart figcaption')].map((c) => c.textContent?.split(' ·')[0].trim())).toEqual([
      'Rows/s copied',
      'customers lag (target 60 s)',
    ]);
    expect([...t.querySelectorAll('.parameters dt')].map((d) => d.textContent)).toEqual(['Tables', 'Truncate', 'Asked by', 'Full id']);
    expect(text(t.querySelector('.events'))).toContain('started job 7c3a9d5e on customers');
  });

  it('copies its full id', async () => {
    const writeText = vi.fn(async () => {});
    vi.stubGlobal('navigator', { clipboard: { writeText } });
    const t = render();
    t.querySelector<HTMLButtonElement>('.parameters button.copy')!.click();
    await vi.waitFor(() => expect(writeText).toHaveBeenCalled());
    await tick();
    expect(writeText).toHaveBeenCalledWith(jobs()[1].job_id);
    expect(text(t.querySelector('.parameters button.copy'))).toBe('copied');
  });

  it("says when it couldn't copy the id: a clipboard that refuses, or none", async () => {
    const writeText = vi.fn(async () => {
      throw new Error('denied');
    });
    vi.stubGlobal('navigator', { clipboard: { writeText } });
    const t = render();
    t.querySelector<HTMLButtonElement>('.parameters button.copy')!.click();
    await vi.waitFor(() => expect(text(t.querySelector('.parameters button.copy'))).toBe("couldn't copy: select the id"));
    expect(writeText).toHaveBeenCalledWith(jobs()[1].job_id);
  });

  it('says when there is no clipboard to copy the id to', async () => {
    vi.stubGlobal('navigator', {});
    const t = render();
    t.querySelector<HTMLButtonElement>('.parameters button.copy')!.click();
    await vi.waitFor(() => expect(text(t.querySelector('.parameters button.copy'))).toBe("couldn't copy: select the id"));
  });

  it('says so when a copy fails after one that worked', async () => {
    const writeText = vi.fn().mockResolvedValueOnce(undefined).mockRejectedValueOnce(new Error('denied'));
    vi.stubGlobal('navigator', { clipboard: { writeText } });
    const t = render();
    t.querySelector<HTMLButtonElement>('.parameters button.copy')!.click();
    await vi.waitFor(() => expect(text(t.querySelector('.parameters button.copy'))).toBe('copied'));
    t.querySelector<HTMLButtonElement>('.parameters button.copy')!.click();
    await vi.waitFor(() => expect(text(t.querySelector('.parameters button.copy'))).toBe("couldn't copy: select the id"));
    expect(writeText).toHaveBeenCalledTimes(2);
  });

  it('says when no pipeline of the generation has the job', () => {
    expect(text(render({ missing: true }).querySelector('[role="alert"]'))).toBe(
      'There is no job customers~7c3a9d5e7d5e7d5e8f0a1b2c3d4e5f60: its pipeline is gone, or keeps its 100 newest ended jobs only.',
    );
  });

  it("says which parts couldn't be read", () => {
    const t = render({ read: { history: { at: null, error: 'the server answered 503' } } });
    expect(text(t.querySelector('.notice.failing'))).toBe(
      "Couldn't be read; showing what was last read: its effect on the pipeline (the server answered 503), never read",
    );
  });
});
