import { flushSync, mount, tick, unmount } from 'svelte';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { HttpError, type Client } from '../lib/api';
import { Router } from '../lib/router.svelte';
import type { Role, Session } from '../lib/session';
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

function client(fail: HttpError | null = null): Client & { sent: unknown[][] } {
  const sent: unknown[][] = [];
  return {
    sent,
    // The page reads the job again after a cancel: it is being cancelled now.
    get: async <T,>(path: string) =>
      (path.startsWith('/v1/snapshots/')
        ? { ...jobs().find((j) => path.endsWith(encodeURIComponent(j.job_id)))!, status: 'cancelling' }
        : {}) as T,
    send: async <T,>(method: string, path: string, body?: unknown) => {
      sent.push([method, path, body]);
      if (fail !== null) throw fail;
      return (path.endsWith('/retry') ? { job_id: 'customers~4d5e6f707d5e', status: 'queued' } : { status: 'cancelling' }) as T;
    },
  };
}

const session = (role: Role): Session => ({ name: 'Oleksii', role, auth: 'basic', expires: null, signed_in: null, csrf: 't' });

function render(
  over: { missing?: boolean; read?: Partial<JobPage['read']>; job?: number; role?: Role; offline?: boolean; fail?: HttpError; retriedTwice?: boolean; kafka?: 'mirror' | 'changelog'; truncating?: boolean } = {},
) {
  history.replaceState(null, '', '/ui/snapshots/x');
  const router = new Router();
  const api = client(over.fail ?? null);
  const model = new Model(api);
  model.facts = jobFacts();
  const job = { ...jobs()[over.job ?? 1], ...(over.truncating === undefined ? {} : { truncate: over.truncating }) };
  if (over.kafka !== undefined) {
    const sink = model.facts.pipelines.find((p) => p.id === job.pipeline)!.sink;
    sink.type = 'kafka';
    sink.write_mode = over.kafka;
  }
  if (over.retriedTwice) {
    // Two ids can still share their last 8 characters, the uuid's random part, rarely.
    for (const tail of ['1', '2']) {
      model.facts.jobs.push({ ...job, job_id: `customers~aaaaaaaa${tail}d5e7d5e8f0a1b2c3d4e5f60`, retry_of: job.job_id });
    }
  }
  const page = new JobPage(api, job.job_id, over.missing ? null : job);
  page.missing = over.missing ?? false;
  page.events = jobEvents();
  Object.assign(page.read, over.read ?? {});
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(Job, {
    target,
    props: { page, model, session: session(over.role ?? 'operator'), api, router, now: NOW, stale: false, last: NOW, offline: over.offline ?? false },
  });
  flushSync();
  return Object.assign(target, { api, router });
}

const button = (t: HTMLElement, label: string) => [...t.querySelectorAll('button')].find((b) => b.textContent?.trim() === label);

const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();

describe("a job's page", () => {
  it('lists two retries whose short ids are the same, each with its own link', () => {
    const t = render({ retriedTwice: true });
    const retried = [...t.querySelectorAll('.parameters dd a')].filter((a) => a.textContent === '3d4e5f60');
    expect(retried.map((a) => a.getAttribute('href'))).toEqual([
      '/ui/snapshots/customers~aaaaaaaa1d5e7d5e8f0a1b2c3d4e5f60',
      '/ui/snapshots/customers~aaaaaaaa2d5e7d5e8f0a1b2c3d4e5f60',
    ]);
  });

  it('shows its header, its tables, its effect on the pipeline, its parameters and what was recorded', () => {
    const t = render();
    expect(text(t.querySelector('h2'))).toBe('Job b9cf79cb running 41%');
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
    expect(text(t.querySelector('.events'))).toContain('started job b9cf79cb on customers');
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

  it('cancels a running job through its dialog, recorded with its note', async () => {
    const t = render();
    expect(button(t, 'Retry…')).toBeUndefined();
    button(t, 'Cancel…')!.click();
    flushSync();
    const dialog = t.querySelector('[role="dialog"]')!;
    expect(text(dialog.querySelector('h3'))).toBe('Cancel job b9cf79cb on customers?');
    expect(text(dialog)).toContain('public.entries halts (COPY_CANCELLED)');
    expect(text(dialog)).toContain('Recorded as: cancelled by Oleksii (operator)');
    expect(dialog.querySelector('button.go')?.classList.contains('destructive')).toBe(true);
    const note = dialog.querySelector('textarea')!;
    note.value = 'ledger DB maintenance window';
    note.dispatchEvent(new Event('input', { bubbles: true }));
    dialog.querySelector<HTMLButtonElement>('button.go')!.click();
    await vi.waitFor(() => expect(t.querySelector('[role="dialog"]')).toBeNull());
    expect(t.api.sent).toEqual([['POST', `/v1/snapshots/${jobs()[1].job_id}/cancel`, { note: 'ledger DB maintenance window' }]]);
  });

  it('retries an ended job through its dialog, the tables not copied by default, and opens the new one', async () => {
    const t = render({ job: 4 });
    expect(button(t, 'Cancel…')).toBeUndefined();
    button(t, 'Retry…')!.click();
    flushSync();
    const dialog = t.querySelector('[role="dialog"]')!;
    expect(text(dialog.querySelector('h3'))).toBe('Retry job 34564c36 on customers?');
    expect([...dialog.querySelectorAll<HTMLInputElement>('input[name="tables"]')].map((r) => [r.value, r.checked])).toEqual([
      ['not_copied', true],
      ['all', false],
    ]);
    dialog.querySelector<HTMLInputElement>('input[name="truncate"]')!.click();
    flushSync();
    expect(text(dialog)).toContain('Truncate empties each table first');
    dialog.querySelector<HTMLButtonElement>('button.go')!.click();
    await vi.waitFor(() => expect(t.router.path).toBe('/ui/snapshots/customers~4d5e6f707d5e'));
    expect(t.api.sent).toEqual([['POST', `/v1/snapshots/${jobs()[4].job_id}/retry`, { tables: 'not_copied', truncate: true }]]);
  });

  it("retries a Kafka mirror's recorded truncating job without truncate: no box, and says why", async () => {
    const t = render({ job: 4, kafka: 'mirror', truncating: true });
    button(t, 'Retry…')!.click();
    flushSync();
    const dialog = t.querySelector('[role="dialog"]')!;
    expect(dialog.querySelector('input[name="truncate"]')).toBeNull();
    expect(text(dialog)).toContain("An upsert topic can't be emptied, so the job doesn't truncate.");
    dialog.querySelector<HTMLButtonElement>('button.go')!.click();
    await vi.waitFor(() => expect(t.router.path).toBe('/ui/snapshots/customers~4d5e6f707d5e'));
    expect(t.api.sent).toEqual([['POST', `/v1/snapshots/${jobs()[4].job_id}/retry`, { tables: 'not_copied', truncate: false }]]);
  });

  it("retries a Kafka changelog's truncating job with truncate ticked, as the job did", async () => {
    const t = render({ job: 4, kafka: 'changelog', truncating: true });
    button(t, 'Retry…')!.click();
    flushSync();
    expect(t.querySelector<HTMLInputElement>('[role="dialog"] input[name="truncate"]')!.checked).toBe(true);
  });

  it("keeps the dialog open, saying why, when the server refuses; offers a viewer nothing", async () => {
    const t = render({ job: 5, fail: new HttpError(409, 'every table of the job was copied; retry it with "tables": "all"') });
    button(t, 'Retry…')!.click();
    flushSync();
    // Every table was copied: only "all" copies anything.
    expect(text(t.querySelector('[role="dialog"]'))).toContain('Every table was copied: choose all to copy them again.');
    t.querySelector<HTMLInputElement>('[role="dialog"] input[value="all"]')!.click();
    flushSync();
    t.querySelector<HTMLButtonElement>('[role="dialog"] button.go')!.click();
    await vi.waitFor(() => expect(t.querySelector('[role="dialog"] .failed')).not.toBeNull());
    expect(text(t.querySelector('[role="dialog"] .failed'))).toContain('every table of the job was copied');
    unmount(mounted!);
    mounted = undefined;
    expect(render({ role: 'viewer' }).querySelector('.actions')).toBeNull();
  });

  it('says when no pipeline of the generation has the job', () => {
    expect(text(render({ missing: true }).querySelector('[role="alert"]'))).toBe(
      'There is no job customers~7c3a9d5e7d5e7d5e8f0a1b2cb9cf79cb: its pipeline is gone, or keeps its 100 newest ended jobs only.',
    );
  });

  it("says which parts couldn't be read", () => {
    const t = render({ read: { history: { at: null, error: 'the server answered 503' } } });
    expect(text(t.querySelector('.notice.failing'))).toBe(
      "Couldn't be read; showing what was last read: its effect on the pipeline (the server answered 503), never read",
    );
  });
});
