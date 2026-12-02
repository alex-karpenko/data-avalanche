import { flushSync, mount, unmount } from 'svelte';
import { afterEach, describe, expect, it } from 'vitest';
import type { Client } from '../lib/api';
import type { Role, Session } from '../lib/session';
import { Router } from '../lib/router.svelte';
import { facts, NOW } from '../model/fixtures';
import { Model } from '../model/model.svelte';
import { Check } from './check.svelte';
import Config from './Config.svelte';
import { checked, diff4142, generations, text42 } from './fixtures';
import { ConfigPage } from './page.svelte';
import { tabOf } from './view';

let mounted: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (mounted !== undefined) unmount(mounted);
  mounted = undefined;
});

const asked: string[] = [];
const client: Client = {
  get: async <T,>(path: string) => {
    asked.push(path);
    if (path === '/v1/config/generations/42') return text42() as T;
    if (path.startsWith('/v1/config/diff')) return diff4142() as T;
    if (path === '/v1/config/nodes') return facts().config as T;
    return {} as T;
  },
  send: async <T,>() => ({}) as T,
};

const session = (role: Role): Session => ({ name: 'Oleksii', role, auth: 'basic', expires: null, signed_in: null, csrf: 't' });

function render(path: string, role: Role = 'operator', api: Client = client) {
  history.replaceState(null, '', path);
  const router = new Router();
  const model = new Model(client);
  model.facts = facts();
  model.read.config = { at: NOW, error: null };
  const page = new ConfigPage(client, () => NOW);
  page.generations = generations();
  page.read.generations = { at: NOW, error: null };
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(Config, {
    target,
    props: { page, check: new Check(api), model, session: session(role), router, tab: tabOf(router.rest)!, now: NOW, stale: false, last: NOW, offline: false },
  });
  flushSync();
  return { t: target, router, page };
}

const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
const settle = async () => {
  for (let i = 0; i < 3; i++) await new Promise((r) => setTimeout(r, 0));
  flushSync();
};

describe('the Config section', () => {
  it('shows the running generation, who published it, and its text with its secrets masked', async () => {
    const { t } = render('/ui/config');
    expect(text(t.querySelector('.tabs a[aria-current="page"]'))).toBe('Running config');
    await settle();
    expect(text(t.querySelector('h3'))).toMatch(/^Generation 42 · .* · Oleksii$/);
    expect(t.querySelector('pre.text')?.textContent).toContain('password: "•••••• ${ORDERS_PW}"');
  });

  it("compares two generations, each change with what it did; a shift-click keeps the other end", async () => {
    const { t, router } = render('/ui/config/generations');
    await settle();
    expect(text(t.querySelector('.diff h3'))).toBe('41 → 42 · 4 changes · highest class: node restart');
    expect([...t.querySelectorAll('.diff h4')].map(text)).toEqual(['globals', 'pipelines.billing-my', 'pipelines.orders-pg']);
    expect(text(t.querySelector('.change'))).toBe('api.address - 0.0.0.0:8080 + 0.0.0.0:9090 restart pending on n2');
    expect([...t.querySelectorAll('li.picked b')].map(text)).toHaveLength(2);
    const g39 = [...t.querySelectorAll<HTMLAnchorElement>('.list li a')][3];
    g39.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, shiftKey: true }));
    expect(router.path).toBe('/ui/config/generations?from=39&to=42');
    g39.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
    expect(router.path).toBe('/ui/config/generations?to=39');
  });

  it("lists which generation each node runs and whether its file is the cluster's, linking a check of one that differs", () => {
    const { t } = render('/ui/config/nodes');
    const rows = [...t.querySelectorAll('.nodes tbody tr')].map((r) => [...r.querySelectorAll('td')].map(text));
    expect(rows).toEqual([
      ['n1', '42', 'same as 42', '—'],
      ['n2', '42', 'same as 42', 'globals.api.address'],
      ['n3', '41 behind', 'differs from 42 check it', '—'],
    ]);
    expect(t.querySelector('.nodes a[href="/ui/config/validate?node=n3"]')).not.toBeNull();
    // A file changes with no event: the tab reads the nodes again as it opens.
    expect(asked).toContain('/v1/config/nodes');
  });

  it("checks the chosen node's file and reloads it as the next generation, its restart accepted, with a note", async () => {
    const sent: [string, unknown][] = [];
    const answers: unknown[] = [checked(), checked(), { generation: 43, restart_pending: [] }];
    const api: Client = { ...client, send: async <T,>(_: string, path: string, body?: unknown) => (sent.push([path, body]), answers.shift() as T) };
    const { t } = render('/ui/config/validate?node=n2', 'operator', api);
    expect(t.querySelector<HTMLSelectElement>('select[name="node"]')!.value).toBe('n2');
    const button = (label: string) => [...t.querySelectorAll('button')].find((b) => text(b)?.startsWith(label)) as HTMLButtonElement;
    button('Validate').click();
    await settle();
    expect(text(t.querySelector('.validate h3'))).toBe("n2's file against generation 42 · 0 errors · 1 warning");
    expect([...t.querySelectorAll('.report td')].map(text)).toContain('V-052');
    expect([...t.querySelectorAll('.would tbody tr')].map((r) => [...r.querySelectorAll('td')].map(text))).toEqual([
      ['globals.cluster.lease_renewal_interval', 'needs a node restart: refused unless accepted below'],
      ['payments-pg · sink.flush.seconds', 'applied in place'],
      ['crm-pg · source.host', 'the pipeline restarts: lag rises for about 30 s'],
    ]);
    expect(text(t.querySelector('.recorded'))).toBe("Recorded as: generation 43 published by Oleksii (operator), from n2's file");
    expect(button('Reload as generation 43').disabled).toBe(true);
    t.querySelector<HTMLInputElement>('.accept input')!.click();
    const note = t.querySelector<HTMLTextAreaElement>('.note textarea')!;
    note.value = 'faster flush';
    note.dispatchEvent(new Event('input', { bubbles: true }));
    flushSync();
    expect(button('Reload as generation 43').disabled).toBe(false);
    button('Reload as generation 43').click();
    await settle();
    expect(sent).toEqual([
      ['/v1/nodes/n2/config/validate', undefined],
      ['/v1/nodes/n2/config/validate', undefined],
      ['/v1/nodes/n2/config/reload?hash=blake3%3A5e0c&against=42&restart=accept', { note: 'faster flush' }],
    ]);
    expect(text(t.querySelector('.validate .notice[role="status"]'))).toBe('Published generation 43. See what changed');
  });

  it('checks pasted YAML but never reloads it, and offers a viewer neither', async () => {
    const api: Client = { ...client, send: async <T,>() => checked() as T };
    const { t } = render('/ui/config/validate', 'operator', api);
    [...t.querySelectorAll('button')].find((b) => text(b) === 'paste YAML…')!.click();
    flushSync();
    const area = t.querySelector<HTMLTextAreaElement>('textarea.pasted')!;
    area.value = 'globals: {}\n';
    area.dispatchEvent(new Event('input', { bubbles: true }));
    flushSync();
    [...t.querySelectorAll('button')].find((b) => text(b) === 'Validate')!.click();
    await settle();
    expect(text(t.querySelector('.validate h3'))).toBe('The YAML pasted against generation 42 · 0 errors · 1 warning');
    expect([...t.querySelectorAll('button')].some((b) => text(b)?.startsWith('Reload'))).toBe(false);
    const { t: viewer } = render('/ui/config/validate', 'viewer');
    expect([...viewer.querySelectorAll('.tabs a')].map(text)).toEqual(['Running config', 'Generations', 'Nodes']);
    expect(text(viewer.querySelector('.panel'))).toBe("Checking and reloading the config is an operator's.");
  });

  it('unticks the restart accepted for a check the re-check replaced: a new check is a new thing to accept', async () => {
    const changed = { ...checked(), changes: { ...checked().changes, globals: [{ path: 'globals.cluster.lease_duration', class: 'proc' as const }] } };
    const sent: string[] = [];
    const answers: unknown[] = [checked(), changed];
    const api: Client = { ...client, send: async <T,>(_: string, path: string) => (sent.push(path), answers.shift() as T) };
    const { t } = render('/ui/config/validate?node=n2', 'operator', api);
    const button = (label: string) => [...t.querySelectorAll('button')].find((b) => text(b)?.startsWith(label)) as HTMLButtonElement;
    button('Validate').click();
    await settle();
    t.querySelector<HTMLInputElement>('.accept input')!.click();
    flushSync();
    expect(t.querySelector<HTMLInputElement>('.accept input')!.checked).toBe(true);
    expect(button('Reload as generation 43').disabled).toBe(false);
    button('Reload as generation 43').click();
    await settle();
    expect(sent).toEqual(['/v1/nodes/n2/config/validate', '/v1/nodes/n2/config/validate']);
    expect(t.querySelector<HTMLInputElement>('.accept input')!.checked).toBe(false);
    expect(button('Reload as generation 43').disabled).toBe(true);
    expect(text(t.querySelector('.validate .notice.failing'))).toBe("n2's file changed since it was checked: this is its check now. Nothing was published.");
  });

  it("says a generation was published since, when only the generation differs", async () => {
    const later = { ...checked(), against_generation: 43 };
    const answers: unknown[] = [checked(), later];
    const api: Client = { ...client, send: async <T,>() => answers.shift() as T };
    const { t } = render('/ui/config/validate?node=n2', 'operator', api);
    const button = (label: string) => [...t.querySelectorAll('button')].find((b) => text(b)?.startsWith(label)) as HTMLButtonElement;
    button('Validate').click();
    await settle();
    t.querySelector<HTMLInputElement>('.accept input')!.click();
    flushSync();
    button('Reload as generation 43').click();
    await settle();
    expect(text(t.querySelector('.validate .notice.failing'))).toBe(
      "Generation 43 was published since n2's file was checked: this is its check now. Nothing was published.",
    );
  });

  it("offers no reload of an older node's file: its check names no hash", async () => {
    const { hash: _, ...old } = checked();
    const api: Client = { ...client, send: async <T,>() => old as T };
    const { t } = render('/ui/config/validate?node=n2', 'operator', api);
    [...t.querySelectorAll('button')].find((b) => text(b)?.startsWith('Validate'))!.click();
    await settle();
    expect(text(t.querySelector('.validate .muted.nohash'))).toBe('n2 names no hash for its file: upgrade it to reload from here.');
    t.querySelector<HTMLInputElement>('.accept input')!.click();
    flushSync();
    expect([...t.querySelectorAll('button')].find((b) => text(b)?.startsWith('Reload as'))!.hasAttribute('disabled')).toBe(true);
  });

  it('turns Reload off once a generation is published', async () => {
    const answers: unknown[] = [checked(), checked(), { generation: 43, restart_pending: [] }];
    const api: Client = { ...client, send: async <T,>() => answers.shift() as T };
    const { t } = render('/ui/config/validate?node=n2', 'operator', api);
    const button = (label: string) => [...t.querySelectorAll('button')].find((b) => text(b)?.startsWith(label)) as HTMLButtonElement;
    button('Validate').click();
    await settle();
    t.querySelector<HTMLInputElement>('.accept input')!.click();
    flushSync();
    button('Reload as generation 43').click();
    await settle();
    expect(button('Reload as generation 43').disabled).toBe(true);
  });
});
