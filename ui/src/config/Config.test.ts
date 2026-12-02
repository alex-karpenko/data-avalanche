import { flushSync, mount, unmount } from 'svelte';
import { afterEach, describe, expect, it } from 'vitest';
import type { Client } from '../lib/api';
import { Router } from '../lib/router.svelte';
import { facts, NOW } from '../model/fixtures';
import { Model } from '../model/model.svelte';
import Config from './Config.svelte';
import { diff4142, generations, text42 } from './fixtures';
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

function render(path: string) {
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
  mounted = mount(Config, { target, props: { page, model, router, tab: tabOf(router.rest)!, now: NOW, stale: false, last: NOW } });
  flushSync();
  return { t: target, router, page };
}

const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
const settle = async () => {
  for (let i = 0; i < 3; i++) await Promise.resolve();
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
});
