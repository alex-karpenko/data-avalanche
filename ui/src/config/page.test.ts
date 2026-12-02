import { describe, expect, it } from 'vitest';
import { HttpError, type Client } from '../lib/api';
import type { Live } from '../lib/live.svelte';
import { event, iso, NOW } from '../model/fixtures';
import { diff4142, generations, text42 } from './fixtures';
import { ConfigPage } from './page.svelte';

function api(answers: Record<string, unknown>): Client & { asked: string[] } {
  const asked: string[] = [];
  return {
    asked,
    get: async <T,>(path: string) => {
      asked.push(path);
      if (!(path in answers)) throw new HttpError(503, `${path} is unavailable`);
      return answers[path] as T;
    },
    send: async () => {
      throw new Error('nothing is sent');
    },
  };
}

const ANSWERS = {
  '/v1/config/generations?limit=20': { generations: generations().slice(0, 2), next: 41 },
  '/v1/config/generations?limit=20&before=41': { generations: generations().slice(2), next: null },
  '/v1/config/generations/42': text42(),
  '/v1/config/diff?from=41&to=42': diff4142(),
};

describe("the Config section's reads", () => {
  it('reads the generations a page at a time, a text and a diff once each', async () => {
    const client = api(ANSWERS);
    const p = new ConfigPage(client, () => NOW);
    await p.loadGenerations();
    expect(p.current?.generation).toBe(42);
    expect(p.next).toBe(41);
    await p.more();
    expect(p.generations.map((g) => g.generation)).toEqual([42, 41, 40, 39]);
    expect(p.next).toBeNull();
    await p.more();
    await p.loadText(42);
    await p.loadText(42);
    await p.loadDiff(41, 42);
    await p.loadDiff(41, 42);
    expect(p.texts[42].text).toContain('${ORDERS_PW}');
    expect(p.diffs['41-42'].changes).toHaveLength(4);
    expect(client.asked).toEqual([
      '/v1/config/generations?limit=20',
      '/v1/config/generations?limit=20&before=41',
      '/v1/config/generations/42',
      '/v1/config/diff?from=41&to=42',
    ]);
  });

  it('keeps what it read when a read fails, and says why', async () => {
    const p = new ConfigPage(api(ANSWERS), () => NOW);
    await p.loadGenerations();
    await p.loadDiff(40, 42);
    expect(p.read.diff).toEqual({ at: null, error: '/v1/config/diff?from=40&to=42 is unavailable' });
    const failing = new ConfigPage(api({}), () => NOW);
    failing.generations = generations();
    await failing.loadGenerations();
    expect(failing.generations).toHaveLength(4);
    expect(failing.read.generations.error).toBe('/v1/config/generations?limit=20 is unavailable');
  });

  it('reads the generations again once one is published', async () => {
    const client = api(ANSWERS);
    const p = new ConfigPage(client, () => NOW);
    const handlers: ((d: unknown) => void)[] = [];
    const live = { on: (_: string, f: (d: unknown) => void) => (handlers.push(f), () => {}), onResync: () => () => {} };
    p.follow(live as unknown as Live);
    for (const f of handlers) f(event({ kind: 'member.alive', at: iso(NOW) }));
    for (const f of handlers) f(event({ kind: 'config.published', at: iso(NOW) }));
    await Promise.resolve();
    expect(client.asked).toEqual(['/v1/config/generations?limit=20']);
  });
});
