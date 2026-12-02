import { describe, expect, it } from 'vitest';
import { HttpError, type Client } from '../lib/api';
import type { Live } from '../lib/live.svelte';
import { event, iso, NOW } from '../model/fixtures';
import type { EventItem } from '../model/types';
import { timeline } from './fixtures';
import { EVENTS_HELD, EVENTS_PAGE, EventsPage } from './page.svelte';
import { parseQuery } from './view';

const DAY = 86_400_000;
const q = (s = '') => parseQuery(new URLSearchParams(s));
const READ = `/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&limit=${EVENTS_PAGE}`;

function api(answers: Record<string, unknown | (() => Promise<unknown>)>): Client & { asked: string[] } {
  const asked: string[] = [];
  return {
    asked,
    get: async <T,>(path: string) => {
      asked.push(path);
      const a = answers[path];
      if (typeof a === 'function') return (await a()) as T;
      if (a instanceof HttpError) throw a;
      if (a === undefined) throw new HttpError(503, `${path} is unavailable`);
      return a as T;
    },
    send: async () => {
      throw new Error('nothing is sent');
    },
  };
}

const live = () => {
  const handlers: Record<string, ((d: unknown) => void)[]> = {};
  const resyncs: (() => void)[] = [];
  return {
    on: (kind: string, f: (d: unknown) => void) => ((handlers[kind] ??= []).push(f), () => {}),
    onResync: (f: () => void) => (resyncs.push(f), () => {}),
    emit: (kind: string, d: unknown) => handlers[kind]?.forEach((f) => f(d)),
    resync: () => resyncs.forEach((f) => f()),
  };
};

const many = (n: number, from: number): EventItem[] =>
  Array.from({ length: n }, (_, i) => event({ key: `k${from + i}`, kind: 'member.alive', at: iso(NOW - (from + i) * 1000) }));

describe("the events page's events", () => {
  it('reads the range page after page from the newest, each page shown as it comes', async () => {
    const p = new EventsPage(
      api({
        [READ]: { events: timeline().slice(0, 4), next: 'events/2026-11-25/k4' },
        [`${READ}&after=${encodeURIComponent('events/2026-11-25/k4')}`]: { events: timeline().slice(4), next: null },
      }),
      () => NOW,
    );
    await p.load(q());
    expect(p.events.map((e) => e.key)).toEqual(['e1', 'e2', 'e3', 'e4', 'e5', 'e6', 'e7', 'e8']);
    expect(p).toMatchObject({ capped: false, reading: false, read: { at: NOW, error: null } });
  });

  it(`holds at most ${EVENTS_HELD} events, and says the range goes on past them`, async () => {
    const answers: Record<string, unknown> = { [READ]: { events: many(1000, 0), next: 'n1' } };
    for (let i = 1; i < 8; i++) answers[`${READ}&after=n${i}`] = { events: many(1000, i * 1000), next: `n${i + 1}` };
    const client = api(answers);
    const p = new EventsPage(client, () => NOW);
    await p.load(q());
    expect(p.events).toHaveLength(EVENTS_HELD);
    expect(p.capped).toBe(true);
    expect(client.asked).toHaveLength(5);
  });

  it('drops a read the address replaced, and keeps what it had when a read fails', async () => {
    let release: () => void = () => {};
    const slow = new Promise<void>((r) => (release = r));
    const people = `/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&actor=ci-bot&limit=${EVENTS_PAGE}`;
    const client = api({
      [READ]: async () => (await slow, { events: timeline() }),
      [people]: { events: [timeline()[4]] },
    });
    const p = new EventsPage(client, () => NOW);
    const first = p.load(q());
    await p.load(q('actor=ci-bot'));
    release();
    await first;
    expect(p.events.map((e) => e.key)).toEqual(['e5']);
    const failing = new EventsPage(api({}), () => NOW);
    await failing.load(q(), timeline());
    expect(failing.events).toHaveLength(8);
    expect(failing.read.error).toBe(`${READ} is unavailable`);
  });

  it("holds the events that arrive above the list, once each, when the range ends now and its filters take them", async () => {
    const p = new EventsPage(api({ [READ]: { events: timeline() } }), () => NOW);
    const l = live();
    p.follow(l as unknown as Live);
    await p.load(q());
    const next = event({ key: 'new', kind: 'job.completed', at: iso(NOW + 1000), pipeline: 'crm-pg' });
    l.emit('event', next);
    l.emit('event', next);
    l.emit('event', timeline()[0]);
    expect(p.fresh.map((e) => e.key)).toEqual(['new']);
    expect(p.events).toHaveLength(8);
    p.showFresh();
    expect(p.events.map((e) => e.key).slice(0, 2)).toEqual(['new', 'e1']);
    expect(p.fresh).toEqual([]);
    // Another actor's, or a past range's: not this page's.
    const mine = new EventsPage(api({ [`/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&actor=ci-bot&limit=${EVENTS_PAGE}`]: { events: [] } }), () => NOW);
    mine.follow(l as unknown as Live);
    await mine.load(q('actor=ci-bot'));
    l.emit('event', event({ key: 'other', kind: 'action.pipeline.pause', at: iso(NOW), actor: { name: 'Oleksii', role: 'operator' } }));
    expect(mine.fresh).toEqual([]);
    const past = new EventsPage(api({}), () => NOW);
    past.follow(l as unknown as Live);
    await past.load(q('since=2026-11-20T00:00:00Z&until=2026-11-21T00:00:00Z'));
    l.emit('event', event({ key: 'late', kind: 'member.alive', at: iso(NOW) }));
    expect(past.fresh).toEqual([]);
  });

  it('reads its range again after the stream resyncs', async () => {
    const client = api({ [READ]: { events: timeline() } });
    const p = new EventsPage(client, () => NOW);
    const l = live();
    p.follow(l as unknown as Live);
    await p.load(q());
    l.resync();
    await Promise.resolve();
    expect(client.asked).toEqual([READ, READ]);
  });

  it('shows at once the known events its span and filters take, then what it reads', async () => {
    let release: () => void = () => {};
    const slow = new Promise<void>((r) => (release = r));
    const people = `/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&actor=ci-bot&limit=${EVENTS_PAGE}`;
    const p = new EventsPage(api({ [people]: async () => (await slow, { events: [timeline()[4], timeline()[5]] }) }), () => NOW);
    const old = event({ key: 'old', kind: 'member.alive', at: iso(NOW - 2 * DAY), actor: { name: 'ci-bot', role: 'operator' } });
    const reading = p.load(q('actor=ci-bot'), [...timeline(), old]);
    expect(p.events.map((e) => e.key)).toEqual(['e5', 'e6']);
    release();
    await reading;
    expect(p.events.map((e) => e.key)).toEqual(['e5', 'e6']);
    // The same query again keeps what it holds while it reads.
    const again = p.load(q('actor=ci-bot'), []);
    expect(p.events).toHaveLength(2);
    await again;
  });

  it('says it stopped when a page past the cap ends the range short of it', async () => {
    const answers: Record<string, unknown> = {
      [READ]: { events: many(1000, 0), next: 'n1' },
      [`${READ}&after=n1`]: { events: many(1000, 1000), next: 'n2' },
      [`${READ}&after=n2`]: { events: many(1000, 2000), next: 'n3' },
      [`${READ}&after=n3`]: { events: many(1000, 3000), next: 'n4' },
      [`${READ}&after=n4`]: { events: many(600, 4000), next: 'n5' },
      [`${READ}&after=n5`]: { events: many(600, 4600), next: null },
    };
    const client = api(answers);
    const p = new EventsPage(client, () => NOW);
    await p.load(q());
    expect(p.events).toHaveLength(EVENTS_HELD);
    expect(p.capped).toBe(true);
    expect(p.read.error).toBeNull();
    expect(client.asked).toHaveLength(6);
  });

  it('says it stopped when the fresh events it shows pass the cap', async () => {
    const answers: Record<string, unknown> = {
      [READ]: { events: many(1000, 0), next: 'n1' },
      [`${READ}&after=n1`]: { events: many(1000, 1000), next: 'n2' },
      [`${READ}&after=n2`]: { events: many(1000, 2000), next: 'n3' },
      [`${READ}&after=n3`]: { events: many(1000, 3000), next: 'n4' },
      [`${READ}&after=n4`]: { events: many(990, 4000), next: null },
    };
    const p = new EventsPage(api(answers), () => NOW);
    const l = live();
    p.follow(l as unknown as Live);
    await p.load(q());
    expect(p.events).toHaveLength(4990);
    expect(p.capped).toBe(false);
    for (let i = 0; i < 20; i++) l.emit('event', event({ key: `f${i}`, kind: 'member.alive', at: iso(NOW + 1000 + i) }));
    expect(p.fresh).toHaveLength(20);
    p.showFresh();
    expect(p.events).toHaveLength(EVENTS_HELD);
    expect(p.capped).toBe(true);
  });

  it('lists an event the stream and a page both brought once, and leaves it out of fresh', async () => {
    let release: () => void = () => {};
    const slow = new Promise<void>((r) => (release = r));
    const p = new EventsPage(api({ [READ]: async () => (await slow, { events: timeline(), next: null }) }), () => NOW);
    const l = live();
    p.follow(l as unknown as Live);
    const reading = p.load(q());
    const brought = timeline()[1];
    const newer = event({ key: 'new', kind: 'job.completed', at: iso(NOW + 1000), pipeline: 'crm-pg' });
    l.emit('event', brought);
    l.emit('event', newer);
    expect(p.fresh.map((e) => e.key)).toEqual(['new', 'e2']);
    release();
    await reading;
    expect(p.fresh.map((e) => e.key)).toEqual(['new']);
    p.showFresh();
    const keys = p.events.map((e) => e.key);
    expect(keys).toEqual(['new', 'e1', 'e2', 'e3', 'e4', 'e5', 'e6', 'e7', 'e8']);
    expect(new Set(keys).size).toBe(keys.length);
  });

  it('says whether the last read of the query held the whole range: every page read, none failed, not replaced', async () => {
    const after = encodeURIComponent('events/2026-11-25/k4');
    let release: () => void = () => {};
    const gate = new Promise<void>((r) => (release = r));
    const p = new EventsPage(
      api({
        [READ]: { events: timeline().slice(0, 4), next: 'events/2026-11-25/k4' },
        [`${READ}&after=${after}`]: async () => (await gate, { events: timeline().slice(4), next: null }),
      }),
      () => NOW,
    );
    const reading = p.load(q());
    await Promise.resolve();
    await new Promise((r) => setTimeout(r, 0));
    expect([p.reading, p.complete]).toEqual([true, false]);
    release();
    await reading;
    expect(p.complete).toBe(true);

    const failing = new EventsPage(api({ [READ]: { events: timeline().slice(0, 4), next: 'events/2026-11-25/k4' } }), () => NOW);
    await failing.load(q());
    expect(failing.read.error).not.toBeNull();
    expect(failing.complete).toBe(false);
    expect(failing.events).toHaveLength(4);
  });
});
