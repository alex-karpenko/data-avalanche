import { describe, expect, it } from 'vitest';
import { HttpError, type Client } from '../lib/api';
import { event, iso, NOW } from '../model/fixtures';
import { timeline } from './fixtures';
import { csvOf, exportEvents, field, fileName, jsonOf } from './export';
import { EVENTS_PAGE } from './page.svelte';
import { parseQuery, spanOf } from './view';

const DAY = 86_400_000;
const q = (s = '') => parseQuery(new URLSearchParams(s));
const READ = `/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&limit=${EVENTS_PAGE}`;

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

describe("the events' export", () => {
  it('writes CSV a line an event, quoting what needs it, and no formula a spreadsheet would run', () => {
    expect(field('plain')).toBe('plain');
    expect(field('a, "b"')).toBe('"a, ""b"""');
    expect(field('two\nlines')).toBe('"two\nlines"');
    expect(field('=HYPERLINK("x")')).toBe(`"'=HYPERLINK(""x"")"`);
    for (const f of ['+1', '-1', '@sum', '\tx']) expect(field(f)).toBe(`'${f}`);
    const [, takeover, , , , , published] = timeline();
    expect(csvOf([takeover, published]).split('\r\n')).toEqual([
      'at,kind,severity,node,pipeline,object,actor,role,note,outcome,text,detail',
      `${takeover.at},lease.takeover,warning,node-b,orders-pg,,,,,,orders-pg taken over by node-b from node-a · epoch 6 → 7,` +
        `"{""why"":""node-a missed 3 lease renewals"",""lease"":""expired 13:54:49 · taken 13:55:30 · epoch 7""}"`,
      `${published.at},config.published,info,n1,,,Oleksii,operator,apply sink.prefix,,"generation 42 published · 2 pipelines changed, 1 restart pending",`,
      '',
    ]);
    expect(JSON.parse(jsonOf([takeover]))).toEqual([takeover]);
    expect(fileName({ since: NOW - DAY, until: NOW }, 'csv')).toBe('events-20261124T1402Z-20261125T1402Z.csv');
  });

  it('writes the events the page lists when it holds the whole range, reading nothing', async () => {
    const client = api({});
    const r = await exportEvents(client, q('show=people'), spanOf(q(), NOW), { events: timeline(), capped: false });
    expect(r.events.map((e) => e.key)).toEqual(['e1', 'e5', 'e6', 'e7']);
    expect(r.stopped).toBe(false);
    expect(client.asked).toEqual([]);
  });

  it("reads the range again in full when the page's read stopped, and stops at its most", async () => {
    const page = (from: number) => Array.from({ length: 3 }, (_, i) => event({ key: `k${from + i}`, kind: 'member.alive', at: iso(NOW - (from + i) * 1000) }));
    const client = api({
      [READ]: { events: page(0), next: 'n1' },
      [`${READ}&after=n1`]: { events: page(3), next: 'n2' },
      [`${READ}&after=n2`]: { events: page(6), next: null },
    });
    const read: number[] = [];
    const all = await exportEvents(client, q(), spanOf(q(), NOW), { events: [], capped: true }, (n) => read.push(n));
    expect(all.events).toHaveLength(9);
    expect(all.stopped).toBe(false);
    expect(read).toEqual([3, 6, 9]);
    const most = await exportEvents(client, q(), spanOf(q(), NOW), { events: [], capped: true }, () => {}, undefined, 4);
    expect(most.events.map((e) => e.key)).toEqual(['k0', 'k1', 'k2', 'k3']);
    expect(most.stopped).toBe(true);
    const stop = new AbortController();
    stop.abort();
    await expect(exportEvents(client, q(), spanOf(q(), NOW), { events: [], capped: true }, () => {}, stop.signal)).rejects.toThrow();
  });
});
