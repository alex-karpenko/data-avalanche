import { describe, expect, it } from 'vitest';
import { event, iso, NOW } from '../model/fixtures';
import { timeline } from './fixtures';
import {
  counts,
  days,
  details,
  histogram,
  HISTOGRAM_CHAR_PX,
  links,
  parseQuery,
  queryString,
  related,
  serverFilter,
  spanOf,
  tagOf,
  ticksThatFit,
  timeAt,
  toneOf,
  view,
} from './view';

const MIN = 60_000;
const HOUR = 60 * MIN;
const q = (s = '') => parseQuery(new URLSearchParams(s));

describe('the events page', () => {
  it('keeps its view in the address, the last 24 hours by default', () => {
    expect(q()).toMatchObject({ range: '24h', since: null, until: null, show: 'all', object: null, event: null });
    expect(queryString(q())).toBe('');
    const custom = q('since=2026-11-20T00:00:00Z&until=2026-11-21T00:00:00Z&show=people&actor=ci-bot&q=pause&event=e7');
    expect(custom).toMatchObject({ range: null, since: Date.UTC(2026, 10, 20), until: Date.UTC(2026, 10, 21), show: 'people', actor: 'ci-bot' });
    expect(queryString(custom)).toBe(
      '?since=2026-11-20T00%3A00%3A00.000Z&until=2026-11-21T00%3A00%3A00.000Z&show=people&actor=ci-bot&q=pause&event=e7',
    );
    expect(queryString(q('since=7d&from=2026-11-25T11:00:00Z&to=2026-11-25T14:20:00Z'))).toBe(
      '?since=7d&from=2026-11-25T11%3A00%3A00.000Z&to=2026-11-25T14%3A20%3A00.000Z',
    );
    // What isn't a view is left out: an unknown chip shows everything, a bad time no range.
    expect(q('show=nothing&since=yesterday')).toMatchObject({ show: 'all', range: '24h', since: null });
  });

  it('asks the server for its span and the filters the server applies, not the chips', () => {
    const view = q('since=1h&show=problems&object=orders-pg&node=node-b&q=lease');
    expect(spanOf(view, NOW)).toEqual({ since: NOW - HOUR, until: NOW });
    expect(serverFilter(view, spanOf(view, NOW))).toBe(`since=${encodeURIComponent(iso(NOW - HOUR))}&object=orders-pg&node=node-b&q=lease`);
    const custom = q('since=2026-11-20T00:00:00Z&until=2026-11-21T00:00:00Z');
    expect(serverFilter(custom, spanOf(custom, NOW))).toBe(
      `since=${encodeURIComponent('2026-11-20T00:00:00.000Z')}&until=${encodeURIComponent('2026-11-21T00:00:00.000Z')}`,
    );
  });

  it("counts what each chip shows: problems, people's actions, the cluster, config, snapshots, schema", () => {
    expect(counts(timeline())).toEqual({ all: 8, problems: 5, people: 4, cluster: 2, config: 1, snapshots: 3, schema: 1 });
    expect(view(timeline(), q('show=people')).map((e) => e.key)).toEqual(['e1', 'e5', 'e6', 'e7']);
    expect(view(timeline(), q(`from=${iso(NOW - 30 * MIN)}&to=${iso(NOW - 5 * MIN)}`)).map((e) => e.key)).toEqual(['e2', 'e3', 'e4']);
  });

  it("tags each event by what it is, as mockup 09 does, and colours it by how serious it is or who did it", () => {
    expect(timeline().map((e) => tagOf(e.kind))).toEqual([
      'action · snapshot',
      'cluster · takeover',
      'cluster · suspect',
      'table · halted',
      'action · snapshot',
      'action · denied',
      'config · generation',
      'snapshot · failed',
    ]);
    expect(timeline().map(toneOf)).toEqual(['blue', 'orange', 'orange', 'red', 'blue', 'orange', 'blue', 'red']);
  });

  it("draws the day a bar every 15 min, each bar's events by colour, the chip's only", () => {
    const h = histogram(timeline(), q(), spanOf(q(), NOW));
    expect(h.bucket).toBe(15 * MIN);
    expect(h.bars.length).toBe(97);
    expect(h.bars.reduce((n, b) => n + b.total, 0)).toBe(8);
    const last = h.bars.at(-1)!;
    expect(last).toMatchObject({ start: Date.UTC(2026, 10, 25, 14, 0), total: 1, n: { blue: 1, red: 0, orange: 0, neutral: 0 } });
    expect(histogram(timeline(), q('show=problems'), spanOf(q(), NOW)).bars.reduce((n, b) => n + b.total, 0)).toBe(5);
    expect(h.max).toBe(2);
    // A drag across it names times: its first bar's start to its last bar's end.
    expect(timeAt(h, 0)).toBe(h.bars[0].start);
    expect(timeAt(h, 1)).toBe(last.end);
    expect(histogram(timeline(), q('since=30d'), spanOf(q('since=30d'), NOW)).bucket).toBe(6 * HOUR);
  });

  it("keeps only the time labels that fit inside the chart's width", () => {
    const h = histogram(timeline(), q(), spanOf(q(), NOW));
    const wide = (l: string) => l.length * HISTOGRAM_CHAR_PX;
    for (const width of [400, 720, 1500]) {
      const kept = ticksThatFit(h.ticks, width);
      expect(kept.length).toBeGreaterThan(0);
      expect(kept.every((k) => k.x * width + wide(k.label) <= width)).toBe(true);
      // Only the last can be left out: the others start well inside.
      expect(kept).toEqual(h.ticks.slice(0, kept.length));
    }
    // The day's last label starts in the last 2 % of the width: it is left out, not cut off.
    expect(h.ticks.at(-1)!.x).toBeGreaterThan(0.97);
    expect(ticksThatFit(h.ticks, 1500)).toHaveLength(h.ticks.length - 1);
  });

  it('lists the events by day, today first', () => {
    // Local times: the day a person sees.
    const now = new Date(2026, 10, 25, 14, 2).getTime();
    const at = (d: number, h: number) => event({ key: `${d}-${h}`, kind: 'member.alive', at: iso(new Date(2026, 10, d, h).getTime()) });
    const grouped = days([at(25, 13), at(25, 0), at(24, 23), at(22, 9)], now);
    expect(grouped.map((d) => [d.day, d.events.length])).toEqual([
      ['Today', 2],
      ['Yesterday', 1],
      ['11-22', 1],
    ]);
  });

  it('opens an event: what was recorded of it, then the events around it that name the same thing', () => {
    const [, takeover, , halted] = timeline();
    expect(details(takeover)).toEqual([
      ['Why', 'node-a missed 3 lease renewals'],
      ['Lease', 'expired 13:54:49 · taken 13:55:30 · epoch 7'],
      ['Recorded by', 'node-b'],
    ]);
    expect(related(takeover, timeline()).map((e) => e.key)).toEqual(['e4']);
    expect(details(timeline()[6])).toEqual([
      ['By', 'Oleksii (operator)'],
      ['Note', 'apply sink.prefix'],
      ['Recorded by', 'n1'],
    ]);
    expect(related(halted, timeline()).map((e) => e.key)).toEqual(['e2']);
  });

  it("links an event to its objects' pages: its pipeline, its job, its node, its table", () => {
    const [started, , suspected, halted, , , , failed] = timeline();
    const nodes = ['node-a', 'node-b', 'node-c'];
    expect(links(halted, nodes)).toEqual([
      { label: 'orders-pg', href: '/ui/pipelines/orders-pg' },
      { label: 'public.refunds', href: '/ui/tables/orders-pg/public.refunds' },
    ]);
    expect(links(suspected, nodes)).toEqual([{ label: 'node-a', href: '/ui/cluster/nodes/node-a' }]);
    expect(links(failed, nodes)[1]).toEqual({ label: 'job a41c2b10', href: '/ui/snapshots/crm-pg~a41c2b10' });
    expect(links(started, nodes)[1].href).toBe('/ui/tables/crm-pg/crm.contacts');
  });
});
