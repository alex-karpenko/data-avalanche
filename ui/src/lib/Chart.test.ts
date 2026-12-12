import { flushSync, mount, tick, unmount } from 'svelte';
import { SvelteMap } from 'svelte/reactivity';
import { afterEach, describe, expect, it, vi } from 'vitest';
import Chart from './Chart.svelte';

/** uPlot as far as the chart uses it: a second a pixel from the range's start. */
interface Fake {
  data: number[][];
  destroyed: boolean;
  /** The options the chart gave uPlot. */
  opts: { axes: AxisOpts[]; series: { stroke?: unknown }[] };
  /** How often the chart was drawn, and whether its paths were rebuilt each time. */
  redraws: boolean[];
  /** The scale calls the chart made, in order: `setData` with its reset flag, `setScale` with its range. */
  log: unknown[][];
  hover(idx: number | null, left: number): void;
}
/** An axis's colours as the chart sets them: functions, read each time uPlot draws. */
interface AxisOpts {
  stroke: (u: unknown, i: number) => string;
  grid: { stroke: (u: unknown, i: number) => string };
  ticks: { stroke: (u: unknown, i: number) => string };
}
const made: Fake[] = [];
vi.mock('uplot', () => ({
  default: class {
    bbox = { left: 120, top: 0, width: 1200, height: 300 };
    ctx = { save() {}, restore() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() {}, setLineDash() {}, lineWidth: 0, strokeStyle: '' };
    cursor: { idx: number | null; left: number } = { idx: null, left: -10 };
    data: number[][];
    destroyed = false;
    log: unknown[][] = [];
    redraws: boolean[] = [];
    opts: Fake['opts'];
    #opts: { scales: { x: { min: number } }; hooks: { draw: ((u: unknown) => void)[]; setCursor: ((u: unknown) => void)[] } };
    constructor(opts: never, data: number[][]) {
      this.data = data;
      this.#opts = opts;
      this.opts = opts as Fake['opts'];
      made.push(this);
      this.redraw();
    }
    valToPos(v: number, axis: string) {
      return axis === 'x' ? v - this.#opts.scales.x.min : 0;
    }
    setData(data: number[][], reset: boolean) {
      this.data = data;
      this.log.push(['setData', data, reset]);
    }
    setScale(key: string, opts: unknown) {
      this.log.push(['setScale', key, opts]);
    }
    setSize() {}
    redraw(rebuildPaths = true) {
      this.redraws.push(rebuildPaths);
      for (const h of this.#opts.hooks.draw) h(this);
    }
    hover(idx: number, left: number) {
      this.cursor = { idx, left };
      for (const h of this.#opts.hooks.setCursor) h(this);
    }
    destroy() {
      this.destroyed = true;
    }
  },
}));

let mounted: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (mounted !== undefined) unmount(mounted);
  mounted = undefined;
  made.length = 0;
});

const points: [number, number][] = [
  [1000, 2],
  [1060, 4],
  [1120, 94],
];
const marks = [
  { key: 'e1', at: 1030, label: 'restarted' },
  { key: 'e2', at: 1100, label: 'failover' },
];

async function render(props: Record<string, unknown>): Promise<HTMLElement> {
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(Chart, { target, props: { label: 'Lag', unit: 'seconds', points, since: 1000, until: 1200, ...props } as never });
  // uPlot is loaded on its own; the chart is drawn once it is.
  await vi.dynamicImportSettled();
  await tick();
  flushSync();
  return target;
}

describe('a chart', () => {
  it('draws the series over its range, its value now, and its events as labels', async () => {
    const t = await render({ target: 60, marks });
    expect(made[0].data).toEqual([
      [1000, 1060, 1120],
      [2, 4, 94],
    ]);
    expect(t.querySelector('.at')?.textContent).toBe('now 94 s');
    expect([...t.querySelectorAll('.label')].map((l) => l.textContent)).toEqual(['restarted', 'failover']);
  });

  it('says so when the range has no samples yet', async () => {
    const t = await render({ points: [] });
    expect(t.textContent).toContain('No samples in this range yet.');
  });

  it("hovers an event from its label, and shows one hovered in the page's list", async () => {
    const hovered: (string | null)[] = [];
    const t = await render({ marks, hovered: 'e2', onHover: (k: string | null) => hovered.push(k) });
    const labels = t.querySelectorAll('.label');
    expect(labels[1].classList.contains('on')).toBe(true);
    labels[0].dispatchEvent(new MouseEvent('mouseenter'));
    labels[0].dispatchEvent(new MouseEvent('mouseleave'));
    expect(hovered).toEqual(['e1', null]);
  });

  it('reads the time and value at the pointer, and hovers the event whose line is under it', async () => {
    const hovered: (string | null)[] = [];
    const t = await render({ marks, onHover: (k: string | null) => hovered.push(k) });
    // Over the second sample, 2 px from the first event's line (at 30 px).
    made[0].hover(1, 32);
    flushSync();
    expect(t.querySelector('.at')?.textContent).toMatch(/^\d\d:\d\d:\d\d · 4 s$/);
    made[0].hover(2, 80);
    expect(hovered).toEqual(['e1', null]);
  });

  it('clears the hover when the pointer leaves the plot', async () => {
    const hovered: (string | null)[] = [];
    await render({ marks, onHover: (k: string | null) => hovered.push(k) });
    made[0].hover(1, 32);
    made[0].hover(null, -10);
    expect(hovered).toEqual(['e1', null]);
  });

  it('ranges the y axis again when new samples come, and when the target changes', async () => {
    const data = new SvelteMap<string, unknown>([
      ['points', points],
      ['target', null],
    ]);
    const target = document.createElement('div');
    document.body.replaceChildren(target);
    mounted = mount(Chart, {
      target,
      props: {
        label: 'Lag',
        unit: 'seconds',
        since: 1000,
        until: 1200,
        get points() {
          return data.get('points');
        },
        get target() {
          return data.get('target');
        },
      } as never,
    });
    await vi.dynamicImportSettled();
    await tick();
    flushSync();
    made[0].log.length = 0;

    const next: [number, number][] = [...points, [1180, 5]];
    data.set('points', next);
    flushSync();
    expect(made[0].log).toEqual([
      ['setData', [[1000, 1060, 1120, 1180], [2, 4, 94, 5]], true],
      ['setScale', 'x', { min: 1000, max: 1200 }],
    ]);

    made[0].log.length = 0;
    data.set('target', 200);
    flushSync();
    expect(made[0].log).toEqual([
      ['setData', [[1000, 1060, 1120, 1180], [2, 4, 94, 5]], true],
      ['setScale', 'x', { min: 1000, max: 1200 }],
    ]);
  });

  it("draws its axes, gridlines and line in the page's colours, read again at every draw", async () => {
    const t = await render({});
    const box = t.querySelector<HTMLElement>('.plot')!;
    const paint = (text2: string, border: string, accent: string) => {
      box.style.setProperty('--text-2', text2);
      box.style.setProperty('--border', border);
      box.style.setProperty('--accent', accent);
    };
    const { axes, series } = made[0].opts;
    const line = series[1].stroke as (u: unknown, i: number) => string;
    paint('#6e6e73', '#d1d1d6', '#0066cc');
    for (const a of axes) {
      expect([a.stroke(made[0], 0), a.grid.stroke(made[0], 0), a.ticks.stroke(made[0], 0)]).toEqual(['#6e6e73', '#d1d1d6', '#d1d1d6']);
    }
    expect(line(made[0], 1)).toBe('#0066cc');
    // The dark theme: no axis is drawn in uPlot's black.
    paint('#a1a1a6', '#48484a', '#4da3ff');
    for (const a of axes) {
      expect([a.stroke(made[0], 0), a.grid.stroke(made[0], 0), a.ticks.stroke(made[0], 0)]).toEqual(['#a1a1a6', '#48484a', '#48484a']);
    }
    expect(line(made[0], 1)).toBe('#4da3ff');
  });

  it('draws again, paths and all, when the system switches between light and dark', async () => {
    const listeners: (() => void)[] = [];
    const removed: (() => void)[] = [];
    vi.stubGlobal('matchMedia', (query: string) => ({
      matches: false,
      media: query,
      addEventListener: (_: string, f: () => void) => listeners.push(f),
      removeEventListener: (_: string, f: () => void) => removed.push(f),
    }));
    try {
      await render({});
      made[0].redraws.length = 0;
      expect(listeners).toHaveLength(1);
      listeners[0]();
      expect(made[0].redraws).toEqual([true]);
      unmount(mounted!);
      mounted = undefined;
      expect(removed).toEqual(listeners);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('draws again, paths and all, when another theme is chosen, and stops following when it goes', async () => {
    await render({});
    made[0].redraws.length = 0;
    document.documentElement.setAttribute('data-theme', 'dark');
    await Promise.resolve();
    expect(made[0].redraws).toEqual([true]);
    unmount(mounted!);
    mounted = undefined;
    document.documentElement.removeAttribute('data-theme');
    await Promise.resolve();
    expect(made[0].redraws).toEqual([true]);
  });

  it("puts an event's label left of its line at the plot's right edge, inside the chart", async () => {
    // The fake plot is 1200 px wide from the range's start, a second a pixel.
    const t = await render({ until: 2200, marks: [{ key: 'e1', at: 2195, label: 'snapshot' }] });
    const label = t.querySelector<HTMLElement>('.label')!;
    expect(parseFloat(label.style.left)).toBeLessThan(1195);
    expect(parseFloat(label.style.left) + 'snapshot'.length * 6.5 + 10).toBeLessThanOrEqual(1195);
  });

  it('steps its y axis so no two ticks read alike', async () => {
    await render({ unit: 'rows/s', points: [] });
    const y = made[0].opts.axes[1] as unknown as { incrs: number[]; values: (u: unknown, t: number[], i: number, s: number, incr: number) => string[] };
    expect(y.incrs[0]).toBe(1);
    expect(y.values(made[0], [0, 1], 1, 30, 1)).toEqual(['0/s', '1/s']);
    made.length = 0;
    unmount(mounted!);
    mounted = undefined;
    await render({ unit: 'seconds' });
    const s = made[0].opts.axes[1] as unknown as { incrs?: number[]; values: (u: unknown, t: number[], i: number, s: number, incr: number) => string[] };
    expect(s.incrs).toBeUndefined();
    expect(s.values(made[0], [1, 1.5, 2], 1, 30, 0.5)).toEqual(['1.0 s', '1.5 s', '2.0 s']);
  });

  it('labels its time axis in 24-hour clocks', async () => {
    await render({});
    const x = made[0].opts.axes[0] as unknown as { values: (u: unknown, t: number[], i: number, s: number, incr: number) => string[] };
    const t = new Date(2026, 11, 3, 18, 0).getTime() / 1000;
    expect(x.values(made[0], [t, t + 3600], 0, 50, 3600)).toEqual(['18:00\n12-03', '19:00']);
  });

  it('lets uPlot go when it goes', async () => {
    await render({});
    unmount(mounted!);
    mounted = undefined;
    expect(made[0].destroyed).toBe(true);
  });
});
