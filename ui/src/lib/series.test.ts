import { describe, expect, it } from 'vitest';
import {
  axisIncrs,
  axisValue,
  CHAR_PX,
  timeTicks,
  compact,
  drawOverlay,
  formatValue,
  LABEL_PAD_PX,
  LABEL_ROWS,
  markNear,
  placeLabels,
  type Pen,
} from './series';

const x = (t: number) => t; // a second a pixel

describe("a chart's event labels", () => {
  it('stack on the next line when they would overlap, and keep to the range', () => {
    const wide = 'failover'.length * CHAR_PX + LABEL_PAD_PX;
    const placed = placeLabels(
      [
        { key: 'c', at: 120, label: 'snapshot' },
        { key: 'a', at: 100, label: 'failover' },
        { key: 'd', at: 100 + wide, label: 'restarted' },
        { key: 'early', at: 10, label: 'before the range' },
      ],
      x,
      50,
      1000,
    );
    expect(placed.map((p) => [p.key, p.x, p.row])).toEqual([
      ['a', 100, 0],
      ['c', 120, 1],
      ['d', 100 + wide, 0],
    ]);
  });

  it(`go on the last of ${LABEL_ROWS} lines once every line is taken`, () => {
    const marks = Array.from({ length: LABEL_ROWS + 2 }, (_, i) => ({ key: `m${i}`, at: 100 + i, label: 'halted' }));
    expect(placeLabels(marks, x, 0, 1000).map((p) => p.row)).toEqual([0, 1, 2, 2, 2]);
  });

  it("sit left of their line where they'd run past the plot's right edge, and stack as they sit", () => {
    const wide = (label: string) => label.length * CHAR_PX + LABEL_PAD_PX;
    const placed = placeLabels(
      [
        { key: 'mid', at: 500, label: 'restarted' },
        { key: 'edge', at: 990, label: 'snapshot' },
        { key: 'near', at: 985, label: 'failover' },
      ],
      x,
      0,
      1000,
      1000,
    );
    expect(placed.map((p) => [p.key, p.x, p.left, p.row])).toEqual([
      ['mid', 500, 500, 0],
      // Both end at their lines; the later overlaps the earlier, so it takes the next line.
      ['near', 985, 985 - wide('failover'), 0],
      ['edge', 990, 990 - wide('snapshot'), 1],
    ]);
    expect(placed.every((p) => p.left + wide(p.label) <= 1000)).toBe(true);
    // No width given: every label to the right of its line, as before.
    expect(placeLabels([{ key: 'edge', at: 990, label: 'snapshot' }], x, 0, 1000)[0].left).toBe(990);
  });

  it('are hovered when the pointer is within 4 px of their line, the nearest first', () => {
    const placed = placeLabels(
      [
        { key: 'a', at: 100, label: 'a' },
        { key: 'b', at: 106, label: 'b' },
      ],
      x,
      0,
      1000,
    );
    expect(markNear(placed, 103)).toBe('a');
    expect(markNear(placed, 104)).toBe('b');
    expect(markNear(placed, 111)).toBeNull();
  });
});

describe("a chart's y axis", () => {
  // The ticks uPlot would draw from 0 to `max` taking `incr` steps.
  const ticks = (max: number, incr: number) => Array.from({ length: Math.floor(max / incr + 1e-9) + 1 }, (_, i) => +(i * incr).toFixed(6));

  it('steps whole numbers for counts and bytes, tenths for cores, as uPlot likes in its own', () => {
    for (const unit of ['rows/s', 'changes/min', 'files', 'bytes'] as const) {
      const incrs = axisIncrs(unit)!;
      expect(incrs[0]).toBe(1);
      expect(incrs.every((i) => Number.isInteger(i))).toBe(true);
      expect(incrs.slice(1).every((i, k) => i > incrs[k])).toBe(true);
    }
    expect(axisIncrs('cores')![0]).toBe(0.1);
    expect(axisIncrs('seconds')).toBeUndefined();
  });

  it('never writes two ticks alike: an empty rows/s chart reads 0/s and 1/s, not 0, 1/s, 1/s', () => {
    expect(ticks(1.1, axisIncrs('rows/s')![0]).map((v) => axisValue('rows/s', v, 1))).toEqual(['0/s', '1/s']);
    for (const incr of [0.2, 0.5]) {
      const labels = ticks(3, incr).map((v) => axisValue('seconds', v, incr));
      expect(new Set(labels).size).toBe(labels.length);
    }
    expect(ticks(2, 0.5).map((v) => axisValue('seconds', v, 0.5))).toEqual(['0 s', '500 ms', '1.0 s', '1.5 s', '2.0 s']);
    // Whole steps: as the readout writes them.
    expect([axisValue('seconds', 30, 10), axisValue('seconds', 300, 60), axisValue('rows/s', 41_000, 1000)]).toEqual(['30 s', '5m 0s', '41 k/s']);
  });
});

describe("a chart's time axis", () => {
  // Local times, as the page shows them: unix seconds.
  const at = (d: number, h: number, m: number, s = 0) => new Date(2026, 11, d, h, m, s).getTime() / 1000;

  it('writes 24-hour clocks, the date under the first tick and the first after midnight', () => {
    expect(timeTicks([at(3, 13, 45), at(3, 14, 0), at(3, 14, 15)], 900)).toEqual(['13:45\n12-03', '14:00', '14:15']);
    expect(timeTicks([at(3, 22, 0), at(3, 23, 0), at(4, 0, 0), at(4, 1, 0)], 3600)).toEqual(['22:00\n12-03', '23:00', '00:00\n12-04', '01:00']);
    expect(timeTicks([at(3, 18, 0), at(3, 21, 0)], 3 * 3600).join(' ')).not.toMatch(/am|pm/i);
  });

  it('writes seconds when the ticks are under a minute apart, and dates alone when a day or more', () => {
    expect(timeTicks([at(3, 18, 15, 30), at(3, 18, 15, 45)], 15)).toEqual(['18:15:30\n12-03', '18:15:45']);
    expect(timeTicks([at(1, 0, 0), at(2, 0, 0), at(3, 0, 0)], 86_400)).toEqual(['12-01', '12-02', '12-03']);
  });
});

describe("a chart's values", () => {
  it('are written in their units, short', () => {
    expect(formatValue('seconds', 94)).toBe('94 s');
    expect(formatValue('seconds', 252)).toBe('4m 12s');
    // A lease renewal, under a second: in milliseconds.
    expect(formatValue('seconds', 0.038)).toBe('38 ms');
    expect(formatValue('seconds', 0)).toBe('0 s');
    expect(formatValue('bytes', 210 * 1024 ** 2)).toBe('210 MB');
    expect(formatValue('rows/s', 41_200)).toBe('41 k/s');
    expect(formatValue('changes/min', 2_600_000)).toBe('2.6 M/min');
    expect(formatValue('files', 14)).toBe('14');
    expect(formatValue('cores', 0.62)).toBe('0.6');
    expect(compact(1_000_000)).toBe('1 M');
  });
});

describe("a chart's overlay", () => {
  function pen(): Pen & { lines: string[] } {
    const lines: string[] = [];
    let from = '';
    let dash: number[] = [];
    const p = {
      lines,
      lineWidth: 0,
      strokeStyle: '',
      save() {},
      restore() {},
      beginPath() {},
      setLineDash(d: number[]) {
        dash = d;
      },
      moveTo(x: number, y: number) {
        from = `${x},${y}`;
      },
      lineTo(x: number, y: number) {
        lines.push(`${from}→${x},${y} ${p.strokeStyle} w${p.lineWidth} [${dash.join(' ')}]`);
      },
      stroke() {},
    };
    return p;
  }

  it('draws the target dashed across, and each event dotted down, the hovered one wider', () => {
    const p = pen();
    const ink = { target: 'grey', mark: 'dim', hovered: 'blue' };
    drawOverlay(p, { left: 10, top: 5, width: 100, height: 50 }, 30, [{ key: 'a', x: 40 }, { key: 'b', x: 70 }], 'b', ink, 2);
    expect(p.lines).toEqual([
      '10,30→110,30 grey w2 [12 8]',
      '40,5→40,55 dim w2 [4 6]',
      '70,5→70,55 blue w4 [4 6]',
    ]);
  });

  it('draws no target without one', () => {
    const p = pen();
    drawOverlay(p, { left: 0, top: 0, width: 10, height: 10 }, null, [], null, { target: 't', mark: 'm', hovered: 'h' }, 1);
    expect(p.lines).toEqual([]);
  });
});
