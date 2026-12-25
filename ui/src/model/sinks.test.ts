import { describe, expect, it } from 'vitest';
import { modeOf, sinkWords } from './sinks';

describe("a sink's words", () => {
  it("takes a sink's write mode, else its type's default: a node before 1.4.0 names none", () => {
    expect(modeOf({ type: 'delta' })).toBe('mirror');
    expect(modeOf({ type: 'object_store' })).toBe('changelog');
    expect(modeOf({ type: 'kafka' })).toBe('changelog');
    expect(modeOf({ type: 'kafka', write_mode: 'mirror' })).toBe('mirror');
    expect(modeOf(undefined)).toBe('mirror');
  });

  it("speaks of each sink and mode in its own terms; only a Kafka mirror's job takes no truncate", () => {
    expect(sinkWords(undefined)).toBe(sinkWords('delta', 'mirror'));
    expect(sinkWords('delta').keeps('the table')).toBe(
      'Without truncate, lake readers see the table as it is while it copies; rows deleted at the source meanwhile stay in Delta.',
    );
    expect(sinkWords('delta', 'changelog').truncates?.('each table')).toBe(
      'Truncate first appends a truncate event (T), then the copy\'s rows (r): a reader that replays the log takes the T as each table emptied.',
    );
    expect([sinkWords('object_store').none, sinkWords('kafka').none]).toEqual(['no files yet', 'no messages yet']);
    expect(sinkWords('kafka', 'mirror').truncates).toBeNull();
    expect(sinkWords('kafka', 'changelog').truncates).not.toBeNull();
    expect(sinkWords('kafka').readers).toBe('consumers');
    // A fix that names Delta is the Delta sink's alone.
    for (const [type, mode] of [['object_store', undefined], ['kafka', 'mirror'], ['kafka', 'changelog']] as const) {
      for (const fix of Object.values(sinkWords(type, mode).fixes)) expect(fix).not.toMatch(/Delta/);
    }
    expect(sinkWords('delta').fixes.SCHEMA_MISMATCH).toMatch(/drop the Delta table/);
  });
});
