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

  it("says a Kafka mirror's truncate halted the table and wrote nothing, not that it was emptied", () => {
    const words = sinkWords('kafka', 'mirror');
    expect(words.emptied(false)).toBe(
      "the job's truncate halted it and wrote nothing (an upsert topic can't be emptied), so its topic keeps the messages",
    );
    expect(words.emptied(true)).toMatch(/^the job's truncate halted them and wrote nothing .*their topics keep the messages$/);
    expect(sinkWords('kafka', 'changelog').emptied(false)).toMatch(/appended its truncate event first/);
  });

  it('reads well of one table and of each, in every set that takes a truncate', () => {
    expect(sinkWords('kafka', 'mirror').keeps('the table')).toBe(
      "The copy writes the rows of the table as their keys' latest messages; a row deleted at the source meanwhile keeps its last message (no tombstone).",
    );
    expect(sinkWords('kafka', 'mirror').keeps('each table')).toMatch(/^The copy writes the rows of each table as their keys' latest messages;/);
    expect(sinkWords('kafka', 'mirror').keeps('each table')).not.toMatch(/each of/);
    expect(sinkWords('kafka', 'changelog').truncates?.('each table')).toMatch(/consumers take the t as each table emptied\./);
    expect(sinkWords('kafka', 'changelog').truncates?.('the table')).toMatch(/consumers take the t as the table emptied\./);
  });
});
