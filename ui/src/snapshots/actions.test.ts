import { describe, expect, it } from 'vitest';
import { jobs } from './fixtures';
import { NO_TRUNCATE, sinkWords } from '../model/sinks';
import { cancelLines, canCancel, canRetry, retried, retryLines, retryTables } from './actions';

const running = () => jobs()[1];

describe("a job's actions", () => {
  it('cancel says what becomes of each table: copied, halted again, or as it was', () => {
    expect(cancelLines(running(), 'n1')).toEqual([
      'customers restarts on n1 to end it: its copy stops at once, and the pipeline keeps streaming.',
      'public.accounts stays copied.',
      'public.entries halts (COPY_CANCELLED): the job emptied it first, so lake readers see it partly copied until a new job copies it.',
      'public.balances stays as it was before the job.',
      'Retry later starts a new job of the tables not copied, with the same options.',
    ]);
    // A table the job brought back from a halt halts again; a stopped pipeline ends the job at its start.
    const back = { ...jobs()[2], tables: [{ ...jobs()[2].tables[0], from_halt: 'TABLE_DROPPED' }] };
    expect(cancelLines(back, null)).toEqual([
      'orders-pg ends it at its next start: no node runs it now.',
      'public.order_items halts again (COPY_CANCELLED): the job was bringing it back from a halt.',
      'Retry later starts a new job of the tables not copied, with the same options.',
    ]);
  });

  it("cancel names a table the pipeline goes on copying, and one the job's copy left with older rows", () => {
    const j = running();
    const [copied, entries, balances] = j.tables;
    // A table the pipeline owes a copy: also when the job emptied it.
    const own = { ...entries, if_cancelled: 'own_copy' as const };
    expect(cancelLines({ ...j, tables: [copied, own, balances] }, 'n1').slice(1, 4)).toEqual([
      'public.accounts stays copied.',
      "public.entries isn't whole without the job's copy: the pipeline goes on copying it, or, under snapshot mode never, warns of the gap. A table the config leaves out waits until it is back.",
      'public.balances stays as it was before the job.',
    ]);
    // A Kafka topic replayed over a mirror.
    const halts = { ...entries, if_cancelled: 'halts' as const };
    const replay = { ...j, truncate: false, tables: [copied, halts, balances] };
    expect(cancelLines(replay, 'n1', sinkWords('kafka', 'mirror')).slice(2, 4)).toEqual([
      'public.entries halts (COPY_CANCELLED): until a new job copies it, rows may be missing or hold older values.',
      'public.balances stays as it was before the job.',
    ]);
    // Several of each, and each table in one line only: a cleared halt or a truncate says why it halts.
    const two = (t: typeof entries) => [t, { ...t, table: 'public.balances' }];
    expect(cancelLines({ ...j, tables: two(own) }, 'n1').slice(1, -1)).toEqual([
      "public.entries, public.balances aren't whole without the job's copy: the pipeline goes on copying them, or, under snapshot mode never, warns of the gap. A table the config leaves out waits until it is back.",
    ]);
    expect(cancelLines({ ...replay, tables: two(halts) }, 'n1').slice(1, -1)).toEqual([
      'public.entries, public.balances halt (COPY_CANCELLED): until a new job copies them, rows may be missing or hold older values.',
    ]);
    const back = { ...halts, table: 'public.balances', from_halt: 'TABLE_DROPPED' };
    expect(cancelLines({ ...j, tables: [halts, back] }, 'n1').slice(1, -1)).toEqual([
      'public.balances halts again (COPY_CANCELLED): the job was bringing it back from a halt.',
      'public.entries halts (COPY_CANCELLED): the job emptied it first, so lake readers see it partly copied until a new job copies it.',
    ]);
  });

  it('retry copies the tables not copied, or all, truncating as the job did unless asked', () => {
    const cancelled = jobs()[4];
    expect(retryTables(running(), 'not_copied')).toEqual(['public.entries', 'public.balances']);
    expect(retryTables(running(), 'all')).toEqual(['public.accounts', 'public.entries', 'public.balances']);
    expect(retryLines(cancelled, 'not_copied', false, 'n1')).toEqual([
      'A new job copies public.contacts again; customers restarts on n1 to take it, then keeps streaming.',
      'Without truncate, lake readers see each table as it is while it copies; rows deleted at the source meanwhile stay in Delta.',
      'It is recorded as retrying 34564c36, and its page links the two.',
    ]);
    const done = jobs()[5];
    expect(retryTables(done, 'not_copied')).toEqual([]);
    expect(retryLines(done, 'all', true, null)[0]).toBe('A new job copies public.order_items again; orders-pg restarts to take it, then keeps streaming.');
    expect(retryLines(done, 'all', true, null)[1]).toBe('Truncate empties each table first: lake readers see it empty or partly copied until its copy ends.');
  });

  it('offers cancel while the job runs or waits, and retry once it ended', () => {
    expect(jobs().map((j) => [j.status, canCancel(j), canRetry(j)])).toEqual([
      ['queued', true, false],
      ['running', true, false],
      ['running', true, false],
      ['failed', false, true],
      ['cancelled', false, true],
      ['completed', false, true],
    ]);
    expect(canCancel({ ...running(), status: 'cancelling' })).toBe(false);
  });

  it('records each as the server does', () => {
    const s = { name: 'Oleksii', role: 'operator' as const };
    expect([retried('cancel', s), retried('retry', s)]).toEqual(['cancelled by Oleksii (operator)', 'retried by Oleksii (operator)']);
  });

  it("speaks of the job's tables in their sink's words: a Kafka mirror's retry takes no truncate", () => {
    const done = jobs()[5];
    const lines = retryLines(done, 'all', true, null, sinkWords('kafka', 'mirror'));
    expect(lines[1]).toMatch(/their keys' latest messages/);
    expect(lines[2]).toBe(NO_TRUNCATE);
    expect(cancelLines(running(), 'n1', sinkWords('object_store'))[2]).toBe(
      'public.entries halts (COPY_CANCELLED): the job appended its truncate event first, so readers see it emptied, then partly copied, until a new job copies it.',
    );
  });
});
