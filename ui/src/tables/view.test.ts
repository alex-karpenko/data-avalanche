import { describe, expect, it } from 'vitest';
import { clock } from '../lib/format';
import { NOW } from '../model/fixtures';
import { tableDetail, tableFacts } from './fixtures';
import { modeOf, NO_TRUNCATE, sinkWords } from '../model/sinks';
import { columnRows, copies, copyLines, haltPanel, seedDetail, sinkFacts, sinkOf, tableHeader, wordsOf } from './view';

const MIN = 60_000;
/** The table's words in its sink's own write mode (the sink's default here). */
const W = (d: ReturnType<typeof tableDetail>) => wordsOf(d, modeOf({ type: d.sink_type ?? 'delta' }));
/** The table's live figures, streaming again. */
const streaming = () => ({ ...tableDetail().live!, state: 'streaming', halt: null });

describe("a table's page", () => {
  it('draws what the console knows of a table before its detail is read: its state, halt and Delta version', () => {
    const seed = seedDetail(tableFacts(), 'orders-pg', 'public.refunds')!;
    expect(tableHeader(seed, W(seed))).toEqual({ state: { label: 'halted', tone: 'red' }, where: 'in orders-pg (on n2) · Delta · version 2210' });
    expect(haltPanel(seed, NOW, W(seed))?.title).toBe(`Halted at ${clock(NOW - 26 * MIN)} · UNSAFE_DDL · 26m 0s · survives restarts and failovers`);
    expect([seed.columns, seed.jobs]).toEqual([[], []]);
    expect(seedDetail(tableFacts(), 'orders-pg', 'public.nope')).toBeNull();
  });

  it('says in its header where the table lives and how big it is', () => {
    expect(tableHeader(tableDetail(), W(tableDetail()))).toEqual({
      state: { label: 'halted', tone: 'red' },
      where: 'in orders-pg (on n2) · Delta s3://lake/orders/public/refunds · version 2210 · 1.9 M rows · 412 files, 3.1 GB · key id',
    });
    expect(tableHeader(tableDetail({ halt: null, live: streaming() }), W(tableDetail())).state).toEqual({ label: 'running', tone: 'green' });
    // The node couldn't be asked, Delta couldn't be read: the header says what it knows.
    const unread = tableDetail({ node: null, live: null, delta: null, delta_error: 'the read ran past 2 s' });
    expect(tableHeader(unread, W(unread))).toEqual({
      state: { label: 'halted', tone: 'red' },
      where: "in orders-pg · Delta couldn't be read: the read ran past 2 s · key id",
    });
    const none = tableDetail({ node: null, halt: null, live: null, delta: null, columns: [] });
    expect(tableHeader(none, W(none))).toEqual({ state: { label: 'not streamed now', tone: 'grey' }, where: 'in orders-pg · no Delta table yet' });
  });

  it("names the table's sink: an object-store table's files, a node before 1.3.0's Delta", () => {
    const files = tableDetail({ sink_type: 'object_store', halt: null, live: streaming() });
    expect(sinkOf(files)).toBe('Object store');
    expect(tableHeader(files, W(files)).where).toBe(
      'in orders-pg (on n2) · Object store s3://lake/orders/public/refunds · file sequence 2210 · 1.9 M rows · 412 files, 3.1 GB · key id',
    );
    expect(tableHeader({ ...files, delta: null }, W(files)).where).toBe('in orders-pg (on n2) · no files yet · key id');
    expect(sinkOf(tableDetail({ sink_type: undefined }))).toBe('Delta');
  });

  it("lists a topic's partitions, its messages as an offset span, its cleanup policy and subject; an object store's files", () => {
    const base = tableDetail({ sink_type: 'kafka', halt: null, live: streaming() });
    const topic = {
      ...base,
      delta: {
        ...base.delta!,
        detail: {
          sink: 'kafka' as const,
          topic: 'shop.public.refunds',
          partitions: [
            { partition: 0, low: 0, high: 7 },
            { partition: 1, low: 2, high: 40 },
          ],
          offset_span: 45,
          cleanup_policy: 'delete',
          subject: 'shop.public.refunds-value',
          subject_version: 3,
        },
      },
    };
    expect(sinkFacts(topic, 'changelog').map((l) => [l.label, l.value, l.tone])).toEqual([
      ['Topic', 'shop.public.refunds', 'normal'],
      ['Partitions', 'p0 0–7 · p1 2–40', 'normal'],
      ['Messages', 'up to 45 (offsets)', 'normal'],
      ['Cleanup policy', 'delete', 'normal'],
      ['Subject', 'shop.public.refunds-value · version 3', 'normal'],
    ]);
    expect(sinkFacts(topic, 'mirror')[3]).toEqual({ label: 'Cleanup policy', value: 'delete: an upsert topic is compacted', tone: 'orange' });
    const gone = { ...topic, delta: { ...topic.delta, detail: { ...topic.delta.detail, partitions: [], offset_span: 0, cleanup_policy: null } } };
    expect(sinkFacts(gone, 'changelog').slice(1, 4).map((l) => [l.value, l.tone])).toEqual([
      ['none: the topic is gone', 'red'],
      ['up to 0 (offsets)', 'normal'],
      ['—', 'normal'],
    ]);
    const files = {
      ...base,
      sink_type: 'object_store' as const,
      delta: { ...base.delta!, detail: { sink: 'object_store' as const, last_file: 'dt=2026-11-25/part-00000000000000000041-e0000000007.parquet', today: 'dt=2026-11-25', today_files: 3, today_bytes: 3 * 1024 ** 2 } },
    };
    expect(sinkFacts(files, 'changelog').map((l) => [l.label, l.value])).toEqual([
      ['Newest file', 'dt=2026-11-25/part-00000000000000000041-e0000000007.parquet'],
      ['Today', 'dt=2026-11-25 · 3 files, 3 MB'],
    ]);
    const one = { ...files, delta: { ...files.delta, detail: { ...files.delta.detail, today_files: 1, today_bytes: 512 } } };
    expect(sinkFacts(one, 'changelog')[1].value).toBe('dt=2026-11-25 · 1 file, 512 bytes');
    // A mode not known yet (the list not read): no upsert topic's warning.
    expect(sinkFacts(topic, null)[3]).toEqual({ label: 'Cleanup policy', value: 'delete', tone: 'normal' });
    expect(sinkFacts(base, 'changelog')).toEqual([]);
  });

  it('says since when a halted table is halted, why, how to fix it, and what its copy brings back', () => {
    expect(haltPanel(tableDetail(), NOW, W(tableDetail()))).toEqual({
      title: `Halted at ${clock(NOW - 26 * MIN)} · UNSAFE_DDL · 26m 0s · survives restarts and failovers`,
      detail: tableDetail().halt!.detail,
      fix: sinkWords('delta').fixes.UNSAFE_DDL,
      dropped: `Changes to this table since ${clock(NOW - 26 * MIN)} are dropped, not queued: a copy is what brings it back. Rows deleted at the source meanwhile stay in Delta unless the copy truncates first.`,
    });
    expect(haltPanel(tableDetail({ halt: null, live: streaming() }), NOW, W(tableDetail()))).toBeNull();
    // A halt recorded before 1.1.0 has no time; a code the page doesn't know links the runbook alone.
    const old = haltPanel(tableDetail({ halt: { code: 'SOMETHING_NEW', detail: 'd', at: '', since: null, copy: false } }), NOW, W(tableDetail()))!;
    expect(old.title).toBe('Halted · SOMETHING_NEW · survives restarts and failovers');
    expect(old.fix).toBe('See the runbook for this code.');
    expect(old.dropped).toMatch(/^Changes to this table since its halt are dropped/);
  });

  it("lists its columns at the source against Delta's, the key marked", () => {
    expect(columnRows(tableDetail().columns, W(tableDetail()))).toEqual([
      { name: 'id', key: true, source: 'bigint', delta: 'long', state: { label: '', tone: 'normal' } },
      { name: 'order_id', key: false, source: 'bigint', delta: 'long', state: { label: '', tone: 'normal' } },
      { name: 'amount', key: false, source: 'text', delta: 'integer', state: { label: '', tone: 'normal' } },
      { name: 'reason', key: false, source: 'varchar(200)', delta: '—', state: { label: 'not in Delta yet', tone: 'orange' } },
      { name: 'legacy_flag', key: false, source: '—', delta: 'boolean', state: { label: 'soft-dropped: kept, written NULL', tone: 'grey' } },
      { name: '_op', key: false, source: '—', delta: 'string', state: { label: 'lineage', tone: 'grey' } },
    ]);
  });

  it('lists the jobs that copied it, the newest first, each linking its page', () => {
    expect(copies(tableDetail().jobs, NOW)).toEqual([
      { job: '19b35e98', href: '/ui/snapshots/orders-pg~0192aa527d5e7d5e8f0a1b2c19b35e98', text: '✓ 58 d ago · 1.7 M rows · took 6m 0s · by Oleksii' },
      { job: 'd0e14adb', href: '/ui/snapshots/orders-pg~01914c2b7d5e7d5e8f0a1b2cd0e14adb', text: 'cancelled 74 d ago · 120 k rows · truncate · by ci-bot "wrong table"' },
    ]);
  });

  it("says what copying it again does: a halted one's halt is cleared", () => {
    const d = tableDetail();
    expect(copyLines(d, false, W(d))).toEqual([
      "The job clears the halt, takes public.refunds's schema from the source and copies the table; orders-pg restarts on n2 to take it, then keeps streaming.",
      'Without truncate, lake readers see the table as it is while it copies; rows deleted at the source meanwhile stay in Delta.',
    ]);
    const running = tableDetail({ halt: null, live: streaming(), node: null });
    expect(copyLines(running, true, W(running))).toEqual([
      'A job copies public.refunds again from the source; orders-pg restarts to take it, then keeps streaming.',
      'Truncate empties the table first: lake readers see it empty or partly copied until its copy ends.',
    ]);
  });

  it("speaks of a Kafka table in Kafka's terms: its messages, its fixes, a mirror's copy without truncate", () => {
    const upserts = tableDetail({ sink_type: 'kafka', delta: null });
    const mirror = wordsOf(upserts, 'mirror');
    expect(tableHeader(upserts, mirror).where).toBe('in orders-pg (on n2) · no messages yet · key id');
    const states = columnRows(upserts.columns, mirror).map((c) => c.state.label);
    expect(states).toContain('not in the messages yet');
    const panel = haltPanel(upserts, NOW, mirror)!;
    expect(panel.fix).toBe(sinkWords('kafka', 'mirror').fixes.UNSAFE_DDL);
    expect(panel.fix).toMatch(/start the table afresh in Kafka/);
    expect(panel.dropped).toMatch(/keeps its last message: an upsert topic can't be emptied\.$/);
    // A mirror's job takes no truncate: the dialog says why, whatever the box was.
    expect(copyLines(upserts, true, mirror)).toEqual([
      "The job clears the halt, takes public.refunds's schema from the source and copies the table; orders-pg restarts on n2 to take it, then keeps streaming.",
      "The copy writes the rows of the table as their keys' latest messages; a row deleted at the source meanwhile keeps its last message (no tombstone).",
      NO_TRUNCATE,
    ]);
    // A changelog topic takes a truncate's event.
    expect(copyLines(upserts, true, wordsOf(upserts, 'changelog'))[1]).toMatch(/^Truncate first writes a truncate event \(op t\)/);
    expect(copyLines(upserts, true, W(upserts))).toHaveLength(2);
  });

  it("speaks of a changelog's copy as events appended, not rows replaced", () => {
    const files = tableDetail({ sink_type: 'object_store' });
    expect(copyLines(files, false, W(files))[1]).toBe(
      "Without truncate, the copy appends the table's rows to the table's files as snapshot events (r): a row deleted at the source meanwhile gets no delete event.",
    );
    expect(copyLines(files, true, W(files))[1]).toBe(
      "Truncate first appends a truncate event (T) to the table's files, then the copy's rows (r): a reader that replays the log takes the T as the table emptied.",
    );
    expect(haltPanel(files, NOW, W(files))!.fix).toBe(sinkWords('object_store').fixes.UNSAFE_DDL);
    const log = tableDetail();
    expect(copyLines(log, false, wordsOf(log, 'changelog'))[1]).toBe(
      "Without truncate, the copy appends the table's rows as snapshot events (r): a row deleted at the source meanwhile gets no delete event.",
    );
    expect(columnRows(log.columns, wordsOf(log, 'changelog')).map((c) => c.state.label)).toContain('not in Delta yet');
  });
});
