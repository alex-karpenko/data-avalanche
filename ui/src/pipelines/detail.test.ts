import { describe, expect, it } from 'vitest';
import { stamp } from '../lib/format';
import { event, facts, iso, NOW, table } from '../model/fixtures';
import type { Figures, SinkAt, SourceAt } from '../model/types';
import { activity, codeLink, header, marks, position, retrying, sinkLines, snapshotPanel, sourceLines, tableLines } from './detail';
import { detail, events, jobs, liveFigures } from './fixtures';

const lease = () => facts().cluster!.pipelines[0];

describe("a pipeline's page", () => {
  it('says why it retries: a reconnect first, then a failing call, from its figures before its status', () => {
    const fig = liveFigures();
    expect(retrying(fig, detail())).toBeNull();
    fig.worker = { lag_seconds: null, degraded: 'transient sink failure: Topic authorization failed' };
    expect(retrying(fig, detail())).toBe('Retrying: transient sink failure: Topic authorization failed');
    fig.worker.reconnecting = 'transient source error: connection refused';
    expect(retrying(fig, detail())).toBe('Reconnecting to the source: transient source error: connection refused');
    // A worker's figures win over the status: it no longer retries.
    fig.worker = { lag_seconds: 1, degraded: null };
    expect(retrying(fig, detail({ degraded: 'transient source error: x' }))).toBeNull();
    // No worker's figures (the owner not asked yet): the status says it.
    expect(retrying(null, detail({ degraded: 'transient source error: x' }))).toBe('Retrying: transient source error: x');
    expect(retrying(null, null)).toBeNull();
  });

  it('says it retries only while it is starting or running, its figures\' state before its status\'s', () => {
    const failing = { lag_seconds: null, degraded: 'transient sink failure: Topic authorization failed' };
    const fig = (actual: Figures['actual']): Figures => ({ ...liveFigures(), actual, worker: failing });
    expect(retrying(fig('starting'), detail())).toBe('Retrying: transient sink failure: Topic authorization failed');
    for (const actual of ['error', 'paused', 'stopped'] as const) {
      expect(retrying(fig(actual), detail()), actual).toBeNull();
      expect(retrying(null, detail({ actual_state: actual, degraded: 'transient source error: x' })), actual).toBeNull();
    }
    // The figures' state wins: a status still `running` doesn't show a stopped worker's text.
    expect(retrying(fig('error'), detail({ actual_state: 'running' }))).toBeNull();
    expect(retrying(null, detail({ actual_state: 'starting', degraded: 'transient source error: x' }))).toBe(
      'Retrying: transient source error: x',
    );
  });

  it("links a halt code to its entry in the reference, anchored by the code in lower case", () => {
    expect(codeLink('WAL_SOURCE_CHANGED')).toBe('https://alex-karpenko.github.io/data-avalanche/reference/halt-codes/#wal_source_changed');
  });

  it("heads with its state, its route, its node, away from its owner, and its lease", () => {
    expect(header(detail(), undefined, liveFigures(), lease(), NOW)).toEqual({
      state: { label: '1 table halted', tone: 'red' },
      route: 'PostgreSQL orders → Delta lake/orders-pg',
      where: 'on n2 · away from owner n1 · lease epoch 2, expires in 8 s',
    });
  });

  it('says a lease expired when its end has passed, not that it expires in 0 s', () => {
    const where = (now: number) => header(detail(), undefined, liveFigures(), lease(), now)!.where;
    expect(where(NOW + 8_000)).toBe('on n2 · away from owner n1 · lease epoch 2, expired 0 s ago');
    expect(where(NOW + 23_000)).toBe('on n2 · away from owner n1 · lease epoch 2, expired 15 s ago');
    expect(where(NOW + 7_000)).toContain('expires in 1 s');
  });

  it("counts nothing down once the cluster's read fails: its lease's end is only what the last read saw", () => {
    const failed = { at: NOW - 30_000, error: 'HTTP 503' };
    expect(header(detail(), undefined, liveFigures(), lease(), NOW + 23_000, failed)!.where).toBe(
      'on n2 · away from owner n1 · lease epoch 2',
    );
    expect(header(detail(), undefined, liveFigures(), lease(), NOW, { at: NOW, error: null })!.where).toContain('expires in 8 s');
  });

  it('says a released lease is released, with no epoch to count down', () => {
    const d = detail({ holder: { ...detail().holder!, released: true } });
    expect(header(d, undefined, null, undefined, NOW)!.where).toBe('lease released');
  });

  it("heads with its list row's alone until its own read, and says when no node holds it", () => {
    const item = { ...facts().pipelines[3], holder: null };
    expect(header(null, item, null, undefined, NOW)).toEqual({
      state: { label: 'running', tone: 'green' },
      route: 'PostgreSQL crm → Delta lake/customers',
      where: 'no node holds its lease',
    });
    expect(header(null, undefined, null, undefined, NOW)).toBeNull();
  });

  it('lists its tables halted first, with figures, cost, and their last schema change', () => {
    const lines = tableLines('orders-pg', liveFigures(), detail(), events(), NOW);
    expect(lines.map((t) => [t.table, t.state.label, t.changes, t.version, t.files, t.schema])).toEqual([
      ['public.refunds', 'halted', 0, 2210, null, "amount changed int → text, which can't be applied in place"],
      ['public.orders', 'running', 1840, 18044, '6 of 820', 'public.orders: column reason added'],
    ]);
    expect(lines[0].href).toBe('/ui/tables/orders-pg/public.refunds');
  });

  it('lists the halts storage keeps while no worker shows its tables', () => {
    const lines = tableLines('orders-pg', null, detail(), [], NOW);
    expect(lines.map((t) => [t.table, t.state.label, t.changes, t.schema])).toEqual([
      ['public.refunds', 'halted', null, "amount changed int → text, which can't be applied in place"],
    ]);
  });

  it("names a MySQL pipeline's tables as its figures do, however storage and events spell them", () => {
    const base = detail();
    const d = detail({
      id: 'billing-mysql',
      source: { type: 'mysql', host: 'mysql-8', port: 3306, db: 'billing' },
      halted_tables: [{ table: 'billing.refunds', code: 'UNSAFE_DDL', detail: 'refused', since: base.halted_tables[0].since }],
    });
    // Storage's halts carry `db.table`.
    expect(tableLines('billing-mysql', null, d, [], NOW).map((t) => [t.table, t.href])).toEqual([
      ['refunds', '/ui/tables/billing-mysql/refunds'],
    ]);
    // The figures carry the bare name; a schema event's object carries `db.table`.
    const fig = liveFigures();
    fig.source = { detail: { engine: 'mysql' } };
    const { pipeline: _p, ...invoices } = table('billing-mysql', 'invoices');
    fig.tables = [invoices];
    const schema = event({ kind: 'schema.applied', at: iso(NOW - 60_000), object: 'billing.invoices', text: 'billing.invoices: column note added' });
    const lines = tableLines('billing-mysql', fig, d, [schema], NOW);
    expect(lines.map((t) => [t.table, t.schema])).toEqual([['invoices', 'billing.invoices: column note added']]);
  });

  it("shows PostgreSQL's slot, WAL held against its limit, its WAL status, the restart and confirmed LSNs and the publication", () => {
    expect(sourceLines(undefined, liveFigures()).map((l) => [l.label, l.value, l.tone])).toEqual([
      ['Slot', 'da_orders active', 'normal'],
      ['WAL held', '210 MB of max_slot_wal_keep_size 3 GB', 'normal'],
      ['WAL status', 'reserved', 'normal'],
      ['Restart LSN', '3/A41C0000', 'normal'],
      ['Confirmed LSN', '3/A41C2B10', 'normal'],
      ['Publication', 'da_orders · 14 tables', 'normal'],
    ]);
    const f = liveFigures();
    f.source!.detail!.slot = { name: 'da_orders', active: false, confirmed_flush: null, wal_held_bytes: 2 * 1024 ** 3, wal_status: 'unreserved' };
    f.source!.detail!.publication = null;
    expect(sourceLines(undefined, f).map((l) => [l.value, l.tone])).toEqual([
      ['da_orders inactive', 'orange'],
      ['2 GB of max_slot_wal_keep_size 3 GB', 'orange'],
      ['unreserved', 'orange'],
      ['—', 'normal'],
      ['—', 'normal'],
      ['none by its name', 'red'],
    ]);
    f.source!.detail!.slot!.wal_status = 'lost';
    expect(sourceLines(undefined, f)[2]).toEqual({ label: 'WAL status', value: 'lost: the slot is invalidated, the pipeline must start afresh', tone: 'red' });
    f.source!.detail!.slot = null;
    expect(sourceLines(undefined, f).map((l) => l.label)).toEqual(['Slot', 'WAL held', 'Confirmed LSN', 'Publication']);
  });

  it('says where the source is before a worker reads it: the database and its address', () => {
    expect(sourceLines(facts().pipelines[0].source, null)).toEqual([{ label: 'Database', value: 'orders at pg-prod-replica:5432', tone: 'normal', wide: true }]);
    expect(sourceLines(facts().pipelines[0].source, liveFigures()).map((l) => l.label).slice(0, 2)).toEqual(['Database', 'Slot']);
  });

  it("shows MySQL's position, how long it keeps binlogs, and how far behind it reads; nothing without a worker", () => {
    const f = liveFigures();
    f.source = { detail: { engine: 'mysql', head: 'mysql-gtid:3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77', binlog_expire_seconds: 604_800 }, behind_seconds: 3.2 };
    expect(sourceLines(undefined, f).map((l) => [l.label, l.value])).toEqual([
      ['Position', '3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77'],
      ['Binlogs kept', '7d 0h'],
      ['Behind', '3 s'],
    ]);
    expect(sourceLines(undefined, { ...f, source: null })).toEqual([]);
    expect(position('binlog:mysql-bin.000042:1337')).toBe('mysql-bin.000042:1337');
  });

  it("shows MySQL's server, GTID mode and row image (red when not FULL); MariaDB has no GTID mode", () => {
    const f = liveFigures();
    f.source = {
      detail: { engine: 'mysql', head: 'mysql-gtid:3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77', binlog_expire_seconds: null, server: 'mysql', gtid_mode: 'ON', binlog_row_image: 'FULL', server_id: 7 },
      behind_seconds: null,
    };
    expect(sourceLines(undefined, f).map((l) => [l.label, l.value, l.tone])).toEqual([
      ['Server', 'MySQL · server id 7', 'normal'],
      ['Position', '3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77', 'normal'],
      ['GTID mode', 'ON', 'normal'],
      ['Row image', 'FULL', 'normal'],
      ['Binlogs kept', 'never expire', 'normal'],
      ['Behind', '—', 'normal'],
    ]);
    Object.assign(f.source.detail!, { server: 'mariadb', gtid_mode: null, binlog_row_image: 'MINIMAL', head: 'mariadb-gtid:0-1-77' });
    expect(sourceLines(undefined, f).map((l) => [l.label, l.value, l.tone])).toEqual([
      ['Server', 'MariaDB · server id 7', 'normal'],
      ['Position', '0-1-77', 'normal'],
      ['Row image', 'MINIMAL: FULL is required', 'red'],
      ['Binlogs kept', 'never expire', 'normal'],
      ['Behind', '—', 'normal'],
    ]);
  });

  it("shows a Kafka source's cluster, brokers, group, registry and each topic's lag, orange while a transaction holds a partition back", () => {
    const f = liveFigures();
    const part = (partition: number, position: number | null, high: number, stable: number) => ({
      partition,
      position,
      low_watermark: 0,
      high_watermark: high,
      last_stable: stable,
      lag: position === null ? null : stable - position,
    });
    f.source = {
      detail: {
        engine: 'kafka',
        cluster_id: 'MkU3OEVBNTcwNTJENDM2Qk',
        group: null,
        topics: [
          { topic: 'dbz.public.orders', table: 'public.orders', partitions: [part(0, 40, 52, 52), part(1, 10, 12, 12)] },
          { topic: 'dbz.public.items', table: 'public.items', partitions: [part(0, 5, 9, 6)] },
          { topic: 'dbz.public.new', table: 'public.new', partitions: [part(0, null, 3, 3)] },
        ],
      },
    };
    const at: SourceAt = {
      type: 'kafka',
      host: null,
      port: 0,
      db: null,
      detail: {
        brokers: ['k1:9092', 'k2:9092'],
        security_protocol: 'sasl_ssl',
        sasl_mechanism: 'scram-sha-512',
        topic: '{prefix}.{schema}.{table}',
        prefix: 'dbz',
        group: null,
        envelope: 'debezium',
        encoding: 'avro',
        registry: { url: 'https://registry:8081', subject_strategy: 'topic' },
      },
    };
    expect(sourceLines(at, f).map((l) => [l.label, l.value, l.tone])).toEqual([
      ['Brokers', 'k1:9092\nk2:9092', 'normal'],
      ['Security', 'sasl_ssl · scram-sha-512', 'normal'],
      ['Topics', 'dbz.{schema}.{table} · debezium, avro', 'normal'],
      ['Group', "none: offsets are kept in the pipeline's state only", 'normal'],
      ['Registry', 'https://registry:8081 · topic', 'normal'],
      ['Cluster', 'MkU3OEVBNTcwNTJENDM2Qk', 'normal'],
      ['dbz.public.orders', '2 partitions · lag 14', 'normal'],
      ['dbz.public.items', '1 partition · lag 1 · an open transaction holds back p0', 'orange'],
      ['dbz.public.new', '1 partition · not read yet', 'normal'],
    ]);
    // The brokers, the registry and the topics, whose names are long, take the panel's width.
    expect(sourceLines(at, f).filter((l) => l.wide).map((l) => l.label)).toEqual(['Brokers', 'Registry', 'dbz.public.orders', 'dbz.public.items', 'dbz.public.new']);
    // A client that signs in no way has no Security line; a source without its facts has no lines.
    const open: SourceAt = { ...at, detail: { ...at.detail!, security_protocol: undefined, sasl_mechanism: null } };
    expect(sourceLines(open, null).map((l) => l.label)).toEqual(['Brokers', 'Topics', 'Group', 'Registry']);
    expect(sourceLines({ ...at, detail: undefined }, null)).toEqual([]);
  });

  it("shows the sink's config facts and its own live figures, by sink", () => {
    const f = liveFigures();
    const kafka: SinkAt = {
      type: 'kafka',
      write_mode: 'changelog',
      bucket: null,
      prefix: 'shop',
      detail: {
        state: 's3://state/orders-pg/',
        brokers: ['k1:9092'],
        security_protocol: 'sasl_ssl',
        sasl_mechanism: 'scram-sha-512',
        topic: '{prefix}.{schema}.{table}',
        markers_topic: 'shop._data_avalanche_markers',
        transactional_id: 'data-avalanche-orders-pg',
        encoding: 'avro',
        compression: 'zstd',
        create_topics: true,
        partitions: 6,
        replication_factor: 3,
        registry: { url: 'https://registry:8081', subject_strategy: 'topic' },
      },
    };
    f.sink = {
      detail: {
        sink: 'kafka',
        transactional_id: 'data-avalanche-orders-pg',
        committed: 1200,
        aborted: 1,
        last_failure: { at: iso(NOW - 120_000), error: 'the producer was fenced', fenced: true },
        registry: { at: iso(NOW - 4_000), error: null },
      },
    };
    expect(sinkLines(kafka, f, NOW).map((l) => [l.label, l.value, l.tone])).toEqual([
      ['Brokers', 'k1:9092', 'normal'],
      ['Security', 'sasl_ssl · scram-sha-512', 'normal'],
      ['Topics', 'shop.{schema}.{table} · changelog · avro, zstd', 'normal'],
      ['Markers', 'shop._data_avalanche_markers', 'normal'],
      ['Transactional id', 'data-avalanche-orders-pg', 'normal'],
      ['Creates topics', '6 partitions × 3 replicas', 'normal'],
      ['Registry', 'https://registry:8081 · topic · reached 4 s ago', 'normal'],
      ['Transactions', '1200 committed · 1 aborted', 'orange'],
      ['Fenced', '2 min ago: the producer was fenced', 'red'],
      ['State', 's3://state/orders-pg/', 'normal'],
    ]);
    expect(sinkLines(kafka, f, NOW).filter((l) => l.wide).map((l) => l.label)).toEqual(['Brokers', 'Registry']);
    const files: SinkAt = {
      type: 'object_store',
      write_mode: 'changelog',
      bucket: 'lake',
      prefix: 'cdc',
      detail: {
        state: 's3://lake/cdc/.pipeline-state/',
        location: 's3://lake/cdc/',
        encoding: 'parquet',
        compression: 'zstd',
        layout: '<schema>/<table>/dt=<day>/part-<sequence>-e<epoch>.<ext>',
        marker: '<schema>/<table>/_data_avalanche/marker',
      },
    };
    f.sink = { detail: { sink: 'object_store', last_file: 's3://lake/cdc/public/orders/dt=2026-11-25/part-00000000000000000041-e0000000007.parquet', last_file_at: iso(NOW - 3_000) } };
    expect(sinkLines(files, f, NOW).map((l) => [l.label, l.value])).toEqual([
      ['Location', 's3://lake/cdc/'],
      ['Write mode', 'changelog'],
      ['Files', 'parquet, zstd'],
      ['Layout', '<schema>/<table>/dt=<day>/part-<sequence>-e<epoch>.<ext>'],
      ['Marker', '<schema>/<table>/_data_avalanche/marker'],
      ['Last file', 's3://lake/cdc/public/orders/dt=2026-11-25/part-00000000000000000041-e0000000007.parquet · 3 s ago'],
      ['State', 's3://lake/cdc/.pipeline-state/'],
    ]);
    const delta: SinkAt = { type: 'delta', bucket: 'lake', prefix: 'orders', detail: { state: 's3://lake/orders/.pipeline-state/', location: 's3://lake/orders/', checkpoint_interval: 10, partitioned: [] } };
    expect(sinkLines(delta, null, NOW).map((l) => [l.label, l.value])).toEqual([
      ['Location', 's3://lake/orders/'],
      ['Write mode', 'mirror'],
      ['Partitioned', 'no table'],
      ['Checkpoint', 'every 10 commits'],
      ['State', 's3://lake/orders/.pipeline-state/'],
    ]);
    expect(sinkLines({ ...delta, detail: undefined }, null, NOW)).toEqual([]);
    // One of each is singular; a size the config leaves out is the broker's.
    const one = { ...kafka, detail: { ...kafka.detail!, partitions: 1, replication_factor: null } };
    expect(sinkLines(one, null, NOW).find((l) => l.label === 'Creates topics')?.value).toBe("1 partition × the broker's replicas");
    const brokers = { ...kafka, detail: { ...kafka.detail!, partitions: null, replication_factor: 1 } };
    expect(sinkLines(brokers, null, NOW).find((l) => l.label === 'Creates topics')?.value).toBe("the broker's partitions × 1 replica");
    // Iceberg (v2) has neither Delta's partitioning nor its checkpoints.
    const iceberg: SinkAt = { type: 'iceberg', bucket: 'lake', prefix: 'orders', detail: { state: 's3://lake/orders/.pipeline-state/', location: 's3://lake/orders/' } };
    expect(sinkLines(iceberg, null, NOW).map((l) => l.label)).toEqual(['Location', 'Write mode', 'State']);
  });

  it("says a Kafka source's topic without partitions has none, not that they aren't read", () => {
    const f = liveFigures();
    f.source = { detail: { engine: 'kafka', cluster_id: null, group: null, topics: [{ topic: 'dbz.public.empty', table: 'public.empty', partitions: [] }] } };
    expect(sourceLines(undefined, f).at(-1)).toEqual({ label: 'dbz.public.empty', value: 'no partitions', tone: 'normal', wide: true });
  });

  it('shows the running job with its progress, and the three ended last', () => {
    const s = snapshotPanel(jobs(), NOW);
    expect(s.current).toEqual({
      job: '3d4e5f60',
      href: '/ui/snapshots/orders-pg~0192f0c47d5e7d5e8f0a1b2c3d4e5f60',
      what: `public.order_items · started by Oleksii ${new Date(Date.UTC(2026, 10, 25, 13, 10)).toTimeString().slice(0, 5)}`,
      note: 'backfill after the 12:40 outage',
      progress: '61% · 2.6 M of ~4.2 M rows · ETA 7m 0s · 41 k rows/s',
    });
    expect(s.earlier.map((j) => `${j.job} ${j.text}`)).toEqual(['4f5a6b7c cancelled by ci-bot 1 d ago', '3d4e9a17 ✓ 2 d ago']);
  });

  it("draws the last 6 hours' events it labels on the chart: actions carried out, halts, failovers, jobs", () => {
    const since = NOW / 1000 - 6 * 3600;
    expect(marks(events(), since).map((m) => m.label)).toEqual(['failover', 'public.refunds halted', 'snapshot', 'restarted']);
  });

  it('lists the activity, who did each action and why', () => {
    const lines = activity(events(), NOW);
    expect(lines[3]).toMatchObject({ text: 'started job 3d4e5f60 on orders-pg', who: 'Oleksii (operator)', note: 'backfill after the 12:40 outage' });
    expect(lines[0].when).toBe(stamp(Date.parse(events()[0].at), NOW));
  });
});
