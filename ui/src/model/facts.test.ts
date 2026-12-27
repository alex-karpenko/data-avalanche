import { describe, expect, it } from 'vitest';
import { route, tableSegment, tableSink } from './facts';
import { facts } from './fixtures';

describe('a pipeline\'s route', () => {
  it('names the source and the sink, short in a list and written out on its page', () => {
    const [orders, billing] = facts().pipelines;
    expect(route(orders)).toBe('PG orders@pg-prod-replica → Δ lake/orders-pg');
    expect(route(billing)).toBe('MY billing@mysql-8 → Δ lake/billing-mysql');
    expect(route(orders, true)).toBe('PostgreSQL orders@pg-prod-replica → Delta lake/orders-pg');
    const events = { ...orders, sink: { type: 'kafka' as const, bucket: null, prefix: 'shop' } };
    expect(route(events)).toBe('PG orders@pg-prod-replica → Kafka shop');
    const files = { ...orders, sink: { ...orders.sink, type: 'object_store' as const } };
    expect(route(files)).toBe('PG orders@pg-prod-replica → files lake/orders-pg');
    expect(route(files, true)).toBe('PostgreSQL orders@pg-prod-replica → Object store lake/orders-pg');
  });

  it('writes the lake path without the prefix\'s slashes', () => {
    const p = facts().pipelines[0];
    expect(route({ ...p, sink: { ...p.sink, prefix: '/orders/v2/' } })).toBe('PG orders@pg-prod-replica → Δ lake/orders/v2');
    expect(route({ ...p, sink: { ...p.sink, prefix: '' } })).toBe('PG orders@pg-prod-replica → Δ lake');
  });

  it("names a Kafka source by its prefix at its first broker, and a sink by its facts", () => {
    const [orders, billing] = facts().pipelines;
    const kafka = {
      ...orders,
      source: { type: 'kafka' as const, host: null, port: 0, db: null, detail: { brokers: ['k1:9092', 'k2:9092'], topic: '{prefix}.{schema}.{table}', prefix: 'dbz' } },
    };
    expect(route(kafka)).toBe('Kafka dbz@k1:9092 → Δ lake/orders-pg');
    expect(route({ ...kafka, source: { ...kafka.source, detail: undefined } })).toBe('Kafka → Δ lake/orders-pg');
    const events = {
      ...orders,
      sink: { type: 'kafka' as const, bucket: null, prefix: 'shop', detail: { state: 's3://s/', brokers: ['k1:9092'], topic: '{prefix}.{schema}.{table}' } },
    };
    expect(route(events, true)).toBe('PostgreSQL orders@pg-prod-replica → Kafka k1:9092 shop.{schema}.{table}');
    const files = {
      ...orders,
      sink: { ...orders.sink, type: 'object_store' as const, detail: { state: 's3://s/', location: 's3://lake/orders-pg/', encoding: 'parquet' } },
    };
    expect(route(files)).toBe('PG orders@pg-prod-replica → files lake/orders-pg (parquet)');
    expect(route(files, true)).toBe('PostgreSQL orders@pg-prod-replica → Object store s3://lake/orders-pg (parquet)');
    expect(tableSink(events, 'public.orders')).toBe('shop.public.orders');
    expect(tableSink(files, 'public.orders')).toBe('public/orders');
    expect(tableSink({ ...billing, sink: { ...billing.sink, detail: { state: 's3://s/' } } }, 'invoices')).toBe('billing/invoices');
    expect(tableSink(orders, 'public.orders')).toBeNull();
    // A folder's names are escaped as the sinks escape them; a topic's aren't.
    expect(tableSink(files, 'a/b.50%~x')).toBe('a~2Fb/50~25~7Ex');
    expect(tableSink(files, 'public.tab\tbed')).toBe('public/tab~09bed');
    const odd = { ...billing, source: { ...billing.source, db: '.pipeline-state' }, sink: { ...billing.sink, detail: { state: 's3://s/' } } };
    expect(tableSink(odd, 'invoices')).toBe('~2Epipeline-state/invoices');
    expect([tableSegment('..'), tableSegment('.'), tableSegment('a\u0085b')]).toEqual(['~2E~2E', '~2E', 'a~C2~85b']);
    expect(tableSink(files, 'public.naïve')).toBe('public/naïve');
    expect(tableSink(events, 'public.a-b')).toBe('shop.public.a-b');
  });
});
