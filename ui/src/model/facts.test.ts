import { describe, expect, it } from 'vitest';
import { endText, route, sinkEnd, sourceEnd, tableSegment, tableSink } from './facts';
import { facts, SINKS, SOURCES } from './fixtures';

describe('a pipeline\'s route', () => {
  it('names the source and the sink, their addresses left to its page', () => {
    const [orders, billing] = facts().pipelines;
    expect(route(orders)).toBe('PostgreSQL orders → Delta lake/orders-pg');
    expect(route(billing)).toBe('MySQL billing → Delta lake/billing-mysql');
    // A node before 1.5.0 sends no facts.
    expect(route({ ...orders, sink: { type: 'kafka', bucket: null, prefix: 'shop' } })).toBe('PostgreSQL orders → Kafka shop');
    expect(route({ ...orders, sink: { ...orders.sink, type: 'object_store' } })).toBe('PostgreSQL orders → Object store lake/orders-pg');
  });

  it('writes the lake path without the prefix\'s slashes', () => {
    const p = facts().pipelines[0];
    expect(sinkEnd({ ...p.sink, prefix: '/orders/v2/' }).name).toBe('lake/orders/v2');
    expect(sinkEnd({ ...p.sink, prefix: '' }).name).toBe('lake');
  });

  it("names Kafka by its prefix, else by the topic template that takes none; the object store with its encoding", () => {
    expect(sourceEnd(SOURCES.kafka)).toEqual({ kind: 'Kafka', name: 'dbz' });
    expect(sourceEnd({ ...SOURCES.kafka, detail: { topic: 'cdc-{table}', prefix: null } }).name).toBe('cdc-{table}');
    expect(endText(sourceEnd({ ...SOURCES.kafka, detail: undefined }))).toBe('Kafka');
    expect(sinkEnd(SINKS.kafka)).toEqual({ kind: 'Kafka', name: 'shop' });
    expect(sinkEnd({ ...SINKS.kafka, detail: { state: 's3://s/', topic: 'cdc.{table}' } }).name).toBe('cdc.{table}');
    expect(sinkEnd(SINKS.object_store).name).toBe('lake/shop-files (parquet)');
  });
});

describe('a table in its sink', () => {
  it('is its topic, or its folder with its names escaped as the sinks escape them', () => {
    const [orders, billing] = facts().pipelines;
    const events = { ...orders, sink: SINKS.kafka };
    const files = { ...orders, sink: SINKS.object_store };
    expect(tableSink(events, 'public.orders')).toBe('shop.public.orders');
    expect(tableSink(files, 'public.orders')).toBe('public/orders');
    expect(tableSink({ ...billing, sink: { ...billing.sink, detail: { state: 's3://s/' } } }, 'invoices')).toBe('billing/invoices');
    expect(tableSink(orders, 'public.orders')).toBeNull();
    // A topic's name is never escaped.
    expect(tableSink(files, 'a/b.50%~x')).toBe('a~2Fb/50~25~7Ex');
    expect(tableSink(files, 'public.tab\tbed')).toBe('public/tab~09bed');
    const odd = { ...billing, source: { ...billing.source, db: '.pipeline-state' }, sink: { ...billing.sink, detail: { state: 's3://s/' } } };
    expect(tableSink(odd, 'invoices')).toBe('~2Epipeline-state/invoices');
    expect([tableSegment('..'), tableSegment('.'), tableSegment('a\u0085b')]).toEqual(['~2E~2E', '~2E', 'a~C2~85b']);
    expect(tableSink(files, 'public.naïve')).toBe('public/naïve');
    expect(tableSink(events, 'public.a-b')).toBe('shop.public.a-b');
  });
});
