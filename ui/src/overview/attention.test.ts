import { describe, expect, it } from 'vitest';
import { attention, DEFAULT_THRESHOLDS, lagTarget, lagTargets, shortJob, thresholds } from './attention';
import { event, facts, figures, iso, NOW } from '../model/fixtures';

const MIN = 60_000;
const GIB = 1024 ** 3;
const lines = (f = facts(), now = NOW) => attention(f, now).map((a) => `${a.severity} ${a.what}: ${a.why}`);

describe('needs attention', () => {
  it("lists mockup 01's cluster red, then orange, then yellow, the newest first", () => {
    expect(lines()).toEqual([
      "red orders-pg › public.refunds halted: amount changed int → text, which can't be applied in place",
      'orange billing-mysql lag 4m 12s: and rising (target 60 s)',
      'orange Snapshot f9a8b7c6 of billing-mysql failed: the source connection was lost',
      'orange Slot da_inventory holds 3.2 GB of WAL: 80% of max_slot_wal_keep_size · pipeline inventory',
      'yellow inventory paused: by Oleksii',
      'yellow Restart-only change waiting on n2: globals.api.address',
      'yellow n3 runs config generation 41: the cluster is on 42',
    ]);
    const [halt, lag] = attention(facts(), NOW);
    expect([halt.since, halt.href]).toEqual([NOW - 12 * MIN, '/ui/tables/orders-pg/public.refunds']);
    expect([lag.since, lag.href]).toEqual([NOW - 10 * MIN, '/ui/pipelines/billing-mysql']);
  });

  it('says when a pipeline errs, a lease has no holder, a node is down, or one is out of reach', () => {
    const f = facts();
    f.figures['billing-mysql'].actual = 'error';
    f.figures['billing-mysql'].error = 'the slot was invalidated';
    f.cluster!.pipelines[3].holder = null;
    f.unheld = { customers: NOW - 40_000 };
    f.cluster!.members[2].suspect = true;
    f.unreachable = { n2: NOW - 40_000 };
    f.figures['orders-pg'].worker!.degraded = 'a commit failed: 503 from the store';
    f.leaseLosses.unshift(event({ kind: 'lease.takeover', at: iso(NOW - 5 * MIN), pipeline: 'customers', text: 'customers taken over from n1 by n3' }));
    expect(lines(f).filter((l) => !l.includes('refunds') && !l.startsWith('yellow'))).toEqual([
      'red customers has no node running it: no node holds its lease',
      'red billing-mysql stopped by an error: the slot was invalidated',
      "red n3 is down: the other nodes' probes get no answer",
      "orange n2 doesn't answer the console: its pipelines show as last known",
      'orange customers failed over: customers taken over from n1 by n3',
      'orange billing-mysql lag 4m 12s: and rising (target 60 s)',
      'orange Snapshot f9a8b7c6 of billing-mysql failed: the source connection was lost',
      'orange Slot da_inventory holds 3.2 GB of WAL: 80% of max_slot_wal_keep_size · pipeline inventory',
      "orange orders-pg can't commit: a commit failed: 503 from the store",
    ]);
  });

  it('keeps to its thresholds', () => {
    const quiet = (change: (f: ReturnType<typeof facts>) => void) => {
      const f = facts();
      change(f);
      return lines(f);
    };
    // The target itself isn't over it; over it but falling isn't rising.
    expect(quiet((f) => (f.figures['billing-mysql'].worker!.lag_seconds = 60)).join()).not.toContain('lag');
    expect(
      quiet((f) => {
        f.lag['billing-mysql'] = f.lag['billing-mysql'].map(([t], i) => [t, 300 - i * 10]);
        f.figures['billing-mysql'].worker!.lag_seconds = 180;
      }).join(),
    ).not.toContain('lag');
    // Half of max_slot_wal_keep_size isn't past it; without a limit, 16 GB is the line.
    const slot = (held: number, limit: number | null) => (f: ReturnType<typeof facts>) => {
      f.figures.inventory.source = {
        detail: { engine: 'postgres', slot: { name: 'da_inventory', wal_held_bytes: held }, max_slot_wal_keep_size: limit },
      };
    };
    expect(quiet(slot(2 * GIB, 4 * GIB)).join()).not.toContain('Slot');
    expect(quiet(slot(16 * GIB, null)).join()).not.toContain('Slot');
    expect(quiet(slot(16 * GIB + 1, null)).join()).toContain('Slot da_inventory holds 16 GB of WAL: with no max_slot_wal_keep_size');
    // Paused under an hour ago, or by no person; a job failed over a day ago.
    expect(quiet((f) => (f.actions.inventory.at = iso(NOW - 59 * MIN))).join()).not.toContain('inventory paused');
    expect(quiet((f) => delete f.actions.inventory.actor).join()).not.toContain('inventory paused');
    expect(quiet((f) => (f.jobs[1].finished_at = iso(NOW - 25 * 60 * MIN))).join()).not.toContain('Snapshot');
    // A lease without a holder for under 30 s is a hand-over; seen only now, it's one too.
    const unheld = (since: number | null) => (f: ReturnType<typeof facts>) => {
      f.cluster!.pipelines[3].holder = null;
      if (since !== null) f.unheld = { customers: since };
    };
    expect(quiet(unheld(NOW - 29_000)).join()).not.toContain('no node running it');
    expect(quiet(unheld(null)).join()).not.toContain('no node running it');
    expect(quiet(unheld(NOW - 30_000)).join()).toContain('customers has no node running it');
    // A lease taken over two hours ago is history.
    expect(
      quiet((f) => f.leaseLosses.unshift(event({ kind: 'lease.lost', at: iso(NOW - 61 * MIN), pipeline: 'customers' }))).join(),
    ).not.toContain('lease');
  });

  it('lists a pipeline\'s lease losses in the last hour once: its newest, and how many', () => {
    const lease = (kind: string, minutes: number, pipeline: string | undefined, text: string) =>
      event({ kind, at: iso(NOW - minutes * MIN), pipeline, text });
    const f = facts();
    f.tables = [];
    f.figures = {};
    f.lag = {};
    f.jobs = [];
    f.unreachable = {};
    f.config = null;
    f.leaseLosses = [
      lease('lease.takeover', 40, 'customers', 'customers taken over from n3 by n2'),
      lease('lease.takeover', 5, 'customers', 'customers taken over from n1 by n3'),
      lease('lease.lost', 20, undefined, 'a lease was lost'),
    ];
    const orange = attention(f, NOW).filter((a) => a.severity === 'orange');
    expect(orange).toEqual([
      expect.objectContaining({
        what: 'customers failed over',
        why: 'customers taken over from n1 by n3 · 2 within 1 h',
        since: NOW - 5 * MIN,
        href: '/ui/pipelines/customers',
      }),
    ]);
    f.leaseLosses = [lease('lease.lost', 20, 'customers', 'customers lost its lease')];
    expect(attention(f, NOW)[0]).toMatchObject({ what: 'customers lost its lease', why: 'customers lost its lease' });
    expect(attention(f, NOW)).toHaveLength(1);
    f.leaseLosses = [lease('lease.lost', 20, undefined, 'a lease was lost')];
    expect(attention(f, NOW)).toEqual([]);
  });

  it("names a job by its uuid's last 8 characters, and links a node to its page", () => {
    const f = facts();
    f.cluster!.members[2].suspect = true;
    f.unreachable = { n2: NOW - 40_000 };
    const links = Object.fromEntries(attention(f, NOW).map((a) => [a.what, a.href]));
    expect(links).toMatchObject({
      'Snapshot f9a8b7c6 of billing-mysql failed': '/ui/snapshots/billing-mysql~019ab4f25b1e7f40a3c2d1e0f9a8b7c6',
      'n3 is down': '/ui/cluster/nodes/n3',
      "n2 doesn't answer the console": '/ui/cluster/nodes/n2',
      'n3 runs config generation 41': '/ui/cluster/nodes/n3',
    });
  });

  it("takes a node that doesn't answer the config read: no restart-only changes known", () => {
    const f = facts();
    // `GET /v1/config/nodes`' row for a member that doesn't answer within 2 s.
    f.config!.nodes[1] = { node: 'n2', generation: 42, file: 'same', restart_pending: null, error: 'n2 answered 504' };
    expect(lines(f)).toEqual(lines().filter((l) => !l.includes('Restart-only')));
  });

  it('takes a pipeline that is starting: no worker, no source yet', () => {
    const f = facts();
    f.figures.customers = figures({ id: 'customers', node: 'n1', worker: null, source: null });
    expect(lines(f)).toEqual(lines());
  });

  it('is empty when nothing is wrong', () => {
    const f = facts();
    f.tables = [];
    f.figures = { x: figures({ id: 'x', node: 'n1' }) };
    f.lag = {};
    f.jobs = [];
    f.config!.nodes = [];
    f.actions = {};
    expect(attention(f, NOW)).toEqual([]);
  });
  it("keeps to the cluster's thresholds and each pipeline's own lag target (DA-OPS-15)", () => {
    const f = facts();
    f.cluster!.settings!.attention = {
      ...f.cluster!.settings!.attention!,
      wal_share: 0.9,
      lease_losses_within_seconds: 7200,
      removal_pending_for_seconds: 600,
      paused_for_seconds: 86_400,
    };
    f.pipelines.find((p) => p.id === 'billing-mysql')!.lag_target_seconds = 300;
    f.removals = [{ id: 'payments', generation: 41, removed_at: iso(NOW - 5 * MIN) }];
    f.leaseLosses.unshift(event({ kind: 'lease.lost', at: iso(NOW - 90 * MIN), pipeline: 'customers', text: 'customers lost its lease' }));
    expect(lines(f)).toEqual([
      "red orders-pg › public.refunds halted: amount changed int → text, which can't be applied in place",
      'orange customers lost its lease: customers lost its lease',
      'orange Snapshot f9a8b7c6 of billing-mysql failed: the source connection was lost',
      'yellow Restart-only change waiting on n2: globals.api.address',
      'yellow n3 runs config generation 41: the cluster is on 42',
    ]);
    expect(lagTarget(f, 'billing-mysql')).toBe(300);
    expect(lagTarget(f, 'orders-pg')).toBe(60);
    expect(lagTargets(f)).toBe('60 s to 5 min');
  });

  it('keeps to the defaults until the cluster says, or when a node before 1.1.1 says nothing', () => {
    const f = facts();
    expect(thresholds(f)).toEqual(DEFAULT_THRESHOLDS);
    delete f.cluster!.settings!.attention;
    expect(thresholds(f)).toEqual(DEFAULT_THRESHOLDS);
    f.cluster = null;
    expect(thresholds(f)).toEqual(DEFAULT_THRESHOLDS);
    expect(lagTargets(f)).toBe('60 s');
    expect(DEFAULT_THRESHOLDS).toEqual({
      risingOverS: 300,
      walShare: 0.5,
      walUnlimitedBytes: 16 * 1024 ** 3,
      pausedForS: 3600,
      failedWithinS: 86_400,
      leaseLossWithinS: 3600,
      unheldForS: 30,
      removalPendingS: 120,
    });
  });

  it('says when a removal has waited past its threshold for its teardown, and links the cluster', () => {
    const f = facts();
    f.removals = [
      { id: 'payments', generation: 41, removed_at: iso(NOW - DEFAULT_THRESHOLDS.removalPendingS * 1000 - 1_000) },
      { id: 'audit', generation: 42, removed_at: iso(NOW - 30_000) },
    ];
    const pending = attention(f, NOW).filter((a) => a.what.startsWith('Removal'));
    expect(pending).toEqual([
      {
        severity: 'yellow',
        what: 'Removal of payments pending',
        why: 'its teardown hasn\'t finished since generation 41 removed it',
        since: NOW - DEFAULT_THRESHOLDS.removalPendingS * 1000 - 1_000,
        href: '/ui/cluster',
        link: 'Cluster',
      },
    ]);
    expect(DEFAULT_THRESHOLDS.removalPendingS).toBe(120);
  });

  it("names a job by its uuid's last 8 characters: jobs asked in the same minute differ there", () => {
    // UUIDv7: the first 8 characters are the time of asking, alike for every job within ~65 s;
    // the last 8 are random.
    expect(shortJob('orders-pg~0192f0c47d5e7d5e8f0a1b2c3d4e5f60')).toBe('3d4e5f60');
    expect(shortJob('orders-pg~0192f0c47e017a2b9c0d1e2f3a4b5c6d')).toBe('3a4b5c6d');
    expect(shortJob('0192f0c47d5e7d5e8f0a1b2c3d4e5f60')).toBe('3d4e5f60');
  });
});
