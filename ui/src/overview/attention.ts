// Needs attention (Admin_Console §4.1): what is wrong now, red → orange → yellow, each linking
// to where it's fixed. The thresholds are the cluster's (`globals.console.attention`, sent in
// `GET /v1/cluster/status`'s settings) and each pipeline's `lag_target` (`GET /v1/pipelines`),
// stated on the page; until they are read, or from a node before 1.1.1, the defaults (DA-OPS-15).

import { bytes, duration, span } from '../lib/format';
import { at, lagOf, tablesOf, type Facts } from '../model/facts';
import type { EventItem } from '../model/types';

/** The cluster's attention thresholds, in seconds and bytes. */
export interface Thresholds {
  /** "Rising": higher now than this long ago. */
  risingOverS: number;
  /** A slot holding more than this share of `max_slot_wal_keep_size`… */
  walShare: number;
  /** …or more than this, when the server sets no limit. */
  walUnlimitedBytes: number;
  /** A pipeline paused or stopped by a person for longer than this. */
  pausedForS: number;
  /** A snapshot job that failed within this. */
  failedWithinS: number;
  /** A lease lost or taken over within this. */
  leaseLossWithinS: number;
  /** A lease with no holder for longer than this: a rebalance hands leases over within it. */
  unheldForS: number;
  /** A removal is torn down at once by its owner, else within the ring's next sweeps (every 30 s). */
  removalPendingS: number;
}

/** `lag_target`'s default: a pipeline's target until its own is read. */
export const DEFAULT_LAG_TARGET_S = 60;

/** `globals.console.attention`'s defaults (config §6.8). */
export const DEFAULT_THRESHOLDS: Thresholds = {
  risingOverS: 300,
  walShare: 0.5,
  walUnlimitedBytes: 16 * 1024 ** 3,
  pausedForS: 3600,
  failedWithinS: 86_400,
  leaseLossWithinS: 3600,
  unheldForS: 30,
  removalPendingS: 120,
};

/** The cluster's thresholds, as its status last said; the defaults until then. */
export function thresholds(f: Facts): Thresholds {
  const a = f.cluster?.settings?.attention;
  if (a === undefined) return DEFAULT_THRESHOLDS;
  return {
    risingOverS: a.lag_rising_over_seconds,
    walShare: a.wal_share,
    walUnlimitedBytes: a.wal_without_limit_bytes,
    pausedForS: a.paused_for_seconds,
    failedWithinS: a.failed_jobs_within_seconds,
    leaseLossWithinS: a.lease_losses_within_seconds,
    unheldForS: a.unheld_for_seconds,
    removalPendingS: a.removal_pending_for_seconds,
  };
}

/** A pipeline's lag target in seconds: its own `lag_target`, else the default. */
export function lagTarget(f: Facts, id: string): number {
  return f.pipelines.find((p) => p.id === id)?.lag_target_seconds ?? DEFAULT_LAG_TARGET_S;
}

export type Severity = 'red' | 'orange' | 'yellow';

export interface Attention {
  severity: Severity;
  /** What, in a few words (shown bold), then why. */
  what: string;
  why: string;
  /** Since when (ms), when known. */
  since: number | null;
  href: string;
  link: string;
}

const RANK: Record<Severity, number> = { red: 0, orange: 1, yellow: 2 };

const pipelineHref = (id: string) => `/ui/pipelines/${encodeURIComponent(id)}`;
export const nodeHref = (node: string) => `/ui/cluster/nodes/${encodeURIComponent(node)}`;

/**
 * A job's short name: the last 8 characters of its id's uuid, after the pipeline's `~`. The uuid
 * is a v7: its first characters are the time of asking, alike for every job asked within ~65 s,
 * and its last ones are random.
 */
export function shortJob(id: string): string {
  return id.slice(id.lastIndexOf('~') + 1).slice(-8);
}

/** The pipelines' lag targets as the page states them: `60 s`, or `15 s to 2 min` when they differ. */
export function lagTargets(f: Facts): string {
  const all = [...new Set(f.pipelines.map((p) => lagTarget(f, p.id)))].sort((a, b) => a - b);
  if (all.length === 0) return span(DEFAULT_LAG_TARGET_S);
  return all.length === 1 ? span(all[0]) : `${span(all[0])} to ${span(all[all.length - 1])}`;
}

/** Whether a slot's WAL held is past its threshold. */
export function walPast(held: number, limit: number | null | undefined, t: Thresholds): boolean {
  return limit === null || limit === undefined ? held > t.walUnlimitedBytes : held > t.walShare * limit;
}

/** Everything that needs attention at `now` (ms), the worst first, then the newest. */
export function attention(f: Facts, now: number): Attention[] {
  const th = thresholds(f);
  const out: Attention[] = [];
  const add = (a: Attention) => out.push(a);

  // Red: a table halted; a pipeline stopped by an error; a lease with no holder; a node down.
  for (const t of tablesOf(f)) {
    if (t.halt === null) continue;
    add({
      severity: 'red',
      what: `${t.pipeline} › ${t.table} halted`,
      why: t.halt.detail,
      since: at(t.halt.since),
      href: `/ui/tables/${encodeURIComponent(t.pipeline)}/${encodeURIComponent(t.table)}`,
      link: 'Open table',
    });
  }
  for (const p of f.pipelines) {
    const live = f.figures[p.id];
    if ((live?.actual ?? p.actual_state) === 'error') {
      add({
        severity: 'red',
        what: `${p.id} stopped by an error`,
        why: live?.error ?? 'it needs a stop, then a resume',
        since: null,
        href: pipelineHref(p.id),
        link: 'Open',
      });
    }
  }
  for (const l of f.cluster?.pipelines ?? []) {
    const since = f.unheld[l.id];
    if ((l.holder === null || l.holder_stale) && since !== undefined && now - since >= th.unheldForS * 1000) {
      add({
        severity: 'red',
        what: `${l.id} has no node running it`,
        why: l.holder === null ? 'no node holds its lease' : `${l.holder} stopped renewing its lease`,
        since,
        href: pipelineHref(l.id),
        link: 'Open',
      });
    }
  }
  for (const m of f.cluster?.members ?? []) {
    if (m.suspect) {
      add({
        severity: 'red',
        what: `${m.node} is down`,
        why: "the other nodes' probes get no answer",
        since: null,
        href: nodeHref(m.node),
        link: 'Node',
      });
    }
  }

  // Orange: lag over target and rising; a slot's WAL past its share; lease losses; a failed
  // snapshot job; a call failing and retried; a node the console can't reach.
  for (const p of f.pipelines) {
    const lag = lagOf(f, p.id);
    const target = lagTarget(f, p.id);
    const points = f.lag[p.id] ?? [];
    if (lag === null || lag <= target || points.length === 0) continue;
    const before = points.find(([when]) => when >= now / 1000 - th.risingOverS);
    if (before === undefined || lag <= before[1]) continue;
    let since = points[points.length - 1][0];
    for (let i = points.length - 1; i >= 0 && points[i][1] > target; i--) since = points[i][0];
    add({
      severity: 'orange',
      what: `${p.id} lag ${duration(lag)}`,
      why: `and rising (target ${span(target)})`,
      since: since * 1000,
      href: pipelineHref(p.id),
      link: 'Open',
    });
  }
  for (const fig of Object.values(f.figures)) {
    const d = fig.source?.detail;
    const held = d?.slot?.wal_held_bytes;
    if (d?.slot && held !== null && held !== undefined && walPast(held, d.max_slot_wal_keep_size, th)) {
      const limit = d.max_slot_wal_keep_size;
      add({
        severity: 'orange',
        what: `Slot ${d.slot.name} holds ${bytes(held)} of WAL`,
        why:
          limit === null || limit === undefined
            ? `with no max_slot_wal_keep_size · pipeline ${fig.id}`
            : `${Math.round((held / limit) * 100)}% of max_slot_wal_keep_size · pipeline ${fig.id}`,
        since: null,
        href: pipelineHref(fig.id),
        link: 'Open',
      });
    }
    if (fig.worker?.degraded) {
      add({
        severity: 'orange',
        what: `${fig.id} is retrying`,
        why: fig.worker.degraded,
        since: null,
        href: pipelineHref(fig.id),
        link: 'Open',
      });
    }
  }
  // One line per pipeline: its newest lease loss within the window, counted when there were more.
  const lost = new Map<string, { e: EventItem; when: number; n: number }>();
  for (const e of f.leaseLosses) {
    const when = at(e.at);
    if (
      (e.kind === 'lease.lost' || e.kind === 'lease.takeover') &&
      e.pipeline !== undefined &&
      when !== null &&
      now - when <= th.leaseLossWithinS * 1000
    ) {
      const seen = lost.get(e.pipeline);
      if (seen === undefined) lost.set(e.pipeline, { e, when, n: 1 });
      else {
        seen.n += 1;
        if (when > seen.when) Object.assign(seen, { e, when });
      }
    }
  }
  for (const [pipeline, { e, when, n }] of lost) {
    add({
      severity: 'orange',
      what: e.kind === 'lease.lost' ? `${pipeline} lost its lease` : `${pipeline} failed over`,
      why: n > 1 ? `${e.text} · ${n} within ${span(th.leaseLossWithinS)}` : e.text,
      since: when,
      href: pipelineHref(pipeline),
      link: 'Open',
    });
  }
  for (const j of f.jobs) {
    const ended = at(j.finished_at);
    if (j.status === 'failed' && ended !== null && now - ended <= th.failedWithinS * 1000) {
      add({
        severity: 'orange',
        what: `Snapshot ${shortJob(j.job_id)} of ${j.pipeline} failed`,
        why: j.error ?? '',
        since: ended,
        href: `/ui/snapshots/${encodeURIComponent(j.job_id)}`,
        link: 'Open',
      });
    }
  }
  for (const [node, since] of Object.entries(f.unreachable)) {
    add({
      severity: 'orange',
      what: `${node} doesn't answer the console`,
      why: 'its pipelines show as last known',
      since,
      href: nodeHref(node),
      link: 'Node',
    });
  }

  // Yellow: nodes on different config generations; restart-only changes waiting; a removal
  // waiting for its teardown; a pipeline paused or stopped by a person for a while.
  for (const n of f.config?.nodes ?? []) {
    if (f.config !== null && n.generation !== null && n.generation !== f.config.generation) {
      add({
        severity: 'yellow',
        what: `${n.node} runs config generation ${n.generation}`,
        why: `the cluster is on ${f.config.generation}`,
        since: null,
        href: nodeHref(n.node),
        link: 'Node',
      });
    }
    const pending = n.restart_pending ?? [];
    if (pending.length > 0) {
      add({
        severity: 'yellow',
        what: `Restart-only change waiting on ${n.node}`,
        why: pending.join(', '),
        since: null,
        href: '/ui/config',
        link: 'Review',
      });
    }
  }
  for (const r of f.removals) {
    const since = at(r.removed_at);
    if (since !== null && now - since > th.removalPendingS * 1000) {
      add({
        severity: 'yellow',
        what: `Removal of ${r.id} pending`,
        why: `its teardown hasn't finished since generation ${r.generation} removed it`,
        since,
        href: '/ui/cluster',
        link: 'Cluster',
      });
    }
  }
  for (const p of f.pipelines) {
    const a = f.actions[p.id];
    const when = at(a?.at);
    if (
      (p.desired_state === 'paused' || p.desired_state === 'stopped') &&
      a !== undefined &&
      a.actor !== undefined &&
      when !== null &&
      now - when > th.pausedForS * 1000
    ) {
      add({
        severity: 'yellow',
        what: `${p.id} ${p.desired_state}`,
        why: `by ${a.actor.name}`,
        since: when,
        href: pipelineHref(p.id),
        link: 'Open',
      });
    }
  }

  return out.sort(
    (a, b) => RANK[a.severity] - RANK[b.severity] || (b.since ?? -Infinity) - (a.since ?? -Infinity),
  );
}
