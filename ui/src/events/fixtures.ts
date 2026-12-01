// Mockup 09's timeline, newest first: a person's actions, a takeover, a halt, a refusal, a
// generation, and yesterday's failed job.

import { event, iso, NOW } from '../model/fixtures';
import type { EventItem } from '../model/types';

const MIN = 60_000;
const oleksii = { name: 'Oleksii', role: 'operator' };
const bot = { name: 'ci-bot', role: 'operator' };

export function timeline(): EventItem[] {
  return [
    event({ key: 'e1', kind: 'action.snapshot.start', at: iso(NOW - MIN), pipeline: 'crm-pg', object: 'crm.contacts', text: 'started job 5e2f0a1b on crm-pg · crm.contacts', actor: oleksii, outcome: 'accepted' }),
    event({
      key: 'e2',
      kind: 'lease.takeover',
      at: iso(NOW - 7 * MIN),
      pipeline: 'orders-pg',
      node: 'node-b',
      severity: 'warning',
      text: 'orders-pg taken over by node-b from node-a · epoch 6 → 7',
      detail: { why: 'node-a missed 3 lease renewals', lease: 'expired 13:54:49 · taken 13:55:30 · epoch 7' },
    }),
    event({ key: 'e3', kind: 'member.suspect', at: iso(NOW - 8 * MIN), object: 'node-a', node: 'node-c', severity: 'warning', text: 'node-a suspected (by node-c)' }),
    event({ key: 'e4', kind: 'table.halted', at: iso(NOW - 21 * MIN), pipeline: 'orders-pg', object: 'public.refunds', severity: 'error', text: 'public.refunds in orders-pg · UNSAFE_DDL: amount int → text' }),
    event({ key: 'e5', kind: 'action.snapshot.start', at: iso(NOW - 32 * MIN), pipeline: 'ledger-my', text: 'started job 7c3a9d5e on ledger-my · 3 tables · truncate', actor: bot, outcome: 'accepted' }),
    event({ key: 'e6', kind: 'action.denied', at: iso(NOW - 64 * MIN), object: 'node-c', severity: 'warning', text: 'shut down node-c — refused: needs admin', actor: bot, outcome: 'denied' }),
    event({ key: 'e7', kind: 'config.published', at: iso(NOW - 240 * MIN), text: 'generation 42 published · 2 pipelines changed, 1 restart pending', actor: oleksii, note: 'apply sink.prefix' }),
    event({ key: 'e8', kind: 'job.failed', at: iso(NOW - 14 * 60 * MIN - 22 * MIN), pipeline: 'crm-pg', object: 'crm-pg~a41c2b10', severity: 'error', text: 'snapshot job a41c2b10 of crm-pg failed: SNAPSHOT_TIMEOUT' }),
  ];
}
