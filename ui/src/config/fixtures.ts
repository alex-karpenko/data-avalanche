// Mockup 10's generations and the diff from 41 to 42: a sink prefix waiting for a node restart, a
// table added (the pipeline restarted), a rotated password (a changed fingerprint).

import { iso, NOW } from '../model/fixtures';
import type { Checked, ConfigDiff, Generation, GenerationText } from '../model/types';

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
const oleksii = { name: 'Oleksii', role: 'operator' };

export function generations(): Generation[] {
  return [
    { generation: 42, hash: 'blake3:9a1c', current: true, node: 'n1', at: iso(NOW - 4 * HOUR), by: oleksii, summary: '2 pipelines changed · 1 restart pending' },
    { generation: 41, hash: 'blake3:77d0', current: false, node: 'n2', at: iso(NOW - 13 * DAY), by: { name: 'ci-bot', role: 'operator' }, summary: 'crm-pg added' },
    { generation: 40, hash: 'blake3:51e2', current: false, node: 'n1', at: iso(NOW - 15 * DAY), by: oleksii, note: 'rotate PG password', summary: 'no pipeline changed' },
    { generation: 39, hash: 'blake3:03b8', current: false, node: 'n1', at: iso(NOW - 22 * DAY), summary: 'bootstrap' },
  ];
}

export function text42(): GenerationText {
  return {
    ...generations()[0],
    text: 'config_version: 1\npipelines:\n  orders:\n    id: orders-pg\n    source:\n      password: "•••••• ${ORDERS_PW}"\n',
  };
}

export function diff4142(): ConfigDiff {
  return {
    from: 41,
    to: 42,
    pipelines: { added: [], removed: [] },
    changes: [
      { path: 'globals.api.address', class: 'node_restart', before: '0.0.0.0:8080', after: '0.0.0.0:9090' },
      { path: 'pipelines.billing-my.source.password', class: 'pipeline_restart', before: '•••••• blake3:3f9a', after: '•••••• blake3:b71c' },
      { path: 'pipelines.orders-pg.sink.flush.seconds', class: 'in_place', before: null, after: '30' },
      { path: 'pipelines.orders-pg.tables.include[1]', class: 'tables', before: null, after: 'public.refunds_archive' },
    ],
  };
}

/** n2's file checked against 42: a warning, a change in place, a pipeline restart, a node restart. */
export function checked(): Checked {
  return {
    valid: true,
    against_generation: 42,
    warnings: [{ path: 'globals.api', rule: 'V-052', severity: 'warning', message: 'authentication without TLS: credentials in cleartext unless TLS ends upstream' }],
    secrets_compared: true,
    changes: {
      globals: [{ path: 'globals.cluster.lease_renewal_interval', class: 'proc' }],
      pipelines: [
        { change: 'modified', id: 'payments-pg', name: 'payments', renamed_from: null, restart: false, fields: [{ path: 'pipelines.payments-pg.sink.flush.seconds', class: 'r' }] },
        { change: 'modified', id: 'crm-pg', name: 'crm', renamed_from: null, restart: true, fields: [{ path: 'pipelines.crm-pg.source.host', class: 'pr' }] },
      ],
    },
    hash: 'blake3:5e0c',
  };
}
