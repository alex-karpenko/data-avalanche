// A pipeline's page (mockup 06), worked out from what the page read and the stream sent: the
// header, the tables, the source, the snapshot, the chart's events and the activity.

import { ago, bytes, clock, duration, plural, stamp } from '../lib/format';
import type { PartRead } from '../lib/notices';
import { compact, formatValue, type Mark } from '../lib/series';
import { at, route, tableSink } from '../model/facts';
import { SITE } from '../model/site';
import { modeOf } from '../model/sinks';
import type {
  ClusterStatus,
  EventItem,
  Figures,
  Job,
  KafkaTopicDetail,
  PipelineDetail,
  PipelineItem,
  SinkAt,
  SinkFacts,
  SourceAt,
  SourceFacts,
} from '../model/types';
import { DEFAULT_THRESHOLDS, shortJob, walPast, type Thresholds } from '../overview/attention';
import type { Tone } from '../overview/derive';
import { jobHref } from '../snapshots/rows';

/** The events read for the page, and the newest shown in its activity. */
export const ACTIVITY_READ = 50;
export const ACTIVITY_SHOWN = 10;
/**
 * Why the pipeline retries, when it does (DA-OPS-17): its stream reconnecting to the source, or a
 * call, a commit or a state write that fails and is retried, by its last error. From the owner's
 * figures while a worker runs, else from the status every node reads. Only while it is `starting`
 * or `running` (its figures' state, else its status's): a pipeline in error, paused or stopped
 * retries nothing, whatever text its last status kept.
 */
export function retrying(fig: Figures | null, d: PipelineDetail | null): string | null {
  const actual = fig?.actual ?? d?.actual_state;
  if (actual !== 'starting' && actual !== 'running') return null;
  const reconnecting = fig?.worker?.reconnecting;
  if (reconnecting) return `Reconnecting to the source: ${reconnecting}`;
  const degraded = fig?.worker ? fig.worker.degraded : (d?.degraded ?? null);
  return degraded ? `Retrying: ${degraded}` : null;
}

/** The halt-code reference on the documentation site. */
const HALT_CODES = `${SITE}/reference/halt-codes/`;

/** The reference's entry for a halt code: its heading's anchor is the code in lower case. */
export function codeLink(code: string): string {
  return `${HALT_CODES}#${code.toLowerCase()}`;
}

/** A table's schema change shows for this long. */
export const SCHEMA_SHOWN_S = 86_400;

/** A position as people read it: `3/A41C2B10`, its dialect's tag dropped. */
export function position(tagged: string | null | undefined): string | null {
  if (tagged === null || tagged === undefined) return null;
  const i = tagged.indexOf(':');
  return i === -1 ? tagged : tagged.slice(i + 1);
}

export interface Header {
  state: { label: string; tone: Tone };
  route: string;
  /** Where it runs and its lease: `on n2 · away from owner n1 · lease epoch 7, expires in 8 s`. */
  where: string;
}

/**
 * `clusterRead`: the cluster's last read; once it fails, the lease's end is only what the last
 * good read saw, so nothing is counted down.
 */
export function header(
  d: PipelineDetail | null,
  item: PipelineItem | undefined,
  fig: Figures | null,
  lease: ClusterStatus['pipelines'][number] | undefined,
  now: number,
  clusterRead: PartRead = { at: null, error: null },
): Header | null {
  const p = d ?? item;
  if (p === undefined) return null;
  const halted = fig !== null ? fig.tables.filter((t) => t.halt !== null).length : (d?.halted_tables.length ?? 0);
  const actual = fig?.actual ?? p.actual_state;
  const state: Header['state'] =
    halted > 0
      ? { label: `${plural(halted, 'table')} halted`, tone: 'red' }
      : actual === 'error'
        ? { label: 'error', tone: 'red' }
        : { label: actual ?? 'unknown', tone: actual === 'running' ? 'green' : 'grey' };
  // A released lease has no holder to count down for (the cluster's status leaves it out).
  if (fig === null && d?.holder?.released === true) return { state, route: route(p), where: 'lease released' };
  const node = fig?.node ?? d?.holder?.node ?? item?.holder ?? null;
  const parts = [node === null ? 'no node holds its lease' : `on ${node}`];
  if (node !== null && lease?.ring_owner != null && lease.ring_owner !== node) {
    parts.push(`away from owner ${lease.ring_owner}`);
  }
  const epoch = fig?.owner_epoch ?? d?.holder?.owner_epoch ?? lease?.owner_epoch;
  if (node !== null && epoch !== undefined && epoch !== null) {
    const ends = clusterRead.error === null ? at(lease?.expires_at) : null;
    const left = ends === null ? '' : ends > now ? `, expires in ${duration((ends - now) / 1000)}` : `, expired ${duration((now - ends) / 1000)} ago`;
    parts.push(`lease epoch ${epoch}${left}`);
  }
  return { state, route: route(p), where: parts.join(' · ') };
}

export interface TableLine {
  table: string;
  href: string;
  state: { label: string; tone: Tone };
  changes: number | null;
  lastCommit: number | null;
  version: number | null;
  /** The last MERGE's files rewritten, of the table's. */
  files: string | null;
  /** Where it goes in the sink: its topic, its folder; `null` without the sink's facts. */
  sink: string | null;
  schema: string;
}

const STATES: Record<string, { label: string; tone: Tone }> = {
  streaming: { label: 'running', tone: 'green' },
  halted: { label: 'halted', tone: 'red' },
  snapshot: { label: 'snapshot', tone: 'green' },
  copied: { label: 'copied', tone: 'grey' },
};

/**
 * A table as the worker's figures name it. MySQL's are bare (`invoices`), while the halts storage
 * keeps and a schema event's object carry `db.table`; PostgreSQL's are `schema.table` everywhere.
 * The server takes a MySQL table in a snapshot request only without its database.
 */
function named(mysql: boolean, table: string): string {
  const dot = table.indexOf('.');
  return mysql && dot !== -1 ? table.slice(dot + 1) : table;
}

/** Each table, halted first: from the worker's figures, else the halts storage keeps. */
export function tableLines(
  id: string,
  fig: Figures | null,
  d: PipelineDetail | null,
  events: EventItem[],
  now: number,
): TableLine[] {
  const mysql = d?.source.type === 'mysql' || fig?.source?.detail?.engine === 'mysql';
  const tables =
    fig?.tables ??
    (d?.halted_tables ?? []).map((h) => ({
      table: named(mysql, h.table),
      state: 'halted',
      halt: { code: h.code, detail: h.detail, since: h.since },
      changes_per_minute: 0,
      last_commit: null,
      version: null,
      files_rewritten: null,
      files: null,
      soft_dropped: 0,
      stale: false,
    }));
  return tables
    .map((t) => {
      const change = events.find(
        (e) =>
          e.kind.startsWith('schema.') && e.object !== undefined && named(mysql, e.object) === t.table && now - (at(e.at) ?? 0) < SCHEMA_SHOWN_S * 1000,
      );
      const schema =
        t.halt !== null
          ? t.halt.detail
          : change !== undefined
            ? change.text
            : t.soft_dropped > 0
              ? `${plural(t.soft_dropped, 'soft-dropped column')}`
              : 'unchanged';
      const state = t.stale ? { label: 'stale', tone: 'orange' as Tone } : (STATES[t.state] ?? { label: t.state, tone: 'grey' as Tone });
      return {
        table: t.table,
        href: `/ui/tables/${encodeURIComponent(id)}/${encodeURIComponent(t.table)}`,
        state,
        changes: fig === null ? null : t.changes_per_minute,
        lastCommit: at(t.last_commit),
        version: t.version,
        files: t.files_rewritten === null ? null : `${t.files_rewritten}${t.files === null ? '' : ` of ${t.files}`}`,
        sink: d === null ? null : tableSink(d, t.table),
        schema,
      };
    })
    .sort((a, b) => Number(b.state.label === 'halted') - Number(a.state.label === 'halted') || a.table.localeCompare(b.table));
}

export interface SourceLine {
  label: string;
  value: string;
  tone: Tone;
  /** Its value takes the panel's whole width, under its label: a broker's or a registry's
   * address is long. */
  wide?: boolean;
}

function line(label: string, value: string, tone: Tone = 'normal'): SourceLine {
  return { label, value, tone };
}

function wide(label: string, value: string, tone?: Tone): SourceLine {
  return { ...line(label, value, tone), wide: true };
}

const LOST: Record<string, Tone> = { lost: 'red', unreserved: 'orange' };

/** A Kafka topic's partitions read: `3 partitions · lag 12`, and the ones a transaction holds back;
 * `no partitions` for a topic the cluster lists without any. */
function topicLine(t: KafkaTopicDetail): SourceLine {
  if (t.partitions.length === 0) return { label: t.topic, value: 'no partitions', tone: 'normal' };
  const lag = t.partitions.reduce((n, p) => n + (p.lag ?? 0), 0);
  const held = t.partitions.filter((p) => p.last_stable !== null && p.high_watermark !== null && p.last_stable < p.high_watermark);
  const unread = t.partitions.every((p) => p.position === null);
  const parts = [plural(t.partitions.length, 'partition'), unread ? 'not read yet' : `lag ${compact(lag)}`];
  if (held.length > 0) parts.push(`an open transaction holds back ${held.map((p) => `p${p.partition}`).join(', ')}`);
  return { label: t.topic, value: parts.join(' · '), tone: held.length > 0 ? 'orange' : 'normal' };
}

/** A Kafka client's brokers, each on a line of its own, and how it signs in: `sasl_ssl · scram-sha-512`. */
function clientLines(f: SourceFacts | SinkFacts): SourceLine[] {
  const security = [f.security_protocol, f.sasl_mechanism].filter((x) => x != null).join(' · ');
  return [
    wide('Brokers', (f.brokers ?? []).join('\n') || '—'),
    ...(security === '' ? [] : [line('Security', security)]),
  ];
}

/** Where the source is, from its config: a database's name and address; a Kafka source's brokers,
 * topics, group and registry. */
function sourceConfig(s: SourceAt): SourceLine[] {
  if (s.type !== 'kafka') return [line('Database', `${s.db ?? '—'} at ${s.host ?? '—'}:${s.port}`)];
  const f = s.detail;
  if (f === undefined) return [];
  const topics = f.topic?.replaceAll('{prefix}', f.prefix ?? '');
  const format = [f.envelope, f.encoding].filter((x) => x !== undefined).join(', ');
  return [
    ...clientLines(f),
    line('Topics', [topics, format].filter((x) => x).join(' · ') || '—'),
    line('Group', f.group ?? "none: offsets are kept in the pipeline's state only"),
    ...(f.registry == null ? [] : [wide('Registry', `${f.registry.url} · ${f.registry.subject_strategy}`)]),
  ];
}

/** The Source panel: where the source is, by its config (whether or not a worker runs it), then
 * what it keeps for the pipeline, from its live detail: PostgreSQL's slot and publication, MySQL's
 * binlog, a Kafka source's cluster and each topic's partitions. */
export function sourceLines(source: SourceAt | undefined, fig: Figures | null, t: Thresholds = DEFAULT_THRESHOLDS): SourceLine[] {
  return [...(source === undefined ? [] : sourceConfig(source)), ...sourceLive(fig, t)];
}

function sourceLive(fig: Figures | null, t: Thresholds): SourceLine[] {
  const s = fig?.source;
  const d = s?.detail;
  if (s === null || s === undefined || d === null || d === undefined) return [];
  if (d.engine === 'postgres') {
    const slot = d.slot ?? null;
    const held = slot?.wal_held_bytes ?? null;
    const max = d.max_slot_wal_keep_size ?? null;
    const status = slot?.wal_status ?? null;
    return [
      slot === null
        ? line('Slot', 'none by its name', 'red')
        : line('Slot', `${slot.name} ${slot.active ? 'active' : 'inactive'}`, slot.active ? 'normal' : 'orange'),
      line(
        'WAL held',
        held === null ? '—' : max === null ? `${bytes(held)} · no max_slot_wal_keep_size` : `${bytes(held)} of max_slot_wal_keep_size ${bytes(max)}`,
        held !== null && walPast(held, max, t) ? 'orange' : 'normal',
      ),
      ...(slot === null
        ? []
        : [
            line(
              'WAL status',
              status === null ? '—' : status === 'lost' ? 'lost: the slot is invalidated, the pipeline must start afresh' : status,
              (status !== null && LOST[status]) || 'normal',
            ),
            line('Restart LSN', position(slot.restart_lsn) ?? '—'),
          ]),
      line('Confirmed LSN', position(slot?.confirmed_flush) ?? '—'),
      d.publication == null
        ? line('Publication', 'none by its name', 'red')
        : line('Publication', `${d.publication.name} · ${plural(d.publication.tables, 'table')}`),
    ];
  }
  if (d.engine === 'kafka') {
    return [line('Cluster', d.cluster_id ?? '—'), ...(d.topics ?? []).map(topicLine)];
  }
  const image = d.binlog_row_image ?? null;
  const server = d.server === undefined ? null : `${d.server === 'mariadb' ? 'MariaDB' : 'MySQL'}${d.server_id == null ? '' : ` · server id ${d.server_id}`}`;
  return [
    ...(server === null ? [] : [line('Server', server)]),
    line('Position', position(d.head) ?? '—'),
    ...(d.server === 'mysql' ? [line('GTID mode', d.gtid_mode ?? '—')] : []),
    ...(image === null ? [] : [line('Row image', image === 'FULL' ? image : `${image}: FULL is required`, image === 'FULL' ? 'normal' : 'red')]),
    line('Binlogs kept', d.binlog_expire_seconds == null ? 'never expire' : duration(d.binlog_expire_seconds)),
    line('Behind', s.behind_seconds == null ? '—' : formatValue('seconds', s.behind_seconds)),
  ];
}

/** The sink panel: what the sink's config says (`sink.detail`), then its own live figures. Empty
 * without the facts (a node before 1.5.0). */
export function sinkLines(sink: SinkAt, fig: Figures | null, now: number): SourceLine[] {
  const f = sink.detail;
  if (f === undefined) return [];
  const mode = modeOf(sink);
  const live = fig?.sink?.detail ?? null;
  const out: SourceLine[] = [];
  if (sink.type === 'kafka') {
    out.push(
      ...clientLines(f),
      line('Topics', `${f.topic?.replaceAll('{prefix}', sink.prefix) ?? '—'} · ${mode === 'mirror' ? 'upsert' : 'changelog'} · ${f.encoding ?? '—'}, ${f.compression ?? '—'}`),
      line('Markers', f.markers_topic ?? '—'),
      line('Transactional id', f.transactional_id ?? '—'),
    );
    if (f.create_topics === true) {
      const partitions = f.partitions == null ? "the broker's partitions" : plural(f.partitions, 'partition');
      const replicas = f.replication_factor == null ? "the broker's replicas" : plural(f.replication_factor, 'replica');
      out.push(line('Creates topics', `${partitions} × ${replicas}`));
    }
    if (f.registry != null) {
      const r = live?.sink === 'kafka' ? live.registry : null;
      out.push(
        wide(
          'Registry',
          `${f.registry.url} · ${f.registry.subject_strategy}${r === null ? '' : r.error === null ? ` · reached ${ago(at(r.at) ?? now, now)}` : ` · failed ${ago(at(r.at) ?? now, now)}: ${r.error}`}`,
          r !== null && r.error !== null ? 'orange' : 'normal',
        ),
      );
    }
    if (live?.sink === 'kafka') {
      out.push(line('Transactions', `${live.committed} committed · ${live.aborted} aborted`, live.aborted > 0 ? 'orange' : 'normal'));
      const l = live.last_failure;
      if (l !== null)
        out.push(
          line(
            l.fenced ? 'Fenced' : 'Last failure',
            `${ago(at(l.at) ?? now, now)}${l.error === null ? '' : `: ${l.error}`}`,
            l.fenced ? 'red' : 'orange',
          ),
        );
    }
  } else {
    out.push(line('Location', f.location ?? '—'), line('Write mode', mode));
    if (sink.type === 'object_store') {
      out.push(line('Files', `${f.encoding ?? '—'}, ${f.compression ?? '—'}`), line('Layout', f.layout ?? '—'), line('Marker', f.marker ?? '—'));
      if (live?.sink === 'object_store')
        out.push(
          line('Last file', live.last_file === null ? 'none since the worker started' : `${live.last_file}${live.last_file_at === null ? '' : ` · ${ago(at(live.last_file_at) ?? now, now)}`}`),
        );
    } else if (sink.type === 'delta') {
      const parts = f.partitioned ?? [];
      out.push(
        line('Partitioned', parts.length === 0 ? 'no table' : parts.join(', ')),
        line('Checkpoint', f.checkpoint_interval == null ? '—' : `every ${plural(f.checkpoint_interval, 'commit')}`),
      );
    }
  }
  out.push(line('State', f.state));
  return out;
}

export interface Snapshot {
  current: { job: string; href: string; what: string; note: string | null; progress: string } | null;
  earlier: { job: string; href: string; text: string }[];
}

/** The running (or queued) job with its progress, and the three ended last. */
export function snapshotPanel(jobs: Job[], now: number): Snapshot {
  const newest = [...jobs].sort((a, b) => (at(b.requested_at) ?? 0) - (at(a.requested_at) ?? 0));
  const open = newest.find((j) => j.finished_at === null);
  let current: Snapshot['current'] = null;
  if (open !== undefined) {
    const names = open.tables.map((t) => t.table);
    const tables = names.length <= 2 ? names.join(', ') : `${names.length} tables`;
    const progress =
      open.status === 'running'
        ? [
            open.estimate ? `${Math.min(99, Math.floor((open.rows_done / open.estimate) * 100))}%` : null,
            `${compact(open.rows_done)}${open.estimate ? ` of ~${compact(open.estimate)}` : ''} rows`,
            open.eta_seconds === null ? null : `ETA ${duration(open.eta_seconds)}`,
            open.rate === null ? null : `${compact(open.rate)} rows/s`,
          ]
            .filter((p) => p !== null)
            .join(' · ')
        : open.status === 'queued'
          ? 'queued: the pipeline restarts to take it'
          : open.status;
    current = {
      job: shortJob(open.job_id),
      href: jobHref(open.job_id),
      what: `${tables}${open.truncate ? ' · truncate' : ''} · started by ${open.requested_by} ${clock(at(open.requested_at) ?? now)}`,
      note: open.note,
      progress,
    };
  }
  const earlier = newest
    .filter((j) => j.finished_at !== null)
    .slice(0, 3)
    .map((j) => {
      const when = ago(at(j.finished_at)!, now);
      const how =
        j.status === 'completed'
          ? `✓ ${when}`
          : j.status === 'failed'
            ? `✕ failed ${when}`
            : `cancelled${j.cancel === null ? '' : ` by ${j.cancel.by}`} ${when}`;
      return { job: shortJob(j.job_id), href: jobHref(j.job_id), text: how };
    });
  return { current, earlier };
}

const ACTED: Record<string, string> = {
  'action.pipeline.restart': 'restarted',
  'action.pipeline.pause': 'paused',
  'action.pipeline.resume': 'resumed',
  'action.pipeline.stop': 'stopped',
  'action.pipeline.flush': 'flushed',
};

/** An event's label on the chart, `null` for one it doesn't draw. */
export function markOf(e: EventItem): string | null {
  if (e.kind in ACTED) return e.outcome === 'accepted' ? ACTED[e.kind] : null;
  if (e.kind === 'action.snapshot.start') return e.outcome === 'accepted' ? 'snapshot' : null;
  if (e.kind === 'job.completed') return 'snapshot done';
  if (e.kind === 'job.failed') return 'snapshot failed';
  if (e.kind === 'table.halted') return `${e.object ?? 'a table'} halted`;
  if (e.kind === 'lease.takeover') return 'failover';
  if (e.kind === 'lease.lost') return 'lease lost';
  if (e.kind === 'pipeline.error') return 'error';
  return null;
}

/** The events the chart draws between `since` and now, unix seconds. */
export function marks(events: EventItem[], since: number): Mark[] {
  return events.flatMap((e) => {
    const label = markOf(e);
    const t = at(e.at);
    return label === null || t === null || t / 1000 < since ? [] : [{ key: e.key, at: t / 1000, label }];
  });
}

export interface ActivityLine {
  key: string;
  when: string;
  text: string;
  /** `Oleksii (operator)`, for a person's or a token's action. */
  who: string | null;
  note: string | null;
  severity: EventItem['severity'];
}

/** The newest events, a line each: today's by their time, older ones by their date too. */
export function activity(events: EventItem[], now: number): ActivityLine[] {
  return events.slice(0, ACTIVITY_SHOWN).map((e) => ({
    key: e.key,
    when: stamp(at(e.at) ?? now, now),
    text: e.text,
    who: e.actor === undefined ? null : `${e.actor.name} (${e.actor.role})`,
    note: e.note ?? null,
    severity: e.severity,
  }));
}
