// The Events page's export (Admin_Console §6): the events the page lists, as CSV or JSON, built
// in the browser. When the page holds the whole range they are written at once; when its read
// stopped at what it holds, the range is read again in full, up to `EXPORT_MOST`.

import type { Client } from '../lib/api';
import type { EventItem } from '../model/types';
import { EVENTS_PAGE } from './page.svelte';
import { serverFilter, view, type EventsQuery } from './view';

/** The most events one export writes. */
export const EXPORT_MOST = 100_000;

export type Format = 'csv' | 'json';

/** The CSV's columns, in order: `detail` is its fields as JSON. */
export const CSV_COLUMNS = ['at', 'kind', 'severity', 'node', 'pipeline', 'object', 'actor', 'role', 'note', 'outcome', 'text', 'detail'] as const;

/**
 * A CSV field: quoted when it holds a quote, a comma or a line break; a field a spreadsheet would
 * take for a formula (`=`, `+`, `-`, `@`, a tab or a carriage return first) starts with `'`.
 */
export function field(v: string): string {
  const safe = /^[=+\-@\t\r]/.test(v) ? `'${v}` : v;
  return /[",\r\n]/.test(safe) ? `"${safe.replaceAll('"', '""')}"` : safe;
}

/** `events` as CSV, a header line first, lines ending CRLF (RFC 4180). */
export function csvOf(events: EventItem[]): string {
  const row = (e: EventItem): string[] => [
    e.at,
    e.kind,
    e.severity,
    e.node,
    e.pipeline ?? '',
    e.object ?? '',
    e.actor?.name ?? '',
    e.actor?.role ?? '',
    e.note ?? '',
    e.outcome ?? '',
    e.text,
    e.detail === undefined || Object.keys(e.detail).length === 0 ? '' : JSON.stringify(e.detail),
  ];
  return [CSV_COLUMNS.join(','), ...events.map((e) => row(e).map(field).join(','))].join('\r\n') + '\r\n';
}

/** `events` as the API lists them, a JSON array. */
export function jsonOf(events: EventItem[]): string {
  return `${JSON.stringify(events, null, 2)}\n`;
}

/** The file's name: `events-20261124T1402Z-20261125T1402Z.csv`, its span in UTC. */
export function fileName(span: { since: number; until: number }, format: Format): string {
  const t = (ms: number) => new Date(ms).toISOString().slice(0, 16).replaceAll('-', '').replace(':', '') + 'Z';
  return `events-${t(span.since)}-${t(span.until)}.${format}`;
}

export interface Exported {
  events: EventItem[];
  /** The view went on past `EXPORT_MOST`: the export holds its newest. */
  stopped: boolean;
}

/**
 * The events of the view `q` lists over `span`: `held` when it is the whole range, else the range
 * read again from the newest. `read` is told how many events were read so far; `signal` stops it.
 */
export async function exportEvents(
  api: Client,
  q: EventsQuery,
  span: { since: number; until: number },
  held: { events: EventItem[]; capped: boolean },
  read: (n: number) => void = () => {},
  signal?: AbortSignal,
  most = EXPORT_MOST,
): Promise<Exported> {
  if (!held.capped) return { events: view(held.events, q), stopped: false };
  const base = `/v1/events?${serverFilter(q, span)}&limit=${EVENTS_PAGE}`;
  let out: EventItem[] = [];
  let n = 0;
  let after: string | null = null;
  do {
    signal?.throwIfAborted();
    const path: string = after === null ? base : `${base}&after=${encodeURIComponent(after)}`;
    const page: { events: EventItem[]; next?: string | null } = await api.get(path);
    n += page.events.length;
    read(n);
    out = [...out, ...view(page.events, q)];
    after = page.next ?? null;
  } while (after !== null && out.length < most);
  return { events: out.slice(0, most), stopped: after !== null || out.length > most };
}

/** Saves `text` as the file `name`: a link to it, clicked. */
export function save(text: string, name: string, format: Format): void {
  const blob = new Blob([text], { type: format === 'csv' ? 'text/csv;charset=utf-8' : 'application/json' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = name;
  document.body.append(a);
  a.click();
  a.remove();
  // The download has its own hold on the file; the link's is let go once it has started.
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
