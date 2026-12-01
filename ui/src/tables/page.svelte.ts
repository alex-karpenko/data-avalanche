// A table's page (Admin_Console §4, mockup 07): its detail (the worker's figures, its halt, the
// Delta table, its columns, the jobs that copied it), its charts over a day, and its history.
// Each part is read on its own and keeps what it had when a read fails; its pipeline's figures
// and the events naming it come on the stream.

import { HttpError, type Client } from '../lib/api';
import type { Live } from '../lib/live.svelte';
import type { PartRead } from '../lib/notices';
import { REREAD_AFTER_MS } from '../model/model.svelte';
import type { EventItem, Figures, Series, TableDetail } from '../model/types';
import { names } from './rows';

export type TablePart = 'detail' | 'history' | 'events';
export const TABLE_PARTS: TablePart[] = ['detail', 'history', 'events'];
/** Each part as people read it, for the notice that says which couldn't be read. */
export const TABLE_PART_NAMES: Record<TablePart, string> = {
  detail: 'the table',
  history: 'its charts',
  events: 'its history',
};

/** The charts cover a day. */
export const HISTORY_SINCE_S = 86_400;
export const TABLE_SERIES = ['changes_per_minute', 'files_rewritten', 'commit_seconds'] as const;
/** The pipeline's events whose text names the table, read at most. */
export const TABLE_EVENTS_READ = 200;

export class TablePage {
  readonly pipeline: string;
  readonly table: string;
  detail = $state<TableDetail | null>(null);
  /** Each series' points, `[unix seconds, value]`, oldest first. */
  series = $state<Record<string, [number, number][]>>({});
  /** The events naming it, newest first. */
  events = $state<EventItem[]>([]);
  read = $state<Record<TablePart, PartRead>>(
    Object.fromEntries(TABLE_PARTS.map((p) => [p, { at: null, error: null }])) as Record<TablePart, PartRead>,
  );
  /** The pipeline has no trace of the table. */
  missing = $state(false);

  #api: Client;
  #now: () => number;
  /** A MySQL table is named without its database (a PostgreSQL one is `schema.table`). */
  #mysql: boolean;
  #timer: ReturnType<typeof setTimeout> | undefined;

  /** `seed`: what the console knows of it already, drawn until its detail is read. */
  constructor(api: Client, pipeline: string, table: string, seed: TableDetail | null = null, now: () => number = Date.now) {
    this.#api = api;
    this.pipeline = pipeline;
    this.table = table;
    this.detail = seed;
    this.#now = now;
    this.#mysql = !table.includes('.');
  }

  /** Reads `parts` (every part by default), each on its own. */
  async load(parts: TablePart[] = TABLE_PARTS): Promise<void> {
    await Promise.all(parts.map((p) => this.#loadPart(p)));
  }

  /** Follows `live`; returns the way to stop. */
  follow(live: Live): () => void {
    const stops = [
      live.onResync(() => void this.load()),
      live.on('figures', (d) => this.figuresMsg(d as Figures)),
      live.on('event', (d) => this.event(d as EventItem)),
    ];
    return () => {
      for (const stop of stops) stop();
      clearTimeout(this.#timer);
    };
  }

  /** Its pipeline's figures: the worker's of this table. */
  figuresMsg(m: Figures): void {
    if (m.id !== this.pipeline || this.detail === null) return;
    const t = m.tables.find((x) => x.table === this.table);
    if (t === undefined) return;
    this.detail.live = t;
    this.detail.node = m.node;
    this.detail.live_error = null;
  }

  /** An event naming it: kept once, at the top; its detail is read again. */
  event(e: EventItem): void {
    if (e.pipeline !== this.pipeline || !names(this.#mysql, e.object, this.table)) return;
    if (this.events.some((x) => x.key === e.key)) return;
    this.events = [e, ...this.events].slice(0, TABLE_EVENTS_READ);
    if (this.#timer !== undefined) return;
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      void this.load(['detail']);
    }, REREAD_AFTER_MS);
  }

  async #loadPart(part: TablePart): Promise<void> {
    const p = encodeURIComponent(this.pipeline);
    const t = encodeURIComponent(this.table);
    try {
      switch (part) {
        case 'detail':
          try {
            this.detail = await this.#api.get<TableDetail>(`/v1/pipelines/${p}/tables/${t}`);
            this.missing = false;
          } catch (e) {
            if (!(e instanceof HttpError) || e.status !== 404) throw e;
            this.missing = true;
          }
          break;
        case 'history': {
          const since = new Date(this.#now() - HISTORY_SINCE_S * 1000).toISOString();
          const { series } = await this.#api.get<{ series: Series[] }>(
            `/v1/history?pipeline=${p}&table=${t}&series=${TABLE_SERIES.join(',')}&since=${since}`,
          );
          this.series = Object.fromEntries(series.map((s) => [s.name, s.points]));
          break;
        }
        case 'events': {
          // The pipeline's events whose text names the table; those about another one are left.
          const { events } = await this.#api.get<{ events: EventItem[] }>(
            `/v1/events?object=${p}&q=${t}&limit=${TABLE_EVENTS_READ}`,
          );
          this.events = events.filter((e) => names(this.#mysql, e.object, this.table));
          break;
        }
      }
      this.read[part] = { at: this.#now(), error: null };
    } catch (e) {
      this.read[part] = { at: this.read[part].at, error: e instanceof Error ? e.message : String(e) };
    }
  }
}
