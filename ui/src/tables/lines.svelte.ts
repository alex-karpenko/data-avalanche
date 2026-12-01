// What the table list adds to the model (mockup 07): every table's changes a minute over 6 hours,
// read at once (`table=*`), each sample the stream sends joining its line; and the schema
// changes of the last day, read at once and then streamed. A read that fails keeps what it had.

import type { Client } from '../lib/api';
import type { Live } from '../lib/live.svelte';
import type { Read, SamplesMsg } from '../model/model.svelte';
import type { EventItem, Series, SourceAt } from '../model/types';
import { lineKey } from './rows';

/** The span the lines cover. */
export const SPAN_S = 6 * 3600;
/** Seconds between the points read: 72 a line. */
export const STEP_S = 300;
/** The schema changes read: the last day's. */
export const SCHEMA_SINCE_S = 86_400;

type Part = 'lines' | 'schema';

export class TableLines {
  /** Each table's line, `[unix seconds, changes a minute]`, by `pipeline/table`. */
  lines = $state<Record<string, [number, number][]>>({});
  /** The schema changes of the last day, newest first. */
  schema = $state<EventItem[]>([]);
  read = $state<Record<Part, Read>>({ lines: { at: null, error: null }, schema: { at: null, error: null } });

  #api: Client;
  #source: (pipeline: string) => SourceAt['type'] | undefined;
  #now: () => number;
  #asked = false;

  /** `source`: a pipeline's source, which names its tables (MySQL's without their database). */
  constructor(api: Client, source: (pipeline: string) => SourceAt['type'] | undefined, now: () => number = Date.now) {
    this.#api = api;
    this.#source = source;
    this.#now = now;
  }

  /** Reads both unless they were read already; a read that failed is tried again. */
  async ensure(): Promise<void> {
    if (!this.#asked || this.read.lines.error !== null || this.read.schema.error !== null) await this.load();
  }

  async load(): Promise<void> {
    this.#asked = true;
    const since = (s: number) => new Date(this.#now() - s * 1000).toISOString();
    await Promise.all([
      this.#part('lines', async () => {
        const { series } = await this.#api.get<{ series: Series[] }>(
          `/v1/history?table=*&series=changes_per_minute&since=${since(SPAN_S)}&step=${STEP_S}`,
        );
        this.lines = Object.fromEntries(
          series
            .filter((s) => s.pipeline !== undefined && s.table !== undefined)
            .map((s) => [lineKey(s.pipeline!, s.table!), s.points]),
        );
      }),
      this.#part('schema', async () => {
        const { events } = await this.#api.get<{ events: EventItem[] }>(
          `/v1/events?kind=schema&since=${since(SCHEMA_SINCE_S)}&limit=1000`,
        );
        this.schema = events;
      }),
    ]);
  }

  async #part(part: Part, read: () => Promise<void>): Promise<void> {
    try {
      await read();
      this.read[part] = { at: this.#now(), error: null };
    } catch (e) {
      this.read[part] = { at: this.read[part].at, error: e instanceof Error ? e.message : String(e) };
    }
  }

  /** Follows `live`'s samples and schema changes, and reads again after a gap; returns the way to stop. */
  follow(live: Live): () => void {
    const stops = [
      live.onResync(() => {
        if (this.#asked) void this.load();
      }),
      live.on('samples', (d) => this.sample(d as SamplesMsg)),
      live.on('event', (d) => this.event(d as EventItem)),
    ];
    return () => stops.forEach((s) => s());
  }

  sample(m: SamplesMsg): void {
    if (m.scope !== 'pipeline' || m.pipeline === undefined || m.tables === undefined) return;
    const mysql = this.#source(m.pipeline) === 'mysql';
    for (const [kept, values] of Object.entries(m.tables)) {
      const n = values.changes_per_minute;
      if (n === undefined) continue;
      const dot = kept.indexOf('.');
      const key = lineKey(m.pipeline, mysql && dot !== -1 ? kept.slice(dot + 1) : kept);
      const line = [...(this.lines[key] ?? []), [m.at, n] as [number, number]];
      this.lines[key] = line.filter(([t]) => t > m.at - SPAN_S);
    }
  }

  event(e: EventItem): void {
    if (!e.kind.startsWith('schema.') || this.schema.some((x) => x.key === e.key)) return;
    this.schema = [e, ...this.schema];
  }
}
