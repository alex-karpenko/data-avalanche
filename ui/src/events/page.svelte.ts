// The Events page's events (Admin_Console §6): the range's, read page after page from the
// newest, each page drawn as it comes; at most `EVENTS_HELD`, and it says so. The server
// filters; the chips and the histogram's narrowing are drawn from what was read. Events that
// arrive live wait above the list until asked for: the list doesn't move while it is read.

import type { Client } from '../lib/api';
import type { Live } from '../lib/live.svelte';
import type { PartRead } from '../lib/notices';
import { at } from '../model/facts';
import type { EventItem } from '../model/types';
import { serverFilter, serverKey, spanOf, type EventsQuery } from './view';

/** The events one read asks for: the server's most. */
export const EVENTS_PAGE = 1000;
/** The most events the page holds: past them it says where it stopped. */
export const EVENTS_HELD = 5000;

type Page = { events: EventItem[]; next?: string | null };

export class EventsPage {
  /** The range's events read, newest first. */
  events = $state<EventItem[]>([]);
  /** Read past `EVENTS_HELD`: the range goes on before the oldest held. */
  capped = $state(false);
  /** The last read of the current query ended with every page read: none failed, none replaced it. */
  complete = $state(false);
  /** Pages are still being read. */
  reading = $state(false);
  /** Events that arrived live, newest first, held until asked for. */
  fresh = $state<EventItem[]>([]);
  read = $state<PartRead>({ at: null, error: null });

  #api: Client;
  #now: () => number;
  #query: EventsQuery | null = null;
  /** The server's part of the last query read: another drops the events held. */
  #key: string | null = null;
  /** Counts the reads: a read the address replaced stops. */
  #reads = 0;

  constructor(api: Client, now: () => number = Date.now) {
    this.#api = api;
    this.#now = now;
  }

  /**
   * Reads `q`'s events from the newest, page after page; a new query's read replaces it. A query
   * the server reads otherwise shows at once those of `known` (the console's newest events) its
   * span and filters take (Admin_Console §8: now first).
   */
  async load(q: EventsQuery, known: EventItem[] = []): Promise<void> {
    const n = ++this.#reads;
    this.#query = q;
    this.complete = false;
    const span = spanOf(q, this.#now());
    if (serverKey(q) !== this.#key) {
      this.#key = serverKey(q);
      this.events = known.filter((e) => {
        const t = at(e.at) ?? 0;
        return t >= span.since && t < span.until && takes(q, e);
      });
      this.capped = false;
    }
    const base = `/v1/events?${serverFilter(q, span)}&limit=${EVENTS_PAGE}`;
    this.reading = true;
    this.fresh = [];
    let held: EventItem[] = [];
    let after: string | null = null;
    try {
      do {
        const path: string = after === null ? base : `${base}&after=${encodeURIComponent(after)}`;
        const page: Page = await this.#api.get<Page>(path);
        if (n !== this.#reads) return;
        const merged = [...held, ...page.events];
        held = merged.slice(0, EVENTS_HELD);
        after = page.next ?? null;
        this.events = held;
        this.capped = merged.length > EVENTS_HELD || (after !== null && held.length >= EVENTS_HELD);
        // An event the page brings is listed by it: the stream's copy waits no more.
        const brought = new Set(page.events.map((e) => e.key));
        this.fresh = this.fresh.filter((e) => !brought.has(e.key));
      } while (after !== null && !this.capped);
      this.read = { at: this.#now(), error: null };
      this.complete = after === null;
    } catch (e) {
      if (n !== this.#reads) return;
      this.read = { at: this.read.at, error: e instanceof Error ? e.message : String(e) };
    } finally {
      if (n === this.#reads) this.reading = false;
    }
  }

  /** Follows `live`: an event the page's read would take waits in `fresh`. Returns the way to stop. */
  follow(live: Live): () => void {
    const stops = [
      live.on('event', (d) => this.arrived(d as EventItem)),
      live.onResync(() => {
        if (this.#query !== null) void this.load(this.#query);
      }),
    ];
    return () => {
      for (const stop of stops) stop();
    };
  }

  /** An event from the stream: kept once, when the page's range ends now and its filters take it. */
  arrived(e: EventItem): void {
    const q = this.#query;
    if (q === null || q.range === null || !takes(q, e)) return;
    if (this.fresh.some((x) => x.key === e.key) || this.events.some((x) => x.key === e.key)) return;
    this.fresh = [e, ...this.fresh];
  }

  /** The events that arrived join the list, at its top. */
  showFresh(): void {
    const listed = new Set(this.events.map((e) => e.key));
    const all = [...this.fresh.filter((e) => !listed.has(e.key)), ...this.events];
    this.events = all.slice(0, EVENTS_HELD);
    if (all.length > EVENTS_HELD) this.capped = true;
    this.fresh = [];
  }
}

/** Whether the server's filters of `q` take `e`: object, actor, node, text. */
export function takes(q: EventsQuery, e: EventItem): boolean {
  const lower = q.q?.toLowerCase() ?? null;
  return (
    (q.object === null || e.pipeline === q.object || e.object === q.object) &&
    (q.actor === null || e.actor?.name === q.actor) &&
    (q.node === null || e.node === q.node) &&
    (lower === null || e.text.toLowerCase().includes(lower) || (e.note?.toLowerCase().includes(lower) ?? false))
  );
}

/** The time of the oldest event held, `null` with none. */
export function oldest(events: EventItem[]): number | null {
  const last = events.at(-1);
  return last === undefined ? null : at(last.at);
}
