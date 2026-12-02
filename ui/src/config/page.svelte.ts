// The Config section's reads (Admin_Console §4): the generations, newest first, a page at a time;
// a generation's text, secrets masked; the diff between two. Each read on its own, kept when the
// next fails; a generation published (`config.published`) reads the list again.

import type { Client } from '../lib/api';
import type { Live } from '../lib/live.svelte';
import type { PartRead } from '../lib/notices';
import type { ConfigDiff, EventItem, Generation, GenerationText } from '../model/types';

export type ConfigPart = 'generations' | 'text' | 'diff';
export const CONFIG_PART_NAMES: Record<ConfigPart, string> = {
  generations: 'the generations',
  text: "the generation's text",
  diff: 'the diff',
};
/** The generations a page of the list holds. */
export const GENERATIONS_PAGE = 20;

export class ConfigPage {
  /** The generations read, newest first. */
  generations = $state<Generation[]>([]);
  /** The generation before which the list goes on, `null` at its end. */
  next = $state<number | null>(null);
  /** Each generation's text read, by number. */
  texts = $state<Record<number, GenerationText>>({});
  /** Each diff read, by `from-to`. */
  diffs = $state<Record<string, ConfigDiff>>({});
  read = $state<Record<ConfigPart, PartRead>>({
    generations: { at: null, error: null },
    text: { at: null, error: null },
    diff: { at: null, error: null },
  });

  #api: Client;
  #now: () => number;

  constructor(api: Client, now: () => number = Date.now) {
    this.#api = api;
    this.#now = now;
  }

  /** The generation the cluster runs, as the list says. */
  get current(): Generation | undefined {
    return this.generations.find((g) => g.current);
  }

  /** Reads the newest generations again (the list's first page). */
  async loadGenerations(): Promise<void> {
    await this.#part('generations', async () => {
      const page = await this.#api.get<{ generations: Generation[]; next: number | null }>(
        `/v1/config/generations?limit=${GENERATIONS_PAGE}`,
      );
      this.generations = page.generations;
      this.next = page.next;
    });
  }

  /** Reads the list's next page, after the oldest read. */
  async more(): Promise<void> {
    const before = this.next;
    if (before === null) return;
    await this.#part('generations', async () => {
      const page = await this.#api.get<{ generations: Generation[]; next: number | null }>(
        `/v1/config/generations?limit=${GENERATIONS_PAGE}&before=${before}`,
      );
      const had = new Set(this.generations.map((g) => g.generation));
      this.generations = [...this.generations, ...page.generations.filter((g) => !had.has(g.generation))];
      this.next = page.next;
    });
  }

  /** Reads generation `n`'s text, once. */
  async loadText(n: number): Promise<void> {
    if (n in this.texts) return;
    await this.#part('text', async () => {
      this.texts[n] = await this.#api.get<GenerationText>(`/v1/config/generations/${n}`);
    });
  }

  /** Reads the diff from `from` to `to`, once: two generations never change. */
  async loadDiff(from: number, to: number): Promise<void> {
    const key = `${from}-${to}`;
    if (key in this.diffs) return;
    await this.#part('diff', async () => {
      this.diffs[key] = await this.#api.get<ConfigDiff>(`/v1/config/diff?from=${from}&to=${to}`);
    });
  }

  /** Follows `live`: a generation published, or the stream back, reads the list again. */
  follow(live: Live): () => void {
    const stops = [
      live.on('event', (d) => {
        if ((d as EventItem).kind === 'config.published') void this.loadGenerations();
      }),
      live.onResync(() => void this.loadGenerations()),
    ];
    return () => {
      for (const stop of stops) stop();
    };
  }

  async #part(part: ConfigPart, read: () => Promise<void>): Promise<void> {
    try {
      await read();
      this.read[part] = { at: this.#now(), error: null };
    } catch (e) {
      this.read[part] = { at: this.read[part].at, error: e instanceof Error ? e.message : String(e) };
    }
  }
}
