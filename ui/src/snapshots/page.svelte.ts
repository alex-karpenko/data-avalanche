// A job's page (Admin_Console §4, mockup 08): the job (each table's progress, who asked, its
// options), its effect on the pipeline (rows copied a second, the lag) from a little before it to
// its end, and what was recorded of it. Its progress comes on no event: while it runs it is read
// again every few seconds; its end and its actions come as events.

import { HttpError, type Client } from '../lib/api';
import type { Live } from '../lib/live.svelte';
import type { PartRead } from '../lib/notices';
import { at } from '../model/facts';
import { REREAD_AFTER_MS, type SamplesMsg } from '../model/model.svelte';
import type { EventItem, Job, Series } from '../model/types';
import { JOBS_REREAD_MS } from './rows';

export type JobPart = 'job' | 'history' | 'events';
export const JOB_PARTS: JobPart[] = ['job', 'history', 'events'];
/** Each part as people read it, for the notice that says which couldn't be read. */
export const JOB_PART_NAMES: Record<JobPart, string> = {
  job: 'the job',
  history: 'its effect on the pipeline',
  events: 'what was recorded of it',
};

/** Its charts begin this long before it was asked: the pipeline as it was before. */
export const EFFECT_LEAD_S = 600;
export const EFFECT_SERIES = ['snapshot_rows_per_second', 'lag_seconds'] as const;
/** The events read about it. */
export const JOB_EVENTS_READ = 50;

export class JobPage {
  readonly id: string;
  job = $state<Job | null>(null);
  /** Each series' points, `[unix seconds, value]`, oldest first. */
  series = $state<Record<string, [number, number][]>>({});
  /** What was recorded of it, newest first. */
  events = $state<EventItem[]>([]);
  read = $state<Record<JobPart, PartRead>>(
    Object.fromEntries(JOB_PARTS.map((p) => [p, { at: null, error: null }])) as Record<JobPart, PartRead>,
  );
  /** No pipeline of the generation has the job. */
  missing = $state(false);

  #api: Client;
  #now: () => number;
  #timer: ReturnType<typeof setTimeout> | undefined;

  /** `seed`: the job as the console's list has it, shown before the page's own read. */
  constructor(api: Client, id: string, seed: Job | null = null, now: () => number = Date.now) {
    this.#api = api;
    this.id = id;
    this.job = seed;
    this.#now = now;
  }

  /** Reads `parts` (every part by default), each on its own: the job first when its range needs it. */
  async load(parts: JobPart[] = JOB_PARTS): Promise<void> {
    if (this.job === null && parts.includes('history') && !parts.includes('job')) parts = ['job', ...parts];
    if (this.job === null && parts.includes('job')) {
      await this.#loadPart('job');
      parts = parts.filter((p) => p !== 'job');
    }
    await Promise.all(parts.map((p) => this.#loadPart(p)));
  }

  /** Follows `live`; returns the way to stop. */
  follow(live: Live): () => void {
    const stops = [
      live.onResync(() => void this.load()),
      live.on('event', (d) => this.event(d as EventItem)),
      live.on('samples', (d) => this.sample(d as SamplesMsg)),
    ];
    const reread = setInterval(() => {
      if (document.hidden) return;
      if (this.job !== null && this.job.finished_at === null) void this.load(['job']);
    }, JOBS_REREAD_MS);
    return () => {
      for (const stop of stops) stop();
      clearInterval(reread);
      clearTimeout(this.#timer);
    };
  }

  /** An event about it: kept once, at the top; the job is read again. */
  event(e: EventItem): void {
    if (e.object !== this.id || this.events.some((x) => x.key === e.key)) return;
    this.events = [e, ...this.events].slice(0, JOB_EVENTS_READ);
    if (this.#timer !== undefined) return;
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      void this.load(['job']);
    }, REREAD_AFTER_MS);
  }

  /** Its pipeline's samples join its charts while it runs. */
  sample(m: SamplesMsg): void {
    const j = this.job;
    if (j === null || j.finished_at !== null || m.scope !== 'pipeline' || m.pipeline !== j.pipeline) return;
    for (const name of EFFECT_SERIES) {
      const v = m.series?.[name];
      if (v !== undefined) this.series[name] = [...(this.series[name] ?? []), [m.at, v]];
    }
  }

  async #loadPart(part: JobPart): Promise<void> {
    try {
      switch (part) {
        case 'job':
          try {
            this.job = await this.#api.get<Job>(`/v1/snapshots/${encodeURIComponent(this.id)}`);
            this.missing = false;
          } catch (e) {
            if (!(e instanceof HttpError) || e.status !== 404) throw e;
            this.missing = true;
          }
          break;
        case 'history': {
          const j = this.job;
          if (j === null) return;
          const iso = (ms: number) => new Date(ms).toISOString();
          const asked = at(j.requested_at) ?? this.#now();
          const ended = at(j.finished_at);
          const until = ended === null ? '' : `&until=${iso(ended)}`;
          const { series } = await this.#api.get<{ series: Series[] }>(
            `/v1/history?pipeline=${encodeURIComponent(j.pipeline)}&series=${EFFECT_SERIES.join(',')}&since=${iso(asked - EFFECT_LEAD_S * 1000)}${until}`,
          );
          this.series = Object.fromEntries(series.map((s) => [s.name, s.points]));
          break;
        }
        case 'events':
          this.events = (
            await this.#api.get<{ events: EventItem[] }>(
              `/v1/events?object=${encodeURIComponent(this.id)}&limit=${JOB_EVENTS_READ}`,
            )
          ).events;
          break;
      }
      this.read[part] = { at: this.#now(), error: null };
    } catch (e) {
      this.read[part] = { at: this.read[part].at, error: e instanceof Error ? e.message : String(e) };
    }
  }
}
