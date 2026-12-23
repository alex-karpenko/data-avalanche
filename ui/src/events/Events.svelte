<script lang="ts">
  // The Events section (Admin_Console §4, §6; mockup 09): the cluster's timeline and audit trail.
  // The range and the filters are in the address; the chips count what each shows; a drag across
  // the histogram narrows the list; an event opens for what was recorded of it, its objects and
  // the events around it. Events that arrive wait above the list until asked for.
  import type { Client } from '../lib/api';
  import { clock, duration, stamp } from '../lib/format';
  import { failingNotice, failures, staleNotice } from '../lib/notices';
  import type { Router } from '../lib/router.svelte';
  import { at } from '../model/facts';
  import type { Model } from '../model/model.svelte';
  import { csvOf, EXPORT_MOST, exportEvents, fileName, jsonOf, save, type Format } from './export';
  import Histogram from './Histogram.svelte';
  import { EVENTS_HELD, oldest, type EventsPage } from './page.svelte';
  import {
    counts,
    days,
    details,
    histogram,
    links,
    parseQuery,
    queryString,
    RANGES,
    related,
    SHOWS,
    spanOf,
    tagOf,
    toneOf,
    view,
    type EventsQuery,
  } from './view';

  interface Props {
    page: EventsPage;
    model: Model;
    api: Client;
    router: Router;
    now: number;
    stale: boolean;
    last: number | null;
  }
  let { page, model, api, router, now, stale, last }: Props = $props();

  const q = $derived(parseQuery(router.query));
  /** The span drawn: as of the last read, so the bars don't move each second. */
  const span = $derived(spanOf(q, page.read.at ?? now));
  const shown = $derived(view(page.events, q));
  const n = $derived(counts(page.events));
  const h = $derived(histogram(page.events, q, span));
  const grouped = $derived(days(shown, now));
  const opened = $derived(q.event === null ? null : (page.events.find((e) => e.key === q.event) ?? null));
  const members = $derived((model.facts.cluster?.members ?? []).map((m) => m.node));
  const objects = $derived(
    [...new Set([...page.events.flatMap((e) => [e.pipeline, e.object]), q.object])].filter((o): o is string => o != null).sort(),
  );
  const actors = $derived(
    [...new Set([...page.events.map((e) => e.actor?.name), q.actor])].filter((a): a is string => a != null).sort((a, b) => a.localeCompare(b)),
  );
  const nodes = $derived([...new Set([...members, ...page.events.map((e) => e.node), q.node])].filter((x): x is string => x != null).sort());
  const failing = $derived(failingNotice(failures([['the events', page.read]], now)));
  const kept = $derived(model.facts.cluster?.settings?.events_retention_seconds ?? null);
  /** A time as a `datetime-local` field writes it: the browser's local time, to the minute. */
  const local = (ms: number) => {
    const d = new Date(ms);
    const two = (v: number) => String(v).padStart(2, '0');
    return `${d.getFullYear()}-${two(d.getMonth() + 1)}-${two(d.getDate())}T${two(d.getHours())}:${two(d.getMinutes())}`;
  };
  let custom = $state(false);
  /** An export under way: how many events it has read, and the way to stop it. */
  let exporting = $state<{ read: number; stop: AbortController } | null>(null);
  /** How the last export ended. */
  let exported = $state<string | null>(null);

  async function exportAs(format: Format) {
    const stop = new AbortController();
    exporting = { read: 0, stop };
    exported = null;
    // The span the content is read over: the file is named for it, though the range moves meanwhile.
    const over = span;
    try {
      const r = await exportEvents(api, q, over, { events: page.events, capped: page.capped || !page.complete }, (n) => {
        if (exporting !== null) exporting.read = n;
      }, stop.signal);
      save(format === 'csv' ? csvOf(r.events) : jsonOf(r.events), fileName(over, format), format);
      exported = r.stopped
        ? `Exported the newest ${EXPORT_MOST.toLocaleString('en')} events of the view: narrow it for the rest.`
        : `Exported ${r.events.length} ${r.events.length === 1 ? 'event' : 'events'}.`;
    } catch (e) {
      exported = stop.signal.aborted ? 'The export was stopped.' : `The export failed: ${e instanceof Error ? e.message : String(e)}`;
    } finally {
      exporting = null;
    }
  }

  const href = (l: EventsQuery) => `/ui/events${queryString(l)}`;
  const set = (change: Partial<EventsQuery>) => router.replace(href({ ...q, ...change }));
  const toggle = (key: string) => set({ event: q.event === key ? null : key });
  function applyCustom(e: SubmitEvent) {
    e.preventDefault();
    const f = new FormData(e.currentTarget as HTMLFormElement);
    // A `datetime-local` value has no zone: read as the browser's local time.
    const since = new Date(String(f.get('since') ?? '')).getTime();
    const until = new Date(String(f.get('until') ?? '')).getTime();
    if (Number.isNaN(since)) return;
    set({ range: null, since, until: Number.isNaN(until) ? null : until, from: null, to: null });
    custom = false;
  }
</script>

<h2>Events</h2>
{#if stale}
  <p class="notice" role="status">{staleNotice(last, now)}</p>
{/if}
{#if failing !== null}
  <p class="notice failing" role="alert">{failing}</p>
{/if}

<section class="panel">
  <div class="ranges" role="group" aria-label="Range">
    {#each RANGES as r (r.id)}
      <a
        href={href({ ...q, range: r.id, since: null, until: null, from: null, to: null })}
        aria-current={q.range === r.id ? 'true' : undefined}
        onclick={(e) => (e.preventDefault(), set({ range: r.id, since: null, until: null, from: null, to: null }))}>{r.label}</a
      >
    {/each}
    <button type="button" aria-expanded={custom} aria-current={q.range === null ? 'true' : undefined} onclick={() => (custom = !custom)}>
      {q.range === null ? `${stamp(span.since, now)} – ${stamp(span.until, now)}` : 'custom…'}
    </button>
  </div>
  {#if custom}
    <form class="custom" onsubmit={applyCustom}>
      <label>From <input type="datetime-local" name="since" required value={local(span.since)} /></label>
      <label>to <input type="datetime-local" name="until" value={q.range === null && q.until !== null ? local(q.until) : ''} /></label>
      <button type="submit">Show</button>
      <span class="muted">An empty "to" is now.</span>
    </form>
  {/if}

  <nav class="chips" aria-label="Show">
    {#each SHOWS as s (s.id)}
      <a href={href({ ...q, show: s.id })} aria-current={q.show === s.id ? 'true' : undefined} onclick={(e) => (e.preventDefault(), set({ show: s.id }))}>
        {s.label} <b>{n[s.id]}</b>
      </a>
    {/each}
  </nav>
  <div class="filters">
    <label>
      Object
      <select name="object" value={q.object ?? ''} onchange={(e) => set({ object: e.currentTarget.value || null })}>
        <option value="">any</option>
        {#each objects as o (o)}<option value={o}>{o}</option>{/each}
      </select>
    </label>
    <label>
      Actor
      <select name="actor" value={q.actor ?? ''} onchange={(e) => set({ actor: e.currentTarget.value || null })}>
        <option value="">anyone</option>
        {#each actors as a (a)}<option value={a}>{a}</option>{/each}
      </select>
    </label>
    <label>
      Node
      <select name="node" value={q.node ?? ''} onchange={(e) => set({ node: e.currentTarget.value || null })}>
        <option value="">any</option>
        {#each nodes as x (x)}<option value={x}>{x}</option>{/each}
      </select>
    </label>
    <input
      type="search"
      name="q"
      placeholder="text in the event or note…"
      aria-label="Text in the event or note"
      value={q.q ?? ''}
      onchange={(e) => set({ q: e.currentTarget.value.trim() || null })}
    />
    <span class="export">
      {#if exporting === null}
        <button type="button" onclick={() => exportAs('csv')}>Export CSV</button>
        <button type="button" onclick={() => exportAs('json')}>Export JSON</button>
      {:else}
        <span role="status">Exporting… {exporting.read.toLocaleString('en')} read</span>
        <button type="button" onclick={() => exporting?.stop.abort()}>Stop</button>
      {/if}
    </span>
  </div>
  {#if exported !== null}<p class="muted exported" role="status">{exported}</p>{/if}

  <Histogram {h} from={q.from} to={q.to} onPick={(from, to) => set({ from, to })} />
  <p class="muted legend">
    Events a bar every {duration(h.bucket / 1000)}: red errors, orange warnings, blue people's actions, grey the rest.
    {#if q.from !== null && q.to !== null}
      Narrowed to {stamp(q.from, now)}–{stamp(q.to, now)}.
      <button type="button" onclick={() => set({ from: null, to: null })}>Show the whole range</button>
    {:else}
      Drag across it to narrow the list.
    {/if}
  </p>
</section>

<section class={['panel events', { stale }]}>
  {#if page.fresh.length > 0}
    <button type="button" class="fresh" onclick={() => page.showFresh()}>
      ↑ {page.fresh.length} new {page.fresh.length === 1 ? 'event' : 'events'}
    </button>
  {/if}
  {#if page.capped}
    <p class="notice" role="status">
      Showing the newest {EVENTS_HELD.toLocaleString('en')} events of the range, back to {stamp(oldest(page.events) ?? span.since, now)}:
      narrow the range or the filters to see older ones.
    </p>
  {/if}
  {#each grouped as d (d.day)}
    <h3>{d.day}</h3>
    <ul>
      {#each d.events as e (e.key)}
        <li class={{ open: opened?.key === e.key }}>
          <button type="button" class="row" aria-expanded={opened?.key === e.key} onclick={() => toggle(e.key)}>
            <span class="time">{clock(at(e.at) ?? 0)}</span>
            <span class="chip {toneOf(e) === 'neutral' ? '' : toneOf(e)}">{tagOf(e.kind)}</span>
            <span class="text">{e.text}{#if e.note !== undefined}{' '}<span class="muted">"{e.note}"</span>{/if}</span>
            <span class="actor">{e.actor === undefined ? 'system' : `${e.actor.name} (${e.actor.role})`}</span>
            <span class="outcome muted">{e.outcome ?? '—'}</span>
          </button>
          {#if opened?.key === e.key}
            <div class="detail">
              <dl>
                {#each details(e) as [k, v] (k)}<dt>{k}</dt><dd>{v}</dd>{/each}
              </dl>
              {#if links(e, members).length > 0}
                <p>{#each links(e, members) as l, i (l.href)}{i > 0 ? ' · ' : ''}<a href={l.href}>{l.label}</a>{/each}</p>
              {/if}
              {#if related(e, page.events).length > 0}
                <h4>Around it</h4>
                <ul class="related">
                  {#each related(e, page.events) as r (r.key)}
                    <li><button type="button" class="link" onclick={() => set({ event: r.key })}>{stamp(at(r.at) ?? 0, now)} {r.text}</button></li>
                  {/each}
                </ul>
              {/if}
            </div>
          {/if}
        </li>
      {/each}
    </ul>
  {:else}
    <p class="muted">{page.reading ? 'Reading the events…' : page.read.error !== null ? "The events couldn't be read." : 'No event in this range matches.'}</p>
  {/each}
  {#if page.reading && page.events.length > 0}
    <p class="muted">Reading older events…</p>
  {/if}
</section>
<p class="muted foot">
  {#if kept !== null}Kept {duration(kept)} (globals.console.events.retention).{/if}
  Refused actions are recorded too, so the trail shows attempts, not only successes. A pipeline's,
  a table's and a job's page show their own events; this page is the whole cluster's.
</p>

<style>
  .ranges {
    display: flex;
    gap: 6px;
    align-items: center;
    margin-bottom: 8px;
  }
  .ranges a {
    padding: 2px 10px;
    border: 1px solid var(--border);
    border-radius: 6px;
    color: var(--text-2);
    text-decoration: none;
  }
  .ranges a[aria-current='true'],
  .ranges button[aria-current='true'] {
    color: var(--text);
    border-color: var(--accent);
    font-weight: 600;
  }
  .custom {
    display: flex;
    gap: 8px;
    align-items: center;
    margin-bottom: 8px;
  }
  .export {
    margin-left: auto;
    display: flex;
    gap: 6px;
    align-items: center;
  }
  .legend {
    margin: 4px 0 0;
  }
  .events h3 {
    font-size: 12px;
    color: var(--text-2);
    margin: 10px 0 4px;
  }
  ul {
    list-style: none;
    margin: 0;
    padding: 0;
  }
  .row {
    display: grid;
    grid-template-columns: 48px 150px 1fr 170px 90px;
    gap: 8px;
    width: 100%;
    text-align: left;
    border: 0;
    border-bottom: 1px solid var(--border);
    border-radius: 0;
    background: none;
    padding: 4px 0;
  }
  .row:hover,
  li.open > .row {
    background: var(--bg-bar);
  }
  .time {
    color: var(--text-2);
    font-variant-numeric: tabular-nums;
  }
  .detail {
    padding: 6px 12px 10px 56px;
    border-bottom: 1px solid var(--border);
  }
  dl {
    display: grid;
    grid-template-columns: max-content 1fr;
    gap: 2px 12px;
    margin: 0 0 6px;
  }
  dt {
    color: var(--text-2);
  }
  dd {
    margin: 0;
  }
  h4 {
    margin: 6px 0 2px;
    font-size: 12px;
  }
  .link {
    border: 0;
    padding: 0;
    background: none;
    color: var(--accent);
    text-align: left;
  }
  .fresh {
    width: 100%;
    margin-bottom: 6px;
    border-color: var(--accent);
    color: var(--accent);
  }
  .foot {
    margin-top: 4px;
  }
</style>
