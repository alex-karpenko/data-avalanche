<script lang="ts">
  // The Snapshots section (Admin_Console §4, mockup 08): the running jobs with their progress and
  // what lake readers see, the queued ones, the last 24 hours a lane a pipeline, then every job
  // with its parameters, who asked, its progress and how it ended; filters in the address.
  import { onMount } from 'svelte';
  import { rowsNav } from '../lib/lists';
  import { failingNotice, failures, staleNotice } from '../lib/notices';
  import type { Router } from '../lib/router.svelte';
  import { PART_NAMES, type Model } from '../model/model.svelte';
  import {
    counts,
    JOBS_REREAD_MS,
    jobRows,
    parseQuery,
    plotWidth,
    queryString,
    queuedLines,
    runningCards,
    SHOWS,
    timeline,
    view,
    type JobsQuery,
  } from './rows';
  import Timeline from './Timeline.svelte';

  interface Props {
    model: Model;
    router: Router;
    now: number;
    /** The live updates stopped: every number is as of `last`. */
    stale: boolean;
    last: number | null;
  }
  let { model, router, now, stale, last }: Props = $props();

  /** The timeline's panel, measured: the lanes take what the names leave. */
  let span = $state(0);
  const width = $derived(plotWidth(span));
  const measure = (box: HTMLElement) => {
    span = box.clientWidth;
    if (typeof ResizeObserver === 'undefined') return;
    const seen = new ResizeObserver(() => (span = box.clientWidth));
    seen.observe(box);
    return () => seen.disconnect();
  };
  const q = $derived(parseQuery(router.query));
  const all = $derived(jobRows(model.facts, now));
  const shown = $derived(view(all, q));
  const n = $derived(counts(all));
  const cards = $derived(runningCards(model.facts, now));
  const queued = $derived(queuedLines(model.facts, now));
  const day = $derived(timeline(model.facts.jobs, now, width));
  const pipelines = $derived([...new Set([...model.facts.pipelines.map((p) => p.id), ...all.map((r) => r.pipeline)])].sort());
  const askers = $derived([...new Set(all.map((r) => r.requestedBy))].sort((a, b) => a.localeCompare(b)));
  const failing = $derived(failingNotice(failures([[PART_NAMES.jobs, model.read.jobs]], now)));

  onMount(() => {
    const timer = setInterval(() => {
      if (document.hidden) return;
      if (model.facts.jobs.some((j) => j.finished_at === null)) void model.load(['jobs']);
    }, JOBS_REREAD_MS);
    return () => clearInterval(timer);
  });

  const at = (l: JobsQuery) => `/ui/snapshots${queryString(l)}`;
  const set = (change: Partial<JobsQuery>) => router.replace(at({ ...q, ...change }));
</script>

<h2>Snapshots</h2>
{#if stale}
  <p class="notice" role="status">{staleNotice(last, now)}</p>
{/if}
{#if failing !== null}
  <p class="notice failing" role="alert">{failing}</p>
{/if}
{#each model.facts.jobsUnreadable as u (u.pipeline)}
  <p class="notice failing unreadable" role="alert">{u.pipeline}: {u.error}. Its jobs aren't listed.</p>
{/each}

<section class={['panel running', { stale }]}>
  <h3>Running now · {cards.length} · queued {queued.length}</h3>
  {#each cards as c (c.href)}
    <div class="card">
      <p><a class="open" href={c.href}>{c.short}</a> {c.title.slice(c.short.length)}</p>
      <p>{c.progress}</p>
      <p class="muted">{c.by}</p>
      {#if c.lake !== null}<p class="lake">{c.lake}</p>{/if}
    </div>
  {:else}
    <p class="muted">No job runs now.</p>
  {/each}
  {#each queued as j (j.href)}
    <p class="queued">Queued: <a href={j.href}>{j.short}</a> {j.text}</p>
  {/each}
</section>

<section class={['panel', { stale }]}>
  <h3>Last 24 hours</h3>
  <div {@attach measure}><Timeline t={day} {width} /></div>
</section>

<section class={['panel', { stale }]}>
  <h3>All jobs</h3>
  <nav class="chips" aria-label="Show">
    {#each SHOWS as s (s.id)}
      <a
        href={at({ ...q, show: s.id })}
        aria-current={q.show === s.id ? 'true' : undefined}
        onclick={(e) => (e.preventDefault(), set({ show: s.id }))}
      >
        {s.label} <b>{n[s.id]}</b>
      </a>
    {/each}
  </nav>
  <div class="filters">
    <label>
      Pipeline
      <select name="pipeline" value={q.pipeline ?? ''} onchange={(e) => set({ pipeline: e.currentTarget.value || null })}>
        <option value="">any</option>
        {#each pipelines as id (id)}<option value={id}>{id}</option>{/each}
      </select>
    </label>
    <label>
      Started by
      <select name="by" value={q.by ?? ''} onchange={(e) => set({ by: e.currentTarget.value || null })}>
        <option value="">anyone</option>
        {#each askers as who (who)}<option value={who}>{who}</option>{/each}
      </select>
    </label>
  </div>
  <table class="jobs" {@attach rowsNav((to) => router.go(to))}>
    <thead>
      <tr>
        <th>Job</th><th>Pipeline</th><th>Tables</th><th class="tick w14">State</th><th>Started</th><th>By</th><th class="tick w14">Rows</th><th class="tick w12">Took / ETA</th><th>Options</th>
      </tr>
    </thead>
    <tbody>
      {#each shown as r (r.id)}
        <tr>
          <td><a class="open" href={r.href}>{r.short}</a></td>
          <td><a href={r.pipelineHref}>{r.pipeline}</a></td>
          <td>{r.tables}</td>
          <td class="tick"><span class="chip {r.state.tone}">{r.state.label}</span></td>
          <td>{r.started}</td>
          <td class="by">{r.by}</td>
          <td class="tick">{r.rows}</td>
          <td class="tick">{r.took}</td>
          <td class="muted">{r.options}</td>
        </tr>
      {:else}
        <tr><td colspan="9" class="muted">No job shown: change the filters.</td></tr>
      {/each}
    </tbody>
  </table>
  <p class="muted foot">
    A job is shown by the last 8 characters of its id's uuid; its page has the full id. The list
    has every running and queued job, and each pipeline keeps its 100 newest ended jobs.
  </p>
</section>

<style>
  .card {
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 6px 10px;
    margin-bottom: 8px;
  }
  .card p {
    margin: 2px 0;
  }
  .lake {
    color: var(--orange);
  }
  table {
    width: 100%;
    border-collapse: collapse;
  }
  th,
  td {
    text-align: left;
    padding: 5px 8px;
    border-bottom: 1px solid var(--border);
    white-space: nowrap;
  }
  td.by {
    white-space: normal;
  }
  tbody tr {
    cursor: pointer;
  }
  tbody tr:hover {
    background: var(--bg);
  }
  .foot {
    margin-top: 8px;
  }
</style>
