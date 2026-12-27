<script lang="ts">
  // A table's page (Admin_Console §4, mockup 07): where it lives and how big it is; its halt, why
  // and how to fix it; its changes, MERGE cost and commit time over a day; its columns at the
  // source against its sink's; its history; the jobs that copied it; an operator's "Copy again".
  // Each in its sink's and write mode's words (DA-API-24).
  import type { Client } from '../lib/api';
  import { mayAct, noteBody } from '../lib/actions';
  import Chart from '../lib/Chart.svelte';
  import Dialog from '../lib/Dialog.svelte';
  import { failingNotice, failures, staleNotice, type PartRead } from '../lib/notices';
  import type { Router } from '../lib/router.svelte';
  import type { Session } from '../lib/session';
  import { reportsMergeCost } from '../model/facts';
  import { modeOf, sinkWords } from '../model/sinks';
  import type { Model } from '../model/model.svelte';
  import { activity, marks } from '../pipelines/detail';
  import { HISTORY_SINCE_S, TABLE_PART_NAMES, TABLE_PARTS, type TablePage } from './page.svelte';
  import { jobHref } from '../snapshots/rows';
  import { columnRows, copies, copyLines, haltPanel, RUNBOOK, sinkFacts, sinkOf, tableHeader } from './view';

  interface Props {
    page: TablePage;
    model: Model;
    session: Session;
    api: Client;
    router: Router;
    now: number;
    /** The live updates stopped: every number is as of `last`. */
    stale: boolean;
    last: number | null;
    /** Offline: actions wait. */
    offline: boolean;
  }
  let { page, model, session, api, router, now, stale, last, offline }: Props = $props();

  const d = $derived(page.detail);
  // Its pipeline's sink, from the list: right before the detail is read, and its write mode.
  const at = $derived(model.facts.pipelines.find((p) => p.id === page.pipeline)?.sink);
  const words = $derived(sinkWords(d?.sink_type ?? at?.type, at?.write_mode));
  // A Kafka table's mode is known once the list has named its pipeline: until then it may be a
  // mirror's upsert topic, which no job truncates, so none is offered and the dialog says nothing
  // of what the copy does by mode (DA-API-24).
  const modeKnown = $derived(!((d?.sink_type ?? at?.type) === 'kafka' && at === undefined));
  const mayTruncate = $derived(words.truncates !== null && modeKnown);
  const head = $derived(d === null ? null : tableHeader(d, words));
  const sink = $derived(d === null ? 'Delta' : sinkOf(d));
  // The MERGE's files over a day: Delta's only (M19g).
  const merges = $derived(reportsMergeCost(d?.sink_type ?? at?.type));
  const halt = $derived(d === null ? null : haltPanel(d, now, words));
  // An upsert topic's cleanup policy warns once the mode is known, as the truncate waits for it.
  const facts = $derived(d === null ? [] : sinkFacts(d, modeKnown ? modeOf(at ?? { type: d.sink_type ?? 'delta' }) : null));
  const columns = $derived(d === null ? [] : columnRows(d.columns, words));
  const jobs = $derived(d === null ? [] : copies(d.jobs, now));
  /** Its detail not read yet: the columns and jobs aren't known, only being read. */
  const reading = $derived(page.read.detail.at === null && page.read.detail.error === null);
  const lines = $derived(activity(page.events, now));
  const since = $derived(now / 1000 - HISTORY_SINCE_S);
  const drawn = $derived(marks(page.events, since));
  const failing = $derived(
    failingNotice(failures(TABLE_PARTS.map((p): [string, PartRead] => [TABLE_PART_NAMES[p], page.read[p]]), now)),
  );
  const series = (s: string) => page.series[s] ?? [];
  const pipelineHref = $derived(`/ui/pipelines/${encodeURIComponent(page.pipeline)}`);
  const desired = $derived(model.facts.pipelines.find((p) => p.id === page.pipeline)?.desired_state ?? null);

  let hovered = $state<string | null>(null);
  let copying = $state(false);
  let truncate = $state(false);
  const blocked = $derived(
    offline
      ? 'Offline: actions wait until the console is live again.'
      : desired !== null && desired !== 'running'
        ? `${page.pipeline} is ${desired}: resume it first, then copy the table.`
        : null,
  );

  function openCopy() {
    truncate = false;
    copying = true;
  }

  async function copy(note: string): Promise<string | null> {
    try {
      const { job_id } = await api.send<{ job_id: string }>(
        'POST',
        `/v1/pipelines/${encodeURIComponent(page.pipeline)}/snapshots`,
        { tables: [page.table], truncate: truncate && mayTruncate, ...noteBody(note) },
      );
      router.go(jobHref(job_id));
      return null;
    } catch (e) {
      return e instanceof Error ? e.message : String(e);
    }
  }
</script>

{#if page.missing}
  <h2>{page.table}</h2>
  <p role="alert">
    {page.pipeline} has no trace of a table {page.table}: none is configured, halted, copied or in its sink.
  </p>
  <a href="/ui/tables">All tables →</a>
{:else}
  <h2>
    {page.table}
    {#if head !== null}<span class="chip {head.state.tone}">{head.state.label}</span>{/if}
  </h2>
  {#if head !== null}
    <p class="where muted">in <a href={pipelineHref}>{page.pipeline}</a>{head.where.slice(3 + page.pipeline.length)}</p>
  {/if}
  {#if mayAct(session.role)}
    <div class="actions">
      <button type="button" disabled={offline || d === null} onclick={openCopy}>Copy again…</button>
    </div>
  {/if}
  {#if stale}
    <p class="notice" role="status">{staleNotice(last, now)}</p>
  {/if}
  {#if failing !== null}
    <p class="notice failing" role="alert">{failing}</p>
  {/if}
  {#if d?.live_error}
    <p class="notice failing" role="alert">
      The node that runs {page.pipeline} couldn't be asked ({d.live_error.error}): its figures of the table are left out.
    </p>
  {/if}

  {#if halt !== null}
    <section class="panel halt">
      <h3>{halt.title}</h3>
      <p class="detail">{halt.detail}</p>
      <p>To fix: {halt.fix} <a href={RUNBOOK} target="_blank" rel="noopener">Runbook: a halted table →</a></p>
      <p class="muted">{halt.dropped}</p>
    </section>
  {/if}

  {#if facts.length > 0}
    <section class={['panel', { stale }]}>
      <h3>In {sink}</h3>
      <dl>
        {#each facts as f (f.label)}<dt>{f.label}</dt><dd class={f.tone}>{f.value}</dd>{/each}
      </dl>
    </section>
  {/if}

  <section class={['panel charts', { stale }]}>
    <h3>This table, 24 h</h3>
    <div class="three">
      <Chart
        label="Changes/min, 24 h"
        unit="changes/min"
        points={series('changes_per_minute')}
        {since}
        until={now / 1000}
        marks={drawn}
        {hovered}
        onHover={(k) => (hovered = k)}
        height={120}
      />
      {#if merges}
        <Chart
          label="Files rewritten / MERGE, 24 h"
          unit="files"
          points={series('files_rewritten')}
          {since}
          until={now / 1000}
          marks={drawn}
          {hovered}
          onHover={(k) => (hovered = k)}
          height={120}
        />
      {/if}
      <Chart
        label="Commit duration, 24 h"
        unit="seconds"
        points={series('commit_seconds')}
        {since}
        until={now / 1000}
        marks={drawn}
        {hovered}
        onHover={(k) => (hovered = k)}
        height={120}
      />
    </div>
  </section>

  <div class="cols">
    <section class={['panel', { stale }]}>
      <h3>Schema · source vs {sink}</h3>
      <table class="columns">
        <thead><tr><th>Column</th><th>Source</th><th>{sink}</th><th></th></tr></thead>
        <tbody>
          {#each columns as c (c.name)}
            <tr>
              <td>{c.name}{c.key ? ' 🔑' : ''}</td>
              <td>{c.source}</td>
              <td>{c.delta}</td>
              <td class={c.state.tone}>{c.state.label}</td>
            </tr>
          {:else}
            <tr>
              <td colspan="4" class="muted">
                {reading ? 'Reading its columns…' : "No columns known: the pipeline hasn't read the table's schema yet."}
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
    </section>

    <aside>
      <section class={['panel', { stale }]}>
        <h3>History of this table</h3>
        <ul class="history">
          {#each lines as e (e.key)}
            <li
              class={[e.severity, { on: e.key === hovered }]}
              onmouseenter={() => (hovered = e.key)}
              onmouseleave={() => (hovered = null)}
            >
              <span class="when">{e.when}</span>
              <span>{e.text}{#if e.who !== null}<span class="muted"> · {e.who}</span>{/if}</span>
            </li>
          {:else}
            <li class="muted">Nothing recorded about it yet.</li>
          {/each}
        </ul>
      </section>
      <section class={['panel', { stale }]}>
        <h3>Snapshot jobs that copied it</h3>
        <ul class="copies">
          {#each jobs as j (j.href)}
            <li><a href={j.href}>{j.job}</a> {j.text}</li>
          {:else}
            <li class="muted">{reading ? 'Reading its jobs…' : 'No job has copied it.'}</li>
          {/each}
        </ul>
      </section>
    </aside>
  </div>

  {#if copying && d !== null}
    <Dialog
      title="Copy {page.table} again?"
      lines={modeKnown ? copyLines(d, truncate && mayTruncate, words) : copyLines(d, false, words).slice(0, 1)}
      recorded="snapshot started by {session.name} ({session.role})"
      confirm="Copy the table"
      {blocked}
      onConfirm={copy}
      onClose={() => (copying = false)}
    >
      {#if mayTruncate}
        <label><input type="checkbox" bind:checked={truncate} /> Truncate the table first</label>
      {/if}
    </Dialog>
  {/if}
{/if}

<style>
  dl {
    display: grid;
    grid-template-columns: auto 1fr;
    gap: 4px 10px;
    margin: 0;
  }
  dt {
    color: var(--text-2);
  }
  dd {
    margin: 0;
    overflow-wrap: anywhere;
  }
  dd.orange {
    color: var(--orange);
  }
  dd.red {
    color: var(--red);
  }
  h2 {
    display: flex;
    gap: 10px;
    align-items: center;
  }
  .where {
    margin: -6px 0 10px;
  }
  .actions {
    display: flex;
    gap: 6px;
    margin-bottom: 12px;
  }
  .halt {
    border-color: var(--red);
  }
  .halt h3 {
    color: var(--red);
  }
  .detail {
    font-family: ui-monospace, monospace;
  }
  .three {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
    gap: 12px;
  }
  .cols {
    display: grid;
    grid-template-columns: 3fr 2fr;
    gap: 12px;
  }
  table {
    width: 100%;
    border-collapse: collapse;
  }
  th,
  td {
    text-align: left;
    padding: 4px 6px;
    border-bottom: 1px solid var(--border);
  }
  td.orange {
    color: var(--orange);
  }
  td.grey {
    color: var(--text-2);
  }
  ul {
    list-style: none;
    padding: 0;
    margin: 0;
  }
  .history li {
    display: flex;
    gap: 10px;
    padding: 3px 4px;
    border-radius: 4px;
  }
  .history li.on {
    background: var(--bg);
    outline: 1px solid var(--accent);
  }
  .history li.error .when {
    color: var(--red);
  }
  .when {
    color: var(--text-2);
    min-width: 80px;
    font-variant-numeric: tabular-nums;
  }
  .copies li {
    padding: 2px 0;
  }
</style>
