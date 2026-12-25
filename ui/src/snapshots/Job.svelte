<script lang="ts">
  // A job's page (Admin_Console §4, mockup 08): its header; each table's copy and what lake
  // readers see of it; its effect on the pipeline since it began; its parameters, the full id to
  // copy; what was recorded of it.
  import type { Client } from '../lib/api';
  import { mayAct, noteBody } from '../lib/actions';
  import Chart from '../lib/Chart.svelte';
  import Dialog from '../lib/Dialog.svelte';
  import { span } from '../lib/format';
  import { failingNotice, failures, staleNotice, type PartRead } from '../lib/notices';
  import type { Router } from '../lib/router.svelte';
  import type { Session } from '../lib/session';
  import { at } from '../model/facts';
  import { sinkWords } from '../model/sinks';
  import type { Model } from '../model/model.svelte';
  import { lagTarget, shortJob } from '../overview/attention';
  import { activity, marks } from '../pipelines/detail';
  import { cancelLines, canCancel, canRetry, retried, retryLines, retryTables, type JobVerb, type Which } from './actions';
  import { EFFECT_LEAD_S, JOB_PART_NAMES, JOB_PARTS, type JobPage } from './page.svelte';
  import { jobHref, nodeOf } from './rows';
  import { jobHeader, jobTables, parameters } from './view';

  interface Props {
    page: JobPage;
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

  const j = $derived(page.job);
  const head = $derived(j === null ? null : jobHeader(j, model.facts, now));
  const tables = $derived(j === null ? [] : jobTables(j));
  const params = $derived(j === null ? [] : parameters(j, model.facts.jobs, now));
  const lines = $derived(activity(page.events, now));
  const since = $derived(j === null ? now / 1000 - EFFECT_LEAD_S : (at(j.requested_at) ?? now) / 1000 - EFFECT_LEAD_S);
  const until = $derived(j === null ? now / 1000 : (at(j.finished_at) ?? now) / 1000);
  const drawn = $derived(marks(page.events, since));
  const failing = $derived(
    failingNotice(failures(JOB_PARTS.map((p): [string, PartRead] => [JOB_PART_NAMES[p], page.read[p]]), now)),
  );
  const series = (s: string) => page.series[s] ?? [];
  const pipelineHref = $derived(j === null ? '' : `/ui/pipelines/${encodeURIComponent(j.pipeline)}`);

  let hovered = $state<string | null>(null);
  let copied = $state(false);
  /** The clipboard refused, or there is none (a console served over plain HTTP). */
  let copyFailed = $state(false);
  let acting = $state<JobVerb | null>(null);
  let which = $state<Which>('not_copied');
  let truncate = $state(false);
  const node = $derived(j === null ? null : nodeOf(model.facts, j.pipeline));
  // The job's tables in their sink's words; a Kafka mirror's job takes no truncate (DA-API-24).
  const sinkAt = $derived(j === null ? undefined : model.facts.pipelines.find((p) => p.id === j.pipeline)?.sink);
  const words = $derived(sinkWords(sinkAt?.type, sinkAt?.write_mode));
  const blocked = $derived(
    offline
      ? 'Offline: actions wait until the console is live again.'
      : acting === 'retry' && j !== null && retryTables(j, which).length === 0
        ? 'Every table was copied: choose all to copy them again.'
        : null,
  );

  /** Opens an action's dialog: a retry truncates as the job did, of the tables not copied. */
  function open(v: JobVerb) {
    which = 'not_copied';
    truncate = words.truncates !== null && (j?.truncate ?? false);
    acting = v;
  }

  async function act(v: JobVerb, note: string): Promise<string | null> {
    const path = `/v1/snapshots/${encodeURIComponent(page.id)}/${v}`;
    try {
      if (v === 'cancel') {
        await api.send('POST', path, noteBody(note));
        void page.load(['job']);
      } else {
        const { job_id } = await api.send<{ job_id: string }>('POST', path, { tables: which, truncate, ...noteBody(note) });
        router.go(jobHref(job_id));
      }
      return null;
    } catch (e) {
      return e instanceof Error ? e.message : String(e);
    }
  }

  async function copyId() {
    try {
      if (navigator.clipboard === undefined) throw new Error('no clipboard');
      await navigator.clipboard.writeText(page.id);
      copied = true;
      copyFailed = false;
    } catch {
      copied = false;
      copyFailed = true;
    }
  }
</script>

{#if page.missing}
  <h2>Job</h2>
  <p role="alert">There is no job {page.id}: its pipeline is gone, or keeps its 100 newest ended jobs only.</p>
  <a href="/ui/snapshots">All jobs →</a>
{:else if j !== null && head !== null}
  <h2>{head.title} <span class="chip {head.state.tone}">{head.state.label}</span></h2>
  <p class="where muted"><a href={pipelineHref}>{j.pipeline}</a>{head.where.slice(j.pipeline.length)}</p>
  {#if mayAct(session.role) && (canCancel(j) || canRetry(j))}
    <div class="actions">
      {#if canRetry(j)}<button type="button" disabled={offline} onclick={() => open('retry')}>Retry…</button>{/if}
      {#if canCancel(j)}
        <button type="button" class="destructive" disabled={offline} onclick={() => open('cancel')}>Cancel…</button>
      {/if}
    </div>
  {/if}
  {#if stale}
    <p class="notice" role="status">{staleNotice(last, now)}</p>
  {/if}
  {#if failing !== null}
    <p class="notice failing" role="alert">{failing}</p>
  {/if}

  <section class={['panel', { stale }]}>
    <h3>Tables</h3>
    <table class="tables">
      <thead><tr><th>Table</th><th class="w14">State</th><th class="tick w14">Rows</th><th class="w14">Copy</th><th class="w16">Lake readers see</th></tr></thead>
      <tbody>
        {#each tables as t (t.table)}
          <tr>
            <td><a href={t.href}>{t.table}</a></td>
            <td><span class="chip {t.state.tone}">{t.state.label}</span></td>
            <td class="tick">{t.rows}</td>
            <td>{t.copy}</td>
            <td class={t.lake.tone}>{t.lake.label}</td>
          </tr>
        {/each}
      </tbody>
    </table>
    {#if j.finished_at === null}
      <p class="muted">
        Rate and ETA come from the rows copied since its first table began and the source's row
        estimates, so they move as the estimates do; none is shown before a minute of copying.
      </p>
    {/if}
  </section>

  <section class={['panel', { stale }]}>
    <h3>Effect on the pipeline, since the start</h3>
    <div class="two">
      <Chart
        label="Rows/s copied"
        unit="rows/s"
        points={series('snapshot_rows_per_second')}
        {since}
        {until}
        marks={drawn}
        {hovered}
        onHover={(k) => (hovered = k)}
        height={140}
      />
      <Chart
        label="{j.pipeline} lag (target {span(lagTarget(model.facts, j.pipeline))})"
        unit="seconds"
        points={series('lag_seconds')}
        {since}
        {until}
        target={lagTarget(model.facts, j.pipeline)}
        marks={drawn}
        {hovered}
        onHover={(k) => (hovered = k)}
        height={140}
      />
    </div>
  </section>

  <div class="cols">
    <section class="panel">
      <h3>Parameters</h3>
      <dl class="parameters">
        {#each params as p (p.label + (p.href ?? p.value))}
          <dt>{p.label}</dt>
          <dd>
            {#if p.href !== null}<a href={p.href}>{p.value}</a>{:else}{p.value}{/if}
            {#if p.label === 'Full id'}
              <button type="button" class="copy" onclick={copyId}>{copied ? 'copied' : copyFailed ? "couldn't copy: select the id" : 'copy'}</button>
            {/if}
          </dd>
        {/each}
      </dl>
    </section>
    <section class={['panel', { stale }]}>
      <h3>Job events</h3>
      <ul class="events">
        {#each lines as e (e.key)}
          <li
            class={[e.severity, { on: e.key === hovered }]}
            onmouseenter={() => (hovered = e.key)}
            onmouseleave={() => (hovered = null)}
          >
            <span class="when">{e.when}</span>
            <span>{e.text}{#if e.who !== null}<span class="muted"> · {e.who}</span>{/if}{#if e.note !== null}<span class="muted"> "{e.note}"</span>{/if}</span>
          </li>
        {:else}
          <li class="muted">Nothing recorded of it yet.</li>
        {/each}
      </ul>
    </section>
  </div>
{:else}
  <h2>Job</h2>
  <p class="muted">Reading the job…</p>
{/if}

{#if acting === 'cancel' && j !== null}
  <Dialog
    title="Cancel job {shortJob(j.job_id)} on {j.pipeline}?"
    lines={cancelLines(j, node, words)}
    recorded={retried('cancel', session)}
    confirm="Cancel the job"
    destructive
    {blocked}
    onConfirm={(note) => act('cancel', note)}
    onClose={() => (acting = null)}
  />
{:else if acting === 'retry' && j !== null}
  <Dialog
    title="Retry job {shortJob(j.job_id)} on {j.pipeline}?"
    lines={retryLines(j, which, truncate, node, words)}
    recorded={retried('retry', session)}
    confirm="Retry the job"
    {blocked}
    onConfirm={(note) => act('retry', note)}
    onClose={() => (acting = null)}
  >
    <fieldset class="which">
      <legend>Tables</legend>
      <label>
        <input type="radio" name="tables" value="not_copied" bind:group={which} /> Only those not copied ({retryTables(j, 'not_copied').length})
      </label>
      <label><input type="radio" name="tables" value="all" bind:group={which} /> All ({j.tables.length})</label>
    </fieldset>
    {#if words.truncates !== null}
      <label><input type="checkbox" name="truncate" bind:checked={truncate} /> Truncate each table first</label>
    {/if}
  </Dialog>
{/if}

<style>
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
  .destructive {
    color: var(--red);
  }
  .which {
    border: 1px solid var(--border);
    border-radius: 6px;
    margin: 8px 0;
  }
  .which label {
    display: block;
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
  .two {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
    gap: 12px;
  }
  .cols {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 12px;
  }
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
  .copy {
    margin-left: 6px;
    font-size: 12px;
    padding: 0 6px;
  }
  ul {
    list-style: none;
    padding: 0;
    margin: 0;
  }
  .events li {
    display: flex;
    gap: 10px;
    padding: 3px 4px;
    border-radius: 4px;
  }
  .events li.on {
    background: var(--bg);
    outline: 1px solid var(--accent);
  }
  .events li.error .when {
    color: var(--red);
  }
  .when {
    color: var(--text-2);
    min-width: 80px;
    font-variant-numeric: tabular-nums;
  }
</style>
