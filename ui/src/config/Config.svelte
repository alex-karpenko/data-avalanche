<script lang="ts">
  // The Config section (Admin_Console §4; mockup 10): the running config with its secrets masked,
  // the generations with a diff between any two, and which generation each node runs. The
  // console never edits config.
  import { untrack } from 'svelte';
  import { stamp } from '../lib/format';
  import { failingNotice, failures, staleNotice } from '../lib/notices';
  import type { Router } from '../lib/router.svelte';
  import { at } from '../model/facts';
  import { PART_NAMES, type Model } from '../model/model.svelte';
  import { CONFIG_PART_NAMES, type ConfigPage } from './page.svelte';
  import { diffTitle, generationLines, nodeRows, pair, pick, sections, TABS, type Tab } from './view';

  interface Props {
    page: ConfigPage;
    model: Model;
    router: Router;
    tab: Tab;
    now: number;
    stale: boolean;
    last: number | null;
  }
  let { page, model, router, tab, now, stale, last }: Props = $props();

  const current = $derived(page.current);
  const running = $derived(current === undefined ? null : (page.texts[current.generation] ?? null));
  const shown = $derived(pair(router.query, page.generations));
  const diff = $derived(shown === null ? null : (page.diffs[`${shown.from}-${shown.to}`] ?? null));
  const to = $derived(shown === null ? undefined : page.generations.find((g) => g.generation === shown.to));
  const nodes = $derived(model.facts.config === null ? [] : nodeRows(model.facts.config));
  const failing = $derived(
    failingNotice(
      failures(
        [
          [CONFIG_PART_NAMES.generations, page.read.generations],
          ...(tab === 'running' ? [[CONFIG_PART_NAMES.text, page.read.text] as [string, typeof page.read.text]] : []),
          ...(tab === 'generations' ? [[CONFIG_PART_NAMES.diff, page.read.diff] as [string, typeof page.read.diff]] : []),
          ...(tab === 'nodes' ? [[PART_NAMES.config, model.read.config] as [string, typeof model.read.config]] : []),
        ],
        now,
      ),
    ),
  );

  $effect(() => {
    if (tab !== 'running' || current === undefined) return;
    const n = current.generation;
    untrack(() => void page.loadText(n));
  });
  $effect(() => {
    // A node's file changes with no event (its hash is gossiped within 15 s): read on each visit.
    if (tab !== 'nodes') return;
    untrack(() => void model.load(['config']));
  });
  $effect(() => {
    if (tab !== 'generations' || shown === null) return;
    const { from, to } = shown;
    untrack(() => void page.loadDiff(from, to));
  });

  function choose(e: MouseEvent, n: number) {
    e.preventDefault();
    router.replace(pick(shown, n, e.shiftKey, page.generations));
  }
</script>

<h2>Config</h2>
{#if stale}
  <p class="notice" role="status">{staleNotice(last, now)}</p>
{/if}
{#if failing !== null}
  <p class="notice failing" role="alert">{failing}</p>
{/if}
<nav class="tabs" aria-label="Config">
  {#each TABS.filter((t) => t.id !== 'validate') as t (t.id)}
    <a href={t.path} aria-current={tab === t.id ? 'page' : undefined}>{t.label}</a>
  {/each}
</nav>

{#if tab === 'running'}
  <section class="panel" class:stale>
    {#if current === undefined}
      <p class="muted">{page.read.generations.error === null ? 'Reading the generations…' : 'No generation could be read.'}</p>
    {:else}
      {@const l = generationLines(current, now)}
      <h3>Generation {l.title}</h3>
      <p class="muted">{l.from}. Secrets are masked: a <code>${'{VAR}'}</code> as written, a literal as the start of its fingerprint.</p>
      {#if running === null}
        <p class="muted">Reading its text…</p>
      {:else}
        <pre class="text">{running.text}</pre>
      {/if}
    {/if}
  </section>
{:else if tab === 'generations'}
  <div class="split">
    <section class="panel list" class:stale>
      <p class="muted">Click one, then shift-click another to compare.</p>
      <ul>
        {#each page.generations as g (g.generation)}
          {@const l = generationLines(g, now)}
          <li class:picked={shown !== null && (g.generation === shown.from || g.generation === shown.to)}>
            <a href="/ui/config/generations?to={g.generation}" onclick={(e) => choose(e, g.generation)}>
              <b>{l.title}</b>{#if g.current}{' '}<span class="chip green">running</span>{/if}
              <span class="muted">{l.from}</span>
            </a>
          </li>
        {/each}
      </ul>
      {#if page.next !== null}
        <button type="button" onclick={() => void page.more()}>Older generations</button>
      {/if}
    </section>
    <section class="panel diff" class:stale>
      {#if shown === null}
        <p class="muted">Pick two generations to compare.</p>
      {:else if diff === null}
        <p class="muted">Reading the diff from {shown.from} to {shown.to}…</p>
      {:else}
        <h3>{diffTitle(diff)}</h3>
        {#each sections(diff, to, model.facts.config, now) as s (s.title)}
          <div class="section">
            <h4>{s.title}{#if s.whole !== null}{' '}<span class="chip {s.whole.tone}">{s.whole.label}</span>{/if}</h4>
            {#each s.rows as r (r.path)}
              <div class="change">
                <code class="path">{r.path}</code>
                {#if r.before !== null}<code class="before">- {r.before}</code>{/if}
                {#if r.after !== null}<code class="after">+ {r.after}</code>{/if}
                <span class="chip {r.did.tone}">{r.did.label}</span>
              </div>
            {/each}
          </div>
        {:else}
          <p class="muted">The two generations are the same as written: a <code>${'{VAR}'}</code> whose value changed isn't a change here.</p>
        {/each}
        <p class="muted">
          Each change says what a reload of it did: applied in place, restarted the pipeline, or waits for each node's restart
          (listed under Nodes as restart pending). A changed secret shows as a changed fingerprint.
        </p>
      {/if}
    </section>
  </div>
{:else if tab === 'nodes'}
  <section class="panel" class:stale>
    <table class="nodes">
      <thead><tr><th>Node</th><th>Runs</th><th>Its file</th><th>Restart pending</th></tr></thead>
      <tbody>
        {#each nodes as n (n.node)}
          <tr>
            <td><a href="/ui/cluster/nodes/{encodeURIComponent(n.node)}">{n.node}</a></td>
            <td>{n.runs}{#if n.behind}{' '}<span class="chip orange">behind</span>{/if}</td>
            <td>
              <span class="chip {n.file.tone}">{n.file.text}</span>
              {#if n.file.check !== null}{' '}<a href={n.file.check}>check it</a>{/if}
            </td>
            <td>{n.pending}</td>
          </tr>
        {:else}
          <tr><td colspan="4" class="muted">{model.read.config.at === null ? "Reading the nodes' config…" : 'No node answered.'}</td></tr>
        {/each}
      </tbody>
    </table>
    <p class="muted">
      A node's file is compared with the generation the cluster runs by its fingerprint. A reload publishes one node's own file:
      check the file of the node you changed.
      {#if model.read.config.at !== null}As of {stamp(model.read.config.at, now)}.{/if}
    </p>
  </section>
{/if}

<style>
  .tabs {
    display: flex;
    gap: 4px;
    margin-bottom: 10px;
    border-bottom: 1px solid var(--border);
  }
  .tabs a {
    padding: 4px 12px;
    color: var(--text-2);
    text-decoration: none;
    border-bottom: 2px solid transparent;
  }
  .tabs a[aria-current='page'] {
    color: var(--text);
    border-bottom-color: var(--accent);
    font-weight: 600;
  }
  .text {
    margin: 0;
    padding: 8px;
    overflow-x: auto;
    background: var(--bg);
    border-radius: 6px;
    font-size: 12px;
  }
  .split {
    display: grid;
    grid-template-columns: minmax(220px, 1fr) 2fr;
    gap: 12px;
    align-items: start;
  }
  ul {
    list-style: none;
    margin: 0 0 8px;
    padding: 0;
  }
  li a {
    display: block;
    padding: 5px 6px;
    border-radius: 6px;
    color: var(--text);
    text-decoration: none;
  }
  li a .muted {
    display: block;
  }
  li.picked a {
    background: var(--blue-bg);
  }
  .section {
    margin-bottom: 8px;
  }
  h4 {
    margin: 6px 0 2px;
    font-size: 13px;
  }
  .change {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    align-items: baseline;
    padding: 2px 0 2px 12px;
  }
  .before {
    color: var(--red);
  }
  .after {
    color: var(--green);
  }
  .nodes {
    width: 100%;
    border-collapse: collapse;
  }
  .nodes th,
  .nodes td {
    text-align: left;
    padding: 4px 8px;
    border-bottom: 1px solid var(--border);
  }
</style>
