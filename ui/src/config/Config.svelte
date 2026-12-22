<script lang="ts">
  // The Config section (Admin_Console §4; mockup 10): the running config with its secrets masked,
  // the generations with a diff between any two, and which generation each node runs. The
  // console never edits config.
  import { untrack } from 'svelte';
  import { mayAct, NOTE_MAX } from '../lib/actions';
  import { stamp } from '../lib/format';
  import { failingNotice, failures, staleNotice } from '../lib/notices';
  import type { Router } from '../lib/router.svelte';
  import type { Session } from '../lib/session';
  import { at } from '../model/facts';
  import { PART_NAMES, type Model } from '../model/model.svelte';
  import { needsAccept, recordedAs, wouldChange, type Check } from './check.svelte';
  import { CONFIG_PART_NAMES, type ConfigPage } from './page.svelte';
  import { diffTitle, generationLines, nodeRows, pair, pick, sections, TABS, type Tab } from './view';

  interface Props {
    page: ConfigPage;
    /** Validate & reload's check: kept while the console is open. */
    check: Check;
    model: Model;
    session: Session;
    router: Router;
    tab: Tab;
    now: number;
    stale: boolean;
    last: number | null;
    /** No connection: a reload waits. */
    offline: boolean;
  }
  let { page, check, model, session, router, tab, now, stale, last, offline }: Props = $props();

  const operator = $derived(mayAct(session.role));
  /** The nodes whose file can be checked: those the cluster's config read names. */
  const checkable = $derived((model.facts.config?.nodes ?? []).map((n) => n.node));
  /** The node whose file is checked, as the address says, else the first. */
  const node = $derived(router.query.get('node') ?? checkable[0] ?? null);
  let pasting = $state(false);
  let pasted = $state('');
  let accept = $state(false);
  let note = $state('');
  const result = $derived(check.result);
  // A new check, or a reload's re-check that found the file changed, is a new thing to accept: the
  // box ticked for the last one is unticked (this effect writes `accept` and never reads it).
  $effect(() => {
    void check.result;
    accept = false;
  });
  const errors = $derived(result === null || !('refused' in result) ? [] : (result.refused.report?.errors ?? []));
  const warnings = $derived(
    result === null ? [] : 'checked' in result ? result.checked.warnings : (result.refused.report?.warnings ?? []),
  );
  const fromNode = $derived(result !== null && 'node' in result.source ? result.source.node : null);
  const plural = (n: number, one: string) => `${n} ${one}${n === 1 ? '' : 's'}`;
  /** `n2's file against generation 42 · 0 errors · 1 warning`. */
  const heading = $derived(
    result === null
      ? ''
      : [
          `${'node' in result.source ? `${result.source.node}'s file` : 'The YAML pasted'}${'checked' in result ? ` against generation ${result.checked.against_generation}` : ''}`,
          plural(errors.length, 'error'),
          plural(warnings.length, 'warning'),
        ].join(' · '),
  );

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
  {#each TABS.filter((t) => t.id !== 'validate' || operator) as t (t.id)}
    <a href={t.path} aria-current={tab === t.id ? 'page' : undefined}>{t.label}</a>
  {/each}
</nav>

{#if tab === 'running'}
  <section class={['panel', { stale }]}>
    {#if current === undefined}
      <p class="muted">{page.read.generations.error === null ? 'Reading the generations…' : 'No generation could be read.'}</p>
    {:else}
      {const l = $derived(generationLines(current, now))}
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
    <section class={['panel list', { stale }]}>
      <p class="muted">Click one, then shift-click another to compare.</p>
      <ul>
        {#each page.generations as g (g.generation)}
          {const l = $derived(generationLines(g, now))}
          <li class={{ picked: shown !== null && (g.generation === shown.from || g.generation === shown.to) }}>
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
    <section class={['panel diff', { stale }]}>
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
  <section class={['panel', { stale }]}>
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
{:else if tab === 'validate' && !operator}
  <section class="panel">
    <p class="muted">Checking and reloading the config is an operator's.</p>
  </section>
{:else if tab === 'validate'}
  <section class="panel validate">
    <form
      class="source"
      onsubmit={(e) => {
        e.preventDefault();
        void check.check(pasting ? { pasted } : { node: node ?? '' });
      }}
    >
      <label>
        Check the file of
        <select
          name="node"
          value={node ?? ''}
          disabled={pasting}
          onchange={(e) => router.replace(`/ui/config/validate?node=${encodeURIComponent(e.currentTarget.value)}`)}
        >
          {#each [...new Set([...checkable, ...(node === null ? [] : [node])])] as n (n)}<option value={n}>{n}</option>{/each}
        </select>
      </label>
      or
      <button type="button" aria-pressed={pasting} onclick={() => (pasting = !pasting)}>{pasting ? 'check a node\'s file' : 'paste YAML…'}</button>
      <button type="submit" class="primary" disabled={check.busy !== null || (pasting ? pasted.trim() === '' : node === null)}>
        {check.busy === 'check' ? 'Validating…' : 'Validate'}
      </button>
    </form>
    {#if pasting}
      <textarea class="pasted" aria-label="The YAML to check" rows="10" bind:value={pasted}></textarea>
    {/if}
    <p class="muted">A reload publishes the chosen node's own file, so pick the node whose file you changed. Pasted YAML can be validated, not reloaded.</p>

    {#if check.error !== null}
      <p class="notice failing" role="alert">{check.error}</p>
    {/if}
    {#if check.changed === 'file' && fromNode !== null}
      <p class="notice failing" role="alert">{fromNode}'s file changed since it was checked: this is its check now. Nothing was published.</p>
    {:else if check.changed === 'generation' && fromNode !== null && result !== null && 'checked' in result}
      <p class="notice failing" role="alert">Generation {result.checked.against_generation} was published since {fromNode}'s file was checked: this is its check now. Nothing was published.</p>
    {/if}
    {#if result !== null}
      <h3>{heading}</h3>
      {#if 'refused' in result}<p class="notice failing">{result.refused.error}</p>{/if}
      {#if errors.length + warnings.length > 0}
        <table class="report">
          <tbody>
            {#each [...errors, ...warnings] as d, i (i)}
              <tr class={d.severity}>
                <td><span class="chip {d.severity === 'error' ? 'red' : 'orange'}">{d.rule}</span></td>
                <td><code>{d.path || '(the file)'}</code>{#if d.loc !== undefined}{' '}<span class="muted">line {d.loc.line}</span>{/if}</td>
                <td>{d.message}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      {/if}
      {#if 'checked' in result}
        {const lines = $derived(wouldChange(result.checked))}
        {#if !result.checked.secrets_compared}
          <p class="muted">Its secrets weren't compared with the running ones: a pasted text's never are.</p>
        {/if}
        <table class="would">
          <thead><tr><th>Would change</th><th>How</th></tr></thead>
          <tbody>
            {#each lines as l (l.what)}
              <tr><td><code>{l.what}</code></td><td><span class="chip {l.tone}">{l.how}</span></td></tr>
            {:else}
              <tr><td colspan="2" class="muted">Nothing: it is generation {result.checked.against_generation} as written.</td></tr>
            {/each}
          </tbody>
        </table>
        {#if fromNode !== null}
          {const next = $derived(result.checked.against_generation + 1)}
          {#if needsAccept(result.checked)}
            <label class="accept">
              <input type="checkbox" bind:checked={accept} />
              Accept the restart-only change: publish it now; each node takes it at its next start
            </label>
          {/if}
          <label class="note">
            Note (optional, kept with the generation)
            <textarea bind:value={note} maxlength={NOTE_MAX} rows="2"></textarea>
          </label>
          {#if typeof result.checked.hash !== 'string'}
            <p class="muted nohash">{fromNode} names no hash for its file: upgrade it to reload from here.</p>
          {/if}
          <p class="recorded">Recorded as: {recordedAs(session, next, fromNode)}</p>
          <button
            type="button"
            class="primary"
            disabled={offline || !check.canReload(node, accept)}
            onclick={() => void check.reload(fromNode, accept, note)}
          >
            {check.busy === 'reload' ? 'Reloading…' : `Reload as generation ${next}`}
          </button>
        {/if}
      {/if}
    {/if}
    {#if check.published !== null}
      <p class="notice" role="status">
        {#if check.published.unchanged}
          That file is generation {check.published.generation} already: nothing was published.
        {:else}
          Published generation {check.published.generation}.
          <a href="/ui/config/generations?to={check.published.generation}">See what changed</a>
        {/if}
      </p>
    {/if}
    <p class="muted">
      Reload stays off until a check of that same node's file passes, and checks it again on click: a file that changed in between
      is shown again before anything is published.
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
  .source {
    display: flex;
    gap: 8px;
    align-items: center;
    flex-wrap: wrap;
  }
  .pasted {
    width: 100%;
    margin-top: 8px;
    font-family: ui-monospace, monospace;
  }
  .report,
  .would {
    width: 100%;
    border-collapse: collapse;
    margin-bottom: 8px;
  }
  .report td,
  .would td,
  .would th {
    text-align: left;
    padding: 3px 8px;
    border-bottom: 1px solid var(--border);
  }
  .accept,
  .note {
    display: block;
    margin: 8px 0;
  }
  .note textarea {
    display: block;
    width: 100%;
  }
  .primary {
    background: var(--accent);
    border-color: var(--accent);
    color: #fff;
  }
  .primary:disabled {
    opacity: 0.5;
    cursor: default;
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
