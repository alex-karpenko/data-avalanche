<script lang="ts">
  // The Tables section (Admin_Console §4, mockup 07): every table across pipelines, worst first,
  // with how fresh it is for lake readers; filters by state, schema change, pipeline and name, and
  // a column's sort, all in the address; ↑/↓ and Enter move and open.
  import { onMount } from 'svelte';
  import { rowsNav } from '../lib/lists';
  import { failingNotice, failures, staleNotice, type PartRead } from '../lib/notices';
  import type { Router } from '../lib/router.svelte';
  import { PART_NAMES, type Model } from '../model/model.svelte';
  import Sparkline from '../overview/Sparkline.svelte';
  import type { TableLines } from './lines.svelte';
  import { counts, footnote, parseQuery, queryString, SHOWS, sortBy, tableRows, view, type Column, type TablesQuery } from './rows';

  interface Props {
    model: Model;
    lines: TableLines;
    router: Router;
    now: number;
    /** The live updates stopped: every number is as of `last`. */
    stale: boolean;
    last: number | null;
  }
  let { model, lines, router, now, stale, last }: Props = $props();

  const all = $derived(tableRows(model.facts, lines.schema, lines.lines, now));
  const allDelta = $derived(all.every((r) => r.merges));
  const anyDelta = $derived(all.length === 0 || all.some((r) => r.merges));
  // `?show=costly` is Delta's: with no Delta table listed (no chip) it shows all.
  const asked = $derived(parseQuery(router.query));
  const q = $derived(asked.show === 'costly' && !anyDelta ? { ...asked, show: 'all' as const } : asked);
  const shown = $derived(view(all, q));
  const n = $derived(counts(all));
  const pipelines = $derived(model.facts.pipelines.map((p) => p.id).sort());
  const failing = $derived(
    failingNotice(
      failures(
        [
          [PART_NAMES.tables, model.read.tables],
          [PART_NAMES.jobs, model.read.jobs],
          ["the tables' lines", lines.read.lines],
          ['the schema changes', lines.read.schema],
        ] as [string, PartRead][],
        now,
      ),
    ),
  );

  const at = (l: TablesQuery) => `/ui/tables${queryString(l)}`;
  const set = (change: Partial<TablesQuery>) => router.replace(at({ ...q, ...change }));

  onMount(() => void lines.ensure());

  // `width`: a column whose value ticks keeps that width (app.css), so the table stays still.
  // Every sink's tables in one list: "Delta version" while all are Delta's, else "Version"; the
  // MERGE's files while any is Delta's, its cell empty on another sink's row (M19g).
  // "Costly MERGE" is a Delta table's: no chip while none is listed (DA-API-24).
  const chips = $derived(SHOWS.filter((s) => s.id !== 'costly' || anyDelta));
  const headings: { column: Column | null; label: string; width?: string }[] = $derived([
    { column: 'table', label: 'Table' },
    { column: 'pipeline', label: 'Pipeline' },
    { column: null, label: 'State' },
    { column: 'fresh', label: 'Fresh as of', width: 'w20' },
    { column: 'changes', label: 'Changes/min, 6 h', width: 'ws8' },
    { column: 'version', label: allDelta ? 'Delta version' : 'Version' },
    ...(anyDelta ? [{ column: null, label: 'Files rewritten / MERGE' }] : []),
    { column: null, label: 'Schema' },
  ]);
</script>

<h2>Tables</h2>
{#if stale}
  <p class="notice" role="status">{staleNotice(last, now)}</p>
{/if}
{#if failing !== null}
  <p class="notice failing" role="alert">{failing}</p>
{/if}
{#each model.facts.tablesUnreachable as u (u.pipeline)}
  <p class="notice failing unreachable" role="alert">{u.pipeline}: {u.error}. Only its halted tables are listed.</p>
{/each}

<nav class="chips" aria-label="Show">
  {#each chips as s (s.id)}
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
  <input
    type="search"
    aria-label="Filter by table or pipeline"
    placeholder="schema.table or pipeline…"
    value={q.text}
    oninput={(e) => set({ text: e.currentTarget.value })}
  />
</div>

<table class={{ stale }} {@attach rowsNav((to) => router.go(to))}>
  <thead>
    <tr>
      {#each headings as h (h.label)}
        <th
          class={h.width === undefined ? undefined : `tick ${h.width}`}
          aria-sort={h.column !== null && q.sort === h.column ? (q.desc ? 'descending' : 'ascending') : undefined}
        >
          {#if h.column !== null}
            {const column = $derived(h.column)}
            <a href={at(sortBy(q, column))} onclick={(e) => (e.preventDefault(), set(sortBy(q, column)))}>{h.label}</a>
          {:else}{h.label}{/if}
        </th>
      {/each}
    </tr>
  </thead>
  <tbody>
    {#each shown as r (r.key)}
      <tr>
        <td><a class="open" href={r.href}>{r.table}</a></td>
        <td><a href={r.pipelineHref}>{r.pipeline}</a></td>
        <td><span class="chip {r.state.tone}">{r.state.label}</span></td>
        <td class="tick">{r.fresh}</td>
        <td class="changes tick">
          {#if r.points.length > 1}<Sparkline points={r.points} />{/if}
          {r.changes ?? '—'}
        </td>
        <td>{r.version ?? '—'}</td>
        {#if anyDelta}<td class={['files', { orange: r.costly }]}>{r.files ?? '—'}</td>{/if}
        <td class={['schema', { red: r.listed === 'halted' }]}>{r.schema}</td>
      </tr>
    {:else}
      <tr><td colspan={anyDelta ? 8 : 7} class="muted">No table shown: change the filters.</td></tr>
    {/each}
  </tbody>
</table>
<p class="muted foot">{footnote(all)}</p>

<style>
  table {
    width: 100%;
    border-collapse: collapse;
    background: var(--bg-panel);
  }
  th,
  td {
    text-align: left;
    padding: 6px 8px;
    border-bottom: 1px solid var(--border);
    white-space: nowrap;
  }
  th a {
    color: var(--text-2);
    text-decoration: none;
  }
  tbody tr {
    cursor: pointer;
  }
  tbody tr:hover {
    background: var(--bg);
  }
  .orange {
    color: var(--orange);
  }
  .schema {
    white-space: normal;
    color: var(--text-2);
  }
  .schema.red {
    color: var(--red);
  }
  .foot {
    margin-top: 8px;
  }
</style>
