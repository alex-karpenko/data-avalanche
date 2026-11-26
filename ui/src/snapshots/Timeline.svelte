<script lang="ts">
  // The last 24 hours a lane a pipeline (mockup 08): each job a bar from its ask to its end,
  // coloured by its state, its state said in its title too; a bar opens its job.
  import type { Timeline } from './rows';

  let { t, width }: { t: Timeline; width: number } = $props();

  const LANE = 18;
  const NAMES = 120;
  const height = $derived(t.lanes.length * LANE + 18);
</script>

{#if t.lanes.length === 0}
  <p class="muted">No job ran in the last 24 hours.</p>
{:else}
  <svg class="timeline" viewBox="0 0 {NAMES + width} {height}" role="img" aria-label="The snapshot jobs of the last 24 hours">
    {#each t.lanes as lane, i (lane.pipeline)}
      <text class="lane-name" x="0" y={i * LANE + 12}>{lane.pipeline}</text>
      <line class="lane" x1={NAMES} x2={NAMES + width} y1={i * LANE + 8} y2={i * LANE + 8} />
      {#each lane.bars as b (b.href)}
        <a href={b.href}>
          <title>{b.title}</title>
          <rect class={b.tone} x={NAMES + b.x} y={i * LANE + 2} width={b.w} height={LANE - 6} rx="2" />
        </a>
      {/each}
    {/each}
    {#each t.ticks as k (k.label)}
      <text class="tick" x={NAMES + k.x} y={height - 2}>{k.label}</text>
    {/each}
  </svg>
  <p class="muted">Green completed · blue running · red failed · grey queued or cancelled. Hover a bar for its job; click to open it.</p>
{/if}

<style>
  svg {
    width: 100%;
    height: auto;
  }
  text {
    fill: var(--text-2);
    font-size: 11px;
  }
  .tick {
    text-anchor: middle;
  }
  .lane {
    stroke: var(--border);
  }
  rect {
    fill: var(--grey);
  }
  rect.green {
    fill: var(--green);
  }
  rect.blue {
    fill: var(--accent);
  }
  rect.orange {
    fill: var(--orange);
  }
  rect.red {
    fill: var(--red);
  }
</style>
