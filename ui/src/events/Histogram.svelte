<script lang="ts">
  // The range's events a bar a bucket (mockup 09), each bar red, orange, a person's blue, then the
  // rest; a drag across it narrows the list to its times. SVG attributes only: the console's
  // Content-Security-Policy takes no `style` attribute. Drawn at its panel's width in CSS pixels,
  // measured, so its text is the other charts' size whatever the window's.
  import { TONES, ticksThatFit, timeAt, type Histogram } from './view';

  interface Props {
    h: Histogram;
    /** The narrowing shown, in ms, or `null`s. */
    from: number | null;
    to: number | null;
    /** A drag ended across at least one bar: its times. */
    onPick: (from: number, to: number) => void;
  }
  let { h, from, to, onPick }: Props = $props();

  /** Before the panel is measured: the width it was laid out at when it was stretched. */
  const UNMEASURED = 720;
  let box = $state(0);
  const WIDTH = $derived(box > 0 ? box : UNMEASURED);
  const HEIGHT = 64;
  const AXIS = 14;
  const span = $derived((h.bars.at(-1)?.end ?? 0) - (h.bars[0]?.start ?? 0));
  const barWidth = $derived(h.bars.length === 0 ? 0 : WIDTH / h.bars.length);
  const ticks = $derived(ticksThatFit(h.ticks, WIDTH));
  const xOf = (t: number) => (span === 0 ? 0 : ((t - (h.bars[0]?.start ?? 0)) / span) * WIDTH);

  /** Each bar's tones stacked from the bottom: `[tone, y, height]`. */
  const stacks = $derived(
    h.bars.map((b) => {
      let y = HEIGHT - AXIS;
      return TONES.filter((t) => b.n[t] > 0).map((t) => {
        const height = (b.n[t] / h.max) * (HEIGHT - AXIS - 4);
        y -= height;
        return { tone: t, y, height };
      });
    }),
  );

  let svg: SVGSVGElement | undefined = $state();

  /** The panel's width, followed as the window changes. */
  function measure(el: HTMLElement) {
    box = el.clientWidth;
    if (typeof ResizeObserver === 'undefined') return;
    const seen = new ResizeObserver(() => (box = el.clientWidth));
    seen.observe(el);
    return () => seen.disconnect();
  }
  /** A drag under way: where it began and where it is, as shares of the width. */
  let drag = $state<{ a: number; b: number } | null>(null);

  const share = (e: PointerEvent) => {
    const r = svg!.getBoundingClientRect();
    return r.width === 0 ? 0 : Math.min(1, Math.max(0, (e.clientX - r.left) / r.width));
  };
  function down(e: PointerEvent) {
    if (e.button !== 0) return;
    const s = share(e);
    drag = { a: s, b: s };
    svg?.setPointerCapture?.(e.pointerId);
  }
  function move(e: PointerEvent) {
    if (drag !== null) drag = { a: drag.a, b: share(e) };
  }
  function up(e: PointerEvent) {
    if (drag === null) return;
    const a = Math.min(drag.a, share(e));
    const b = Math.max(drag.a, share(e));
    drag = null;
    // Less than a bar is a click, not a narrowing.
    if ((b - a) * h.bars.length < 1) return;
    onPick(timeAt(h, a), timeAt(h, b));
  }
  const picked = $derived(
    drag !== null
      ? { x: Math.min(drag.a, drag.b) * WIDTH, w: Math.abs(drag.b - drag.a) * WIDTH }
      : from !== null && to !== null
        ? { x: xOf(from), w: xOf(to) - xOf(from) }
        : null,
  );
</script>

<div {@attach measure}>
<svg
  bind:this={svg}
  class="histogram"
  width={WIDTH}
  height={HEIGHT}
  viewBox="0 0 {WIDTH} {HEIGHT}"
  role="img"
  aria-label="Events a bar every {Math.round(h.bucket / 60_000)} min; drag across it to narrow the list"
  onpointerdown={down}
  onpointermove={move}
  onpointerup={up}
>
  {#each h.bars as b, i (b.start)}
    <g>
      <title>{b.total} {b.total === 1 ? 'event' : 'events'}</title>
      {#each stacks[i] as s (s.tone)}
        <rect class={s.tone} x={i * barWidth + 0.5} y={s.y} width={Math.max(1, barWidth - 1)} height={s.height} />
      {/each}
    </g>
  {/each}
  {#if picked !== null}
    <rect class="picked" x={picked.x} y="0" width={Math.max(1, picked.w)} height={HEIGHT - AXIS} />
  {/if}
  {#each ticks as k (k.x)}
    <text class="tick" x={k.x * WIDTH} y={HEIGHT - 2}>{k.label}</text>
  {/each}
</svg>
</div>

<style>
  svg {
    display: block;
    cursor: crosshair;
    touch-action: none;
    user-select: none;
  }
  rect {
    fill: var(--grey);
  }
  rect.red {
    fill: var(--red);
  }
  rect.orange {
    fill: var(--orange);
  }
  rect.blue {
    fill: var(--accent);
  }
  rect.picked {
    fill: var(--accent);
    fill-opacity: 0.12;
    stroke: var(--accent);
  }
  text {
    fill: var(--text-2);
    font-size: 11px;
  }
</style>
