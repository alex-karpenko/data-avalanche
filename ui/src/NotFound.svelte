<script lang="ts">
  // An address under `/ui/` that names no page: a mistyped or old link.
  let { path }: { path: string } = $props();
</script>

<h2>Not found</h2>
<p class="muted">There's no page at <code>{path.split('?')[0]}</code>. <a href="/ui/">Go to the Overview</a>.</p>
