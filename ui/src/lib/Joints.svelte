<script lang="ts">
  // A long name that wraps at its joints. `<wbr>` adds no character, so it copies as written. A
  // single part wider than its place still needs `overflow-wrap: anywhere` there.
  import { joints } from './joints';

  let { text }: { text: string } = $props();
</script>

<!-- On one line: a space here would be part of the name. -->
{#each joints(text) as part, i}{#if i > 0}<wbr />{/if}{part}{/each}
