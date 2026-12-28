<script lang="ts">
  import type { GraphTabProps } from './DataflowTab.svelte'

  let { lineageRect, lineage, lineageError }: GraphTabProps = $props()
</script>

{#if lineage && lineage.relationCount > 0}
  <!-- The layout draws the diagram in an overlay that follows this placeholder. -->
  <div use:lineageRect.placeholder class="h-full bg-white-dark"></div>
{:else}
  <div class="flex h-full items-center justify-center p-4 text-surface-800-200">
    {lineage
      ? 'The program has no tables or views.'
      : (lineageError ?? 'This bundle has no data lineage.')}
  </div>
{/if}
