<script lang="ts" module>
  export { label as Label }
</script>

<script lang="ts">
  import IconLoader from '#assets/icons/generic/loader-alt.svg?component'
  import { LineageDiagram } from 'profiler-layout'
  import { useLineageData } from '#lib/compositions/lineage/useLineageData.svelte.ts'
  import { revealInEditor } from '#lib/functions/lineage/revealInEditor.ts'
  import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'

  // `deleted` is part of the common tab props.
  let { pipeline }: { pipeline: { current: ExtendedPipeline }; deleted?: boolean } = $props()

  const lineage = useLineageData(pipeline)
  const data = $derived(lineage.current)
</script>

{#snippet label()}
  <span class=""> Data Lineage </span>
{/snippet}

{#snippet spinner()}
  <IconLoader class="h-6 animate-spin fill-current"></IconLoader>
{/snippet}

<div class="relative h-full w-full">
  {#if data.status === 'ready'}
    {#if data.graph.relationCount === 0}
      <div class="flex h-full items-center justify-center p-4">
        The program has no tables or views.
      </div>
    {:else}
      {#key data.key}
        <LineageDiagram
          graph={data.graph}
          modeStorageKey={`pipelines/${pipeline.current.name}/lineageMode`}
          cacheKey={data.key}
          onrevealspan={revealInEditor}
        ></LineageDiagram>
      {/key}
    {/if}
  {:else}
    <div class="flex h-full flex-col items-center justify-center gap-3 p-4 text-center">
      {#if data.status === 'not-compiled'}
        {@render spinner()}
        <span>The SQL program is compiling. The lineage appears after SQL compilation.</span>
      {:else if data.status === 'sql-error'}
        <span>Fix the SQL errors to see the data lineage.</span>
      {:else if data.status === 'loading'}
        {@render spinner()}
        <span>Loading lineage</span>
      {:else if data.status === 'absent'}
        <span>
          This program was compiled before lineage support. Recompile the program to see its
          lineage.
        </span>
      {:else}
        <span>Cannot load the data lineage: {data.message}</span>
        <button class="btn preset-outlined-surface-200-800" onclick={() => lineage.refetch()}>
          Retry
        </button>
      {/if}
    </div>
  {/if}
</div>
