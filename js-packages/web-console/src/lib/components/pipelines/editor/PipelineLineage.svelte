<!--
  @component
  The Lineage view of a pipeline. It covers the code editor.
-->
<script lang="ts">
  import type { SourceSpan } from 'profiler-layout'
  import { LineageExplorer, type LineageItem, type LineageLocation } from 'profiler-layout'
  import IconLoader from '#assets/icons/generic/loader-alt.svg?component'
  import LineageExportDialog from '#lib/components/pipelines/editor/LineageExportDialog.svelte'
  import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'
  import { useLineageData } from '#lib/compositions/lineage/useLineageData.svelte.ts'
  import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'

  let {
    pipeline,
    location,
    onnavigate,
    onrevealspan,
    onopencode
  }: {
    pipeline: { current: ExtendedPipeline }
    location: LineageLocation
    onnavigate: (location: LineageLocation) => void
    onrevealspan: (span: SourceSpan) => void
    onopencode: () => void
  } = $props()

  const globalDialog = useGlobalDialog()
  const lineage = useLineageData(pipeline)
  const data = $derived(lineage.current)

  let exported = $state.raw<LineageItem | null>(null)
  const onexport = (item: LineageItem | null) => {
    exported = item
    globalDialog.dialog = exportDialog
  }
</script>

{#snippet exportDialog()}
  {#if data.status === 'ready'}
    <LineageExportDialog
      graph={data.graph}
      item={exported}
      pipelineName={pipeline.current.name}
      programVersion={pipeline.current.programVersion}
      compilerVersion={pipeline.current.platformVersion}
    ></LineageExportDialog>
  {/if}
{/snippet}

{#snippet message(title: string, text: string, isBusy = false)}
  {#if isBusy}
    <IconLoader class="h-6 animate-spin fill-current"></IconLoader>
  {/if}
  <span class="text-lg font-semibold">{title}</span>
  <span class="max-w-md text-surface-600-400">{text}</span>
{/snippet}

{#snippet openCode()}
  <button
    class="mt-2 btn preset-outlined-surface-200-800"
    data-testid="btn-lineage-go-to-code"
    onclick={onopencode}
  >
    Go to Code
  </button>
{/snippet}

{#if data.status === 'ready' && data.graph.relationCount > 0}
  {#key data.key}
    <LineageExplorer
      graph={data.graph}
      code={pipeline.current.programCode}
      {location}
      {onnavigate}
      {onrevealspan}
      {onexport}
    ></LineageExplorer>
  {/key}
{:else}
  <div
    class="flex h-full flex-col items-center justify-center gap-2 bg-page p-4 text-center"
    data-testid="box-lineage-message"
  >
    {#if data.status === 'ready'}
      {@render message(
        'No lineage yet',
        'The program has no tables or views. Add one in the code to see its lineage here.'
      )}
      {@render openCode()}
    {:else if data.status === 'not-compiled'}
      {@render message(
        'Compiling the SQL',
        'The SQL program is compiling. The lineage appears after SQL compilation.',
        true
      )}
    {:else if data.status === 'sql-error'}
      {@render message(
        'The SQL has errors',
        'Fix the SQL errors to see the data lineage. The errors are marked in the code.'
      )}
      {@render openCode()}
    {:else if data.status === 'loading'}
      {@render message('Loading lineage', '', true)}
    {:else if data.status === 'absent'}
      {@render message(
        'Recompile to see the lineage',
        'This program was compiled before lineage support. Recompile the program to see its lineage.'
      )}
      {@render openCode()}
    {:else}
      {@render message('Something went wrong', `Cannot load the data lineage: ${data.message}`)}
      <button class="mt-2 btn preset-outlined-surface-200-800" onclick={() => lineage.refetch()}>
        Retry
      </button>
    {/if}
  </div>
{/if}
