<script lang="ts">
  import { ClickFeedback } from 'common-ui'
  import IconLoader from '#assets/icons/generic/loader-alt.svg?component'
  import {
    usePipelineList,
    useUpdatePipelineList
  } from '#lib/compositions/pipelines/usePipelineList.svelte.ts'
  import { usePipelineManager } from '#lib/compositions/usePipelineManager.svelte.ts'
  import { isPipelineCompiling } from '#lib/functions/pipelines/status.ts'
  import { page } from '$app/state'

  const {
    pipelineName,
    class: _class = '',
    onUpdate
  }: {
    pipelineName: string
    /** Size and spacing classes for the button. The component sets the colors. */
    class?: string
    /** Called after the runtime update is requested. */
    onUpdate?: () => void
  } = $props()

  const api = usePipelineManager()
  const pipelineList = usePipelineList()
  const { updatePipeline, discardPendingListRefresh } = useUpdatePipelineList()

  // The runtime update recompiles the pipeline, so the button stays busy until the compilation ends.
  const isCompiling = $derived(
    isPipelineCompiling(pipelineList.pipelines?.find((p) => p.name === pipelineName)?.status)
  )

  const updateRuntime = () => {
    // The pipeline manager sets the platform version to its own version and queues a compilation.
    updatePipeline(pipelineName, (p) => ({
      ...p,
      platformVersion: page.data.feldera!.version,
      status: { Queued: { cause: 'compile' } }
    }))
    // Drops the poll response in flight, which has the status from before the update.
    discardPendingListRefresh()
    api.postUpdateRuntime(pipelineName)
    onUpdate?.()
  }
</script>

<ClickFeedback active={isCompiling}>
  {#snippet children({ active, clickFeedback })}
    <!-- `disabled` would fade the button, so `pointer-events-none` blocks the clicks. -->
    <button
      class="btn border-0 preset-filled-primary-500 {_class} {active ? 'pointer-events-none' : ''}"
      aria-disabled={active}
      onclick={() => {
        if (active) {
          return
        }
        clickFeedback()
        updateRuntime()
      }}
    >
      {#if active}
        <IconLoader class="h-4 flex-none animate-spin fill-current"></IconLoader>
      {/if}
      Update
    </button>
  {/snippet}
</ClickFeedback>
