<script lang="ts">
  import type { NodeProps } from '@xyflow/svelte'
  import { REGION_HEADER_HEIGHT } from '../../functions/lineage/simpleLayout'
  import type { PipelineNodeData } from '../../functions/lineage/types'

  const { data }: NodeProps & { data: PipelineNodeData } = $props()
</script>

<!-- The edges are drawn below the nodes, so the region is translucent to show them. -->
<div
  class="h-full w-full rounded-container border-2 border-dashed border-surface-200-800 bg-surface-500/5"
  data-testid="pipeline-region"
>
  <div
    class="flex flex-col items-center justify-center text-center"
    style:height="{REGION_HEADER_HEIGHT}px"
  >
    <span class="flex items-center gap-1 font-semibold">
      <span class="fd fd-workflow text-[16px]"></span>Pipeline
    </span>
    <span class="text-xs text-surface-700-300">
      {data.tableCount} tables, {data.viewCount} views, {data.localViewCount} local views
    </span>
  </div>
</div>

<style>
  /* Clicks in the region reach the pane, which clears the selection. */
  :global(.svelte-flow__node-pipeline) {
    pointer-events: none !important;
  }
</style>
