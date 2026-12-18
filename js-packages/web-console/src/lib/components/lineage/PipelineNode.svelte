<script lang="ts">
  import type { NodeProps } from '@xyflow/svelte'
  import { getVirtualFlowViewport } from 'virtual-flow'
  import type { PipelineNodeData } from '#lib/functions/lineage/types.ts'

  const { data, positionAbsoluteY, height }: NodeProps & { data: PipelineNodeData } = $props()

  const viewport = getVirtualFlowViewport()
  // Keep the label in view on a very tall node.
  const contentTop = $derived(
    Math.min(
      Math.max(
        viewport.visibleRect.y + viewport.visibleRect.height / 2 - positionAbsoluteY - 40,
        8
      ),
      Math.max((height ?? 0) - 88, 8)
    )
  )
</script>

<div
  class="relative h-full w-full rounded-container border-2 border-surface-200-800 bg-surface-100-900"
>
  <div
    class="absolute inset-x-0 flex flex-col items-center gap-1 text-center"
    style:top="{contentTop}px"
  >
    <span class="fd fd-workflow text-[20px]"></span>
    <span class="font-semibold">Pipeline</span>
    <span class="text-xs text-surface-700-300">
      {data.tableCount} tables, {data.viewCount} views, {data.localViewCount} local views
    </span>
  </div>
</div>
