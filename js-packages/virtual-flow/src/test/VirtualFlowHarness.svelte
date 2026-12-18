<script lang="ts">
  import VirtualFlow, { type VirtualFlowController } from '../lib/VirtualFlow.svelte'
  import type { GraphLayout } from '../lib/types'
  import GridNode from './GridNode.svelte'

  let { layout, controller = $bindable() }: { layout: GraphLayout; controller?: VirtualFlowController } =
    $props()
</script>

<div style="width: 1000px; height: 700px">
  <VirtualFlow
    {layout}
    nodeTypes={{ grid: GridNode }}
    getNodeType={() => 'grid'}
    getNodeData={(node) => ({ label: node.id })}
    bind:controller
  />
</div>
