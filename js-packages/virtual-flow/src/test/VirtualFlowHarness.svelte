<script lang="ts">
  import VirtualFlow, { type VirtualFlowController } from '../lib/VirtualFlow.svelte'
  import type { GraphLayout } from '../lib/types'
  import GridNode from './GridNode.svelte'

  let {
    layout: initialLayout,
    controller = $bindable(),
    setLayout = $bindable()
  }: {
    layout: GraphLayout
    controller?: VirtualFlowController
    /** Set by the harness. Changes the layout of the mounted flow. */
    setLayout?: (layout: GraphLayout) => void
  } = $props()

  // svelte-ignore state_referenced_locally
  let layout = $state.raw(initialLayout)
  setLayout = (next) => {
    layout = next
  }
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
