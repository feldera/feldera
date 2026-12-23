<script lang="ts">
  import VirtualFlow, { type VirtualFlowController, type VirtualFlowProps } from '../lib/VirtualFlow.svelte'
  import type { GraphLayout, LayoutNode } from '../lib/types'
  import GridNode from './GridNode.svelte'

  let {
    layout: initialLayout,
    controller = $bindable(),
    setLayout = $bindable(),
    width = 1000,
    height = 700,
    getNodeData = (node: LayoutNode) => ({ label: node.id }),
    ...rest
  }: Partial<Omit<VirtualFlowProps, 'layout' | 'controller'>> & {
    layout: GraphLayout
    controller?: VirtualFlowController
    /** Set by the harness. Changes the layout of the mounted flow. */
    setLayout?: (layout: GraphLayout) => void
    /** Size of the parent element, px. */
    width?: number
    height?: number
  } = $props()

  // svelte-ignore state_referenced_locally
  let layout = $state.raw(initialLayout)
  setLayout = (next) => {
    layout = next
  }
</script>

<div style="width: {width}px; height: {height}px">
  <VirtualFlow
    nodeTypes={{ grid: GridNode }}
    getNodeType={() => 'grid'}
    {...rest}
    {layout}
    {getNodeData}
    bind:controller
  />
</div>
