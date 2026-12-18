<!--
  @component
  Data lineage diagram: Simple and Full mode, selection highlight, search.
-->
<script lang="ts">
  import { tick } from 'svelte'
  import {
    createLayoutClient,
    type LayoutEdge,
    type LayoutNode,
    VirtualFlow,
    type VirtualFlowController
  } from 'virtual-flow'
  import LayoutWorker from 'virtual-flow/layout-worker?worker'
  import IconLoader from '#assets/icons/generic/loader-alt.svg?component'
  import { LineageDiagramState } from '#lib/compositions/lineage/lineageDiagramState.svelte.ts'
  import { useLocalStorage } from '#lib/compositions/localStore.svelte.js'
  import { RELATION_NODE_METRICS } from '#lib/functions/lineage/nodeSize.ts'
  import { isEdgeHighlighted } from '#lib/functions/lineage/reach.ts'
  import { revealInEditor } from '#lib/functions/lineage/revealInEditor.ts'
  import { searchLineage } from '#lib/functions/lineage/search.ts'
  import {
    type LineageGraph,
    type LineageMode,
    type LineageSearchHit,
    Mark,
    PIPELINE_NODE_ID,
    relationNodeId,
    relationOfNodeId
  } from '#lib/functions/lineage/types.ts'
  import LineageControls from './LineageControls.svelte'
  import { edgeClass } from './lineageClasses.ts'
  import { type LineageContext, setLineageContext } from './lineageContext.ts'
  import PipelineNode from './PipelineNode.svelte'
  import RelationNode from './RelationNode.svelte'

  let {
    pipelineId,
    graph,
    cacheKey = ''
  }: { pipelineId: string; graph: LineageGraph; cacheKey?: string } = $props()

  const nodeTypes = { relation: RelationNode, pipeline: PipelineNode } as any

  // The diagram is created again for another graph, see `{#key}` in the tab.
  /* svelte-ignore state_referenced_locally */
  const diagram = new LineageDiagramState(
    graph,
    createLayoutClient(() => new LayoutWorker()),
    cacheKey
  )
  /* svelte-ignore state_referenced_locally */
  const storedMode = useLocalStorage<LineageMode>(`pipelines/${pipelineId}/lineageMode`, 'simple')
  if (storedMode.value === 'full') {
    void diagram.setMode('full')
  }
  $effect(() => () => diagram.dispose())

  let controller = $state<VirtualFlowController>()

  const context: LineageContext = {
    get graph() {
      return graph
    },
    get highlight() {
      return diagram.highlight
    },
    get mode() {
      return diagram.mode
    },
    get expanded() {
      return diagram.expanded
    },
    get shownColumns() {
      return diagram.shownColumns
    },
    toggleRelation: (relation) => diagram.toggleRelation(relation),
    selectColumn: (relation, column) => void diagram.selectColumn(relation, column),
    revealRelation: (relation) => {
      const span = graph.relationSpans[relation]
      if (span) {
        revealInEditor(span)
      }
    },
    revealColumn: (relation, column) => {
      const span = graph.columnSpans[relation][column] ?? graph.relationSpans[relation]
      if (span) {
        revealInEditor(span)
      }
    }
  }
  setLineageContext(context)

  const counts = $derived.by(() => {
    const result = { tableCount: 0, viewCount: 0, localViewCount: 0 }
    for (const kind of graph.kinds) {
      if (kind === 'table') {
        result.tableCount++
      } else if (kind === 'view') {
        result.viewCount++
      } else {
        result.localViewCount++
      }
    }
    return result
  })

  const getNodeType = (node: LayoutNode) => (node.id === PIPELINE_NODE_ID ? 'pipeline' : 'relation')
  const getNodeData = (node: LayoutNode): Record<string, unknown> =>
    node.id === PIPELINE_NODE_ID ? counts : { relation: relationOfNodeId(node.id) }

  const isHighlighted = (edge: LayoutEdge) => {
    const highlight = diagram.highlight
    const source = relationOfNodeId(edge.source)
    const target = relationOfNodeId(edge.target)
    if (diagram.mode === 'simple') {
      const relation = source ?? target
      return relation !== null && highlight.relations[relation] !== Mark.None
    }
    return source !== null && target !== null && isEdgeHighlighted(highlight, source, target)
  }
  const getEdgeClass = (edge: LayoutEdge) =>
    isHighlighted(edge) ? edgeClass.highlighted : edgeClass.base

  const changeMode = async (mode: LineageMode) => {
    storedMode.value = mode
    await diagram.setMode(mode)
  }

  const isHitHidden = (hit: LineageSearchHit) =>
    diagram.mode === 'simple' && hit.kind === 'local_view'

  const pick = async (hit: LineageSearchHit) => {
    if (isHitHidden(hit)) {
      await changeMode('full')
    }
    if (hit.column === null) {
      if (diagram.expanded !== hit.relation) {
        diagram.toggleRelation(hit.relation)
      }
    } else {
      await diagram.selectColumn(hit.relation, hit.column)
    }
    // Wait until the diagram shows the new layout.
    await tick()
    const id = relationNodeId(hit.relation)
    if (hit.column === null) {
      await controller?.focusNode(id)
      return
    }
    const node = diagram.layout?.nodes.find((n) => n.id === id)
    if (node) {
      const m = RELATION_NODE_METRICS
      await controller?.focusRect({
        x: node.x,
        y: node.y + 2 + m.headerHeight + m.columnRowHeight * hit.column,
        width: node.width,
        height: m.columnRowHeight
      })
    }
  }

  const onkeydown = (e: KeyboardEvent) => {
    if (e.key === 'Escape' && !(e.target instanceof HTMLInputElement)) {
      void diagram.dismiss()
    }
  }
</script>

<svelte:window {onkeydown} />

{#snippet controls()}
  <LineageControls
    mode={diagram.mode}
    onmodechange={changeMode}
    search={(query) => searchLineage(graph, query)}
    onpick={pick}
    {isHitHidden}
  />
{/snippet}

<div class="relative h-full w-full" data-testid="lineage-diagram">
  {#if diagram.layout}
    <VirtualFlow
      layout={diagram.layout}
      {nodeTypes}
      {getNodeType}
      {getNodeData}
      {getEdgeClass}
      isEdgeRaised={isHighlighted}
      bind:controller
      getAnchorNodeId={() =>
        diagram.anchorRelation === null ? null : relationNodeId(diagram.anchorRelation)}
      onpaneclick={() => void diagram.dismiss()}
    ></VirtualFlow>
  {:else if diagram.layoutError !== null}
    <div class="flex h-full flex-col items-center justify-center gap-3 p-4 text-center">
      <span>Cannot compute the layout: {diagram.layoutError}</span>
      <button class="btn preset-outlined-surface-200-800" onclick={() => changeMode('simple')}>
        Show Simple mode
      </button>
    </div>
  {:else}
    <div class="flex h-full flex-col items-center justify-center gap-3 p-4 text-center">
      <IconLoader class="h-6 animate-spin fill-current"></IconLoader>
      <span>Computing layout</span>
    </div>
  {/if}
  {#if diagram.isLayoutPending}
    <div
      class="absolute top-2 left-2 z-10 flex items-center gap-2 rounded-container bg-surface-50-950 px-2 py-1 text-sm shadow"
    >
      <IconLoader class="h-4 animate-spin fill-current"></IconLoader>
      <span>Computing layout</span>
    </div>
  {/if}
  <!-- Outside the flow, so the switch stays mounted while the layout changes. -->
  <div class="absolute top-2 right-2 z-10">
    {@render controls()}
  </div>
</div>
