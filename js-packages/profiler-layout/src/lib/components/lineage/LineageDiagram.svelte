<!--
  @component
  Data lineage diagram: Simple, Full and Step mode, selection highlight, search.
-->
<script lang="ts">
  import { Drawer } from 'common-ui'
  import { PersistedState } from 'runed'
  import { tick } from 'svelte'
  import {
    createLayoutClient,
    type LayoutEdge,
    type LayoutNode,
    VirtualFlow,
    type VirtualFlowController
  } from 'virtual-flow'
  // Inline: the standalone profiler app is a single HTML file, with no room for a worker file.
  import LayoutWorker from 'virtual-flow/layout-worker?worker&inline'
  import IconLoader from '../../assets/icons/loader-alt.svg?component'
  import { groupMark } from '../../functions/lineage/connectors'
  import { RELATION_NODE_METRICS } from '../../functions/lineage/nodeSize'
  import { isEdgeHighlighted } from '../../functions/lineage/reach'
  import { searchLineage } from '../../functions/lineage/search'
  import {
    DEFAULT_LINEAGE_MODE,
    groupOfNodeId,
    type LineageGraph,
    type LineageMode,
    type LineageSearchHit,
    Mark,
    PIPELINE_NODE_ID,
    relationNodeId,
    relationOfNodeId,
    type SourceSpan,
    selectionNodeId
  } from '../../functions/lineage/types'
  import ConnectorNode from './ConnectorNode.svelte'
  import LineageControls from './LineageControls.svelte'
  import LineageSidebar from './LineageSidebar.svelte'
  import LineageStepStart from './LineageStepStart.svelte'
  import { edgeClass } from './lineageClasses'
  import { type LineageContext, setLineageContext } from './lineageContext'
  import { LineageDiagramState } from './lineageDiagramState.svelte'
  import PipelineNode from './PipelineNode.svelte'
  import RelationNode from './RelationNode.svelte'

  let {
    graph,
    modeStorageKey,
    cacheKey,
    onrevealspan
  }: {
    graph: LineageGraph
    /** The localStorage key of the mode */
    modeStorageKey: string
    /** Identifies the program version for the Full layout cache. Without it, there is no cache. */
    cacheKey?: string
    /** Shows a source span of the program. Without it, the diagram does not reveal sources. */
    onrevealspan?: (span: SourceSpan) => void
  } = $props()

  const nodeTypes = {
    relation: RelationNode,
    connector: ConnectorNode,
    pipeline: PipelineNode
  } as any

  // The parent creates the diagram again for another graph, with a `{#key}` block.
  /* svelte-ignore state_referenced_locally */
  const diagram = new LineageDiagramState(
    graph,
    createLayoutClient(() => new LayoutWorker()),
    cacheKey
  )
  /* svelte-ignore state_referenced_locally */
  const storedMode = new PersistedState<LineageMode>(modeStorageKey, DEFAULT_LINEAGE_MODE)
  if (storedMode.current !== diagram.mode) {
    void diagram.setMode(storedMode.current)
  }
  const isSidebarOpen = new PersistedState('lineage/sidebarOpen', false)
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
    toggleRelation: (relation) => void diagram.toggleRelation(relation),
    selectColumn: (relation, column) => void diagram.selectColumn(relation, column),
    selectGroup: (group) => void diagram.selectGroup(group),
    revealRelation: (relation) => {
      const span = graph.relationSpans[relation]
      if (span) {
        onrevealspan?.(span)
      }
    },
    revealColumn: (relation, column) => {
      const span = graph.columnSpans[relation][column] ?? graph.relationSpans[relation]
      if (span) {
        onrevealspan?.(span)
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

  const getNodeType = (node: LayoutNode) =>
    node.id === PIPELINE_NODE_ID
      ? 'pipeline'
      : groupOfNodeId(node.id) !== null
        ? 'connector'
        : 'relation'
  const getNodeData = (node: LayoutNode): Record<string, unknown> => {
    if (node.id === PIPELINE_NODE_ID) {
      return counts
    }
    const group = groupOfNodeId(node.id)
    return group !== null ? { group } : { relation: relationOfNodeId(node.id) }
  }

  const isHighlighted = (edge: LayoutEdge) => {
    const highlight = diagram.highlight
    const source = relationOfNodeId(edge.source)
    const target = relationOfNodeId(edge.target)
    // A group edge is traced when its relation is traced. A group with a traced relation can
    // also have edges to relations that are not traced.
    const group = groupOfNodeId(edge.source) ?? groupOfNodeId(edge.target)
    if (group !== null) {
      const relation = source ?? target!
      return (
        groupMark(graph, highlight, group) !== Mark.None &&
        highlight.relations[relation] !== Mark.None
      )
    }
    if (diagram.mode === 'simple') {
      // An edge to the pipeline region has one relation. A table-to-view edge needs both marked.
      const isMarked = (relation: number | null) =>
        relation === null || highlight.relations[relation] !== Mark.None
      return (source !== null || target !== null) && isMarked(source) && isMarked(target)
    }
    return source !== null && target !== null && isEdgeHighlighted(highlight, source, target)
  }
  const getEdgeClass = (edge: LayoutEdge) => {
    const color = isHighlighted(edge) ? edgeClass.highlighted : edgeClass.base
    return diagram.layout?.rowOnlyEdgeIds.has(edge.id) ? `${color} ${edgeClass.rowOnly}` : color
  }

  const changeMode = async (mode: LineageMode) => {
    storedMode.current = mode
    await diagram.setMode(mode)
  }

  /** Simple mode does not show local views. */
  const isRelationHidden = (relation: number) =>
    diagram.mode === 'simple' && graph.kinds[relation] === 'local_view'
  const isHitHidden = ({ selection }: LineageSearchHit) =>
    selection.kind !== 'group' && isRelationHidden(selection.relation)

  /** Moves the view to a relation, and does not change the selection. Step mode adds the relation. */
  const revealRelation = async (relation: number) => {
    if (isRelationHidden(relation)) {
      await changeMode('full')
    }
    await diagram.revealRelation(relation)
    // Wait until the diagram shows the new layout.
    await tick()
    await controller?.focusNode(relationNodeId(relation))
  }

  const pick = async (hit: LineageSearchHit) => {
    if (isHitHidden(hit)) {
      await changeMode('full')
    }
    const { selection } = hit
    if (selection.kind === 'group') {
      await diagram.selectGroup(selection.group)
    } else if (selection.kind === 'relation') {
      if (diagram.expanded !== selection.relation) {
        await diagram.toggleRelation(selection.relation)
      }
    } else {
      await diagram.selectColumn(selection.relation, selection.column)
    }
    // Wait until the diagram shows the new layout.
    await tick()
    if (selection.kind !== 'column') {
      await controller?.focusNode(selectionNodeId(selection))
      return
    }
    const id = relationNodeId(selection.relation)
    const node = diagram.layout?.nodes.find((n) => n.id === id)
    if (node) {
      // The expanded node scrolls its column list to the selected column.
      const m = RELATION_NODE_METRICS
      const rowCount = Math.min(graph.columns[selection.relation].length, m.expandedMaxRows)
      await controller?.focusRect({
        x: node.x,
        y: node.y,
        width: node.width,
        height: m.borderHeight + m.headerHeight + m.filterRowHeight + m.columnRowHeight * rowCount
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
    onclearstep={diagram.mode === 'step' && !diagram.isStepEmpty
      ? () => void diagram.clearStep()
      : undefined}
    isSidebarOpen={isSidebarOpen.current}
    onsidebartoggle={() => (isSidebarOpen.current = !isSidebarOpen.current)}
  />
{/snippet}

<div class="flex h-full w-full" data-testid="lineage-diagram">
  <Drawer
    open={isSidebarOpen.current}
    side="right"
    width="w-96"
    defaultSize="25%"
    minSize="15%"
    onClose={() => (isSidebarOpen.current = false)}
    localStorageKey="lineage/drawer/sidebar"
  >
    {#snippet main()}
      <div class="relative h-full min-w-0 flex-1">
        {#if diagram.mode === 'step' && diagram.isStepEmpty}
          <LineageStepStart search={(query) => searchLineage(graph, query)} onpick={pick} />
        {:else if diagram.layout}
          <VirtualFlow
            layout={diagram.layout}
            {nodeTypes}
            {getNodeType}
            {getNodeData}
            {getEdgeClass}
            isEdgeRaised={isHighlighted}
            bind:controller
            getAnchorNodeId={() => diagram.anchorNodeId}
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
        <div class="pointer-events-none absolute top-2 left-2 z-10 flex flex-col items-start gap-2">
          {#if diagram.isLayoutPending}
            <div
              class="flex items-center gap-2 rounded-container bg-surface-50-950 px-2 py-1 text-sm shadow"
            >
              <IconLoader class="h-4 animate-spin fill-current"></IconLoader>
              <span>Computing layout</span>
            </div>
          {/if}
        </div>
        <!-- Outside the flow, so the switch stays mounted while the layout changes. -->
        <div class="absolute top-2 right-2 z-10">
          {@render controls()}
        </div>
      </div>
    {/snippet}
    <LineageSidebar
      {graph}
      highlight={diagram.highlight}
      onreveal={revealRelation}
    />
  </Drawer>
</div>
