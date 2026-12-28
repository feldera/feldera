<script module lang="ts">
  import type { NodeTypes } from '@xyflow/svelte'
  import type { Snippet } from 'svelte'
  import type { GraphLayout, LayoutEdge, LayoutNode, Rect } from './types'

  export interface FocusOptions {
    /** Lower limit for the zoom after the move. Default 0.8. */
    minZoom?: number
    /** Default 300. */
    durationMs?: number
  }

  export interface VirtualFlowController {
    /** Pan and zoom so `rect` is centered. Zoom = max(current, options.minZoom ?? 0.8), clamped to [minZoom, maxZoom]. */
    focusRect(rect: Rect, options?: FocusOptions): Promise<void>
    focusNode(id: string, options?: FocusOptions): Promise<void>
  }

  export interface VirtualFlowProps {
    layout: GraphLayout
    nodeTypes: NodeTypes
    getNodeType: (node: LayoutNode) => string
    /** Called once per node id per layout, and the result is cached. Do not put highlight state here. */
    getNodeData: (node: LayoutNode) => Record<string, unknown>
    /** Called while the edge layer renders, so reactive reads inside it are tracked. */
    getEdgeClass?: (edge: LayoutEdge) => string
    /** Edges for which this is true are drawn after the others (on top). */
    isEdgeRaised?: (edge: LayoutEdge) => boolean
    /** Default 30. Sets minZoom with computeMinZoom. minZoom changes when the container size changes. */
    targetVisibleNodes?: number
    /** Extra area around the viewport, as a fraction of its size on each side. Default 0.5. */
    overscan?: number
    /** Default 1.5. */
    maxZoom?: number
    /** Below this zoom no nodes are rendered, only the edges. Default 0.25. */
    minNodeZoom?: number
    /**
     * 'top-left': zoom 1, and the node nearest to the top-left corner of the bounds is 24 px from the corner of the container.
     * 'fit': the bounds fit the container.
     * Default: 'fit' with the zoom limited to 1 if the bounds fit at zoom 1, else 'top-left'.
     */
    initialView?: 'top-left' | 'fit'
    /**
     * Called when the layout changes. If the node with this id is in the old and the new layout,
     * the view moves with it, so it stays at the same place on screen. Else the initial view applies.
     */
    getAnchorNodeId?: () => string | null
    onpaneclick?: () => void
    /** Set by the component. */
    controller?: VirtualFlowController
    /** Overlays, rendered inside the SvelteFlow element (use Svelte Flow Panel). */
    children?: Snippet
  }
</script>

<script lang="ts">
  import '@xyflow/svelte/dist/base.css'
  import { SvelteFlow, type Node, type SvelteFlowStore, type Viewport } from '@xyflow/svelte'
  import { untrack } from 'svelte'
  import EdgeLayer from './EdgeLayer.svelte'
  import FlowStoreBridge from './FlowStoreBridge.svelte'
  import { createLayoutIndex } from './spatialIndex'
  import { setVirtualFlowViewport } from './viewportContext.svelte'
  import { computeMinZoom, wheelZoomFactor } from './zoom'

  const DEFAULT_FOCUS_ZOOM = 0.8
  const DEFAULT_FOCUS_DURATION_MS = 300
  /** Space between the layout and the container edge in the initial view, px. */
  const VIEW_PADDING = 24
  // How long the viewport must stay still before the nodes are rasterized again at the current zoom.
  const VIEWPORT_SETTLE_MS = 150
  // How long the container size must stay the same before the flow uses it.
  const RESIZE_SETTLE_MS = 150

  let {
    layout,
    nodeTypes,
    getNodeType,
    getNodeData,
    getEdgeClass,
    isEdgeRaised,
    targetVisibleNodes = 30,
    overscan = 0.5,
    maxZoom = 1.5,
    minNodeZoom = 0.25,
    initialView,
    getAnchorNodeId,
    onpaneclick,
    controller = $bindable(),
    children
  }: VirtualFlowProps = $props()

  // The size of the container element, from every resize.
  let measuredWidth = $state(0)
  let measuredHeight = $state(0)
  // The size that the flow uses. During a resize, such as a drag of a neighboring pane, the size
  // changes on each frame. Each change sizes the edge canvas again, draws all edges and
  // queries the visible nodes, so the flow uses the new size only when it stops changing.
  let containerWidth = $state(0)
  let containerHeight = $state(0)
  $effect(() => {
    const width = measuredWidth
    const height = measuredHeight
    const applySize = () => {
      containerWidth = width
      containerHeight = height
    }
    const isFirstSize = untrack(() => containerWidth === 0 || containerHeight === 0)
    if (isFirstSize) {
      applySize()
      return
    }
    const timer = setTimeout(applySize, RESIZE_SETTLE_MS)
    return () => clearTimeout(timer)
  })
  let viewport = $state.raw<Viewport>({ x: 0, y: 0, zoom: 1 })
  let flowStore = $state.raw<SvelteFlowStore>()

  // True while the viewport moves, and for a short time after. See the `vf-moving` style.
  let isViewportMoving = $state(false)
  $effect(() => {
    void viewport
    isViewportMoving = true
    const timer = setTimeout(() => (isViewportMoving = false), VIEWPORT_SETTLE_MS)
    return () => clearTimeout(timer)
  })

  // Only the visible part of the layout goes to Svelte Flow and to the edge layer.
  let visibleNodes = $state.raw<Node[]>([])

  // Per-layout data. A change to a mutable field does not trigger effects.
  const layoutState = $derived.by(() => {
    const nodeIndexById = new Map<string, number>()
    layout.nodes.forEach((node, i) => nodeIndexById.set(node.id, i))
    return {
      index: createLayoutIndex(layout),
      nodeIndexById,
      nodeCache: new Map<string, Node>(),
      covered: null as Rect | null,
      isInitialViewApplied: false
    }
  })

  const minZoom = $derived(
    Math.min(maxZoom, computeMinZoom(layout, containerWidth, containerHeight, targetVisibleNodes))
  )

  const visibleRect: Rect = $derived({
    x: -viewport.x / viewport.zoom,
    y: -viewport.y / viewport.zoom,
    width: containerWidth / viewport.zoom,
    height: containerHeight / viewport.zoom
  })

  setVirtualFlowViewport({
    get visibleRect() {
      return visibleRect
    },
    get zoom() {
      return viewport.zoom
    }
  })

  // Svelte Flow does not give a new minZoom prop to the pan-zoom helper after mount, so this effect does.
  $effect(() => {
    const panZoom = flowStore?.panZoom
    if (!panZoom) {
      return
    }
    panZoom.setScaleExtent([minZoom, maxZoom])
    const current = untrack(() => viewport)
    if (current.zoom < minZoom) {
      viewport = zoomAroundCenter(current, minZoom)
    }
  })

  // The layout whose view is on screen. Not reactive.
  let viewedLayout: GraphLayout | null = null

  // Sets the view once per layout, when the container has a size.
  $effect(() => {
    const state = layoutState
    if (state.isInitialViewApplied || containerWidth === 0 || containerHeight === 0) {
      return
    }
    state.isInitialViewApplied = true
    const previous = viewedLayout
    viewedLayout = layout
    viewport = untrack(() => (previous && viewportFollowingAnchor(previous)) ?? computeInitialViewport())
  })

  function viewportFollowingAnchor(previous: GraphLayout): Viewport | null {
    const id = getAnchorNodeId?.()
    const before = id ? previous.nodes.find((node) => node.id === id) : undefined
    const after = id ? layout.nodes.find((node) => node.id === id) : undefined
    if (!before || !after) {
      return null
    }
    const { x, y, zoom } = viewport
    return { x: x - (after.x - before.x) * zoom, y: y - (after.y - before.y) * zoom, zoom }
  }

  // Query the index again only when the viewport leaves the covered area, or when the covered area is much larger than needed.
  $effect(() => {
    const state = layoutState
    const rect = visibleRect
    if (rect.width === 0 || rect.height === 0) {
      return
    }
    if (viewport.zoom < minNodeZoom) {
      state.covered = null
      if (untrack(() => visibleNodes.length) > 0) {
        visibleNodes = []
      }
      return
    }
    if (state.covered && containsRect(state.covered, rect) && state.covered.width <= rect.width * (2 + 4 * overscan)) {
      return
    }
    const covered = growRect(rect, overscan)
    state.covered = covered
    untrack(() => updateVisible(state, covered))
  })

  function updateVisible(state: typeof layoutState, area: Rect) {
    const nodeIndices = state.index.queryNodes(area).sort((a, b) => a - b)
    const nodes = nodeIndices.map((i) => flowNodeOf(state.nodeCache, layout.nodes[i]))
    if (!isSameList(visibleNodes, nodes)) {
      visibleNodes = nodes
    }
  }

  // Compares by identity. A new layout has new node objects, also for the same ids.
  function isSameList(current: Node[], next: Node[]) {
    return current.length === next.length && next.every((node, i) => node === current[i])
  }

  // The same node object for the same id keeps Svelte Flow from re-adopting unchanged nodes.
  function flowNodeOf(cache: Map<string, Node>, node: LayoutNode): Node {
    let flowNode = cache.get(node.id)
    if (!flowNode) {
      flowNode = {
        id: node.id,
        type: getNodeType(node),
        position: { x: node.x, y: node.y },
        width: node.width,
        height: node.height,
        data: getNodeData(node),
        draggable: false,
        selectable: false,
        connectable: false,
        focusable: false
      }
      cache.set(node.id, flowNode)
    }
    return flowNode
  }

  function computeInitialViewport(): Viewport {
    const bounds = layout.bounds
    const fitZoom = Math.min(
      (containerWidth - 2 * VIEW_PADDING) / Math.max(bounds.width, 1),
      (containerHeight - 2 * VIEW_PADDING) / Math.max(bounds.height, 1)
    )
    const view = initialView ?? (fitZoom >= 1 ? 'fit' : 'top-left')
    if (view === 'top-left') {
      const zoom = clampZoom(1)
      // The corner of the bounds can be empty. Anchor at the node nearest to it.
      let anchor = { x: bounds.x, y: bounds.y }
      let best = Infinity
      for (const node of layout.nodes) {
        const distance = (node.x - bounds.x) ** 2 + (node.y - bounds.y) ** 2
        if (distance < best) {
          best = distance
          anchor = node
        }
      }
      return { x: VIEW_PADDING - anchor.x * zoom, y: VIEW_PADDING - anchor.y * zoom, zoom }
    }
    // The default view does not zoom in above 1, so the text stays at its natural size.
    const zoom = clampZoom(initialView ? fitZoom : Math.min(fitZoom, 1))
    return viewportCenteredAt(bounds.x + bounds.width / 2, bounds.y + bounds.height / 2, zoom)
  }

  function clampZoom(zoom: number) {
    return Math.min(maxZoom, Math.max(minZoom, zoom))
  }

  function viewportCenteredAt(x: number, y: number, zoom: number): Viewport {
    return { x: containerWidth / 2 - x * zoom, y: containerHeight / 2 - y * zoom, zoom }
  }

  function zoomAroundCenter(current: Viewport, zoom: number): Viewport {
    const centerX = (containerWidth / 2 - current.x) / current.zoom
    const centerY = (containerHeight / 2 - current.y) / current.zoom
    return viewportCenteredAt(centerX, centerY, zoom)
  }

  // Listens in the capture phase, so it runs before the wheel handler of Svelte Flow, which zooms too slowly.
  function wheelZoom(container: HTMLElement) {
    const onwheel = (event: WheelEvent) => {
      const panZoom = flowStore?.panZoom
      if (!panZoom || (event.target as Element).closest('.nowheel, .svelte-flow__panel')) {
        return
      }
      event.preventDefault()
      event.stopPropagation()
      const current = panZoom.getViewport()
      const zoom = clampZoom(current.zoom * wheelZoomFactor(event))
      const box = container.getBoundingClientRect()
      const [px, py] = [event.clientX - box.left, event.clientY - box.top]
      const ratio = zoom / current.zoom
      panZoom.setViewport({ x: px - (px - current.x) * ratio, y: py - (py - current.y) * ratio, zoom })
    }
    container.addEventListener('wheel', onwheel, { capture: true, passive: false })
    return { destroy: () => container.removeEventListener('wheel', onwheel, { capture: true }) }
  }

  async function focusRect(rect: Rect, options?: FocusOptions) {
    const zoom = clampZoom(Math.max(viewport.zoom, options?.minZoom ?? DEFAULT_FOCUS_ZOOM))
    const target = viewportCenteredAt(rect.x + rect.width / 2, rect.y + rect.height / 2, zoom)
    const panZoom = flowStore?.panZoom
    if (!panZoom) {
      viewport = target
      return
    }
    await panZoom.setViewport(target, { duration: options?.durationMs ?? DEFAULT_FOCUS_DURATION_MS })
  }

  async function focusNode(id: string, options?: FocusOptions) {
    const nodeIndex = layoutState.nodeIndexById.get(id)
    if (nodeIndex === undefined) {
      return
    }
    await focusRect(layout.nodes[nodeIndex], options)
  }

  controller = { focusRect, focusNode }

  function containsRect(outer: Rect, inner: Rect) {
    return (
      inner.x >= outer.x &&
      inner.y >= outer.y &&
      inner.x + inner.width <= outer.x + outer.width &&
      inner.y + inner.height <= outer.y + outer.height
    )
  }

  function growRect(rect: Rect, fraction: number): Rect {
    const dx = rect.width * fraction
    const dy = rect.height * fraction
    return { x: rect.x - dx, y: rect.y - dy, width: rect.width + 2 * dx, height: rect.height + 2 * dy }
  }
</script>

<div
  class="vf-container"
  class:vf-moving={isViewportMoving}
  use:wheelZoom bind:clientWidth={measuredWidth} bind:clientHeight={measuredHeight}>
  <SvelteFlow
    nodes={visibleNodes}
    edges={[]}
    bind:viewport
    {nodeTypes}
    {minZoom}
    {maxZoom}
    nodesDraggable={false}
    nodesConnectable={false}
    elementsSelectable={false}
    nodesFocusable={false}
    edgesFocusable={false}
    zoomOnScroll={false}
    zoomOnDoubleClick={false}
    proOptions={{ hideAttribution: true }}
    onpaneclick={() => onpaneclick?.()}
  >
    <FlowStoreBridge bind:store={flowStore} />
    <EdgeLayer
      edges={layout.edges}
      {viewport}
      width={containerWidth}
      height={containerHeight}
      {getEdgeClass}
      {isEdgeRaised}
    />
    {@render children?.()}
  </SvelteFlow>
</div>

<style>
  .vf-container {
    position: relative;
    width: 100%;
    height: 100%;
  }
  /* During a pan or zoom, the GPU only moves and scales this layer. Without its own layer,
     each frame repaints and rasterizes every visible node and edge. The layer keeps the
     resolution of the zoom where it was made. The style is removed when the viewport stops,
     so the nodes are rasterized again, sharp at the current zoom. */
  .vf-container.vf-moving :global(.svelte-flow__viewport) {
    will-change: transform;
  }
</style>
