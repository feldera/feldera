<script lang="ts">
  import { ViewportPortal } from '@xyflow/svelte'
  import { edgePathFromPoints } from './edgePath'
  import type { LayoutEdge, Rect } from './types'

  let {
    edges,
    area,
    getEdgeClass,
    isEdgeRaised
  }: {
    /** Edges to draw, in draw order before raised edges move to the end. */
    edges: LayoutEdge[]
    /** Flow area that the SVG element covers. Paths can go outside it. */
    area: Rect
    getEdgeClass?: (edge: LayoutEdge) => string
    isEdgeRaised?: (edge: LayoutEdge) => boolean
  } = $props()

  // Path strings stay valid while the edge object lives, so cache them per object.
  const paths = new WeakMap<LayoutEdge, string>()
  const pathOf = (edge: LayoutEdge) => {
    let path = paths.get(edge)
    if (path === undefined) {
      path = edgePathFromPoints(edge.points)
      paths.set(edge, path)
    }
    return path
  }

  const orderedEdges = $derived.by(() => {
    if (!isEdgeRaised) {
      return edges
    }
    const lower: LayoutEdge[] = []
    const raised: LayoutEdge[] = []
    for (const edge of edges) {
      ;(isEdgeRaised(edge) ? raised : lower).push(edge)
    }
    return raised.length === 0 ? edges : lower.concat(raised)
  })
</script>

<ViewportPortal target="back">
  <svg
    class="vf-edge-layer"
    style:left="{area.x}px"
    style:top="{area.y}px"
    width={area.width}
    height={area.height}
    viewBox="{area.x} {area.y} {area.width} {area.height}"
  >
    {#each orderedEdges as edge (edge.id)}
      <path
        data-edge-id={edge.id}
        class={['vf-edge', edge.isBackEdge && 'vf-edge-back', getEdgeClass?.(edge)]}
        d={pathOf(edge)}
      />
    {/each}
  </svg>
</ViewportPortal>

<style>
  .vf-edge-layer {
    position: absolute;
    overflow: visible;
    pointer-events: none;
  }
  /* :where() keeps specificity at zero, so classes from getEdgeClass override these rules. */
  :global(:where(.vf-edge)) {
    fill: none;
    stroke: currentColor;
    stroke-width: 1.5px;
  }
  :global(:where(.vf-edge-back)) {
    stroke-dasharray: 6 4;
  }
</style>
