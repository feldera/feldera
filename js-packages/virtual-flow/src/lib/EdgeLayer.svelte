<script lang="ts">
  import { onMount } from 'svelte'
  import { buildEdgeCurves } from './edges/edgeCurves'
  import { type EdgeDrawer, EdgeRenderer, type EdgeViewport, MAX_EDGE_STYLES } from './edges/edgeRenderer'
  import { Canvas2dEdgeRenderer } from './edges/edgeRenderer2d'
  import { createEdgeStyleResolver, type EdgeStyle } from './edges/edgeStyle'
  import type { LayoutEdge } from './types'

  let {
    edges,
    viewport,
    width,
    height,
    getEdgeClass,
    isEdgeRaised
  }: {
    /** All the edges of the layout. The renderer drops the ones off screen. */
    edges: LayoutEdge[]
    viewport: EdgeViewport
    /** Size of the canvas, CSS px. */
    width: number
    height: number
    getEdgeClass?: (edge: LayoutEdge) => string
    isEdgeRaised?: (edge: LayoutEdge) => boolean
  } = $props()

  let canvas: HTMLCanvasElement
  let renderer = $state.raw<EdgeDrawer | null>(null)
  let styleResolver = $state.raw<ReturnType<typeof createEdgeStyleResolver> | null>(null)
  /** Changes when the page theme can change, so that the classes resolve again. */
  let themeVersion = $state(0)
  let devicePixelRatio = $state(1)

  // Reactive reads in isEdgeRaised and getEdgeClass are tracked here, so a change of highlight draws the edges again.
  // The raised edges go to the end and are drawn on top.
  const drawOrder = $derived.by(() => {
    if (!isEdgeRaised) {
      return { orderedEdges: edges, raisedFrom: edges.length }
    }
    const lower: LayoutEdge[] = []
    const raised: LayoutEdge[] = []
    for (const edge of edges) {
      ;(isEdgeRaised(edge) ? raised : lower).push(edge)
    }
    return { orderedEdges: lower.concat(raised), raisedFrom: lower.length }
  })
  const orderedEdges = $derived(drawOrder.orderedEdges)
  const edgeClasses = $derived(orderedEdges.map((edge) => getEdgeClass?.(edge) ?? ''))

  /** One style per distinct (classes, back edge) pair. */
  const styleTable = $derived.by(() => {
    void themeVersion
    if (!styleResolver) {
      return null
    }
    const indexByKey = new Map<string, number>()
    const styles: EdgeStyle[] = []
    const indices = new Uint8Array(orderedEdges.length)
    orderedEdges.forEach((edge, i) => {
      const key = edgeClasses[i] + (edge.isBackEdge ? '\u0000back' : '')
      let index = indexByKey.get(key)
      if (index === undefined) {
        // After MAX_EDGE_STYLES styles, each new key uses the last style.
        if (styles.length < MAX_EDGE_STYLES) {
          styles.push(styleResolver!.resolve(edgeClasses[i], edge.isBackEdge))
        }
        index = styles.length - 1
        indexByKey.set(key, index)
      }
      indices[i] = index
    })
    return { styles, indices }
  })

  $effect(() => {
    if (!renderer || !styleTable) {
      return
    }
    renderer.setStyles(styleTable.styles)
    renderer.setCurves(buildEdgeCurves(orderedEdges, styleTable.indices, drawOrder.raisedFrom))
    requestDraw()
  })

  // A pan or a zoom draws again with new uniforms. The curves stay the same.
  $effect(() => {
    void [viewport, width, height, devicePixelRatio]
    requestDraw()
  })

  let isDrawRequested = false
  function requestDraw() {
    if (isDrawRequested) {
      return
    }
    isDrawRequested = true
    requestAnimationFrame(() => {
      isDrawRequested = false
      // The frame can come after the component is destroyed.
      if (!renderer || !canvas) {
        return
      }
      const pixelWidth = Math.round(width * devicePixelRatio)
      const pixelHeight = Math.round(height * devicePixelRatio)
      if (canvas.width !== pixelWidth || canvas.height !== pixelHeight) {
        canvas.width = pixelWidth
        canvas.height = pixelHeight
      }
      renderer.draw(viewport, width, height, devicePixelRatio)
    })
  }

  onMount(() => {
    styleResolver = createEdgeStyleResolver(canvas.parentElement!)
    const themeObserver = new MutationObserver(() => themeVersion++)
    themeObserver.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ['class', 'data-theme', 'style']
    })
    const stopRenderer = startRenderer()
    return () => {
      renderer = null
      stopRenderer()
      themeObserver.disconnect()
      styleResolver?.dispose()
    }
  })

  /** WebGL2 when the browser has it, else Canvas 2D. Returns the cleanup. */
  function startRenderer(): () => void {
    const gl = canvas.getContext('webgl2', {
      antialias: true,
      premultipliedAlpha: true,
      // Lets drawImage() read the canvas after the frame, for tests. Each draw is a full redraw, so it costs little.
      preserveDrawingBuffer: true
    })
    if (!gl) {
      renderer = new Canvas2dEdgeRenderer(canvas.getContext('2d')!)
      return () => {}
    }
    renderer = new EdgeRenderer(gl)
    const onContextLost = (event: Event) => {
      event.preventDefault()
      renderer = null
    }
    const onContextRestored = () => (renderer = new EdgeRenderer(gl))
    canvas.addEventListener('webglcontextlost', onContextLost)
    canvas.addEventListener('webglcontextrestored', onContextRestored)
    return () => {
      canvas.removeEventListener('webglcontextlost', onContextLost)
      canvas.removeEventListener('webglcontextrestored', onContextRestored)
    }
  }
</script>

<svelte:window bind:devicePixelRatio />

<!-- data-edge-count and data-edge-widths describe what is drawn, for tests. -->
<canvas
  bind:this={canvas}
  class="vf-edge-layer"
  aria-hidden="true"
  style:width="{width}px"
  style:height="{height}px"
  data-edge-count={orderedEdges.length}
  data-edge-widths={[...new Set(styleTable?.styles.map((style) => style.width))].sort((a, b) => a - b).join(' ')}
></canvas>

<style>
  /* Inside the Svelte Flow root, after the pane that holds the nodes. The pane has z-index 1,
     so z-index 0 puts the edges under the nodes and over the root background. */
  .vf-edge-layer {
    /* The size comes from the props. During a resize, the old size stays until the
       new size settles, so the edges do not stretch. */
    position: absolute;
    top: 0;
    left: 0;
    z-index: 0;
    pointer-events: none;
  }
</style>
