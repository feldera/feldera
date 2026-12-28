<!--
  @component
  Draws a scene, and lets the user pan and zoom it. A new scene keeps the view, unless `viewKey`
  changes. Then the scene is fitted to the canvas.
-->
<script lang="ts" module>
  const MIN_ZOOM = 0.2
  const MAX_ZOOM = 1.5
</script>

<script lang="ts">
  import { type Snippet, untrack } from 'svelte'
  import { prefersReducedMotion } from 'svelte/motion'
  import { wheelZoomFactor } from 'virtual-flow'
  import { connected } from '../../../functions/lineage/explorer/model'
  import {
    READABLE_ZOOM,
    type SceneEdge,
    type SceneNode
  } from '../../../functions/lineage/explorer/scene'
  import ExplorerNode from './ExplorerNode.svelte'
  import type { LineageExplorerState } from './explorerState.svelte'

  let {
    explorer,
    hovered = $bindable(null),
    topInset,
    hint,
    children
  }: {
    explorer: LineageExplorerState
    /** The relation under the pointer, here or in the list. */
    hovered: number | null
    /** Height that the summary covers, px. */
    topInset: number
    hint: Snippet
    children?: Snippet
  } = $props()

  /** Height that the zoom controls cover, px. */
  const BOTTOM_INSET = 56

  let canvas = $state<HTMLElement>()
  let width = $state(0)
  let height = $state(0)
  let view = $state.raw({ x: 0, y: 0, zoom: 1 })
  let isMoving = $state(false)
  let isPlaced = $state(false)

  const scene = $derived(explorer.scene)
  const lit = $derived(
    scene.hasHover && hovered !== null ? connected(explorer.graph, hovered) : null
  )

  $effect.pre(() => {
    explorer.width = width
  })

  // Only the part near the canvas is in the page. The tile makes a small pan free.
  const TILE = 600
  const left = $derived(Math.floor(-view.x / view.zoom / TILE) * TILE - TILE)
  const top = $derived(Math.floor(-view.y / view.zoom / TILE) * TILE - TILE)
  const right = $derived(Math.ceil((width - view.x) / view.zoom / TILE) * TILE + TILE)
  const bottom = $derived(Math.ceil((height - view.y) / view.zoom / TILE) * TILE + TILE)
  const nodes = $derived(
    scene.nodes.filter(
      (n) => n.x < right && n.x + n.width > left && n.y < bottom && n.y + n.height > top
    )
  )
  const edges = $derived(
    scene.edges.filter(
      (e) =>
        Math.min(e.x1, e.x2) < right &&
        Math.max(e.x1, e.x2) > left &&
        Math.min(e.y1, e.y2) < bottom &&
        Math.max(e.y1, e.y2) > top
    )
  )
  const hasEnd = (relation: number | null) => relation === null || lit!.has(relation)
  const toneOf = (edge: SceneEdge) =>
    !lit ? edge.tone : hasEnd(edge.from) && hasEnd(edge.to) ? 'lit' : 'dim'

  const pathOf = ({ x1, y1, x2, y2 }: SceneEdge) => {
    const bend = Math.max(50, Math.abs(x2 - x1) / 2) * (x2 < x1 ? 1.4 : 1)
    const reach = x2 > x1 && x2 - x1 < 100 ? (x2 - x1) / 2 : bend
    return `M${x1} ${y1}C${x1 + reach} ${y1} ${x2 - reach} ${y2} ${x2} ${y2}`
  }

  // When a path lights, it draws from source to result, and then changes run along it twice.
  const MAX_DOTS = 40
  const DRAW_MS = 6000
  const litEdges = $derived(scene.edges.filter((e) => e.tone === 'lit'))
  const litKey = $derived(
    litEdges
      .map((e) => e.id)
      .sort()
      .join(' ')
  )
  const litStart = $derived(litEdges.reduce((min, e) => Math.min(min, e.x1), Infinity))
  let isDrawing = $state(false)
  $effect.pre(() => {
    if (!litKey || prefersReducedMotion.current) {
      isDrawing = false
      return
    }
    isDrawing = true
    const timer = setTimeout(() => (isDrawing = false), DRAW_MS)
    return () => clearTimeout(timer)
  })
  const delayOf = (edge: SceneEdge) => Math.max(0, (edge.x1 - litStart) / 380) * 0.35

  let shownIds: ReadonlySet<string> = new Set()
  let newIds = $state.raw<ReadonlySet<string>>(new Set())
  let lastViewKey: string | null = null

  const boxOf = (items: SceneNode[]) => {
    const padding = scene.path ? 24 : 36
    return {
      x1: Math.min(...items.map((n) => n.x)) - padding,
      y1: Math.min(...items.map((n) => n.y)) - padding,
      x2: Math.max(...items.map((n) => n.x + n.width)) + padding,
      y2: Math.max(...items.map((n) => n.y + n.height)) + padding
    }
  }
  const nodeOf = (relation: number | undefined) =>
    scene.nodes.find((n) => 'relation' in n && n.relation === relation)

  const moveTo = (next: typeof view, isAnimated: boolean) => {
    isMoving = isAnimated
    view = next
  }

  /** Fits the scene, but not below `floor`. A larger scene shows the item of the side panel. */
  export const fit = (isAnimated = true, floor?: number) => {
    if (!width || !height || !scene.nodes.length) {
      return
    }
    const box = boxOf(scene.nodes)
    const space = height - topInset - BOTTOM_INSET
    const fitWidth = width / (box.x2 - box.x1)
    // A column path that fits the width stays readable, and a tall one scrolls.
    const lowest =
      floor ??
      (!scene.path
        ? 0.66
        : explorer.unfolded.size
          ? READABLE_ZOOM
          : Math.max(0.66, Math.min(READABLE_ZOOM, fitWidth)))
    const zoom = Math.max(Math.min(fitWidth, space / (box.y2 - box.y1), 1), lowest)
    const target = nodeOf(explorer.subject?.relation)
    const offset = (low: number, high: number, size: number, center: number | undefined) => {
      const length = (high - low) * zoom
      if (length <= size + 1) {
        return (size - length) / 2 - low * zoom
      }
      return center === undefined
        ? -low * zoom
        : Math.min(-low * zoom, Math.max(size - high * zoom, size / 2 - center * zoom))
    }
    moveTo(
      {
        zoom,
        x: offset(box.x1, box.x2, width, target && target.x + target.width / 2),
        y:
          offset(box.y1, box.y2, space, target && target.y + Math.min(100, target.height / 2)) +
          topInset
      },
      isAnimated
    )
  }

  /** Moves the view only if the nodes are outside it, and then as little as possible. */
  const reveal = (items: SceneNode[]) => {
    if (!items.length) {
      return
    }
    const box = boxOf(items)
    const shift = (low: number, high: number, offset: number, from: number, to: number) =>
      low * view.zoom + offset < from
        ? from - low * view.zoom
        : high * view.zoom + offset > to
          ? Math.max(to - high * view.zoom, from - low * view.zoom)
          : offset
    const x = shift(box.x1, box.x2, view.x, 0, width)
    const y = shift(box.y1, box.y2, view.y, topInset, height - BOTTOM_INSET)
    if (x !== view.x || y !== view.y) {
      moveTo({ ...view, x, y }, true)
    }
  }

  const zoomAt = (factor: number, x = width / 2, y = height / 2, isAnimated = true) => {
    const zoom = Math.min(MAX_ZOOM, Math.max(MIN_ZOOM, view.zoom * factor))
    const ratio = zoom / view.zoom
    moveTo({ zoom, x: x - (x - view.x) * ratio, y: y - (y - view.y) * ratio }, isAnimated)
  }

  $effect.pre(() => {
    const ids = new Set(scene.nodes.map((n) => n.id))
    untrack(() => {
      newIds = shownIds.size ? new Set([...ids].filter((id) => !shownIds.has(id))) : new Set()
      shownIds = ids
    })
  })
  $effect(() => {
    void scene
    const key = explorer.viewKey
    const relation = explorer.selected?.relation
    if (!width || !height) {
      return
    }
    untrack(() => {
      if (key !== lastViewKey) {
        fit(lastViewKey !== null)
        lastViewKey = key
        isPlaced = true
        return
      }
      const selected = nodeOf(relation)
      reveal(selected ? [selected] : scene.nodes.filter((n) => newIds.has(n.id)))
    })
  })
  // The side panel and the list change the size.
  $effect(() => {
    void width
    void height
    untrack(() => isPlaced && fit(false))
  })

  const home = $derived(nodeOf(explorer.focus?.relation))
  const isHomeVisible = $derived.by(() => {
    if (!home || !isPlaced) {
      return true
    }
    const [x, y] = [home.x * view.zoom + view.x, home.y * view.zoom + view.y]
    const MARGIN = 48
    return (
      x + home.width * view.zoom > MARGIN &&
      x < width - MARGIN &&
      y + home.height * view.zoom > topInset + 24 &&
      y < height - 24
    )
  })
  const goHome = () => {
    if (home) {
      const space = height - home.height * view.zoom
      moveTo(
        {
          ...view,
          x: (width - home.width * view.zoom) / 2 - home.x * view.zoom,
          y: Math.max(topInset + 24, space / 2) - home.y * view.zoom
        },
        true
      )
    }
  }

  // A drag starts anywhere on the canvas, also on a node. Its click is not a click on the node.
  let drag: { x: number; y: number; from: typeof view } | null = null
  let isDragging = $state(false)
  let isClickDropped = false
  const DRAG_START = 4
  const onpointerdown = (e: PointerEvent) => {
    isClickDropped = false
    if (e.button === 0 && !(e.target as Element).closest('input, [data-no-drag]')) {
      drag = { x: e.clientX, y: e.clientY, from: view }
    }
  }
  const onpointermove = (e: PointerEvent) => {
    if (!drag) {
      return
    }
    const [dx, dy] = [e.clientX - drag.x, e.clientY - drag.y]
    if (!isDragging && Math.abs(dx) + Math.abs(dy) <= DRAG_START) {
      return
    }
    isDragging = true
    moveTo({ ...drag.from, x: drag.from.x + dx, y: drag.from.y + dy }, false)
  }
  const onpointerup = () => {
    isClickDropped = isDragging
    drag = null
    isDragging = false
  }
  const onclickcapture = (e: MouseEvent) => {
    if (isClickDropped) {
      isClickDropped = false
      e.stopPropagation()
      e.preventDefault()
    }
  }
  const onclick = (e: MouseEvent) => {
    if (!(e.target as Element).closest('.lin-node, [data-no-drag]')) {
      explorer.clearSelection()
    }
  }

  // A pinch on a trackpad is a wheel event with `ctrlKey`, but with no key down.
  let isControlDown = false
  const onkey = (e: KeyboardEvent) => {
    isControlDown = e.ctrlKey
  }

  // Svelte cannot promise a listener that may stop the scroll of the page.
  $effect(() => {
    const element = canvas
    if (!element) {
      return
    }
    const onwheel = (e: WheelEvent) => {
      e.preventDefault()
      const isSideways = Math.abs(e.deltaX) > Math.abs(e.deltaY)
      if (isSideways || e.metaKey || (e.ctrlKey && isControlDown)) {
        const pixels = (isSideways ? e.deltaX : e.deltaY) * (e.deltaMode === 1 ? 33 : 1)
        moveTo({ ...view, x: view.x - pixels }, false)
      } else {
        const box = element.getBoundingClientRect()
        zoomAt(wheelZoomFactor(e), e.clientX - box.left, e.clientY - box.top, false)
      }
    }
    element.addEventListener('wheel', onwheel, { passive: false })
    return () => element.removeEventListener('wheel', onwheel)
  })

  const onpointerover = (e: PointerEvent) => {
    const node = (e.target as Element).closest('[data-node-relation]')
    const relation = node?.getAttribute('data-node-relation')
    hovered = relation ? Number(relation) : null
  }
</script>

<svelte:window
  {onpointermove}
  {onpointerup}
  onpointercancel={onpointerup}
  onkeydown={onkey}
  onkeyup={onkey}
  onblur={() => (isControlDown = false)}
/>

<!-- The nodes are buttons, so the keyboard does not need the handlers of the canvas. -->
<!-- svelte-ignore a11y_no_static_element_interactions, a11y_click_events_have_key_events -->
<div
  class="lin-canvas relative h-full min-w-0 flex-1 overflow-hidden {isDragging
    ? 'is-dragging'
    : ''}"
  data-testid="box-lineage-canvas"
  bind:this={canvas}
  bind:clientWidth={width}
  bind:clientHeight={height}
  style:background-size="{40 * view.zoom}px {40 * view.zoom}px"
  style:background-position="{view.x}px {view.y}px"
  {onpointerdown}
  {onpointerover}
  onpointerleave={() => (hovered = null)}
  {onclickcapture}
  {onclick}
  onscroll={(e) => e.currentTarget.scrollTo(0, 0)}
>
  <div
    class="lin-world {isMoving ? 'is-moving' : ''}"
    style:transform="translate({view.x}px, {view.y}px) scale({view.zoom})"
    style:visibility={isPlaced ? 'visible' : 'hidden'}
  >
    <svg class="lin-edges" aria-hidden="true">
      {#each edges.filter((e) => e.tone !== 'lit') as edge (edge.id)}
        <path
          class="is-{toneOf(edge)} {edge.isRowOnly ? 'is-row-only' : ''}"
          d={pathOf(edge)}
        />
      {/each}
    </svg>
    {#key litKey}
      <svg class="lin-edges" aria-hidden="true">
        {#each edges.filter((e) => e.tone === 'lit') as edge (edge.id)}
          <path
            class="is-lit {edge.isRowOnly ? 'is-row-only' : ''} {isDrawing ? 'is-drawn' : ''}"
            pathLength="1"
            style="--lin-delay: {delayOf(edge)}s"
            d={pathOf(edge)}
          />
        {/each}
        {#if isDrawing && litEdges.length <= MAX_DOTS}
          {#each litEdges as edge (edge.id)}
            {@const begin = `${0.5 + delayOf(edge) * 2}s`}
            <circle r="3.5" opacity="0">
              <set attributeName="opacity" to="1" {begin} dur="2.8s" />
              <animateMotion path={pathOf(edge)} {begin} dur="1.4s" repeatCount="2" />
            </circle>
          {/each}
        {/if}
      </svg>
    {/key}
    {#each nodes as node (node.id)}
      {@const relation = 'relation' in node ? node.relation : null}
      {@const isDim =
        (node.type === 'relation' && node.tone === 'dim') ||
        (lit !== null && relation !== null && !lit.has(relation))}
      <div
        class="lin-node {isDim ? 'is-dim' : ''} {newIds.has(node.id) ? 'is-new' : ''}"
        data-node-relation={relation}
        style:width="{node.width}px"
        style:transform="translate({node.x}px, {node.y}px)"
      >
        <ExplorerNode {node} {explorer} {lit} />
      </div>
    {/each}
  </div>

  {@render children?.()}

  {#if home && !isHomeVisible && explorer.focus}
    <button
      class="absolute left-1/2 z-10 btn max-w-[80%] -translate-x-1/2 border border-(--lin-stone) bg-panel shadow-(--lin-shadow)"
      style:top="{topInset + 14}px"
      data-no-drag
      data-testid="btn-lineage-back"
      onclick={goHome}
    >
      <span class="truncate">Back to {explorer.graph.names[explorer.focus.relation]}</span>
    </button>
  {/if}

  <div
    class="absolute inset-x-3.5 bottom-3.5 z-10 flex w-fit flex-wrap items-center gap-x-3 gap-y-1.5 text-[13px]"
    data-no-drag
  >
    <div
      class="flex h-8 shrink-0 divide-x divide-(--color-line) overflow-hidden rounded-md border border-(--lin-stone) bg-panel font-medium"
    >
      <button class="hover-bg min-w-9 px-2" aria-label="Zoom out" onclick={() => zoomAt(0.8)}
        >−</button
      >
      <button
        class="hover-bg min-w-13 px-2 tabular-nums"
        aria-label="Zoom to 100%"
        data-testid="btn-lineage-zoom"
        onclick={() => zoomAt(1 / view.zoom)}
      >
        {Math.round(view.zoom * 100)}%
      </button>
      <button class="hover-bg min-w-9 px-2" aria-label="Zoom in" onclick={() => zoomAt(1.25)}
        >+</button
      >
      <button class="hover-bg px-3" onclick={() => fit(true, MIN_ZOOM)}>Fit</button>
    </div>
    <div
      class="flex flex-wrap items-center gap-x-3.5 rounded bg-page px-1.5 py-0.5 text-(--lin-muted)"
    >
      {@render hint()}
    </div>
  </div>
</div>
