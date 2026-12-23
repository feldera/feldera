import type { GraphLayout, LayoutEdge, LayoutNode, Rect } from '../lib/types'

export const [NODE_WIDTH, NODE_HEIGHT, GAP] = [200, 80, 24]

/** A `side` x `side` grid with an edge from each node to its right neighbor. Node ids are `n<col>_<row>`. */
export function gridLayout(side: number): GraphLayout {
  const nodes: LayoutNode[] = []
  const edges: LayoutEdge[] = []
  for (let row = 0; row < side; ++row) {
    for (let col = 0; col < side; ++col) {
      nodes.push({ id: `n${col}_${row}`, x: col * (NODE_WIDTH + GAP), y: row * (NODE_HEIGHT + GAP), width: NODE_WIDTH, height: NODE_HEIGHT })
    }
  }
  for (let row = 0; row < side; ++row) {
    for (let col = 0; col + 1 < side; ++col) {
      edges.push(link(`e${col}_${row}`, nodes[row * side + col], nodes[row * side + col + 1]))
    }
  }
  return { nodes, edges, bounds: boundsOf(nodes) }
}

export function link(id: string, from: LayoutNode, to: LayoutNode, isBackEdge = false): LayoutEdge {
  return {
    id,
    source: from.id,
    target: to.id,
    points: [from.x + from.width, from.y + from.height / 2, to.x, to.y + to.height / 2],
    isBackEdge
  }
}

export function boundsOf(nodes: LayoutNode[]): Rect {
  if (nodes.length === 0) {
    return { x: 0, y: 0, width: 0, height: 0 }
  }
  const left = Math.min(...nodes.map((n) => n.x))
  const top = Math.min(...nodes.map((n) => n.y))
  const right = Math.max(...nodes.map((n) => n.x + n.width))
  const bottom = Math.max(...nodes.map((n) => n.y + n.height))
  return { x: left, y: top, width: right - left, height: bottom - top }
}

export const renderedNodeIds = (container: HTMLElement) =>
  [...container.querySelectorAll<HTMLElement>('.svelte-flow__node')].map((n) => n.dataset.id!)

/** The viewport that Svelte Flow shows: screen = flow * zoom + (x, y), relative to the flow element. */
export function viewportOf(container: HTMLElement) {
  const transform = container.querySelector<HTMLElement>('.svelte-flow__viewport')!.style.transform
  const match = /translate\((-?[\d.e+-]+)px, *(-?[\d.e+-]+)px\) *scale\(([\d.e+-]+)\)/.exec(transform)
  if (!match) {
    throw new Error(`Unknown viewport transform: ${transform}`)
  }
  return { x: Number(match[1]), y: Number(match[2]), zoom: Number(match[3]) }
}

/** The flow area that a container of `width` x `height` shows. */
export function visibleRectOf(container: HTMLElement, width: number, height: number): Rect {
  const { x, y, zoom } = viewportOf(container)
  return { x: -x / zoom, y: -y / zoom, width: width / zoom, height: height / zoom }
}

export function grow(rect: Rect, fraction: number): Rect {
  const [dx, dy] = [rect.width * fraction, rect.height * fraction]
  return { x: rect.x - dx, y: rect.y - dy, width: rect.width + 2 * dx, height: rect.height + 2 * dy }
}

/** Ids of the nodes that touch `rect`, sides included, in layout order. */
export const nodeIdsTouching = (layout: GraphLayout, rect: Rect) =>
  layout.nodes
    .filter((n) => n.x <= rect.x + rect.width && rect.x <= n.x + n.width && n.y <= rect.y + rect.height && rect.y <= n.y + n.height)
    .map((n) => n.id)

export function wheel(container: HTMLElement, init: WheelEventInit) {
  const pane = container.querySelector<HTMLElement>('.svelte-flow__pane')!
  pane.dispatchEvent(new WheelEvent('wheel', { bubbles: true, cancelable: true, clientX: 500, clientY: 350, ...init }))
}

export const edgeCanvasOf = (container: HTMLElement) => container.querySelector<HTMLCanvasElement>('canvas.vf-edge-layer')!

/** RGBA of the edge canvas at a flow point. The canvas is at the origin of the flow element. */
export function edgePixelAt(container: HTMLElement, flowX: number, flowY: number): number[] {
  const canvas = edgeCanvasOf(container)
  const { x, y, zoom } = viewportOf(container)
  const scale = canvas.width / canvas.getBoundingClientRect().width
  const copy = document.createElement('canvas')
  copy.width = canvas.width
  copy.height = canvas.height
  const context = copy.getContext('2d')!
  context.drawImage(canvas, 0, 0)
  const [px, py] = [Math.floor((flowX * zoom + x) * scale), Math.floor((flowY * zoom + y) * scale)]
  return Array.from(context.getImageData(px, py, 1, 1).data)
}

export const nextFrame = () => new Promise(requestAnimationFrame)
export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

/** Waits for `count` animation frames. Not affected by fake timers. */
export const nextFrames = async (count: number) => {
  for (let i = 0; i < count; i++) {
    await new Promise((resolve) => requestAnimationFrame(resolve))
  }
}
