import { expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { GraphLayout, LayoutEdge, LayoutNode } from '../lib/types'
import type { VirtualFlowController } from '../lib/VirtualFlow.svelte'
import { nextFrames } from './flowTestUtils'
import VirtualFlowHarness from './VirtualFlowHarness.svelte'

const SIDE = 100
const [NODE_WIDTH, NODE_HEIGHT, GAP] = [200, 80, 24]

// A SIDE x SIDE grid, an edge from each node to its right neighbor, and one edge across the middle row.
function gridLayout(): GraphLayout {
  const nodes: LayoutNode[] = []
  const edges: LayoutEdge[] = []
  const nodeAt = (col: number, row: number) => nodes[row * SIDE + col]
  for (let row = 0; row < SIDE; ++row) {
    for (let col = 0; col < SIDE; ++col) {
      const [x, y] = [col * (NODE_WIDTH + GAP), row * (NODE_HEIGHT + GAP)]
      nodes.push({ id: `n${col}_${row}`, x, y, width: NODE_WIDTH, height: NODE_HEIGHT })
    }
  }
  const link = (id: string, from: LayoutNode, to: LayoutNode): LayoutEdge => ({
    id,
    source: from.id,
    target: to.id,
    points: [from.x + from.width, from.y + from.height / 2, to.x, to.y + to.height / 2],
    isBackEdge: false
  })
  for (let row = 0; row < SIDE; ++row) {
    for (let col = 0; col + 1 < SIDE; ++col) {
      edges.push(link(`e${col}_${row}`, nodeAt(col, row), nodeAt(col + 1, row)))
    }
  }
  edges.push(link('long', nodeAt(0, SIDE / 2), nodeAt(SIDE - 1, SIDE / 2)))
  const size = SIDE * (NODE_WIDTH + GAP) - GAP
  const height = SIDE * (NODE_HEIGHT + GAP) - GAP
  return { nodes, edges, bounds: { x: 0, y: 0, width: size, height } }
}

const renderedNodeIds = (container: HTMLElement) =>
  [...container.querySelectorAll<HTMLElement>('.svelte-flow__node')].map((n) => n.dataset.id)

it('renders only the nodes near the viewport and draws every edge', async () => {
  let controller: VirtualFlowController | undefined
  // The edge layer asks for the class of each edge that it draws.
  const drawnEdgeIds = new Set<string>()
  const { container } = render(VirtualFlowHarness, {
    layout: gridLayout(),
    getEdgeClass: (edge) => {
      drawnEdgeIds.add(edge.id)
      return ''
    },
    get controller() {
      return controller
    },
    set controller(value) {
      controller = value
    }
  })

  await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
  const firstIds = renderedNodeIds(container)
  expect(firstIds.length).toBeLessThan(300)
  expect(firstIds).toContain('n0_0')
  // Edges are not virtualized: the long edge is drawn before the view reaches it.
  await expect.poll(() => drawnEdgeIds.size).toBe(gridLayout().edges.length)

  const middle = gridLayout().nodes[(SIDE / 2) * SIDE + SIDE / 2]
  await controller!.focusRect(middle, { durationMs: 0 })

  await expect.poll(() => renderedNodeIds(container)).toContain(middle.id)
  const secondIds = renderedNodeIds(container)
  expect(secondIds.length).toBeLessThan(300)
  expect(secondIds).not.toContain('n0_0')
  // Both ends of the long edge are off screen.
  expect(secondIds).not.toContain(`n0_${SIDE / 2}`)
  expect(secondIds).not.toContain(`n${SIDE - 1}_${SIDE / 2}`)
})

it('renders no nodes below the node zoom, but still draws the edges', async () => {
  // The initial zoom is at most 1, so a node zoom of 2 hides the nodes.
  const { container } = render(VirtualFlowHarness, { layout: gridLayout(), minNodeZoom: 2 })
  const canvas = container.querySelector<HTMLCanvasElement>('canvas.vf-edge-layer')!
  await expect.poll(() => canvas.dataset.edgeCount).toBe(String(gridLayout().edges.length))
  expect(renderedNodeIds(container)).toEqual([])
})

it('draws the edges on the canvas', async () => {
  const left: LayoutNode = { id: 'left', x: 0, y: 0, width: 100, height: 40 }
  const right: LayoutNode = { id: 'right', x: 500, y: 0, width: 100, height: 40 }
  const layout: GraphLayout = {
    nodes: [left, right],
    edges: [
      { id: 'e', source: 'left', target: 'right', points: [100, 20, 500, 20], isBackEdge: false }
    ],
    bounds: { x: 0, y: 0, width: 600, height: 40 }
  }
  const { container } = render(VirtualFlowHarness, { layout })
  await expect.poll(() => renderedNodeIds(container).length).toBe(2)
  const canvas = container.querySelector<HTMLCanvasElement>('canvas.vf-edge-layer')!
  // The middle of the edge, in canvas pixels.
  const pixelAlphaAt = (flowX: number, flowY: number) => {
    const nodeBox = container.querySelector('[data-id="left"]')!.getBoundingClientRect()
    const canvasBox = canvas.getBoundingClientRect()
    const zoom = nodeBox.width / left.width
    const scale = canvas.width / canvasBox.width
    const copy = document.createElement('canvas')
    copy.width = canvas.width
    copy.height = canvas.height
    const context = copy.getContext('2d')!
    context.drawImage(canvas, 0, 0)
    const x = (nodeBox.x - canvasBox.x + flowX * zoom) * scale
    const y = (nodeBox.y - canvasBox.y + flowY * zoom) * scale
    return context.getImageData(Math.round(x), Math.round(y), 1, 1).data[3]
  }
  await expect.poll(() => pixelAlphaAt(300, 20)).toBeGreaterThan(0)
  expect(pixelAlphaAt(300, 35)).toBe(0)
})

const viewportZoom = (container: HTMLElement) => {
  const transform = container.querySelector<HTMLElement>('.svelte-flow__viewport')!.style.transform
  return Number(/scale\(([\d.]+)\)/.exec(transform)![1])
}

it('opens at zoom 1 and zooms faster than Svelte Flow on pinch and wheel', async () => {
  const { container } = render(VirtualFlowHarness, { layout: gridLayout() })
  await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
  expect(viewportZoom(container)).toBeCloseTo(1, 2)

  const pane = container.querySelector<HTMLElement>('.svelte-flow__pane')!
  const wheel = (init: WheelEventInit) =>
    pane.dispatchEvent(new WheelEvent('wheel', { bubbles: true, cancelable: true, ...init }))
  wheel({ deltaY: -10, ctrlKey: true, clientX: 500, clientY: 350 })
  await expect.poll(() => viewportZoom(container)).toBeGreaterThan(1.1)
  const afterPinch = viewportZoom(container)
  wheel({ deltaY: 100, clientX: 500, clientY: 350 })
  await expect.poll(() => afterPinch / viewportZoom(container)).toBeGreaterThan(1.25)
})

// The GPU layer of the viewport keeps the resolution of the zoom where it was made.
// When it stays after a zoom, the nodes look blurry until something repaints them.
it('keeps the viewport on its own GPU layer only while the viewport moves', async () => {
  const { container } = render(VirtualFlowHarness, { layout: gridLayout() })
  const viewportLayer = container.querySelector<HTMLElement>('.svelte-flow__viewport')!
  const willChange = () => getComputedStyle(viewportLayer).willChange
  await expect.poll(willChange).toBe('auto')

  const pane = container.querySelector<HTMLElement>('.svelte-flow__pane')!
  pane.dispatchEvent(
    new WheelEvent('wheel', {
      bubbles: true,
      cancelable: true,
      deltaY: -10,
      ctrlKey: true,
      clientX: 500,
      clientY: 350
    })
  )
  await expect.poll(willChange).toBe('transform')
  await expect.poll(willChange).toBe('auto')
})

it('moves and resizes the nodes when a new layout has the same visible nodes', async () => {
  // Two nodes that stay in the viewport in both layouts.
  const twoNodes = (topHeight: number): GraphLayout => ({
    nodes: [
      { id: 'top', x: 0, y: 0, width: NODE_WIDTH, height: topHeight },
      { id: 'bottom', x: 0, y: topHeight + GAP, width: NODE_WIDTH, height: NODE_HEIGHT }
    ],
    edges: [],
    bounds: { x: 0, y: 0, width: NODE_WIDTH, height: topHeight + GAP + NODE_HEIGHT }
  })
  let setLayout: ((layout: GraphLayout) => void) | undefined
  const { container } = render(VirtualFlowHarness, {
    layout: twoNodes(NODE_HEIGHT),
    get setLayout() {
      return setLayout
    },
    set setLayout(value) {
      setLayout = value
    }
  })
  const nodeRect = (id: string) =>
    container.querySelector(`.svelte-flow__node[data-id="${id}"]`)!.getBoundingClientRect()
  await expect.poll(() => renderedNodeIds(container)).toEqual(['top', 'bottom'])
  const distance = () => nodeRect('bottom').top - nodeRect('top').top
  const distanceBefore = distance()

  setLayout!(twoNodes(NODE_HEIGHT + 100))

  await expect.poll(distance).toBeCloseTo(distanceBefore + 100, 0)
  expect(nodeRect('top').height).toBeCloseTo(NODE_HEIGHT + 100, 0)
})

it('draws the nodes over the edges', async () => {
  // A horizontal edge from left to right, and a node in the middle that covers it.
  // Small nodes and short ids, so that all three fit in the narrow test frame.
  const left: LayoutNode = { id: 'a', x: 0, y: 0, width: 60, height: 40 }
  const middle: LayoutNode = { id: 'b', x: 90, y: 0, width: 60, height: 40 }
  const right: LayoutNode = { id: 'c', x: 180, y: 0, width: 60, height: 40 }
  const layout: GraphLayout = {
    nodes: [left, middle, right],
    edges: [{ id: 'e', source: 'a', target: 'c', points: [60, 20, 180, 20], isBackEdge: false }],
    bounds: { x: 0, y: 0, width: 240, height: 40 }
  }
  const { container } = render(VirtualFlowHarness, { layout })
  await expect.poll(() => renderedNodeIds(container).length).toBe(3)
  const canvas = container.querySelector<HTMLCanvasElement>('canvas.vf-edge-layer')!
  await expect.poll(() => canvas.dataset.edgeCount).toBe('1')
  await new Promise(requestAnimationFrame)
  // The edge is drawn: the canvas has pixels between the nodes.
  const copy = document.createElement('canvas')
  copy.width = canvas.width
  copy.height = canvas.height
  copy.getContext('2d')!.drawImage(canvas, 0, 0)
  const nodeBox = container.querySelector('[data-id="a"]')!.getBoundingClientRect()
  const canvasBox = canvas.getBoundingClientRect()
  const ratio = canvas.width / canvasBox.width
  const zoom = nodeBox.width / left.width
  const gapX = (nodeBox.x - canvasBox.x + 75 * zoom) * ratio
  const edgeY = (nodeBox.y - canvasBox.y + 20 * zoom) * ratio
  expect(
    copy
      .getContext('2d')!
      .getImageData(gapX, edgeY - 2, 1, 5)
      .data.some((v, i) => i % 4 === 3 && v > 0)
  ).toBe(true)

  // A screenshot of the middle node shows what is composited there, the edge canvas included.
  const middleNode = container.querySelector<HTMLElement>('[data-id="b"]')!
  const base64 = await page.elementLocator(middleNode).screenshot({ save: false })
  const image = new Image()
  image.src = `data:image/png;base64,${base64}`
  await image.decode()
  const screen = document.createElement('canvas')
  screen.width = image.width
  screen.height = image.height
  const context = screen.getContext('2d')!
  context.drawImage(image, 0, 0)
  // The row of the edge, right of the label and left of the border: white if the node hides the edge.
  const row = context.getImageData(image.width * 0.5, image.height / 2, image.width * 0.4, 1).data
  const darkest = Math.min(...Array.from(row).filter((_, i) => i % 4 !== 3))
  expect(darkest).toBeGreaterThan(240)
})

it('sizes the edge canvas again only when the container stops resizing', async () => {
  // Only the settle timer is fake, so the drag below does not depend on the machine load.
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
  try {
    const { container } = render(VirtualFlowHarness, { layout: gridLayout() })
    const wrapper = container.querySelector<HTMLElement>('.vf-container')!.parentElement!
    const canvas = container.querySelector<HTMLCanvasElement>('canvas.vf-edge-layer')!
    const canvasWidth = () => canvas.getBoundingClientRect().width
    await expect.poll(canvasWidth).toBe(1000)

    // Like the drag of a pane divider: a new width every 20 ms.
    const widthsDuringResize: number[] = []
    for (let width = 990; width >= 840; width -= 10) {
      wrapper.style.width = `${width}px`
      await nextFrames(2)
      await vi.advanceTimersByTimeAsync(20)
      widthsDuringResize.push(canvasWidth())
    }
    expect(new Set(widthsDuringResize)).toEqual(new Set([1000]))
    await vi.advanceTimersByTimeAsync(150)
    await expect.poll(canvasWidth).toBe(840)
  } finally {
    vi.useRealTimers()
  }
})
