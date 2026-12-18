import { expect, it } from 'vitest'
import { render } from 'vitest-browser-svelte'
import type { VirtualFlowController } from '../lib/VirtualFlow.svelte'
import type { GraphLayout, LayoutEdge, LayoutNode } from '../lib/types'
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

it('renders only the nodes near the viewport and draws long edges', async () => {
  let controller: VirtualFlowController | undefined
  const { container } = render(VirtualFlowHarness, {
    layout: gridLayout(),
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

  const middle = gridLayout().nodes[(SIDE / 2) * SIDE + SIDE / 2]
  await controller!.focusRect(middle, { durationMs: 0 })

  await expect.poll(() => renderedNodeIds(container)).toContain(middle.id)
  const secondIds = renderedNodeIds(container)
  expect(secondIds.length).toBeLessThan(300)
  expect(secondIds).not.toContain('n0_0')
  // Both ends of the long edge are off screen.
  expect(secondIds).not.toContain(`n0_${SIDE / 2}`)
  expect(secondIds).not.toContain(`n${SIDE - 1}_${SIDE / 2}`)
  expect(container.querySelector('path[data-edge-id="long"]')).not.toBeNull()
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
