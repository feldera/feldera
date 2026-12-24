import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'
import type { GraphLayout, LayoutNode } from '../lib/types'
import type { VirtualFlowController } from '../lib/VirtualFlow.svelte'
import { computeMinZoom } from '../lib/zoom'
import {
  boundsOf,
  edgeCanvasOf,
  gridLayout,
  grow,
  nextFrames,
  nodeIdsTouching,
  renderedNodeIds,
  viewportOf,
  visibleRectOf,
  wheel
} from './flowTestUtils'
import VirtualFlowHarness from './VirtualFlowHarness.svelte'

type HarnessProps = Parameters<typeof render<typeof VirtualFlowHarness>>[1] & {}

/** Renders the harness. `controller()` and `setLayout()` give the values that the component binds. */
function renderFlow(props: Omit<HarnessProps, 'controller' | 'setLayout'>) {
  let controller: VirtualFlowController | undefined
  let setLayout: ((layout: GraphLayout) => void) | undefined
  const result = render(VirtualFlowHarness, {
    ...props,
    get controller() {
      return controller
    },
    set controller(value) {
      controller = value
    },
    get setLayout() {
      return setLayout
    },
    set setLayout(value) {
      setLayout = value
    }
  } as HarnessProps)
  return { ...result, controller: () => controller!, setLayout: (layout: GraphLayout) => setLayout!(layout) }
}

/** Waits until the viewport transform stops changing. */
async function viewportSettled(container: HTMLElement) {
  let last = ''
  await expect
    .poll(() => {
      const now = JSON.stringify(viewportOf(container))
      const isSame = now === last
      last = now
      return isSame
    })
    .toBe(true)
}

/** Screen position of a node relative to the flow element, from the viewport. */
function screenPositionOf(container: HTMLElement, node: LayoutNode) {
  const { x, y, zoom } = viewportOf(container)
  return { x: node.x * zoom + x, y: node.y * zoom + y }
}

const sorted = (ids: string[]) => [...ids].sort()

describe('visible nodes', () => {
  it.each([0, 0.5, 1])('renders exactly the nodes that touch the viewport grown by an overscan of %f', async (overscan) => {
    const layout = gridLayout(40)
    const { container } = renderFlow({ layout, overscan })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    const expected = nodeIdsTouching(layout, grow(visibleRectOf(container, 1000, 700), overscan))
    expect(sorted(renderedNodeIds(container))).toEqual(sorted(expected))
  })

  it('queries the nodes again when a zoom in makes the covered area much larger than needed', async () => {
    const layout = gridLayout(60)
    const { container } = renderFlow({ layout })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    // Out to about zoom 0.33, then in to 1.5: the area at 1.5 is 4.5 times smaller on each side.
    wheel(container, { deltaY: 400 })
    await expect.poll(() => viewportOf(container).zoom).toBeLessThan(0.35)
    const zoomedOutCount = renderedNodeIds(container).length
    wheel(container, { deltaY: -600 })
    await expect.poll(() => viewportOf(container).zoom).toBe(1.5)
    const expected = nodeIdsTouching(layout, grow(visibleRectOf(container, 1000, 700), 0.5))
    await expect.poll(() => sorted(renderedNodeIds(container))).toEqual(sorted(expected))
    expect(expected.length).toBeLessThan(zoomedOutCount)
  })

  it('keeps the nodes when a small pan stays inside the covered area', async () => {
    const layout = gridLayout(40)
    const { container, controller } = renderFlow({ layout })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    const before = renderedNodeIds(container)
    const middle = layout.nodes[20 * 40 + 20]
    await controller().focusRect(middle, { durationMs: 0 })
    await controller().focusRect({ ...middle, x: middle.x + 50 }, { durationMs: 0 })
    const afterFirstMove = renderedNodeIds(container)
    expect(afterFirstMove).not.toEqual(before)
    await controller().focusRect({ ...middle, x: middle.x + 100 }, { durationMs: 0 })
    expect(renderedNodeIds(container)).toEqual(afterFirstMove)
  })

  it('renders the nodes at a zoom equal to the node zoom', async () => {
    const { container } = renderFlow({ layout: gridLayout(40), minNodeZoom: 1 })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    expect(viewportOf(container).zoom).toBe(1)
  })

  it('renders the nodes again after a zoom below the node zoom and back', async () => {
    const { container } = renderFlow({ layout: gridLayout(40), minNodeZoom: 0.9 })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    wheel(container, { deltaY: 100 })
    await expect.poll(() => renderedNodeIds(container)).toEqual([])
    wheel(container, { deltaY: -100 })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
  })

  it('calls getNodeData once per node of a layout, and again for a new layout', async () => {
    const layout = gridLayout(40)
    const getNodeData = vi.fn((node: LayoutNode) => ({ label: node.id }))
    const { container, controller, setLayout } = renderFlow({ layout, getNodeData })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    // Away and back: the nodes near the start are shown twice.
    await controller().focusNode('n20_20', { durationMs: 0 })
    await controller().focusNode('n0_0', { durationMs: 0 })
    await expect.poll(() => renderedNodeIds(container)).toContain('n0_0')
    const ids = getNodeData.mock.calls.map(([node]) => node.id)
    expect(ids.length).toBe(new Set(ids).size)

    getNodeData.mockClear()
    setLayout(gridLayout(40))
    await expect.poll(() => getNodeData.mock.calls.map(([node]) => node.id)).toContain('n0_0')
  })
})

describe('controller', () => {
  it('centers a node with focusNode and keeps a zoom above the focus zoom', async () => {
    const layout = gridLayout(40)
    const { container, controller } = renderFlow({ layout })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    const target = layout.nodes[10 * 40 + 30]
    await controller().focusNode(target.id, { durationMs: 0 })
    const { x, y } = screenPositionOf(container, target)
    expect(viewportOf(container).zoom).toBe(1)
    expect(x + target.width / 2).toBeCloseTo(500, 0)
    expect(y + target.height / 2).toBeCloseTo(350, 0)
    await expect.poll(() => renderedNodeIds(container)).toContain(target.id)
  })

  it('zooms in to the focus zoom when the view is further out', async () => {
    const { container, controller } = renderFlow({ layout: gridLayout(40) })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    wheel(container, { deltaY: 300 })
    await expect.poll(() => viewportOf(container).zoom).toBeLessThan(0.5)
    await controller().focusNode('n5_5', { durationMs: 0 })
    expect(viewportOf(container).zoom).toBeCloseTo(0.8, 6)
    await controller().focusNode('n6_6', { durationMs: 0, minZoom: 0.3 })
    expect(viewportOf(container).zoom).toBeCloseTo(0.8, 6)
  })

  it('limits the focus zoom to maxZoom', async () => {
    const { container, controller } = renderFlow({ layout: gridLayout(40), maxZoom: 1.2 })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    await controller().focusRect({ x: 0, y: 0, width: 10, height: 10 }, { durationMs: 0, minZoom: 5 })
    expect(viewportOf(container).zoom).toBeCloseTo(1.2, 6)
  })

  it('does nothing for focusNode with an unknown id', async () => {
    const { container, controller } = renderFlow({ layout: gridLayout(40) })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    const before = viewportOf(container)
    await controller().focusNode('missing', { durationMs: 0 })
    expect(viewportOf(container)).toEqual(before)
  })

  it('moves the view over the given duration', async () => {
    const { container, controller } = renderFlow({ layout: gridLayout(40) })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    const start = performance.now()
    await controller().focusNode('n20_20', { durationMs: 200 })
    expect(performance.now() - start).toBeGreaterThanOrEqual(150)
  })
})

describe('initial view', () => {
  // Two nodes in a 400 x 140 area: it fits in the 1000 x 700 container at zoom 1.
  const smallLayout = (): GraphLayout => {
    const nodes = [
      { id: 'a', x: 100, y: 50, width: 100, height: 40 },
      { id: 'b', x: 400, y: 150, width: 100, height: 40 }
    ]
    return { nodes, edges: [], bounds: boundsOf(nodes) }
  }

  it('centers a small layout at zoom 1 by default', async () => {
    const { container } = renderFlow({ layout: smallLayout() })
    await expect.poll(() => renderedNodeIds(container).length).toBe(2)
    const { x, y, zoom } = viewportOf(container)
    expect(zoom).toBe(1)
    // The center of the bounds (300, 120) is at the center of the container.
    expect(300 + x).toBeCloseTo(500, 6)
    expect(120 + y).toBeCloseTo(350, 6)
  })

  it("fits a small layout up to maxZoom with 'fit'", async () => {
    const { container } = renderFlow({ layout: smallLayout(), initialView: 'fit' })
    await expect.poll(() => renderedNodeIds(container).length).toBe(2)
    expect(viewportOf(container).zoom).toBe(1.5)
  })

  it("fits a large layout with 'fit', at the zoom that shows all of it", async () => {
    const layout = gridLayout(100)
    const { container } = renderFlow({ layout, initialView: 'fit' })
    await expect.poll(() => edgeCanvasOf(container).dataset.edgeCount).toBe(String(layout.edges.length))
    const fitZoom = Math.min(952 / layout.bounds.width, 652 / layout.bounds.height)
    expect(viewportOf(container).zoom).toBeCloseTo(fitZoom, 6)
    // Below the node zoom.
    expect(renderedNodeIds(container)).toEqual([])
  })

  it("puts the node nearest to the top-left corner of the bounds at 24 px with 'top-left'", async () => {
    // The corner (0, 0) is empty. 'b' is nearer to it than 'a'.
    const nodes = [
      { id: 'a', x: 0, y: 500, width: 100, height: 40 },
      { id: 'b', x: 300, y: 0, width: 100, height: 40 }
    ]
    const { container } = renderFlow({ layout: { nodes, edges: [], bounds: boundsOf(nodes) }, initialView: 'top-left' })
    await expect.poll(() => renderedNodeIds(container).length).toBe(2)
    expect(viewportOf(container).zoom).toBe(1)
    expect(screenPositionOf(container, nodes[1])).toEqual({ x: 24, y: 24 })
  })

  it('renders an empty layout', async () => {
    const { container } = renderFlow({ layout: { nodes: [], edges: [], bounds: { x: 0, y: 0, width: 0, height: 0 } } })
    await expect.poll(() => edgeCanvasOf(container).dataset.edgeCount).toBe('0')
    expect(renderedNodeIds(container)).toEqual([])
    expect(viewportOf(container).zoom).toBe(1)
  })
})

describe('layout change', () => {
  // The grid, moved by (dx, dy), with an extra node so that the new layout differs.
  const shifted = (layout: GraphLayout, dx: number, dy: number): GraphLayout => {
    const nodes = layout.nodes.map((n) => ({ ...n, x: n.x + dx, y: n.y + dy }))
    nodes.push({ id: 'extra', x: 0, y: 0, width: 10, height: 10 })
    return { nodes, edges: [], bounds: boundsOf(nodes) }
  }

  it('keeps the anchor node at the same place on screen', async () => {
    const layout = gridLayout(40)
    let anchor: string | null = 'n12_12'
    const { container, controller, setLayout } = renderFlow({ layout, getAnchorNodeId: () => anchor })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    // A zoom other than 1, so that the move is scaled.
    await controller().focusNode('n12_12', { durationMs: 0, minZoom: 1.3 })
    const before = screenPositionOf(container, layout.nodes[12 * 40 + 12])
    const zoomBefore = viewportOf(container).zoom
    expect(zoomBefore).toBeCloseTo(1.3, 6)

    const next = shifted(layout, 3000, -700)
    setLayout(next)
    await expect.poll(() => screenPositionOf(container, next.nodes[12 * 40 + 12]).x).toBeCloseTo(before.x, 3)
    expect(screenPositionOf(container, next.nodes[12 * 40 + 12]).y).toBeCloseTo(before.y, 3)
    expect(viewportOf(container).zoom).toBe(zoomBefore)
    await expect.poll(() => renderedNodeIds(container)).toContain('n12_12')
    anchor = null
  })

  it('applies the initial view when the anchor node is not in the new layout', async () => {
    const layout = gridLayout(40)
    const { container, controller, setLayout } = renderFlow({ layout, getAnchorNodeId: () => 'n12_12' })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    await controller().focusNode('n12_12', { durationMs: 0 })
    const next = gridLayout(5)
    setLayout(next)
    await expect.poll(() => screenPositionOf(container, next.nodes[0])).toEqual({ x: 24, y: 24 })
  })

  it('applies the initial view when there is no anchor', async () => {
    const layout = gridLayout(40)
    const { container, controller, setLayout } = renderFlow({ layout })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    await controller().focusNode('n12_12', { durationMs: 0 })
    const next = shifted(layout, 500, 500)
    setLayout(next)
    // 'extra' at (0, 0) is the node nearest to the corner of the new bounds.
    await expect.poll(() => screenPositionOf(container, next.nodes[next.nodes.length - 1])).toEqual({ x: 24, y: 24 })
  })
})

describe('min zoom', () => {
  it('stops a zoom out at the zoom from targetVisibleNodes', async () => {
    const layout = gridLayout(10)
    const { container } = renderFlow({ layout, targetVisibleNodes: 300 })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    const minZoom = computeMinZoom(layout, 1000, 700, 300)
    // The fit limit is larger, so the target count sets the limit.
    expect(minZoom).toBeLessThan(Math.min(952 / layout.bounds.width, 652 / layout.bounds.height))
    for (let i = 0; i < 5; i++) wheel(container, { deltaY: 500 })
    await expect.poll(() => viewportOf(container).zoom).toBeCloseTo(minZoom, 6)
  })

  it('zooms in around the center when a new min zoom is above the current zoom', async () => {
    const layout = gridLayout(10)
    const { container, rerender } = renderFlow({ layout, targetVisibleNodes: 300 })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    for (let i = 0; i < 5; i++) wheel(container, { deltaY: 500 })
    await viewportSettled(container)
    const centerBefore = visibleRectOf(container, 1000, 700)
    await rerender({ targetVisibleNodes: 10 })
    const minZoom = computeMinZoom(layout, 1000, 700, 10)
    await expect.poll(() => viewportOf(container).zoom).toBeCloseTo(minZoom, 6)
    const centerAfter = visibleRectOf(container, 1000, 700)
    expect(centerAfter.x + centerAfter.width / 2).toBeCloseTo(centerBefore.x + centerBefore.width / 2, 3)
    expect(centerAfter.y + centerAfter.height / 2).toBeCloseTo(centerBefore.y + centerBefore.height / 2, 3)
  })
})

describe('container size', () => {
  // Only the settle timer is fake, so a test moves its clock and a busy machine cannot.
  // `expect.poll` keeps its own real timers. Resize observers and frames stay real.
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
  })
  afterEach(() => {
    vi.useRealTimers()
  })
  const RESIZE_SETTLE_MS = 150
  const canvasCssWidth = (container: HTMLElement) => edgeCanvasOf(container).getBoundingClientRect().width
  const wrapperOf = (container: HTMLElement) => container.querySelector<HTMLElement>('.vf-container')!.parentElement!

  it('uses the first size at once', async () => {
    const { container } = renderFlow({ layout: gridLayout(10) })
    await expect.poll(() => canvasCssWidth(container)).toBe(1000)
  })

  it('uses the first nonzero size at once after a size of zero', async () => {
    const { container } = renderFlow({ layout: gridLayout(10), width: 0, height: 0 })
    await nextFrames(3)
    expect(renderedNodeIds(container)).toEqual([])
    wrapperOf(container).style.width = '800px'
    wrapperOf(container).style.height = '600px'
    await expect.poll(() => canvasCssWidth(container)).toBe(800)
    await expect.poll(() => renderedNodeIds(container)).toContain('n0_0')
  })

  it('uses the first nonzero height at once after a height of zero, and then shows the layout', async () => {
    const { container } = renderFlow({ layout: gridLayout(10), height: 0 })
    await nextFrames(3)
    expect(renderedNodeIds(container)).toEqual([])
    wrapperOf(container).style.height = '700px'
    await expect.poll(() => edgeCanvasOf(container).getBoundingClientRect().height).toBe(700)
    await expect.poll(() => renderedNodeIds(container)).toContain('n0_0')
    // The initial view is applied for the real size: zoom 1, first node at 24 px.
    expect(viewportOf(container)).toMatchObject({ x: 24, y: 24, zoom: 1 })
  })

  it('keeps the old size when the container returns to it before the size settles', async () => {
    const { container } = renderFlow({ layout: gridLayout(10) })
    await expect.poll(() => canvasCssWidth(container)).toBe(1000)
    wrapperOf(container).style.width = '600px'
    await nextFrames(2)
    await vi.advanceTimersByTimeAsync(RESIZE_SETTLE_MS / 3)
    wrapperOf(container).style.width = '1000px'
    await nextFrames(2)
    // Past the time when the timer of 600 px would fire, before the timer of 1000 px.
    await vi.advanceTimersByTimeAsync(RESIZE_SETTLE_MS * 0.8)
    await nextFrames(2)
    expect(canvasCssWidth(container)).toBe(1000)
    await vi.advanceTimersByTimeAsync(RESIZE_SETTLE_MS)
    await nextFrames(2)
    expect(canvasCssWidth(container)).toBe(1000)
  })

  it('shows more nodes after the container grows and the size settles', async () => {
    const layout = gridLayout(40)
    const { container } = renderFlow({ layout, overscan: 0 })
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
    const before = renderedNodeIds(container).length
    wrapperOf(container).style.width = '1600px'
    await nextFrames(2)
    expect(canvasCssWidth(container)).toBe(1000)
    await vi.advanceTimersByTimeAsync(RESIZE_SETTLE_MS)
    await expect.poll(() => canvasCssWidth(container)).toBe(1600)
    await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(before)
    expect(sorted(renderedNodeIds(container))).toEqual(sorted(nodeIdsTouching(layout, visibleRectOf(container, 1600, 700))))
  })
})

describe('viewport context', () => {
  it('gives a node component the zoom and the visible rectangle', async () => {
    const { default: ViewportProbeNode } = await import('./ViewportProbeNode.svelte')
    const { container } = renderFlow({ layout: gridLayout(10), nodeTypes: { probe: ViewportProbeNode }, getNodeType: () => 'probe' })
    await expect.poll(() => container.querySelector('.probe')).not.toBeNull()
    const probe = container.querySelector<HTMLElement>('.probe')!
    expect(Number(probe.dataset.zoom)).toBe(viewportOf(container).zoom)
    expect(JSON.parse(probe.dataset.visibleRect!)).toEqual(visibleRectOf(container, 1000, 700))

    wheel(container, { deltaY: 100 })
    await expect.poll(() => Number(probe.dataset.zoom)).toBeLessThan(1)
    // The transform has fewer digits than the zoom.
    expect(Number(probe.dataset.zoom)).toBeCloseTo(viewportOf(container).zoom, 5)
  })

  it('throws outside a VirtualFlow', async () => {
    const { default: ViewportProbeNode } = await import('./ViewportProbeNode.svelte')
    expect(() => render(ViewportProbeNode)).toThrow('must be called inside a VirtualFlow')
  })
})

it('calls onpaneclick on a click on the pane', async () => {
  const onpaneclick = vi.fn()
  const { container } = renderFlow({ layout: gridLayout(10), onpaneclick })
  await expect.poll(() => renderedNodeIds(container).length).toBeGreaterThan(0)
  const pane = container.querySelector<HTMLElement>('.svelte-flow__pane')!
  const box = pane.getBoundingClientRect()
  // Between two nodes: x = 212 is in the gap after the first column.
  const init = { bubbles: true, clientX: box.left + 24 + 212, clientY: box.top + 300 }
  pane.dispatchEvent(new PointerEvent('pointerdown', init))
  pane.dispatchEvent(new PointerEvent('pointerup', init))
  pane.dispatchEvent(new MouseEvent('click', init))
  await expect.poll(() => onpaneclick).toHaveBeenCalled()
})
