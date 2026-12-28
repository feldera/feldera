import { afterEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'
import { buildEdgeCurves } from '../lib/edges/edgeCurves'
import { EdgeRenderer, type EdgeDrawer, type EdgeViewport } from '../lib/edges/edgeRenderer'
import { Canvas2dEdgeRenderer } from '../lib/edges/edgeRenderer2d'
import { createEdgeStyleResolver, DEFAULT_EDGE_WIDTH, type EdgeStyle } from '../lib/edges/edgeStyle'
import { createTextMeasurer } from '../lib/measureText'
import type { GraphLayout, LayoutEdge, LayoutNode } from '../lib/types'
import { boundsOf, edgeCanvasOf, edgePixelAt, link, nextFrame, renderedNodeIds, wheel } from './flowTestUtils'
import VirtualFlowHarness from './VirtualFlowHarness.svelte'

const [WIDTH, HEIGHT] = [200, 40]
const RED: EdgeStyle['color'] = [1, 0, 0, 1]

const edge = (points: number[], isBackEdge = false): LayoutEdge => ({ id: 'e', source: 'a', target: 'b', points, isBackEdge })

/** Draws `edges` with one renderer on a new WIDTH x HEIGHT canvas, and returns the RGBA of row `y`. */
function drawRow(
  kind: 'webgl' | '2d',
  edges: LayoutEdge[],
  styles: EdgeStyle[],
  y: number,
  viewport: EdgeViewport = { x: 0, y: 0, zoom: 1 },
  styleIndices = edges.map(() => 0)
) {
  const canvas = document.createElement('canvas')
  canvas.width = WIDTH
  canvas.height = HEIGHT
  let renderer: EdgeDrawer
  if (kind === 'webgl') {
    const gl = canvas.getContext('webgl2', { premultipliedAlpha: true, preserveDrawingBuffer: true, antialias: false })
    expect(gl, 'WebGL2 in the test browser').not.toBeNull()
    renderer = new EdgeRenderer(gl!)
  } else {
    renderer = new Canvas2dEdgeRenderer(canvas.getContext('2d')!)
  }
  renderer.setStyles(styles)
  renderer.setCurves(buildEdgeCurves(edges, styleIndices, edges.length))
  renderer.draw(viewport, WIDTH, HEIGHT, 1)
  return { renderer, canvas, row: () => readRow(canvas, y) }
}

/** RGBA quadruples of one canvas row, x from 0 to WIDTH - 1. */
function readRow(canvas: HTMLCanvasElement, y: number): number[][] {
  const copy = document.createElement('canvas')
  copy.width = WIDTH
  copy.height = HEIGHT
  const context = copy.getContext('2d')!
  context.drawImage(canvas, 0, 0)
  const data = context.getImageData(0, y, WIDTH, 1).data
  return Array.from({ length: WIDTH }, (_, x) => Array.from(data.subarray(4 * x, 4 * x + 4)))
}

const style = (width: number, isDashed = false, color = RED): EdgeStyle => ({ color, width, isDashed })
// Pixel x covers [x, x + 1), so a line at y = 20.5 is the middle of row 20.
const horizontal = (isBackEdge = false) => edge([10, 20.5, 190, 20.5], isBackEdge)
const alphas = (row: number[][], from = 20, to = 180) => row.slice(from, to).map((rgba) => rgba[3])

describe.each(['webgl', '2d'] as const)('edge renderer: %s', (kind) => {
  it('draws a solid edge on every pixel of its line, in its color', () => {
    const row = drawRow(kind, [horizontal()], [style(2)], 20).row()
    expect(alphas(row).every((a) => a > 200)).toBe(true)
    expect(row[100].slice(0, 3)).toEqual([255, 0, 0])
    // Not outside the ends.
    expect(row[2][3]).toBe(0)
    expect(row[198][3]).toBe(0)
  })

  it('draws a dashed edge with gaps of about 4 in each 10 flow units', () => {
    const row = drawRow(kind, [horizontal()], [style(2, true)], 20).row()
    const off = alphas(row).filter((a) => a === 0).length / alphas(row).length
    expect(off).toBeGreaterThan(0.25)
    expect(off).toBeLessThan(0.55)
  })

  it('fades an edge thinner than one device pixel instead of drawing it thinner', () => {
    const solid = alphas(drawRow(kind, [horizontal()], [style(1)], 20).row())
    const thin = alphas(drawRow(kind, [horizontal()], [style(0.2)], 20).row())
    const mean = (values: number[]) => values.reduce((a, b) => a + b, 0) / values.length
    expect(thin.every((a) => a > 0)).toBe(true)
    expect(mean(thin)).toBeLessThan(mean(solid) * 0.5)
  })

  it('moves and scales the edges with the viewport', () => {
    // At zoom 2 and y + 5: the line at flow y 7.75 is at 2 * 7.75 + 5 = 20.5.
    const { row } = drawRow(kind, [edge([5, 7.75, 95, 7.75])], [style(1)], 20, { x: 0, y: 5, zoom: 2 })
    expect(alphas(row()).every((a) => a > 0)).toBe(true)
    expect(row()[192][3]).toBe(0)
  })

  it('draws the curve between two points at different heights inside their box', () => {
    const { canvas } = drawRow(kind, [edge([20, 5, 180, 35])], [style(1)], 0)
    // The curve leaves and enters horizontally: near the start it is still near y = 5.
    expect(readRow(canvas, 5)[22][3]).toBeGreaterThan(0)
    expect(readRow(canvas, 34)[178][3]).toBeGreaterThan(0)
    // The middle is at the middle height.
    const middleColumn = Array.from({ length: HEIGHT }, (_, y) => readRow(canvas, y)[100][3])
    const drawnRows = middleColumn.flatMap((a, y) => (a > 0 ? [y] : []))
    expect(drawnRows.length).toBeGreaterThan(0)
    expect(Math.abs(drawnRows[Math.floor(drawnRows.length / 2)] - 20)).toBeLessThanOrEqual(2)
  })

  it('clears the canvas when it draws no curves', () => {
    const { renderer, row } = drawRow(kind, [horizontal()], [style(2)], 20)
    expect(alphas(row()).some((a) => a > 0)).toBe(true)
    renderer.setCurves(buildEdgeCurves([], [], 0))
    renderer.draw({ x: 0, y: 0, zoom: 1 }, WIDTH, HEIGHT, 1)
    expect(alphas(row()).every((a) => a === 0)).toBe(true)
  })

  it('draws nothing for an edge whose style is not in the table', () => {
    const row = drawRow(kind, [horizontal()], [style(2)], 20, undefined, [5]).row()
    expect(alphas(row).every((a) => a === 0)).toBe(true)
  })
})

describe('createEdgeStyleResolver', () => {
  const styleSheet = document.createElement('style')
  styleSheet.textContent = `
    .vf-test-red { color: rgb(255, 0, 0); }
    .vf-test-oklch { color: oklch(0.7 0.2 140 / 0.5); }
    .vf-test-wide { --vf-edge-width: 4; }
    .vf-test-bad-width { --vf-edge-width: wide; }
    .vf-test-zero-width { --vf-edge-width: 0; }
    .vf-test-dashed { --vf-edge-dashed: 1; }
    .vf-test-not-dashed { --vf-edge-dashed: 0; }
  `
  document.head.append(styleSheet)

  const withResolver = (test: (resolver: ReturnType<typeof createEdgeStyleResolver>, parent: HTMLElement) => void) => {
    const parent = document.createElement('div')
    document.body.append(parent)
    const resolver = createEdgeStyleResolver(parent)
    try {
      test(resolver, parent)
    } finally {
      resolver.dispose()
      parent.remove()
    }
  }

  it('resolves the color and the width of the classes', () => {
    withResolver((resolver) => {
      expect(resolver.resolve('vf-test-red vf-test-wide', false)).toEqual({ color: [1, 0, 0, 1], width: 4, isDashed: false })
    })
  })

  it('converts any CSS color syntax to RGBA', () => {
    withResolver((resolver) => {
      const { color } = resolver.resolve('vf-test-oklch', false)
      expect(color[1]).toBeGreaterThan(color[0])
      expect(color[3]).toBeCloseTo(0.5, 1)
    })
  })

  it('uses the default width when the classes set no width or an invalid one', () => {
    withResolver((resolver) => {
      expect(resolver.resolve('', false).width).toBe(DEFAULT_EDGE_WIDTH)
      expect(resolver.resolve('vf-test-bad-width', false).width).toBe(DEFAULT_EDGE_WIDTH)
    })
  })

  it('keeps a width of 0', () => {
    withResolver((resolver) => {
      expect(resolver.resolve('vf-test-zero-width', false).width).toBe(0)
    })
  })

  it('dashes the back edges', () => {
    withResolver((resolver) => {
      expect(resolver.resolve('', true).isDashed).toBe(true)
    })
  })

  it('dashes an edge whose classes set --vf-edge-dashed to 1, and no other', () => {
    withResolver((resolver) => {
      expect(resolver.resolve('vf-test-dashed', false).isDashed).toBe(true)
      expect(resolver.resolve('vf-test-not-dashed', false).isDashed).toBe(false)
      expect(resolver.resolve('vf-test-not-dashed', true).isDashed).toBe(true)
    })
  })

  it('removes its probe element on dispose', () => {
    const parent = document.createElement('div')
    const resolver = createEdgeStyleResolver(parent)
    expect(parent.childElementCount).toBe(1)
    resolver.dispose()
    expect(parent.childElementCount).toBe(0)
  })
})

describe('createTextMeasurer', () => {
  it('gives wider results for longer text, and 0 for no text', async () => {
    const measurer = await createTextMeasurer('12px sans-serif')
    expect(measurer.measure('')).toBe(0)
    expect(measurer.measure('ab')).toBeGreaterThan(measurer.measure('a'))
  })

  it('measures each string once', async () => {
    const measurer = await createTextMeasurer('12px sans-serif')
    const spy = vi.spyOn(CanvasRenderingContext2D.prototype, 'measureText')
    const first = measurer.measure('cached')
    expect(measurer.measure('cached')).toBe(first)
    expect(spy).toHaveBeenCalledTimes(1)
    spy.mockRestore()
  })

  it('uses the font size', async () => {
    const small = await createTextMeasurer('10px sans-serif')
    const large = await createTextMeasurer('20px sans-serif')
    expect(large.measure('text')).toBeCloseTo(2 * small.measure('text'), 0)
  })
})

describe('edge layer', () => {
  afterEach(() => vi.restoreAllMocks())

  // Two nodes far apart, joined by one horizontal edge at y = 20.
  const pair = (): GraphLayout => {
    const nodes: LayoutNode[] = [
      { id: 'left', x: 0, y: 0, width: 100, height: 40 },
      { id: 'right', x: 500, y: 0, width: 100, height: 40 }
    ]
    return { nodes, edges: [link('e', nodes[0], nodes[1])], bounds: boundsOf(nodes) }
  }

  it('draws with Canvas 2D when the browser has no WebGL2', async () => {
    const getContext = HTMLCanvasElement.prototype.getContext
    vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockImplementation(function (this: HTMLCanvasElement, id: string, options?: unknown) {
      return id === 'webgl2' ? null : getContext.call(this, id, options)
    } as typeof getContext)
    const { container } = render(VirtualFlowHarness, { layout: pair() })
    await expect.poll(() => renderedNodeIds(container).length).toBe(2)
    await expect.poll(() => edgePixelAt(container, 300, 20)[3]).toBeGreaterThan(0)
    expect(edgePixelAt(container, 300, 35)[3]).toBe(0)
  })

  it('draws again after the WebGL context is lost and restored', async () => {
    const { container } = render(VirtualFlowHarness, { layout: pair() })
    await expect.poll(() => edgePixelAt(container, 300, 20)[3]).toBeGreaterThan(0)
    const canvas = edgeCanvasOf(container)
    const loseContext = canvas.getContext('webgl2')!.getExtension('WEBGL_lose_context')!
    expect(loseContext).not.toBeNull()

    const lost = new Promise((resolve) => canvas.addEventListener('webglcontextlost', resolve, { once: true }))
    loseContext.loseContext()
    await lost
    // A pan while the context is lost draws nothing and does not throw.
    wheel(container, { deltaY: 10 })
    await nextFrame()

    const restored = new Promise((resolve) => canvas.addEventListener('webglcontextrestored', resolve, { once: true }))
    loseContext.restoreContext()
    await restored
    await expect.poll(() => edgePixelAt(container, 300, 20)[3]).toBeGreaterThan(0)
  })

  it('resolves the edge classes again when the page theme changes', async () => {
    const styleSheet = document.createElement('style')
    styleSheet.textContent = '.vf-test-theme .vf-test-edge { --vf-edge-width: 4; }'
    document.head.append(styleSheet)
    try {
      const { container } = render(VirtualFlowHarness, { layout: pair(), getEdgeClass: () => 'vf-test-edge' })
      const canvas = edgeCanvasOf(container)
      await expect.poll(() => canvas.dataset.edgeWidths).toBe('1.5')
      document.documentElement.classList.add('vf-test-theme')
      await expect.poll(() => canvas.dataset.edgeWidths).toBe('4')
      document.documentElement.classList.remove('vf-test-theme')
      await expect.poll(() => canvas.dataset.edgeWidths).toBe('1.5')
    } finally {
      document.documentElement.classList.remove('vf-test-theme')
      styleSheet.remove()
    }
  })

  it('resolves at most 32 styles, and draws the other edges with the last one', async () => {
    const nodes: LayoutNode[] = Array.from({ length: 41 }, (_, i) => ({ id: 'n' + i, x: i * 150, y: 0, width: 100, height: 40 }))
    const edges = nodes.slice(1).map((node, i) => link('e' + i, nodes[i], node))
    const styleSheet = document.createElement('style')
    styleSheet.textContent = edges.map((_, i) => `.vf-test-w${i} { --vf-edge-width: ${i + 1}; }`).join('\n')
    document.head.append(styleSheet)
    try {
      const { container } = render(VirtualFlowHarness, {
        layout: { nodes, edges, bounds: boundsOf(nodes) },
        getEdgeClass: (e) => 'vf-test-w' + e.id.slice(1)
      })
      const canvas = edgeCanvasOf(container)
      await expect.poll(() => canvas.dataset.edgeCount).toBe('40')
      expect(canvas.dataset.edgeWidths).toBe(Array.from({ length: 32 }, (_, i) => i + 1).join(' '))
    } finally {
      styleSheet.remove()
    }
  })

  it('draws the raised edges on top of the others', async () => {
    // A red edge down and a blue edge up cross at (300, 100).
    const nodes: LayoutNode[] = [
      { id: 'a', x: 0, y: 0, width: 100, height: 40 },
      { id: 'b', x: 500, y: 160, width: 100, height: 40 },
      { id: 'c', x: 0, y: 160, width: 100, height: 40 },
      { id: 'd', x: 500, y: 0, width: 100, height: 40 }
    ]
    const edges = [link('blue', nodes[2], nodes[3]), link('red', nodes[0], nodes[1])]
    const styleSheet = document.createElement('style')
    styleSheet.textContent = '.vf-test-blue { color: rgb(0, 0, 255); --vf-edge-width: 8; } .vf-test-red { color: rgb(255, 0, 0); --vf-edge-width: 8; }'
    document.head.append(styleSheet)
    let raised = ''
    try {
      const props = {
        layout: { nodes, edges, bounds: boundsOf(nodes) },
        getEdgeClass: (e: LayoutEdge) => 'vf-test-' + e.id,
        isEdgeRaised: (e: LayoutEdge) => e.id === raised
      }
      const first = render(VirtualFlowHarness, props)
      // Without a raised edge, the input order holds: red is drawn last, on top.
      await expect.poll(() => edgePixelAt(first.container, 300, 100).slice(0, 3)).toEqual([255, 0, 0])
      first.unmount()

      raised = 'blue'
      const second = render(VirtualFlowHarness, props)
      await expect.poll(() => edgePixelAt(second.container, 300, 100).slice(0, 3)).toEqual([0, 0, 255])
    } finally {
      styleSheet.remove()
    }
  })
})
