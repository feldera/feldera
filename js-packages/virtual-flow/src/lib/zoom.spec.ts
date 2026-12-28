import { describe, expect, it } from 'vitest'
import type { GraphLayout, LayoutNode } from './types.js'
import { computeMinZoom, wheelZoomFactor } from './zoom.js'

/** A layout of `count` nodes in one row, with the given size. Bounds are set apart, to test the fit limit. */
function rowLayout(count: number, width: number, height: number, bounds = { width: 100, height: 100 }): GraphLayout {
  const nodes: LayoutNode[] = Array.from({ length: count }, (_, i) => ({ id: 'n' + i, x: i * width, y: 0, width, height }))
  return { nodes, edges: [], bounds: { x: 0, y: 0, ...bounds } }
}

describe('computeMinZoom', () => {
  it('gives 1 for an empty layout', () => {
    expect(computeMinZoom(rowLayout(0, 10, 10), 1000, 1000, 30)).toBe(1)
  })

  it.each([
    [0, 700],
    [1000, 0],
    [-5, 700],
    [1000, -5]
  ])('gives 1 for a container of size %i x %i', (width, height) => {
    expect(computeMinZoom(rowLayout(3, 100, 40), width, height, 30)).toBe(1)
  })

  it('gives the zoom at which the target count of median cells fills the viewport', () => {
    // Cell = (176 + 24) x (76 + 24) = 20000. 10 cells in 1000 x 1000: zoom = sqrt(1e6 / (10 * 20000)) = 2.236, so 1.
    // 500 cells: sqrt(1e6 / 1e7) = 0.316.
    const layout = rowLayout(3, 176, 76, { width: 10, height: 10 })
    expect(computeMinZoom(layout, 1000, 1000, 500)).toBeCloseTo(Math.sqrt(0.1), 9)
    expect(computeMinZoom(layout, 1000, 1000, 10)).toBe(1)
  })

  it('uses the median cell, not the mean', () => {
    // Cells of 100 x 100 and one huge cell. The median ignores the huge cell.
    const layout = rowLayout(3, 76, 76, { width: 10, height: 10 })
    layout.nodes[1] = { ...layout.nodes[1], width: 9976, height: 9976 }
    expect(computeMinZoom(layout, 1000, 1000, 400)).toBeCloseTo(Math.sqrt(1e6 / (400 * 1e4)), 9)
  })

  it('takes the upper median for an even node count', () => {
    // Cells 100^2 and 200^2: index floor(2 / 2) = 1 is 200^2.
    const layout = rowLayout(2, 76, 76, { width: 10, height: 10 })
    layout.nodes[1] = { ...layout.nodes[1], width: 176, height: 176 }
    expect(computeMinZoom(layout, 1000, 1000, 100)).toBeCloseTo(Math.sqrt(1e6 / (100 * 4e4)), 9)
  })

  it('is at most the zoom that fits the whole layout, with padding', () => {
    // Fit: min((1000 - 48) / 2000, (1000 - 48) / 100) = 0.476.
    const layout = rowLayout(3, 76, 76, { width: 2000, height: 100 })
    expect(computeMinZoom(layout, 1000, 1000, 1)).toBeCloseTo(952 / 2000, 9)
  })

  it('is at least 0.02', () => {
    const layout = rowLayout(3, 76, 76, { width: 1e7, height: 1e7 })
    expect(computeMinZoom(layout, 1000, 1000, 30)).toBe(0.02)
  })

  it('takes a layout of zero bounds as 1 px', () => {
    const layout = rowLayout(1, 0, 0, { width: 0, height: 0 })
    expect(computeMinZoom(layout, 1000, 1000, 1e4)).toBeCloseTo(Math.sqrt(1e6 / (1e4 * 576)), 9)
  })

  it('gives 0.02, not NaN, when the viewport is just the padding and the layout has zero bounds', () => {
    const layout = rowLayout(1, 0, 0, { width: 0, height: 0 })
    expect(computeMinZoom(layout, 48, 1000, 30)).toBe(0.02)
  })
})

describe('wheelZoomFactor', () => {
  const event = (deltaY: number, deltaMode = 0, ctrlKey = false) => ({ deltaY, deltaMode, ctrlKey })

  it('gives 1 for no delta', () => {
    expect(wheelZoomFactor(event(0))).toBe(1)
    expect(wheelZoomFactor(event(0, 0, true))).toBe(1)
  })

  it('zooms in on a negative delta and out by the same factor on the opposite delta', () => {
    expect(wheelZoomFactor(event(-100))).toBeGreaterThan(1)
    expect(wheelZoomFactor(event(-100)) * wheelZoomFactor(event(100))).toBeCloseTo(1, 12)
  })

  it('gives 2^0.4 for a wheel notch of 100 px', () => {
    expect(wheelZoomFactor(event(-100))).toBeCloseTo(2 ** 0.4, 12)
  })

  it('counts a line as 33 px', () => {
    expect(wheelZoomFactor(event(-3, 1))).toBeCloseTo(wheelZoomFactor(event(-99)), 12)
  })

  it('takes a page delta as pixels', () => {
    expect(wheelZoomFactor(event(-1, 2))).toBeCloseTo(wheelZoomFactor(event(-1)), 12)
  })

  it('uses the pinch speed with ctrl', () => {
    expect(wheelZoomFactor(event(-10, 0, true))).toBeCloseTo(2 ** 0.3, 12)
  })

  it('limits a pinch delta to 17 in each direction', () => {
    expect(wheelZoomFactor(event(-1000, 0, true))).toBeCloseTo(2 ** (17 * 0.03), 12)
    expect(wheelZoomFactor(event(1000, 0, true))).toBeCloseTo(2 ** (-17 * 0.03), 12)
  })

  it('does not limit a wheel delta without ctrl', () => {
    expect(wheelZoomFactor(event(-1000))).toBeCloseTo(2 ** 4, 12)
  })
})
