import { describe, expect, it, vi } from 'vitest'
import { createRandom, SEEDS } from '../../test/random.js'
import type { LayoutEdge } from '../types.js'
import { buildEdgeCurves, CURVE_FLOATS, type EdgeCurves } from './edgeCurves.js'
import { piecesFor } from './edgeRenderer.js'

const edge = (id: string, points: number[]): LayoutEdge => ({ id, source: 'a', target: 'b', points, isBackEdge: false })

/** Curve `i` in draw order, in absolute coordinates. */
function curveAt(curves: EdgeCurves, i: number) {
  const [x0, y0, x1, y1, distance, length, style] = curves.data.subarray(i * CURVE_FLOATS, (i + 1) * CURVE_FLOATS)
  const { x, y } = curves.origin
  return { x0: x0 + x, y0: y0 + y, x1: x1 + x, y1: y1 + y, distance, length, style }
}

describe('buildEdgeCurves', () => {
  it('gives no curves and no ranges for no edges', () => {
    const curves = buildEdgeCurves([], [], 0)
    expect(curves.count).toBe(0)
    expect(curves.data).toHaveLength(0)
    expect(curves.ranges).toEqual([])
    expect(curves.origin).toEqual({ x: 0, y: 0 })
  })

  it('gives no curve for an edge with fewer than two points', () => {
    const curves = buildEdgeCurves([edge('a', [1, 2]), edge('b', [])], [0, 0], 2)
    expect(curves.count).toBe(0)
    expect(curves.ranges).toEqual([])
  })

  it('gives one curve per pair of consecutive points, relative to the first point', () => {
    const curves = buildEdgeCurves([edge('a', [100, 200, 300, 200, 400, 200])], [3], 1)
    expect(curves.count).toBe(2)
    expect(curves.origin).toEqual({ x: 100, y: 200 })
    expect(Array.from(curves.data.subarray(0, 4))).toEqual([0, 0, 200, 0])
    expect(curveAt(curves, 1)).toEqual({ x0: 300, y0: 200, x1: 400, y1: 200, distance: 200, length: 100, style: 3 })
  })

  it('measures a bent curve as longer than its chord and shorter than its two sides', () => {
    const curves = buildEdgeCurves([edge('a', [0, 0, 100, 100])], [0], 1)
    const { length } = curveAt(curves, 0)
    expect(length).toBeGreaterThan(Math.hypot(100, 100))
    expect(length).toBeLessThan(200)
  })

  it('keeps float32 precision far from the origin of the flow', () => {
    const curves = buildEdgeCurves([edge('a', [1e7, 1e7, 1e7 + 1.25, 1e7 + 0.5])], [0], 1)
    expect(Array.from(curves.data.subarray(0, 4))).toEqual([0, 0, 1.25, 0.5])
  })

  it('draws the raised edges after the others, each in its input order', () => {
    const edges = [0, 1, 2, 3].map((i) => edge('e' + i, [0, i, 10, i]))
    const curves = buildEdgeCurves(edges, [0, 0, 0, 0], 2)
    expect([0, 1, 2, 3].map((i) => curveAt(curves, i).y0)).toEqual([0, 1, 2, 3])
    expect(curves.ranges.map((r) => [r.first, r.count])).toEqual([[0, 2], [2, 2]])
  })

  it('puts a raised edge after a lower edge of a larger style', () => {
    const curves = buildEdgeCurves([edge('lower', [0, 0, 10, 0]), edge('raised', [0, 1, 10, 1])], [5, 0], 1)
    expect(curveAt(curves, 1).y0).toBe(1)
  })

  it('groups the curves by style and bend class, from the smallest bend class up', () => {
    // Bend = 3 |dx| + 6 |dy|. Class = 1 + floor(log4(bend)).
    const edges = [
      edge('bend300', [0, 0, 100, 0]), // class 5
      edge('bend16', [0, 0, 4, 0.6666667]), // class 3
      edge('bend60', [0, 0, 20, 0]), // class 3
      edge('bend64', [0, 0, 0, 10.6666667]), // class 4
      edge('otherStyle', [0, 0, 20, 0])
    ]
    const curves = buildEdgeCurves(edges, [0, 0, 0, 0, 1], edges.length)
    expect(curves.ranges.map(({ first, count, style }) => ({ first, count, style }))).toEqual([
      { first: 0, count: 2, style: 0 },
      { first: 2, count: 1, style: 0 },
      { first: 3, count: 1, style: 0 },
      { first: 4, count: 1, style: 1 }
    ])
    expect(curves.ranges.map((r) => r.maxBend)).toEqual([60, expect.closeTo(64, 4), 300, 60])
  })

  it('takes the origin from the first edge that has a curve', () => {
    const curves = buildEdgeCurves([edge('empty', []), edge('a', [10, 20, 30, 40])], [0, 0], 2)
    expect(curves.origin).toEqual({ x: 10, y: 20 })
    expect(curveAt(curves, 0)).toMatchObject({ x0: 10, y0: 20, x1: 30, y1: 40 })
  })

  it('puts a straight curve and a tiny bend in different ranges', () => {
    const curves = buildEdgeCurves([edge('flat', [0, 0, 0, 0]), edge('tiny', [0, 0, 0.1, 0])], [0, 0], 2)
    expect(curves.ranges.map((r) => r.maxBend)).toEqual([0, expect.closeTo(0.3, 6)])
  })

  it.each(SEEDS)('keeps every curve once, and each range has one key, seed %i', (seed) => {
    const random = createRandom(seed)
    const edges = Array.from({ length: random.int(0, 30) }, (_, i) =>
      edge('e' + i, Array.from({ length: 2 * random.int(0, 4) }, () => random.int(-500, 500)))
    )
    const styles = edges.map(() => random.int(0, 31))
    const raisedFrom = random.int(0, edges.length)
    const curves = buildEdgeCurves(edges, styles, raisedFrom)

    const expectedCount = edges.reduce((sum, e) => sum + Math.max(0, e.points.length / 2 - 1), 0)
    expect(curves.count).toBe(expectedCount)
    let next = 0
    for (const range of curves.ranges) {
      expect(range.first).toBe(next)
      next += range.count
      for (let i = range.first; i < range.first + range.count; i++) {
        const c = curveAt(curves, i)
        expect(c.style).toBe(range.style)
        expect(3 * Math.abs(c.x1 - c.x0) + 6 * Math.abs(c.y1 - c.y0)).toBeLessThanOrEqual(range.maxBend + 1e-3)
      }
    }
    expect(next).toBe(expectedCount)
    // The same curves as the input, in any order.
    const key = (c: ReturnType<typeof curveAt>) => [c.x0, c.y0, c.x1, c.y1, c.style].join(',')
    const expected = edges.flatMap((e, i) =>
      Array.from({ length: Math.max(0, e.points.length / 2 - 1) }, (_, k) =>
        [...e.points.slice(2 * k, 2 * k + 4), styles[i]].join(',')
      )
    )
    const actual = Array.from({ length: curves.count }, (_, i) => key(curveAt(curves, i)))
    expect(actual.sort()).toEqual(expected.sort())
  })
})

describe('buildEdgeCurves: edges with bad points', () => {
  it.each([
    ['an odd number of coordinates', [0, 0, 10, 10, 20]],
    ['a NaN coordinate', [0, 0, Number.NaN, 10]],
    ['an infinite coordinate', [0, 0, 10, Number.NEGATIVE_INFINITY]]
  ])('skips an edge with %s and warns once', (_, points) => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    try {
      // The bad edge is first, so it must not set the origin either.
      const curves = buildEdgeCurves([edge('bad', points), edge('good', [5, 5, 15, 25])], [0, 1], 2)
      expect(curves.count).toBe(1)
      expect(curves.origin).toEqual({ x: 5, y: 5 })
      expect(curveAt(curves, 0)).toMatchObject({ x0: 5, y0: 5, x1: 15, y1: 25, style: 1 })
      expect(warn).toHaveBeenCalledTimes(1)
      expect(warn.mock.calls[0][1]).toEqual(['bad'])
    } finally {
      warn.mockRestore()
    }
  })
})

describe('piecesFor', () => {
  it('uses one piece for a straight curve', () => {
    expect(piecesFor(0, 1)).toBe(1)
  })

  it('uses at least two pieces for a bent curve', () => {
    expect(piecesFor(1e-6, 1)).toBe(2)
  })

  it('uses at most 128 pieces', () => {
    expect(piecesFor(1e12, 10)).toBe(128)
  })

  it('keeps each chord within half a pixel of the curve', () => {
    for (const bend of [3, 100, 1000, 20000]) {
      for (const zoom of [0.02, 0.5, 1, 1.5]) {
        const pieces = piecesFor(bend, zoom)
        if (pieces < 128) expect((bend * zoom) / (8 * pieces ** 2), `bend ${bend}, zoom ${zoom}`).toBeLessThanOrEqual(0.5)
      }
    }
  })

  it('uses more pieces when the zoom increases', () => {
    expect(piecesFor(10000, 1)).toBeGreaterThan(piecesFor(10000, 0.1))
  })
})
