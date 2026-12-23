import { describe, expect, it } from 'vitest'
import { curveU, curveV, edgePathFromPoints } from './edgePath.js'

describe('edgePathFromPoints', () => {
  it.each([[[]], [[1]], [[1, 2]], [[1, 2, 3]]])('gives an empty path for fewer than two points: %j', (points) => {
    expect(edgePathFromPoints(points)).toBe('')
  })

  it('gives one horizontal-tangent curve for two points', () => {
    expect(edgePathFromPoints([0, 0, 100, 50])).toBe('M0,0 C50,0 50,50 100,50')
  })

  it('gives one curve per pair of consecutive points', () => {
    expect(edgePathFromPoints([0, 0, 10, 10, 30, 0])).toBe('M0,0 C5,0 5,10 10,10 C20,10 20,0 30,0')
  })

  it('ignores a last x without a y', () => {
    expect(edgePathFromPoints([0, 0, 100, 50, 7])).toBe('M0,0 C50,0 50,50 100,50')
  })
})

describe('curveU and curveV', () => {
  // The cubic Bezier with the control points of edgePathFromPoints, for a segment from (0, 0) to (1, 1).
  const bezier = (p0: number, p1: number, p2: number, p3: number, t: number) =>
    (1 - t) ** 3 * p0 + 3 * (1 - t) ** 2 * t * p1 + 3 * (1 - t) * t ** 2 * p2 + t ** 3 * p3

  it('are the curve that the SVG path draws', () => {
    for (let t = 0; t <= 1; t += 0.05) {
      expect(curveU(t)).toBeCloseTo(bezier(0, 0.5, 0.5, 1, t), 12)
      expect(curveV(t)).toBeCloseTo(bezier(0, 0, 1, 1, t), 12)
    }
  })

  it('go from 0 to 1 and increase', () => {
    for (const f of [curveU, curveV]) {
      expect(f(0)).toBe(0)
      expect(f(1)).toBe(1)
      for (let t = 0.01; t <= 1; t += 0.01) expect(f(t)).toBeGreaterThanOrEqual(f(t - 0.01))
    }
  })
})
