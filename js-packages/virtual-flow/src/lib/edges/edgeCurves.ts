import { curveU, curveV } from '../edgePath'
import type { LayoutEdge } from '../types'

/** Floats per curve instance: x0, y0, x1, y1, distance along the edge at the start, curve length, style index. */
export const CURVE_FLOATS = 7

/** Samples per curve to measure its length, for dashes. */
const LENGTH_SAMPLES = 8
/** Curves whose bend differs by less than a factor of 4 share a range, so they share a piece count. */
const BEND_RANGE_FACTOR = 4

/** Consecutive curves with one style and a similar bend. */
export interface CurveRange {
  first: number
  count: number
  style: number
  /** Largest 3 |dx| + 6 |dy| of the range, flow units. Bounds the second derivative of the curves. */
  maxBend: number
}

export interface EdgeCurves {
  /** CURVE_FLOATS per curve, in draw order. Coordinates are relative to `origin`, to keep float32 precision. */
  data: Float32Array
  count: number
  origin: { x: number; y: number }
  /** In draw order. The edges before `raisedFrom` come first, so the raised edges are drawn on top. */
  ranges: CurveRange[]
}

const hasValidPoints = (edge: LayoutEdge) =>
  edge.points.length % 2 === 0 && edge.points.every(Number.isFinite)

/**
 * One curve per pair of consecutive points of each edge, as `edgePathFromPoints` draws it.
 * An edge with an odd number of coordinates or a non-finite one is skipped, with a console warning.
 * The GPU computes the points of each curve, so a pan or a zoom needs no new data.
 * The edges from `raisedFrom` on are drawn after the others.
 */
export function buildEdgeCurves(
  edges: LayoutEdge[],
  styleIndices: ArrayLike<number>,
  raisedFrom: number
): EdgeCurves {
  const isValid = edges.map(hasValidPoints)
  const skippedCount = isValid.filter((valid) => !valid).length
  if (skippedCount > 0) {
    console.warn(
      `buildEdgeCurves: skipped ${skippedCount} edges with an odd number of point coordinates or a non-finite one`,
      edges.filter((_, i) => !isValid[i]).map((edge) => edge.id)
    )
  }
  // An edge with fewer than two points has no curve, and can have no first point.
  const firstCurved = edges.find((edge, i) => isValid[i] && edge.points.length >= 4)
  const origin = firstCurved ? { x: firstCurved.points[0], y: firstCurved.points[1] } : { x: 0, y: 0 }
  let count = 0
  edges.forEach((edge, i) => {
    if (isValid[i]) {
      count += Math.max(0, edge.points.length / 2 - 1)
    }
  })
  // Curves in edge order first, then copied into draw order.
  const unordered = new Float32Array(count * CURVE_FLOATS)
  const keys = new Uint32Array(count)
  const bends = new Float64Array(count)
  let curve = 0
  edges.forEach((edge, edgeIndex) => {
    if (!isValid[edgeIndex]) {
      return
    }
    const style = styleIndices[edgeIndex]
    const isRaised = edgeIndex >= raisedFrom ? 1 : 0
    const points = edge.points
    let distance = 0
    for (let i = 0; i + 3 < points.length; i += 2) {
      const [x0, y0, x1, y1] = [points[i], points[i + 1], points[i + 2], points[i + 3]]
      const length = curveLength(x0, y0, x1, y1)
      unordered.set(
        [x0 - origin.x, y0 - origin.y, x1 - origin.x, y1 - origin.y, distance, length, style],
        curve * CURVE_FLOATS
      )
      bends[curve] = 3 * Math.abs(x1 - x0) + 6 * Math.abs(y1 - y0)
      // Bit 16 is the raised flag, bits 8 to 15 the style, bits 0 to 7 the bend class.
      keys[curve] = (isRaised << 16) | (style << 8) | bendClass(bends[curve])
      distance += length
      curve++
    }
  })

  // Sorted by key. Curves with the same key keep the edge order.
  const order = Array.from({ length: count }, (_, i) => i).sort((a, b) => keys[a] - keys[b] || a - b)
  const data = new Float32Array(count * CURVE_FLOATS)
  const ranges: CurveRange[] = []
  order.forEach((source, target) => {
    data.set(unordered.subarray(source * CURVE_FLOATS, (source + 1) * CURVE_FLOATS), target * CURVE_FLOATS)
    const last = ranges[ranges.length - 1]
    if (last && keys[order[last.first]] === keys[source]) {
      last.count++
      last.maxBend = Math.max(last.maxBend, bends[source])
    } else {
      ranges.push({ first: target, count: 1, style: unordered[source * CURVE_FLOATS + 6], maxBend: bends[source] })
    }
  })
  return { data, count, origin, ranges }
}

/** 0 for a straight curve, else 1 + floor(log4(bend)), at most 255. */
function bendClass(bend: number): number {
  if (bend === 0) {
    return 0
  }
  return Math.min(255, 1 + Math.max(0, Math.floor(Math.log(bend) / Math.log(BEND_RANGE_FACTOR))))
}

function curveLength(x0: number, y0: number, x1: number, y1: number): number {
  if (y0 === y1) {
    return Math.abs(x1 - x0)
  }
  let length = 0
  let [previousX, previousY] = [x0, y0]
  for (let sample = 1; sample <= LENGTH_SAMPLES; sample++) {
    const t = sample / LENGTH_SAMPLES
    const x = x0 + (x1 - x0) * curveU(t)
    const y = y0 + (y1 - y0) * curveV(t)
    length += Math.hypot(x - previousX, y - previousY)
    ;[previousX, previousY] = [x, y]
  }
  return length
}
