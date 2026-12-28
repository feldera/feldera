/**
 * Converts a flat polyline `[x0, y0, x1, y1, ...]` to an SVG path.
 * Each segment becomes a cubic curve that leaves and enters horizontally.
 * The curve stays inside the bounding box of its segment. The edge shader uses this to drop curves off screen.
 */
export function edgePathFromPoints(points: number[]): string {
  if (points.length < 4) {
    return ''
  }
  let path = `M${points[0]},${points[1]}`
  for (let i = 0; i + 3 < points.length; i += 2) {
    const [x0, y0, x1, y1] = [points[i], points[i + 1], points[i + 2], points[i + 3]]
    const midX = (x0 + x1) / 2
    path += ` C${midX},${y0} ${midX},${y1} ${x1},${y1}`
  }
  return path
}

/**
 * The curve of one segment, as fractions of the segment: x = x0 + (x1 - x0) * curveU(t), y = y0 + (y1 - y0) * curveV(t),
 * t in [0, 1]. Both functions increase from 0 to 1.
 */
export const curveU = (t: number) => 1.5 * t - 1.5 * t * t + t * t * t
export const curveV = (t: number) => t * t * (3 - 2 * t)
