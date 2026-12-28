import { CURVE_FLOATS, type EdgeCurves } from './edgeCurves'
import type { EdgeDrawer, EdgeViewport } from './edgeRenderer'
import type { EdgeStyle } from './edgeStyle'

/** Same as DASH_ON and DASH_PERIOD in edgeRenderer.ts. */
const DASH: [number, number] = [6, 4]

/**
 * Draws the same curves as `EdgeRenderer` with Canvas 2D, for browsers without WebGL2.
 * The paths are built once, but each draw strokes all of them again, so a pan costs more than with WebGL.
 */
export class Canvas2dEdgeRenderer implements EdgeDrawer {
  private paths: { style: number; path: Path2D }[] = []
  private origin = { x: 0, y: 0 }
  private styles: EdgeStyle[] = []

  constructor(private readonly context: CanvasRenderingContext2D) {}

  setCurves(curves: EdgeCurves) {
    this.origin = curves.origin
    // A range has one style, and the ranges are in draw order.
    this.paths = curves.ranges.map((range) => {
      const path = new Path2D()
      for (let curve = range.first; curve < range.first + range.count; curve++) {
        const offset = curve * CURVE_FLOATS
        const [x0, y0, x1, y1] = curves.data.subarray(offset, offset + 4)
        const middleX = (x0 + x1) / 2
        path.moveTo(x0, y0)
        path.bezierCurveTo(middleX, y0, middleX, y1, x1, y1)
      }
      return { style: range.style, path }
    })
  }

  setStyles(styles: EdgeStyle[]) {
    this.styles = styles
  }

  draw(viewport: EdgeViewport, width: number, height: number, devicePixelRatio: number) {
    const context = this.context
    context.setTransform(1, 0, 0, 1, 0, 0)
    context.clearRect(0, 0, width * devicePixelRatio, height * devicePixelRatio)
    // Flow coordinates relative to the origin, to device pixels.
    const scale = viewport.zoom * devicePixelRatio
    context.setTransform(
      scale,
      0,
      0,
      scale,
      (this.origin.x * viewport.zoom + viewport.x) * devicePixelRatio,
      (this.origin.y * viewport.zoom + viewport.y) * devicePixelRatio
    )
    // Like the WebGL shader, a line thinner than one device pixel is drawn one device pixel wide, with less alpha.
    const minWidth = 1 / scale
    for (const { style: styleIndex, path } of this.paths) {
      const style = this.styles[styleIndex]
      if (!style) {
        continue
      }
      const [r, g, b, a] = style.color
      context.strokeStyle = `rgb(${r * 255} ${g * 255} ${b * 255})`
      context.globalAlpha = a * Math.min(1, style.width / minWidth)
      context.lineWidth = Math.max(style.width, minWidth)
      context.setLineDash(style.isDashed ? DASH : [])
      context.stroke(path)
    }
  }
}
