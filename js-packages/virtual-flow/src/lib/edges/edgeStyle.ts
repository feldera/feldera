/** Width of an edge whose classes do not set --vf-edge-width, flow units. */
export const DEFAULT_EDGE_WIDTH = 1.5

export interface EdgeStyle {
  /** RGBA, each in [0, 1]. */
  color: [number, number, number, number]
  /** Flow units. The width scales with the zoom, like an SVG stroke in the viewport. */
  width: number
  isDashed: boolean
}

/**
 * Resolves the classes from `getEdgeClass` to a style, through a hidden element in `parent`, so that the
 * classes see the same theme as the page. The color comes from `color`, the width from `--vf-edge-width`.
 * `--vf-edge-dashed: 1` draws the edge dashed. A back edge is always dashed.
 */
export function createEdgeStyleResolver(parent: HTMLElement) {
  const probe = document.createElement('span')
  probe.style.display = 'none'
  parent.append(probe)
  const colorCanvas = document.createElement('canvas')
  colorCanvas.width = 1
  colorCanvas.height = 1
  const colorContext = colorCanvas.getContext('2d', { willReadFrequently: true })!

  // The computed color can be any CSS color syntax, such as oklch(). The canvas converts it to RGBA.
  const toRgba = (cssColor: string): EdgeStyle['color'] => {
    colorContext.clearRect(0, 0, 1, 1)
    colorContext.fillStyle = cssColor
    colorContext.fillRect(0, 0, 1, 1)
    const [r, g, b, a] = colorContext.getImageData(0, 0, 1, 1).data
    return [r / 255, g / 255, b / 255, a / 255]
  }

  return {
    resolve(classes: string, isBackEdge: boolean): EdgeStyle {
      probe.className = classes
      const computed = getComputedStyle(probe)
      const width = parseFloat(computed.getPropertyValue('--vf-edge-width'))
      const isDashedByClass = computed.getPropertyValue('--vf-edge-dashed').trim() === '1'
      return {
        color: toRgba(computed.color),
        width: Number.isFinite(width) ? width : DEFAULT_EDGE_WIDTH,
        isDashed: isBackEdge || isDashedByClass
      }
    },
    dispose() {
      probe.remove()
    }
  }
}
