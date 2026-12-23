import { CURVE_FLOATS, type EdgeCurves } from './edgeCurves'
import type { EdgeStyle } from './edgeStyle'

/** Size of the style table in the shader. More distinct styles than this use the last one. */
export const MAX_EDGE_STYLES = 32
/** Dash pattern of a dashed edge, flow units: 6 on, 4 off. Same as DASH in edgeRenderer2d.ts. */
const DASH_ON = 6
const DASH_PERIOD = 10
/** Largest distance between a curve and its straight pieces, screen px. */
const TOLERANCE = 0.5
const MAX_PIECES = 128

// One instance per curve, drawn as a triangle strip of 2 * (pieces + 1) vertices along it.
// Vertex 2i and 2i + 1 are at t = i / pieces, on the two sides of the curve.
// The curve stays inside the box of its ends, so a curve whose box is off the canvas is dropped at once.
// The width is in flow units, so it scales with the zoom. Below one device pixel, the line stays
// one device pixel wide and its alpha decreases.
const VERTEX_SHADER = `#version 300 es
layout(location = 0) in vec4 a_curve;
layout(location = 1) in vec2 a_distance;
layout(location = 2) in float a_style;
uniform vec2 u_translate;
uniform float u_zoom;
uniform vec2 u_size;
uniform float u_minWidth;
uniform float u_pieces;
uniform vec4 u_color[${MAX_EDGE_STYLES}];
uniform vec2 u_line[${MAX_EDGE_STYLES}];
out float v_distance;
out vec4 v_color;
flat out float v_isDashed;
void main() {
  int style = int(a_style);
  float width = u_line[style].x * u_zoom;
  float coverage = min(1.0, width / u_minWidth);
  float halfWidth = max(width, u_minWidth) * 0.5;
  vec2 start = a_curve.xy * u_zoom + u_translate;
  vec2 end = a_curve.zw * u_zoom + u_translate;
  vec2 low = min(start, end) - halfWidth;
  vec2 high = max(start, end) + halfWidth;
  if (high.x < 0.0 || high.y < 0.0 || low.x > u_size.x || low.y > u_size.y) {
    gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
    return;
  }
  float t = float(gl_VertexID / 2) / u_pieces;
  float side = gl_VertexID % 2 == 0 ? -1.0 : 1.0;
  vec2 delta = end - start;
  // curveU and curveV of edgePath.ts, and their derivatives.
  vec2 position = start + delta * vec2(1.5 * t - 1.5 * t * t + t * t * t, t * t * (3.0 - 2.0 * t));
  vec2 tangent = delta * vec2(1.5 - 3.0 * t + 3.0 * t * t, 6.0 * t - 6.0 * t * t);
  tangent = length(tangent) > 0.0 ? normalize(tangent) : vec2(1.0, 0.0);
  // Square caps. The ends move out by half the width.
  float cap = t == 0.0 ? -1.0 : (t == 1.0 ? 1.0 : 0.0);
  position += tangent * (cap * halfWidth) + vec2(-tangent.y, tangent.x) * (side * halfWidth);
  vec2 clip = position / u_size * 2.0 - 1.0;
  gl_Position = vec4(clip.x, -clip.y, 0.0, 1.0);
  v_distance = a_distance.x + t * a_distance.y;
  vec4 color = u_color[style];
  color.a *= coverage;
  v_color = vec4(color.rgb * color.a, color.a);
  v_isDashed = u_line[style].y;
}`

const FRAGMENT_SHADER = `#version 300 es
precision highp float;
in float v_distance;
in vec4 v_color;
flat in float v_isDashed;
out vec4 outColor;
void main() {
  if (v_isDashed > 0.5 && mod(v_distance, ${DASH_PERIOD.toFixed(1)}) >= ${DASH_ON.toFixed(1)}) {
    discard;
  }
  outColor = v_color;
}`

export interface EdgeViewport {
  /** Flow to screen: screen = flow * zoom + (x, y), CSS px. */
  x: number
  y: number
  zoom: number
}

export interface EdgeDrawer {
  setCurves(curves: EdgeCurves): void
  setStyles(styles: EdgeStyle[]): void
  /** `width` and `height` in CSS px. The canvas has `devicePixelRatio` times as many pixels. */
  draw(viewport: EdgeViewport, width: number, height: number, devicePixelRatio: number): void
}

/**
 * Pieces for a curve range at `zoom`. With n pieces of equal steps in t, a chord is at most
 * max|B''| / (8 n^2) from the curve, and on screen |B''| <= (3 |dx| + 6 |dy|) * zoom.
 */
export function piecesFor(maxBend: number, zoom: number): number {
  if (maxBend === 0) {
    return 1
  }
  return Math.min(MAX_PIECES, Math.max(2, Math.ceil(Math.sqrt((maxBend * zoom) / (8 * TOLERANCE)))))
}

/** Draws edge curves with WebGL2. The curves are uploaded once. A pan or a zoom only changes uniforms. */
export class EdgeRenderer implements EdgeDrawer {
  private readonly gl: WebGL2RenderingContext
  private readonly program: WebGLProgram
  private readonly curveBuffer: WebGLBuffer
  private readonly vertexArray: WebGLVertexArrayObject
  private readonly uniforms: Record<
    'translate' | 'zoom' | 'size' | 'minWidth' | 'pieces' | 'color' | 'line',
    WebGLUniformLocation | null
  >
  private curves: EdgeCurves | null = null

  constructor(gl: WebGL2RenderingContext) {
    this.gl = gl
    this.program = linkProgram(gl, VERTEX_SHADER, FRAGMENT_SHADER)
    this.uniforms = {
      translate: gl.getUniformLocation(this.program, 'u_translate'),
      zoom: gl.getUniformLocation(this.program, 'u_zoom'),
      size: gl.getUniformLocation(this.program, 'u_size'),
      minWidth: gl.getUniformLocation(this.program, 'u_minWidth'),
      pieces: gl.getUniformLocation(this.program, 'u_pieces'),
      color: gl.getUniformLocation(this.program, 'u_color'),
      line: gl.getUniformLocation(this.program, 'u_line')
    }
    this.vertexArray = gl.createVertexArray()!
    gl.bindVertexArray(this.vertexArray)
    this.curveBuffer = gl.createBuffer()!
    gl.bindBuffer(gl.ARRAY_BUFFER, this.curveBuffer)
    for (const location of [0, 1, 2]) {
      gl.enableVertexAttribArray(location)
      gl.vertexAttribDivisor(location, 1)
    }
    gl.bindVertexArray(null)
  }

  setCurves(curves: EdgeCurves) {
    const gl = this.gl
    gl.bindBuffer(gl.ARRAY_BUFFER, this.curveBuffer)
    gl.bufferData(gl.ARRAY_BUFFER, curves.data, gl.STATIC_DRAW)
    this.curves = curves
  }

  setStyles(styles: EdgeStyle[]) {
    const colors = new Float32Array(MAX_EDGE_STYLES * 4)
    const lines = new Float32Array(MAX_EDGE_STYLES * 2)
    styles.slice(0, MAX_EDGE_STYLES).forEach((style, i) => {
      colors.set(style.color, i * 4)
      lines.set([style.width, style.isDashed ? 1 : 0], i * 2)
    })
    this.gl.useProgram(this.program)
    this.gl.uniform4fv(this.uniforms.color, colors)
    this.gl.uniform2fv(this.uniforms.line, lines)
  }

  draw(viewport: EdgeViewport, width: number, height: number, devicePixelRatio: number) {
    const gl = this.gl
    gl.viewport(0, 0, gl.drawingBufferWidth, gl.drawingBufferHeight)
    gl.clearColor(0, 0, 0, 0)
    gl.clear(gl.COLOR_BUFFER_BIT)
    const curves = this.curves
    if (!curves || curves.count === 0) {
      return
    }
    gl.useProgram(this.program)
    // The curves are relative to the origin, so the origin goes into the translation, in float64.
    gl.uniform2f(
      this.uniforms.translate,
      curves.origin.x * viewport.zoom + viewport.x,
      curves.origin.y * viewport.zoom + viewport.y
    )
    gl.uniform1f(this.uniforms.zoom, viewport.zoom)
    gl.uniform2f(this.uniforms.size, width, height)
    gl.uniform1f(this.uniforms.minWidth, 1 / devicePixelRatio)
    gl.enable(gl.BLEND)
    gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA)
    gl.bindVertexArray(this.vertexArray)
    gl.bindBuffer(gl.ARRAY_BUFFER, this.curveBuffer)
    const stride = CURVE_FLOATS * 4
    // WebGL2 has no base instance, so the attributes point at the first curve of each range.
    for (const range of curves.ranges) {
      const base = range.first * stride
      gl.vertexAttribPointer(0, 4, gl.FLOAT, false, stride, base)
      gl.vertexAttribPointer(1, 2, gl.FLOAT, false, stride, base + 4 * 4)
      gl.vertexAttribPointer(2, 1, gl.FLOAT, false, stride, base + 6 * 4)
      const pieces = piecesFor(range.maxBend, viewport.zoom)
      gl.uniform1f(this.uniforms.pieces, pieces)
      gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 2 * (pieces + 1), range.count)
    }
    gl.bindVertexArray(null)
  }
}

function linkProgram(gl: WebGL2RenderingContext, vertexSource: string, fragmentSource: string): WebGLProgram {
  const program = gl.createProgram()!
  for (const [type, source] of [
    [gl.VERTEX_SHADER, vertexSource],
    [gl.FRAGMENT_SHADER, fragmentSource]
  ] as const) {
    const shader = gl.createShader(type)!
    gl.shaderSource(shader, source)
    gl.compileShader(shader)
    if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS)) {
      throw new Error(`Edge shader does not compile: ${gl.getShaderInfoLog(shader)}`)
    }
    gl.attachShader(program, shader)
  }
  gl.linkProgram(program)
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) {
    throw new Error(`Edge shader program does not link: ${gl.getProgramInfoLog(program)}`)
  }
  return program
}
