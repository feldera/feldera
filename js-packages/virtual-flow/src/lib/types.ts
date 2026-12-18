export interface Rect { x: number; y: number; width: number; height: number }

export interface LayoutNodeInput {
  id: string
  width: number
  height: number
}

export interface LayoutEdgeInput {
  id: string
  source: string
  target: string
}

export interface LayeredLayoutOptions {
  /** Space between nodes in one layer, px. Default 24. */
  nodeGap?: number
  /** Space between layers, px. Default 120. */
  layerGap?: number
  /** Use simplex layering up to this node count, longest path above it. Default 2000. */
  simplexLayeringMaxNodes?: number
}

export interface LayoutInput {
  nodes: LayoutNodeInput[]
  edges: LayoutEdgeInput[]
  options?: LayeredLayoutOptions
}

export interface LayoutNode {
  id: string
  /** Top-left corner in flow coordinates. */
  x: number
  y: number
  width: number
  height: number
}

export interface LayoutEdge {
  id: string
  source: string
  target: string
  /** Flat polyline [x0, y0, x1, y1, ...] in flow coordinates, from the source port to the target port. */
  points: number[]
  /** True if the layout reversed this edge to break a cycle. Drawn dashed. */
  isBackEdge: boolean
}

export interface GraphLayout {
  nodes: LayoutNode[]
  edges: LayoutEdge[]
  bounds: Rect
}
