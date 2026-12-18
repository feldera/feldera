import Flatbush from 'flatbush'
import type { GraphLayout, Rect } from './types'

export interface LayoutIndex {
  /** Indices into `layout.nodes` of the nodes that touch `rect`, in no fixed order. */
  queryNodes(rect: Rect): number[]
  /** Indices into `layout.edges` of the edges with a segment that touches `rect`. Sorted, no duplicates. */
  queryEdges(rect: Rect): number[]
}

/** Builds a static R-tree over the node rectangles and over the bounding boxes of the edge segments. */
export function createLayoutIndex(layout: GraphLayout): LayoutIndex {
  const nodeIndex = buildNodeIndex(layout)
  const { segmentIndex, segmentToEdge } = buildSegmentIndex(layout)
  // One flag per edge, reused by each query to drop duplicate segment hits.
  const isEdgeSeen = new Uint8Array(layout.edges.length)

  return {
    queryNodes(rect) {
      return nodeIndex ? search(nodeIndex, rect) : []
    },
    queryEdges(rect) {
      if (!segmentIndex) {
        return []
      }
      const edgeIndices: number[] = []
      for (const segment of search(segmentIndex, rect)) {
        const edge = segmentToEdge[segment]
        if (!isEdgeSeen[edge]) {
          isEdgeSeen[edge] = 1
          edgeIndices.push(edge)
        }
      }
      for (const edge of edgeIndices) {
        isEdgeSeen[edge] = 0
      }
      return edgeIndices.sort((a, b) => a - b)
    }
  }
}

function search(index: Flatbush, rect: Rect): number[] {
  return index.search(rect.x, rect.y, rect.x + rect.width, rect.y + rect.height)
}

function buildNodeIndex(layout: GraphLayout): Flatbush | null {
  if (layout.nodes.length === 0) {
    return null
  }
  const index = new Flatbush(layout.nodes.length)
  for (const node of layout.nodes) {
    index.add(node.x, node.y, node.x + node.width, node.y + node.height)
  }
  index.finish()
  return index
}

function buildSegmentIndex(layout: GraphLayout): {
  segmentIndex: Flatbush | null
  segmentToEdge: Uint32Array
} {
  let segmentCount = 0
  for (const edge of layout.edges) {
    segmentCount += Math.max(0, edge.points.length / 2 - 1)
  }
  const segmentToEdge = new Uint32Array(segmentCount)
  if (segmentCount === 0) {
    return { segmentIndex: null, segmentToEdge }
  }
  const index = new Flatbush(segmentCount)
  layout.edges.forEach((edge, edgeIndex) => {
    const points = edge.points
    for (let i = 0; i + 3 < points.length; i += 2) {
      const [x0, y0, x1, y1] = [points[i], points[i + 1], points[i + 2], points[i + 3]]
      const segment = index.add(Math.min(x0, x1), Math.min(y0, y1), Math.max(x0, x1), Math.max(y0, y1))
      segmentToEdge[segment] = edgeIndex
    }
  })
  index.finish()
  return { segmentIndex: index, segmentToEdge }
}
