import Flatbush from 'flatbush'
import type { GraphLayout, Rect } from './types'

export interface LayoutIndex {
  /** Indices into `layout.nodes` of the nodes that touch `rect`, in no fixed order. */
  queryNodes(rect: Rect): number[]
}

/** Builds a static R-tree over the node rectangles. Edges are not indexed: the edge layer draws all of them. */
export function createLayoutIndex(layout: GraphLayout): LayoutIndex {
  const nodeIndex = buildNodeIndex(layout)
  return {
    queryNodes(rect) {
      return nodeIndex ? nodeIndex.search(rect.x, rect.y, rect.x + rect.width, rect.y + rect.height) : []
    }
  }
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
