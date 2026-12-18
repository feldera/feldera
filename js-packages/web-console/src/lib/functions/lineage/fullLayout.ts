import type { LayoutInput } from 'virtual-flow'
import { type LineageGraph, type RelationSizes, relationNodeId } from './types.ts'

/** Every relation as a node, every relation edge as an edge. Self loops are already dropped by `parseLineage`. */
export const buildFullLayoutInput = (graph: LineageGraph, sizes: RelationSizes): LayoutInput => {
  const nodes = Array.from({ length: graph.relationCount }, (_, r) => ({
    id: relationNodeId(r),
    width: sizes.widths[r],
    height: sizes.heights[r]
  }))
  const edges = []
  for (let i = 0; i < graph.relationEdges.length; i += 2) {
    const source = relationNodeId(graph.relationEdges[i])
    const target = relationNodeId(graph.relationEdges[i + 1])
    edges.push({ id: `${source}>${target}`, source, target })
  }
  return { nodes, edges }
}
