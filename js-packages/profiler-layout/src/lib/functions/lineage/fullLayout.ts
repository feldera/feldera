import type { LayoutInput } from 'virtual-flow'
import { CONNECTOR_NODE_METRICS } from './nodeSize'
import type { StepNodes } from './step'
import { groupNodeId, type LineageGraph, type RelationSizes, relationNodeId } from './types'

/** Ids of the Full layout edges that only decide rows. They are drawn dashed. */
export const fullRowOnlyEdgeIds = (graph: LineageGraph): Set<string> => {
  const ids = new Set<string>()
  const add = (source: number, target: number) =>
    ids.add(`${relationNodeId(source)}>${relationNodeId(target)}`)
  for (let i = 0; i < graph.relationEdges.length; i += 2) {
    if (graph.isValueEdge[i / 2] === 0) {
      add(graph.relationEdges[i], graph.relationEdges[i + 1])
    }
  }
  for (let i = 0; i < graph.rowOnlyEdges.length; i += 2) {
    add(graph.rowOnlyEdges[i], graph.rowOnlyEdges[i + 1])
  }
  return ids
}

/**
 * Every relation and connector group as a node, every relation edge and row-only edge as an edge.
 * `parseLineage` drops the self loops.
 * An input group has an edge to each of its tables and an output group an edge from each of its views,
 * so the layered layout puts a group before or after its relations.
 * With `shown` (Step mode), the input has only the shown nodes and the edges between them.
 */
export const buildFullLayoutInput = (
  graph: LineageGraph,
  sizes: RelationSizes,
  groupWidths: Float32Array,
  shown?: StepNodes
): LayoutInput => {
  const isRelationShown = (r: number) => !shown || shown.relations[r] === 1
  const isGroupShown = (g: number) => !shown || shown.groups[g] === 1
  const nodes: LayoutInput['nodes'] = []
  for (let r = 0; r < graph.relationCount; r++) {
    if (isRelationShown(r)) {
      nodes.push({ id: relationNodeId(r), width: sizes.widths[r], height: sizes.heights[r] })
    }
  }
  graph.groups.forEach((_, g) => {
    if (isGroupShown(g)) {
      nodes.push({
        id: groupNodeId(g),
        width: groupWidths[g],
        height: CONNECTOR_NODE_METRICS.height
      })
    }
  })
  const edges: LayoutInput['edges'] = []
  const addRelationEdges = (pairs: Int32Array) => {
    for (let i = 0; i < pairs.length; i += 2) {
      if (!isRelationShown(pairs[i]) || !isRelationShown(pairs[i + 1])) {
        continue
      }
      const source = relationNodeId(pairs[i])
      const target = relationNodeId(pairs[i + 1])
      edges.push({ id: `${source}>${target}`, source, target })
    }
  }
  addRelationEdges(graph.relationEdges)
  addRelationEdges(graph.rowOnlyEdges)
  graph.groups.forEach(({ isInput, relations }, g) => {
    if (!isGroupShown(g)) {
      return
    }
    for (const r of relations.filter(isRelationShown)) {
      const [source, target] = isInput
        ? [groupNodeId(g), relationNodeId(r)]
        : [relationNodeId(r), groupNodeId(g)]
      edges.push({ id: `${source}>${target}`, source, target })
    }
  })
  return { nodes, edges }
}
