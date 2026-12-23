import {
  type Csr,
  type LineageGraph,
  type LineageHighlight,
  type LineageSelection,
  Mark
} from './types'

/** The nodes that Step mode shows. Indexed by relation and by connector group: 1 when shown. */
export interface StepNodes {
  relations: Uint8Array
  groups: Uint8Array
}

export const emptyStepNodes = (graph: LineageGraph): StepNodes => ({
  relations: new Uint8Array(graph.relationCount),
  groups: new Uint8Array(graph.groups.length)
})

export const isStepEmpty = (nodes: StepNodes): boolean =>
  !nodes.relations.includes(1) && !nodes.groups.includes(1)

const neighboursOf = (csr: Csr, relation: number) =>
  csr.targets.subarray(csr.offsets[relation], csr.offsets[relation + 1])

/**
 * Adds the node of a selection and the nodes attached to it:
 * - a relation: its upstream and downstream relations and its connector groups.
 * - a column: the same, but only the relations that the column lineage traces in `highlight`.
 * - a connector group: its relations.
 * Returns `nodes` when it already has all of them, else a copy with them.
 */
export const revealStepNodes = (
  graph: LineageGraph,
  nodes: StepNodes,
  selection: LineageSelection,
  highlight: LineageHighlight
): StepNodes => {
  const relations = new Set<number>()
  const groups = new Set<number>()
  if (selection.kind === 'group') {
    groups.add(selection.group)
    for (const r of graph.groups[selection.group].relations) {
      relations.add(r)
    }
  } else {
    const { relation } = selection
    const isAttached = (neighbour: number) =>
      selection.kind === 'relation' || highlight.relations[neighbour] !== Mark.None
    relations.add(relation)
    for (const neighbour of [
      ...neighboursOf(graph.allRelationUp, relation),
      ...neighboursOf(graph.allRelationDown, relation)
    ]) {
      if (isAttached(neighbour)) {
        relations.add(neighbour)
      }
    }
    for (let c = graph.connectorOffset[relation]; c < graph.connectorOffset[relation + 1]; c++) {
      groups.add(graph.connectorGroup[c])
    }
  }

  const isNew =
    [...relations].some((r) => !nodes.relations[r]) || [...groups].some((g) => !nodes.groups[g])
  if (!isNew) {
    return nodes
  }
  const result = { relations: nodes.relations.slice(), groups: nodes.groups.slice() }
  for (const r of relations) {
    result.relations[r] = 1
  }
  for (const g of groups) {
    result.groups[g] = 1
  }
  return result
}
