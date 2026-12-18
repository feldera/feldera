import {
  type Csr,
  type LineageGraph,
  type LineageHighlight,
  type LineageSelection,
  Mark
} from './types.ts'

/** Marks every node reachable from `start` along `csr` in `seen`. `start` stays unmarked, also in a cycle. */
const markReachable = (csr: Csr, start: number, seen: Uint8Array) => {
  const queue = new Int32Array(seen.length)
  let head = 0
  let tail = 0
  queue[tail++] = start
  seen[start] = 1
  while (head < tail) {
    const node = queue[head++]
    for (let i = csr.offsets[node]; i < csr.offsets[node + 1]; i++) {
      const next = csr.targets[i]
      if (seen[next] === 0) {
        seen[next] = 1
        queue[tail++] = next
      }
    }
  }
  seen[start] = 0
}

/** Highlight of a selection, see section 5 of the design. Runs on click, O(V + E). */
export const computeHighlight = (
  graph: LineageGraph,
  selection: LineageSelection | null
): LineageHighlight => {
  const relations = new Uint8Array(graph.relationCount)
  const upstream = new Uint8Array(graph.relationCount)
  const downstream = new Uint8Array(graph.relationCount)
  if (!selection) {
    return { selection, relations, columns: null, upstream, downstream }
  }

  const selected = selection.relation
  markReachable(graph.relationUp, selected, upstream)
  markReachable(graph.relationDown, selected, downstream)
  for (let r = 0; r < graph.relationCount; r++) {
    relations[r] = upstream[r] | downstream[r] ? Mark.Related : Mark.None
  }
  relations[selected] = Mark.Selected

  if (selection.kind === 'relation') {
    return { selection, relations, columns: null, upstream, downstream }
  }

  const columns = new Uint8Array(graph.columnCount)
  const columnsDownstream = new Uint8Array(graph.columnCount)
  const selectedColumn = graph.columnOffset[selected] + selection.column
  markReachable(graph.columnUp, selectedColumn, columns)
  markReachable(graph.columnDown, selectedColumn, columnsDownstream)
  for (let g = 0; g < columns.length; g++) {
    columns[g] |= columnsDownstream[g]
  }
  columns[selectedColumn] = Mark.Selected
  return { selection, relations, columns, upstream, downstream }
}

/** Full mode edge rule: the edge lies on a path to or from the selected relation. */
export const isEdgeHighlighted = (h: LineageHighlight, source: number, target: number): boolean => {
  if (!h.selection) {
    return false
  }
  const selected = h.selection.relation
  const isSourceUp = h.upstream[source] === 1
  const isTargetUpOrSelected = h.upstream[target] === 1 || target === selected
  const isSourceDownOrSelected = h.downstream[source] === 1 || source === selected
  const isTargetDown = h.downstream[target] === 1
  return (isSourceUp && isTargetUpOrSelected) || (isSourceDownOrSelected && isTargetDown)
}
