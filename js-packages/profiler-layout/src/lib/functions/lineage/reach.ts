import {
  type Csr,
  type LineageGraph,
  type LineageHighlight,
  type LineageSelection,
  Mark
} from './types'

/**
 * Marks every node reachable from `starts` along `csr` in `seen`. The starts stay unmarked, also
 * when one start reaches another, or itself in a cycle.
 */
const markReachable = (csr: Csr, starts: number | readonly number[], seen: Uint8Array) => {
  const startList = typeof starts === 'number' ? [starts] : starts
  const queue = new Int32Array(seen.length)
  let head = 0
  let tail = 0
  for (const start of startList) {
    if (seen[start] === 0) {
      seen[start] = 1
      queue[tail++] = start
    }
  }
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
  for (const start of startList) {
    seen[start] = 0
  }
}

export interface TableViewPairs {
  /** Flat [table, view, ...]: the view reads the table through any path. */
  pairs: Int32Array
  /** Parallel to the pairs: 1 if every path of the pair has an edge that only decides rows. */
  isRowOnly: Uint8Array
}

/** Table-view pairs of the Simple layout. O(tables * (V + E)). */
export const computeTableViewPairs = (graph: LineageGraph): TableViewPairs => {
  const pairs: number[] = []
  const rowOnly: number[] = []
  const downstream = new Uint8Array(graph.relationCount)
  const valueDownstream = new Uint8Array(graph.relationCount)
  for (let t = 0; t < graph.relationCount; t++) {
    if (graph.kinds[t] !== 'table') {
      continue
    }
    valueDownstream.fill(0)
    markReachable(graph.valueRelationDown, t, valueDownstream)
    downstream.fill(0)
    markReachable(graph.allRelationDown, t, downstream)
    for (let v = 0; v < graph.relationCount; v++) {
      if (downstream[v] === 1 && graph.kinds[v] === 'view') {
        pairs.push(t, v)
        rowOnly.push(valueDownstream[v] === 1 ? 0 : 1)
      }
    }
  }
  return { pairs: Int32Array.from(pairs), isRowOnly: Uint8Array.from(rowOnly) }
}

/** Marks in `result` the relations in `all` that are not in `value`. */
const markDifference = (all: Uint8Array, value: Uint8Array, result: Uint8Array) => {
  for (let r = 0; r < all.length; r++) {
    result[r] = all[r] & (value[r] ^ 1)
  }
}

interface Reach {
  /** Indexed by relation. The selected relations are not marked. */
  valueUpstream: Uint8Array
  valueDownstream: Uint8Array
  /** Also through the edges that only decide rows. */
  allUpstream: Uint8Array
  allDownstream: Uint8Array
  /** Indexed by global column id: Mark. Null for a relation selection. */
  columns: Uint8Array | null
}

const computeRelationReach = (graph: LineageGraph, selected: readonly number[]): Reach => {
  const count = graph.relationCount
  const reach = {
    valueUpstream: new Uint8Array(count),
    valueDownstream: new Uint8Array(count),
    allUpstream: new Uint8Array(count),
    allDownstream: new Uint8Array(count),
    columns: null
  }
  markReachable(graph.valueRelationUp, selected, reach.valueUpstream)
  markReachable(graph.valueRelationDown, selected, reach.valueDownstream)
  markReachable(graph.allRelationUp, selected, reach.allUpstream)
  markReachable(graph.allRelationDown, selected, reach.allDownstream)
  return reach
}

/** Marks in `relations` each relation with a reached column or a reached row node. */
const markRelationsOfCells = (graph: LineageGraph, cells: Uint8Array, relations: Uint8Array) => {
  for (let r = 0; r < graph.relationCount; r++) {
    let isReached = cells[graph.columnCount + r] === 1
    for (let g = graph.columnOffset[r]; !isReached && g < graph.columnOffset[r + 1]; g++) {
      isReached = cells[g] === 1
    }
    relations[r] = isReached ? 1 : 0
  }
}

/**
 * Reach of one column: upstream its value sources and row conditions, downstream the cells that it decides.
 * All inputs of a row-only source decide its rows, so the reach also gets the relation-level upstream of the source.
 */
const computeColumnReach = (graph: LineageGraph, selected: number, column: number): Reach => {
  const count = graph.relationCount
  const cellCount = graph.columnCount + count
  const start = graph.columnOffset[selected] + column
  const walk = (csr: Csr) => {
    const cells = new Uint8Array(cellCount)
    markReachable(csr, start, cells)
    const relations = new Uint8Array(count)
    markRelationsOfCells(graph, cells, relations)
    return { cells, relations }
  }
  const valueUp = walk(graph.valueCellUp)
  const valueDown = walk(graph.valueCellDown)
  const allUp = walk(graph.allCellUp)
  const allDown = walk(graph.allCellDown)

  const sourceUpstream = new Uint8Array(count)
  const { rowOnlyEdges } = graph
  for (let i = 0; i < rowOnlyEdges.length; i += 2) {
    const [source, view] = [rowOnlyEdges[i], rowOnlyEdges[i + 1]]
    if (allUp.cells[graph.columnCount + view] === 1) {
      allUp.relations[source] = 1
      markReachable(graph.allRelationUp, source, sourceUpstream)
    }
  }
  for (let r = 0; r < count; r++) {
    allUp.relations[r] |= sourceUpstream[r]
  }
  for (const relations of [
    valueUp.relations,
    valueDown.relations,
    allUp.relations,
    allDown.relations
  ]) {
    relations[selected] = 0
  }

  const columns = new Uint8Array(graph.columnCount)
  for (let g = 0; g < columns.length; g++) {
    columns[g] = allUp.cells[g] | allDown.cells[g]
  }
  columns[start] = Mark.Selected
  return {
    valueUpstream: valueUp.relations,
    valueDownstream: valueDown.relations,
    allUpstream: allUp.relations,
    allDownstream: allDown.relations,
    columns
  }
}

/**
 * Highlight of a selection. Runs on click, O(V + E).
 * A column selection follows the lineage of the column, see `computeColumnReach`.
 * The reach also follows the row-only edges.
 */
export const computeHighlight = (
  graph: LineageGraph,
  selection: LineageSelection | null
): LineageHighlight => {
  const count = graph.relationCount
  const relations = new Uint8Array(count)
  const selectedMarks = new Uint8Array(count)
  const rowOnlyUpstream = new Uint8Array(count)
  const rowOnlyDownstream = new Uint8Array(count)
  if (!selection) {
    return {
      selection,
      selected: selectedMarks,
      relations,
      columns: null,
      upstream: new Uint8Array(count),
      downstream: new Uint8Array(count),
      rowOnlyUpstream,
      rowOnlyDownstream
    }
  }

  const selected =
    selection.kind === 'group' ? graph.groups[selection.group].relations : [selection.relation]
  const reach =
    selection.kind === 'column'
      ? computeColumnReach(graph, selection.relation, selection.column)
      : computeRelationReach(graph, selected)
  markDifference(reach.allUpstream, reach.valueUpstream, rowOnlyUpstream)
  markDifference(reach.allDownstream, reach.valueDownstream, rowOnlyDownstream)
  const upstream = reach.allUpstream
  const downstream = reach.allDownstream
  for (let r = 0; r < count; r++) {
    relations[r] = upstream[r] | downstream[r] ? Mark.Related : Mark.None
  }
  // A selected group is the selected node, its relations are only traced.
  for (const r of selected) {
    selectedMarks[r] = 1
    relations[r] = selection.kind === 'group' ? Mark.Related : Mark.Selected
  }
  return {
    selection,
    selected: selectedMarks,
    relations,
    columns: reach.columns,
    upstream,
    downstream,
    rowOnlyUpstream,
    rowOnlyDownstream
  }
}

/** Full mode edge rule: the edge lies on a path to or from a selected relation. */
export const isEdgeHighlighted = (h: LineageHighlight, source: number, target: number): boolean => {
  if (!h.selection) {
    return false
  }
  const isSourceUp = h.upstream[source] === 1
  const isTargetUpOrSelected = h.upstream[target] === 1 || h.selected[target] === 1
  const isSourceDownOrSelected = h.downstream[source] === 1 || h.selected[source] === 1
  const isTargetDown = h.downstream[target] === 1
  return (isSourceUp && isTargetUpOrSelected) || (isSourceDownOrSelected && isTargetDown)
}
