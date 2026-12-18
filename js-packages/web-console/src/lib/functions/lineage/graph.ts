import type { Lineage, LineageEdge } from '#lib/services/manager/index.ts'
import type { Csr, LineageGraph, SourceSpan } from './types.ts'

export class LineageFormatError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'LineageFormatError'
  }
}

/** Builds CSR rows over `nodeCount` nodes. `pairs` is a flat [from, to, ...] list. */
const buildCsr = (nodeCount: number, pairs: Int32Array, isReversed: boolean): Csr => {
  const offsets = new Int32Array(nodeCount + 1)
  const fromIndex = isReversed ? 1 : 0
  const toIndex = 1 - fromIndex
  for (let i = 0; i < pairs.length; i += 2) {
    offsets[pairs[i + fromIndex] + 1]++
  }
  for (let i = 0; i < nodeCount; i++) {
    offsets[i + 1] += offsets[i]
  }
  const fill = offsets.slice(0, nodeCount)
  const targets = new Int32Array(pairs.length / 2)
  for (let i = 0; i < pairs.length; i += 2) {
    targets[fill[pairs[i + fromIndex]]++] = pairs[i + toIndex]
  }
  return { offsets, targets }
}

/** Validates the lineage of the API and converts it to typed arrays. Throws `LineageFormatError`. */
export const parseLineage = (lineage: Lineage): LineageGraph => {
  const { relations, columns: columnEdges, rows: rowEdges } = lineage
  const relationCount = relations.length
  if (columnEdges.length !== relationCount || rowEdges.length !== relationCount) {
    throw new LineageFormatError(
      'Lineage arrays "relations", "columns" and "rows" differ in length'
    )
  }

  const columnOffset = new Int32Array(relationCount + 1)
  for (let r = 0; r < relationCount; r++) {
    if (columnEdges[r].length !== relations[r].columns.length) {
      throw new LineageFormatError(
        `Relation ${r} has ${relations[r].columns.length} columns but ${columnEdges[r].length} column lineage entries`
      )
    }
    columnOffset[r + 1] = columnOffset[r] + relations[r].columns.length
  }
  const columnCount = columnOffset[relationCount]

  // Returns the global column id of an upstream column, or throws.
  const upstreamColumnId = (edge: LineageEdge, owner: number): number => {
    const relation = edge[0] as number
    const column = edge[1] as number
    const isValid =
      Number.isInteger(relation) &&
      relation >= 0 &&
      relation < relationCount &&
      Number.isInteger(column) &&
      column >= 0 &&
      column < relations[relation].columns.length
    if (!isValid) {
      throw new LineageFormatError(
        `Relation ${owner} has an edge to a missing column [${relation}, ${column}]`
      )
    }
    return columnOffset[relation] + column
  }

  const hasSelfLoop = new Uint8Array(relationCount)
  const seenRelationEdges = new Set<number>()
  const relationPairs: number[] = []
  const addRelationEdge = (source: number, target: number) => {
    if (source === target) {
      hasSelfLoop[target] = 1
      return
    }
    const key = source * relationCount + target
    if (seenRelationEdges.has(key)) {
      return
    }
    seenRelationEdges.add(key)
    relationPairs.push(source, target)
  }

  const columnPairs: number[] = []
  for (let r = 0; r < relationCount; r++) {
    for (let c = 0; c < columnEdges[r].length; c++) {
      for (const edge of columnEdges[r][c]) {
        const upstream = upstreamColumnId(edge, r)
        columnPairs.push(upstream, columnOffset[r] + c)
        addRelationEdge(edge[0] as number, r)
      }
    }
    for (const edge of rowEdges[r]) {
      upstreamColumnId(edge, r)
      addRelationEdge(edge[0] as number, r)
    }
  }

  const relationEdges = Int32Array.from(relationPairs)
  const columnEdgesFlat = Int32Array.from(columnPairs)
  return {
    relationCount,
    names: relations.map((relation) => relation.name),
    kinds: relations.map((relation) => relation.kind),
    columns: relations.map((relation) => relation.columns),
    relationSpans: relations.map((relation) => relation.span ?? null),
    columnSpans: relations.map((relation) => {
      const spans = relation.column_spans
      return relation.columns.map((_, c) => spans?.[c] ?? null)
    }),
    columnOffset,
    columnCount,
    hasSelfLoop,
    relationEdges,
    relationUp: buildCsr(relationCount, relationEdges, true),
    relationDown: buildCsr(relationCount, relationEdges, false),
    columnUp: buildCsr(columnCount, columnEdgesFlat, true),
    columnDown: buildCsr(columnCount, columnEdgesFlat, false)
  }
}
