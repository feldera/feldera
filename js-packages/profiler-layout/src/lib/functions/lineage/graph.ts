import { checkVersion, decodeRelationKind, decodeRelationSpans, LineageFormatError } from './format'
import type {
  ConnectorGroup,
  Csr,
  Lineage,
  LineageConnector,
  LineageEdge,
  LineageGraph,
  RelationKind
} from './types'

export { LineageFormatError }

/** Throws unless `value` is an array. The data comes from JSON, so the types are not guaranteed. */
const requireArray = (value: unknown, what: string): void => {
  if (!Array.isArray(value)) {
    throw new LineageFormatError(`${what} is not a list`)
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

/** Orders one value per pair of `pairs` like the targets of the reversed `csr` of the same pairs. */
const orderLikeReversedCsr = (csr: Csr, pairs: Int32Array, values: Uint16Array): Uint16Array => {
  const fill = csr.offsets.slice(0, -1)
  const ordered = new Uint16Array(values.length)
  for (let i = 0; i < values.length; i++) {
    ordered[fill[pairs[2 * i + 1]]++] = values[i]
  }
  return ordered
}

/** The kind index of an edge. An absent index is 0, and a bad one gives an index with no kind. */
const kindIndexOf = (edge: LineageEdge): number => {
  const kind = edge[2] ?? 0
  return Number.isInteger(kind) && kind >= 0 && kind < NO_KIND ? kind : NO_KIND
}
const NO_KIND = 0xffff

/** A GROUP BY key decides the values of a view: one row for each key. */
const GROUP_BY_KIND = 'I:G'

/**
 * Groups the connectors by direction and origin. A connector with no origin is a group of one.
 * Connectors are in relation order, so the connectors and relations of each group are ascending.
 */
const groupConnectors = (
  connectors: LineageConnector[],
  connectorRelation: Int32Array,
  kinds: RelationKind[]
) => {
  const groups: ConnectorGroup[] = []
  const connectorGroup = new Int32Array(connectors.length)
  const groupByKey = new Map<string, number>()
  connectors.forEach((connector, c) => {
    const relation = connectorRelation[c]
    const isInput = kinds[relation] === 'table'
    const origin = connector.origin ?? null
    const key = origin === null ? null : `${isInput ? 'in' : 'out'} ${origin}`
    let g = key === null ? undefined : groupByKey.get(key)
    if (g === undefined) {
      g = groups.length
      groups.push({ origin, isInput, connectors: [], relations: [] })
      if (key !== null) {
        groupByKey.set(key, g)
      }
    }
    const group = groups[g]
    group.connectors.push(c)
    if (group.relations.at(-1) !== relation) {
      group.relations.push(relation)
    }
    connectorGroup[c] = g
  })
  return { groups, connectorGroup }
}

/**
 * Validates the lineage of the API and converts it to typed arrays. Throws `LineageFormatError`,
 * also when the format version is not supported.
 */
export const parseLineage = (lineage: Lineage): LineageGraph => {
  checkVersion(lineage)
  const { relations, columns: columnEdges, rows: rowEdges } = lineage
  requireArray(relations, 'Lineage field "relations"')
  requireArray(columnEdges, 'Lineage field "columns"')
  requireArray(rowEdges, 'Lineage field "rows"')
  const relationCount = relations.length
  if (columnEdges.length !== relationCount || rowEdges.length !== relationCount) {
    throw new LineageFormatError(
      'Lineage arrays "relations", "columns" and "rows" differ in length'
    )
  }

  // A lineage can have no connectors at all.
  const connectorLists = lineage.connectors ?? []
  requireArray(connectorLists, 'Lineage field "connectors"')
  if (connectorLists.length !== 0 && connectorLists.length !== relationCount) {
    throw new LineageFormatError('Lineage arrays "relations" and "connectors" differ in length')
  }
  const connectorOffset = new Int32Array(relationCount + 1)
  for (let r = 0; r < relationCount; r++) {
    if (connectorLists.length !== 0) {
      requireArray(connectorLists[r], `The connectors of relation ${r}`)
      if (connectorLists[r].some((connector) => typeof connector !== 'object' || !connector)) {
        throw new LineageFormatError(`Relation ${r} has a connector that is not an object`)
      }
    }
    connectorOffset[r + 1] = connectorOffset[r] + (connectorLists[r]?.length ?? 0)
  }
  const connectors: LineageConnector[] = connectorLists.flat()
  const connectorRelation = new Int32Array(connectors.length)
  for (let r = 0; r < relationCount; r++) {
    connectorRelation.fill(r, connectorOffset[r], connectorOffset[r + 1])
  }

  const columnOffset = new Int32Array(relationCount + 1)
  for (let r = 0; r < relationCount; r++) {
    if (typeof relations[r] !== 'object' || !relations[r]) {
      throw new LineageFormatError(`Relation ${r} is not an object`)
    }
    requireArray(relations[r].columns, `The columns of relation ${r}`)
    requireArray(columnEdges[r], `The column lineage of relation ${r}`)
    requireArray(rowEdges[r], `The row lineage of relation ${r}`)
    for (const edges of columnEdges[r]) {
      requireArray(edges, `A column lineage entry of relation ${r}`)
    }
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
    if (!Array.isArray(edge)) {
      throw new LineageFormatError(`Relation ${owner} has an edge that is not a list`)
    }
    const [relation, column] = edge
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
  const valueEdgeKeys = new Set<number>()
  const relationPairs: number[] = []
  const addRelationEdge = (source: number, target: number, isValueEdge: boolean) => {
    if (source === target) {
      hasSelfLoop[target] = 1
      return
    }
    const key = source * relationCount + target
    if (isValueEdge) {
      valueEdgeKeys.add(key)
    }
    if (seenRelationEdges.has(key)) {
      return
    }
    seenRelationEdges.add(key)
    relationPairs.push(source, target)
  }

  // Count first, then fill typed arrays, to avoid growing arrays and copies. Cell ids: the columns,
  // then one row node per relation. The layout of `cellEdges`: the column edges, the row edges, then
  // the edges from the row node of each relation to its columns.
  let columnEdgeCount = 0
  let rowEdgeCount = 0
  for (let r = 0; r < relationCount; r++) {
    for (const edges of columnEdges[r]) {
      columnEdgeCount += edges.length
    }
    rowEdgeCount += rowEdges[r].length
  }
  const cellEdges = new Int32Array(2 * (columnEdgeCount + rowEdgeCount + columnCount))
  const cellEdgeKinds = new Uint16Array(cellEdges.length / 2)
  const isGroupByRowEdge = new Uint8Array(rowEdgeCount)
  let columnCursor = 0
  let rowCursor = 2 * columnEdgeCount
  for (let r = 0; r < relationCount; r++) {
    for (let c = 0; c < columnEdges[r].length; c++) {
      for (const edge of columnEdges[r][c]) {
        cellEdges[columnCursor] = upstreamColumnId(edge, r)
        cellEdges[columnCursor + 1] = columnOffset[r] + c
        cellEdgeKinds[columnCursor / 2] = kindIndexOf(edge)
        columnCursor += 2
        addRelationEdge(edge[0], r, true)
      }
    }
    for (const edge of rowEdges[r]) {
      cellEdges[rowCursor] = upstreamColumnId(edge, r)
      cellEdges[rowCursor + 1] = columnCount + r
      cellEdgeKinds[rowCursor / 2] = kindIndexOf(edge)
      const isGroupBy = lineage.kinds?.[kindIndexOf(edge)] === GROUP_BY_KIND
      isGroupByRowEdge[rowCursor / 2 - columnEdgeCount] = isGroupBy ? 1 : 0
      rowCursor += 2
      addRelationEdge(edge[0], r, isGroupBy)
    }
  }

  // A view that reads a relation for its rows only, for example with COUNT(*).
  const rowOnlyPairs: number[] = []
  const rowOnlyReads = lineage.row_only_reads ?? []
  requireArray(rowOnlyReads, 'Lineage field "row_only_reads"')
  for (const read of rowOnlyReads) {
    const isRelation = (index: unknown) =>
      Number.isInteger(index) && (index as number) >= 0 && (index as number) < relationCount
    if (!Array.isArray(read) || read.length < 2 || !read.slice(0, 2).every(isRelation)) {
      throw new LineageFormatError(`Bad row-only read ${JSON.stringify(read)}`)
    }
    const [view, source] = read
    const key = source * relationCount + view
    if (source === view || seenRelationEdges.has(key)) {
      continue
    }
    seenRelationEdges.add(key)
    rowOnlyPairs.push(source, view)
  }

  const relationEdges = Int32Array.from(relationPairs)
  const isValueEdge = Uint8Array.from({ length: relationPairs.length / 2 }, (_, i) =>
    valueEdgeKeys.has(relationPairs[2 * i] * relationCount + relationPairs[2 * i + 1]) ? 1 : 0
  )
  const rowOnlyEdges = Int32Array.from(rowOnlyPairs)
  const allRelationEdges = new Int32Array(relationEdges.length + rowOnlyEdges.length)
  allRelationEdges.set(relationEdges)
  allRelationEdges.set(rowOnlyEdges, relationEdges.length)
  // The rows of a relation decide the content of each of its columns.
  for (let r = 0; r < relationCount; r++) {
    for (let g = columnOffset[r]; g < columnOffset[r + 1]; g++) {
      cellEdges[rowCursor++] = columnCount + r
      cellEdges[rowCursor++] = g
    }
  }
  const kinds = relations.map((relation) => decodeRelationKind(relation.kind))
  const cellCount = columnCount + relationCount
  // The row-only edges go from the row node of the source to the row node of the view.
  const allCellEdges = new Int32Array(cellEdges.length + rowOnlyEdges.length)
  allCellEdges.set(cellEdges)
  for (let i = 0; i < rowOnlyEdges.length; i++) {
    allCellEdges[cellEdges.length + i] = columnCount + rowOnlyEdges[i]
  }
  // The value edges: the column edges, the GROUP BY row edges, and the edges from the row nodes.
  const valueCellEdges = cellEdges.filter((_, i) => {
    const rowEdge = (i >> 1) - columnEdgeCount
    return rowEdge < 0 || rowEdge >= rowEdgeCount || isGroupByRowEdge[rowEdge] === 1
  })
  const valueRelationEdges = relationEdges.filter((_, i) => isValueEdge[i >> 1] === 1)
  const spans = relations.map(decodeRelationSpans)
  const cellUp = buildCsr(cellCount, cellEdges, true)
  return {
    relationCount,
    names: relations.map((relation) => relation.name),
    kinds,
    columns: relations.map((relation) => relation.columns),
    relationSpans: spans.map(({ span }) => span),
    columnSpans: spans.map(({ columnSpans }) => columnSpans),
    columnOffset,
    columnCount,
    hasSelfLoop,
    relationEdges,
    isValueEdge,
    valueRelationUp: buildCsr(relationCount, valueRelationEdges, true),
    valueRelationDown: buildCsr(relationCount, valueRelationEdges, false),
    rowOnlyEdges,
    allRelationUp: buildCsr(relationCount, allRelationEdges, true),
    allRelationDown: buildCsr(relationCount, allRelationEdges, false),
    cellUp,
    cellUpKinds: orderLikeReversedCsr(cellUp, cellEdges, cellEdgeKinds),
    edgeKinds: lineage.kinds ?? [],
    cellDown: buildCsr(cellCount, cellEdges, false),
    valueCellUp: buildCsr(cellCount, valueCellEdges, true),
    valueCellDown: buildCsr(cellCount, valueCellEdges, false),
    allCellUp: buildCsr(cellCount, allCellEdges, true),
    allCellDown: buildCsr(cellCount, allCellEdges, false),
    connectors,
    connectorOffset,
    connectorRelation,
    ...groupConnectors(connectors, connectorRelation, kinds)
  }
}
