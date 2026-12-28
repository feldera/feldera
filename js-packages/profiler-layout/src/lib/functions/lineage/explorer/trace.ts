import { type LineageModel, reach } from './model'

const kindLabels: Record<string, string> = {
  'D:I': 'Copied',
  'D:T': 'Transformed',
  'D:A': 'Aggregated',
  'I:C': 'Condition',
  'I:F': 'Filter',
  'I:J': 'Join',
  'I:G': 'Group by',
  'I:S': 'Sort',
  'I:W': 'Window'
}

/** How a column uses another one, in words. A code from a newer compiler gives 'Used'. */
export const kindLabel = (model: LineageModel, kind: number): string => {
  const code = model.graph.edgeKinds[kind]
  return Object.hasOwn(kindLabels, code ?? '') ? kindLabels[code] : 'Used'
}

/** A value that flows from one column to another. Columns are global column ids. */
export interface ValueEdge {
  from: number
  to: number
  /** More than one if the expression uses the column in more than one way. */
  labels: string[]
}

/** A column that decides which rows a relation has. */
export interface ConditionEdge {
  from: number
  relation: number
  label: string
}

export interface ColumnTrace {
  /** Global column id to its side: -1 upstream, 0 the traced column, 1 downstream. */
  cells: Map<number, -1 | 0 | 1>
  edges: ValueEdge[]
  /** The upstream edges, nearest first, with their distance from the column. */
  steps: (ValueEdge & { distance: number })[]
  conditions: ConditionEdge[]
  /** Relations whose rows can change with the column. */
  rowsAffected: Set<number>
}

export const columnId = (model: LineageModel, relation: number, column: number) =>
  model.graph.columnOffset[relation] + column

export const columnName = (model: LineageModel, id: number) => {
  const relation = model.columnRelation[id]
  return model.graph.columns[relation][id - model.graph.columnOffset[relation]]
}

/** The columns and labels that flow into a cell, without the row node and the relation itself. */
const sourcesOf = (model: LineageModel, cell: number, relation: number) => {
  const { cellUp, cellUpKinds, columnCount } = model.graph
  const sources = new Map<number, string[]>()
  for (let i = cellUp.offsets[cell]; i < cellUp.offsets[cell + 1]; i++) {
    const from = cellUp.targets[i]
    if (from >= columnCount || model.columnRelation[from] === relation) {
      continue
    }
    const label = kindLabel(model, cellUpKinds[i])
    const labels = sources.get(from)
    if (!labels) {
      sources.set(from, [label])
    } else if (!labels.includes(label)) {
      labels.push(label)
    }
  }
  return sources
}

/** How the value of a column is made, or null for a column that uses no other column. */
export const columnLabel = (model: LineageModel, relation: number, column: number) => {
  const labels = [...sourcesOf(model, columnId(model, relation, column), relation).values()].flat()
  return labels.length ? strongestLabel(labels) : null
}

const labelOrder = ['Aggregated', 'Transformed', 'Condition', 'Used', 'Copied']
/** The label that changes the value the most. */
export const strongestLabel = (labels: string[]) =>
  labelOrder.find((label) => labels.includes(label)) ?? labels[0]

/** Follows a column to every column that it is made from, and to every column that uses it. */
export const traceColumn = (model: LineageModel, relation: number, column: number): ColumnTrace => {
  const { graph, columnRelation } = model
  const start = columnId(model, relation, column)
  const cells: ColumnTrace['cells'] = new Map([[start, 0]])
  const edges = new Map<string, ValueEdge>()
  const steps: ColumnTrace['steps'] = []

  const distance = new Map([[start, 0]])
  for (const [to, d] of distance) {
    for (const [from, labels] of sourcesOf(model, to, columnRelation[to])) {
      const edge = { from, to, labels }
      edges.set(`${from}:${to}`, edge)
      steps.push({ ...edge, distance: d + 1 })
      if (!distance.has(from)) {
        distance.set(from, d + 1)
        cells.set(from, -1)
      }
    }
  }

  const rowsAffected = new Set<number>()
  const downstream = new Set([start])
  for (const from of downstream) {
    for (let i = graph.cellDown.offsets[from]; i < graph.cellDown.offsets[from + 1]; i++) {
      const to = graph.cellDown.targets[i]
      if (to >= graph.columnCount) {
        rowsAffected.add(to - graph.columnCount)
      } else if (columnRelation[to] !== columnRelation[from]) {
        // In a recursive view, the way up can have the edge already.
        if (!edges.has(`${from}:${to}`)) {
          const labels = sourcesOf(model, to, columnRelation[to]).get(from)!
          edges.set(`${from}:${to}`, { from, to, labels })
        }
        downstream.add(to)
        if (!cells.has(to)) {
          cells.set(to, 1)
        }
      }
    }
  }
  for (const affected of [...rowsAffected]) {
    for (const next of reach(graph, affected, 'down').keys()) {
      rowsAffected.add(next)
    }
  }
  rowsAffected.delete(relation)

  const conditions: ConditionEdge[] = []
  for (const r of new Set([...distance.keys()].map((cell) => columnRelation[cell]))) {
    for (const [from, labels] of sourcesOf(model, graph.columnCount + r, r)) {
      conditions.push(...labels.map((label) => ({ from, relation: r, label })))
    }
  }
  return { cells, edges: [...edges.values()], steps, conditions, rowsAffected }
}
