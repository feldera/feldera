import type { TextMeasurer } from 'virtual-flow'
import { groupLabel } from './connectors'
import type { LineageGraph, RelationSizes } from './types'

/** Pixel constants of the relation node. */
export const RELATION_NODE_METRICS = {
  minWidth: 200,
  /** Limits the width that the column names need. The relation name is never truncated. */
  maxWidth: 360,
  headerHeight: 32,
  columnRowHeight: 24,
  /** The column filter row of the expanded node, under the header. */
  filterRowHeight: 32,
  /** The expanded node shows this many column rows, and scrolls to the others. */
  expandedMaxRows: 20,
  /** Below the last column row. Not added when the node shows no columns. */
  bottomPadding: 6,
  /** Two borders of 2px. */
  borderHeight: 4,
  /** Space around the header name: borders, padding, gap, code button. */
  headerExtraWidth: 54,
  /** The "reads itself" icon and its gap. */
  selfLoopIconWidth: 18,
  /** Space around a column name: borders, padding, gap, code button. */
  columnExtraWidth: 50,
  headerFont: '600 13px "DM Sans Variable"',
  columnFont: '400 13px "DM Sans Variable"'
} as const

/** Pixel constants of the connector group node. */
export const CONNECTOR_NODE_METRICS = {
  height: 40,
  minWidth: 96,
  /** Longer labels are truncated. */
  maxWidth: 220,
  /** Space around the label: borders, padding, icon, gap. */
  extraWidth: 60,
  /** Space around the digits of the connector count badge, and its gap. */
  badgeExtraWidth: 18,
  font: '500 12px "DM Sans Variable"'
} as const

/** Node widths of every connector group, indexed by group. A group of more than one connector shows its count. */
export const measureGroupWidths = (graph: LineageGraph, measure: TextMeasurer): Float32Array => {
  const m = CONNECTOR_NODE_METRICS
  return Float32Array.from(graph.groups, ({ connectors }, g) => {
    const badgeWidth =
      connectors.length > 1 ? measure.measure(String(connectors.length)) + m.badgeExtraWidth : 0
    const width = measure.measure(groupLabel(graph, g)) + m.extraWidth + badgeWidth
    return Math.ceil(Math.min(Math.max(width, m.minWidth), m.maxWidth))
  })
}

/** Text widths of the relation names and of the column names, measured once. */
export interface RelationTextWidths {
  /** Indexed by relation. */
  names: Float32Array
  /** Indexed by global column id. */
  columns: Float32Array
}

export const measureRelationTexts = (
  graph: LineageGraph,
  measureHeader: TextMeasurer,
  measureColumn: TextMeasurer
): RelationTextWidths => {
  const names = new Float32Array(graph.relationCount)
  const columns = new Float32Array(graph.columnCount)
  for (let r = 0; r < graph.relationCount; r++) {
    names[r] = measureHeader.measure(graph.names[r])
    graph.columns[r].forEach((column, c) => {
      columns[graph.columnOffset[r] + c] = measureColumn.measure(column)
    })
  }
  return { names, columns }
}

/** Size of the node of `relation` when it shows the columns for which `isShown(globalColumnId)` is true. */
export const relationNodeSize = (
  graph: LineageGraph,
  texts: RelationTextWidths,
  relation: number,
  isShown: (globalColumnId: number) => boolean
): { width: number; height: number } => {
  const m = RELATION_NODE_METRICS
  let shownCount = 0
  let maxColumnName = 0
  for (let g = graph.columnOffset[relation]; g < graph.columnOffset[relation + 1]; g++) {
    if (isShown(g)) {
      shownCount++
      maxColumnName = Math.max(maxColumnName, texts.columns[g])
    }
  }
  const headerWidth =
    texts.names[relation] +
    m.headerExtraWidth +
    (graph.hasSelfLoop[relation] ? m.selfLoopIconWidth : 0)
  const columnsWidth = shownCount > 0 ? maxColumnName + m.columnExtraWidth : 0
  return {
    width: Math.ceil(Math.max(headerWidth, Math.min(columnsWidth, m.maxWidth), m.minWidth)),
    height:
      m.headerHeight +
      (shownCount > 0 ? m.columnRowHeight * shownCount + m.bottomPadding : 0) +
      m.borderHeight
  }
}

/** Node sizes of every relation, indexed by relation. `shownColumns` is indexed by global column id; null shows no columns. */
export const computeRelationSizes = (
  graph: LineageGraph,
  texts: RelationTextWidths,
  shownColumns: Uint8Array | null
): RelationSizes => {
  const isShown = (g: number) => shownColumns !== null && shownColumns[g] !== 0
  const widths = new Float32Array(graph.relationCount)
  const heights = new Float32Array(graph.relationCount)
  for (let r = 0; r < graph.relationCount; r++) {
    const size = relationNodeSize(graph, texts, r, isShown)
    widths[r] = size.width
    heights[r] = size.height
  }
  return { widths, heights }
}
