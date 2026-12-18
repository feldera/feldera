import type { TextMeasurer } from 'virtual-flow'
import type { LineageGraph, RelationSizes } from './types.ts'

/** Pixel constants of the relation node. See the visual spec of the design. */
export const RELATION_NODE_METRICS = {
  minWidth: 200,
  maxWidth: 360,
  headerHeight: 32,
  columnRowHeight: 24,
  /** Below the last column row. Not added when the node shows no columns. */
  bottomPadding: 6,
  /** Two borders of 2px. */
  borderHeight: 4,
  /** Space around the header name: padding, icon, gaps, code button. */
  headerExtraWidth: 66,
  /** Space around a column name: padding, gap, code button. */
  columnExtraWidth: 46,
  headerFont: '600 13px "DM Sans Variable"',
  columnFont: '400 13px "DM Sans Variable"'
} as const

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
  const wanted = Math.ceil(
    Math.max(
      texts.names[relation] + m.headerExtraWidth,
      shownCount > 0 ? maxColumnName + m.columnExtraWidth : 0
    )
  )
  return {
    width: Math.min(Math.max(wanted, m.minWidth), m.maxWidth),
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
