import type { TextMeasurer } from 'virtual-flow'
import type { LineageGraph, RelationSizes } from './types.ts'

/** Pixel constants of the relation node. See the visual spec of the design. */
export const RELATION_NODE_METRICS = {
  minWidth: 200,
  maxWidth: 360,
  headerHeight: 32,
  columnRowHeight: 24,
  bottomPadding: 6,
  /** Two borders of 2px. */
  borderHeight: 4,
  /** Space around the header name: padding, icon, gaps, code button. */
  headerExtraWidth: 66,
  /** Space around a column name: padding, gap, code button. */
  columnExtraWidth: 46,
  headerFont: '600 13px "DM Sans Variable"',
  columnFont: '400 12px "DM Sans Variable"'
} as const

/** Node sizes of every relation, indexed by relation. */
export const measureRelationSizes = (
  graph: LineageGraph,
  measureHeader: TextMeasurer,
  measureColumn: TextMeasurer
): RelationSizes => {
  const m = RELATION_NODE_METRICS
  const widths = new Float32Array(graph.relationCount)
  const heights = new Float32Array(graph.relationCount)
  for (let r = 0; r < graph.relationCount; r++) {
    let maxColumnName = 0
    for (const column of graph.columns[r]) {
      maxColumnName = Math.max(maxColumnName, measureColumn.measure(column))
    }
    const wanted = Math.ceil(
      Math.max(
        measureHeader.measure(graph.names[r]) + m.headerExtraWidth,
        maxColumnName + m.columnExtraWidth
      )
    )
    widths[r] = Math.min(Math.max(wanted, m.minWidth), m.maxWidth)
    heights[r] =
      m.headerHeight +
      m.columnRowHeight * graph.columns[r].length +
      m.bottomPadding +
      m.borderHeight
  }
  return { widths, heights }
}
