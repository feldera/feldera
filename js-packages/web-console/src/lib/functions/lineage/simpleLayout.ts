import type { GraphLayout, LayoutEdge, LayoutNode } from 'virtual-flow'
import { type LineageGraph, PIPELINE_NODE_ID, type RelationSizes, relationNodeId } from './types.ts'

const PIPELINE_WIDTH = 240
const PIPELINE_MIN_HEIGHT = 200
const COLUMN_GAP = 160
const ROW_GAP = 24

/** Tables on the left, one pipeline node in the middle, views on the right. Local views are not shown. */
export const buildSimpleLayout = (graph: LineageGraph, sizes: RelationSizes): GraphLayout => {
  const tables: number[] = []
  const views: number[] = []
  for (let r = 0; r < graph.relationCount; r++) {
    if (graph.kinds[r] === 'table') {
      tables.push(r)
    } else if (graph.kinds[r] === 'view') {
      views.push(r)
    }
  }

  const maxTableWidth = Math.max(0, ...tables.map((r) => sizes.widths[r]))
  const pipelineX = maxTableWidth + COLUMN_GAP
  const viewsX = pipelineX + PIPELINE_WIDTH + COLUMN_GAP

  const nodes: LayoutNode[] = []
  const edges: LayoutEdge[] = []

  // Stacks one column, returns its height.
  const stack = (
    column: number[],
    xOf: (width: number) => number,
    edgeOf: (node: LayoutNode) => LayoutEdge
  ): number => {
    let y = 0
    for (const r of column) {
      const width = sizes.widths[r]
      const height = sizes.heights[r]
      const node = { id: relationNodeId(r), x: xOf(width), y, width, height }
      nodes.push(node)
      edges.push(edgeOf(node))
      y += height + ROW_GAP
    }
    return Math.max(0, y - ROW_GAP)
  }

  const tablesHeight = stack(
    tables,
    (width) => maxTableWidth - width,
    (node) => ({
      id: `${node.id}>${PIPELINE_NODE_ID}`,
      source: node.id,
      target: PIPELINE_NODE_ID,
      points: [node.x + node.width, node.y + node.height / 2, pipelineX, node.y + node.height / 2],
      isBackEdge: false
    })
  )
  const viewsHeight = stack(
    views,
    () => viewsX,
    (node) => ({
      id: `${PIPELINE_NODE_ID}>${node.id}`,
      source: PIPELINE_NODE_ID,
      target: node.id,
      points: [
        pipelineX + PIPELINE_WIDTH,
        node.y + node.height / 2,
        node.x,
        node.y + node.height / 2
      ],
      isBackEdge: false
    })
  )

  const pipelineHeight = Math.max(tablesHeight, viewsHeight, PIPELINE_MIN_HEIGHT)
  nodes.push({
    id: PIPELINE_NODE_ID,
    x: pipelineX,
    y: 0,
    width: PIPELINE_WIDTH,
    height: pipelineHeight
  })

  const rightEdge =
    views.length > 0
      ? viewsX + Math.max(...views.map((r) => sizes.widths[r]))
      : pipelineX + PIPELINE_WIDTH
  return { nodes, edges, bounds: { x: 0, y: 0, width: rightEdge, height: pipelineHeight } }
}
