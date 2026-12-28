import type { LayoutEdge, LayoutNode } from 'virtual-flow'
import { CONNECTOR_NODE_METRICS } from './nodeSize'
import { computeTableViewPairs } from './reach'
import {
  groupNodeId,
  type LineageGraph,
  type LineageLayout,
  PIPELINE_NODE_ID,
  type RelationSizes,
  relationNodeId
} from './types'

const REGION_WIDTH = 320
const REGION_MIN_HEIGHT = 200
/** Band at the top of the region with its label. The relations start below it. */
export const REGION_HEADER_HEIGHT = 56
/** Edges cross this gap as straight lines, one per relation. */
const COLUMN_GAP = 80
const ROW_GAP = 24

/** Between a connector group column and its relation column. */
const CONNECTOR_GAP = 48
const CONNECTOR_ROW_GAP = 8

/**
 * Top y of nodes of height `height` with the target centers `centerYs`, ascending.
 * Each node moves down as little as needed to keep `gap` below the node above it.
 */
export const spreadDown = (
  centerYs: readonly number[],
  height: number,
  gap: number,
  top: number
) => {
  const ys: number[] = []
  let nextFreeY = top
  for (const centerY of centerYs) {
    const y = Math.max(centerY - height / 2, nextFreeY)
    ys.push(y)
    nextFreeY = y + height + gap
  }
  return ys
}

/**
 * Tables on the left, views on the right, the pipeline region between them. Local views are not shown.
 * An edge joins a table to each view that reads it. Outside the region the edges of one relation overlap,
 * inside the region each edge curves from the row of its table to the row of its view.
 * Input connector groups are in a column left of the tables, output groups right of the views.
 * A group is at the mean height of its relations, and moves down when it would overlap the group above.
 */
export const buildSimpleLayout = (
  graph: LineageGraph,
  sizes: RelationSizes,
  groupWidths: Float32Array
): LineageLayout => {
  const tables: number[] = []
  const views: number[] = []
  for (let r = 0; r < graph.relationCount; r++) {
    if (graph.kinds[r] === 'table') {
      tables.push(r)
    } else if (graph.kinds[r] === 'view') {
      views.push(r)
    }
  }

  // Groups with a shown relation. Simple mode does not show local views.
  const isShown = (r: number) => graph.kinds[r] !== 'local_view'
  const inputGroups: number[] = []
  const outputGroups: number[] = []
  graph.groups.forEach((group, g) => {
    if (group.relations.some(isShown)) {
      ;(group.isInput ? inputGroups : outputGroups).push(g)
    }
  })

  // Widest node of a column, 0 for an empty column.
  const relationsWidth = (column: number[]) => Math.max(0, ...column.map((r) => sizes.widths[r]))
  const groupsWidth = (column: number[]) => Math.max(0, ...column.map((g) => groupWidths[g]))
  const inputsWidth = groupsWidth(inputGroups)
  const tablesLeft = inputsWidth > 0 ? inputsWidth + CONNECTOR_GAP : 0
  const tablesRight = tablesLeft + relationsWidth(tables)
  const regionLeft = tablesRight + COLUMN_GAP
  const regionRight = regionLeft + REGION_WIDTH
  const viewsX = regionRight + COLUMN_GAP
  const viewsRight = viewsX + relationsWidth(views)
  const outputsX = viewsRight + CONNECTOR_GAP

  const nodes: LayoutNode[] = []
  const edges: LayoutEdge[] = []
  // Center y of the row of each shown relation.
  const rowY = new Float64Array(graph.relationCount)

  // Stacks one column below the region header, returns its bottom.
  const stack = (column: number[], xOf: (width: number) => number): number => {
    let y = REGION_HEADER_HEIGHT
    for (const r of column) {
      const width = sizes.widths[r]
      const height = sizes.heights[r]
      rowY[r] = y + height / 2
      nodes.push({ id: relationNodeId(r), x: xOf(width), y, width, height })
      y += height + ROW_GAP
    }
    return y - ROW_GAP
  }
  const tablesBottom = stack(tables, (width) => tablesRight - width)
  const viewsBottom = stack(views, () => viewsX)

  // Places one column of groups and joins each group to its shown relations. Returns its bottom.
  const placeGroups = (column: number[]): number => {
    const height = CONNECTOR_NODE_METRICS.height
    const centerYOf = (g: number) => {
      const shown = graph.groups[g].relations.filter(isShown)
      return shown.reduce((sum, r) => sum + rowY[r], 0) / shown.length
    }
    const centerYs = new Map(column.map((g) => [g, centerYOf(g)]))
    const sorted = column.toSorted((a, b) => centerYs.get(a)! - centerYs.get(b)! || a - b)
    const ys = spreadDown(
      sorted.map((g) => centerYs.get(g)!),
      height,
      CONNECTOR_ROW_GAP,
      REGION_HEADER_HEIGHT
    )
    sorted.forEach((g, i) => {
      const { isInput, relations } = graph.groups[g]
      const width = groupWidths[g]
      const x = isInput ? inputsWidth - width : outputsX
      const y = ys[i]
      nodes.push({ id: groupNodeId(g), x, y, width, height })
      const groupY = y + height / 2
      for (const r of relations.filter(isShown)) {
        const [source, target] = isInput
          ? [groupNodeId(g), relationNodeId(r)]
          : [relationNodeId(r), groupNodeId(g)]
        // Edges end at the side of the relation node that faces the group.
        const relationX = isInput ? tablesRight - sizes.widths[r] : viewsX + sizes.widths[r]
        edges.push({
          id: `${source}>${target}`,
          source,
          target,
          points: isInput
            ? [x + width, groupY, relationX, rowY[r]]
            : [relationX, rowY[r], x, groupY],
          isBackEdge: false
        })
      }
    })
    return sorted.length > 0 ? ys.at(-1)! + height : 0
  }
  const inputsBottom = placeGroups(inputGroups)
  const outputsBottom = placeGroups(outputGroups)

  const hasEdge = new Uint8Array(graph.relationCount)
  const rowOnlyEdgeIds = new Set<string>()
  const { pairs, isRowOnly } = computeTableViewPairs(graph)
  for (let i = 0; i < pairs.length; i += 2) {
    const [table, view] = [pairs[i], pairs[i + 1]]
    hasEdge[table] = 1
    hasEdge[view] = 1
    const id = `${relationNodeId(table)}>${relationNodeId(view)}`
    if (isRowOnly[i / 2] === 1) {
      rowOnlyEdgeIds.add(id)
    }
    edges.push({
      id,
      source: relationNodeId(table),
      target: relationNodeId(view),
      points: [
        tablesRight,
        rowY[table],
        regionLeft,
        rowY[table],
        regionRight,
        rowY[view],
        viewsX,
        rowY[view]
      ],
      isBackEdge: false
    })
  }
  // A relation without a partner still shows that it enters or leaves the pipeline.
  for (const table of tables) {
    if (!hasEdge[table]) {
      edges.push({
        id: `${relationNodeId(table)}>${PIPELINE_NODE_ID}`,
        source: relationNodeId(table),
        target: PIPELINE_NODE_ID,
        points: [tablesRight, rowY[table], regionLeft, rowY[table]],
        isBackEdge: false
      })
    }
  }
  for (const view of views) {
    if (!hasEdge[view]) {
      edges.push({
        id: `${PIPELINE_NODE_ID}>${relationNodeId(view)}`,
        source: PIPELINE_NODE_ID,
        target: relationNodeId(view),
        points: [regionRight, rowY[view], viewsX, rowY[view]],
        isBackEdge: false
      })
    }
  }

  const regionHeight = Math.max(
    tablesBottom + ROW_GAP,
    viewsBottom + ROW_GAP,
    inputsBottom + ROW_GAP,
    outputsBottom + ROW_GAP,
    REGION_MIN_HEIGHT
  )
  nodes.push({
    id: PIPELINE_NODE_ID,
    x: regionLeft,
    y: 0,
    width: REGION_WIDTH,
    height: regionHeight
  })

  const outputsWidth = groupsWidth(outputGroups)
  const right =
    outputsWidth > 0 ? outputsX + outputsWidth : views.length > 0 ? viewsRight : regionRight
  return {
    nodes,
    edges,
    bounds: { x: 0, y: 0, width: right, height: regionHeight },
    rowOnlyEdgeIds
  }
}
