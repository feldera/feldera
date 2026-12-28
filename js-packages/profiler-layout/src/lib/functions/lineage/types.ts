/*
 * The lineage JSON, a copy of the OpenAPI `Lineage` schema of the pipeline manager.
 * web-console checks that the generated type can be assigned to `Lineage`.
 * The format rules are in the module documentation of `crates/ir/src/lineage.rs`.
 */

import type { GraphLayout } from 'virtual-flow'

/** `[major, minor]`. An open tuple. */
export type LineageVersion = Array<number>

/** A kind code `<type>:<subtype>`, such as `D:I`. */
export type LineageKind = string

/** An upstream column: `[relation index, column index, kind index?]`. An open tuple. */
export type LineageEdge = Array<number>

/**
 * A source range, `[start line, start column, end line minus start line, end column]`. An open
 * tuple. The start line of a column span is relative. `decodeRelationSpans` gives absolute `SourceSpan`s.
 */
export type LineageSpan = Array<number>

/** `table`, `view`, `local_view` or `system`. Open: other values can come later. */
export type LineageRelationKind = string

export type LineageRelation = {
  /** Parallel to `columns`. Empty when the compiler gives no source positions. */
  column_spans?: Array<LineageSpan | null>
  columns: Array<string>
  kind: LineageRelationKind
  name: string
  span?: LineageSpan | null
}

/** A connector of a relation. */
export type LineageConnector = {
  endpoint?: string | null
  /** False for the transports that make the data inside the pipeline, such as `datagen`. */
  external: boolean
  format?: string | null
  labels?: Array<string>
  name: string
  /**
   * The external system, such as `kafka://<hosts>` or `s3://<bucket>`. Connectors with the same
   * direction and origin are one node. Absent when the compiler does not know the system.
   */
  origin?: string | null
  span?: LineageSpan | null
  transport: string
}

/** Lineage of all relations of a program. */
export type Lineage = {
  /** Parallel to `relations`. Item `[r][c]` holds the upstream columns of column `c` of relation `r`. */
  columns: Array<Array<Array<LineageEdge>>>
  /** Parallel to `relations`: the connectors of each relation. */
  connectors?: Array<Array<LineageConnector>>
  /** The kind code table. Edges point into it. */
  kinds: Array<LineageKind>
  relations: Array<LineageRelation>
  /** Parallel to `relations`: the upstream columns that decide which rows a relation contains. */
  rows: Array<Array<LineageEdge>>
  /**
   * Pairs `[view, source]`: the view reads the source, but no item of `columns` or `rows` comes from it,
   * for example `SELECT COUNT(*) FROM source`. Absent when there are none.
   */
  row_only_reads?: Array<Array<number>>
  /** Required. A reader refuses a major version that it does not know. */
  version: LineageVersion
}

/** Absolute: [startLine, startColumn, endLine, endColumn], 1-based, end column inclusive. */
export type SourceSpan = readonly [number, number, number, number]
/** The kinds that the UI shows. A `system` relation shows as a view. */
export type RelationKind = 'table' | 'view' | 'local_view'

/** Compressed sparse rows: the neighbours of i are targets[offsets[i] .. offsets[i + 1]). */
export interface Csr {
  offsets: Int32Array
  targets: Int32Array
}

export interface LineageGraph {
  relationCount: number
  names: string[]
  kinds: RelationKind[]
  columns: string[][]
  relationSpans: (SourceSpan | null)[]
  columnSpans: (SourceSpan | null)[][]
  /** Length relationCount + 1. Global column id of (r, c) = columnOffset[r] + c. */
  columnOffset: Int32Array
  columnCount: number
  /** Relation r reads itself (recursive view). */
  hasSelfLoop: Uint8Array
  /** Relation-level edges from `columns` and `rows`, no duplicates, no self loops. Flat [source, target, ...], source is upstream. */
  relationEdges: Int32Array
  /**
   * Parallel to the pairs of `relationEdges`: 1 if the pair has a column edge or a GROUP BY key (`I:G`) row edge.
   * The other pairs, and all of `rowOnlyEdges`, only decide which rows the target has. They are drawn dashed.
   */
  isValueEdge: Uint8Array
  /** Over the pairs of `relationEdges` that `isValueEdge` marks. */
  valueRelationUp: Csr
  valueRelationDown: Csr
  /** Relation-level edges from `row_only_reads` that are not in `relationEdges`, no self loops. Flat [source, target, ...]. */
  rowOnlyEdges: Int32Array
  /** Over `relationEdges` and `rowOnlyEdges` together. */
  allRelationUp: Csr
  allRelationDown: Csr
  /**
   * Cell-level edges, for a column selection. Cells are the global column ids, then the row node
   * of each relation at `columnCount + r`. Edges: a value source to its column (`columns`), a row
   * condition to the row node of its relation (`rows`), and a row node to each column of its relation.
   */
  cellUp: Csr
  cellDown: Csr
  /** Parallel to `cellUp.targets`: an index into `edgeKinds`. An edge from a row node to its columns has no meaning here. */
  cellUpKinds: Uint16Array
  /** The kind codes of the lineage, such as `D:I`. */
  edgeKinds: readonly LineageKind[]
  /** `cellUp` and `cellDown` without the row edges that only decide rows: only the GROUP BY (`I:G`) row edges stay. */
  valueCellUp: Csr
  valueCellDown: Csr
  /** `cellUp` and `cellDown` plus the row-only edges, from the row node of the source to the row node of the view. */
  allCellUp: Csr
  allCellDown: Csr
  /** Connectors of every relation. The connectors of r are connectors[connectorOffset[r] .. connectorOffset[r + 1]). */
  connectors: LineageConnector[]
  /** Length relationCount + 1. */
  connectorOffset: Int32Array
  /** Indexed by connector: the relation that owns it. A connector of a table is an input, of a view an output. */
  connectorRelation: Int32Array
  /** Connectors with the same direction and origin, in the order of their first connector. */
  groups: ConnectorGroup[]
  /** Indexed by connector: its group. */
  connectorGroup: Int32Array
}

/** One node of the diagram: the connectors that read or write one external system. */
export interface ConnectorGroup {
  /** Null for a connector with no origin, which is a group of one. */
  origin: string | null
  isInput: boolean
  /** Connector indexes, ascending. */
  connectors: number[]
  /** The relations of the connectors, ascending, without repeats. */
  relations: number[]
}

export type LineageSelection =
  | { kind: 'relation'; relation: number }
  | { kind: 'column'; relation: number; column: number }
  /** Traces the lineage of all relations of the group. */
  | { kind: 'group'; group: number }

/** Values of the highlight arrays. Not a const enum, because the build uses isolated modules. */
export const Mark = { None: 0, Related: 1, Selected: 2 } as const
export type Mark = (typeof Mark)[keyof typeof Mark]

export interface LineageHighlight {
  selection: LineageSelection | null
  /** Indexed by relation: 1 for the relations that the trace starts from. These are the selected relation, the relation of the selected column, or the relations of the selected group. */
  selected: Uint8Array
  /** Indexed by relation: Mark. */
  relations: Uint8Array
  /** Indexed by global column id: Mark. Null when the selection is a relation. */
  columns: Uint8Array | null
  /** Indexed by relation: 1 for the ancestors of the selected relations. The selected relations are not marked. */
  upstream: Uint8Array
  /** Indexed by relation: 1 for the descendants of the selected relations. The selected relations are not marked. */
  downstream: Uint8Array
  /** Relations upstream only through edges that only decide rows. */
  rowOnlyUpstream: Uint8Array
  /** Relations downstream only through edges that only decide rows. */
  rowOnlyDownstream: Uint8Array
}

/** Step: the diagram shows only the nodes that the user revealed, see `step.ts`. */
export type LineageMode = 'step' | 'simple' | 'full'
/** The mode of a new diagram, when no mode is stored. */
export const DEFAULT_LINEAGE_MODE: LineageMode = 'step'

/** A layout of the lineage diagram. */
export interface LineageLayout extends GraphLayout {
  /** Edges that only decide which rows the target has. They are drawn dashed. */
  rowOnlyEdgeIds: ReadonlySet<string>
}

export interface RelationSizes {
  widths: Float32Array
  heights: Float32Array
}

export interface LineageSearchHit {
  /** The selection that a pick of the hit makes. */
  selection: LineageSelection
  /** "relation", "relation.column", "relation.connector" or the origin of a connector group */
  label: string
  /** The icon of a relation kind, or of the transport of a connector group. */
  icon: { kind: RelationKind } | { transport: string }
}

export type RelationNodeData = { relation: number }
export type ConnectorNodeData = { group: number }
export type PipelineNodeData = { tableCount: number; viewCount: number; localViewCount: number }

export const PIPELINE_NODE_ID = 'pipeline'
export const relationNodeId = (relation: number) => `r${relation}`
export const groupNodeId = (group: number) => `g${group}`
/** Returns null for the pipeline node and the connector group nodes. */
export const relationOfNodeId = (id: string): number | null =>
  id.startsWith('r') ? Number(id.slice(1)) : null
/** Returns null for the pipeline node and the relation nodes. */
export const groupOfNodeId = (id: string): number | null =>
  id.startsWith('g') ? Number(id.slice(1)) : null

/** Node of the selected relation or connector group. */
export const selectionNodeId = (selection: LineageSelection) =>
  selection.kind === 'group' ? groupNodeId(selection.group) : relationNodeId(selection.relation)
