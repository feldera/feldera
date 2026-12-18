import type { Lineage } from '#lib/services/manager/index.ts'

/** [startLine, startColumn, endLine, endColumn], 1-based, end column inclusive. */
export type SourceSpan = readonly [number, number, number, number]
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
  relationUp: Csr
  relationDown: Csr
  /** Column-level, from `columns` only. Over global column ids. */
  columnUp: Csr
  columnDown: Csr
}

export type LineageSelection =
  | { kind: 'relation'; relation: number }
  | { kind: 'column'; relation: number; column: number }

/** Values of the highlight arrays. Not a const enum: the build uses isolated modules. */
export const Mark = { None: 0, Related: 1, Selected: 2 } as const
export type Mark = (typeof Mark)[keyof typeof Mark]

export interface LineageHighlight {
  selection: LineageSelection | null
  /** Indexed by relation: Mark. */
  relations: Uint8Array
  /** Indexed by global column id: Mark. Null when the selection is a relation. */
  columns: Uint8Array | null
  /** Relations upstream of the selected relation (ancestors), for edge rules. */
  upstream: Uint8Array
  /** Relations downstream of the selected relation (descendants). */
  downstream: Uint8Array
}

export type LineageMode = 'simple' | 'full'

export interface RelationSizes {
  widths: Float32Array
  heights: Float32Array
}

export interface LineageSearchHit {
  relation: number
  column: number | null
  /** "relation" or "relation.column" */
  label: string
  kind: RelationKind
}

export type RelationNodeData = { relation: number }
export type PipelineNodeData = { tableCount: number; viewCount: number; localViewCount: number }

export const PIPELINE_NODE_ID = 'pipeline'
export const relationNodeId = (relation: number) => `r${relation}`
/** Returns null for the pipeline node. */
export const relationOfNodeId = (id: string): number | null =>
  id.startsWith('r') ? Number(id.slice(1)) : null

export type { Lineage }
