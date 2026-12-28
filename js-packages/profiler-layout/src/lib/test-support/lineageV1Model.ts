// A seeded generator of valid v1 lineage JSON, with the values that a reader must give back.

import type {
  Lineage,
  LineageConnector,
  LineageEdge,
  LineageSpan
} from '../functions/lineage/types'
import { LINEAGE_V1, random } from './lineage'

type Span = [number, number, number, number]

export interface V1Model {
  lineage: Lineage
  /** The same lineage with no trailing extra tuple items and no kind indexes. */
  plain: Lineage
  /** Absolute spans that the reader must give back. */
  relationSpans: Array<Span | null>
  columnSpans: Array<Array<Span | null>>
  /** `[upstream relation, upstream column, relation, column]` of each column edge. */
  columnEdges: Array<[number, number, number, number]>
  /** `[upstream relation, upstream column, relation]` of each row edge. */
  rowEdges: Array<[number, number, number]>
  /** `[view, source]` of each row-only read. */
  rowOnlyReads: Array<[number, number]>
}

const clone = <T>(value: T): T => JSON.parse(JSON.stringify(value))

/**
 * A random valid lineage of format version 1. It has columns with no edges, relations with no
 * columns, kind indexes up to the last valid one, null and negative relative spans, row-only
 * reads, connectors and extra trailing tuple items.
 */
export const randomV1Model = (seed: number): V1Model => {
  const next = random(seed)
  const pick = (n: number) => Math.floor(next() * n)
  const kinds = [...LINEAGE_V1.kinds, 'D:NEW', 'I:NEW']
  const relationCount = pick(7)
  const columnCounts = Array.from({ length: relationCount }, () => pick(5))
  const connectorLists: LineageConnector[][] = []
  const model: V1Model = {
    lineage: {
      version: [1, pick(3)],
      kinds,
      relations: [],
      columns: [],
      rows: [],
      connectors: connectorLists
    },
    plain: undefined as never,
    relationSpans: [],
    columnSpans: [],
    columnEdges: [],
    rowEdges: [],
    rowOnlyReads: []
  }
  const { lineage } = model
  const extras = (): number[] => (next() < 0.3 ? [pick(9), 'later' as never] : [])
  const upstream = (): [number, number] | null => {
    const candidates = columnCounts.flatMap((n, r) => (n > 0 ? [r] : []))
    if (candidates.length === 0) {
      return null
    }
    const r = candidates[pick(candidates.length)]
    return [r, pick(columnCounts[r])]
  }
  // An edge has no kind index, or one in `0..kinds.length - 1`, and maybe extra items.
  const edgeTo = ([r, c]: [number, number]): LineageEdge => {
    const kind = next() < 0.5 ? [] : [pick(kinds.length)]
    const trailing = kind.length === 0 ? [] : extras()
    return [r, c, ...kind, ...trailing]
  }
  const span = (line: number, relative: boolean, previous: number): [Span, LineageSpan] => {
    const startColumn = 1 + pick(40)
    const delta = pick(4)
    const endColumn = 1 + pick(40)
    const wireLine = relative ? line - previous : line
    return [
      [line, startColumn, line + delta, endColumn],
      [wireLine, startColumn, delta, endColumn, ...extras()]
    ]
  }

  for (let r = 0; r < relationCount; r++) {
    const kind = ['table', 'view', 'local_view', 'system', 'later_kind'][pick(5)]
    const hasSpan = next() < 0.7
    let relationSpan: Span | null = null
    let wireSpan: LineageSpan | null = null
    if (hasSpan) {
      ;[relationSpan, wireSpan] = span(1 + pick(50), false, 0)
    }
    // Absolute start lines are at least 1, and relative lines can be negative or 0.
    let previous = relationSpan ? relationSpan[0] : 0
    const columnSpans: Array<Span | null> = []
    const wireColumnSpans: Array<LineageSpan | null> = []
    for (let c = 0; c < columnCounts[r]; c++) {
      if (next() < 0.3) {
        columnSpans.push(null)
        wireColumnSpans.push(null)
        continue
      }
      const [absolute, wire] = span(1 + pick(50), true, previous)
      previous = absolute[0]
      columnSpans.push(absolute)
      wireColumnSpans.push(wire)
    }
    const hasColumnSpans = hasSpan || next() < 0.5
    lineage.relations.push({
      name: `rel_${r}`,
      kind,
      columns: Array.from({ length: columnCounts[r] }, (_, c) => `c${c}`),
      ...(wireSpan ? { span: wireSpan } : {}),
      ...(hasColumnSpans ? { column_spans: wireColumnSpans } : {})
    })
    model.relationSpans.push(relationSpan)
    model.columnSpans.push(hasColumnSpans ? columnSpans : columnSpans.map(() => null))
    lineage.columns.push(
      Array.from({ length: columnCounts[r] }, (_, c) =>
        Array.from({ length: pick(4) }, () => upstream()).flatMap((u) => {
          if (!u) {
            return []
          }
          model.columnEdges.push([u[0], u[1], r, c])
          return [edgeTo(u)]
        })
      )
    )
    lineage.rows.push(
      Array.from({ length: pick(3) }, () => upstream()).flatMap((u) => {
        if (!u) {
          return []
        }
        model.rowEdges.push([u[0], u[1], r])
        return [edgeTo(u)]
      })
    )
    connectorLists.push(
      Array.from(
        { length: pick(3) },
        (_, i): LineageConnector => ({
          name: `rel_${r}_c${i}`,
          transport: 'kafka_input',
          external: true,
          ...(next() < 0.5 ? { origin: `kafka://${pick(2)}` } : {})
        })
      )
    )
  }
  if (relationCount > 0 && next() < 0.7) {
    lineage.row_only_reads = Array.from({ length: pick(5) }, () => {
      const read: [number, number] = [pick(relationCount), pick(relationCount)]
      model.rowOnlyReads.push(read)
      return [...read, ...extras()] as number[]
    })
  }
  model.plain = clone(lineage)
  const trim = (items: number[]) => items.slice(0, 2)
  model.plain.version = [1, 0]
  model.plain.columns = model.plain.columns.map((relation) =>
    relation.map((edges) => edges.map(trim))
  )
  model.plain.rows = model.plain.rows.map((edges) => edges.map(trim))
  model.plain.row_only_reads = model.plain.row_only_reads?.map(trim)
  for (const relation of model.plain.relations) {
    relation.span = relation.span?.slice(0, 4)
    relation.column_spans = relation.column_spans?.map((span) => span?.slice(0, 4) ?? null)
  }
  return model
}
