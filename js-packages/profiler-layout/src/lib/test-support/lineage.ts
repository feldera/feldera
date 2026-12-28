// Builders of lineage JSON for tests: small hand-made graphs and seeded random graphs.

import type {
  Lineage,
  LineageConnector,
  LineageEdge,
  LineageRelationKind
} from '../functions/lineage/types'

/** The kind code table that the compiler writes, and the version of the format. */
export const LINEAGE_V1 = {
  version: [1, 0],
  kinds: ['D:I', 'D:T', 'D:A', 'I:C', 'I:F', 'I:J', 'I:G', 'I:S', 'I:W']
}

/** A relation with its upstream columns per column, its row edges and its connectors. */
export interface RelationSpec {
  name: string
  kind: LineageRelationKind
  /** Column name and its upstream columns as `[relation, column]`. */
  columns?: Array<[string, Array<[number, number]>]>
  rows?: Array<[number, number]>
  connectors?: LineageConnector[]
}

/** Lineage JSON of `specs`. `withConnectors: false` writes no `connectors` field. */
export const lineageOf = (specs: RelationSpec[], withConnectors = true): Lineage => {
  const edge = ([r, c]: [number, number]): LineageEdge => [r, c]
  return {
    ...LINEAGE_V1,
    relations: specs.map((s) => ({
      name: s.name,
      kind: s.kind,
      columns: (s.columns ?? []).map(([name]) => name)
    })),
    columns: specs.map((s) => (s.columns ?? []).map(([, up]) => up.map(edge))),
    rows: specs.map((s) => (s.rows ?? []).map(edge)),
    ...(withConnectors ? { connectors: specs.map((s) => s.connectors ?? []) } : {})
  }
}

export const connector = (
  name: string,
  transport: string,
  endpoint?: string | null,
  origin?: string | null
): LineageConnector => ({
  name,
  transport,
  external: true,
  endpoint,
  ...(origin === undefined ? {} : { origin })
})

/**
 * Origins of the random connectors: a few shared clusters, and no origin. A connector gets its origin
 * by index and not from `next()`, so the origins do not change the random sequence of a seed.
 */
const RANDOM_ORIGINS = ['kafka://a', 'kafka://b', 'kafka://c', null]

/** Seeded pseudo random numbers in [0, 1) (mulberry32), so that a failing seed can run again. */
export const random = (seed: number) => {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

/** A random lineage and its column edges as a plain list, for brute-force checks. */
export interface RandomLineage {
  lineage: Lineage
  /** `[upstream relation, upstream column, relation, column]` for each column edge. */
  columnEdges: Array<[number, number, number, number]>
  /** `[upstream relation, upstream column, relation]` for each row edge. */
  rowEdges: Array<[number, number, number]>
}

/**
 * A random lineage of `relationCount` relations. With `isAcyclic`, an edge goes only from a
 * lower to a higher relation index. Else it can go anywhere, also to its own relation.
 */
export const randomLineage = (
  seed: number,
  relationCount: number,
  { isAcyclic = true, edgeRate = 0.15, connectorRate = 0.3 } = {}
): RandomLineage => {
  const next = random(seed)
  const pick = (n: number) => Math.floor(next() * n)
  const kinds: LineageRelationKind[] = ['table', 'view', 'local_view']
  const columnCounts = Array.from({ length: relationCount }, () => pick(4))
  const columnEdges: RandomLineage['columnEdges'] = []
  const rowEdges: RandomLineage['rowEdges'] = []
  // An upstream column of relation `r`, or null when no relation can be upstream of `r`.
  const upstreamOf = (r: number): [number, number] | null => {
    const limit = isAcyclic ? r : relationCount
    const candidates: number[] = []
    for (let u = 0; u < limit; u++) {
      if (columnCounts[u] > 0) {
        candidates.push(u)
      }
    }
    if (candidates.length === 0) {
      return null
    }
    const u = candidates[pick(candidates.length)]
    return [u, pick(columnCounts[u])]
  }
  const specs: RelationSpec[] = Array.from({ length: relationCount }, (_, r) => {
    const kind = r === 0 ? 'table' : kinds[pick(3)]
    const isSource = kind === 'table'
    const columns: RelationSpec['columns'] = Array.from({ length: columnCounts[r] }, (_, c) => {
      const up: Array<[number, number]> = []
      for (let i = 0; !isSource && i < 3; i++) {
        const u = next() < edgeRate * 3 ? upstreamOf(r) : null
        if (u) {
          up.push(u)
          columnEdges.push([u[0], u[1], r, c])
        }
      }
      return [`c${c}`, up]
    })
    const rows: Array<[number, number]> = []
    if (!isSource && next() < edgeRate) {
      const u = upstreamOf(r)
      if (u) {
        rows.push(u)
        rowEdges.push([u[0], u[1], r])
      }
    }
    const connectorCount = kind !== 'local_view' && next() < connectorRate ? 1 + pick(2) : 0
    return {
      name: `${kind}_${r}`,
      kind,
      columns,
      rows,
      connectors: Array.from({ length: connectorCount }, (_, i) =>
        connector(
          `${kind}_${r}_conn${i}`,
          kind === 'table' ? 'kafka_input' : 'kafka_output',
          undefined,
          RANDOM_ORIGINS[(r + i) % RANDOM_ORIGINS.length]
        )
      )
    }
  })
  return { lineage: lineageOf(specs), columnEdges, rowEdges }
}

/** Nodes reachable from `start` over `next`, without `start` unless a cycle leads back to it. */
export const reachable = <T>(start: T, next: (node: T) => T[]): Set<T> => {
  const seen = new Set<T>()
  const stack = [...next(start)]
  while (stack.length > 0) {
    const node = stack.pop()!
    if (!seen.has(node)) {
      seen.add(node)
      stack.push(...next(node))
    }
  }
  return seen
}
