import { describe, expect, it } from 'vitest'
import {
  connector,
  lineageOf,
  type RandomLineage,
  randomLineage,
  reachable
} from '../../test-support/lineage'
import { parseLineage } from './graph'
import { computeHighlight, computeTableViewPairs, isEdgeHighlighted } from './reach'
import { type LineageGraph, Mark } from './types'

/** Brute-force adjacency of a random lineage, built from its edge lists and not from the CSR rows. */
const adjacency = ({ lineage, columnEdges, rowEdges }: RandomLineage) => {
  const n = lineage.relations.length
  const down = Array.from({ length: n }, () => [] as number[])
  const up = Array.from({ length: n }, () => [] as number[])
  for (const [u, , r] of columnEdges) {
    down[u].push(r)
    up[r].push(u)
  }
  for (const [u, , r] of rowEdges) {
    down[u].push(r)
    up[r].push(u)
  }
  return { down, up }
}

/**
 * Brute-force adjacency of columns and row nodes, by string keys: `c:<relation>.<column>` and
 * `r:<relation>`. A row condition goes to the row node, the row node to each column of its relation.
 */
const cellAdjacency = ({ lineage, columnEdges, rowEdges }: RandomLineage) => {
  const down = new Map<string, string[]>()
  const up = new Map<string, string[]>()
  const add = (from: string, to: string) => {
    down.set(from, [...(down.get(from) ?? []), to])
    up.set(to, [...(up.get(to) ?? []), from])
  }
  for (const [ur, uc, r, c] of columnEdges) {
    add(`c:${ur}.${uc}`, `c:${r}.${c}`)
  }
  for (const [ur, uc, r] of rowEdges) {
    add(`c:${ur}.${uc}`, `r:${r}`)
  }
  lineage.relations.forEach((relation, r) => {
    relation.columns.forEach((_, c) => add(`r:${r}`, `c:${r}.${c}`))
  })
  return { down: (key: string) => down.get(key) ?? [], up: (key: string) => up.get(key) ?? [] }
}

/** The relation of a cell key. */
const relationOfKey = (key: string) => Number(key.slice(2).split('.')[0])

const seeds = Array.from({ length: 40 }, (_, i) => i + 1)

describe('computeHighlight equals brute-force reachability', () => {
  it.each([
    ['a random DAG', true],
    ['a random graph with cycles', false]
  ])('for every relation of %s', (_name, isAcyclic) => {
    for (const seed of seeds) {
      const random = randomLineage(seed, 25, { isAcyclic })
      const graph = parseLineage(random.lineage)
      const { down, up } = adjacency(random)
      for (let s = 0; s < graph.relationCount; s++) {
        const h = computeHighlight(graph, { kind: 'relation', relation: s })
        const ups = reachable(s, (r) => up[r])
        const downs = reachable(s, (r) => down[r])
        for (let r = 0; r < graph.relationCount; r++) {
          const where = `seed ${seed}, selected ${s}, relation ${r}`
          // The selected relation is never in its own upstream or downstream, also in a cycle.
          expect(h.upstream[r], where).toBe(r !== s && ups.has(r) ? 1 : 0)
          expect(h.downstream[r], where).toBe(r !== s && downs.has(r) ? 1 : 0)
          const mark =
            r === s ? Mark.Selected : ups.has(r) || downs.has(r) ? Mark.Related : Mark.None
          expect(h.relations[r], where).toBe(mark)
        }
      }
    }
  })

  it.each([
    ['a random DAG', true],
    ['a random graph with cycles', false]
  ])('for every column of %s', (_name, isAcyclic) => {
    for (const seed of seeds) {
      const random = randomLineage(seed, 20, { isAcyclic })
      const graph = parseLineage(random.lineage)
      const { down, up } = cellAdjacency(random)
      // Indexed by global column id.
      const columnKeys = graph.columns.flatMap((columns, r) => columns.map((_, c) => `c:${r}.${c}`))
      for (let r = 0; r < graph.relationCount; r++) {
        for (let c = 0; c < graph.columns[r].length; c++) {
          const where = `seed ${seed}, column ${r}.${c}`
          const start = `c:${r}.${c}`
          const h = computeHighlight(graph, { kind: 'column', relation: r, column: c })
          const ups = reachable(start, up)
          const downs = reachable(start, down)
          const expectedColumns = columnKeys.map((key) =>
            key === start
              ? Mark.Selected
              : ups.has(key) || downs.has(key)
                ? Mark.Related
                : Mark.None
          )
          expect([...h.columns!], where).toEqual(expectedColumns)
          const relationsOf = (keys: Set<string>) =>
            Array.from({ length: graph.relationCount }, (_, x) =>
              x !== r && [...keys].some((key) => relationOfKey(key) === x) ? 1 : 0
            )
          expect([...h.upstream], where).toEqual(relationsOf(ups))
          expect([...h.downstream], where).toEqual(relationsOf(downs))
        }
      }
    }
  })
})

describe('computeHighlight of a connector group', () => {
  it.each([
    ['a random DAG', true],
    ['a random graph with cycles', false]
  ])('is the union of the reach of its relations, without them, on %s', (_name, isAcyclic) => {
    for (const seed of seeds) {
      const random = randomLineage(seed, 30, { isAcyclic })
      const graph = parseLineage(random.lineage)
      const { down, up } = adjacency(random)
      graph.groups.forEach(({ relations }, g) => {
        const h = computeHighlight(graph, { kind: 'group', group: g })
        const ups = new Set(relations.flatMap((s) => [...reachable(s, (r) => up[r])]))
        const downs = new Set(relations.flatMap((s) => [...reachable(s, (r) => down[r])]))
        for (let r = 0; r < graph.relationCount; r++) {
          const where = `seed ${seed}, group ${g}, relation ${r}`
          const isSelected = relations.includes(r)
          expect(h.selected[r], where).toBe(isSelected ? 1 : 0)
          expect(h.upstream[r], where).toBe(!isSelected && ups.has(r) ? 1 : 0)
          expect(h.downstream[r], where).toBe(!isSelected && downs.has(r) ? 1 : 0)
          const mark = isSelected || ups.has(r) || downs.has(r) ? Mark.Related : Mark.None
          expect(h.relations[r], where).toBe(mark)
        }
      })
    }
  })

  it('highlights the edges on a path to or from any relation of the group', () => {
    // t0 -> v0, t1 -> v1, and the group is on t0 and t1.
    const graph = parseLineage(
      lineageOf([
        {
          name: 't0',
          kind: 'table',
          columns: [['x', []]],
          connectors: [connector('a', 'kafka_input', null, 'kafka://k')]
        },
        {
          name: 't1',
          kind: 'table',
          columns: [['x', []]],
          connectors: [connector('b', 'kafka_input', null, 'kafka://k')]
        },
        { name: 'v0', kind: 'view', columns: [['x', [[0, 0]]]] },
        { name: 'v1', kind: 'view', columns: [['x', [[1, 0]]]] }
      ])
    )
    const h = computeHighlight(graph, { kind: 'group', group: 0 })
    expect(isEdgeHighlighted(h, 0, 2)).toBe(true)
    expect(isEdgeHighlighted(h, 1, 3)).toBe(true)
    // An edge from a downstream view back to a relation of the group is on no path from it.
    expect(isEdgeHighlighted(h, 2, 0)).toBe(false)
  })
})

describe('isEdgeHighlighted', () => {
  it('highlights an edge exactly when it is on a path to or from the selected relation', () => {
    for (const seed of seeds) {
      const random = randomLineage(seed, 20, { isAcyclic: seed % 2 === 0 })
      const graph = parseLineage(random.lineage)
      const { down } = adjacency(random)
      const reach = Array.from({ length: graph.relationCount }, (_, r) =>
        reachable(r, (x) => down[x])
      )
      for (let s = 0; s < graph.relationCount; s++) {
        const h = computeHighlight(graph, { kind: 'relation', relation: s })
        for (let i = 0; i < graph.relationEdges.length; i += 2) {
          const [u, v] = [graph.relationEdges[i], graph.relationEdges[i + 1]]
          // On a path into s: v is s or reaches s. On a path out of s: u is s or s reaches u.
          const expected = v === s || reach[v].has(s) || u === s || reach[s].has(u)
          expect(isEdgeHighlighted(h, u, v), `seed ${seed}, selected ${s}, edge ${u}>${v}`).toBe(
            expected
          )
        }
      }
    }
  })

  it('highlights no edge without a selection', () => {
    const graph = parseLineage(randomLineage(3, 10).lineage)
    const h = computeHighlight(graph, null)
    for (let i = 0; i < graph.relationEdges.length; i += 2) {
      expect(isEdgeHighlighted(h, graph.relationEdges[i], graph.relationEdges[i + 1])).toBe(false)
    }
  })

  it('does not highlight an edge between two relations that only share the selected ancestor', () => {
    // t -> a, t -> b, a -> b. Selecting a: the edge t -> b is not on a path through a.
    const graph = parseLineage(
      lineageOf([
        { name: 't', kind: 'table', columns: [['x', []]] },
        { name: 'a', kind: 'view', columns: [['x', [[0, 0]]]] },
        {
          name: 'b',
          kind: 'view',
          columns: [
            [
              'x',
              [
                [0, 0],
                [1, 0]
              ]
            ]
          ]
        }
      ])
    )
    const h = computeHighlight(graph, { kind: 'relation', relation: 1 })
    expect(isEdgeHighlighted(h, 0, 1)).toBe(true)
    expect(isEdgeHighlighted(h, 1, 2)).toBe(true)
    expect(isEdgeHighlighted(h, 0, 2)).toBe(false)
  })
})

describe('computeHighlight of special selections', () => {
  const graph = parseLineage(
    lineageOf([
      {
        name: 't',
        kind: 'table',
        columns: [['x', []]],
        connectors: [connector('in', 'kafka_input')]
      },
      { name: 'v', kind: 'view', columns: [['x', [[0, 0]]]] },
      { name: 'lonely', kind: 'view', columns: [['k', []]] }
    ])
  )

  it('marks nothing without a selection', () => {
    const h = computeHighlight(graph, null)
    expect([...h.relations]).toEqual([0, 0, 0])
    expect(h.columns).toBeNull()
  })

  it('marks only the selected column of a column with no column lineage', () => {
    const h = computeHighlight(graph, { kind: 'column', relation: 2, column: 0 })
    expect([...h.columns!]).toEqual([Mark.None, Mark.None, Mark.Selected])
  })

  it('marks the relation of a selected connector group as related, not selected', () => {
    const h = computeHighlight(graph, { kind: 'group', group: 0 })
    expect([...h.relations]).toEqual([Mark.Related, Mark.Related, Mark.None])
    expect(h.columns).toBeNull()
  })

  it('keeps the selected column of a recursive column selected', () => {
    const recursive = parseLineage(
      lineageOf([{ name: 'v', kind: 'view', columns: [['x', [[0, 0]]]] }])
    )
    const h = computeHighlight(recursive, { kind: 'column', relation: 0, column: 0 })
    expect([...h.columns!]).toEqual([Mark.Selected])
  })
})

describe('computeTableViewPairs', () => {
  it('pairs a table with each view that reads it through local views, and skips local views', () => {
    const graph = parseLineage(
      lineageOf([
        { name: 't', kind: 'table', columns: [['x', []]] },
        { name: 'lv', kind: 'local_view', columns: [['x', [[0, 0]]]] },
        { name: 'v', kind: 'view', columns: [['x', [[1, 0]]]] },
        { name: 'unused', kind: 'table', columns: [['x', []]] }
      ])
    )
    expect([...computeTableViewPairs(graph).pairs]).toEqual([0, 2])
  })

  it('does not pair a table with itself when the table is in a cycle', () => {
    // A table has no upstream in SQL, but the function must stay safe on any input.
    const graph = parseLineage(
      lineageOf([
        { name: 't', kind: 'table', columns: [['x', [[1, 0]]]] },
        { name: 'v', kind: 'view', columns: [['x', [[0, 0]]]] }
      ])
    )
    expect([...computeTableViewPairs(graph).pairs]).toEqual([0, 1])
  })
})

describe('computeHighlight of a large program', () => {
  it('parses and highlights 5000 relations in less than 2 seconds', () => {
    const { lineage } = randomLineage(11, 5000, { edgeRate: 0.3 })
    const start = performance.now()
    const graph = parseLineage(lineage)
    for (let s = 0; s < 50; s++) {
      computeHighlight(graph, { kind: 'relation', relation: s * 100 })
    }
    const columnOwner = graph.columns.findIndex((columns) => columns.length > 0)
    computeHighlight(graph, { kind: 'column', relation: columnOwner, column: 0 })
    expect(performance.now() - start).toBeLessThan(2000)
  })

  it('traces a chain of 20000 relations without a stack overflow', () => {
    const specs = Array.from({ length: 20000 }, (_, r) => ({
      name: `r${r}`,
      kind: r === 0 ? ('table' as const) : ('view' as const),
      columns: [['x', r === 0 ? [] : [[r - 1, 0]]]] as Array<[string, Array<[number, number]>]>
    }))
    const graph = parseLineage(lineageOf(specs))
    const relation = computeHighlight(graph, { kind: 'relation', relation: 19999 })
    expect(relation.upstream.reduce((a, b) => a + b, 0)).toBe(19999)
    const column = computeHighlight(graph, { kind: 'column', relation: 19999, column: 0 })
    expect(column.columns!.filter((m) => m === Mark.Related).length).toBe(19999)
  })
})
