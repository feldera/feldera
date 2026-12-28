import { describe, expect, it } from 'vitest'
import { randomV1Model } from '../../test-support/lineageV1Model'
import { parseLineage } from './graph'
import type { Csr, LineageGraph } from './types'

const SEEDS = 300

const rowsOf = (csr: Csr) =>
  Array.from({ length: csr.offsets.length - 1 }, (_, i) =>
    [...csr.targets.subarray(csr.offsets[i], csr.offsets[i + 1])].sort((a, b) => a - b)
  )
const pairsOf = (flat: Int32Array) =>
  Array.from({ length: flat.length / 2 }, (_, i) => `${flat[2 * i]}>${flat[2 * i + 1]}`).sort()
const unique = <T>(items: T[]) => [...new Set(items)].sort()

describe('parseLineage on random valid v1 lineages', () => {
  const eachSeed = (check: (seed: number, model: ReturnType<typeof randomV1Model>) => void) => {
    for (let seed = 1; seed <= SEEDS; seed++) {
      try {
        check(seed, randomV1Model(seed))
      } catch (e) {
        throw new Error(`Failed for seed ${seed}: ${e instanceof Error ? e.message : e}`, {
          cause: e
        })
      }
    }
  }

  it('gives the cell edges of the input, each to an existing cell', () => {
    eachSeed((_seed, model) => {
      const graph = parseLineage(model.lineage)
      const { columnOffset, columnCount, relationCount } = graph
      const cell = (r: number, c: number) => columnOffset[r] + c
      // Cell edges are not deduplicated: each input edge is one entry.
      const expectedUp: number[][] = Array.from({ length: columnCount + relationCount }, () => [])
      for (const [ur, uc, r, c] of model.columnEdges) {
        expectedUp[cell(r, c)].push(cell(ur, uc))
      }
      for (const [ur, uc, r] of model.rowEdges) {
        expectedUp[columnCount + r].push(cell(ur, uc))
      }
      for (let r = 0; r < relationCount; r++) {
        for (let g = columnOffset[r]; g < columnOffset[r + 1]; g++) {
          expectedUp[g].push(columnCount + r)
        }
      }
      expect(rowsOf(graph.cellUp)).toEqual(expectedUp.map((row) => row.sort((a, b) => a - b)))
      expect(graph.cellUp.targets.every((t) => t >= 0 && t < columnCount + relationCount)).toBe(
        true
      )
      expect(graph.cellDown.targets.length).toBe(graph.cellUp.targets.length)
    })
  })

  it('gives the relation edges with duplicates and self edges removed', () => {
    eachSeed((_seed, model) => {
      const graph = parseLineage(model.lineage)
      const fromColumns = [
        ...model.columnEdges.map(([u, , r]) => [u, r]),
        ...model.rowEdges.map(([u, , r]) => [u, r])
      ]
      const expectedEdges = unique(
        fromColumns.filter(([u, r]) => u !== r).map(([u, r]) => `${u}>${r}`)
      )
      expect(pairsOf(graph.relationEdges)).toEqual(expectedEdges)
      const expectedLoops = new Set(fromColumns.filter(([u, r]) => u === r).map(([, r]) => r))
      expect([...graph.hasSelfLoop].flatMap((x, r) => (x ? [r] : []))).toEqual(
        [...expectedLoops].sort((a, b) => a - b)
      )
      const expectedRowOnly = unique(
        model.rowOnlyReads
          .filter(([view, source]) => view !== source)
          .map(([view, source]) => `${source}>${view}`)
          .filter((edge) => !expectedEdges.includes(edge))
      )
      expect(pairsOf(graph.rowOnlyEdges)).toEqual(expectedRowOnly)
    })
  })

  it('marks the relation edges with a column edge or a GROUP BY row edge as value edges', () => {
    eachSeed((_seed, model) => {
      const graph = parseLineage(model.lineage)
      const { kinds, rows } = model.lineage
      const groupByEdges = rows.flatMap((edges, r) =>
        edges.filter((edge) => kinds?.[edge[2] ?? 0] === 'I:G').map(([u]) => [u, r])
      )
      const expected = unique(
        [...model.columnEdges.map(([u, , r]) => [u, r]), ...groupByEdges]
          .filter(([u, r]) => u !== r)
          .map(([u, r]) => `${u}>${r}`)
      )
      const marked = graph.relationEdges.filter((_, i) => graph.isValueEdge[i >> 1] === 1)
      expect(pairsOf(marked)).toEqual(expected)
    })
  })

  it('gives the absolute spans that the generator encoded', () => {
    eachSeed((_seed, model) => {
      const graph = parseLineage(model.lineage)
      expect(graph.relationSpans).toEqual(model.relationSpans)
      expect(graph.columnSpans).toEqual(model.columnSpans)
    })
  })

  it('gives the same graph, except the edge kinds, when kind indexes and trailing tuple items are removed', () => {
    eachSeed((_seed, model) => {
      // The value edges depend on the edge kinds.
      const withoutKinds = (graph: LineageGraph) => {
        const {
          cellUpKinds,
          isValueEdge: _,
          valueRelationUp: __,
          valueRelationDown: ___,
          valueCellUp: ____,
          valueCellDown: _____,
          ...rest
        } = graph
        return { cellUpKinds, rest }
      }
      const { cellUpKinds, rest: graph } = withoutKinds(parseLineage(model.lineage))
      const { cellUpKinds: plainKinds, rest: plain } = withoutKinds(parseLineage(model.plain))
      expect(graph).toEqual(plain)
      expect(cellUpKinds).toHaveLength(plainKinds.length)
    })
  })

  it('gives each connector to the relation that lists it', () => {
    eachSeed((_seed, model) => {
      const graph = parseLineage(model.lineage)
      const expected = (model.lineage.connectors ?? []).flatMap((list, r) => list.map(() => r))
      expect([...graph.connectorRelation]).toEqual(expected)
      expect(graph.connectors).toEqual((model.lineage.connectors ?? []).flat())
    })
  })

  it('covers the empty and the non-empty cases', () => {
    const models = Array.from({ length: SEEDS }, (_, i) => randomV1Model(i + 1))
    expect(models.some((m) => m.lineage.relations.length === 0)).toBe(true)
    expect(models.some((m) => m.lineage.relations.some((r) => r.columns.length === 0))).toBe(true)
    expect(models.some((m) => m.columnEdges.length > 0)).toBe(true)
    expect(models.some((m) => m.rowOnlyReads.length > 0)).toBe(true)
    expect(models.some((m) => m.columnEdges.some(([u, , r]) => u === r))).toBe(true)
    expect(models.some((m) => m.columnSpans.flat().some((s) => s === null))).toBe(true)
    expect(
      models.some((m) =>
        m.lineage.relations.some((r) => r.column_spans?.some((s) => s && s[0] < 0))
      )
    ).toBe(true)
  })
})
