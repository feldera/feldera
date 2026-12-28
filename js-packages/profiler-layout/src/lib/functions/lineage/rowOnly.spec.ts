import type { TextMeasurer } from 'virtual-flow'
import { describe, expect, it } from 'vitest'
import { LINEAGE_V1 } from '../../test-support/lineage'
import { buildFullLayoutInput, fullRowOnlyEdgeIds } from './fullLayout'
import { LineageFormatError, parseLineage } from './graph'
import { computeRelationSizes, measureGroupWidths, measureRelationTexts } from './nodeSize'
import { computeHighlight, computeTableViewPairs } from './reach'
import { buildSimpleLayout } from './simpleLayout'
import type { Lineage } from './types'

const pairsOf = (flat: Int32Array) =>
  Array.from({ length: flat.length / 2 }, (_, i) => `${flat[2 * i]}>${flat[2 * i + 1]}`)
const marked = (marks: Uint8Array) => [...marks.keys()].filter((r) => marks[r] === 1)

/**
 * 0 t(x), 1 u(y), 2 v = SELECT x FROM t WHERE EXISTS (SELECT 1 FROM u), 3 w = SELECT COUNT(*) FROM v.
 * Column lineage: t -> v. Row-only reads: v reads u, w reads v.
 */
const lineage = (rowOnlyReads?: number[][]): Lineage => ({
  ...LINEAGE_V1,
  relations: [
    { name: 't', kind: 'table', columns: ['x'] },
    { name: 'u', kind: 'table', columns: ['y'] },
    { name: 'v', kind: 'view', columns: ['x'] },
    { name: 'w', kind: 'view', columns: ['n'] }
  ],
  columns: [[[]], [[]], [[[0, 0]]], [[]]],
  rows: [[], [], [], []],
  ...(rowOnlyReads ? { row_only_reads: rowOnlyReads } : {})
})

describe('parseLineage of row-only reads', () => {
  it('gives no row-only edges when the field is absent', () => {
    const graph = parseLineage(lineage())
    expect(graph.rowOnlyEdges.length).toBe(0)
    expect(pairsOf(graph.relationEdges)).toEqual(['0>2'])
  })

  it('builds the "all" adjacency over both edge sets', () => {
    const graph = parseLineage(lineage([[3, 2]]))
    const up = (r: number) => [
      ...graph.allRelationUp.targets.subarray(
        graph.allRelationUp.offsets[r],
        graph.allRelationUp.offsets[r + 1]
      )
    ]
    expect(up(2)).toEqual([0])
    expect(up(3)).toEqual([2])
    expect(graph.valueRelationUp.offsets[4] - graph.valueRelationUp.offsets[3]).toBe(0)
  })

  it('skips extra trailing items of a pair, which a later minor version can add', () => {
    const graph = parseLineage(lineage([[3, 2, 1, 'later' as never]]))
    expect(pairsOf(graph.rowOnlyEdges)).toEqual(['2>3'])
  })

  it.each([
    ['a missing relation', [[2, 4]]],
    ['a negative index', [[-1, 0]]],
    ['a fraction', [[2, 0.5]]],
    ['one item', [[2]]],
    ['a string', [['2', 0]]],
    ['not an array', [7]]
  ])('throws on %s', (_, reads) => {
    expect(() => parseLineage(lineage(reads as number[][]))).toThrow(LineageFormatError)
  })
})

describe('computeHighlight with row-only edges', () => {
  const graph = parseLineage(
    lineage([
      [2, 1],
      [3, 2]
    ])
  )

  it('follows the row-only edges, and marks what only they reach', () => {
    const h = computeHighlight(graph, { kind: 'relation', relation: 3 })
    expect(marked(h.upstream)).toEqual([0, 1, 2])
    expect(marked(h.rowOnlyUpstream)).toEqual([0, 1, 2])
    const fromT = computeHighlight(graph, { kind: 'relation', relation: 0 })
    expect(marked(fromT.downstream)).toEqual([2, 3])
    expect(marked(fromT.rowOnlyDownstream)).toEqual([3])
  })

  it('does not mark a relation that a column path also reaches', () => {
    const h = computeHighlight(graph, { kind: 'relation', relation: 2 })
    expect(marked(h.upstream)).toEqual([0, 1])
    expect(marked(h.rowOnlyUpstream)).toEqual([1])
  })

  it('gives empty marks for no selection', () => {
    const h = computeHighlight(graph, null)
    expect(marked(h.rowOnlyUpstream)).toEqual([])
    expect(marked(h.rowOnlyDownstream)).toEqual([])
  })
})

describe('computeHighlight of a column with row-only edges', () => {
  /**
   * 0 t(a, b), 1 s = SELECT a FROM t WHERE b > 0, 2 c = SELECT COUNT(*) AS n FROM s, 3 d = SELECT n FROM c.
   * Columns: t.a t.b s.a c.n d.n. Row-only read: c reads s.
   */
  const graph = parseLineage({
    ...LINEAGE_V1,
    relations: [
      { name: 't', kind: 'table', columns: ['a', 'b'] },
      { name: 's', kind: 'view', columns: ['a'] },
      { name: 'c', kind: 'view', columns: ['n'] },
      { name: 'd', kind: 'view', columns: ['n'] }
    ],
    columns: [[[], []], [[[0, 0]]], [[]], [[[2, 0]]]],
    rows: [[], [[0, 1, 4]], [], []],
    row_only_reads: [[2, 1]]
  })
  const count = { kind: 'column', relation: 2, column: 0 } as const

  it('traces the row-only source of a count column and all the inputs of the source', () => {
    const h = computeHighlight(graph, count)
    expect(marked(h.upstream)).toEqual([0, 1])
    expect(marked(h.rowOnlyUpstream)).toEqual([0, 1])
    expect(marked(h.downstream)).toEqual([3])
    // t.b decides the rows of s, so the count depends on it. No value of s or t is used.
    expect([...h.columns!]).toEqual([0, 1, 0, 2, 1])
  })

  it('traces the count downstream of a column that decides the rows of the source', () => {
    const h = computeHighlight(graph, { kind: 'column', relation: 0, column: 1 })
    expect(marked(h.downstream)).toEqual([1, 2, 3])
    // t.b only filters s, so s is downstream for its rows only, like the count.
    expect(marked(h.rowOnlyDownstream)).toEqual([1, 2, 3])
  })

  it('traces the inputs of a row-only source that has no row condition', () => {
    // s = SELECT a FROM t: the row count of s is the row count of t.
    const unfiltered = parseLineage({
      ...LINEAGE_V1,
      relations: [
        { name: 't', kind: 'table', columns: ['a'] },
        { name: 's', kind: 'view', columns: ['a'] },
        { name: 'c', kind: 'view', columns: ['n'] }
      ],
      columns: [[[]], [[[0, 0]]], [[]]],
      rows: [[], [], []],
      row_only_reads: [[2, 1]]
    })
    const h = computeHighlight(unfiltered, { kind: 'column', relation: 2, column: 0 })
    expect(marked(h.upstream)).toEqual([0, 1])
    expect(marked(h.rowOnlyUpstream)).toEqual([0, 1])
  })

  it('does not trace the count downstream of a value column of the source', () => {
    const h = computeHighlight(graph, { kind: 'column', relation: 0, column: 0 })
    expect(marked(h.downstream)).toEqual([1])
    expect(marked(h.rowOnlyDownstream)).toEqual([])
    expect([...h.columns!]).toEqual([2, 0, 1, 0, 0])
  })
})

describe('layouts with row-only edges', () => {
  const graph = parseLineage(
    lineage([
      [2, 1],
      [3, 2]
    ])
  )
  const fake: TextMeasurer = { measure: (text) => text.length * 7 }
  const sizes = computeRelationSizes(graph, measureRelationTexts(graph, fake, fake), null)
  const widths = measureGroupWidths(graph, fake)

  it('pairs the tables and views of row-only paths, and flags them', () => {
    const all = computeTableViewPairs(graph)
    expect(pairsOf(all.pairs)).toEqual(['0>2', '0>3', '1>2', '1>3'])
    expect([...all.isRowOnly]).toEqual([0, 1, 1, 1])
  })

  it('gives the Simple layout edge ids of row-only pairs', () => {
    expect([...buildSimpleLayout(graph, sizes, widths).rowOnlyEdgeIds].sort()).toEqual([
      'r0>r3',
      'r1>r2',
      'r1>r3'
    ])
  })

  it('adds the row-only edges to the Full layout input', () => {
    const ids = buildFullLayoutInput(graph, sizes, widths).edges.map((e) => e.id)
    expect(ids).toEqual(['r0>r2', 'r1>r2', 'r2>r3'])
    expect([...fullRowOnlyEdgeIds(graph)]).toEqual(['r1>r2', 'r2>r3'])
  })

  it('dashes a Simple layout pair and tags a relation reached only through a filter', () => {
    const kind = (code: string) => LINEAGE_V1.kinds.indexOf(code)
    const withRows = lineage()
    // v filters on u.y, and w groups by v.x.
    withRows.rows = [[], [], [[1, 0, kind('I:F')]], [[2, 0, kind('I:G')]]]
    const rowGraph = parseLineage(withRows)
    const all = computeTableViewPairs(rowGraph)
    expect(pairsOf(all.pairs)).toEqual(['0>2', '0>3', '1>2', '1>3'])
    expect([...all.isRowOnly], 'u only filters v and w').toEqual([0, 0, 1, 1])
    const fromW = computeHighlight(rowGraph, { kind: 'relation', relation: 3 })
    expect(marked(fromW.upstream)).toEqual([0, 1, 2])
    expect(marked(fromW.rowOnlyUpstream), 'the GROUP BY key is a value edge').toEqual([1])
    const fromWColumn = computeHighlight(rowGraph, { kind: 'column', relation: 3, column: 0 })
    expect(marked(fromWColumn.rowOnlyUpstream)).toEqual([1])
  })

  it('dashes a Full layout edge from rows, unless it is a GROUP BY key', () => {
    const kind = (code: string) => LINEAGE_V1.kinds.indexOf(code)
    const withRows = lineage()
    // v filters on u.y, and w groups by v.x.
    withRows.rows = [[], [], [[1, 0, kind('I:F')]], [[2, 0, kind('I:G')]]]
    expect([...fullRowOnlyEdgeIds(parseLineage(withRows))]).toEqual(['r1>r2'])
  })
})
