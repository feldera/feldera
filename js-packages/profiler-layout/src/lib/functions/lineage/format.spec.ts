import { describe, expect, it } from 'vitest'
import { LINEAGE_V1, lineageOf } from '../../test-support/lineage'
import {
  decodeEdgeKind,
  decodeRelationKind,
  decodeRelationSpans,
  LineageFormatError
} from './format'
import { parseLineage } from './graph'
import type { Lineage, LineageRelation } from './types'

const small = (): Lineage =>
  lineageOf([
    { name: 't', kind: 'table', columns: [['a', []]] },
    { name: 'v', kind: 'view', columns: [['a', [[0, 0]]]] }
  ])

describe('parseLineage version', () => {
  it('refuses a lineage with no version', () => {
    const { version: _version, ...noVersion } = small()
    expect(() => parseLineage(noVersion as Lineage)).toThrow(LineageFormatError)
    expect(() => parseLineage(noVersion as Lineage)).toThrow('This lineage has no version')
  })

  it.each([
    ['null', null],
    ['a number', 1],
    ['an empty tuple', []]
  ])('refuses %s as the version', (_name, version) => {
    expect(() => parseLineage({ ...small(), version } as unknown as Lineage)).toThrow(
      'This lineage has no version'
    )
  })

  it('refuses a newer major version, even if the rest has a new shape', () => {
    const lineage = { version: [2, 0], relations: 'a new shape' } as unknown as Lineage
    expect(() => parseLineage(lineage)).toThrow(LineageFormatError)
    expect(() => parseLineage(lineage)).toThrow('This lineage needs a newer version of Feldera')
  })

  it('parses a newer minor version, and ignores unknown fields and items', () => {
    const lineage = {
      ...small(),
      version: [1, 7, 'extra' as never],
      kinds: [...LINEAGE_V1.kinds, 'X:NEW'],
      a_new_section: { anything: true }
    }
    lineage.relations[1].kind = 'brand_new_kind'
    ;(lineage.columns[1][0][0] as unknown[]).push(9, 'later')
    const graph = parseLineage(lineage)
    expect([...graph.relationEdges]).toEqual([0, 1])
    expect(graph.kinds).toEqual(['table', 'view'])
  })
})

describe('parseLineage open tuples', () => {
  it('accepts a span with extra items', () => {
    const lineage = small()
    lineage.relations[0].span = [3, 1, 2, 9, 'later' as never]
    expect(parseLineage(lineage).relationSpans[0]).toEqual([3, 1, 5, 9])
  })

  it.each([
    ['a span with 3 items', [1, 2, 3]],
    ['a span with a string', [1, 2, 'x', 4]],
    ['a span that is not an array', 7]
  ])('refuses %s', (_name, span) => {
    const lineage = small()
    lineage.relations[0].span = span as number[]
    expect(() => parseLineage(lineage)).toThrow(LineageFormatError)
  })
})

describe('decodeEdgeKind', () => {
  const kinds = [...LINEAGE_V1.kinds, 'D:NEW', 'I:NEW', 'Z:NEW']

  it('gives kinds[0] when the index is absent', () => {
    expect(decodeEdgeKind(kinds)).toEqual({ code: 'D:I', type: 'D' })
  })

  it('resolves the index through the table and not by position', () => {
    expect(decodeEdgeKind(['D:I', 'I:J', 'D:T'], 1)).toEqual({ code: 'I:J', type: 'I' })
    expect(decodeEdgeKind(['D:I', 'I:J', 'D:T'], 2)).toEqual({ code: 'D:T', type: 'D' })
  })

  it('gives the type of an unknown code', () => {
    expect(decodeEdgeKind(kinds, 9)).toEqual({ code: 'D:NEW', type: 'D' })
    expect(decodeEdgeKind(kinds, 10)).toEqual({ code: 'I:NEW', type: 'I' })
  })

  it('gives a plain dependency for an unknown type or a bad index', () => {
    expect(decodeEdgeKind(kinds, 11)).toEqual({ code: 'Z:NEW', type: null })
    expect(decodeEdgeKind(kinds, 99)).toEqual({ code: '', type: null })
    expect(decodeEdgeKind(kinds, -1)).toEqual({ code: '', type: null })
  })
})

describe('decodeRelationKind', () => {
  it.each([
    ['table', 'table'],
    ['view', 'view'],
    ['local_view', 'local_view'],
    ['system', 'view'],
    ['materialized_thing', 'view'],
    ['', 'view']
  ])('maps %j to %s', (wire, expected) => {
    expect(decodeRelationKind(wire)).toBe(expected)
  })
})

describe('decodeRelationSpans', () => {
  const relation = (extra: Partial<LineageRelation>): LineageRelation => ({
    name: 'r',
    kind: 'view',
    columns: ['a', 'b', 'c', 'd'],
    ...extra
  })

  it('makes the relation span absolute and the end line relative to the start line', () => {
    const { span } = decodeRelationSpans(relation({ span: [10, 3, 2, 7] }))
    expect(span).toEqual([10, 3, 12, 7])
  })

  it('decodes column start lines relative to the previous column, the first to the relation', () => {
    const { columnSpans } = decodeRelationSpans(
      relation({
        span: [10, 1, 5, 2],
        column_spans: [
          [1, 8, 0, 9],
          [0, 12, 0, 13],
          [2, 5, 1, 6],
          [-1, 4, 0, 5]
        ]
      })
    )
    expect(columnSpans).toEqual([
      [11, 8, 11, 9],
      [11, 12, 11, 13],
      [13, 5, 14, 6],
      [12, 4, 12, 5]
    ])
  })

  it('skips a null in the middle: the next span is relative to the last non-null one', () => {
    const { columnSpans } = decodeRelationSpans(
      relation({
        span: [4, 1, 0, 9],
        column_spans: [[1, 2, 0, 3], null, [2, 2, 0, 3], null]
      })
    )
    expect(columnSpans).toEqual([[5, 2, 5, 3], null, [7, 2, 7, 3], null])
  })

  it('accepts a negative relative start line when the absolute line is at least 1', () => {
    const { columnSpans } = decodeRelationSpans(
      relation({
        span: [10, 1, 5, 2],
        column_spans: [[4, 1, 0, 2], [-3, 1, 0, 2], [-4, 1, 0, 2], null]
      })
    )
    expect(columnSpans).toEqual([[14, 1, 14, 2], [11, 1, 11, 2], [7, 1, 7, 2], null])
  })

  it.each([
    ['line 0', [-10, 1, 0, 2]],
    ['a negative line', [-12, 1, 0, 2]]
  ])('refuses a column span that decodes to %s', (_name, columnSpan) => {
    expect(() =>
      decodeRelationSpans(relation({ span: [10, 1, 5, 2], column_spans: [columnSpan] }))
    ).toThrow(LineageFormatError)
  })

  it('refuses a relation span that starts before line 1', () => {
    expect(() => decodeRelationSpans(relation({ span: [0, 1, 0, 2] }))).toThrow(LineageFormatError)
  })

  it('is relative to line 0 when the relation has no span', () => {
    const { span, columnSpans } = decodeRelationSpans(
      relation({ column_spans: [null, [3, 1, 0, 4], [1, 1, 1, 2]] })
    )
    expect(span).toBeNull()
    expect(columnSpans).toEqual([null, [3, 1, 3, 4], [4, 1, 5, 2], null])
  })

  it('gives null spans when there are none', () => {
    expect(decodeRelationSpans(relation({ span: null }))).toEqual({
      span: null,
      columnSpans: [null, null, null, null]
    })
  })
})

describe('parseLineage version boundaries', () => {
  it.each([
    [[1, 0], true],
    [[1, 99], true],
    [[1], true],
    [[0, 5], true],
    [[2, 0], false],
    [[99, 0], false]
  ])('version %j is read: %s', (version, isRead) => {
    const lineage = { ...small(), version }
    if (isRead) {
      expect(parseLineage(lineage).relationCount).toBe(2)
    } else {
      expect(() => parseLineage(lineage)).toThrow('This lineage needs a newer version of Feldera')
    }
  })

  it.each([
    ['a fractional major', [1.5, 0]],
    ['a string major', ['1' as never, 0]]
  ])('refuses %s as a missing version', (_name, version) => {
    expect(() => parseLineage({ ...small(), version })).toThrow('This lineage has no version')
  })
})

describe('parseLineage minimum tuple lengths', () => {
  const withEdge = (edge: unknown, where: 'column' | 'row'): Lineage => {
    const lineage = small()
    if (where === 'column') {
      lineage.columns[1][0] = [edge as number[]]
    } else {
      lineage.rows[1] = [edge as number[]]
    }
    return lineage
  }

  it.each([
    'column',
    'row'
  ] as const)('accepts a %s edge of 2 items, and refuses 1 and 0', (where) => {
    expect(parseLineage(withEdge([0, 0], where)).relationCount).toBe(2)
    expect(() => parseLineage(withEdge([0], where))).toThrow(LineageFormatError)
    expect(() => parseLineage(withEdge([], where))).toThrow(LineageFormatError)
  })

  it('accepts a column span of 4 items, and refuses 3', () => {
    const lineage = small()
    lineage.relations[0].column_spans = [[1, 2, 0, 3]]
    expect(parseLineage(lineage).columnSpans[0]).toEqual([[1, 2, 1, 3]])
    lineage.relations[0].column_spans = [[1, 2, 0]]
    expect(() => parseLineage(lineage)).toThrow(LineageFormatError)
  })
})

describe('kind index boundaries', () => {
  const kinds = ['D:I', 'I:F', 'Z:NEW']

  it('resolves the last valid index and gives a plain dependency one past it', () => {
    expect(decodeEdgeKind(kinds, kinds.length - 1)).toEqual({ code: 'Z:NEW', type: null })
    expect(decodeEdgeKind(kinds, kinds.length)).toEqual({ code: '', type: null })
  })

  it('gives a plain dependency for an empty kinds table', () => {
    expect(decodeEdgeKind([])).toEqual({ code: '', type: null })
  })

  it('does not read the kind index when it builds the graph', () => {
    const lineage = small()
    lineage.columns[1][0] = [[0, 0, LINEAGE_V1.kinds.length - 1]]
    lineage.rows[1] = [[0, 0, LINEAGE_V1.kinds.length]]
    const graph = parseLineage(lineage)
    expect([...graph.relationEdges]).toEqual([0, 1])
  })
})

describe('parseLineage of columns with no edges', () => {
  it('gives a column with no edges only the edge from the row node of its relation', () => {
    const graph = parseLineage(
      lineageOf([
        { name: 't', kind: 'table', columns: [['a', []]] },
        { name: 'v', kind: 'view', columns: [['x', []]] }
      ])
    )
    expect([...graph.relationEdges]).toEqual([])
    // Cells 0 and 1 are the columns, 2 and 3 the row nodes.
    expect([
      ...graph.cellUp.targets.subarray(graph.cellUp.offsets[1], graph.cellUp.offsets[2])
    ]).toEqual([3])
  })
})

describe('parseLineage of a malformed structure', () => {
  it.each([
    ['a null relations list', (l: Lineage) => (l.relations = null as never), /"relations"/],
    ['a null columns list', (l: Lineage) => (l.columns = null as never), /"columns"/],
    ['a null rows list', (l: Lineage) => (l.rows = null as never), /"rows"/],
    ['a null relation', (l: Lineage) => (l.relations[0] = null as never), /relation 0/i],
    [
      'a relation with no columns list',
      (l: Lineage) => delete (l.relations[0] as Partial<LineageRelation>).columns,
      /relation 0/i
    ],
    [
      'null column edges of a relation',
      (l: Lineage) => (l.columns[1] = null as never),
      /relation 1/i
    ],
    ['null edges of a column', (l: Lineage) => (l.columns[1][0] = null as never), /relation 1/i],
    ['null row edges of a relation', (l: Lineage) => (l.rows[1] = null as never), /relation 1/i],
    ['a null column edge', (l: Lineage) => (l.columns[1][0] = [null as never]), /relation 1/i],
    [
      'a column edge that is a number',
      (l: Lineage) => (l.columns[1][0] = [7 as never]),
      /relation 1/i
    ],
    ['a null row edge', (l: Lineage) => (l.rows[1] = [null as never]), /relation 1/i],
    [
      'a null connector list',
      (l: Lineage) => l.connectors?.splice(0, 1, null as never),
      /relation 0/i
    ],
    [
      'a null connector',
      (l: Lineage) => l.connectors?.splice(0, 1, [null as never]),
      /relation 0/i
    ],
    [
      'row_only_reads that is a number',
      (l: Lineage) => (l.row_only_reads = 5 as never),
      /row_only_reads/
    ]
  ])('gives a LineageFormatError for %s', (_name, mutate, message) => {
    const lineage = small()
    mutate(lineage)
    expect(() => parseLineage(lineage)).toThrow(LineageFormatError)
    expect(() => parseLineage(lineage)).toThrow(message)
  })

  it('reads a null row_only_reads as none', () => {
    expect(parseLineage({ ...small(), row_only_reads: null as never }).rowOnlyEdges.length).toBe(0)
  })
})
