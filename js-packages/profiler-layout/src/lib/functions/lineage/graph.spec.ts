import { describe, expect, it } from 'vitest'
import { connector, LINEAGE_V1, lineageOf, randomLineage } from '../../test-support/lineage'
import { LineageFormatError, parseLineage } from './graph'
import type { Csr, Lineage } from './types'

/** Neighbours of every node, as plain arrays. */
const rowsOf = (csr: Csr) =>
  Array.from({ length: csr.offsets.length - 1 }, (_, i) =>
    [...csr.targets.subarray(csr.offsets[i], csr.offsets[i + 1])].sort((a, b) => a - b)
  )
const pairsOf = (flat: Int32Array) =>
  Array.from({ length: flat.length / 2 }, (_, i) => `${flat[2 * i]}>${flat[2 * i + 1]}`).sort()

describe('parseLineage of an empty or small program', () => {
  it('accepts a program with no relations', () => {
    const graph = parseLineage({ ...LINEAGE_V1, relations: [], columns: [], rows: [] })
    expect(graph.relationCount).toBe(0)
    expect(graph.columnCount).toBe(0)
    expect([...graph.columnOffset]).toEqual([0])
    expect([...graph.connectorOffset]).toEqual([0])
    expect([...graph.valueRelationUp.offsets]).toEqual([0])
    expect(graph.relationEdges.length).toBe(0)
    expect(graph.connectors).toEqual([])
  })

  it('accepts relations with no columns, and keeps their row edges', () => {
    // `n` reads `e` only through its rows, as in `SELECT COUNT(*) FROM e WHERE ...`.
    const graph = parseLineage(
      lineageOf([
        { name: 'e', kind: 'table', columns: [['x', []]] },
        { name: 'none', kind: 'table' },
        { name: 'n', kind: 'view', rows: [[0, 0]] }
      ])
    )
    expect([...graph.columnOffset]).toEqual([0, 1, 1, 1])
    expect(graph.columnCount).toBe(1)
    expect(pairsOf(graph.relationEdges)).toEqual(['0>2'])
    // Cells 1, 2, 3 are the row nodes of e, none, n. The row edge goes to the row node of n,
    // and the row node of e goes to e.x.
    expect(rowsOf(graph.cellDown)).toEqual([[3], [0], [], []])
  })

  it('gives null spans when the compiler writes no source positions', () => {
    const graph = parseLineage(
      lineageOf([{ name: 't', kind: 'table', columns: [['a', []]] }], false)
    )
    expect(graph.relationSpans).toEqual([null])
    expect(graph.columnSpans).toEqual([[null]])
  })

  it('pads a short column_spans list with null', () => {
    const lineage = lineageOf([
      {
        name: 't',
        kind: 'table',
        columns: [
          ['a', []],
          ['b', []]
        ]
      }
    ])
    lineage.relations[0].column_spans = [[0, 2, 0, 3]]
    lineage.relations[0].span = [1, 1, 1, 10]
    const graph = parseLineage(lineage)
    expect(graph.columnSpans).toEqual([[[1, 2, 1, 3], null]])
    expect(graph.relationSpans).toEqual([[1, 1, 2, 10]])
  })
})

describe('parseLineage edges', () => {
  it('accepts an edge with an unknown kind or with no kind', () => {
    const lineage = lineageOf([
      { name: 't', kind: 'table', columns: [['a', []]] },
      { name: 'v', kind: 'view', columns: [['x', []]] }
    ])
    lineage.columns[1][0] = [[0, 0, 'X:Y' as never]]
    lineage.rows[1] = [[0, 0] as never]
    expect(pairsOf(parseLineage(lineage).relationEdges)).toEqual(['0>1'])
  })

  it('builds upstream and downstream rows that mirror each other', () => {
    for (let seed = 1; seed <= 20; seed++) {
      const { lineage } = randomLineage(seed, 30, { isAcyclic: false })
      const graph = parseLineage(lineage)
      const down = rowsOf(graph.valueRelationDown)
      const up = rowsOf(graph.valueRelationUp)
      for (let r = 0; r < graph.relationCount; r++) {
        for (const d of down[r]) {
          expect(up[d], `seed ${seed}: ${r}>${d}`).toContain(r)
        }
      }
      expect(up.flat().length).toBe(down.flat().length)
    }
  })
})

describe('parseLineage rejects a malformed lineage', () => {
  const base = () =>
    lineageOf([
      { name: 't', kind: 'table', columns: [['a', []]] },
      { name: 'v', kind: 'view', columns: [['x', [[0, 0]]]] }
    ])

  it.each([
    ['relations and columns differ in length', (l: Lineage) => l.columns.pop()],
    ['relations and rows differ in length', (l: Lineage) => l.rows.push([])],
    ['relations and connectors differ in length', (l: Lineage) => l.connectors!.push([])],
    ['a relation has fewer column entries than columns', (l: Lineage) => l.columns[1].pop()],
    ['a relation has more column entries than columns', (l: Lineage) => l.columns[0].push([])]
  ])('when %s', (_name, mutate) => {
    const lineage = base()
    mutate(lineage)
    expect(() => parseLineage(lineage)).toThrow(LineageFormatError)
  })

  it.each([
    ['a negative relation', [-1, 0]],
    ['a relation past the end', [2, 0]],
    ['a negative column', [0, -1]],
    ['a column past the end', [0, 1]],
    ['a fractional relation', [0.5, 0]],
    ['a kind code in the relation place', ['D:I', 0]],
    ['NaN', [Number.NaN, 0]]
  ])('when a column edge points to %s', (_name, [relation, column]) => {
    const lineage = base()
    lineage.columns[1][0] = [[relation, column] as never]
    expect(() => parseLineage(lineage)).toThrow(
      `Relation 1 has an edge to a missing column [${relation}, ${column}]`
    )
  })

  it('when a row edge points to a missing column', () => {
    const lineage = base()
    lineage.rows[1] = [[0, 5, 4]]
    expect(() => parseLineage(lineage)).toThrow(LineageFormatError)
  })

  it('when a column edge points into a relation with no columns', () => {
    const lineage = lineageOf([
      { name: 'empty', kind: 'table' },
      { name: 'v', kind: 'view', columns: [['x', [[0, 0]]]] }
    ])
    expect(() => parseLineage(lineage)).toThrow(LineageFormatError)
  })
})

describe('parseLineage connectors', () => {
  it('gives no connectors to the lineage of an older compiler', () => {
    const graph = parseLineage(
      lineageOf(
        [
          { name: 't', kind: 'table' },
          { name: 'v', kind: 'view' }
        ],
        false
      )
    )
    expect([...graph.connectorOffset]).toEqual([0, 0, 0])
    expect(graph.connectors).toEqual([])
  })

  it('accepts an empty connectors list as no connectors', () => {
    const lineage = lineageOf([{ name: 't', kind: 'table' }])
    lineage.connectors = []
    expect([...parseLineage(lineage).connectorOffset]).toEqual([0, 0])
  })

  it('maps each connector to its relation, also after relations with no connectors', () => {
    const graph = parseLineage(
      lineageOf([
        { name: 't0', kind: 'table' },
        { name: 't1', kind: 'table', connectors: [connector('a', 'kafka_input')] },
        { name: 'lv', kind: 'local_view' },
        {
          name: 'v',
          kind: 'view',
          connectors: [connector('b', 'http_output'), connector('c', 'null_output')]
        },
        { name: 'v2', kind: 'view' }
      ])
    )
    expect([...graph.connectorOffset]).toEqual([0, 0, 1, 1, 3, 3])
    expect([...graph.connectorRelation]).toEqual([1, 3, 3])
    expect(graph.connectors.map((c) => c.name)).toEqual(['a', 'b', 'c'])
  })
})

describe('parseLineage of a large program', () => {
  it('parses 5000 relations and their column edges in less than 2 seconds', () => {
    const { lineage, columnEdges, rowEdges } = randomLineage(7, 5000, { edgeRate: 0.5 })
    const start = performance.now()
    const graph = parseLineage(lineage)
    const elapsed = performance.now() - start
    expect(graph.relationCount).toBe(5000)
    expect(graph.cellDown.targets.length).toBe(
      columnEdges.length + rowEdges.length + graph.columnCount
    )
    expect(columnEdges.length).toBeGreaterThan(5000)
    expect(elapsed).toBeLessThan(2000)
  })
})

describe('parseLineage connector groups', () => {
  const groupsOf = (lineage: Lineage) =>
    parseLineage(lineage).groups.map(({ origin, isInput, connectors, relations }) => ({
      origin,
      isInput,
      connectors,
      relations
    }))

  it('joins the connectors of one direction and origin, also across relations', () => {
    expect(
      groupsOf(
        lineageOf([
          {
            name: 't0',
            kind: 'table',
            connectors: [
              connector('a', 'kafka_input', null, 'kafka://k'),
              connector('b', 's3_input', null, 's3://b')
            ]
          },
          {
            name: 't1',
            kind: 'table',
            connectors: [connector('c', 'kafka_input', null, 'kafka://k')]
          },
          {
            name: 'v',
            kind: 'view',
            connectors: [connector('d', 'kafka_output', null, 'kafka://k')]
          }
        ])
      )
    ).toEqual([
      { origin: 'kafka://k', isInput: true, connectors: [0, 2], relations: [0, 1] },
      { origin: 's3://b', isInput: true, connectors: [1], relations: [0] },
      // The same origin as an output is another group.
      { origin: 'kafka://k', isInput: false, connectors: [3], relations: [2] }
    ])
  })

  it('lists a relation once when two of its connectors are in one group', () => {
    const [group] = groupsOf(
      lineageOf([
        {
          name: 't',
          kind: 'table',
          connectors: [
            connector('a', 'kafka_input', null, 'kafka://k'),
            connector('b', 'kafka_input', null, 'kafka://k')
          ]
        }
      ])
    )
    expect(group.relations).toEqual([0])
    expect(group.connectors).toEqual([0, 1])
  })

  it.each([
    ['no origin field, as from an older compiler', undefined],
    ['a null origin', null]
  ])('makes a group of one for each connector with %s', (_name, origin) => {
    const graph = parseLineage(
      lineageOf([
        {
          name: 't',
          kind: 'table',
          connectors: [
            connector('a', 'kafka_input', 'kafka://k/t', origin),
            connector('b', 'kafka_input', 'kafka://k/t', origin)
          ]
        }
      ])
    )
    expect(graph.groups.map((g) => g.connectors)).toEqual([[0], [1]])
    expect(graph.groups.map((g) => g.origin)).toEqual([null, null])
    expect([...graph.connectorGroup]).toEqual([0, 1])
  })

  it('gives no groups to a program with no connectors', () => {
    expect(parseLineage(lineageOf([{ name: 't', kind: 'table' }], false)).groups).toEqual([])
  })

  it('puts each connector in the one group of its direction and origin on random graphs', () => {
    for (let seed = 1; seed <= 20; seed++) {
      const graph = parseLineage(randomLineage(seed, 40).lineage)
      const where = `seed ${seed}`
      graph.connectors.forEach((connector, c) => {
        const group = graph.groups[graph.connectorGroup[c]]
        expect(group.connectors, where).toContain(c)
        expect(group.relations, where).toContain(graph.connectorRelation[c])
        expect(group.origin, where).toBe(connector.origin ?? null)
        expect(group.isInput, where).toBe(graph.kinds[graph.connectorRelation[c]] === 'table')
      })
      const keys = graph.groups
        .filter((g) => g.origin !== null)
        .map((g) => `${g.isInput} ${g.origin}`)
      expect(new Set(keys).size, where).toBe(keys.length)
      expect(graph.groups.flatMap((g) => g.connectors).length, where).toBe(graph.connectors.length)
    }
  })
})
