import type { TextMeasurer } from 'virtual-flow'
import { describe, expect, it } from 'vitest'
import { connector, LINEAGE_V1, lineageOf, randomLineage } from '../../test-support/lineage'
import { buildFullLayoutInput } from './fullLayout'
import { parseLineage } from './graph'
import { computeRelationSizes, measureGroupWidths, measureRelationTexts } from './nodeSize'
import { computeHighlight } from './reach'
import { emptyStepNodes, isStepEmpty, revealStepNodes, type StepNodes } from './step'
import type { Lineage, LineageGraph, LineageSelection } from './types'

// 0 t0 -> 1 v1 -> 2 v2, and 3 t3 -> v2. t0 has an input connector, v2 an output connector.
const graph = parseLineage(
  lineageOf([
    {
      name: 't0',
      kind: 'table',
      columns: [['a', []]],
      connectors: [connector('in', 'kafka_input', null, 'kafka://b')]
    },
    { name: 'v1', kind: 'view', columns: [['a', [[0, 0]]]] },
    {
      name: 'v2',
      kind: 'view',
      columns: [
        ['a', [[1, 0]]],
        ['b', [[3, 0]]]
      ],
      connectors: [connector('out', 'kafka_output', null, 'kafka://b')]
    },
    { name: 't3', kind: 'table', columns: [['b', []]] }
  ])
)

const revealIn = (g: LineageGraph, selection: LineageSelection, nodes = emptyStepNodes(g)) =>
  revealStepNodes(g, nodes, selection, computeHighlight(g, selection))
const reveal = (selection: LineageSelection, nodes?: StepNodes) => revealIn(graph, selection, nodes)
const shown = (nodes: StepNodes) => ({
  relations: [...nodes.relations.keys()].filter((r) => nodes.relations[r]),
  groups: [...nodes.groups.keys()].filter((g) => nodes.groups[g])
})
const neighbours = (g: LineageGraph, relation: number) => {
  const result = new Set<number>()
  for (const csr of [g.allRelationUp, g.allRelationDown]) {
    for (let i = csr.offsets[relation]; i < csr.offsets[relation + 1]; i++) {
      result.add(csr.targets[i])
    }
  }
  return result
}

describe('isStepEmpty', () => {
  it('is true for no nodes, and false for one relation or one group', () => {
    const nodes = emptyStepNodes(graph)
    expect(isStepEmpty(nodes)).toBe(true)
    expect(isStepEmpty({ ...nodes, relations: Uint8Array.of(0, 0, 1, 0) })).toBe(false)
    expect(isStepEmpty({ ...nodes, groups: Uint8Array.of(0, 1) })).toBe(false)
  })

  it('is true for a graph with no relations', () => {
    const empty = parseLineage(lineageOf([]))
    expect(isStepEmpty(emptyStepNodes(empty))).toBe(true)
  })
})

describe('revealStepNodes', () => {
  it('adds a relation with its upstream and downstream relations and its groups', () => {
    expect(shown(reveal({ kind: 'relation', relation: 1 }))).toEqual({
      relations: [0, 1, 2],
      groups: []
    })
    expect(shown(reveal({ kind: 'relation', relation: 0 }))).toEqual({
      relations: [0, 1],
      groups: [0]
    })
  })

  it('adds only the neighbours that the column lineage traces', () => {
    expect(shown(reveal({ kind: 'column', relation: 2, column: 1 }))).toEqual({
      relations: [2, 3],
      groups: [1]
    })
  })

  it('adds the downstream neighbours of a table column, and the groups of the table', () => {
    expect(shown(reveal({ kind: 'column', relation: 3, column: 0 }))).toEqual({
      relations: [2, 3],
      groups: []
    })
    // v2 reads t0.a through v1, so it is not attached to t0.
    expect(shown(reveal({ kind: 'column', relation: 0, column: 0 }))).toEqual({
      relations: [0, 1],
      groups: [0]
    })
  })

  it('adds a group with its relations', () => {
    expect(shown(reveal({ kind: 'group', group: 1 }))).toEqual({ relations: [2], groups: [1] })
  })

  it('adds every relation of a group, and not their neighbours', () => {
    const shared = parseLineage(
      lineageOf([
        {
          name: 'a',
          kind: 'table',
          columns: [['x', []]],
          connectors: [connector('a_in', 'kafka_input', null, 'k')]
        },
        { name: 'b', kind: 'table', connectors: [connector('b_in', 'kafka_input', null, 'k')] },
        { name: 'v', kind: 'view', columns: [['x', [[0, 0]]]] }
      ])
    )
    expect(shown(revealIn(shared, { kind: 'group', group: 0 }))).toEqual({
      relations: [0, 1],
      groups: [0]
    })
  })

  it('adds only the relation, for a relation with no neighbours and no connectors', () => {
    const alone = parseLineage(lineageOf([{ name: 't', kind: 'table' }]))
    expect(shown(revealIn(alone, { kind: 'relation', relation: 0 }))).toEqual({
      relations: [0],
      groups: []
    })
  })

  it('adds a recursive view once, without its self loop', () => {
    const recursive = parseLineage(
      lineageOf([{ name: 'r', kind: 'view', columns: [['x', [[0, 0]]]] }])
    )
    expect(recursive.hasSelfLoop[0]).toBe(1)
    expect(shown(revealIn(recursive, { kind: 'relation', relation: 0 }))).toEqual({
      relations: [0],
      groups: []
    })
  })

  // 0 t(x), 1 u(y), 2 v = SELECT x FROM t WHERE EXISTS (SELECT 1 FROM u), 3 w = SELECT COUNT(*) FROM v.
  const rowOnly = parseLineage({
    ...LINEAGE_V1,
    relations: [
      { name: 't', kind: 'table', columns: ['x'] },
      { name: 'u', kind: 'table', columns: ['y'] },
      { name: 'v', kind: 'view', columns: ['x'] },
      { name: 'w', kind: 'view', columns: ['n'] }
    ],
    columns: [[[]], [[]], [[[0, 0]]], [[]]],
    rows: [[], [], [], []],
    row_only_reads: [
      [2, 1],
      [3, 2]
    ]
  } satisfies Lineage)

  it('adds the neighbours of row-only reads', () => {
    expect(shown(revealIn(rowOnly, { kind: 'relation', relation: 2 }))).toEqual({
      relations: [0, 1, 2, 3],
      groups: []
    })
  })

  it('adds the row-only upstream of a column, which its lineage traces', () => {
    expect(shown(revealIn(rowOnly, { kind: 'column', relation: 3, column: 0 }))).toEqual({
      relations: [2, 3],
      groups: []
    })
  })

  it('adds a neighbour that a row condition of the column relation reads', () => {
    // v = SELECT x FROM t WHERE t.x IN (SELECT y FROM u)
    const filtered = parseLineage(
      lineageOf([
        { name: 't', kind: 'table', columns: [['x', []]] },
        { name: 'u', kind: 'table', columns: [['y', []]] },
        { name: 'v', kind: 'view', columns: [['x', [[0, 0]]]], rows: [[1, 0]] }
      ])
    )
    expect(shown(revealIn(filtered, { kind: 'column', relation: 2, column: 0 }))).toEqual({
      relations: [0, 1, 2],
      groups: []
    })
  })

  it('keeps the nodes already shown, does not change its input, and returns the input when nothing is new', () => {
    const first = reveal({ kind: 'relation', relation: 1 })
    const second = reveal({ kind: 'relation', relation: 3 }, first)
    expect(shown(second)).toEqual({ relations: [0, 1, 2, 3], groups: [] })
    expect(shown(first)).toEqual({ relations: [0, 1, 2], groups: [] })
    expect(reveal({ kind: 'relation', relation: 3 }, second)).toBe(second)
    expect(reveal({ kind: 'column', relation: 1, column: 0 }, second)).toBe(second)
  })

  it('returns a copy when only a group is new', () => {
    const relations = reveal({ kind: 'relation', relation: 1 })
    const withGroup = reveal({ kind: 'relation', relation: 0 }, relations)
    expect(withGroup).not.toBe(relations)
    expect(shown(withGroup)).toEqual({ relations: [0, 1, 2], groups: [0] })
    expect(reveal({ kind: 'group', group: 0 }, withGroup)).toBe(withGroup)
  })
})

describe('revealStepNodes on random graphs', () => {
  const graphs = [1, 2, 3, 4, 5].map((seed) => ({
    seed,
    graph: parseLineage(randomLineage(seed, 60, { isAcyclic: seed % 2 === 0 }).lineage)
  }))

  it('adds only the selected relation, its neighbours and its groups', () => {
    for (const { seed, graph: g } of graphs) {
      for (let r = 0; r < g.relationCount; r++) {
        const nodes = shown(revealIn(g, { kind: 'relation', relation: r }))
        const expected = [...neighbours(g, r), r].sort((a, b) => a - b)
        expect(nodes.relations, `seed ${seed} relation ${r}`).toEqual(expected)
        const groups = new Set<number>()
        for (let c = g.connectorOffset[r]; c < g.connectorOffset[r + 1]; c++) {
          groups.add(g.connectorGroup[c])
        }
        expect(nodes.groups, `seed ${seed} relation ${r}`).toEqual(
          [...groups].sort((a, b) => a - b)
        )
      }
    }
  })

  it('adds for a column a part of what its relation adds, and the column relation', () => {
    for (const { seed, graph: g } of graphs) {
      for (let r = 0; r < g.relationCount; r++) {
        const ofRelation = revealIn(g, { kind: 'relation', relation: r })
        for (let c = 0; c < g.columns[r].length; c++) {
          const ofColumn = revealIn(g, { kind: 'column', relation: r, column: c })
          const label = `seed ${seed} column ${r}.${c}`
          expect(ofColumn.relations[r], label).toBe(1)
          expect(
            ofColumn.relations.every((v, i) => v <= ofRelation.relations[i]),
            label
          ).toBe(true)
          expect(ofColumn.groups, label).toEqual(ofRelation.groups)
        }
      }
    }
  })

  it('gives a layout input with only shown nodes, after any order of reveals', () => {
    const fake: TextMeasurer = { measure: (text) => text.length * 7 }
    for (const { seed, graph: g } of graphs) {
      let nodes = emptyStepNodes(g)
      for (let r = seed; r < g.relationCount; r += 7) {
        nodes = revealIn(g, { kind: 'relation', relation: r }, nodes)
      }
      const input = buildFullLayoutInput(
        g,
        computeRelationSizes(g, measureRelationTexts(g, fake, fake), null),
        measureGroupWidths(g, fake),
        nodes
      )
      const ids = new Set(input.nodes.map((n) => n.id))
      const { relations, groups } = shown(nodes)
      expect(ids.size, `seed ${seed}`).toBe(relations.length + groups.length)
      expect(
        input.edges.every((e) => ids.has(e.source) && ids.has(e.target)),
        `seed ${seed}`
      ).toBe(true)
    }
  })
})

describe('revealStepNodes on a large graph', () => {
  it('reveals 200 relations of 5000 one after another in less than 500 ms', () => {
    const big = parseLineage(randomLineage(7, 5000).lineage)
    const start = performance.now()
    let nodes = emptyStepNodes(big)
    for (let r = 0; r < 5000; r += 25) {
      const selection: LineageSelection = { kind: 'relation', relation: r }
      nodes = revealStepNodes(big, nodes, selection, computeHighlight(big, selection))
    }
    expect(performance.now() - start).toBeLessThan(500)
    expect(shown(nodes).relations.length).toBeGreaterThanOrEqual(200)
  })
})
