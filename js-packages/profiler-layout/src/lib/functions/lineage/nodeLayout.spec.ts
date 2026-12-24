import type { TextMeasurer } from 'virtual-flow'
import { describe, expect, it } from 'vitest'
import { connector, LINEAGE_V1, lineageOf, randomLineage } from '../../test-support/lineage'
import { buildFullLayoutInput } from './fullLayout'
import { parseLineage } from './graph'
import {
  computeRelationSizes,
  measureGroupWidths,
  measureRelationTexts,
  relationNodeSize
} from './nodeSize'
import { buildSimpleLayout, spreadDown } from './simpleLayout'
import type { Lineage } from './types'

const fake: TextMeasurer = { measure: (text) => text.length * 7 }

// 0 t_a(x, y), 1 t_wide(<long column>), 2 lv local view, 3 v1 view, 4 v2 recursive view.
const longName = 'c'.repeat(100)
const lineage: Lineage = {
  ...LINEAGE_V1,
  relations: [
    { name: 't_a', kind: 'table', columns: ['x', 'y'] },
    { name: 't_wide', kind: 'table', columns: [longName] },
    { name: 'lv', kind: 'local_view', columns: ['x'] },
    { name: 'v1', kind: 'view', columns: ['x'] },
    { name: 'v2', kind: 'view', columns: ['x'] }
  ],
  columns: [
    [[], []],
    [[]],
    [[[0, 0]]],
    [[[2, 0]]],
    [
      [
        [3, 0],
        [4, 0]
      ]
    ]
  ],
  rows: [[], [], [], [], []]
}

describe('lineage layout', () => {
  const graph = parseLineage(lineage)
  const texts = measureRelationTexts(graph, fake, fake)
  const sizes = computeRelationSizes(graph, texts, null)

  it('sizes nodes without columns by default', () => {
    expect(sizes.widths[1]).toBe(200)
    expect(sizes.heights[0]).toBe(32 + 4)
  })

  it('sizes nodes by their shown columns', () => {
    // Shows t_a.y and the long column of t_wide.
    const shown = computeRelationSizes(graph, texts, new Uint8Array([0, 1, 1, 0, 0, 0]))
    expect(shown.widths[1]).toBe(360)
    expect(shown.heights[0]).toBe(32 + 24 + 6 + 4)
    expect(shown.heights[3]).toBe(32 + 4)
  })

  it('lays out tables left, pipeline middle, views right', () => {
    const layout = buildSimpleLayout(graph, sizes, new Float32Array(0))
    const byId = new Map(layout.nodes.map((n) => [n.id, n]))
    expect(byId.has('r2')).toBe(false)
    const pipeline = byId.get('pipeline')!
    for (const t of ['r0', 'r1']) {
      expect(byId.get(t)!.x + byId.get(t)!.width).toBeLessThan(pipeline.x)
    }
    for (const v of ['r3', 'r4']) {
      expect(byId.get(v)!.x).toBeGreaterThan(pipeline.x + pipeline.width)
    }
    // t_a reaches both views (v1 through lv), t_wide reaches none and gets a stub.
    expect(layout.edges.map((e) => e.id).sort()).toEqual(['r0>r3', 'r0>r4', 'r1>pipeline'])
    for (const e of layout.edges) {
      expect(e.points[1]).toBe(e.points[3])
    }
  })

  it('has every relation and no self loops in the full input', () => {
    const input = buildFullLayoutInput(graph, sizes, new Float32Array(0))
    expect(input.nodes).toHaveLength(5)
    expect(input.edges.every((e) => e.source !== e.target)).toBe(true)
    expect(input.edges.map((e) => e.id)).toContain('r3>r4')
  })
})

describe('node sizes at the limits', () => {
  it.each([
    ['an empty name', '', 96],
    ['a short name', 'in', 96],
    ['a medium name', 'x'.repeat(10), 130],
    ['a long name', 'x'.repeat(100), 220]
  ])('clamps the connector width of %s', (_name, name, width) => {
    const g = parseLineage(
      lineageOf([{ name: 't', kind: 'table', connectors: [connector(name, 'x')] }])
    )
    expect(measureGroupWidths(g, fake)[0]).toBe(width)
  })

  // 0 long relation name, 1 recursive view, 2 relation with no columns, 3 long column.
  const g = parseLineage(
    lineageOf([
      { name: 'r'.repeat(60), kind: 'table', columns: [['x', []]] },
      { name: 'rec', kind: 'view', columns: [['x', [[1, 0]]]] },
      { name: 'none', kind: 'view' },
      { name: 'w', kind: 'table', columns: [['c'.repeat(80), []]] }
    ])
  )
  const t = measureRelationTexts(g, fake, fake)
  const all = new Uint8Array(g.columnCount).fill(1)

  it('does not truncate a long relation name', () => {
    expect(computeRelationSizes(g, t, all).widths[0]).toBe(60 * 7 + 54)
  })

  it('adds the self loop icon to the header of a recursive view', () => {
    const width = (graph: typeof g, r: number) =>
      relationNodeSize(graph, measureRelationTexts(graph, fake, fake), r, () => false).width
    const longRec = parseLineage(
      lineageOf([{ name: 'q'.repeat(30), kind: 'view', columns: [['x', [[0, 0]]]] }])
    )
    const longPlain = parseLineage(
      lineageOf([{ name: 'q'.repeat(30), kind: 'view', columns: [['x', []]] }])
    )
    expect(width(longRec, 0) - width(longPlain, 0)).toBe(18)
    expect(width(g, 1)).toBe(200)
  })

  it('gives a relation with no columns the header height, also when all columns show', () => {
    expect(computeRelationSizes(g, t, all).heights[2]).toBe(32 + 4)
  })

  it('limits the width that a long column name needs', () => {
    expect(computeRelationSizes(g, t, all).widths[3]).toBe(360)
    expect(computeRelationSizes(g, t, null).widths[3]).toBe(200)
  })
})

describe('buildSimpleLayout at the limits', () => {
  const layoutOf = (graph: ReturnType<typeof parseLineage>) => {
    const t = measureRelationTexts(graph, fake, fake)
    return buildSimpleLayout(
      graph,
      computeRelationSizes(graph, t, null),
      measureGroupWidths(graph, fake)
    )
  }

  it('shows only the pipeline region for a program with no relations', () => {
    const layout = layoutOf(parseLineage({ ...LINEAGE_V1, relations: [], columns: [], rows: [] }))
    expect(layout.nodes.map((n) => n.id)).toEqual(['pipeline'])
    expect(layout.edges).toEqual([])
    expect(layout.bounds).toEqual({ x: 0, y: 0, width: 400, height: 200 })
  })

  it('shows only the pipeline region for a program with only local views', () => {
    const layout = layoutOf(parseLineage(lineageOf([{ name: 'lv', kind: 'local_view' }])))
    expect(layout.nodes.map((n) => n.id)).toEqual(['pipeline'])
  })

  it('places the groups of a table on its left and of a view on its right, with no overlap', () => {
    const layout = layoutOf(
      parseLineage(
        lineageOf([
          {
            name: 't',
            kind: 'table',
            columns: [['x', []]],
            connectors: [
              connector('a', 'kafka_input'),
              connector('b', 'kafka_input'),
              connector('c', 's3_input')
            ]
          },
          {
            name: 'v',
            kind: 'view',
            columns: [['x', [[0, 0]]]],
            connectors: [connector('o', 'http_output')]
          }
        ])
      )
    )
    const byId = new Map(layout.nodes.map((n) => [n.id, n]))
    const table = byId.get('r0')!
    const view = byId.get('r1')!
    // With no origins, each connector is a group of one.
    const inputs = ['g0', 'g1', 'g2'].map((id) => byId.get(id)!)
    for (const node of inputs) {
      expect(node.x + node.width).toBeLessThan(table.x)
    }
    for (let i = 1; i < inputs.length; i++) {
      expect(inputs[i].y).toBeGreaterThanOrEqual(inputs[i - 1].y + inputs[i - 1].height)
    }
    // All three have their target center at the row of the table. The first group gets it, but
    // not above the region header, and the others move down.
    expect(inputs[0].y).toBe(Math.max(56, table.y + table.height / 2 - 20))
    expect(byId.get('g3')!.x).toBeGreaterThan(view.x + view.width)
    const ids = layout.edges.map((e) => e.id)
    expect(ids).toEqual(expect.arrayContaining(['g0>r0', 'g1>r0', 'g2>r0', 'r1>g3', 'r0>r1']))
    expect(layout.bounds.width).toBe(byId.get('g3')!.x + byId.get('g3')!.width)
    // The region grows to hold the groups below the table.
    expect(layout.bounds.height).toBeGreaterThanOrEqual(inputs[2].y + inputs[2].height)
  })

  it('lays out 5000 relations in less than 2 seconds', () => {
    const graph = parseLineage(randomLineage(9, 5000).lineage)
    const start = performance.now()
    const layout = layoutOf(graph)
    expect(performance.now() - start).toBeLessThan(2000)
    const shown = graph.kinds.filter((k) => k !== 'local_view').length
    expect(layout.nodes.length).toBe(shown + graph.groups.length + 1)
  })
})

describe('buildFullLayoutInput connectors', () => {
  it('joins an input connector to its table and a view to its output connector, with unique edge ids', () => {
    const graph = parseLineage(
      lineageOf([
        {
          name: 't',
          kind: 'table',
          columns: [['x', []]],
          connectors: [connector('in', 'kafka_input')]
        },
        {
          name: 'v',
          kind: 'view',
          columns: [['x', [[0, 0]]]],
          connectors: [connector('out', 'kafka_output')]
        }
      ])
    )
    const t = measureRelationTexts(graph, fake, fake)
    const input = buildFullLayoutInput(
      graph,
      computeRelationSizes(graph, t, null),
      measureGroupWidths(graph, fake)
    )
    expect(input.nodes.map((n) => n.id)).toEqual(['r0', 'r1', 'g0', 'g1'])
    expect(input.edges.map((e) => e.id)).toEqual(['r0>r1', 'g0>r0', 'r1>g1'])
  })

  it('gives unique edge ids on a random graph with cycles', () => {
    for (let seed = 1; seed <= 10; seed++) {
      const graph = parseLineage(randomLineage(seed, 40, { isAcyclic: false }).lineage)
      const t = measureRelationTexts(graph, fake, fake)
      const input = buildFullLayoutInput(
        graph,
        computeRelationSizes(graph, t, null),
        measureGroupWidths(graph, fake)
      )
      const ids = input.edges.map((e) => e.id)
      expect(new Set(ids).size, `seed ${seed}`).toBe(ids.length)
      expect(input.edges.every((e) => e.source !== e.target)).toBe(true)
    }
  })
})

describe('buildFullLayoutInput of Step mode nodes', () => {
  // 0 a and 1 b share one input group, 2 v reads a and b, and also counts the rows of 3 c.
  const graph = parseLineage({
    ...lineageOf([
      {
        name: 'a',
        kind: 'table',
        columns: [['x', []]],
        connectors: [connector('a_in', 'kafka_input', null, 'kafka://k')]
      },
      {
        name: 'b',
        kind: 'table',
        columns: [['y', []]],
        connectors: [connector('b_in', 'kafka_input', null, 'kafka://k')]
      },
      {
        name: 'v',
        kind: 'view',
        columns: [
          ['x', [[0, 0]]],
          ['y', [[1, 0]]]
        ]
      },
      { name: 'c', kind: 'table', columns: [['z', []]] }
    ]),
    row_only_reads: [[2, 3]]
  })
  const inputOf = (relations: number[], groups: number[]) => {
    const t = measureRelationTexts(graph, fake, fake)
    const shown = {
      relations: Uint8Array.from({ length: 4 }, (_, r) => (relations.includes(r) ? 1 : 0)),
      groups: Uint8Array.from({ length: 1 }, (_, g) => (groups.includes(g) ? 1 : 0))
    }
    const input = buildFullLayoutInput(
      graph,
      computeRelationSizes(graph, t, null),
      measureGroupWidths(graph, fake),
      shown
    )
    return { nodes: input.nodes.map((n) => n.id), edges: input.edges.map((e) => e.id) }
  }

  it('has every node and edge when all nodes are shown, like Full mode', () => {
    const t = measureRelationTexts(graph, fake, fake)
    const full = buildFullLayoutInput(
      graph,
      computeRelationSizes(graph, t, null),
      measureGroupWidths(graph, fake)
    )
    expect(inputOf([0, 1, 2, 3], [0])).toEqual({
      nodes: full.nodes.map((n) => n.id),
      edges: full.edges.map((e) => e.id)
    })
  })

  it('has no nodes and no edges when no node is shown', () => {
    expect(inputOf([], [])).toEqual({ nodes: [], edges: [] })
  })

  it('drops the edges to a relation that is not shown, also of a group and of a row-only read', () => {
    expect(inputOf([0, 2], [0])).toEqual({ nodes: ['r0', 'r2', 'g0'], edges: ['r0>r2', 'g0>r0'] })
    expect(inputOf([2, 3], [])).toEqual({ nodes: ['r2', 'r3'], edges: ['r3>r2'] })
  })

  it('shows a group with no shown relation, with no edges', () => {
    expect(inputOf([2], [0])).toEqual({ nodes: ['r2', 'g0'], edges: [] })
  })
})

describe('spreadDown', () => {
  it.each([
    ['no nodes', [], []],
    ['one node at its center', [100], [80]],
    ['a node that would be above the top', [10], [50]],
    ['nodes far apart at their centers', [100, 200], [80, 180]],
    ['nodes with the same center, one below the other', [100, 100, 100], [80, 128, 176]],
    ['a node that is free again after a moved node', [100, 100, 400], [80, 128, 380]]
  ])('places %s', (_name, centerYs, ys) => {
    expect(spreadDown(centerYs, 40, 8, 50)).toEqual(ys)
  })
})

describe('buildSimpleLayout of connector groups', () => {
  const layoutOf = (graph: ReturnType<typeof parseLineage>) =>
    buildSimpleLayout(
      graph,
      computeRelationSizes(graph, measureRelationTexts(graph, fake, fake), null),
      measureGroupWidths(graph, fake)
    )

  it('places a group of two tables between them, with one edge to each table', () => {
    const graph = parseLineage(
      lineageOf([
        {
          name: 't0',
          kind: 'table',
          connectors: [connector('a', 'kafka_input', null, 'kafka://k')]
        },
        { name: 't1', kind: 'table' },
        {
          name: 't2',
          kind: 'table',
          connectors: [connector('b', 'kafka_input', null, 'kafka://k')]
        }
      ])
    )
    const layout = layoutOf(graph)
    const byId = new Map(layout.nodes.map((n) => [n.id, n]))
    const center = (id: string) => byId.get(id)!.y + byId.get(id)!.height / 2
    expect(center('g0')).toBeCloseTo((center('r0') + center('r2')) / 2)
    expect(layout.edges.map((e) => e.id).filter((id) => id.startsWith('g'))).toEqual([
      'g0>r0',
      'g0>r2'
    ])
  })

  it('leaves out a group with only local views, and the edges of a group to local views', () => {
    const graph = parseLineage(
      lineageOf([
        {
          name: 'lv',
          kind: 'local_view',
          connectors: [connector('a', 'kafka_output', null, 'kafka://k')]
        },
        {
          name: 'v',
          kind: 'view',
          connectors: [connector('b', 'kafka_output', null, 'kafka://k')]
        },
        {
          name: 'lv2',
          kind: 'local_view',
          connectors: [connector('c', 'kafka_output', null, 'kafka://j')]
        }
      ])
    )
    const layout = layoutOf(graph)
    expect(layout.nodes.map((n) => n.id).filter((id) => id.startsWith('g'))).toEqual(['g0'])
    expect(layout.edges.map((e) => e.id).filter((id) => id.includes('g'))).toEqual(['r1>g0'])
  })

  it('places no two groups of a column on top of each other, and joins each group to each shown relation, on random graphs', () => {
    for (let seed = 1; seed <= 20; seed++) {
      const graph = parseLineage(randomLineage(seed, 60, { connectorRate: 0.8 }).lineage)
      const layout = layoutOf(graph)
      const where = `seed ${seed}`
      const groupNodes = layout.nodes.filter((n) => n.id.startsWith('g'))
      for (const column of [true, false]) {
        const nodes = groupNodes
          .filter((n) => graph.groups[Number(n.id.slice(1))].isInput === column)
          .sort((a, b) => a.y - b.y)
        for (let i = 1; i < nodes.length; i++) {
          expect(nodes[i].y, where).toBeGreaterThanOrEqual(nodes[i - 1].y + nodes[i - 1].height)
        }
        for (const node of nodes) {
          expect(node.y + node.height, where).toBeLessThanOrEqual(layout.bounds.height)
        }
      }
      const groupEdges = layout.edges.filter((e) => e.id.includes('g')).map((e) => e.id)
      const expected = graph.groups.flatMap(({ isInput, relations }, g) =>
        relations
          .filter((r) => graph.kinds[r] !== 'local_view')
          .map((r) => (isInput ? `g${g}>r${r}` : `r${r}>g${g}`))
      )
      expect(groupEdges.sort(), where).toEqual(expected.sort())
    }
  })
})

describe('measureGroupWidths', () => {
  it('adds the count badge to a group of more than one connector', () => {
    const graph = parseLineage(
      lineageOf([
        {
          name: 't',
          kind: 'table',
          connectors: [
            connector('a', 'kafka_input', null, 'kafka://bbbbbbbbbb'),
            connector('b', 'kafka_input', null, 'kafka://bbbbbbbbbb'),
            connector('c', 'kafka_input', null, 'kafka://cccccccccc')
          ]
        }
      ])
    )
    const [two, one] = measureGroupWidths(graph, fake)
    // The badge is the digit and 18px around it.
    expect(two - one).toBe(7 + 18)
  })
})
