import { describe, expect, it } from 'vitest'
import {
  connector,
  lineageOf,
  type RelationSpec,
  randomLineage
} from '../../../test-support/lineage'
import { parseLineage } from '../graph'
import type { Lineage } from '../types'
import { createModel, findRelation, flowDepth, reach, routeBetween } from './model'
import { columnsOf, lineageRecord, recordToCsv, recordToJson } from './record'
import {
  FIRST_COUNT,
  type FocusOptions,
  focusScene,
  overviewScene,
  pathScene,
  READABLE_ZOOM,
  type Scene,
  SIZE
} from './scene'
import { definedRelations, splitStatements, statementAt } from './statements'
import { columnSummary, pipelineSummary, relationSummary, type SummaryPart } from './summary'
import { columnId, columnLabel, traceColumn } from './trace'

const modelOf = (lineage: Lineage) => createModel(parseLineage(lineage))

/** orders -> clean -> revenue, and customers filters `clean`. `audit` only counts the rows of `clean`. */
const shop = () => {
  const lineage = lineageOf([
    {
      name: 'orders',
      kind: 'table',
      columns: [
        ['price', []],
        ['quantity', []]
      ],
      connectors: [connector('c', 'kafka_input', 'kafka://host/orders')]
    },
    { name: 'customers', kind: 'table', columns: [['id', []]] },
    {
      name: 'clean',
      kind: 'local_view',
      columns: [
        [
          'amount',
          [
            [0, 0],
            [0, 1]
          ]
        ],
        ['price', [[0, 0]]]
      ],
      rows: [[1, 0]]
    },
    { name: 'revenue', kind: 'view', columns: [['total', [[2, 0]]]] },
    { name: 'audit', kind: 'view', columns: [['n', []]] }
  ])
  lineage.row_only_reads = [[4, 2]]
  // amount is transformed (D:T), price is copied, total is aggregated (D:A), and the row edge is a join (I:J).
  lineage.columns[2][0] = [
    [0, 0, 1],
    [0, 1, 1]
  ]
  lineage.columns[3][0] = [[2, 0, 2]]
  lineage.rows[2] = [[1, 0, 5]]
  return modelOf(lineage)
}

/** t0 -> v1 -> ... -> v(length - 1), each with one copied column. */
const chain = (length: number, kindOf: (i: number) => string = () => 'local_view') =>
  modelOf(
    lineageOf(
      Array.from(
        { length },
        (_, i): RelationSpec => ({
          name: `v${i}`,
          kind: i === 0 ? 'table' : i === length - 1 ? 'view' : kindOf(i),
          columns: [['c', i === 0 ? [] : [[i - 1, 0]]]]
        })
      )
    )
  )

const textOf = (model: ReturnType<typeof shop>, parts: SummaryPart[]) =>
  parts
    .map((p) =>
      typeof p === 'string' ? p : 'strong' in p ? p.strong : model.graph.names[p.relation]
    )
    .join('')

const overlaps = (scene: Scene) =>
  scene.nodes.flatMap((a, i) =>
    scene.nodes
      .slice(i + 1)
      .filter(
        (b) =>
          a.x < b.x + b.width && b.x < a.x + a.width && a.y < b.y + b.height && b.y < a.y + a.height
      )
      .map((b) => `${a.id} ${b.id}`)
  )

const focusOptions = (focus: number, more: Partial<FocusOptions> = {}): FocusOptions => ({
  focus,
  selected: null,
  previous: null,
  placement: new Map(),
  expanded: new Set(),
  links: [],
  limits: {},
  columnFilter: '',
  columnLimit: FIRST_COUNT,
  ...more
})

describe('model', () => {
  it('follows views that only count rows', () => {
    const { graph } = shop()
    expect([...reach(graph, 0, 'down').keys()].sort()).toEqual([2, 3, 4])
    expect(routeBetween(graph, 4, 0)).toEqual({ direction: 'up', path: [4, 2, 0] })
    expect(routeBetween(graph, 0, 1)).toBeNull()
  })

  it('finds a name in any case, and prefers the exact one', () => {
    const { graph } = modelOf(
      lineageOf([
        { name: 'T', kind: 'table' },
        { name: 't', kind: 'table' }
      ])
    )
    expect(findRelation(graph, 'T')).toBe(0)
    expect(findRelation(graph, 't')).toBe(1)
    expect(findRelation(shop().graph, 'ORDERS')).toBe(0)
    expect(findRelation(shop().graph, 'gone')).toBeNull()
  })

  it('gives a depth for a cycle and for a very long chain', () => {
    expect([...flowDepth(3, (i) => [[2], [0], [1]][i])]).toHaveLength(3)
    const depth = flowDepth(50_000, (i) => (i ? [i - 1] : []))
    expect(depth[49_999]).toBe(49_999)
    // The first visit starts at the end of the chain.
    expect(flowDepth(50_000, (i) => (i < 49_999 ? [i + 1] : []))[0]).toBe(49_999)
  })
})

describe('traceColumn', () => {
  it('keeps how each column is made', () => {
    const model = shop()
    expect(columnLabel(model, 2, 0)).toBe('Transformed')
    expect(columnLabel(model, 2, 1)).toBe('Copied')
    expect(columnLabel(model, 3, 0)).toBe('Aggregated')
    expect(columnLabel(model, 0, 0)).toBeNull()
  })

  it('separates values, conditions and changed rows', () => {
    const model = shop()
    const total = traceColumn(model, 3, 0)
    expect(total.steps.map((s) => [s.distance, s.labels])).toEqual([
      [1, ['Aggregated']],
      [2, ['Transformed']],
      [2, ['Transformed']]
    ])
    expect(total.conditions).toEqual([{ from: columnId(model, 1, 0), relation: 2, label: 'Join' }])
    // The customer id is in no value, but it decides the rows of `clean` and of its readers.
    const id = traceColumn(model, 1, 0)
    expect(id.cells.size).toBe(1)
    expect([...id.rowsAffected].sort()).toEqual([2, 3, 4])
  })

  it('agrees with a brute-force walk of random graphs, also with cycles', () => {
    for (let seed = 0; seed < 60; seed++) {
      const { lineage, columnEdges } = randomLineage(seed, 14, { isAcyclic: seed % 2 === 0 })
      const model = modelOf(lineage)
      const edges = columnEdges
        .filter(([a, , b]) => a !== b)
        .map(([a, b, c, d]) => [columnId(model, a, b), columnId(model, c, d)])
      const walk = (start: number, from: number, to: number) => {
        const seen = new Set([start])
        for (const cell of seen) {
          edges
            .filter((e) => e[from] === cell)
            .forEach((e) => {
              seen.add(e[to])
            })
        }
        return seen
      }
      for (let cell = 0; cell < model.graph.columnCount; cell++) {
        const relation = model.columnRelation[cell]
        const { cells } = traceColumn(model, relation, cell - model.graph.columnOffset[relation])
        const expected = new Set([...walk(cell, 1, 0), ...walk(cell, 0, 1)])
        expect(new Set(cells.keys()), `seed ${seed}, cell ${cell}`).toEqual(expected)
      }
    }
  })
})

describe('scenes', () => {
  it('grows with the focus in place, and moves another relation only away from it', () => {
    for (const isAcyclic of [true, false]) {
      const { lineage } = randomLineage(3, 40, { edgeRate: 0.3, isAcyclic })
      const model = modelOf(lineage)
      for (let focus = 0; focus < 40; focus++) {
        const placement = new Map()
        const before = focusScene(model, focusOptions(focus, { placement }))
        const expanded = new Set(
          before.nodes.flatMap((n) =>
            n.type === 'relation' && n.expand ? [`${n.relation}:${n.expand.direction}`] : []
          )
        )
        const after = focusScene(model, focusOptions(focus, { placement, expanded }))
        const at = new Map(after.nodes.map((n) => [n.id, n]))
        const home = at.get(`r${focus}`)!
        for (const node of before.nodes.filter((n) => n.type === 'relation')) {
          const { x, y } = at.get(node.id)!
          if (x === node.x) {
            expect(y).toBe(node.y)
          } else {
            expect(node.id).not.toBe(home.id)
            expect(Math.abs(x - home.x)).toBeGreaterThan(Math.abs(node.x - home.x))
          }
        }
        expect(overlaps(after)).toEqual([])
        if (isAcyclic) {
          expect(after.edges.filter((e) => e.x1 >= e.x2)).toEqual([])
        }
      }
    }
  })

  it('puts a table left of all views that it feeds, and lights every way to the focus', () => {
    // products feeds risk through stock, and through enriched and confirmed.
    const [products, enriched, confirmed, stock, risk] = [0, 1, 2, 3, 4]
    const relation = (name: string, kind: RelationSpec['kind'], from: number[]): RelationSpec => ({
      name,
      kind,
      columns: [['c', from.map((r) => [r, 0])]]
    })
    const model = modelOf(
      lineageOf([
        relation('products', 'table', []),
        relation('enriched', 'local_view', [products]),
        relation('confirmed', 'local_view', [enriched]),
        relation('stock', 'local_view', [products]),
        relation('risk', 'view', [stock, confirmed])
      ])
    )
    const placement = new Map()
    const x = (scene: Scene, r: number) => scene.nodes.find((n) => n.id === `r${r}`)!.x
    // The order of the clicks does not matter.
    focusScene(model, focusOptions(risk, { placement, expanded: new Set([`${stock}:up`]) }))
    const expanded = new Set([`${stock}:up`, `${confirmed}:up`])
    const scene = focusScene(model, focusOptions(risk, { placement, expanded, selected: products }))
    expect(x(scene, products)).toBeLessThan(x(scene, enriched))
    expect(x(scene, enriched)).toBeLessThan(x(scene, confirmed))
    expect(scene.edges).toHaveLength(5)
    expect(scene.edges.every((e) => e.tone === 'lit')).toBe(true)
    // `enriched` has only one way to the focus.
    const other = focusScene(model, focusOptions(risk, { placement, expanded, selected: enriched }))
    const lit = other.edges.filter((e) => e.tone === 'lit').map((e) => e.id)
    expect(lit.sort()).toEqual(['r1>r2', 'r2>r4'])
  })

  it('shows eight relations on a side, and says how many there are', () => {
    const tables = Array.from(
      { length: 20 },
      (_, i): RelationSpec => ({
        name: `t${i}`,
        kind: 'table',
        columns: [['c', []]]
      })
    )
    const model = modelOf(
      lineageOf([
        ...tables,
        { name: 'v', kind: 'view', columns: [['c', tables.map((_, i) => [i, 0])]] }
      ])
    )
    for (const scene of [overviewScene(model, {}), focusScene(model, focusOptions(20))]) {
      expect(scene.nodes.filter((n) => n.type === 'relation')).toHaveLength(FIRST_COUNT + 1)
      expect(scene.nodes.find((n) => n.type === 'more')).toMatchObject({ shown: 8, total: 20 })
    }
  })

  it('marks a line as row-only unless it has a column edge or a GROUP BY key', () => {
    const rowOnlyIn = (scene: Scene) => (from: number, to: number) =>
      scene.edges.find((e) => e.from === from && e.to === to)?.isRowOnly
    const shopRowOnly = rowOnlyIn(focusScene(shop(), focusOptions(2)))
    expect(shopRowOnly(2, 4), 'row_only_reads').toBe(true)
    expect(shopRowOnly(1, 2), 'join condition in rows').toBe(true)
    expect(shopRowOnly(2, 3), 'column edge').toBe(false)
    expect(shopRowOnly(0, 2), 'column edge').toBe(false)

    const grouped = lineageOf([
      { name: 't', kind: 'table', columns: [['k', []]] },
      { name: 'v', kind: 'view', columns: [['n', []]] }
    ])
    grouped.rows[1] = [[0, 0, grouped.kinds.indexOf('I:G')]]
    const groupedRowOnly = rowOnlyIn(focusScene(modelOf(grouped), focusOptions(1)))
    expect(groupedRowOnly(0, 1), 'GROUP BY key in rows').toBe(false)
  })

  it('draws direct lines when there are no intermediate views', () => {
    const model = chain(2)
    const scene = overviewScene(model, {})
    expect(scene.nodes.map((n) => n.type)).toEqual(['relation', 'relation'])
    expect(scene.edges).toHaveLength(1)
  })

  it('folds the middle of a long path so that it fits, and never the ends or the start', () => {
    const model = chain(14)
    for (const relation of [0, 6, 13]) {
      const options = { relation, column: 0, selected: null, hasConditions: false, width: 1000 }
      const scene = pathScene(model, { ...options, unfolded: new Set() })
      const width = Math.max(...scene.nodes.map((n) => n.x + n.width))
      expect(width * READABLE_ZOOM).toBeLessThanOrEqual(1000)
      const ids = scene.nodes.map((n) => n.id)
      expect(ids).toEqual(expect.arrayContaining(['r0', `r${relation}`, 'r13']))
      const fold = scene.nodes.find((n) => n.type === 'fold')!
      const opened = pathScene(model, { ...options, unfolded: new Set(fold.levels) })
      expect(opened.nodes.map((n) => n.id)).toContain(`r${fold.levels[0]}`)
    }
  })

  it('folds a step that only copies before a step that shows an output view', () => {
    const model = chain(6, (i) => (i === 4 ? 'view' : 'local_view'))
    // Only one step is too many.
    const width = (6 * SIZE.pathWidth + 5 * SIZE.pathGap) * READABLE_ZOOM
    const scene = pathScene(model, {
      relation: 0,
      column: 0,
      selected: null,
      hasConditions: false,
      unfolded: new Set(),
      width
    })
    const fold = scene.nodes.find((n) => n.type === 'fold')
    expect(fold).toMatchObject({ isCopyOnly: true })
    expect(fold?.type === 'fold' && fold.relations).not.toContain(4)
  })

  it('never folds the selected item', () => {
    const scene = pathScene(chain(14), {
      relation: 0,
      column: 0,
      selected: { relation: 7, column: 0 },
      hasConditions: false,
      unfolded: new Set(),
      width: 1000
    })
    expect(scene.nodes.map((n) => n.id)).toContain('r7')
  })
})

describe('summary', () => {
  it('describes the pipeline, a relation and a column', () => {
    const model = shop()
    expect(textOf(model, pipelineSummary(model))).toBe(
      'This pipeline turns 2 tables into 2 output views. Each table feeds all of them.'
    )
    expect(textOf(model, relationSummary(model, 0))).toBe(
      'orders feeds 2 of 2 output views through 1 intermediate view.'
    )
    expect(textOf(model, relationSummary(model, 3))).toBe(
      'revenue is built from 2 tables through 1 intermediate view.'
    )
    expect(textOf(model, columnSummary(model, 3, 0))).toBe(
      'total is calculated from 2 source columns. No other view uses it.'
    )
    expect(textOf(model, columnSummary(model, 1, 0))).toBe(
      'id is a source column. A change to it can affect 3 views.'
    )
  })
})

describe('summary of a small pipeline', () => {
  it('does not say that tables turn into zero views', () => {
    const tables = modelOf(lineageOf([{ name: 't', kind: 'table' }]))
    expect(pipelineSummary(tables)).toEqual(['This pipeline has 1 table and no output views.'])
    const views = modelOf(lineageOf([{ name: 'v', kind: 'view' }]))
    expect(pipelineSummary(views)).toEqual(['This pipeline has 1 output view and no tables.'])
  })
})

describe('record', () => {
  const info = { pipeline: 'shop', programVersion: 3, compilerVersion: '1.0' }

  it('has each value, and each condition with no step', () => {
    const model = shop()
    const rows = lineageRecord(model, columnsOf(model, [3]))
    expect(rows).toHaveLength(4)
    expect(rows[1]).toEqual({
      column: 'revenue.total',
      step: 2,
      reads: 'orders.price',
      into: 'clean.amount',
      how: 'Transformed',
      source: 'kafka://host/orders'
    })
    expect(rows[3]).toMatchObject({
      step: '',
      reads: 'customers.id',
      into: 'clean (rows)',
      how: 'Join'
    })
    expect(JSON.parse(recordToJson(info, rows, 'now')).dependencies).toEqual(rows)
  })

  it('writes CSV that quotes text and does not run as a formula', () => {
    const row = { column: '=a"b', step: 1, reads: 'x,y', into: 'z', how: 'Copied', source: '' }
    const [header, line] = recordToCsv(info, [row], 'now').split('\n')
    expect(header).toBe(
      'pipeline,program_version,compiler_version,exported_at,column,step,reads,into,how,source'
    )
    expect(line).toBe('"shop","3","1.0","now","\'=a""b","1","x,y","z","Copied",""')
  })
})

describe('statements', () => {
  const code = `-- CREATE TABLE commented (a INT);
CREATE TABLE T (a INT, b VARCHAR DEFAULT ';') WITH ('x' = 'it''s; fine');
/* CREATE VIEW hidden AS SELECT 1; */
CREATE MATERIALIZED VIEW "My ""View" AS
  SELECT a -- a; b
  FROM t;
create local view v2 as select 1`

  it('splits only at the semicolons of the SQL', () => {
    expect(splitStatements(code)).toHaveLength(3)
  })

  it('finds the defined names with their lines, and skips comments', () => {
    expect(definedRelations(code)).toEqual([
      { name: 't', line: 2 },
      { name: 'My "View', line: 4 },
      { name: 'v2', line: 7 }
    ])
  })

  it('gives the whole statement around the span of a name', () => {
    expect(statementAt(code, [4, 26, 4, 35])).toMatch(/^CREATE MATERIALIZED VIEW[\s\S]*FROM t;$/)
    expect(statementAt(code, [99, 1, 99, 2])).toBeNull()
    expect(statementAt(code, null)).toBeNull()
  })
})
