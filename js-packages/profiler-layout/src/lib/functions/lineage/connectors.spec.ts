import { describe, expect, it } from 'vitest'
import { connector, LINEAGE_V1, lineageOf, randomLineage } from '../../test-support/lineage'
import {
  computeConnections,
  connectorProtocol,
  endpointTail,
  groupIconTransport,
  groupLabel,
  groupMark,
  originLabel
} from './connectors'
import { parseLineage } from './graph'
import { computeHighlight } from './reach'
import { type Lineage, type LineageSelection, Mark } from './types'

describe('endpointTail', () => {
  it.each([
    ['kafka://b1.example.com,b2.example.com/orders', 'orders'],
    ['s3://my-bucket/data/2026/', '2026'],
    ['postgres://db.example.com/sales/public.orders', 'public.orders'],
    ['${secret:kubernetes:crm/uri}', '${secret:kubernetes:crm/uri}'],
    ['nats://nats.example.com', 'nats.example.com']
  ])('%s', (endpoint, tail) => {
    expect(endpointTail(endpoint)).toBe(tail)
  })
})

describe('connectorProtocol', () => {
  it.each([
    ['kafka_input', 'kafka'],
    ['delta_table_output', 'deltalake'],
    ['postgres_cdc_input', 'postgres_cdc'],
    ['datagen', 'datagen']
  ])('%s', (transport, protocol) => {
    expect(connectorProtocol(transport)).toBe(protocol)
  })
})

describe('computeConnections', () => {
  // 0 t(x) with connectors 0 and 1, 1 v(x) reads t, with connector 2.
  const graph = parseLineage({
    ...LINEAGE_V1,
    relations: [
      { name: 't', kind: 'table', columns: ['x'] },
      { name: 'v', kind: 'view', columns: ['x'] }
    ],
    columns: [[[]], [[[0, 0]]]],
    rows: [[], []],
    connectors: [
      [
        { name: 'in', transport: 'kafka_input', external: true },
        { name: 'in2', transport: 's3_input', external: true }
      ],
      [{ name: 'out', transport: 'kafka_output', external: true }]
    ]
  } as Lineage)

  it('lists the relations upstream and downstream of a relation, with their connectors', () => {
    const highlight = computeHighlight(graph, { kind: 'relation', relation: 1 })
    expect(computeConnections(graph, highlight)).toEqual({
      upstream: [{ relation: 0, connectors: [0, 1] }],
      downstream: [{ relation: 1, connectors: [2] }]
    })
  })

  it('lists only the connector of the selected input group upstream', () => {
    const highlight = computeHighlight(graph, { kind: 'group', group: 0 })
    expect(computeConnections(graph, highlight)).toEqual({
      upstream: [{ relation: 0, connectors: [0] }],
      downstream: [{ relation: 1, connectors: [2] }]
    })
  })
})

describe('endpointTail of unusual endpoints', () => {
  it.each([
    ['an empty endpoint', '', ''],
    ['only a slash', '/', '/'],
    ['a scheme with no host', 'kafka://', 'kafka://'],
    ['a host and port with no scheme', 'broker:9092', 'broker:9092'],
    ['a relative path', 'data/input.json', 'input.json'],
    ['a file URL', 'file:///var/data/x.csv', 'x.csv'],
    ['many trailing slashes', 's3://bucket/a///', 'a'],
    ['a secret with a slash in the host', 's3://${secret:kubernetes:crm/bucket}/data', 'data'],
    [
      'a secret with a slash at the end',
      's3://bucket/${secret:kubernetes:crm/path}',
      '${secret:kubernetes:crm/path}'
    ],
    ['two secrets', '${secret:k:a/b}/${secret:k:c/d}', '${secret:k:c/d}'],
    ['a nested reference', 'x/${a${b}/c}', '${a${b}/c}'],
    ['an unclosed reference', 'x/${secret:a/b', '${secret:a/b'],
    ['a close brace with no reference', 'a}/b', 'b']
  ])('of %s', (_name, endpoint, tail) => {
    expect(endpointTail(endpoint)).toBe(tail)
  })
})

describe('connectorProtocol of unusual transports', () => {
  it.each([
    ['', ''],
    ['delta_table', 'deltalake'],
    ['kafka_input_output', 'kafka_input'],
    ['my_input_reader', 'my_input_reader'],
    ['unknown_future_output', 'unknown_future'],
    // Names of `Object.prototype` members are plain names.
    ['constructor', 'constructor'],
    ['toString_input', 'toString'],
    ['__proto__', '__proto__']
  ])('%j', (transport, protocol) => {
    expect(connectorProtocol(transport)).toBe(protocol)
  })
})

// 0 t (connectors 0, 1), 1 lv (local view), 2 v (connector 2) reads t through lv,
// 3 other (table, connector 3), 4 lonely (view with no connectors and no lineage).
const sample = () =>
  parseLineage(
    lineageOf([
      {
        name: 't',
        kind: 'table',
        columns: [['x', []]],
        connectors: [connector('in', 'kafka_input'), connector('in2', 's3_input')]
      },
      { name: 'lv', kind: 'local_view', columns: [['x', [[0, 0]]]] },
      {
        name: 'v',
        kind: 'view',
        columns: [['x', [[1, 0]]]],
        connectors: [connector('out', 'kafka_output')]
      },
      {
        name: 'other',
        kind: 'table',
        columns: [['y', []]],
        connectors: [connector('o', 'http_input')]
      },
      { name: 'lonely', kind: 'view', columns: [['k', []]] }
    ])
  )

// With no origins, each connector is a group of one, and group g is connector g.
describe('groupMark', () => {
  const graph = sample()

  it('marks no group without a selection', () => {
    const h = computeHighlight(graph, null)
    expect([0, 1, 2, 3].map((g) => groupMark(graph, h, g))).toEqual([0, 0, 0, 0])
  })

  it('marks the selected group, the other group of its relation and the traced ones', () => {
    const h = computeHighlight(graph, { kind: 'group', group: 1 })
    expect([0, 1, 2, 3].map((g) => groupMark(graph, h, g))).toEqual([
      Mark.Related,
      Mark.Selected,
      Mark.Related,
      Mark.None
    ])
  })

  it('marks the groups of a selected relation as related', () => {
    const h = computeHighlight(graph, { kind: 'relation', relation: 2 })
    expect([0, 1, 2, 3].map((g) => groupMark(graph, h, g))).toEqual([
      Mark.Related,
      Mark.Related,
      Mark.Related,
      Mark.None
    ])
  })
})

describe('computeConnections of special selections', () => {
  const graph = sample()
  const connections = (selection: Parameters<typeof computeHighlight>[1]) =>
    computeConnections(graph, computeHighlight(graph, selection))

  it('lists nothing without a selection', () => {
    expect(connections(null)).toEqual({ upstream: [], downstream: [] })
  })

  it('lists a local view between a table and a view, with no connectors', () => {
    expect(connections({ kind: 'relation', relation: 2 })).toEqual({
      upstream: [
        { relation: 0, connectors: [0, 1] },
        { relation: 1, connectors: [] }
      ],
      downstream: [{ relation: 2, connectors: [2] }]
    })
  })

  it('lists a selected local view on neither side', () => {
    expect(connections({ kind: 'relation', relation: 1 })).toEqual({
      upstream: [{ relation: 0, connectors: [0, 1] }],
      downstream: [{ relation: 2, connectors: [2] }]
    })
  })

  it('lists a selected table with no lineage only upstream', () => {
    expect(connections({ kind: 'relation', relation: 3 })).toEqual({
      upstream: [{ relation: 3, connectors: [3] }],
      downstream: []
    })
  })

  it('lists a selected view with no lineage and no connectors only downstream', () => {
    expect(connections({ kind: 'relation', relation: 4 })).toEqual({
      upstream: [],
      downstream: [{ relation: 4, connectors: [] }]
    })
  })

  it('lists only the connector of the selected output group downstream', () => {
    expect(connections({ kind: 'group', group: 2 })).toEqual({
      upstream: [
        { relation: 0, connectors: [0, 1] },
        { relation: 1, connectors: [] }
      ],
      downstream: [{ relation: 2, connectors: [2] }]
    })
  })

  it('lists a view of a cycle on both sides', () => {
    // a and b read each other, as in a recursive query.
    const cycle = parseLineage(
      lineageOf([
        { name: 'a', kind: 'view', columns: [['x', [[1, 0]]]] },
        { name: 'b', kind: 'view', columns: [['x', [[0, 0]]]] }
      ])
    )
    expect(
      computeConnections(cycle, computeHighlight(cycle, { kind: 'relation', relation: 0 }))
    ).toEqual({
      upstream: [{ relation: 1, connectors: [] }],
      downstream: [
        { relation: 0, connectors: [] },
        { relation: 1, connectors: [] }
      ]
    })
  })
})

describe('computeConnections on random DAGs', () => {
  it('lists each relation on one side only, with all its connectors, and only the connectors of a selected group on its side', () => {
    for (let seed = 1; seed <= 30; seed++) {
      const graph = parseLineage(randomLineage(seed, 25).lineage)
      const selections: LineageSelection[] = []
      for (let r = 0; r < graph.relationCount; r++) {
        selections.push({ kind: 'relation', relation: r })
      }
      for (let g = 0; g < graph.groups.length; g++) {
        selections.push({ kind: 'group', group: g })
      }
      for (const selection of selections) {
        const where = `seed ${seed}, selection ${JSON.stringify(selection)}`
        const h = computeHighlight(graph, selection)
        const { upstream, downstream } = computeConnections(graph, h)
        const up = upstream.map((x) => x.relation)
        const down = downstream.map((x) => x.relation)
        expect(
          up.filter((r) => down.includes(r)),
          where
        ).toEqual([])
        // In relation order, and the side follows the highlight.
        expect(up, where).toEqual([...up].sort((a, b) => a - b))
        expect(down, where).toEqual([...down].sort((a, b) => a - b))
        const group = selection.kind === 'group' ? graph.groups[selection.group] : null
        const selected =
          selection.kind === 'group'
            ? graph.groups[selection.group].relations
            : [selection.relation]
        for (let r = 0; r < graph.relationCount; r++) {
          const isSelf = selected.includes(r)
          const kind = graph.kinds[r]
          // A selected group is the end of the data flow, so its own side lists only its relations.
          const isOwnSide = (side: 'table' | 'view') =>
            group !== null && (group.isInput ? 'table' : 'view') === side
          const isUp = isOwnSide('table')
            ? isSelf
            : h.upstream[r] === 1 || (isSelf && kind === 'table')
          const isDown = isOwnSide('view')
            ? isSelf
            : h.downstream[r] === 1 || (isSelf && kind === 'view')
          expect(up.includes(r), where).toBe(isUp)
          expect(down.includes(r), where).toBe(isDown)
        }
        for (const { relation, connectors } of [...upstream, ...downstream]) {
          const all = []
          for (
            let c = graph.connectorOffset[relation];
            c < graph.connectorOffset[relation + 1];
            c++
          ) {
            all.push(c)
          }
          const isOwn = group !== null && group.relations.includes(relation)
          expect(connectors, where).toEqual(
            isOwn ? all.filter((c) => group.connectors.includes(c)) : all
          )
        }
      }
    }
  })
})

describe('computeConnections of a selected output group', () => {
  it('does not list the views that read the view of the connector', () => {
    // v has the connector, w reads v. The data of the connector does not flow into w.
    const graph = parseLineage(
      lineageOf([
        { name: 'v', kind: 'view', columns: [['x', []]], connectors: [connector('out', 'x')] },
        { name: 'w', kind: 'view', columns: [['x', [[0, 0]]]] }
      ])
    )
    const h = computeHighlight(graph, { kind: 'group', group: 0 })
    expect(computeConnections(graph, h)).toEqual({
      upstream: [],
      downstream: [{ relation: 0, connectors: [0] }]
    })
  })
})

describe('originLabel', () => {
  it.each([
    ['api:pipeline', 'Pipeline HTTP API'],
    ['internal:datagen', 'datagen'],
    ['internal:empty_input', 'empty'],
    ['file://', 'Local files'],
    ['kafka://b1.example.com', 'b1.example.com'],
    ['kafka://b1.example.com,b2.example.com,b3.example.com', 'b1.example.com +2'],
    ['kafka://${secret:kubernetes:kafka/brokers}', '${secret:kubernetes:kafka/brokers}'],
    ['s3://lake', 'lake'],
    ['abfss://lake@account.dfs.core.windows.net', 'lake'],
    ['https://catalog.example.com:8181/api/catalog', 'catalog.example.com:8181'],
    ['postgres://db.example.com', 'db.example.com'],
    ['glue://eu-west-1', 'glue eu-west-1'],
    ['glue://', 'glue'],
    ['s3tables://us-east-2', 's3tables us-east-2'],
    ['${secret:kubernetes:pg/uri}', '${secret:kubernetes:pg/uri}'],
    ['not a uri', 'not a uri']
  ])('%s', (origin, label) => {
    expect(originLabel(origin)).toBe(label)
  })
})

describe('the node of a group', () => {
  // 0 t: a and b on s3://lake (two transports), c with no origin.
  // 1 u: d on s3://lake, e on gs://lake with two transports.
  const graph = parseLineage(
    lineageOf([
      {
        name: 't',
        kind: 'table',
        columns: [['x', []]],
        connectors: [
          connector('a', 's3_input', null, 's3://lake'),
          connector('b', 'delta_table_input', null, 's3://lake'),
          connector('c', 'url_input')
        ]
      },
      {
        name: 'u',
        kind: 'table',
        columns: [['x', []]],
        connectors: [
          connector('d', 's3_input', null, 's3://lake'),
          connector('e', 'delta_table_input', null, 'gs://lake'),
          connector('f', 'iceberg_input', null, 'gs://lake')
        ]
      },
      { name: 'v', kind: 'view', columns: [['x', [[0, 0]]]] }
    ])
  )

  it('is labeled with the origin, or the name of a connector with no origin', () => {
    expect(graph.groups.map((_, g) => groupLabel(graph, g))).toEqual(['lake', 'c', 'lake'])
  })

  it('shows the icon of the one transport, else of the origin scheme, else the generic icon', () => {
    const single = parseLineage(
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
    expect(groupIconTransport(single, 0)).toBe('kafka_input')
    expect(groupIconTransport(graph, 0)).toBe('s3_input')
    expect(groupIconTransport(graph, 1)).toBe('url_input')
    expect(groupIconTransport(graph, 2)).toBe('')
  })

  it('is related when one of its relations is traced', () => {
    // Only t is upstream of v, so the s3 group of t and u is related, the gs group of u is not.
    const h = computeHighlight(graph, { kind: 'relation', relation: 2 })
    expect(graph.groups.map((_, g) => groupMark(graph, h, g))).toEqual([
      Mark.Related,
      Mark.Related,
      Mark.None
    ])
  })

  it('is related when only a later relation of it is traced', () => {
    // u is selected: the s3 group (t, u) and the gs group (u) are related, the group of t is not.
    const h = computeHighlight(graph, { kind: 'relation', relation: 1 })
    expect(graph.groups.map((_, g) => groupMark(graph, h, g))).toEqual([
      Mark.Related,
      Mark.None,
      Mark.Related
    ])
  })

  it('lists the relations of a selected group with only the connectors of the group', () => {
    const h = computeHighlight(graph, { kind: 'group', group: 0 })
    expect(computeConnections(graph, h)).toEqual({
      upstream: [
        { relation: 0, connectors: [0, 1] },
        { relation: 1, connectors: [3] }
      ],
      downstream: [{ relation: 2, connectors: [] }]
    })
  })
})
