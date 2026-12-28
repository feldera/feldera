import { describe, expect, it } from 'vitest'
import { connector, lineageOf, randomLineage } from '../../test-support/lineage'
import { parseLineage } from './graph'
import { searchLineage } from './search'

const graph = parseLineage(
  lineageOf([
    { name: 'Orders', kind: 'table', columns: [['order_id', []]] },
    { name: 'big_orders', kind: 'view', columns: [['ID', [[0, 0]]]] },
    { name: 'empty', kind: 'local_view' },
    { name: 'a.b(c)', kind: 'view', columns: [['x.y', []]] }
  ])
)
const labels = (query: string, limit?: number) =>
  searchLineage(graph, query, limit).map((hit) => hit.label)

describe('searchLineage', () => {
  it.each(['', '   ', '\t\n'])('finds nothing for the blank query %j', (query) => {
    expect(searchLineage(graph, query)).toEqual([])
  })

  it('ignores case and the spaces around the query', () => {
    expect(labels('  ORDER ')).toEqual(['Orders', 'big_orders', 'Orders.order_id'])
  })

  it('finds a column with the relation, kind and column index', () => {
    expect(searchLineage(graph, 'id')).toEqual([
      {
        selection: { kind: 'column', relation: 0, column: 0 },
        label: 'Orders.order_id',
        icon: { kind: 'table' }
      },
      {
        selection: { kind: 'column', relation: 1, column: 0 },
        label: 'big_orders.ID',
        icon: { kind: 'view' }
      }
    ])
  })

  it('finds a relation with no columns', () => {
    expect(searchLineage(graph, 'empt')).toEqual([
      { selection: { kind: 'relation', relation: 2 }, label: 'empty', icon: { kind: 'local_view' } }
    ])
  })

  it('reads regular expression characters as text', () => {
    expect(labels('.')).toEqual(['a.b(c)', 'a.b(c).x.y'])
    expect(labels('b(c')).toEqual(['a.b(c)'])
    expect(labels('.*')).toEqual([])
  })

  it('does not search the relation and column names together', () => {
    expect(labels('orders.order')).toEqual([])
  })

  it.each([
    [0, []],
    [1, ['Orders']],
    [2, ['Orders', 'big_orders']],
    [3, ['Orders', 'big_orders', 'Orders.order_id']],
    [4, ['Orders', 'big_orders', 'Orders.order_id']]
  ])('returns at most %i hits', (limit, expected) => {
    expect(labels('order', limit)).toEqual(expected)
  })

  it('returns 50 hits by default, in less than 500 ms for 5000 relations', () => {
    const big = parseLineage(randomLineage(5, 5000).lineage)
    const start = performance.now()
    const hits = searchLineage(big, '_1')
    expect(performance.now() - start).toBeLessThan(500)
    expect(hits).toHaveLength(50)
    expect(hits.every((hit) => hit.selection.kind === 'relation')).toBe(true)
  })

  it('finds a connector group by origin and by connector name, after the relations', () => {
    const withConnectors = parseLineage(
      lineageOf([
        {
          name: 'kafka_events',
          kind: 'table',
          connectors: [connector('events_in', 'kafka_input', null, 'kafka://broker:9092')]
        }
      ])
    )
    expect(searchLineage(withConnectors, 'kafka').map((hit) => hit.label)).toEqual([
      'kafka_events',
      'kafka://broker:9092'
    ])
    expect(searchLineage(withConnectors, 'EVENTS_IN')).toEqual([
      {
        selection: { kind: 'group', group: 0 },
        label: 'kafka_events.events_in',
        icon: { transport: 'kafka_input' }
      }
    ])
  })
})

describe('searchLineage of connectors', () => {
  // 0 orders with two connectors of one Kafka cluster, 1 totals with an HTTP output and a
  // connector with no origin. The names `in` repeat, to show the relation in the label.
  const graph = parseLineage(
    lineageOf([
      {
        name: 'orders',
        kind: 'table',
        columns: [['kafka_offset', []]],
        connectors: [
          connector('in', 'kafka_input', null, 'kafka://broker:9092'),
          connector('backfill', 'kafka_input', null, 'kafka://broker:9092')
        ]
      },
      {
        name: 'totals',
        kind: 'view',
        columns: [['sum', [[0, 0]]]],
        connectors: [
          connector('in', 'http_output', null, 'api:pipeline'),
          connector('custom', 'my_output', null, null)
        ]
      }
    ])
  )
  const labels = (query: string, limit?: number) =>
    searchLineage(graph, query, limit).map((hit) => hit.label)

  it('lists relations, then origins, then connectors, then columns', () => {
    expect(labels('kafka')).toEqual(['kafka://broker:9092', 'orders.kafka_offset'])
    expect(labels('o')).toEqual([
      'orders',
      'totals',
      'kafka://broker:9092',
      'totals.custom',
      'orders.kafka_offset'
    ])
  })

  it('finds an origin once for a group of several connectors', () => {
    expect(searchLineage(graph, 'broker')).toEqual([
      {
        selection: { kind: 'group', group: 0 },
        label: 'kafka://broker:9092',
        icon: { transport: 'kafka_input' }
      }
    ])
  })

  it('finds each connector of a repeated name, labelled with its relation, and selects its group', () => {
    expect(
      searchLineage(graph, 'in').map(({ label, selection }) => ({ label, selection }))
    ).toEqual([
      { label: 'api:pipeline', selection: { kind: 'group', group: 1 } },
      { label: 'orders.in', selection: { kind: 'group', group: 0 } },
      { label: 'totals.in', selection: { kind: 'group', group: 1 } }
    ])
  })

  it('finds a connector with no origin by its name, and never by a "null" origin', () => {
    expect(searchLineage(graph, 'custom')).toEqual([
      {
        selection: { kind: 'group', group: 2 },
        label: 'totals.custom',
        icon: { transport: 'my_output' }
      }
    ])
    expect(labels('null')).toEqual([])
  })

  it('does not search the transport, which the icon shows', () => {
    expect(labels('http_output')).toEqual([])
  })

  it('counts the connector hits in the limit', () => {
    expect(labels('o', 3)).toEqual(['orders', 'totals', 'kafka://broker:9092'])
    expect(labels('o', 4)).toEqual(['orders', 'totals', 'kafka://broker:9092', 'totals.custom'])
  })

  it('shows the icon of the origin scheme for a group of several transports', () => {
    const mixed = parseLineage(
      lineageOf([
        {
          name: 't',
          kind: 'table',
          connectors: [
            connector('a', 'kafka_input', null, 'kafka://k'),
            connector('b', 'debezium_input', null, 'kafka://k')
          ]
        }
      ])
    )
    expect(searchLineage(mixed, 'kafka://')[0].icon).toEqual({ transport: 'kafka_input' })
  })

  it('finds no connectors in the lineage of an older compiler, with no connectors', () => {
    const old = parseLineage(lineageOf([{ name: 'in_t', kind: 'table' }], false))
    expect(searchLineage(old, 'in').map((hit) => hit.label)).toEqual(['in_t'])
  })
})
