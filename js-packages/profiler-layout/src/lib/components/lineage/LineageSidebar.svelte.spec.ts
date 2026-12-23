// The eye buttons need the icon font.
import 'feldera-theme/fd.css'
import '../../../../test/tailwind.css'
import { describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import { parseLineage } from '../../functions/lineage/graph'
import { computeHighlight } from '../../functions/lineage/reach'
import type { LineageSelection } from '../../functions/lineage/types'
import { connector, lineageOf } from '../../test-support/lineage'
import LineageSidebar from './LineageSidebar.svelte'

// 0 orders (3 connectors), 1 lv (local view), 2 totals reads orders through lv (2 connectors),
// 3 counted (view with no upstream column, as `SELECT COUNT(*) FROM orders`).
const graph = parseLineage(
  lineageOf([
    {
      name: 'orders',
      kind: 'table',
      columns: [['id', []]],
      connectors: [
        connector('kafka_in', 'kafka_input', 'kafka://b1.example.com,b2.example.com/orders'),
        connector('no_endpoint', 'datagen', null),
        connector('secret_in', 's3_input', 's3://${secret:kubernetes:crm/bucket}/data/2026/')
      ]
    },
    { name: 'lv', kind: 'local_view', columns: [['id', [[0, 0]]]] },
    {
      name: 'totals',
      kind: 'view',
      columns: [['id', [[1, 0]]]],
      connectors: [
        connector('nats_out', 'nats_output', 'nats.example.com:4222'),
        connector('secret_out', 'delta_table_output', '${secret:kubernetes:lake/uri}')
      ]
    },
    { name: 'counted', kind: 'view', columns: [['n', []]] }
  ])
)

const setup = (selection: LineageSelection | null) => {
  const onreveal = vi.fn()
  render(LineageSidebar, {
    graph,
    highlight: computeHighlight(graph, selection),
    onreveal
  })
  return { onreveal }
}
const upstream = () => page.getByTestId('box-lineage-upstream')
const downstream = () => page.getByTestId('box-lineage-downstream')
const relationItem = (name: string) =>
  page.getByTestId('box-lineage-relation').filter({ hasText: new RegExp(`^${name}`) })
const connection = (name: string) =>
  page.getByTestId('box-lineage-connection').filter({ hasText: name })

describe('LineageSidebar', () => {
  it('asks for a selection when nothing is selected', async () => {
    setup(null)
    await expect
      .element(page.getByTestId('box-lineage-sidebar'))
      .toHaveTextContent(/^\s*Select a table, view or connector/)
    await expect.element(upstream()).not.toBeInTheDocument()
  })

  it('lists the relations on each side with their counts and connectors', async () => {
    setup({ kind: 'relation', relation: 2 })
    await expect.element(upstream().getByRole('heading')).toHaveTextContent('Upstream (2)')
    await expect.element(downstream().getByRole('heading')).toHaveTextContent('Downstream (1)')
    expect(upstream().getByTestId('box-lineage-connection').elements()).toHaveLength(3)
    // The local view has no connectors, and gets no connector list.
    expect(relationItem('lv').element().querySelector('ul')).toBeNull()
    expect(downstream().getByTestId('box-lineage-connection').elements()).toHaveLength(2)
  })

  it('shows the protocol of each connector', async () => {
    setup({ kind: 'relation', relation: 2 })
    const protocols = page
      .getByTestId('box-lineage-protocol')
      .elements()
      .map((e) => e.textContent)
    expect(protocols).toEqual(['kafka', 'datagen', 's3', 'nats', 'deltalake'])
  })

  it('shows no endpoint and no toggle for a connector with no endpoint', async () => {
    setup({ kind: 'relation', relation: 0 })
    await expect.element(connection('no_endpoint')).toBeVisible()
    expect(connection('no_endpoint').getByTestId('box-lineage-endpoint').elements()).toHaveLength(0)
    expect(
      connection('no_endpoint').getByTestId('btn-lineage-endpoint-toggle').elements()
    ).toHaveLength(0)
  })

  it('shows the full endpoint and no toggle when the endpoint is its own tail', async () => {
    setup({ kind: 'relation', relation: 2 })
    await expect
      .element(connection('nats_out').getByTestId('box-lineage-endpoint'))
      .toHaveTextContent('nats.example.com:4222')
    expect(
      connection('nats_out').getByTestId('btn-lineage-endpoint-toggle').elements()
    ).toHaveLength(0)
    // A secret reference with a slash is one segment.
    await expect
      .element(connection('secret_out').getByTestId('box-lineage-endpoint'))
      .toHaveTextContent('${secret:kubernetes:lake/uri}')
    expect(
      connection('secret_out').getByTestId('btn-lineage-endpoint-toggle').elements()
    ).toHaveLength(0)
  })

  it('shows the tail of an endpoint, and the full endpoint after Show more', async () => {
    setup({ kind: 'relation', relation: 0 })
    const endpoint = connection('secret_in').getByTestId('box-lineage-endpoint')
    const toggle = connection('secret_in').getByTestId('btn-lineage-endpoint-toggle')
    await expect.element(endpoint).toHaveTextContent(/^2026$/)
    await expect.element(toggle).toHaveTextContent('Show more')
    await toggle.click()
    await expect
      .element(endpoint)
      .toHaveTextContent('s3://${secret:kubernetes:crm/bucket}/data/2026/')
    await expect.element(toggle).toHaveTextContent('Show less')
    // The other connectors stay short.
    await expect
      .element(connection('kafka_in').getByTestId('box-lineage-endpoint'))
      .toHaveTextContent(/^orders$/)
    await toggle.click()
    await expect.element(endpoint).toHaveTextContent(/^2026$/)
  })

  it('reveals a relation with its eye button', async () => {
    const { onreveal } = setup({ kind: 'relation', relation: 2 })
    await page.getByRole('button', { name: 'Show lv in the diagram' }).click()
    expect(onreveal).toHaveBeenCalledWith(1)
    await page.getByRole('button', { name: 'Show totals in the diagram' }).click()
    expect(onreveal).toHaveBeenLastCalledWith(2)
  })

  it('explains an empty upstream list of a view', async () => {
    setup({ kind: 'relation', relation: 3 })
    await expect.element(upstream().getByRole('heading')).toHaveTextContent('Upstream (0)')
    await expect
      .element(upstream())
      .toHaveTextContent('No table or view supplies data to this view.')
    await expect.element(downstream()).toHaveTextContent('Downstream (1)')
    await expect.element(downstream()).not.toHaveTextContent('No view reads')
  })

  it('names the table of a selected input connector in the empty downstream text', async () => {
    const lonely = parseLineage(
      lineageOf([
        {
          name: 't',
          kind: 'table',
          columns: [['x', []]],
          connectors: [connector('in', 'kafka_input')]
        }
      ])
    )
    render(LineageSidebar, {
      graph: lonely,
      highlight: computeHighlight(lonely, { kind: 'group', group: 0 }),
      onreveal: () => {}
    })
    await expect.element(downstream()).toHaveTextContent('No view reads this table.')
    await expect.element(upstream()).toHaveTextContent('Upstream (1)')
  })

  it('calls a selected local view "this view"', async () => {
    const chain = parseLineage(
      lineageOf([{ name: 'lv', kind: 'local_view', columns: [['x', []]] }])
    )
    render(LineageSidebar, {
      graph: chain,
      highlight: computeHighlight(chain, { kind: 'relation', relation: 0 }),
      onreveal: () => {}
    })
    await expect.element(upstream()).toHaveTextContent('supplies data to this view.')
    await expect.element(downstream()).toHaveTextContent('No view reads this view.')
  })

  describe('with a selected column', () => {
    // 0 t(a, b), 1 u(x, y), 2 v = SELECT t.a, u.x FROM t, u, 3 s = SELECT a FROM t WHERE b > 0,
    // 4 c = SELECT COUNT(*) AS n FROM s.
    const columnGraph = parseLineage({
      ...lineageOf([
        {
          name: 't',
          kind: 'table',
          columns: [
            ['a', []],
            ['b', []]
          ]
        },
        {
          name: 'u',
          kind: 'table',
          columns: [
            ['x', []],
            ['y', []]
          ]
        },
        {
          name: 'v',
          kind: 'view',
          columns: [
            ['a', [[0, 0]]],
            ['x', [[1, 0]]]
          ]
        },
        { name: 's', kind: 'view', columns: [['a', [[0, 0]]]], rows: [[0, 1]] },
        { name: 'c', kind: 'view', columns: [['n', []]] }
      ]),
      row_only_reads: [[4, 3]]
    })
    const renderColumn = (selection: LineageSelection) =>
      render(LineageSidebar, {
        graph: columnGraph,
        highlight: computeHighlight(columnGraph, selection),
        onreveal: () => {}
      })

    it('lists only the relations of the column lineage, not of its whole relation', async () => {
      renderColumn({ kind: 'column', relation: 2, column: 0 })
      await expect.element(upstream().getByRole('heading')).toHaveTextContent('Upstream (1)')
      await expect.element(relationItem('t')).toBeInTheDocument()
      expect(relationItem('u').elements()).toHaveLength(0)
    })

    it('lists the relations whose rows a column decides', async () => {
      renderColumn({ kind: 'column', relation: 0, column: 1 })
      await expect.element(downstream().getByRole('heading')).toHaveTextContent('Downstream (2)')
      await expect.element(relationItem('s')).toBeInTheDocument()
      await expect.element(relationItem('c')).toBeInTheDocument()
    })

    it('explains a table column that no view uses, while the table feeds a view', async () => {
      renderColumn({ kind: 'column', relation: 1, column: 1 })
      await expect.element(downstream().getByRole('heading')).toHaveTextContent('Downstream (0)')
      await expect.element(downstream()).toHaveTextContent('No view uses this column.')
    })
  })
})

describe('LineageSidebar with a selected group', () => {
  // Two views write to one cluster. Neither reads a table.
  const views = parseLineage(
    lineageOf([
      {
        name: 'a',
        kind: 'view',
        columns: [['x', []]],
        connectors: [connector('a_out', 'kafka_output', null, 'kafka://k')]
      },
      {
        name: 'b',
        kind: 'view',
        columns: [['x', []]],
        connectors: [connector('b_out', 'kafka_output', null, 'kafka://k')]
      }
    ])
  )

  it('names the relations of the group in plural in an empty list', async () => {
    render(LineageSidebar, {
      graph: views,
      highlight: computeHighlight(views, { kind: 'group', group: 0 }),
      onreveal: () => {}
    })
    await expect
      .element(upstream())
      .toHaveTextContent('No table or view supplies data to these views.')
    await expect.element(downstream()).toHaveTextContent('Downstream (2)')
    await expect.element(page.getByTestId('box-lineage-origin')).toHaveTextContent('kafka://k')
  })

  it('shows no origin line for a group with no origin', async () => {
    const single = parseLineage(
      lineageOf([{ name: 't', kind: 'table', connectors: [connector('in', 'kafka_input')] }])
    )
    render(LineageSidebar, {
      graph: single,
      highlight: computeHighlight(single, { kind: 'group', group: 0 }),
      onreveal: () => {}
    })
    await expect.element(page.getByTestId('box-lineage-group')).toHaveTextContent('in')
    await expect.element(page.getByTestId('box-lineage-group')).toHaveTextContent('1 connector')
    await expect.element(page.getByTestId('box-lineage-origin')).not.toBeInTheDocument()
  })
})
