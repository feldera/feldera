// The diagram needs the Tailwind sizes: a container with no height renders no nodes. The icon
// buttons need the icon font.
import 'feldera-theme/fd.css'
import '../../../../test/tailwind.css'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { page, userEvent } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import { parseLineage } from '../../functions/lineage/graph'
import type { LineageGraph } from '../../functions/lineage/types'
import { connector, LINEAGE_V1, lineageOf } from '../../test-support/lineage'
import LineageDiagram from './LineageDiagramFixture.svelte'

const graph = parseLineage({
  ...LINEAGE_V1,
  relations: [
    { name: 'orders', kind: 'table', columns: ['id', 'amount'] },
    { name: 'totals', kind: 'view', columns: ['sum'] }
  ],
  columns: [[[], []], [[[0, 1]]]],
  rows: [[], []]
} as any)

// Below 1280px the sidebar is a modal overlay that covers the diagram. localStorage keeps the open state.
// Most tests start in Simple mode, not in the default mode.
beforeEach(async () => {
  localStorage.clear()
  localStorage.setItem('test/lineageMode', '"simple"')
  await page.viewport(1440, 900)
})

describe('LineageDiagram', () => {
  it('shows the pipeline node and the relation nodes in Simple mode', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    await expect.element(page.getByText('Pipeline', { exact: true })).toBeVisible()
    await expect.element(page.getByText('orders')).toBeVisible()
    await expect.element(page.getByText('totals')).toBeVisible()
  })

  it('draws the highlighted edges thicker', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    const header = page.getByTestId('relation-header').filter({ hasText: 'orders' })
    // The edge layer lists the distinct widths that it draws.
    const edgeWidths = () =>
      document.querySelector<HTMLElement>('canvas.vf-edge-layer')?.dataset.edgeWidths
    await expect.poll(edgeWidths).toBe('1.5')
    await header.click()
    await expect.poll(edgeWidths).toBe('3')
  })
})

describe('LineageDiagram connectors', () => {
  const graph = parseLineage({
    ...LINEAGE_V1,
    relations: [
      { name: 'orders', kind: 'table', columns: ['id'] },
      { name: 'totals', kind: 'view', columns: ['sum'] }
    ],
    columns: [[[]], [[[0, 0]]]],
    rows: [[], []],
    connectors: [
      [
        {
          name: 'orders_in',
          transport: 'kafka_input',
          external: true,
          endpoint: 'kafka://b1/orders'
        }
      ],
      [{ name: 'totals_out', transport: 'http_output', external: true }]
    ]
  } as any)

  it('shows the connections of a selected connector in the sidebar', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    await expect
      .element(page.getByTestId('connector-node').filter({ hasText: 'orders_in' }))
      .toBeVisible()
    await expect
      .element(page.getByTestId('connector-node').filter({ hasText: 'totals_out' }))
      .toBeVisible()

    await page.getByTestId('btn-lineage-sidebar').click()
    await page.getByTestId('connector-node').filter({ hasText: 'orders_in' }).click()
    const upstream = page.getByTestId('box-lineage-upstream')
    // The connector is listed under its table.
    await expect
      .element(
        upstream
          .getByTestId('box-lineage-relation')
          .filter({ hasText: 'orders' })
          .getByText('orders_in')
      )
      .toBeVisible()
    await expect.element(upstream.getByTestId('box-lineage-protocol')).toHaveTextContent(/^kafka$/)
    await expect
      .element(page.getByTestId('box-lineage-downstream').getByText('totals_out'))
      .toBeVisible()
    await expect.element(upstream.getByTestId('box-lineage-endpoint')).toHaveTextContent('orders')

    await upstream.getByTestId('btn-lineage-endpoint-toggle').click()
    await expect
      .element(upstream.getByTestId('box-lineage-endpoint'))
      .toHaveTextContent('kafka://b1/orders')
  })
})

describe('LineageDiagram connector groups', () => {
  // Two tables read one Kafka cluster, and the view writes to it.
  const graph = parseLineage(
    lineageOf([
      {
        name: 'orders',
        kind: 'table',
        columns: [['id', []]],
        connectors: [connector('orders_in', 'kafka_input', 'kafka://k/orders', 'kafka://k')]
      },
      {
        name: 'users',
        kind: 'table',
        columns: [['id', []]],
        connectors: [connector('users_in', 'kafka_input', 'kafka://k/users', 'kafka://k')]
      },
      {
        name: 'totals',
        kind: 'view',
        columns: [['n', [[0, 0]]]],
        connectors: [connector('totals_out', 'kafka_output', 'kafka://k/totals', 'kafka://k')]
      }
    ])
  )
  const groupNode = (count: string) =>
    page.getByTestId('connector-node').filter({
      has: page.getByTestId('connector-node-count').filter({ hasText: count })
    })

  it('shows one node for the inputs and one for the outputs of a cluster', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    await expect.poll(() => page.getByTestId('connector-node').elements().length).toBe(2)
    await expect.element(groupNode('2')).toHaveTextContent('k 2')
    await expect
      .element(groupNode('2'))
      .toHaveAttribute('title', 'kafka://k\norders_in (kafka_input)\nusers_in (kafka_input)')
    // A group of one has no count.
    const single = page
      .getByTestId('connector-node')
      .filter({ hasNot: page.getByTestId('connector-node-count') })
    await expect.element(single).toHaveTextContent('k')
  })

  it('lists the relations of a selected group with their connectors, under the origin', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    await page.getByTestId('btn-lineage-sidebar').click()
    await groupNode('2').click()
    await expect.element(page.getByTestId('box-lineage-origin')).toHaveTextContent('kafka://k')
    await expect.element(page.getByTestId('box-lineage-group')).toHaveTextContent('2 connectors')
    const upstream = page.getByTestId('box-lineage-upstream')
    await expect.element(upstream).toHaveTextContent('Upstream (2)')
    await expect.element(upstream.getByText('orders_in')).toBeVisible()
    await expect.element(upstream.getByText('users_in')).toBeVisible()
    // Only orders flows into totals.
    await expect
      .element(page.getByTestId('box-lineage-downstream'))
      .toHaveTextContent('Downstream (1)')
  })
})

describe('LineageDiagram sidebar', () => {
  it('reveals a local view, which Simple mode does not show', async () => {
    // src -> mid (local view) -> out
    const graph = parseLineage({
      ...LINEAGE_V1,
      relations: [
        { name: 'src', kind: 'table', columns: ['x'] },
        { name: 'mid', kind: 'local_view', columns: ['x'] },
        { name: 'out', kind: 'view', columns: ['x'] }
      ],
      columns: [[[]], [[[0, 0]]], [[[1, 0]]]],
      rows: [[], [], []]
    } as any)
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    const header = (name: string) => page.getByTestId('relation-header').filter({ hasText: name })
    await header('out').click()
    await expect.element(header('mid')).not.toBeInTheDocument()

    await page.getByTestId('btn-lineage-sidebar').click()
    await page
      .getByTestId('box-lineage-upstream')
      .getByTestId('box-lineage-relation')
      .filter({ hasText: 'mid' })
      .getByTestId('btn-lineage-reveal')
      .click()
    await expect.element(header('mid')).toBeVisible()
  })
})

describe('LineageDiagram row-only reads', () => {
  // `counted` is `SELECT COUNT(*) FROM orders`: no column of `orders` flows into it.
  const graph = parseLineage({
    ...LINEAGE_V1,
    relations: [
      { name: 'orders', kind: 'table', columns: ['id'] },
      { name: 'counted', kind: 'view', columns: ['n'] }
    ],
    columns: [[[]], [[]]],
    rows: [[], []],
    row_only_reads: [[1, 0]]
  } as any)
  const header = (name: string) => page.getByTestId('relation-header').filter({ hasText: name })
  const upstream = () => page.getByTestId('box-lineage-upstream')

  it('shows a row-only read, with a tag in the sidebar', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    await page.getByTestId('btn-lineage-sidebar').click()
    await header('counted').click()
    await expect
      .element(upstream().getByTestId('box-lineage-relation').filter({ hasText: 'orders' }))
      .toHaveTextContent('row count only')
  })
})

describe('LineageDiagram view', () => {
  it('keeps the view when clearing a column selection changes the layout', async () => {
    const graph = parseLineage({
      ...LINEAGE_V1,
      relations: [
        { name: 'orders', kind: 'table', columns: ['id', 'amount'] },
        { name: 'totals', kind: 'view', columns: ['sum'] }
      ],
      columns: [[[], []], [[[0, 1, 'D:A']]]],
      rows: [[], []]
    } as any)
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    const header = page.getByTestId('relation-header').filter({ hasText: 'orders' })
    await expect.element(header).toBeVisible()
    await header.click()
    await page.getByTestId('column-row').filter({ hasText: 'amount' }).click()
    // Zoom in, away from the initial view.
    const pane = document.querySelector('.svelte-flow__pane')!
    pane.dispatchEvent(
      new WheelEvent('wheel', {
        deltaY: -300,
        clientX: 10,
        clientY: 10,
        bubbles: true,
        cancelable: true
      })
    )
    const top = () => header.element().getBoundingClientRect().top
    await expect.poll(() => page.getByTestId('column-row').elements().length).toBe(3)
    const topBefore = top()

    await userEvent.keyboard('{Escape}')
    await userEvent.keyboard('{Escape}')

    await expect.poll(() => page.getByTestId('column-row').elements().length).toBe(0)
    expect(top()).toBeCloseTo(topBefore, 0)
  })
})

// src -> mid (local view) -> out. `src` has a connector with no endpoint.
const chain = () =>
  parseLineage(
    lineageOf([
      {
        name: 'src',
        kind: 'table',
        columns: [
          ['a', []],
          ['b', []]
        ],
        connectors: [connector('gen', 'datagen', null)]
      },
      { name: 'mid', kind: 'local_view', columns: [['a', [[0, 0]]]] },
      { name: 'out', kind: 'view', columns: [['a', [[1, 0]]]] }
    ])
  )
const header = (name: string) => page.getByTestId('relation-header').filter({ hasText: name })
const node = (name: string) => page.getByTestId('relation-node').filter({ hasText: name })
const sidebarText = () => page.getByTestId('box-lineage-sidebar').element().textContent ?? ''

describe('LineageDiagram dismiss', () => {
  it('collapses the expanded relation on the first Escape, and clears the selection on the second', async () => {
    localStorage.setItem('lineage/sidebarOpen', 'true')
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain() })
    await header('out').click()
    await expect.element(node('out')).toHaveAttribute('data-expanded')
    await expect.poll(sidebarText).toContain('Upstream (2)')

    await userEvent.keyboard('{Escape}')
    await expect.element(node('out')).not.toHaveAttribute('data-expanded')
    expect(sidebarText()).toContain('Upstream (2)')

    await userEvent.keyboard('{Escape}')
    await expect.poll(sidebarText).toContain('Select a table, view or connector')
  })

  it('does not clear the selection on Escape in the search field', async () => {
    localStorage.setItem('lineage/sidebarOpen', 'true')
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain() })
    await header('out').click()
    await userEvent.keyboard('{Escape}')
    await page.getByTestId('btn-lineage-search').click()
    await expect.element(page.getByTestId('input-lineage-search')).toHaveFocus()
    await userEvent.keyboard('{Escape}')
    await expect.element(page.getByTestId('input-lineage-search')).not.toBeInTheDocument()
    expect(sidebarText()).toContain('Upstream (2)')
  })

  it('clears the selection on a click on the background', async () => {
    localStorage.setItem('lineage/sidebarOpen', 'true')
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain() })
    await header('out').click()
    await userEvent.keyboard('{Escape}')
    const pane = document.querySelector<HTMLElement>('.svelte-flow__pane')!
    const box = pane.getBoundingClientRect()
    await userEvent.click(pane, { position: { x: box.width - 20, y: box.height - 20 } })
    await expect.poll(sidebarText).toContain('Select a table, view or connector')
  })
})

describe('LineageDiagram search', () => {
  const search = async (query: string) => {
    await page.getByTestId('btn-lineage-search').click()
    await page.getByTestId('input-lineage-search').fill(query)
    await expect.element(page.getByTestId('btn-lineage-hit').first()).toBeVisible()
  }

  it('changes to Full mode to show a local view that a search finds', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain() })
    await expect.element(header('out')).toBeVisible()
    await expect.element(header('mid')).not.toBeInTheDocument()
    await search('mid')
    await expect.element(page.getByTestId('btn-lineage-hit')).toHaveTextContent('(Full mode)')
    await page.getByTestId('btn-lineage-hit').click()
    await expect.element(node('mid')).toHaveAttribute('data-expanded')
    expect(localStorage.getItem('test/lineageMode')).toBe('"full"')
  })

  it('shows the lineage columns of a column that a search finds', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain() })
    await search('a')
    await page.getByTestId('btn-lineage-hit').filter({ hasText: 'out.a' }).click()
    // out.a and src.a. src.b is not in the lineage. Simple mode does not show mid.
    await expect
      .poll(() =>
        page
          .getByTestId('column-row')
          .elements()
          .map((e) => e.textContent?.trim())
      )
      .toEqual(['a', 'a'])
  })
})

/**
 * 0 src(a, b) with a Kafka input, 1 mid local view of src.a, 2 out(a from mid.a, b from side.c)
 * with an HTTP output, 3 side(c), 4 other(x from src.b).
 */
const stepGraph = () =>
  parseLineage(
    lineageOf([
      {
        name: 'src',
        kind: 'table',
        columns: [
          ['a', []],
          ['b', []]
        ],
        connectors: [connector('src_in', 'kafka_input', null, 'kafka://kbroker')]
      },
      { name: 'mid', kind: 'local_view', columns: [['a', [[0, 0]]]] },
      {
        name: 'out',
        kind: 'view',
        columns: [
          ['a', [[1, 0]]],
          ['b', [[3, 0]]]
        ],
        connectors: [connector('out_api', 'http_output', null, 'api:pipeline')]
      },
      { name: 'side', kind: 'table', columns: [['c', []]] },
      { name: 'other', kind: 'view', columns: [['x', [[0, 1]]]] }
    ])
  )

describe('LineageDiagram Step mode', () => {
  const start = () => page.getByTestId('lineage-step-start')
  const startInput = () => start().getByTestId('input-lineage-search')
  const hit = (label: string) =>
    page.getByTestId('btn-lineage-hit').filter({ has: page.getByText(label, { exact: true }) })
  const group = (label: string) =>
    page.getByTestId('connector-node').filter({ has: page.getByText(label, { exact: true }) })
  const clearButton = () => page.getByTestId('btn-lineage-clear-step')
  const shownRelations = () =>
    page
      .getByTestId('relation-header')
      .elements()
      .map((e) => e.textContent?.trim())
      .sort()
  /** Renders Step mode and picks the hit `label` in the results for `query`. `query` defaults to `label`. */
  const renderStep = async (label?: string, query = label) => {
    localStorage.setItem('test/lineageMode', '"step"')
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: stepGraph() })
    if (label && query) {
      await startInput().fill(query)
      await hit(label).click()
    }
  }

  it('is the mode of a diagram with no stored mode', async () => {
    localStorage.removeItem('test/lineageMode')
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain() })
    await expect.element(start()).toBeVisible()
    await expect.element(page.getByRole('radio', { name: 'Step' })).toBeChecked()
    expect(localStorage.getItem('test/lineageMode')).toBe('"step"')
  })

  it('starts from a search, and shows the nodes attached to each clicked node', async () => {
    await renderStep('out')
    await expect.poll(shownRelations).toEqual(['mid', 'out', 'side'])
    await expect.element(group('Pipeline HTTP API')).toBeVisible()
    await expect.element(start()).not.toBeInTheDocument()

    await header('mid').click()
    await expect.poll(shownRelations).toEqual(['mid', 'out', 'side', 'src'])
  })

  it('shows only the neighbours that the lineage of a column traces', async () => {
    await renderStep('out.b', 'b')
    await expect.poll(shownRelations).toEqual(['out', 'side'])
    // The layout makes room for the lineage columns.
    await expect.element(node('side').getByTestId('column-row')).toHaveTextContent('c')
  })

  it('shows the relations of a connector group', async () => {
    await renderStep('kafka://kbroker')
    await expect.poll(shownRelations).toEqual(['src'])
    await expect.element(group('kbroker')).toBeVisible()
    await header('src').click()
    await expect.poll(shownRelations).toEqual(['mid', 'other', 'src'])
  })

  it('shows a local view that the search finds, with no Full mode tag', async () => {
    await renderStep()
    await startInput().fill('mid')
    await expect.element(hit('mid')).toBeVisible()
    await expect.element(hit('mid')).not.toHaveTextContent('(Full mode)')
    await hit('mid').click()
    await expect.poll(shownRelations).toEqual(['mid', 'out', 'src'])
    expect(localStorage.getItem('test/lineageMode')).toBe('"step"')
  })

  it('adds the nodes of a pick in the toolbar search to the nodes already shown', async () => {
    await renderStep('side')
    await expect.poll(shownRelations).toEqual(['out', 'side'])
    await page.getByTestId('btn-lineage-search').click()
    await page.getByTestId('input-lineage-search').fill('other')
    await hit('other').click()
    await expect.poll(shownRelations).toEqual(['other', 'out', 'side', 'src'])
  })

  it('keeps the nodes when Escape and a click on the background clear the selection', async () => {
    localStorage.setItem('lineage/sidebarOpen', 'true')
    await renderStep('side')
    await expect.poll(shownRelations).toEqual(['out', 'side'])
    await userEvent.keyboard('{Escape}')
    await userEvent.keyboard('{Escape}')
    await expect.poll(sidebarText).toContain('Select a table, view or connector')
    expect(shownRelations()).toEqual(['out', 'side'])

    await header('out').click()
    await expect.poll(shownRelations).toEqual(['mid', 'out', 'side'])
    await userEvent.keyboard('{Escape}')
    const pane = document.querySelector<HTMLElement>('.svelte-flow__pane')!
    const box = pane.getBoundingClientRect()
    await userEvent.click(pane, { position: { x: box.width - 20, y: box.height - 20 } })
    await expect.poll(sidebarText).toContain('Select a table, view or connector')
    expect(shownRelations()).toEqual(['mid', 'out', 'side'])
  })

  it('shows the clear button only in Step mode with nodes', async () => {
    await renderStep()
    await expect.element(clearButton()).not.toBeInTheDocument()
    await startInput().fill('side')
    await hit('side').click()
    await expect.element(clearButton()).toBeVisible()
    await page.getByText('Full', { exact: true }).click()
    await expect.element(clearButton()).not.toBeInTheDocument()
    await page.getByText('Step', { exact: true }).click()
    await clearButton().click()
    await expect.element(start()).toBeVisible()
    await expect.element(clearButton()).not.toBeInTheDocument()
    await expect.element(startInput()).toHaveValue('')
  })

  it('clears the selection and the shown columns with the nodes', async () => {
    localStorage.setItem('lineage/sidebarOpen', 'true')
    await renderStep('out.b', 'b')
    await expect.poll(sidebarText).toContain('Upstream (1)')
    await clearButton().click()
    await expect.poll(sidebarText).toContain('Select a table, view or connector')
    await startInput().fill('side')
    await hit('side').click()
    await expect.poll(shownRelations).toEqual(['out', 'side'])
    // A relation selection shows no columns in collapsed nodes.
    await expect.element(node('out').getByTestId('column-row')).not.toBeInTheDocument()
  })

  it('starts from the selection of another mode', async () => {
    localStorage.setItem('test/lineageMode', '"full"')
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: stepGraph() })
    await header('side').click()
    await page.getByText('Step', { exact: true }).click()
    await expect.poll(shownRelations).toEqual(['out', 'side'])
    expect(localStorage.getItem('test/lineageMode')).toBe('"step"')
  })

  it('keeps its nodes while another mode is shown', async () => {
    await renderStep('side')
    await expect.poll(shownRelations).toEqual(['out', 'side'])
    await page.getByText('Full', { exact: true }).click()
    await expect.poll(shownRelations).toEqual(['mid', 'other', 'out', 'side', 'src'])
    await page.getByText('Step', { exact: true }).click()
    await expect.poll(shownRelations).toEqual(['out', 'side'])
  })

  it('adds a relation that the sidebar shows, and keeps the selection', async () => {
    localStorage.setItem('lineage/sidebarOpen', 'true')
    await renderStep('out')
    await expect.poll(shownRelations).toEqual(['mid', 'out', 'side'])
    await page
      .getByTestId('box-lineage-upstream')
      .getByTestId('box-lineage-relation')
      .filter({ hasText: 'src' })
      .getByTestId('btn-lineage-reveal')
      .click()
    await expect.poll(shownRelations).toEqual(['mid', 'other', 'out', 'side', 'src'])
    await expect.element(node('out')).toHaveAttribute('data-expanded')
  })
})

describe('LineageDiagram Step mode start search', () => {
  const input = () => page.getByTestId('lineage-step-start').getByTestId('input-lineage-search')
  const press = (key: string) =>
    input()
      .element()
      .dispatchEvent(new KeyboardEvent('keydown', { key, bubbles: true }))

  beforeEach(() => {
    localStorage.setItem('test/lineageMode', '"step"')
  })

  it('focuses the field, and picks the active hit on Enter', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: stepGraph() })
    await expect.element(input()).toHaveFocus()
    await input().fill('s')
    await expect.element(page.getByTestId('btn-lineage-hit').first()).toHaveTextContent('src')
    press('ArrowDown')
    press('Enter')
    // The second hit is `side`, after `src`.
    await expect.element(header('side')).toBeVisible()
    await expect.element(header('src')).not.toBeInTheDocument()
  })

  it('stays on Escape, and shows no hits for a text that finds nothing', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: stepGraph() })
    await input().fill('nothing')
    press('Enter')
    press('Escape')
    await expect.element(input()).toBeVisible()
    await expect.element(page.getByTestId('btn-lineage-hit')).not.toBeInTheDocument()
  })

  it('finds a connector by name and shows its group', async () => {
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: stepGraph() })
    await input().fill('out_api')
    await page.getByTestId('btn-lineage-hit').filter({ hasText: 'out.out_api' }).click()
    await expect.element(page.getByTestId('connector-node')).toHaveTextContent('Pipeline HTTP API')
    await expect
      .poll(() =>
        page
          .getByTestId('relation-header')
          .elements()
          .map((e) => e.textContent?.trim())
      )
      .toEqual(['out'])
  })
})

describe('LineageDiagram Full layout cache', () => {
  const shownRelations = () =>
    page
      .getByTestId('relation-header')
      .elements()
      .map((e) => e.textContent?.trim())
      .sort()
  const renderFull = (props: { graph: LineageGraph; cacheKey?: string }) => {
    localStorage.setItem('test/lineageMode', '"full"')
    return render(LineageDiagram, { modeStorageKey: 'test/lineageMode', ...props })
  }

  it('does not show the cached layout of another graph when there is no cache key', async () => {
    const first = renderFull({ graph: chain() })
    await expect.poll(shownRelations).toEqual(['mid', 'out', 'src'])
    first.unmount()
    renderFull({ graph: stepGraph() })
    await expect.poll(shownRelations).toEqual(['mid', 'other', 'out', 'side', 'src'])
  })

  it('shows the cached layout for the same cache key, and computes it for another key', async () => {
    const first = renderFull({ graph: chain(), cacheKey: 'cache-test-a' })
    await expect.poll(shownRelations).toEqual(['mid', 'out', 'src'])
    first.unmount()
    // A cache hit shows the layout of the key, also for a graph that differs.
    const second = renderFull({ graph: stepGraph(), cacheKey: 'cache-test-a' })
    await expect.poll(shownRelations).toEqual(['mid', 'out', 'src'])
    second.unmount()
    renderFull({ graph: stepGraph(), cacheKey: 'cache-test-b' })
    await expect.poll(shownRelations).toEqual(['mid', 'other', 'out', 'side', 'src'])
  })
})

describe('LineageDiagram mode', () => {
  it('starts in the stored Full mode', async () => {
    localStorage.setItem('test/lineageMode', '"full"')
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain() })
    await expect.element(header('mid')).toBeVisible()
    await expect.element(page.getByTestId('pipeline-region')).not.toBeInTheDocument()
  })

  it('clears the selection of a local view when Simple mode hides it', async () => {
    localStorage.setItem('test/lineageMode', '"full"')
    localStorage.setItem('lineage/sidebarOpen', 'true')
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain() })
    await header('mid').click()
    await expect.poll(sidebarText).toContain('Upstream (1)')
    await page.getByText('Simple', { exact: true }).click()
    await expect.element(header('mid')).not.toBeInTheDocument()
    await expect.poll(sidebarText).toContain('Select a table, view or connector')
  })

  it('counts the relations of each kind in the pipeline region, also with only local views', async () => {
    const graph = parseLineage(
      lineageOf([{ name: 'only', kind: 'local_view', columns: [['x', []]] }])
    )
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    await expect
      .element(page.getByTestId('pipeline-region'))
      .toHaveTextContent('0 tables, 0 views, 1 local views')
    expect(page.getByTestId('relation-node').elements()).toHaveLength(0)
  })

  it('shows a connector with no endpoint and an unknown transport', async () => {
    const graph = parseLineage(
      lineageOf([
        {
          name: 't',
          kind: 'table',
          columns: [['x', []]],
          connectors: [connector('mystery', 'future_input', null)]
        }
      ])
    )
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph })
    const mystery = page.getByTestId('connector-node').filter({ hasText: 'mystery' })
    await expect.element(mystery).toHaveAttribute('title', 'mystery (future_input)')
    expect(mystery.element().querySelector('.fd-plug-2')).not.toBeNull()
  })
})

describe('LineageDiagram source reveal', () => {
  it('reveals the span of a relation, and the relation span for a column with no span', async () => {
    const lineage = lineageOf([{ name: 't', kind: 'table', columns: [['x', []]] }])
    lineage.relations[0].span = [2, 1, 2, 9]
    const onrevealspan = vi.fn()
    render(LineageDiagram, {
      modeStorageKey: 'test/lineageMode',
      graph: parseLineage(lineage),
      onrevealspan
    })
    await page.getByRole('button', { name: 'Show t in the SQL editor', exact: true }).click()
    expect(onrevealspan).toHaveBeenLastCalledWith([2, 1, 4, 9])
    await header('t').click()
    // The code button of a column shows when the column is in the lineage.
    await page.getByTestId('column-row').filter({ hasText: 'x' }).click()
    await page.getByRole('button', { name: 'Show t.x in the SQL editor', exact: true }).click()
    expect(onrevealspan).toHaveBeenCalledTimes(2)
    expect(onrevealspan).toHaveBeenLastCalledWith([2, 1, 4, 9])
  })

  it('shows no column code buttons, and reveals nothing, for a relation with no span', async () => {
    const onrevealspan = vi.fn()
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain(), onrevealspan })
    await header('src').click()
    expect(page.getByTestId('column-code-button').elements()).toHaveLength(0)
    await page.getByRole('button', { name: 'Show src in the SQL editor', exact: true }).click()
    expect(onrevealspan).not.toHaveBeenCalled()
  })
})

describe('LineageDiagram sidebar on a narrow screen', () => {
  it('opens the sidebar as an overlay, which a click on the backdrop closes', async () => {
    await page.viewport(1000, 800)
    render(LineageDiagram, { modeStorageKey: 'test/lineageMode', graph: chain() })
    await expect.element(header('out')).toBeVisible()
    const dialog = page.getByRole('dialog')
    await expect.element(dialog).not.toHaveClass(/shadow-xl/)

    await page.getByTestId('btn-lineage-sidebar').click()
    await expect.element(dialog).toHaveClass(/shadow-xl/)
    await expect.element(dialog.getByTestId('box-lineage-sidebar')).toBeVisible()
    expect(localStorage.getItem('lineage/sidebarOpen')).toBe('true')

    // A click left of the drawer lands on the backdrop.
    await userEvent.click(document.body, { position: { x: 20, y: 400 } })
    await expect.element(dialog).not.toHaveClass(/shadow-xl/)
    expect(localStorage.getItem('lineage/sidebarOpen')).toBe('false')
  })
})
