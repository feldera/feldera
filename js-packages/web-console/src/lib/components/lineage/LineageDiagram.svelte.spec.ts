import { describe, expect, it } from 'vitest'
import { page, userEvent } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import { parseLineage } from '#lib/functions/lineage/graph.ts'
import LineageDiagram from './LineageDiagramFixture.svelte'

const graph = parseLineage({
  relations: [
    { name: 'orders', kind: 'table', columns: ['id', 'amount'] },
    { name: 'totals', kind: 'view', columns: ['sum'] }
  ],
  columns: [[[], []], [[[0, 1]]]],
  rows: [[], []]
} as any)

describe('LineageDiagram', () => {
  it('shows the pipeline node and the relation nodes in Simple mode', async () => {
    render(LineageDiagram, { pipelineId: 'test-pipeline', graph })
    await expect.element(page.getByText('Pipeline', { exact: true })).toBeVisible()
    await expect.element(page.getByText('orders')).toBeVisible()
    await expect.element(page.getByText('totals')).toBeVisible()
  })
})

describe('LineageDiagram view', () => {
  it('keeps the view when clearing a column selection changes the layout', async () => {
    const graph = parseLineage({
      relations: [
        { name: 'orders', kind: 'table', columns: ['id', 'amount'] },
        { name: 'totals', kind: 'view', columns: ['sum'] }
      ],
      columns: [[[], []], [[[0, 1, 'D:A']]]],
      rows: [[], []]
    } as any)
    render(LineageDiagram, { pipelineId: 'test-pipeline', graph })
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
