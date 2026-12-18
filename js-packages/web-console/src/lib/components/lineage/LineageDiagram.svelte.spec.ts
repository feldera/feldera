import { describe, expect, it } from 'vitest'
import { page } from 'vitest/browser'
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
