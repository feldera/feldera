import { describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import { usePipelineActionCallbacks } from '#lib/compositions/pipelines/usePipelineActionCallbacks.svelte.ts'
import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'

vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => ({ relationEgressStream: async () => new Error('no stream in test') })
}))

import TabChangeStream, { hasSelectedRelations } from './TabChangeStream.svelte'

const pipelineProp = (id: string, name: string, status: string) => ({
  current: {
    id,
    name,
    status,
    programInfo: { schema: { inputs: [{ name: 't1', fields: [] }], outputs: [] } }
  } as unknown as ExtendedPipeline
})

describe('TabChangeStream.svelte', () => {
  it('mounts and lists the relations of a stopped pipeline', async () => {
    render(TabChangeStream, {
      pipeline: pipelineProp('p-changestream-mount', 'p-changestream-mount', 'Stopped')
    })

    await expect.element(page.getByText('t1')).toBeInTheDocument()
  })

  it('tracks the selected relations of a pipeline that replaces a deleted one with the same name', async () => {
    const first = render(TabChangeStream, {
      pipeline: pipelineProp('id-old', 'p-recreate', 'Running')
    })
    await page.getByRole('checkbox').first().click()
    expect(hasSelectedRelations('id-old')).toBe(true)
    for (const callback of usePipelineActionCallbacks().getAll('', 'delete')) {
      await callback('p-recreate')
    }
    await first.unmount()

    render(TabChangeStream, { pipeline: pipelineProp('id-new', 'p-recreate', 'Running') })
    await page.getByRole('checkbox').first().click()
    expect(hasSelectedRelations('id-new')).toBe(true)
  })

  it('forgets a pipeline deleted without the delete callbacks when a new pipeline takes its name', async () => {
    const first = render(TabChangeStream, {
      pipeline: pipelineProp('id-stale', 'p-stale', 'Running')
    })
    await page.getByRole('checkbox').first().click()
    expect(hasSelectedRelations('id-stale')).toBe(true)
    // A delete from the home page or the API does not call the delete callbacks
    await first.unmount()
    const staleStartPaused = [...usePipelineActionCallbacks().getAll('p-stale', 'start_paused')]
    expect(staleStartPaused).toHaveLength(1)

    render(TabChangeStream, { pipeline: pipelineProp('id-fresh', 'p-stale', 'Running') })
    await expect.element(page.getByText('t1')).toBeInTheDocument()
    expect(hasSelectedRelations('id-stale')).toBe(false)
    const startPaused = usePipelineActionCallbacks().getAll('p-stale', 'start_paused')
    expect(startPaused).toHaveLength(1)
    expect(startPaused).not.toContain(staleStartPaused[0])
  })

  it.each([
    ['Running', 'No changes yet.'],
    ['Paused', 'No changes yet.'],
    ['Suspended', 'The selected tables and views have not emitted any new changes'],
    ['Stopped', 'The selected tables and views have not emitted any new changes']
  ])('shows the empty-stream hint of a %s pipeline', async (status, hint) => {
    const id = `p-changestream-empty-${status}`
    render(TabChangeStream, { pipeline: pipelineProp(id, id, status) })
    await page.getByRole('checkbox').first().click()
    // The test viewport is narrow, so the tab shows the mobile layout
    await page.getByText('Data stream').click()

    await expect.element(page.getByText(hint)).toBeInTheDocument()
    // The selections stay in module state after unmount and count toward the HTTP stream limit
    await page.getByText('Tables and Views', { exact: true }).click()
    await page.getByRole('checkbox').first().click()
  })
})
