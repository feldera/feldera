import { describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'

const api = vi.hoisted(() => ({
  relationEgressStream: async () => new Error('no stream in test'),
  postPipelineAction: async () => {}
}))
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({ usePipelineManager: () => api }))
vi.mock('#lib/compositions/usePipelineManager.svelte', () => ({ usePipelineManager: () => api }))
// The pipeline list holds only the new pipeline: the old one with the same name is deleted
vi.mock('$app/state', () => ({
  page: {
    data: { preloaded: { pipelines: [{ id: 'id-new', name: 'p-start', status: 'Stopped' }] } }
  }
}))

import TabChangeStream from '#lib/components/pipelines/editor/TabChangeStream.svelte'
import { getPipelineAction, usePipelineAction } from './usePipelineAction.svelte'

describe('usePipelineAction', () => {
  it('starts without the pause when only a deleted pipeline with the same name has selected relations', async () => {
    const tab = render(TabChangeStream, {
      pipeline: {
        current: {
          id: 'id-deleted',
          name: 'p-start',
          status: 'Running',
          programInfo: { schema: { inputs: [{ name: 't1', fields: [] }], outputs: [] } }
        } as unknown as ExtendedPipeline
      }
    })
    await page.getByRole('checkbox').first().click()
    // A delete from the home page or the API does not call the delete callbacks
    await tab.unmount()
    const postAction = vi.spyOn(api, 'postPipelineAction')

    const cleanup = $effect.root(() => usePipelineAction())
    void getPipelineAction().postPipelineAction('p-start', 'start')

    await vi.waitFor(() => expect(postAction).toHaveBeenCalled())
    expect(postAction).toHaveBeenCalledWith('p-start', 'start')
    cleanup()
  })
})
