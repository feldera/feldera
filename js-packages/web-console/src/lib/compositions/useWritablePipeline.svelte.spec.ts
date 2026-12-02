import { flushSync } from 'svelte'
import { describe, expect, it, vi } from 'vitest'
import type { ExtendedPipeline, PipelineThumb } from '#lib/services/pipelineManager.ts'

const api = vi.hoisted(() => ({
  patchPipeline: vi.fn(),
  getExtendedPipeline: vi.fn()
}))
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => api
}))

import { useRefreshPipeline, writablePipeline } from './useWritablePipeline.svelte.ts'

const makePipeline = (id: string, name: string, refreshVersion = 1) =>
  ({ id, name, refreshVersion }) as unknown as ExtendedPipeline

describe('writablePipeline', () => {
  it('does not apply a patch response after another pipeline opens', async () => {
    let respond: (p: ExtendedPipeline) => void = () => {}
    api.patchPipeline.mockReturnValueOnce(new Promise((res) => (respond = res)))
    const cache = { current: makePipeline('id-a', 'a') as ExtendedPipeline | undefined }
    const set = vi.fn()
    const pipeline = writablePipeline({ api: api as never, pipeline: cache, set, update: vi.fn() })

    const patched = pipeline.patch({ name: 'a-renamed' })
    cache.current = makePipeline('id-b', 'b')
    respond(makePipeline('id-a', 'a-renamed'))

    // The caller must not go to the URL of the renamed pipeline
    await expect(patched).resolves.toBeUndefined()
    expect(set).not.toHaveBeenCalled()
  })
})

describe('useRefreshPipeline', () => {
  /** Run the composition with a list that holds one renamed thumb */
  const refreshWithRenamedThumb = (refreshVersion: number) => {
    const cache = $state({
      current: makePipeline('id-a', 'before') as ExtendedPipeline | undefined
    })
    const thumb = makePipeline('id-a', 'after', refreshVersion) as unknown as PipelineThumb
    const callbacks = {
      set: vi.fn(),
      update: vi.fn((p: Partial<ExtendedPipeline>) => {
        cache.current = { ...cache.current!, ...p }
      }),
      onNotFound: vi.fn(),
      onRenamed: vi.fn()
    }
    const cleanup = $effect.root(() => {
      useRefreshPipeline({
        getPipeline: () => cache,
        getPipelines: () => [thumb],
        getDeleted: () => false,
        ...callbacks
      })
    })
    flushSync()
    cleanup()
    return { cache, callbacks }
  }

  it('follows a rename from another client', () => {
    const { cache, callbacks } = refreshWithRenamedThumb(1)

    expect(callbacks.onNotFound).not.toHaveBeenCalled()
    expect(callbacks.onRenamed).toHaveBeenCalledWith('after')
    expect(cache.current?.name).toBe('after')
  })

  it('reloads a renamed pipeline by its new name', async () => {
    const reloaded = makePipeline('id-a', 'after', 2)
    api.getExtendedPipeline.mockResolvedValueOnce(reloaded)

    const { callbacks } = refreshWithRenamedThumb(2)

    expect(api.getExtendedPipeline).toHaveBeenCalledWith('after', expect.anything())
    await expect.poll(() => callbacks.set).toHaveBeenCalledWith(reloaded)
    expect(callbacks.onNotFound).not.toHaveBeenCalled()
  })
})
