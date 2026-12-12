import { flushSync } from 'svelte'
import { describe, expect, it, vi } from 'vitest'
import type { ExtendedPipeline, PipelineThumb } from '#lib/services/pipelineManager.ts'

const api = vi.hoisted(() => ({
  patchPipeline: vi.fn(),
  patchStagedProgram: vi.fn(),
  deleteStagedProgram: vi.fn(),
  getExtendedPipeline: vi.fn()
}))
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => api
}))

import { useRefreshPipeline, writablePipeline } from './useWritablePipeline.svelte.ts'

const makePipeline = (id: string, name: string, refreshVersion = 1) =>
  ({ id, name, refreshVersion }) as unknown as ExtendedPipeline

/** A running pipeline with its active program, and optionally a staged program. */
const runningPipeline = (stagedProgram?: ExtendedPipeline['stagedProgram']) =>
  ({
    ...makePipeline('id-a', 'a'),
    status: 'Running',
    programCode: 'CREATE TABLE t(x INT);',
    programUdfRs: 'fn f() {}',
    programUdfToml: 'x = "1"',
    programConfig: {},
    stagedProgram
  }) as unknown as ExtendedPipeline

const writable = (current: ExtendedPipeline) => {
  const cache = { current: current as ExtendedPipeline | undefined }
  const callbacks = { set: vi.fn(), update: vi.fn() }
  return {
    cache,
    ...callbacks,
    pipeline: writablePipeline({ api: api as never, pipeline: cache, ...callbacks })
  }
}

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

  it('stages the first edit of a running pipeline on top of its active program', async () => {
    api.patchStagedProgram.mockResolvedValueOnce(runningPipeline())
    const { pipeline, set, update } = writable(runningPipeline())

    await pipeline.patchStaged({ programCode: 'CREATE TABLE t(y INT);' }, true)

    expect(api.patchStagedProgram).toHaveBeenCalledWith('a', {
      programCode: 'CREATE TABLE t(y INT);'
    })
    // The other files keep the active program, and the errors of the active program go away
    expect(update).toHaveBeenCalledWith({
      stagedProgram: {
        programCode: 'CREATE TABLE t(y INT);',
        programUdfRs: 'fn f() {}',
        programUdfToml: 'x = "1"',
        programConfig: {},
        compilerOutput: { sql: undefined, rust: undefined, systemError: undefined }
      }
    })
    // An optimistic edit keeps the local text, because the response can be older than the next
    // keystroke
    expect(set).not.toHaveBeenCalled()
  })

  it('stages a later edit on top of the staged program', async () => {
    api.patchStagedProgram.mockResolvedValueOnce(runningPipeline())
    const stagedProgram = {
      programCode: 'CREATE TABLE t(y INT);',
      programUdfRs: 'fn g() {}',
      programUdfToml: '',
      programConfig: {},
      compilerOutput: { sql: undefined, rust: undefined, systemError: undefined }
    } as ExtendedPipeline['stagedProgram']
    const { pipeline, update } = writable(runningPipeline(stagedProgram))

    await pipeline.patchStaged({ programUdfToml: 'y = "2"' }, true)

    expect(update).toHaveBeenCalledWith({
      stagedProgram: { ...stagedProgram, programUdfToml: 'y = "2"' }
    })
  })

  it('applies the response of an edit that is not optimistic', async () => {
    const response = runningPipeline()
    api.patchStagedProgram.mockResolvedValueOnce(response)
    const { pipeline, set, update } = writable(runningPipeline())

    await pipeline.patchStaged({ programCode: 'CREATE TABLE t(y INT);' })

    expect(update).not.toHaveBeenCalled()
    expect(set).toHaveBeenCalledExactlyOnceWith(response)
  })

  it('discards the staged program, unless another pipeline opened meanwhile', async () => {
    const response = runningPipeline()
    api.deleteStagedProgram.mockResolvedValueOnce(response)
    const first = writable(runningPipeline())
    await first.pipeline.discardStaged()
    expect(api.deleteStagedProgram).toHaveBeenCalledWith('a')
    expect(first.set).toHaveBeenCalledExactlyOnceWith(response)

    let respond: (p: ExtendedPipeline) => void = () => {}
    api.deleteStagedProgram.mockReturnValueOnce(new Promise((res) => (respond = res)))
    const second = writable(runningPipeline())
    const discarded = second.pipeline.discardStaged()
    second.cache.current = makePipeline('id-b', 'b')
    respond(response)
    await expect(discarded).resolves.toBeUndefined()
    expect(second.set).not.toHaveBeenCalled()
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
