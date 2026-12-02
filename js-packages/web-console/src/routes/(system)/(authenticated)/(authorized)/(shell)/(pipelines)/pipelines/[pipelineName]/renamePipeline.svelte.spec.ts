/**
 * Renaming a pipeline navigates to its new URL. The page must keep the loaded pipeline in view
 * across that navigation, instead of unmounting the layout and loading the pipeline again.
 */

import type { ComponentProps } from 'svelte'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'
import type { ExtendedPipeline, PipelineThumb } from '#lib/services/pipelineManager.ts'

const mocks = vi.hoisted(() => ({
  layoutMounts: 0,
  layoutProps: undefined as
    | undefined
    | {
        pipelineName: string
        pipelineThumb: PipelineThumb | 'invalid_pipeline' | undefined
        pipeline: { current: ExtendedPipeline | undefined }
      },
  setPipeline: undefined as undefined | ((p: ExtendedPipeline) => void)
}))

const list = $state<{ pipelines: PipelineThumb[] }>({ pipelines: [] })

vi.mock('#lib/components/layout/pipelines/PipelineEditLayout.svelte', () => ({
  default: (_anchor: unknown, props: typeof mocks.layoutProps) => {
    mocks.layoutMounts += 1
    mocks.layoutProps = props
  }
}))
vi.mock('#lib/compositions/pipelines/usePipelineList.svelte.ts', () => ({
  usePipelineList: () => list,
  useUpdatePipelineList: () => ({
    updatePipeline: (name: string, updater: (p: PipelineThumb) => PipelineThumb) => {
      const idx = list.pipelines.findIndex((p) => p.name === name)
      if (idx !== -1) {
        list.pipelines[idx] = updater(list.pipelines[idx])
      }
    },
    discardPendingListRefresh: () => {}
  })
}))
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => ({})
}))
vi.mock('#lib/compositions/useWritablePipeline.svelte.ts', () => ({
  writablePipeline: (args: {
    pipeline: { current: ExtendedPipeline | undefined }
    set: (p: ExtendedPipeline) => void
  }) => {
    mocks.setPipeline = args.set
    return args.pipeline
  },
  useRefreshPipeline: vi.fn()
}))
vi.mock('#lib/components/layout/pipelines/UnsavedPipelineChanges.svelte', () => ({
  gotoWithoutUnsavedGuard: vi.fn()
}))

import PipelinePage from './+page.svelte'

const makePipeline = (id: string, name: string) =>
  ({ id, name, refreshVersion: 1 }) as unknown as ExtendedPipeline

/** A preload that rejects when aborted, like the real request */
const makePreload = () => {
  let resolve: (p: ExtendedPipeline) => void = () => {}
  const abort = vi.fn()
  const pending = new Promise<ExtendedPipeline>((res, rej) => {
    resolve = res
    abort.mockImplementation(() => rej(new DOMException('Aborted', 'AbortError')))
  })
  return { pending, abort, resolve }
}

const pageProps = (
  pipelineName: string,
  preload: { pending: Promise<ExtendedPipeline>; abort: () => void }
) =>
  ({
    params: { pipelineName },
    data: { pipelinePreload: preload }
  }) as unknown as ComponentProps<typeof PipelinePage>

/** Render the page with a loaded pipeline */
const renderLoaded = async (loaded: ExtendedPipeline) => {
  const screen = render(
    PipelinePage,
    pageProps(loaded.name, { pending: Promise.resolve(loaded), abort: () => {} })
  )
  await expect.poll(() => mocks.layoutProps?.pipeline.current?.name).toBe(loaded.name)
  return screen
}

beforeEach(() => {
  mocks.layoutMounts = 0
  mocks.layoutProps = undefined
})

describe('pipeline rename', () => {
  it('keeps the pipeline in view while the page navigates to the new name', async () => {
    const loaded = makePipeline('id-a', 'before')
    list.pipelines = [loaded as PipelineThumb]
    const screen = await renderLoaded(loaded)
    const mountsBeforeRename = mocks.layoutMounts

    // The rename request returns the pipeline with its new name, then the page navigates.
    mocks.setPipeline?.({ ...loaded, name: 'after' })
    await screen.rerender(pageProps('after', { pending: new Promise(() => {}), abort: () => {} }))

    expect(mocks.layoutProps?.pipelineName).toBe('after')
    expect(mocks.layoutProps?.pipeline.current?.name).toBe('after')
    expect(mocks.layoutMounts).toBe(mountsBeforeRename)
  })

  it('keeps the pipeline in view when the list shows the new name first', async () => {
    const loaded = makePipeline('id-a', 'before')
    list.pipelines = [loaded as PipelineThumb]
    await renderLoaded(loaded)

    // A list refresh returns the new name before the rename request or another tab returns.
    list.pipelines = [{ ...loaded, name: 'after' } as PipelineThumb]

    await expect
      .poll(() => mocks.layoutProps?.pipelineThumb)
      .toMatchObject({ id: 'id-a', name: 'after' })
  })

  it('does not apply a late rename of the previous pipeline to the open pipeline', async () => {
    const pipelineA = makePipeline('id-a', 'a')
    const pipelineB = makePipeline('id-b', 'b')
    list.pipelines = [pipelineA as PipelineThumb, pipelineB as PipelineThumb]
    const screen = await renderLoaded(pipelineA)

    await screen.rerender(pageProps('b', { pending: Promise.resolve(pipelineB), abort: () => {} }))
    await expect.poll(() => mocks.layoutProps?.pipeline.current?.name).toBe('b')
    // The rename response of pipeline A arrives after pipeline B is open.
    mocks.setPipeline?.({ ...pipelineA, name: 'a-renamed' })

    expect(list.pipelines.map((p) => p.name)).toEqual(['a-renamed', 'b'])
    expect(mocks.layoutProps?.pipelineName).toBe('b')
  })
})

describe('pipeline switch', () => {
  it('loads the next pipeline after a loaded one', async () => {
    const pipelineA = makePipeline('id-a', 'a')
    const pipelineB = makePipeline('id-b', 'b')
    list.pipelines = [pipelineA as PipelineThumb, pipelineB as PipelineThumb]
    const screen = await renderLoaded(pipelineA)

    const preloadB = makePreload()
    await screen.rerender(pageProps('b', preloadB))
    preloadB.resolve(pipelineB)

    await expect.poll(() => mocks.layoutProps?.pipeline.current?.name).toBe('b')
    expect(preloadB.abort).not.toHaveBeenCalled()
  })
})
