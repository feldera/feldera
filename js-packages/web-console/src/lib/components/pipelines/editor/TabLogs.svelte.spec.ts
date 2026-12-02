import { afterEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'
import { usePipelineActionCallbacks } from '#lib/compositions/pipelines/usePipelineActionCallbacks.svelte.ts'
import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'

const pipelineLogsStreamMock = vi.fn()

vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => ({ pipelineLogsStream: pipelineLogsStreamMock })
}))

vi.mock('$app/state', () => ({
  page: { data: { feldera: {} } }
}))

// Imported AFTER vi.mock so the mock takes effect.
import TabLogs from './TabLogs.svelte'

const pipelineProp = (name: string, id = name): { current: ExtendedPipeline } => ({
  current: { id, name, status: 'Running' } as ExtendedPipeline
})

const deletePipeline = (pipelineName: string) =>
  Promise.all(
    usePipelineActionCallbacks()
      .getAll('', 'delete')
      .map((cb) => cb(pipelineName))
  )

describe('TabLogs.svelte: delete', () => {
  afterEach(() => {
    vi.useRealTimers()
    vi.clearAllMocks()
  })

  it('cancels a pending retry when the pipeline is deleted', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] })
    // A failed connection schedules a retry after the backoff
    pipelineLogsStreamMock.mockResolvedValue(new Error('Connection failed'))
    const screen = render(TabLogs, { pipeline: pipelineProp('p-logs-delete-retry') })
    await vi.advanceTimersByTimeAsync(0)
    expect(pipelineLogsStreamMock).toHaveBeenCalledTimes(1)

    await deletePipeline('p-logs-delete-retry')
    await screen.unmount()
    // Without the fix, the retry timer reads the dropped log history and throws
    await vi.advanceTimersByTimeAsync(60_000)
    expect(pipelineLogsStreamMock).toHaveBeenCalledTimes(1)
  })

  it('aborts a pending fetch when the pipeline is deleted', async () => {
    let signal: AbortSignal | undefined
    pipelineLogsStreamMock.mockImplementation((_name, _cursor, options) => {
      signal = options.signal
      return new Promise(() => {})
    })
    const screen = render(TabLogs, { pipeline: pipelineProp('p-logs-delete-fetch') })
    await expect.poll(() => signal).toBeDefined()

    await deletePipeline('p-logs-delete-fetch')
    expect(signal!.aborted).toBe(true)
    await screen.unmount()
  })
})
