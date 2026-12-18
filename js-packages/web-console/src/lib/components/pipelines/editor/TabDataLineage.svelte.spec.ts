/**
 * Tab states of the Data Lineage tab and the refetch rule: one fetch per program version.
 * Only the pipeline manager API is mocked.
 */
import { afterEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'

const getPipelineDataflowGraph = vi.hoisted(() => vi.fn())
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => ({ silence: () => ({ getPipelineDataflowGraph }) })
}))

import TabDataLineage from './TabDataLineage.svelte'

const lineage = {
  relations: [{ name: 't', kind: 'table', columns: ['a'] }],
  columns: [[[]]],
  rows: [[]]
}
const pipelineOf = (status: unknown, programVersion = 1) => ({
  current: { name: 'p', status, programVersion } as any
})
const text = () => document.body.textContent ?? ''

describe('TabDataLineage', () => {
  afterEach(() => vi.clearAllMocks())

  it.each([
    ['Stopped', { Queued: 0 } as unknown, 'The SQL program is compiling'],
    ['Stopped', 'SqlError', 'Fix the SQL errors']
  ])('shows the message for a program status', async (_n, programStatus, message) => {
    const status = programStatus === 'SqlError' ? 'SqlError' : { Queued: { cause: 'x' } }
    render(TabDataLineage, { pipeline: pipelineOf(status) } as any)
    await expect.poll(text).toContain(message)
    expect(getPipelineDataflowGraph).not.toHaveBeenCalled()
  })

  it('shows the absent message when the dataflow has no lineage', async () => {
    getPipelineDataflowGraph.mockResolvedValue({})
    render(TabDataLineage, { pipeline: pipelineOf('Stopped') } as any)
    await expect.poll(text).toContain('compiled before lineage support')
  })

  it('shows the error and retries', async () => {
    getPipelineDataflowGraph.mockRejectedValueOnce(new Error('boom')).mockResolvedValue({ lineage })
    render(TabDataLineage, { pipeline: pipelineOf('Stopped') } as any)
    await expect.poll(text).toContain('Cannot load the data lineage: boom')
    document.querySelector<HTMLButtonElement>('button')!.click()
    await expect.poll(() => getPipelineDataflowGraph.mock.calls.length).toBe(2)
  })

  it('fetches once per program version', async () => {
    getPipelineDataflowGraph.mockResolvedValue({ lineage })
    // The tab gets a reactive holder, like the real pipeline store.
    const pipeline = $state(pipelineOf('Stopped', 1))
    render(TabDataLineage, { pipeline } as any)
    await expect.poll(() => getPipelineDataflowGraph.mock.calls.length).toBe(1)
    pipeline.current = { ...pipeline.current }
    await new Promise((r) => setTimeout(r, 50))
    expect(getPipelineDataflowGraph).toHaveBeenCalledTimes(1)
    pipeline.current = { ...pipeline.current, programVersion: 2 }
    await expect.poll(() => getPipelineDataflowGraph.mock.calls.length).toBe(2)
  })
})
