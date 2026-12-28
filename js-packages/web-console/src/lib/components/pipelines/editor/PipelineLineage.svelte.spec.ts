/**
 * States of the Lineage view and the refetch rule: one fetch per program version.
 * Only the pipeline manager API is mocked.
 */
import { afterEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'

const getPipelineLineage = vi.hoisted(() => vi.fn())
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => ({ silence: () => ({ getPipelineLineage }) })
}))

import PipelineLineage from './PipelineLineage.svelte'

const lineage = {
  version: [1, 0],
  kinds: ['D:I'],
  relations: [{ name: 't', kind: 'table', columns: ['a'] }],
  columns: [[[]]],
  rows: [[]]
}
const pipelineOf = (status: unknown, programVersion = 1) => ({
  current: { name: 'p', status, programVersion } as any
})
const props = {
  location: {},
  onnavigate: vi.fn(),
  onrevealspan: vi.fn(),
  onopencode: vi.fn()
}
const text = () => document.body.textContent ?? ''

describe('PipelineLineage', () => {
  afterEach(() => vi.clearAllMocks())

  it.each([
    ['Stopped', { Queued: 0 } as unknown, 'The SQL program is compiling'],
    ['Stopped', 'SqlError', 'Fix the SQL errors']
  ])('shows the message for a program status', async (_n, programStatus, message) => {
    const status = programStatus === 'SqlError' ? 'SqlError' : { Queued: { cause: 'x' } }
    render(PipelineLineage, { pipeline: pipelineOf(status), ...props } as any)
    await expect.poll(text).toContain(message)
    expect(getPipelineLineage).not.toHaveBeenCalled()
  })

  it('shows the absent message when the dataflow has no lineage', async () => {
    getPipelineLineage.mockResolvedValue(null)
    render(PipelineLineage, { pipeline: pipelineOf('Stopped'), ...props } as any)
    await expect.poll(text).toContain('compiled before lineage support')
  })

  it('shows the error and retries', async () => {
    getPipelineLineage.mockRejectedValueOnce(new Error('boom')).mockResolvedValue(lineage)
    render(PipelineLineage, { pipeline: pipelineOf('Stopped'), ...props } as any)
    await expect.poll(text).toContain('Cannot load the data lineage: boom')
    document.querySelector<HTMLButtonElement>('button')!.click()
    await expect.poll(() => getPipelineLineage.mock.calls.length).toBe(2)
  })

  it('fetches once per program version', async () => {
    getPipelineLineage.mockResolvedValue(lineage)
    // The tab gets a reactive holder, like the real pipeline store.
    const pipeline = $state(pipelineOf('Stopped', 1))
    render(PipelineLineage, { pipeline, ...props } as any)
    await expect.poll(() => getPipelineLineage.mock.calls.length).toBe(1)
    pipeline.current = { ...pipeline.current }
    await new Promise((r) => setTimeout(r, 50))
    expect(getPipelineLineage).toHaveBeenCalledTimes(1)
    pipeline.current = { ...pipeline.current, programVersion: 2 }
    await expect.poll(() => getPipelineLineage.mock.calls.length).toBe(2)
  })

  it('requests the lineage and shows the diagram', async () => {
    getPipelineLineage.mockResolvedValue(lineage)
    render(PipelineLineage, { pipeline: pipelineOf('Stopped'), ...props } as any)
    await expect
      .poll(() => document.querySelector('[data-testid="box-lineage-explorer"]'))
      .not.toBeNull()
    expect(getPipelineLineage).toHaveBeenCalledWith('p', { signal: expect.any(AbortSignal) })
  })
})

describe('PipelineLineage with unusual responses', () => {
  afterEach(() => vi.clearAllMocks())

  // The test container has no height, so the graph shows no nodes. An empty lineage shows a text instead.
  const emptyLineage = { version: [1, 0], kinds: ['D:I'], relations: [], columns: [], rows: [] }
  const diagram = () => document.querySelector('[data-testid="box-lineage-explorer"]')
  /** A promise that the test resolves later. */
  const deferred = <T>() => {
    let resolve!: (value: T) => void
    const promise = new Promise<T>((r) => (resolve = r))
    return { promise, resolve }
  }

  it.each([
    ['CompilingSql', { CompilingSql: {} }, 'The SQL program is compiling'],
    ['RustError', 'RustError', 'compiled before lineage support'],
    ['SystemError', 'SystemError', 'compiled before lineage support'],
    ['CompilingRust', { CompilingRust: {} }, 'compiled before lineage support']
  ])('fetches only when the SQL is compiled: %s', async (_name, status, message) => {
    getPipelineLineage.mockResolvedValue(null)
    render(PipelineLineage, { pipeline: pipelineOf(status), ...props } as any)
    await expect.poll(text).toContain(message)
    expect(getPipelineLineage).toHaveBeenCalledTimes(message.startsWith('The SQL') ? 0 : 1)
  })

  it('fetches when the SQL compilation ends', async () => {
    getPipelineLineage.mockResolvedValue(null)
    const pipeline = $state(pipelineOf({ CompilingSql: {} }))
    render(PipelineLineage, { pipeline, ...props } as any)
    await expect.poll(text).toContain('The SQL program is compiling')
    pipeline.current = { ...pipeline.current, status: { SqlCompiled: {} } }
    await expect.poll(text).toContain('compiled before lineage support')
    expect(getPipelineLineage).toHaveBeenCalledTimes(1)
  })

  it('ignores a late response for an older program version, and aborts its request', async () => {
    const first = deferred<unknown>()
    getPipelineLineage.mockReturnValueOnce(first.promise).mockResolvedValueOnce(lineage)
    const pipeline = $state(pipelineOf('Stopped', 1))
    render(PipelineLineage, { pipeline, ...props } as any)
    await expect.poll(text).toContain('Loading lineage')
    pipeline.current = { ...pipeline.current, programVersion: 2 }
    await expect.poll(diagram).not.toBeNull()
    const firstSignal = getPipelineLineage.mock.calls[0][1].signal as AbortSignal
    expect(firstSignal.aborted).toBe(true)

    first.resolve(emptyLineage)
    await new Promise((r) => setTimeout(r, 50))
    expect(diagram()).not.toBeNull()
    expect(text()).not.toContain('no tables or views')
  })

  it('ignores a late error for an older program version', async () => {
    let rejectFirst!: (e: unknown) => void
    getPipelineLineage
      .mockReturnValueOnce(new Promise((_, reject) => (rejectFirst = reject)))
      .mockResolvedValueOnce(lineage)
    const pipeline = $state(pipelineOf('Stopped', 1))
    render(PipelineLineage, { pipeline, ...props } as any)
    pipeline.current = { ...pipeline.current, programVersion: 2 }
    await expect.poll(diagram).not.toBeNull()
    rejectFirst(new DOMException('aborted', 'AbortError'))
    await new Promise((r) => setTimeout(r, 50))
    expect(diagram()).not.toBeNull()
    expect(text()).not.toContain('Cannot load')
  })

  it.each([
    [
      'a newer major version',
      { ...lineage, version: [2, 0] },
      'This lineage needs a newer version of Feldera'
    ],
    [
      'arrays of different length',
      { ...lineage, rows: [] },
      'Lineage arrays "relations", "columns" and "rows"'
    ]
  ])('shows a lineage with %s as an error, and not an exception', async (_name, bad, reason) => {
    getPipelineLineage.mockResolvedValue(bad)
    render(PipelineLineage, { pipeline: pipelineOf('Stopped'), ...props } as any)
    await expect.poll(text).toContain(`Cannot load the data lineage: ${reason}`)
  })

  it('shows a rejection that is not an Error', async () => {
    getPipelineLineage.mockRejectedValue('plain text')
    render(PipelineLineage, { pipeline: pipelineOf('Stopped'), ...props } as any)
    await expect.poll(text).toContain('Cannot load the data lineage: plain text')
  })

  it('leads from the SQL errors to the code', async () => {
    render(PipelineLineage, { pipeline: pipelineOf('SqlError'), ...props } as any)
    await expect.poll(text).toContain('Fix the SQL errors')
    document.querySelector<HTMLButtonElement>('[data-testid="btn-lineage-go-to-code"]')!.click()
    expect(props.onopencode).toHaveBeenCalledOnce()
  })

  it('explains a program with no tables or views', async () => {
    getPipelineLineage.mockResolvedValue(emptyLineage)
    render(PipelineLineage, { pipeline: pipelineOf('Stopped'), ...props } as any)
    await expect.poll(text).toContain('The program has no tables or views.')
    expect(diagram()).toBeNull()
  })

  it('shows the SQL error message without a request, also for a compiled program version', async () => {
    const pipeline = $state(pipelineOf('Stopped'))
    getPipelineLineage.mockResolvedValue(lineage)
    render(PipelineLineage, { pipeline, ...props } as any)
    await expect.poll(() => getPipelineLineage.mock.calls.length).toBe(1)
    pipeline.current = { ...pipeline.current, status: 'SqlError', programVersion: 2 }
    await expect.poll(text).toContain('Fix the SQL errors')
    expect(getPipelineLineage).toHaveBeenCalledTimes(1)
  })
})
