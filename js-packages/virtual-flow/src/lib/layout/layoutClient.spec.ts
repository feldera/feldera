import { afterEach, describe, expect, it, vi } from 'vitest'
import type { GraphLayout, LayoutInput } from '../types.js'
import { createLayoutClient } from './layoutClient.js'
import type { LayoutRequest, LayoutResponse } from './layout.worker.js'

/** A worker that keeps the requests. The test answers them. */
class FakeWorker {
  onmessage: ((ev: MessageEvent<LayoutResponse>) => void) | null = null
  onerror: ((ev: ErrorEvent) => void) | null = null
  requests: LayoutRequest[] = []
  isTerminated = false
  postMessage(request: LayoutRequest) {
    this.requests.push(request)
  }
  terminate() {
    this.isTerminated = true
  }
  reply(response: LayoutResponse) {
    this.onmessage!({ data: response } as MessageEvent<LayoutResponse>)
  }
  fail(message: string) {
    this.onerror!({ message } as ErrorEvent)
  }
}

const input: LayoutInput = { nodes: [], edges: [] }
const layoutNamed = (id: string): GraphLayout => ({ nodes: [{ id, x: 0, y: 0, width: 1, height: 1 }], edges: [], bounds: { x: 0, y: 0, width: 1, height: 1 } })
const done = (requestId: number, layout: GraphLayout): LayoutResponse => ({ type: 'layout-done', requestId, layout, durationMs: 1 })

function setup() {
  const workers: FakeWorker[] = []
  const client = createLayoutClient(() => {
    const worker = new FakeWorker()
    workers.push(worker)
    return worker as unknown as Worker
  })
  return { client, workers }
}

const expectAbortError = (promise: Promise<unknown>) =>
  expect(promise).rejects.toSatisfy((e) => e instanceof DOMException && e.name === 'AbortError')

describe('createLayoutClient', () => {
  afterEach(() => vi.restoreAllMocks())

  it('starts no worker before the first layout', () => {
    const { workers } = setup()
    expect(workers).toHaveLength(0)
  })

  it('resolves with the layout of the matching request id, also out of order', async () => {
    const { client, workers } = setup()
    const first = client.layout(input)
    const second = client.layout(input)
    expect(workers).toHaveLength(1)
    const [a, b] = workers[0].requests
    expect(a).toEqual({ type: 'layout', requestId: a.requestId, input })
    workers[0].reply(done(b.requestId, layoutNamed('second')))
    workers[0].reply(done(a.requestId, layoutNamed('first')))
    expect((await first).nodes[0].id).toBe('first')
    expect((await second).nodes[0].id).toBe('second')
  })

  it('ignores a response with an unknown request id', async () => {
    const { client, workers } = setup()
    const promise = client.layout(input)
    workers[0].reply(done(999, layoutNamed('stray')))
    workers[0].reply(done(workers[0].requests[0].requestId, layoutNamed('real')))
    expect((await promise).nodes[0].id).toBe('real')
  })

  it('rejects with the message of a layout error', async () => {
    const { client, workers } = setup()
    const promise = client.layout(input)
    workers[0].reply({ type: 'layout-error', requestId: workers[0].requests[0].requestId, message: 'bad input' })
    await expect(promise).rejects.toThrow('bad input')
    // The worker still works.
    expect(workers[0].isTerminated).toBe(false)
  })

  it('rejects at once and starts no worker when the signal is already aborted', async () => {
    const { client, workers } = setup()
    const controller = new AbortController()
    controller.abort()
    await expectAbortError(client.layout(input, controller.signal))
    expect(workers).toHaveLength(0)
  })

  it('terminates the worker on abort, and starts a new one for the next layout', async () => {
    const { client, workers } = setup()
    const controller = new AbortController()
    const promise = client.layout(input, controller.signal)
    controller.abort()
    await expectAbortError(promise)
    expect(workers[0].isTerminated).toBe(true)

    const next = client.layout(input)
    expect(workers).toHaveLength(2)
    workers[1].reply(done(workers[1].requests[0].requestId, layoutNamed('next')))
    expect((await next).nodes[0].id).toBe('next')
  })

  it('does not terminate the worker when the signal aborts after the layout is done', async () => {
    const { client, workers } = setup()
    const controller = new AbortController()
    const promise = client.layout(input, controller.signal)
    workers[0].reply(done(workers[0].requests[0].requestId, layoutNamed('a')))
    await promise
    controller.abort()
    expect(workers[0].isTerminated).toBe(false)
  })

  it('does not terminate the worker when the signal aborts after a layout error', async () => {
    const { client, workers } = setup()
    const controller = new AbortController()
    const promise = client.layout(input, controller.signal)
    workers[0].reply({ type: 'layout-error', requestId: workers[0].requests[0].requestId, message: 'x' })
    await expect(promise).rejects.toThrow('x')
    controller.abort()
    expect(workers[0].isTerminated).toBe(false)
  })

  it('rejects every pending layout when the worker fails, and starts a new worker next time', async () => {
    const { client, workers } = setup()
    const first = client.layout(input)
    const second = client.layout(input)
    workers[0].fail('out of memory')
    await expect(first).rejects.toThrow('out of memory')
    await expect(second).rejects.toThrow('out of memory')
    expect(workers[0].isTerminated).toBe(true)
    void client.layout(input)
    expect(workers).toHaveLength(2)
  })

  it('gives a default message when the worker fails with no message', async () => {
    const { client, workers } = setup()
    const promise = client.layout(input)
    workers[0].fail('')
    await expect(promise).rejects.toThrow('Layout worker failed')
  })

  it('rejects pending layouts with an AbortError on dispose and terminates the worker', async () => {
    const { client, workers } = setup()
    const promise = client.layout(input)
    client.dispose()
    await expectAbortError(promise)
    expect(workers[0].isTerminated).toBe(true)
  })

  it('can dispose with no worker', () => {
    const { client } = setup()
    expect(() => client.dispose()).not.toThrow()
  })
})
