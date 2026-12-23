import { beforeAll, describe, expect, it, vi } from 'vitest'
import type { LayoutInput } from '../types.js'
import type { LayoutRequest, LayoutResponse } from './layout.worker.js'

// The worker module sets `self.onmessage` when it loads. In node there is no `self`, so a stub stands in for it.
const workerSelf = {
  onmessage: null as ((ev: MessageEvent<LayoutRequest>) => void) | null,
  postMessage: vi.fn<(response: LayoutResponse) => void>()
}

beforeAll(async () => {
  vi.stubGlobal('self', workerSelf)
  await import('./layout.worker.js')
})

const send = (requestId: number, input: LayoutInput): LayoutResponse => {
  workerSelf.postMessage.mockClear()
  workerSelf.onmessage!({ data: { type: 'layout', requestId, input } } as MessageEvent<LayoutRequest>)
  expect(workerSelf.postMessage).toHaveBeenCalledTimes(1)
  return workerSelf.postMessage.mock.calls[0][0]
}

describe('layout worker', () => {
  it('posts the layout with the request id', () => {
    const response = send(7, { nodes: [{ id: 'a', width: 10, height: 10 }], edges: [] })
    expect(response).toMatchObject({ type: 'layout-done', requestId: 7, layout: { nodes: [{ id: 'a', x: 0, y: 0 }] } })
    expect(response.type === 'layout-done' && response.durationMs).toBeGreaterThanOrEqual(0)
  })

  it('posts an error with the request id when the layout throws', () => {
    const response = send(8, { nodes: undefined } as unknown as LayoutInput)
    expect(response).toMatchObject({ type: 'layout-error', requestId: 8 })
    expect(response.type === 'layout-error' && response.message).toMatch(/undefined/)
  })
})
