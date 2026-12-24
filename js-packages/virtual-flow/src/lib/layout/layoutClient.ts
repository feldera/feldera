import type { GraphLayout, LayoutInput } from '../types.js'
import type { LayoutRequest, LayoutResponse } from './layout.worker.js'

export interface LayoutClient {
  /** Rejects with a DOMException named 'AbortError' when `signal` aborts. An abort terminates the worker. The next call starts a new one. */
  layout(input: LayoutInput, signal?: AbortSignal): Promise<GraphLayout>
  dispose(): void
}

export function createLayoutClient(createWorker: () => Worker): LayoutClient {
  let worker: Worker | undefined
  let nextId = 1
  const pending = new Map<number, { resolve: (l: GraphLayout) => void; reject: (e: unknown) => void }>()

  const failAll = (err: unknown) => {
    for (const p of pending.values()) p.reject(err)
    pending.clear()
  }
  const terminate = () => {
    worker?.terminate()
    worker = undefined
  }
  const getWorker = () => {
    if (worker) return worker
    const w = createWorker()
    w.onmessage = (ev: MessageEvent<LayoutResponse>) => {
      const m = ev.data
      const p = pending.get(m.requestId)
      if (!p) return
      pending.delete(m.requestId)
      if (m.type === 'layout-done') p.resolve(m.layout)
      else p.reject(new Error(m.message))
    }
    w.onerror = (ev) => {
      terminate()
      failAll(new Error(ev.message || 'Layout worker failed'))
    }
    worker = w
    return w
  }

  return {
    layout(input, signal) {
      if (signal?.aborted) return Promise.reject(new DOMException('Layout aborted', 'AbortError'))
      const requestId = nextId++
      return new Promise<GraphLayout>((resolve, reject) => {
        const onAbort = () => {
          // A running layout cannot be interrupted, so the worker is terminated.
          pending.delete(requestId)
          terminate()
          reject(new DOMException('Layout aborted', 'AbortError'))
        }
        signal?.addEventListener('abort', onAbort, { once: true })
        pending.set(requestId, {
          resolve: (l) => {
            signal?.removeEventListener('abort', onAbort)
            resolve(l)
          },
          reject: (e) => {
            signal?.removeEventListener('abort', onAbort)
            reject(e)
          }
        })
        const req: LayoutRequest = { type: 'layout', requestId, input }
        getWorker().postMessage(req)
      })
    },
    dispose() {
      terminate()
      failAll(new DOMException('Layout client disposed', 'AbortError'))
    }
  }
}
