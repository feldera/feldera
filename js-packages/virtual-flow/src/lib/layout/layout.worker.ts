import type { GraphLayout, LayoutInput } from '../types.js'
import { layoutLayered } from './layoutLayered.js'

export type LayoutRequest = { type: 'layout'; requestId: number; input: LayoutInput }
export type LayoutResponse =
  | { type: 'layout-done'; requestId: number; layout: GraphLayout; durationMs: number }
  | { type: 'layout-error'; requestId: number; message: string }

self.onmessage = (ev: MessageEvent<LayoutRequest>) => {
  const { requestId, input } = ev.data
  const t0 = performance.now()
  let res: LayoutResponse
  try {
    const layout = layoutLayered(input)
    res = { type: 'layout-done', requestId, layout, durationMs: performance.now() - t0 }
  } catch (e) {
    res = { type: 'layout-error', requestId, message: e instanceof Error ? e.message : String(e) }
  }
  self.postMessage(res)
}
