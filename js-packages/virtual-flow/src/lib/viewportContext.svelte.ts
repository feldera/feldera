import { getContext, setContext } from 'svelte'
import type { Rect } from './types'

/** The part of the flow that the container shows, in flow coordinates. Reactive. */
export interface VirtualFlowViewport {
  readonly visibleRect: Rect
  readonly zoom: number
}

const contextKey = Symbol('virtual-flow-viewport')

/** Gives the viewport of the closest `VirtualFlow`. Call it during component initialization. */
export function getVirtualFlowViewport(): VirtualFlowViewport {
  const viewport = getContext<VirtualFlowViewport | undefined>(contextKey)
  if (!viewport) {
    throw new Error('getVirtualFlowViewport() must be called inside a VirtualFlow node component')
  }
  return viewport
}

export function setVirtualFlowViewport(viewport: VirtualFlowViewport): void {
  setContext(contextKey, viewport)
}
