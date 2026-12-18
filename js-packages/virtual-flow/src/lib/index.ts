// Public entry point. Only types are exported for now.
export type * from './types'

export { layoutLayered } from './layout/layoutLayered.js'
export { createLayoutClient, type LayoutClient } from './layout/layoutClient.js'
export type { LayoutRequest, LayoutResponse } from './layout/layout.worker.js'
export { createTextMeasurer, type TextMeasurer } from './measureText.js'

export { computeMinZoom } from './zoom.js'
export { edgePathFromPoints } from './edgePath.js'
export { createLayoutIndex, type LayoutIndex } from './spatialIndex.js'
export { default as VirtualFlow } from './VirtualFlow.svelte'
export type { VirtualFlowProps, VirtualFlowController, FocusOptions } from './VirtualFlow.svelte'
export { getVirtualFlowViewport, type VirtualFlowViewport } from './viewportContext.svelte.js'
