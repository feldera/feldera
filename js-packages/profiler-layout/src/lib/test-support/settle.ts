// Waits until cytoscape has drawn its final picture. A pixel test or a screenshot that reads the canvas
// earlier gets a picture that depends on the speed of the machine.

interface MountedDiagram {
  // biome-ignore lint/suspicious/noExplicitAny: cytoscape's renderer internals have no types
  cy: any
  /** True from the start of a region toggle until its layout is finished. */
  isMessageShown: () => boolean
}
/** The diagram that `settle` waits for. */
let mounted: MountedDiagram | undefined

/** Make `diagram` the one that `settle` waits for, and make it draw each element from its own
 *  texture.
 *
 *  Cytoscape can also draw from layer textures, which hold many elements each. The two textures have
 *  different antialiasing, for example 20% more ink in a chip. For 250 ms after an element changes,
 *  and until it makes the layer textures, cytoscape draws from the element textures. No timer
 *  requests a redraw when the 250 ms end, so the canvas can keep either picture. When `getLayers`
 *  returns null, cytoscape draws from the element textures, as it does at a high zoom. The names are
 *  from cytoscape 3.35.
 *
 *  So the pixel tests do not cover the layer textures, which the application draws from below zoom
 *  3.99. A bug that shows only in the layer textures does not fail these tests. */
export const adoptDiagram = (diagram: MountedDiagram) => {
  checkRendererInternals(diagram.cy)
  diagram.cy.renderer().data.lyrTxrCache.getLayers = () => null
  mounted = diagram
}

/** `settle` has no diagram to wait for from now on. */
export const releaseDiagram = () => {
  mounted = undefined
}

/** Throw an error that names each internal that `adoptDiagram` or `settle` uses and that the renderer of
 *  `cy` lacks. A cytoscape upgrade can rename these internals. Without this check, a missing one
 *  gives a `TypeError` or a flaky test. */
// biome-ignore lint/suspicious/noExplicitAny: cytoscape's renderer internals have no types
const checkRendererInternals = (cy: any) => {
  const { data, beforeRenderCallbacks } = cy.renderer()
  const required: Array<[string, unknown]> = [
    ['lyrTxrCache.getLayers', data.lyrTxrCache?.getLayers],
    ['beforeRenderCallbacks', beforeRenderCallbacks?.forEach]
  ]
  for (const name of ['eleTxrCache', 'lblTxrCache', 'slbTxrCache', 'tlbTxrCache']) {
    for (const method of ['onDequeue', 'offDequeue', 'getElementQueue']) {
      required.push([`${name}.${method}`, data[name]?.[method]])
    }
  }
  const missing = required.filter(([, value]) => typeof value !== 'function').map(([name]) => name)
  if (missing.length > 0) {
    throw new Error(
      `the cytoscape renderer has no ${missing.join(', ')}: update the test harness in settle.ts`
    )
  }
}

/** When an element has no texture at the right resolution, cytoscape can draw it from a texture at
 *  another resolution and queue the right one. It makes the queued textures in later animation
 *  frames. After it makes the texture of an element in view, a debounce timer of 100 ms requests a
 *  redraw (`deqRedrawThreshold`).
 *
 *  Timers run in the order of their deadlines. So when this longer timer ends, that debounce timer
 *  has ended too, however late both of them are. */
const QUIET_PERIOD_MS = 120
/** How many periods `settle` waits. A diagram that never settles then fails with the reason. */
const MAX_PERIODS = 500

const nextFrame = () => new Promise((resolve) => requestAnimationFrame(resolve))

/** Wait long enough for each redraw that is already on its way to reach the canvas. */
export const quietPeriod = async () => {
  await new Promise((resolve) => setTimeout(resolve, QUIET_PERIOD_MS))
  // Cytoscape requests its frame callback during the previous frame, so its callback runs before
  // this one. A draw thus emits `render` before this frame callback runs.
  await nextFrame()
}

/** The texture caches of the canvas renderer of `cy`: one each for the body, the label, the source
 *  label and the target label of an element. These are renderer internals of cytoscape 3.35. */
// biome-ignore lint/suspicious/noExplicitAny: cytoscape's renderer internals have no types
const textureCaches = (cy: any): any[] => {
  const { eleTxrCache, lblTxrCache, slbTxrCache, tlbTxrCache } = cy.renderer().data
  return [eleTxrCache, lblTxrCache, slbTxrCache, tlbTxrCache]
}

/** Make queued textures, as cytoscape does before each frame, but only if the frame has time left
 *  over. On a busy machine no frame has time left, so this counts the time from now. */
// biome-ignore lint/suspicious/noExplicitAny: cytoscape's renderer internals have no types
const makeQueuedTextures = (cy: any) => {
  for (const { fn } of cy.renderer().beforeRenderCallbacks) {
    fn(false, performance.now())
  }
}

interface Box {
  x1: number
  y1: number
  x2: number
  y2: number
}
const boxesIntersect = (a: Box, b: Box) =>
  a.x1 <= b.x2 && b.x1 <= a.x2 && a.y1 <= b.y2 && b.y1 <= a.y2

/** Wait until the diagram has reacted to the test and cytoscape has drawn the result with its final
 *  textures: until a `quietPeriod` passes in which cytoscape draws nothing, and at its end no layout
 *  runs, no texture is queued, no background image loads and no redraw is on its way.
 *
 *  Throws after `maxPeriods`, for example when a test leaves an animation running. */
export const settle = async (maxPeriods = MAX_PERIODS) => {
  if (!mounted) {
    throw new Error('settle: no diagram is mounted')
  }
  const { cy, isMessageShown } = mounted
  const caches = textureCaches(cy)
  let hasDrawn = false
  let isRedrawPending = false
  const onRender = () => {
    hasDrawn = true
    isRedrawPending = false
  }
  // Cytoscape requests a redraw after it makes the texture of an element in view. This check copies
  // its `shouldRedraw`.
  // biome-ignore lint/suspicious/noExplicitAny: cytoscape's renderer internals have no types
  const onDequeue = (requests: Array<{ eles: any[] }>) => {
    const view = cy.extent()
    if (
      requests.some((request) =>
        request.eles.some((ele) => boxesIntersect(ele.boundingBox(), view))
      )
    ) {
      isRedrawPending = true
    }
  }
  cy.on('render', onRender)
  for (const cache of caches) {
    cache.onDequeue(onDequeue)
  }
  try {
    let activity: Record<string, boolean> = {}
    for (let period = 0; period < maxPeriods; period++) {
      hasDrawn = false
      await quietPeriod()
      activity = {
        hasDrawn,
        isRedrawPending,
        isLayoutRunning: isMessageShown(),
        isTextureQueued: caches.some((cache) => cache.getElementQueue().size() > 0),
        // Cytoscape redraws an element when its background image, such as a chip, has loaded.
        isImageLoading: cy.elements(':backgrounding').nonempty()
      }
      if (!Object.values(activity).includes(true)) {
        return
      }
      if (activity.isTextureQueued) {
        makeQueuedTextures(cy)
      }
    }
    throw new Error(
      `settle: cytoscape did not settle in ${maxPeriods} periods: ${JSON.stringify(activity)}`
    )
  } finally {
    cy.off('render', onRender)
    for (const cache of caches) {
      cache.offDequeue(onDequeue)
    }
  }
}
