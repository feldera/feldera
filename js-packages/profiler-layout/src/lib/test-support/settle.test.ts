// `settle` has to return only after cytoscape has drawn its final picture, also on a busy machine.
// These tests simulate a busy machine with animation frames that come late, in the order a browser
// runs them.

import { describe, expect, it } from 'vitest'
import { CIRCUIT_REGION, mountDiagram } from './mountDiagram.js'
import { quietPeriod, settle } from './settle.js'

/** All pixels of the canvases of `cy`, as one string to compare. */
// biome-ignore lint/suspicious/noExplicitAny: the cytoscape instance the harness hands back
const canvasPixels = (cy: any): string =>
  Array.from(cy.container().querySelectorAll('canvas') as NodeListOf<HTMLCanvasElement>)
    .map((canvas) => canvas.toDataURL())
    .join()

/** Skip a random 0 to `maxSkipped` animation frames before each frame that the page gets, and return
 *  a function that restores the real frames. All callbacks of one frame run together, in the order
 *  of their requests. */
const skipFrames = (maxSkipped: number) => {
  const realRequest = window.requestAnimationFrame
  let queued: FrameRequestCallback[] = []
  const runAfter = (skipped: number) =>
    realRequest((time) => {
      if (skipped > 0) {
        runAfter(skipped - 1)
        return
      }
      const frame = queued
      queued = []
      for (const queuedCallback of frame) {
        queuedCallback(time)
      }
    })
  window.requestAnimationFrame = (callback) => {
    queued.push(callback)
    if (queued.length === 1) {
      runAfter(Math.floor(Math.random() * (maxSkipped + 1)))
    }
    return 0
  }
  return () => {
    window.requestAnimationFrame = realRequest
  }
}

/** Call `action` in each animation frame, and return a function that stops this. */
const onEachFrame = (action: () => void) => {
  let request = 0
  const run = () => {
    action()
    request = requestAnimationFrame(run)
  }
  run()
  return () => cancelAnimationFrame(request)
}

/** Call the listeners that cytoscape calls after it makes the texture of `ele`. */
// biome-ignore lint/suspicious/noExplicitAny: cytoscape's renderer internals have no types
const reportTextureMade = (cy: any, ele: any) => {
  for (const listener of cy.renderer().data.eleTxrCache.onDequeues) {
    listener([{ eles: [ele] }])
  }
}

/** Whether `settling` still waits after periods in which a diagram without activity settles. */
const isStillWaiting = async (settling: Promise<void>) => {
  let hasSettled = false
  settling.then(() => (hasSettled = true))
  for (let period = 0; period < 3; period++) {
    await quietPeriod()
  }
  return !hasSettled
}

describe('settle', () => {
  it('returns after the last draw, also when animation frames come late', async () => {
    const { cy, cleanup } = await mountDiagram('light')
    const restoreFrames = skipFrames(24)
    try {
      let lateDraws = 0
      cy.on('render', () => lateDraws++)
      // Each zoom level needs new textures, which cytoscape refines over several frames.
      for (const zoom of [3, 1.5, 4]) {
        cy.zoom(zoom)
        await settle()
        lateDraws = 0
        for (let period = 0; period < 3; period++) {
          await quietPeriod()
        }
        expect(lateDraws, `draws after settle at zoom ${zoom}`).toBe(0)
      }
    } finally {
      restoreFrames()
      cleanup()
    }
  })

  it('returns with the picture that the next draw paints', async () => {
    // Hovering a chip changes the image of its node. Cytoscape then makes new textures for the node
    // in later frames, and the redraw with these textures can come after any fixed wait.
    const { cy, pointer, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    const restoreFrames = skipFrames(24)
    try {
      const region = cy.$id('region')
      cy.center(region)
      await settle()
      const { x, y } = region.renderedPosition()
      const corner = {
        x: x + region.renderedOuterWidth() / 2 - 6 * cy.zoom(),
        y: y - region.renderedOuterHeight() / 2 + 10 * cy.zoom()
      }
      for (const point of [corner, { x: 5, y: 5 }, corner, { x: 5, y: 5 }]) {
        pointer('mousemove', point.x, point.y)
        await settle()
        const settled = canvasPixels(cy)
        cy.forceRender()
        await settle()
        expect(
          canvasPixels(cy) === settled,
          `pixels after a redraw at ${point.x}, ${point.y}`
        ).toBe(true)
      }
    } finally {
      restoreFrames()
      cleanup()
    }
  })

  it('waits for the redraw after a texture is made for an element in view', async () => {
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    try {
      cy.center(cy.$id('region'))
      await settle()
      // `settle` adds its listeners before its first await.
      const settling = settle()
      reportTextureMade(cy, cy.$id('region'))
      expect(await isStillWaiting(settling)).toBe(true)
      cy.forceRender()
      await settling
    } finally {
      cleanup()
    }
  })

  it('does not wait for a redraw after a texture is made for an element out of view', async () => {
    // Cytoscape does not redraw for such a texture, so a wait for that redraw never ends.
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    try {
      cy.pan({ x: -100_000, y: -100_000 })
      await settle()
      const settling = settle()
      reportTextureMade(cy, cy.$id('region'))
      expect(await isStillWaiting(settling)).toBe(false)
    } finally {
      cleanup()
    }
  })

  it('throws while cytoscape keeps drawing', async () => {
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    const stopRedraws = onEachFrame(() => cy.forceRender())
    try {
      await expect(settle(5)).rejects.toThrow(/did not settle in 5 periods: {"hasDrawn":true/)
    } finally {
      stopRedraws()
      cleanup()
    }
  })

  it('throws while a requested redraw does not come', async () => {
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    try {
      cy.center(cy.$id('region'))
      await settle()
      const settling = settle(5)
      reportTextureMade(cy, cy.$id('region'))
      await expect(settling).rejects.toThrow(/"isRedrawPending":true/)
    } finally {
      cleanup()
    }
  })

  it('waits while textures are queued', async () => {
    // On a busy machine, cytoscape can leave textures in the queue for many seconds.
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    // The queue reports a texture, and cytoscape makes no texture from the queue.
    const cache = cy.renderer().data.eleTxrCache
    const queue = cache.getElementQueue()
    queue.size = () => 1
    cache.dequeue = () => []
    try {
      const settling = settle()
      expect(await isStillWaiting(settling)).toBe(true)
      delete queue.size
      delete cache.dequeue
      await settling
    } finally {
      cleanup()
    }
  })

  it('waits while a background image loads', async () => {
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    try {
      cy.center(cy.$id('region'))
      await settle()
      const { imageCache } = cy.renderer()
      const images: HTMLImageElement[] = Object.values<{ image: HTMLImageElement }>(imageCache).map(
        ({ image }) => image
      )
      expect(images.length).toBeGreaterThan(0)
      for (const image of images) {
        Object.defineProperty(image, 'complete', { value: false, configurable: true })
      }
      // Another resolution needs a new texture of the node, which cytoscape draws without the image.
      cy.zoom(cy.zoom() * 4)
      cy.center(cy.$id('region'))
      const settling = settle()
      expect(await isStillWaiting(settling)).toBe(true)
      for (const image of images) {
        Reflect.deleteProperty(image, 'complete')
        image.dispatchEvent(new Event('load'))
      }
      await settling
    } finally {
      cleanup()
    }
  })
})
