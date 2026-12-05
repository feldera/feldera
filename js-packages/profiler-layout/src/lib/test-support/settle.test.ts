// `settle` has to return only after cytoscape has drawn its final picture, also on a busy machine.
// These tests simulate a busy machine with animation frames that come late, in the order a browser
// runs them.

import { describe, expect, it } from 'vitest'
import { CIRCUIT_REGION, mountDiagram, settle } from './mountDiagram.js'

/** All pixels of the canvases of `cy`, as one string to compare. */
// biome-ignore lint/suspicious/noExplicitAny: the cytoscape instance the harness hands back
const canvasPixels = (cy: any): string =>
  Array.from(cy.container().querySelectorAll('canvas') as NodeListOf<HTMLCanvasElement>)
    .map((canvas) => canvas.toDataURL())
    .join()

/** Delay each animation frame by a random 0 to `maxDelayMs`, and return a function that restores
 *  the real frames. All callbacks of one frame run together, in the order of their requests. */
const delayFrames = (maxDelayMs: number) => {
  const realRequest = window.requestAnimationFrame
  let queued: FrameRequestCallback[] = []
  window.requestAnimationFrame = (callback) => {
    queued.push(callback)
    if (queued.length === 1) {
      setTimeout(
        () =>
          realRequest((time) => {
            const frame = queued
            queued = []
            for (const queuedCallback of frame) {
              queuedCallback(time)
            }
          }),
        Math.random() * maxDelayMs
      )
    }
    return 0
  }
  return () => {
    window.requestAnimationFrame = realRequest
  }
}

/** Call the listeners that cytoscape calls after it makes the texture of `ele`. */
// biome-ignore lint/suspicious/noExplicitAny: cytoscape's renderer internals have no types
const reportTextureMade = (cy: any, ele: any) => {
  for (const listener of cy.renderer().data.eleTxrCache.onDequeues) {
    listener([{ eles: [ele] }])
  }
}

/** 'settled' if `settling` resolves within `timeoutMs`, else 'pending'. */
const outcome = (settling: Promise<void>, timeoutMs: number) =>
  Promise.race([
    settling.then(() => 'settled'),
    new Promise((resolve) => setTimeout(() => resolve('pending'), timeoutMs))
  ])

describe('settle', () => {
  it('returns after the last draw, also when animation frames come late', async () => {
    const { cy, cleanup } = await mountDiagram('light')
    const restoreFrames = delayFrames(400)
    try {
      let lateDraws = 0
      cy.on('render', () => lateDraws++)
      // Each zoom level needs new textures, which cytoscape refines over several frames.
      for (const zoom of [3, 1.5, 4]) {
        cy.zoom(zoom)
        await settle()
        lateDraws = 0
        await new Promise((resolve) => setTimeout(resolve, 1000))
        expect(lateDraws, `draws after settle at zoom ${zoom}`).toBe(0)
      }
    } finally {
      restoreFrames()
      cleanup()
    }
  }, 30_000)

  it('returns with the picture that the next draw paints', async () => {
    // Hovering a chip changes the image of its node. Cytoscape then makes new textures for the node
    // in later frames, and the redraw with these textures can come after any fixed wait.
    const { cy, pointer, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    const restoreFrames = delayFrames(400)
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
        await new Promise((resolve) => setTimeout(resolve, 300))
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
  }, 60_000)

  it('waits for the redraw after a texture is made for an element in view', async () => {
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    try {
      cy.center(cy.$id('region'))
      await settle()
      // `settle` adds its listeners before its first await.
      const settling = settle()
      reportTextureMade(cy, cy.$id('region'))
      expect(await outcome(settling, 1500)).toBe('pending')
      cy.forceRender()
      expect(await outcome(settling, 5000)).toBe('settled')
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
      expect(await outcome(settling, 5000)).toBe('settled')
    } finally {
      cleanup()
    }
  })

  it('throws after its deadline while cytoscape keeps drawing', async () => {
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    const redraws = setInterval(() => cy.forceRender(), 10)
    try {
      await expect(settle(1_000)).rejects.toThrow(/did not settle in 1000 ms \(hasDrawn=true/)
    } finally {
      clearInterval(redraws)
      cleanup()
    }
  })

  it('throws after its deadline while a requested redraw does not come', async () => {
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    try {
      cy.center(cy.$id('region'))
      await settle()
      const settling = settle(1_000)
      // Reported again and again, so that no other draw ends the wait for the redraw.
      const reports = setInterval(() => reportTextureMade(cy, cy.$id('region')), 50)
      try {
        await expect(settling).rejects.toThrow(/isRedrawPending=true/)
      } finally {
        clearInterval(reports)
      }
    } finally {
      cleanup()
    }
  })

  it('keeps waiting past its deadline while textures are only queued', async () => {
    // On a busy machine, cytoscape can leave textures in the queue for many seconds.
    const { cy, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    // The queue reports a texture, and cytoscape makes no texture from the queue.
    const cache = cy.renderer().data.eleTxrCache
    const queue = cache.getElementQueue()
    const restoreQueue = () => {
      delete queue.size
      delete cache.dequeue
    }
    queue.size = () => 1
    cache.dequeue = () => []
    const emptyQueue = setTimeout(restoreQueue, 2_000)
    try {
      await settle(1_000)
    } finally {
      clearTimeout(emptyQueue)
      restoreQueue()
      cleanup()
    }
  })
})
