// What the view does around a layout: where a profile opens, what a search moves to, and that neither
// expanding nor collapsing moves the ground under the user. These only mean anything on a mounted
// diagram - the viewport is a rendered thing, and the zoom levels involved are clamped by what fitting
// the graph on screen takes, which is why they run over a graph too tall to fit.

import { describe, expect, it } from 'vitest'
import { CIRCUIT_REGION, MANY, mountDiagram, WIDE_REGION } from '../test-support/mountDiagram.js'
import { settle } from '../test-support/settle.js'

/** Rendered height of a node's own box. All operators have the same height and font size, so the same
 *  height on screen means the same text size on screen. */
// biome-ignore lint/suspicious/noExplicitAny: the cytoscape instance the harness hands back
const height = (cy: any, id: string) => cy.$id(id).renderedHeight()

describe('the view', () => {
  it('opens on the first node of the profile, at the zoom a search moves to', async () => {
    const { cy, container, cleanup } = await mountDiagram('light', MANY, true)
    await settle()

    // Not fitted to the whole circuit: a large one is unreadable at the zoom that takes.
    const box = cy.elements().boundingBox()
    expect(box.h * cy.zoom()).toBeGreaterThan(container.clientHeight)
    // On the first node, which the DOWN layout puts at the top.
    const first = cy.$id('n0').renderedPosition()
    expect(first.x).toBeCloseTo(container.clientWidth / 2, -1)
    expect(first.y).toBeCloseTo(container.clientHeight / 2, -1)
    // And a node is a handful of pixels tall there, the same as after a search.
    const opened = height(cy, 'n0')
    expect(opened).toBeGreaterThan(5)
    expect(opened).toBeLessThan(10)
    cleanup()
  })

  it('moves to a searched node without zooming past that same height', async () => {
    const { cy, container, diagram, cleanup } = await mountDiagram('light', MANY, true)
    await settle()
    const opened = height(cy, 'n0')

    // From the opening view, where a node is already tall enough, only the pan moves.
    diagram.search('n40')
    await settle()
    expect(height(cy, 'n40')).toBeCloseTo(opened, 5)
    expect(cy.$id('n40').renderedPosition().y).toBeCloseTo(container.clientHeight / 2, -1)

    // And from further out, the node is brought back to that height rather than to a readable one.
    cy.zoom(cy.minZoom())
    await settle()
    expect(height(cy, 'n20')).toBeLessThan(opened)
    diagram.search('n20')
    await settle()
    expect(height(cy, 'n20')).toBeCloseTo(opened, 0)
    cleanup()
  })

  it('leaves the view where it is when a circuit region is expanded or collapsed', async () => {
    // Centering the view on the circuit region instead would move everything the user was looking at,
    // the node they clicked included.
    const { cy, toggle, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    await settle()
    const before = { pan: { ...cy.pan() }, zoom: cy.zoom() }

    await toggle('region')
    expect(cy.$id('region').isParent()).toBe(true)
    expect(cy.pan()).toEqual(before.pan)
    expect(cy.zoom()).toBe(before.zoom)

    await toggle('region')
    expect(cy.$id('region').isParent()).toBe(false)
    expect(cy.pan()).toEqual(before.pan)
    expect(cy.zoom()).toBe(before.zoom)
    cleanup()
  })

  it('pans to a toggled circuit region when the new layout leaves it off screen', async () => {
    // Leaving the view alone is only right while the node is still in it. A layout can move a circuit
    // region that grew or shrank clear off screen, and the user is then looking at somewhere else
    // entirely, with nothing to say where the node they clicked went.
    const { cy, container, toggle, cleanup } = await mountDiagram('light', CIRCUIT_REGION)
    await settle()
    const zoom = cy.zoom()

    // A couple of screens away, so no part of the region is anywhere near the view.
    cy.panBy({ x: -3 * container.clientWidth, y: -3 * container.clientHeight })
    expect(cy.$id('region').renderedPosition().x).toBeLessThan(0)

    await toggle('region')
    const after = cy.$id('region').renderedPosition()
    expect(after.x).toBeCloseTo(container.clientWidth / 2, -1)
    expect(after.y).toBeCloseTo(container.clientHeight / 2, -1)
    // The pan is all that moved: the zoom is the user's.
    expect(cy.zoom()).toBe(zoom)
    cleanup()
  })

  it('holds the last layout on screen while the next one is computed', async () => {
    // No other test in this file expands this region, so the layout cannot come from the layout cache.
    // A cached layout finishes before the next task, and the copy would go away before the test sees it.
    const { cy, container, cleanup } = await mountDiagram('light', WIDE_REGION)
    await settle()
    // Cytoscape's own canvases. The copy held over them is one more canvas alongside, so anything here
    // that is not one of these is the copy.
    const layers = Array.from(container.querySelectorAll('canvas'))
    const held = () => Array.from(container.querySelectorAll('canvas')).filter((c) => !layers.includes(c))
    expect(held()).toHaveLength(0)

    // The copy goes up when the graph changes, after the progress message of the toggle is painted.
    // The observer runs before the layout can finish, so the copy is still there when it sees it.
    const copy = await new Promise<HTMLCanvasElement>((resolve) => {
      const observer = new MutationObserver(() => {
        const copies = held()
        if (copies.length > 0) {
          observer.disconnect()
          resolve(copies[0]!)
        }
      })
      observer.observe(container, { childList: true, subtree: true })
      cy.$id('region').emit('dblclick')
    })
    expect(held()).toHaveLength(1)
    expect(copy.width).toBe(layers[0]!.width)
    expect(layers.every((c) => c.style.visibility === 'hidden')).toBe(true)

    // And it is the diagram, not an empty rectangle over it: the layers' pixels came across.
    const pixels = copy.getContext('2d')!.getImageData(0, 0, copy.width, copy.height).data
    expect(pixels.some((channel, i) => i % 4 === 3 && channel > 0)).toBe(true)

    await settle()
    await settle()
    // The copy comes down once the layout it was covering is on screen.
    expect(held()).toHaveLength(0)
    expect(layers.every((c) => c.style.visibility === '')).toBe(true)
    cleanup()
  })
})
