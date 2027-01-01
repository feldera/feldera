// Browser tests for the frames that cytoscape draws while a layout runs. The diagram pauses the frames
// until the layout is finished (see `pauseFrames` in profiler-lib). `pauseFrames` depends on
// internals of the cytoscape renderer, so these tests fail if a cytoscape update breaks `pauseFrames`.

import { clearLayoutCache } from 'profiler-lib'
import { beforeEach, describe, expect, it } from 'vitest'
import { mountDiagram } from '../test-support/mountDiagram.js'
import { settle } from '../test-support/settle.js'

const simple = (id: string, label: string) => ({ Simple: { id, label } })

/** A region with a chain of 150 operators. ELK needs more than one animation frame to lay it out, so
 *  cytoscape has the time to draw a frame during the layout. */
const chainRegion = (id: string, prefix: string) => ({
  Cluster: {
    id,
    label: 'shard',
    nodes: Array.from({ length: 150 }, (_, i) => simple(`${prefix}${i}`, `operator ${i}`))
  }
})
const chainEdges = (prefix: string) =>
  Array.from({ length: 149 }, (_, i) => ({
    from_node: `${prefix}${i}`,
    to_node: `${prefix}${i + 1}`
  }))

const LARGE_REGION = {
  metrics: [],
  worker_profiles: [{ metadata: {} }],
  graph: {
    nodes: { id: 'n', label: 'circuit', nodes: [chainRegion('region', 'n')] },
    edges: chainEdges('n')
  }
}

/** Two regions like the one in `LARGE_REGION`. */
const TWO_LARGE_REGIONS = {
  metrics: [],
  worker_profiles: [{ metadata: {} }],
  graph: {
    nodes: {
      id: 'n',
      label: 'circuit',
      nodes: [chainRegion('region', 'n'), chainRegion('other', 'm')]
    },
    edges: [...chainEdges('n'), ...chainEdges('m')]
  }
}

// biome-ignore lint/suspicious/noExplicitAny: the harness returns an untyped cytoscape instance
type Cy = any

/** Expands the region and calls `during` after the graph changes and the layout starts. Resolves with
 *  the number of frames that cytoscape drew during the layout, when the layout is finished. The toggle
 *  changes the graph in a later task, after the progress message is on screen. That task adds the new
 *  nodes and starts the layout, so `during` runs in a microtask after the `add` event. */
const expandRegion = (cy: Cy, during: () => void = () => {}) =>
  new Promise<number>((resolve) => {
    let frames = 0
    const onRender = () => frames++
    cy.one('add', () => {
      cy.on('render', onRender)
      queueMicrotask(during)
    })
    cy.one('layoutstop', () => {
      cy.off('render', onRender)
      resolve(frames)
    })
    cy.$id('region').emit('dblclick')
  })

describe('a running layout', () => {
  // A cached layout is a preset layout that finishes at once, so each test starts without the layouts
  // of the tests before it.
  beforeEach(() => clearLayoutCache())

  it('draws no frame until the layout is finished, then draws the new layout', async () => {
    const { cy, nodeFill, cleanup } = await mountDiagram('light', LARGE_REGION)
    expect(await expandRegion(cy)).toBe(0)
    let frames = 0
    cy.on('render', () => frames++)
    await settle()
    expect(frames).toBeGreaterThan(0)
    expect(nodeFill('n0').a).toBe(1)
    cleanup()
  })

  it('draws no frame until the last of two overlapping layouts is finished', async () => {
    const { cy, nodeFill, cleanup } = await mountDiagram('light', TWO_LARGE_REGIONS)
    const frames = new Promise<number>((resolve) => {
      let count = 0
      const onRender = () => count++
      cy.one('add', () => {
        cy.on('render', onRender)
        // The second toggle starts its layout while the layout of the first toggle runs.
        cy.$id('other').emit('dblclick')
      })
      let layoutStops = 0
      cy.on('layoutstop', () => {
        layoutStops++
        if (layoutStops === 2) {
          cy.off('render', onRender)
          resolve(count)
        }
      })
    })
    cy.$id('region').emit('dblclick')
    expect(await frames).toBe(0)
    // The last layout starts the frames again.
    await settle()
    expect(nodeFill('n0').a).toBe(1)
    cleanup()
  })

  it('shows a theme change that happens during the layout', async () => {
    const { cy, diagram, nodeFill, cleanup } = await mountDiagram('light', LARGE_REGION)
    await expandRegion(cy, () => {
      document.documentElement.dataset.theme = 'dark'
      diagram.setTheme('dark')
    })
    await settle()
    // A node fill of the light theme is almost white, so a dark fill shows the dark theme.
    const { r, g, b, a } = nodeFill('n0')
    expect(a).toBe(1)
    expect(r + g + b).toBeLessThan(3 * 128)
    cleanup()
  })

  it('shows a resize that happens during the layout', async () => {
    // A resize clears the canvas, so only a new frame can show the node.
    const { cy, container, nodeFill, cleanup } = await mountDiagram('light', LARGE_REGION)
    const width = container.clientWidth
    await expandRegion(cy, () => {
      container.style.width = `${width / 2}px`
      cy.resize()
    })
    await settle()
    expect(cy.width()).toBe(Math.round(width / 2))
    cy.center(cy.$id('n0'))
    await settle()
    expect(nodeFill('n0').a).toBe(1)
    cleanup()
  })

  it('ends without an error when the diagram is unmounted during the layout', async () => {
    const { cy, unmount } = await mountDiagram('light', LARGE_REGION)
    const errors: string[] = []
    const onError = (event: ErrorEvent) => {
      errors.push(event.message)
      event.preventDefault()
    }
    window.addEventListener('error', onError)
    await new Promise<void>((resolve) => {
      expandRegion(cy, () => {
        unmount()
        resolve()
      })
    })
    // The page runs the same layout again. It starts later, so the abandoned one ends first.
    const next = await mountDiagram('light', LARGE_REGION)
    await next.toggle('region')
    next.cleanup()
    window.removeEventListener('error', onError)
    expect(errors).toEqual([])
  })
})
