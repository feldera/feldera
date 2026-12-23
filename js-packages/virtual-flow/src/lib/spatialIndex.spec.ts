import { describe, expect, it } from 'vitest'
import { createRandom, SEEDS } from '../test/random.js'
import { createLayoutIndex } from './spatialIndex.js'
import type { GraphLayout, LayoutNode, Rect } from './types.js'

const layoutOf = (nodes: LayoutNode[]): GraphLayout => ({ nodes, edges: [], bounds: { x: 0, y: 0, width: 0, height: 0 } })
const sorted = (indices: number[]) => [...indices].sort((a, b) => a - b)

/** Closed rectangles: touching sides count as an intersection. */
const touches = (n: LayoutNode, r: Rect) =>
  n.x <= r.x + r.width && r.x <= n.x + n.width && n.y <= r.y + r.height && r.y <= n.y + n.height

describe('createLayoutIndex', () => {
  it('finds nothing in an empty layout', () => {
    expect(createLayoutIndex(layoutOf([])).queryNodes({ x: -1e9, y: -1e9, width: 2e9, height: 2e9 })).toEqual([])
  })

  it('finds a node that only touches the query rectangle', () => {
    const index = createLayoutIndex(layoutOf([{ id: 'a', x: 10, y: 10, width: 10, height: 10 }]))
    expect(index.queryNodes({ x: 20, y: 20, width: 5, height: 5 })).toEqual([0])
    expect(index.queryNodes({ x: 20.001, y: 20, width: 5, height: 5 })).toEqual([])
  })

  it('finds a node with a query of zero size', () => {
    const index = createLayoutIndex(layoutOf([{ id: 'a', x: 0, y: 0, width: 10, height: 10 }]))
    expect(index.queryNodes({ x: 5, y: 5, width: 0, height: 0 })).toEqual([0])
  })

  it('finds a node of zero size', () => {
    const index = createLayoutIndex(layoutOf([{ id: 'a', x: 5, y: 5, width: 0, height: 0 }]))
    expect(index.queryNodes({ x: 0, y: 0, width: 10, height: 10 })).toEqual([0])
  })

  it.each(SEEDS)('gives the same nodes as a full scan, seed %i', (seed) => {
    const random = createRandom(seed)
    const nodes = Array.from({ length: random.int(1, 300) }, (_, i) => ({
      id: 'n' + i,
      x: random.int(-1000, 1000),
      y: random.int(-1000, 1000),
      width: random.int(0, 200),
      height: random.int(0, 200)
    }))
    const index = createLayoutIndex(layoutOf(nodes))
    for (let query = 0; query < 20; query++) {
      const rect = { x: random.int(-1200, 1200), y: random.int(-1200, 1200), width: random.int(0, 800), height: random.int(0, 800) }
      const expected = nodes.flatMap((n, i) => (touches(n, rect) ? [i] : []))
      expect(sorted(index.queryNodes(rect)), JSON.stringify(rect)).toEqual(expected)
    }
  })
})
