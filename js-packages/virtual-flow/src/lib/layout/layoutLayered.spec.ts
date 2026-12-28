import { describe, expect, it, vi } from 'vitest'
import { createRandom, SEEDS } from '../../test/random.js'
import type { GraphLayout, LayoutEdgeInput, LayoutNode, LayoutNodeInput } from '../types.js'
import { layoutLayered } from './layoutLayered.js'

describe('layoutLayered', () => {
  const nodes = ['a', 'b', 'c', 'd', 'e', 'f'].map((id, i) => ({ id, width: 160, height: 50 + i * 10 }))
  const pairs = [
    ['a', 'b'],
    ['b', 'c'],
    ['c', 'a'], // closes a cycle
    ['c', 'd'],
    ['d', 'd'], // self loop
    ['a', 'd'],
    ['d', 'e']
  ]
  const edges = pairs.map(([source, target], i) => ({ id: 'e' + i, source, target }))
  const res = layoutLayered({ nodes, edges }) // f is isolated

  it('places every node without overlap', () => {
    expect(res.nodes.map((n) => n.id).sort()).toEqual(['a', 'b', 'c', 'd', 'e', 'f'])
    for (const p of res.nodes)
      for (const q of res.nodes) {
        if (p === q) continue
        const overlap = p.x < q.x + q.width && q.x < p.x + p.width && p.y < q.y + q.height && q.y < p.y + p.height
        expect(overlap).toBe(false)
      }
  })

  it('connects the right sides to the left sides and flags the back edge', () => {
    const by = new Map(res.nodes.map((n) => [n.id, n]))
    expect(res.edges.find((e) => e.source === 'd' && e.target === 'd')).toBeUndefined()
    expect(res.edges).toHaveLength(6)
    for (const e of res.edges) {
      const s = by.get(e.source)!
      const t = by.get(e.target)!
      expect(e.points.slice(0, 2)).toEqual([s.x + s.width, s.y + s.height / 2])
      expect(e.points.slice(-2)).toEqual([t.x, t.y + t.height / 2])
    }
    expect(res.edges.filter((e) => e.isBackEdge).map((e) => e.id)).toEqual(['e2'])
  })
})

const node = (id: string, width = 100, height = 40): LayoutNodeInput => ({ id, width, height })
const edgesOf = (pairs: [string, string][]): LayoutEdgeInput[] =>
  pairs.map(([source, target], i) => ({ id: 'e' + i, source, target }))
const byId = (layout: GraphLayout) => new Map(layout.nodes.map((n) => [n.id, n]))
const centerY = (n: LayoutNode) => n.y + n.height / 2

/** Nodes grouped by their x center. A layer centers its nodes, so one layer has one x center. */
function layersOf(layout: GraphLayout): LayoutNode[][] {
  const layers = new Map<number, LayoutNode[]>()
  for (const n of layout.nodes) {
    const key = Math.round((n.x + n.width / 2) * 1000)
    layers.set(key, [...(layers.get(key) ?? []), n])
  }
  return [...layers.entries()].sort(([a], [b]) => a - b).map(([, nodes]) => nodes)
}

describe('layoutLayered: limits', () => {
  it('gives empty bounds for an empty graph', () => {
    expect(layoutLayered({ nodes: [], edges: [] })).toEqual({
      nodes: [],
      edges: [],
      bounds: { x: 0, y: 0, width: 0, height: 0 }
    })
  })

  it('drops all edges of an empty graph', () => {
    expect(layoutLayered({ nodes: [], edges: edgesOf([['a', 'b']]) }).edges).toEqual([])
  })

  it('puts one node at the origin, with bounds equal to the node', () => {
    const res = layoutLayered({ nodes: [node('a', 160, 50)], edges: [] })
    expect(res.nodes).toEqual([{ id: 'a', x: 0, y: 0, width: 160, height: 50 }])
    expect(res.bounds).toEqual({ x: 0, y: 0, width: 160, height: 50 })
  })

  it('drops self loops, duplicate edges and edges to unknown nodes', () => {
    const res = layoutLayered({
      nodes: [node('a'), node('b')],
      edges: edgesOf([['a', 'a'], ['a', 'b'], ['a', 'b'], ['a', 'x']])
    })
    expect(res.edges.map((e) => e.id)).toEqual(['e1'])
  })

  it('keeps the edge direction of a back edge, and marks it', () => {
    const res = layoutLayered({ nodes: [node('a'), node('b')], edges: edgesOf([['a', 'b'], ['b', 'a']]) })
    const back = res.edges.find((e) => e.isBackEdge)!
    expect([back.source, back.target]).toEqual(['b', 'a'])
    const { a, b } = Object.fromEntries(byId(res))
    // From the right side of the source to the left side of the target, so the curve goes back.
    expect(back.points).toEqual([b.x + b.width, centerY(b), a.x, centerY(a)])
    expect(back.points[2]).toBeLessThan(back.points[0])
  })

  it('places nodes of zero size', () => {
    const res = layoutLayered({ nodes: [node('a', 0, 0), node('b', 0, 0)], edges: edgesOf([['a', 'b']]) })
    const { a, b } = Object.fromEntries(byId(res))
    expect(b.x - a.x).toBe(120)
    expect(res.bounds).toEqual({ x: 0, y: 0, width: 120, height: 0 })
  })

  it('uses the nodeGap and layerGap options', () => {
    const res = layoutLayered({
      nodes: [node('a'), node('b'), node('c')],
      edges: edgesOf([['a', 'b'], ['a', 'c']]),
      options: { nodeGap: 7, layerGap: 300 }
    })
    const { a, b, c } = Object.fromEntries(byId(res))
    expect(b.x - (a.x + a.width)).toBe(300)
    const [upper, lower] = [b, c].sort((p, q) => p.y - q.y)
    expect(lower.y - (upper.y + upper.height)).toBeCloseTo(7, 9)
  })

  it('centers the nodes of a layer on the widest node', () => {
    const res = layoutLayered({
      nodes: [node('a'), node('wide', 300), node('narrow', 100)],
      edges: edgesOf([['a', 'wide'], ['a', 'narrow']])
    })
    const { wide, narrow } = Object.fromEntries(byId(res))
    expect(narrow.x + narrow.width / 2).toBe(wide.x + wide.width / 2)
  })

  it('aligns a chain of nodes of equal height on one line', () => {
    const res = layoutLayered({ nodes: ['a', 'b', 'c', 'd'].map((id) => node(id)), edges: edgesOf([['a', 'b'], ['b', 'c'], ['c', 'd']]) })
    expect(new Set(res.nodes.map((n) => n.y))).toEqual(new Set([res.nodes[0].y]))
  })

  it('places a node level with its only parent, not with the other nodes of the parent layer', () => {
    const res = layoutLayered({ nodes: [node('a'), node('b'), node('c')], edges: edgesOf([['b', 'c']]) })
    const { a, b, c } = Object.fromEntries(byId(res))
    expect(c.y).toBeCloseTo(b.y, 9)
    expect(Math.abs(b.y - a.y)).toBe(64)
  })

  it('keeps a node with no children where the down pass put it', () => {
    // Layers: [a], [b, d], [c]. d has no children, so the up pass leaves it in place, and a stays centered on b and d.
    const res = layoutLayered({ nodes: ['a', 'b', 'c', 'd'].map((id) => node(id)), edges: edgesOf([['a', 'b'], ['b', 'c'], ['a', 'd']]) })
    const { a, b, c, d } = Object.fromEntries(byId(res))
    expect([a.y, b.y, c.y, d.y]).toEqual([0, -32, -32, 32])
  })

  it('centers a parent between its two children', () => {
    const res = layoutLayered({ nodes: [node('p'), node('c1'), node('c2')], edges: edgesOf([['p', 'c1'], ['p', 'c2']]) })
    const { p, c1, c2 } = Object.fromEntries(byId(res))
    expect(centerY(p)).toBeCloseTo((centerY(c1) + centerY(c2)) / 2, 9)
  })

  it('orders a layer to remove a crossing', () => {
    // Without ordering, a1 -> b2 and a2 -> b1 cross.
    const res = layoutLayered({
      nodes: [node('a1'), node('a2'), node('b1'), node('b2')],
      edges: edgesOf([['a1', 'b2'], ['a2', 'b1']])
    })
    const { a1, a2, b1, b2 } = Object.fromEntries(byId(res))
    expect(Math.sign(a1.y - a2.y)).toBe(Math.sign(b2.y - b1.y))
  })

  it('puts a node in the layer after its longest path from a root', () => {
    // a -> b -> c, and a -> c: c is in layer 2, not 1.
    const res = layoutLayered({ nodes: [node('a'), node('b'), node('c')], edges: edgesOf([['a', 'b'], ['b', 'c'], ['a', 'c']]) })
    const { a, c } = Object.fromEntries(byId(res))
    expect(c.x - a.x).toBe(2 * (100 + 120))
  })

  it('lays out a very wide layer without a stack overflow', () => {
    const count = 200_000
    const nodes = [node('root'), ...Array.from({ length: count }, (_, i) => node('n' + i))]
    const edges = nodes.slice(1).map((n, i) => ({ id: 'e' + i, source: 'root', target: n.id }))
    const res = layoutLayered({ nodes, edges })
    expect(res.bounds.height).toBe(count * 40 + (count - 1) * 24)
    expect(res.nodes.every((n) => Number.isFinite(n.x) && Number.isFinite(n.y))).toBe(true)
  })

  it('lays out a very deep chain without a stack overflow', () => {
    const count = 100_000
    const nodes = Array.from({ length: count }, (_, i) => node('n' + i))
    const edges = nodes.slice(1).map((n, i) => ({ id: 'e' + i, source: nodes[i].id, target: n.id }))
    const res = layoutLayered({ nodes, edges })
    expect(res.bounds.width).toBe(count * 100 + (count - 1) * 120)
  })
})

describe('layoutLayered: properties of random graphs', () => {
  function randomInput(seed: number) {
    const random = createRandom(seed)
    const nodes = Array.from({ length: random.int(1, 40) }, (_, i) =>
      node('n' + i, random.int(0, 300), random.int(0, 120))
    )
    const pairs = Array.from({ length: random.int(0, 100) }, (): [string, string] => [
      nodes[random.int(0, nodes.length - 1)].id,
      nodes[random.int(0, nodes.length - 1)].id
    ])
    return { nodes, edges: edgesOf(pairs), options: { nodeGap: random.int(0, 50), layerGap: random.int(1, 200) } }
  }

  it.each(SEEDS)('keeps the node gap between the nodes of a layer, seed %i', (seed) => {
    const input = randomInput(seed)
    const res = layoutLayered(input)
    expect(res.nodes.map((n) => n.id)).toEqual(input.nodes.map((n) => n.id))
    for (const layer of layersOf(res)) {
      const sorted = [...layer].sort((p, q) => p.y - q.y)
      for (let i = 1; i < sorted.length; i++) {
        const gap = sorted[i].y - (sorted[i - 1].y + sorted[i - 1].height)
        expect(gap, `gap between ${sorted[i - 1].id} and ${sorted[i].id}`).toBeGreaterThanOrEqual(input.options.nodeGap - 1e-6)
      }
    }
  })

  it.each(SEEDS)('draws each forward edge to a later layer and each back edge to an earlier one, seed %i', (seed) => {
    const input = randomInput(seed)
    const res = layoutLayered(input)
    const nodes = byId(res)
    const { layerGap } = input.options
    for (const e of res.edges) {
      const s = nodes.get(e.source)!
      const t = nodes.get(e.target)!
      if (e.isBackEdge) {
        expect(s.x - (t.x + t.width), `back edge ${e.id}`).toBeGreaterThanOrEqual(layerGap)
      } else {
        expect(t.x - (s.x + s.width), `edge ${e.id}`).toBeGreaterThanOrEqual(layerGap)
      }
      expect(e.points).toEqual([s.x + s.width, centerY(s), t.x, centerY(t)])
    }
  })

  it.each(SEEDS)('gives the bounds of all the nodes, seed %i', (seed) => {
    const res = layoutLayered(randomInput(seed))
    const left = Math.min(...res.nodes.map((n) => n.x))
    const top = Math.min(...res.nodes.map((n) => n.y))
    expect(res.bounds.x).toBe(left)
    expect(res.bounds.y).toBe(top)
    expect(res.bounds.x + res.bounds.width).toBeCloseTo(Math.max(...res.nodes.map((n) => n.x + n.width)), 6)
    expect(res.bounds.y + res.bounds.height).toBeCloseTo(Math.max(...res.nodes.map((n) => n.y + n.height)), 6)
  })
})

describe('layoutLayered: nodes with a bad size', () => {
  it.each([
    ['NaN width', { width: Number.NaN, height: 40 }],
    ['infinite height', { width: 100, height: Number.POSITIVE_INFINITY }],
    ['negative width', { width: -1, height: 40 }]
  ])('skips a node with a %s, drops its edges, and warns once', (_, size) => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    try {
      const layout = layoutLayered({
        nodes: [
          { id: 'a', width: 100, height: 40 },
          { id: 'bad', ...size },
          { id: 'c', width: 100, height: 40 }
        ],
        edges: [
          { id: 'a>bad', source: 'a', target: 'bad' },
          { id: 'bad>c', source: 'bad', target: 'c' },
          { id: 'a>c', source: 'a', target: 'c' }
        ]
      })
      expect(layout.nodes.map((node) => node.id)).toEqual(['a', 'c'])
      expect(layout.edges.map((edge) => edge.id)).toEqual(['a>c'])
      for (const node of layout.nodes) {
        expect(Number.isFinite(node.x) && Number.isFinite(node.y), node.id).toBe(true)
      }
      expect(warn).toHaveBeenCalledTimes(1)
      expect(warn.mock.calls[0][1]).toEqual(['bad'])
    } finally {
      warn.mockRestore()
    }
  })

  it('does not warn for valid sizes, also zero', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    try {
      layoutLayered({ nodes: [{ id: 'a', width: 0, height: 0 }], edges: [] })
      expect(warn).not.toHaveBeenCalled()
    } finally {
      warn.mockRestore()
    }
  })
})
