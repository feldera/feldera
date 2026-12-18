import { describe, expect, it } from 'vitest'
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
