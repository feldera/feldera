import { describe, expect, it } from 'vitest'
import { createRandom, SEEDS } from '../../test/random.js'
import type { LayoutEdgeInput } from '../types.js'
import { breakCycles, type AcyclicEdge } from './breakCycles.js'

const edgesOf = (pairs: [string, string][]): LayoutEdgeInput[] =>
  pairs.map(([source, target], i) => ({ id: 'e' + i, source, target }))

/** (from, to) of each edge in the acyclic direction. */
const directed = (result: AcyclicEdge[]) =>
  result.map(({ edge, reversed }) => (reversed ? [edge.target, edge.source] : [edge.source, edge.target]))

/** True if the directed graph has no cycle (Kahn's algorithm removes every node). */
function isAcyclic(nodeIds: string[], arcs: string[][]): boolean {
  const indegree = new Map(nodeIds.map((id) => [id, 0]))
  for (const [, to] of arcs) indegree.set(to, indegree.get(to)! + 1)
  const queue = nodeIds.filter((id) => indegree.get(id) === 0)
  let removed = 0
  while (queue.length) {
    const id = queue.pop()!
    removed++
    for (const [from, to] of arcs) {
      if (from !== id) continue
      indegree.set(to, indegree.get(to)! - 1)
      if (indegree.get(to) === 0) queue.push(to)
    }
  }
  return removed === nodeIds.length
}

describe('breakCycles', () => {
  it('returns nothing for no nodes or no edges', () => {
    expect(breakCycles([], [])).toEqual([])
    expect(breakCycles(['a', 'b'], [])).toEqual([])
  })

  it('keeps an acyclic graph as it is', () => {
    const edges = edgesOf([['a', 'b'], ['b', 'c'], ['a', 'c']])
    expect(breakCycles(['a', 'b', 'c'], edges)).toEqual(edges.map((edge) => ({ edge, reversed: false })))
  })

  it('drops self loops', () => {
    const result = breakCycles(['a', 'b'], edgesOf([['a', 'a'], ['a', 'b']]))
    expect(result.map(({ edge }) => edge.id)).toEqual(['e1'])
  })

  it('drops edges with an unknown source or target', () => {
    const result = breakCycles(['a', 'b'], edgesOf([['a', 'x'], ['x', 'b'], ['a', 'b']]))
    expect(result.map(({ edge }) => edge.id)).toEqual(['e2'])
  })

  it('keeps only the first edge of each (source, target) pair', () => {
    const result = breakCycles(['a', 'b'], edgesOf([['a', 'b'], ['a', 'b'], ['b', 'a']]))
    expect(result.map(({ edge }) => edge.id)).toEqual(['e0', 'e2'])
  })

  it('reverses the edge that closes a two-node cycle', () => {
    const result = breakCycles(['a', 'b'], edgesOf([['a', 'b'], ['b', 'a']]))
    expect(result.map(({ reversed }) => reversed)).toEqual([false, true])
  })

  it('reverses one edge of a long cycle, found from the first node', () => {
    const ids = Array.from({ length: 10 }, (_, i) => 'n' + i)
    const pairs = ids.map((id, i): [string, string] => [id, ids[(i + 1) % ids.length]])
    const result = breakCycles(ids, edgesOf(pairs))
    expect(result.filter(({ reversed }) => reversed).map(({ edge }) => edge.id)).toEqual(['e9'])
  })

  it('reverses one edge in each of two disconnected cycles', () => {
    const result = breakCycles(['a', 'b', 'c', 'd'], edgesOf([['a', 'b'], ['b', 'a'], ['c', 'd'], ['d', 'c']]))
    expect(result.filter(({ reversed }) => reversed).map(({ edge }) => edge.id)).toEqual(['e1', 'e3'])
  })

  it('handles a path longer than the call stack allows for recursion', () => {
    const ids = Array.from({ length: 200_000 }, (_, i) => 'n' + i)
    const pairs = ids.slice(1).map((id, i): [string, string] => [ids[i], id])
    pairs.push([ids[ids.length - 1], ids[0]])
    const result = breakCycles(ids, edgesOf(pairs))
    expect(result.filter(({ reversed }) => reversed)).toHaveLength(1)
  })

  it.each(SEEDS)('gives an acyclic graph for random graph %i', (seed) => {
    const random = createRandom(seed)
    const nodeIds = Array.from({ length: random.int(1, 30) }, (_, i) => 'n' + i)
    const pairs = Array.from({ length: random.int(0, 80) }, (): [string, string] => [
      nodeIds[random.int(0, nodeIds.length - 1)],
      // Sometimes an unknown node.
      random.next() < 0.05 ? 'unknown' : nodeIds[random.int(0, nodeIds.length - 1)]
    ])
    const result = breakCycles(nodeIds, edgesOf(pairs))

    expect(isAcyclic(nodeIds, directed(result))).toBe(true)
    // Exactly the distinct non-loop pairs with known ends stay, in input order.
    const expected = [...new Set(pairs.filter(([s, t]) => s !== t && t !== 'unknown').map((p) => p.join('>')))]
    expect(result.map(({ edge }) => edge.source + '>' + edge.target)).toEqual(expected)
  })
})
