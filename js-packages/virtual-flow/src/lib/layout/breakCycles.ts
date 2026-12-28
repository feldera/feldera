import type { LayoutEdgeInput } from '../types.js'

export interface AcyclicEdge {
  edge: LayoutEdgeInput
  /** True if the edge points from `edge.target` to `edge.source` in the acyclic graph. */
  reversed: boolean
}

/**
 * Remove self loops and duplicate (source, target) pairs, then reverse the back edges
 * found by an iterative DFS in node order. Edges with unknown endpoints are dropped.
 */
export function breakCycles(nodeIds: string[], edges: LayoutEdgeInput[]): AcyclicEdge[] {
  const index = new Map<string, number>()
  nodeIds.forEach((id, i) => index.set(id, i))

  const seen = new Set<string>()
  const kept: LayoutEdgeInput[] = []
  for (const e of edges) {
    if (e.source === e.target || !index.has(e.source) || !index.has(e.target)) continue
    const key = e.source + '\u0000' + e.target
    if (seen.has(key)) continue
    seen.add(key)
    kept.push(e)
  }

  const out: number[][] = nodeIds.map(() => [])
  kept.forEach((e, i) => out[index.get(e.source)!].push(i))

  // 0 = unvisited, 1 = on the DFS stack, 2 = done
  const state = new Uint8Array(nodeIds.length)
  const reversed = new Uint8Array(kept.length)
  const nodeStack: number[] = []
  const posStack: number[] = []
  for (let root = 0; root < nodeIds.length; root++) {
    if (state[root]) continue
    state[root] = 1
    nodeStack.push(root)
    posStack.push(0)
    while (nodeStack.length) {
      const n = nodeStack[nodeStack.length - 1]
      const pos = posStack[posStack.length - 1]
      if (pos >= out[n].length) {
        state[n] = 2
        nodeStack.pop()
        posStack.pop()
        continue
      }
      posStack[posStack.length - 1]++
      const ei = out[n][pos]
      const t = index.get(kept[ei].target)!
      if (state[t] === 1) reversed[ei] = 1
      else if (state[t] === 0) {
        state[t] = 1
        nodeStack.push(t)
        posStack.push(0)
      }
    }
  }
  return kept.map((edge, i) => ({ edge, reversed: reversed[i] === 1 }))
}
