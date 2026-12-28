import type { LineageGraph } from '../types'

export type Direction = 'up' | 'down'

/** Relation facts that every view of the explorer needs. Built once per graph. */
export interface LineageModel {
  graph: LineageGraph
  /** Tables, the ones with the most dependents first. */
  tables: number[]
  /** Output views, the ones with the most sources first. */
  outputs: number[]
  /** Intermediate views in flow order, from the sources to the outputs. */
  intermediates: number[]
  /** Indexed by relation: how many output views it feeds. */
  outputsFed: Int32Array
  /** Indexed by global column id: its relation. */
  columnRelation: Int32Array
  /** `from:to` of each pair that `isValueEdge` of the graph marks. */
  valuePairs: Set<string>
}

/** The direct neighbors of a relation, including the views that only count its rows. */
export const neighbors = (graph: LineageGraph, relation: number, direction: Direction) => {
  const csr = direction === 'up' ? graph.allRelationUp : graph.allRelationDown
  return csr.targets.subarray(csr.offsets[relation], csr.offsets[relation + 1])
}

/** The number of steps to each relation that `start` reaches, nearest first, without `start`. */
export const reach = (graph: LineageGraph, start: number, direction: Direction) => {
  const steps = new Map([[start, 0]])
  const queue = [start]
  for (const relation of queue) {
    for (const next of neighbors(graph, relation, direction)) {
      if (!steps.has(next)) {
        steps.set(next, steps.get(relation)! + 1)
        queue.push(next)
      }
    }
  }
  steps.delete(start)
  return steps
}

/** `relation` and everything up and down from it. */
export const connected = (graph: LineageGraph, relation: number): Set<number> =>
  new Set([
    relation,
    ...reach(graph, relation, 'up').keys(),
    ...reach(graph, relation, 'down').keys()
  ])

/** The longest distance of each relation from a source. A cycle does not add to the distance. */
export const flowDepth = (
  count: number,
  upstream: (node: number) => Iterable<number>
): Int32Array => {
  const UNSEEN = -1
  const OPEN = -2
  const depth = new Int32Array(count).fill(UNSEEN)
  // An explicit stack, because a long chain of views overflows the call stack.
  for (let root = 0; root < count; root++) {
    if (depth[root] !== UNSEEN) {
      continue
    }
    depth[root] = OPEN
    const stack = [{ node: root, rest: [...upstream(root)], best: 0 }]
    while (stack.length) {
      const top = stack[stack.length - 1]
      const next = top.rest.pop()
      if (next === undefined) {
        depth[top.node] = top.best
        stack.pop()
        const parent = stack.at(-1)
        if (parent) {
          parent.best = Math.max(parent.best, top.best + 1)
        }
      } else if (depth[next] === UNSEEN) {
        depth[next] = OPEN
        stack.push({ node: next, rest: [...upstream(next)], best: 0 })
      } else if (depth[next] !== OPEN) {
        top.best = Math.max(top.best, depth[next] + 1)
      }
    }
  }
  return depth
}

export const createModel = (graph: LineageGraph): LineageModel => {
  const relations = Array.from({ length: graph.relationCount }, (_, i) => i)
  const reached = new Int32Array(graph.relationCount)
  const outputsFed = new Int32Array(graph.relationCount)
  // One shared stamp array is much faster than a set per relation in a large program.
  const stamp = new Int32Array(graph.relationCount).fill(-1)
  for (const start of relations) {
    const direction = graph.kinds[start] === 'view' ? 'up' : 'down'
    if (graph.kinds[start] === 'local_view') {
      continue
    }
    const queue = [start]
    stamp[start] = start
    for (const relation of queue) {
      for (const next of neighbors(graph, relation, direction)) {
        if (stamp[next] !== start) {
          stamp[next] = start
          queue.push(next)
        }
      }
    }
    reached[start] = queue.length - 1
    if (direction === 'down') {
      outputsFed[start] = queue.filter((r) => graph.kinds[r] === 'view').length
    }
  }
  const mostConnected = (a: number, b: number) => reached[b] - reached[a]
  const depth = flowDepth(graph.relationCount, (r) => neighbors(graph, r, 'up'))
  const columnRelation = new Int32Array(graph.columnCount)
  for (const r of relations) {
    columnRelation.fill(r, graph.columnOffset[r], graph.columnOffset[r + 1])
  }
  return {
    graph,
    tables: relations.filter((r) => graph.kinds[r] === 'table').sort(mostConnected),
    outputs: relations.filter((r) => graph.kinds[r] === 'view').sort(mostConnected),
    intermediates: relations
      .filter((r) => graph.kinds[r] === 'local_view')
      .sort((a, b) => depth[a] - depth[b]),
    outputsFed,
    columnRelation,
    valuePairs: new Set(
      Array.from(graph.isValueEdge.keys())
        .filter((i) => graph.isValueEdge[i] === 1)
        .map((i) => `${graph.relationEdges[2 * i]}:${graph.relationEdges[2 * i + 1]}`)
    )
  }
}

export interface Route {
  direction: Direction
  /** From the first relation to the last, both included. */
  path: number[]
}

const shortestPath = (
  graph: LineageGraph,
  from: number,
  to: number,
  direction: Direction,
  isAllowed: (relation: number) => boolean
): number[] | null => {
  const parent = new Map<number, number | null>([[from, null]])
  const queue = [from]
  for (const relation of queue) {
    if (relation === to) {
      const path: number[] = []
      for (let r: number | null = to; r !== null; r = parent.get(r)!) {
        path.unshift(r)
      }
      return path
    }
    for (const next of neighbors(graph, relation, direction)) {
      if (!parent.has(next) && isAllowed(next)) {
        parent.set(next, relation)
        queue.push(next)
      }
    }
  }
  return null
}

/** The shortest route between two relations, upstream if there is one, else downstream. */
export const routeBetween = (
  graph: LineageGraph,
  from: number,
  to: number,
  isAllowed: (relation: number) => boolean = () => true
): Route | null => {
  for (const direction of ['up', 'down'] as const) {
    const path = shortestPath(graph, from, to, direction, isAllowed)
    if (path) {
      return { direction, path }
    }
  }
  return null
}

/** The index of a relation by name. SQL lowercases a name without quotes, so a second search ignores the case. */
export const findRelation = (graph: LineageGraph, name: string | undefined): number | null => {
  if (name === undefined) {
    return null
  }
  const exact = graph.names.indexOf(name)
  const index = exact >= 0 ? exact : graph.names.indexOf(name.toLowerCase())
  return index < 0 ? null : index
}
