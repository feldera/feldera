import type { GraphLayout, LayoutEdge, LayoutInput, LayoutNode } from '../types.js'
import { breakCycles } from './breakCycles.js'

/** Each sweep orders every layer once, alternating down (by parents) and up (by children). */
const ORDERING_SWEEPS = 8
/** Each pass places every layer once, alternating down and up. */
const PLACEMENT_PASSES = 3

/** Compressed sparse rows: the neighbours of i are targets[offsets[i] .. offsets[i + 1]). */
interface Csr {
  offsets: Int32Array
  targets: Int32Array
}

/** A NaN, infinite or negative size would make every position NaN. */
const hasValidSize = (node: { width: number; height: number }) =>
  Number.isFinite(node.width) && Number.isFinite(node.height) && node.width >= 0 && node.height >= 0

/**
 * Layered left-to-right layout. Pure and synchronous, O(sweeps * (E + V log V)).
 * Unlike the Sugiyama method, a long edge gets no dummy node in the layers it crosses.
 * The edge is one curve from its source to its target, and it can pass over nodes.
 * This keeps the cost linear in the edge count when many edges cross many layers.
 */
export function layoutLayered(input: LayoutInput): GraphLayout {
  const nodeGap = input.options?.nodeGap ?? 24
  const layerGap = input.options?.layerGap ?? 120
  const nodes = input.nodes.filter(hasValidSize)
  if (nodes.length < input.nodes.length) {
    const skipped = input.nodes.filter((node) => !hasValidSize(node)).map((node) => node.id)
    console.warn(`layoutLayered: skipped ${skipped.length} nodes with a bad width or height`, skipped)
  }
  if (nodes.length === 0) {
    return { nodes: [], edges: [], bounds: { x: 0, y: 0, width: 0, height: 0 } }
  }

  const nodeIndex = new Map<string, number>()
  nodes.forEach((node, i) => nodeIndex.set(node.id, i))
  const acyclic = breakCycles(
    nodes.map((node) => node.id),
    input.edges
  )
  // Edge endpoints in the acyclic direction.
  const upper = new Int32Array(acyclic.length)
  const lower = new Int32Array(acyclic.length)
  acyclic.forEach(({ edge, reversed }, i) => {
    const source = nodeIndex.get(edge.source)!
    const target = nodeIndex.get(edge.target)!
    upper[i] = reversed ? target : source
    lower[i] = reversed ? source : target
  })
  const children = buildCsr(nodes.length, upper, lower)
  const parents = buildCsr(nodes.length, lower, upper)

  const layerOf = assignLongestPathLayers(children, parents)
  const layers = groupByLayer(layerOf)
  orderLayers(layers, parents, children)
  const x = placeLayersX(nodes, layers, layerGap)
  const y = placeLayersY(nodes, layers, parents, children, nodeGap)

  const placed: LayoutNode[] = nodes.map((node, i) => ({
    id: node.id,
    x: x[i],
    y: y[i],
    width: node.width,
    height: node.height
  }))
  const edges: LayoutEdge[] = acyclic.map(({ edge, reversed }) => {
    const s = placed[nodeIndex.get(edge.source)!]
    const t = placed[nodeIndex.get(edge.target)!]
    return {
      id: edge.id,
      source: edge.source,
      target: edge.target,
      points: [s.x + s.width, s.y + s.height / 2, t.x, t.y + t.height / 2],
      isBackEdge: reversed
    }
  })
  return { nodes: placed, edges, bounds: boundsOf(placed) }
}

function buildCsr(nodeCount: number, from: Int32Array, to: Int32Array): Csr {
  const offsets = new Int32Array(nodeCount + 1)
  for (const node of from) {
    offsets[node + 1]++
  }
  for (let i = 0; i < nodeCount; i++) {
    offsets[i + 1] += offsets[i]
  }
  const next = offsets.slice(0, nodeCount)
  const targets = new Int32Array(from.length)
  from.forEach((node, i) => (targets[next[node]++] = to[i]))
  return { offsets, targets }
}

/** Layer of a node = length of the longest path to it from a node with no parents. Kahn's order. */
function assignLongestPathLayers(children: Csr, parents: Csr): Int32Array {
  const nodeCount = parents.offsets.length - 1
  const layerOf = new Int32Array(nodeCount)
  const parentsLeft = new Int32Array(nodeCount)
  const queue: number[] = []
  for (let node = 0; node < nodeCount; node++) {
    parentsLeft[node] = parents.offsets[node + 1] - parents.offsets[node]
    if (parentsLeft[node] === 0) {
      queue.push(node)
    }
  }
  for (let head = 0; head < queue.length; head++) {
    const node = queue[head]
    for (let k = children.offsets[node]; k < children.offsets[node + 1]; k++) {
      const child = children.targets[k]
      layerOf[child] = Math.max(layerOf[child], layerOf[node] + 1)
      if (--parentsLeft[child] === 0) {
        queue.push(child)
      }
    }
  }
  return layerOf
}

/** Nodes of each layer, in input order. */
function groupByLayer(layerOf: Int32Array): number[][] {
  const layers: number[][] = []
  layerOf.forEach((layer, node) => (layers[layer] ??= []).push(node))
  return layers
}

/**
 * Barycenter heuristic over all the neighbours of a node, in any earlier (down sweep) or later (up sweep) layer.
 * A position is the rank in the layer scaled to [0, 1], so layers of different sizes compare.
 * A node with no neighbour on the swept side keeps its position.
 */
function orderLayers(layers: number[][], parents: Csr, children: Csr) {
  const position = new Float64Array(parents.offsets.length - 1)
  const updatePositions = (layer: number[]) =>
    layer.forEach((node, rank) => (position[node] = (rank + 0.5) / layer.length))
  layers.forEach(updatePositions)

  const key = new Float64Array(position.length)
  const orderLayer = (layer: number[], neighbours: Csr) => {
    for (const node of layer) {
      key[node] = meanOf(neighbours, node, position) ?? position[node]
    }
    // Array.prototype.sort is stable, so ties keep their order.
    layer.sort((a, b) => key[a] - key[b])
    updatePositions(layer)
  }
  for (let sweep = 0; sweep < ORDERING_SWEEPS; sweep++) {
    if (sweep % 2 === 0) {
      for (let l = 1; l < layers.length; l++) orderLayer(layers[l], parents)
    } else {
      for (let l = layers.length - 2; l >= 0; l--) orderLayer(layers[l], children)
    }
  }
}

/** Left side of each node. A layer is as wide as its widest node, and its nodes are centered in it. */
function placeLayersX(nodes: LayoutInput['nodes'], layers: number[][], layerGap: number): Float64Array {
  const x = new Float64Array(nodes.length)
  let left = 0
  for (const layer of layers) {
    // Math.max(...layer) overflows the stack for a large layer, so a loop finds the width.
    let width = 0
    for (const node of layer) {
      width = Math.max(width, nodes[node].width)
    }
    for (const node of layer) {
      x[node] = left + (width - nodes[node].width) / 2
    }
    left += width + layerGap
  }
  return x
}

/**
 * Top side of each node. First, each layer is stacked from 0. Then each pass places every layer again so that
 * each node is as close as possible to the mean center of its neighbours on the swept side,
 * with the layer order and the gaps kept.
 */
function placeLayersY(
  nodes: LayoutInput['nodes'],
  layers: number[][],
  parents: Csr,
  children: Csr,
  nodeGap: number
): Float64Array {
  const y = new Float64Array(nodes.length)
  const center = new Float64Array(nodes.length)
  const placeLayer = (layer: number[], wanted: (node: number) => number) => {
    const tops = closestOrderedTops(
      layer.map(wanted),
      layer.map((node) => nodes[node].height),
      nodeGap
    )
    layer.forEach((node, i) => {
      y[node] = tops[i]
      center[node] = tops[i] + nodes[node].height / 2
    })
  }
  for (const layer of layers) {
    placeLayer(layer, () => 0)
  }
  // A node with no neighbour on the swept side keeps its top.
  const wantedBy = (neighbours: Csr) => (node: number) => {
    const mean = meanOf(neighbours, node, center)
    return mean === null ? y[node] : mean - nodes[node].height / 2
  }
  for (let pass = 0; pass < PLACEMENT_PASSES; pass++) {
    if (pass % 2 === 0) {
      for (let l = 1; l < layers.length; l++) placeLayer(layers[l], wantedBy(parents))
    } else {
      for (let l = layers.length - 2; l >= 0; l--) placeLayer(layers[l], wantedBy(children))
    }
  }
  return y
}

/**
 * Tops t[i] that minimize sum (t[i] - wanted[i])^2, with t[i + 1] >= t[i] + heights[i] + gap.
 * With offset[i] = sum of (heights[j] + gap) for j < i and z[i] = t[i] - offset[i], the constraint is z
 * non-decreasing, so this is isotonic regression of (wanted[i] - offset[i]), solved by pool adjacent violators.
 */
function closestOrderedTops(wanted: number[], heights: number[], gap: number): number[] {
  const offsets: number[] = []
  let offset = 0
  for (const height of heights) {
    offsets.push(offset)
    offset += height + gap
  }
  // Blocks of pooled items: mean of the block and its item count.
  const means: number[] = []
  const counts: number[] = []
  wanted.forEach((value, i) => {
    let mean = value - offsets[i]
    let count = 1
    while (means.length > 0 && means[means.length - 1] >= mean) {
      const previousCount = counts.pop()!
      mean = (means.pop()! * previousCount + mean * count) / (previousCount + count)
      count += previousCount
    }
    means.push(mean)
    counts.push(count)
  })
  const tops: number[] = []
  means.forEach((mean, block) => {
    for (let k = 0; k < counts[block]; k++) {
      tops.push(mean + offsets[tops.length])
    }
  })
  return tops
}

/** Mean of `values` over the neighbours of `node`, or null when it has none. */
function meanOf(neighbours: Csr, node: number, values: Float64Array): number | null {
  const begin = neighbours.offsets[node]
  const end = neighbours.offsets[node + 1]
  if (begin === end) {
    return null
  }
  let sum = 0
  for (let k = begin; k < end; k++) {
    sum += values[neighbours.targets[k]]
  }
  return sum / (end - begin)
}

function boundsOf(nodes: LayoutNode[]) {
  let minX = Infinity
  let minY = Infinity
  let maxX = -Infinity
  let maxY = -Infinity
  for (const node of nodes) {
    minX = Math.min(minX, node.x)
    minY = Math.min(minY, node.y)
    maxX = Math.max(maxX, node.x + node.width)
    maxY = Math.max(maxY, node.y + node.height)
  }
  return { x: minX, y: minY, width: maxX - minX, height: maxY - minY }
}
