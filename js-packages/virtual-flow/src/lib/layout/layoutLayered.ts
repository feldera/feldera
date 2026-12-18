import {
  coordGreedy,
  decrossTwoLayer,
  graphStratify,
  layeringLongestPath,
  layeringSimplex,
  sugiyama,
  twolayerAgg
} from 'd3-dag'
import type { GraphLayout, LayoutEdge, LayoutInput, LayoutNode } from '../types.js'
import { breakCycles } from './breakCycles.js'

/** Layered left-to-right layout (section 4.3 of the design). Pure and synchronous. */
export function layoutLayered(input: LayoutInput): GraphLayout {
  const nodeGap = input.options?.nodeGap ?? 24
  const layerGap = input.options?.layerGap ?? 120
  const simplexMax = input.options?.simplexLayeringMaxNodes ?? 2000
  const { nodes } = input
  if (nodes.length === 0) return { nodes: [], edges: [], bounds: { x: 0, y: 0, width: 0, height: 0 } }

  const size = new Map(nodes.map((n) => [n.id, n]))
  const acyclic = breakCycles(
    nodes.map((n) => n.id),
    input.edges
  )

  // Parent lists follow the acyclic direction.
  const parents = new Map<string, string[]>(nodes.map((n) => [n.id, []]))
  const byPair = new Map<string, { id: string; source: string; target: string; reversed: boolean }>()
  for (const { edge, reversed } of acyclic) {
    const from = reversed ? edge.target : edge.source
    const to = reversed ? edge.source : edge.target
    parents.get(to)!.push(from)
    byPair.set(from + '\u0000' + to, { ...edge, reversed })
  }

  const dag = graphStratify()(nodes.map((n) => ({ id: n.id, parentIds: parents.get(n.id)! })))
  // d3-dag lays out top-down: width and height are swapped, then x and y are swapped back.
  const layout = sugiyama()
    .layering(nodes.length <= simplexMax ? layeringSimplex() : layeringLongestPath())
    .decross(decrossTwoLayer().order(twolayerAgg()).passes(1))
    .coord(coordGreedy())
    .nodeSize((n: { data: unknown }) => {
      const s = size.get((n.data as { id: string }).id)!
      return [s.height, s.width]
    })
    .gap([nodeGap, layerGap])
  // The sugiyama operator is typed for `never` data, so the graph needs a cast.
  layout(dag as never)

  const placed = new Map<string, LayoutNode>()
  for (const n of dag.nodes()) {
    const s = size.get(n.data.id)!
    placed.set(s.id, { id: s.id, x: n.y - s.width / 2, y: n.x - s.height / 2, width: s.width, height: s.height })
  }

  const edges: LayoutEdge[] = []
  for (const link of dag.links()) {
    const e = byPair.get(link.source.data.id + '\u0000' + link.target.data.id)
    if (!e) continue
    const pts: number[] = []
    for (const [px, py] of link.points) pts.push(py, px)
    if (e.reversed) {
      const rev: number[] = []
      for (let i = pts.length - 2; i >= 0; i -= 2) rev.push(pts[i], pts[i + 1])
      pts.length = 0
      pts.push(...rev)
    }
    const s = placed.get(e.source)!
    const t = placed.get(e.target)!
    pts[0] = s.x + s.width
    pts[1] = s.y + s.height / 2
    pts[pts.length - 2] = t.x
    pts[pts.length - 1] = t.y + t.height / 2
    edges.push({ id: e.id, source: e.source, target: e.target, points: pts, isBackEdge: e.reversed })
  }

  const out = nodes.map((n) => placed.get(n.id)!)
  let minX = Infinity,
    minY = Infinity,
    maxX = -Infinity,
    maxY = -Infinity
  for (const n of out) {
    if (n.x < minX) minX = n.x
    if (n.y < minY) minY = n.y
    if (n.x + n.width > maxX) maxX = n.x + n.width
    if (n.y + n.height > maxY) maxY = n.y + n.height
  }
  return { nodes: out, edges, bounds: { x: minX, y: minY, width: maxX - minX, height: maxY - minY } }
}
