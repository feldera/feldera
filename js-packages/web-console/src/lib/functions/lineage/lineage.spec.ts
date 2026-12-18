import { describe, expect, it } from 'vitest'
import type { Lineage } from '#lib/services/manager/index.ts'
import { LineageFormatError, parseLineage } from './graph.ts'
import { computeHighlight, isEdgeHighlighted } from './reach.ts'
import { searchLineage } from './search.ts'
import { Mark } from './types.ts'

// 0 t_a(x, y), 1 t_b(k), 2 lv(x, k) local view, 3 v1(x) view, 4 v2(x) recursive view.
// lv.x <- t_a.x, lv.k <- t_b.k; v1.x <- lv.x; rows of v1 <- t_b.k; v2.x <- v1.x and v2.x
const lineage: Lineage = {
  relations: [
    { name: 't_a', kind: 'table', columns: ['x', 'y'] },
    { name: 't_b', kind: 'table', columns: ['k'] },
    { name: 'lv', kind: 'local_view', columns: ['x', 'k'] },
    { name: 'v1', kind: 'view', columns: ['x'] },
    { name: 'v2', kind: 'view', columns: ['x'] }
  ],
  columns: [
    [[], []],
    [[]],
    [[[0, 0, 'D:I']], [[1, 0, 'D:I']]],
    [[[2, 0, 'D:I']]],
    [
      [
        [3, 0, 'D:I'],
        [4, 0, 'D:I']
      ]
    ]
  ],
  rows: [[], [], [], [[1, 0, 'I:J']], []]
}

describe('lineage', () => {
  const graph = parseLineage(lineage)

  it('rejects a missing column', () => {
    const bad: Lineage = {
      ...lineage,
      columns: [[[[9, 0, 'D:I']], []], ...lineage.columns.slice(1)]
    }
    expect(() => parseLineage(bad)).toThrow(LineageFormatError)
  })

  it('marks upstream tables through a local view', () => {
    const h = computeHighlight(graph, { kind: 'relation', relation: 3 })
    expect([...h.relations]).toEqual([
      Mark.Related,
      Mark.Related,
      Mark.Related,
      Mark.Selected,
      Mark.Related
    ])
    expect(h.columns).toBeNull()
  })

  it('follows columns edges only for a column selection', () => {
    const h = computeHighlight(graph, { kind: 'column', relation: 3, column: 0 })
    // columns: t_a.x t_a.y t_b.k lv.x lv.k v1.x v2.x
    expect([...h.columns!]).toEqual([1, 0, 0, 1, 0, 2, 1])
    // t_b is a related relation through rows, but its column is not marked.
    expect(h.relations[1]).toBe(Mark.Related)
  })

  it('applies the edge rule', () => {
    const h = computeHighlight(graph, { kind: 'relation', relation: 2 })
    expect(isEdgeHighlighted(h, 0, 2)).toBe(true)
    expect(isEdgeHighlighted(h, 2, 3)).toBe(true)
    expect(isEdgeHighlighted(h, 3, 4)).toBe(true)
    expect(isEdgeHighlighted(h, 1, 3)).toBe(false)
  })

  it('records the self loop and drops it from edges', () => {
    expect(graph.hasSelfLoop[4]).toBe(1)
    expect(graph.relationEdges.length).toBe(2 * 5)
  })

  it('lists relation hits before column hits', () => {
    const hits = searchLineage(graph, 'x')
    expect(hits.map((h) => h.label)).toEqual(['t_a.x', 'lv.x', 'v1.x', 'v2.x'])
    const mixed = searchLineage(graph, 'v')
    expect(mixed.slice(0, 3).map((h) => h.label)).toEqual(['v1', 'v2', 'lv'])
  })
})
