import type { TextMeasurer } from 'virtual-flow'
import { describe, expect, it } from 'vitest'
import type { Lineage } from '#lib/services/manager/index.ts'
import { buildFullLayoutInput } from './fullLayout.ts'
import { parseLineage } from './graph.ts'
import { measureRelationSizes } from './nodeSize.ts'
import { buildSimpleLayout } from './simpleLayout.ts'

const fake: TextMeasurer = { measure: (text) => text.length * 7 }

// 0 t_a(x, y), 1 t_wide(<long column>), 2 lv local view, 3 v1 view, 4 v2 recursive view.
const longName = 'c'.repeat(100)
const lineage: Lineage = {
  relations: [
    { name: 't_a', kind: 'table', columns: ['x', 'y'] },
    { name: 't_wide', kind: 'table', columns: [longName] },
    { name: 'lv', kind: 'local_view', columns: ['x'] },
    { name: 'v1', kind: 'view', columns: ['x'] },
    { name: 'v2', kind: 'view', columns: ['x'] }
  ],
  columns: [
    [[], []],
    [[]],
    [[[0, 0, 'D:I']]],
    [[[2, 0, 'D:I']]],
    [
      [
        [3, 0, 'D:I'],
        [4, 0, 'D:I']
      ]
    ]
  ],
  rows: [[], [], [], [], []]
}

describe('lineage layout', () => {
  const graph = parseLineage(lineage)
  const sizes = measureRelationSizes(graph, fake, fake)

  it('clamps width and computes height', () => {
    expect(sizes.widths[0]).toBe(200)
    expect(sizes.widths[1]).toBe(360)
    expect(sizes.heights[0]).toBe(32 + 24 * 2 + 6 + 4)
  })

  it('lays out tables left, pipeline middle, views right', () => {
    const layout = buildSimpleLayout(graph, sizes)
    const byId = new Map(layout.nodes.map((n) => [n.id, n]))
    expect(byId.has('r2')).toBe(false)
    const pipeline = byId.get('pipeline')!
    for (const t of ['r0', 'r1']) {
      expect(byId.get(t)!.x + byId.get(t)!.width).toBeLessThan(pipeline.x)
    }
    for (const v of ['r3', 'r4']) {
      expect(byId.get(v)!.x).toBeGreaterThan(pipeline.x + pipeline.width)
    }
    expect(layout.edges).toHaveLength(4)
    for (const e of layout.edges) {
      expect(e.points[1]).toBe(e.points[3])
    }
  })

  it('has every relation and no self loops in the full input', () => {
    const input = buildFullLayoutInput(graph, sizes)
    expect(input.nodes).toHaveLength(5)
    expect(input.edges.every((e) => e.source !== e.target)).toBe(true)
    expect(input.edges.map((e) => e.id)).toContain('r3>r4')
  })
})
