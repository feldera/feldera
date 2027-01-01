// Browser tests for the hover of an edge label. Edges ignore pointer events, so profiler-lib finds the
// label under the pointer itself (`edgeLabels.ts`). This needs a real canvas, because cytoscape
// measures the labels only when it draws them.

import { describe, expect, it } from 'vitest'
import { mountDiagram } from '../test-support/mountDiagram.js'
import { settle } from '../test-support/settle.js'

/** The output statistics of an operator that wrote `records` rows in one batch on one worker. */
const outputRows = (records: number) => [
  {
    metric_id: 'output_batches_stats',
    value: {
      batches_count: { value: 1 },
      min_records_count: { value: records },
      max_records_count: { value: records },
      avg_records_count: { value: records },
      total_records_count: { value: records }
    }
  }
]

/** `src -> map -> sink`, so each edge has a label with its row count. */
const CHAIN = {
  metrics: [],
  worker_profiles: [{ metadata: { src: outputRows(950), map: outputRows(10) } }],
  graph: {
    nodes: {
      id: 'n',
      label: 'circuit',
      nodes: [
        { Simple: { id: 'src', label: 'source' } },
        { Simple: { id: 'map', label: 'map' } },
        { Simple: { id: 'sink', label: 'sink' } }
      ]
    },
    edges: [
      { from_node: 'src', to_node: 'map' },
      { from_node: 'map', to_node: 'sink' }
    ]
  }
}

const simple = (id: string, label: string) => ({ Simple: { id, label } })
const cluster = (id: string, label: string, nodes: unknown[]) => ({ Cluster: { id, label, nodes } })

/** `region -> sink -> out`. The two operators of the collapsed region both feed `sink`, so the edge
 *  `region->sink` stands for two streams. The edge `sink->out` stands for one stream. */
const TWO_STREAMS = {
  metrics: [],
  worker_profiles: [{ metadata: { sink: outputRows(7) } }],
  graph: {
    nodes: {
      id: 'n',
      label: 'circuit',
      nodes: [
        simple('sink', 'sink'),
        simple('out', 'output'),
        cluster('region', 'region', [simple('a', 'map'), simple('b', 'filter')])
      ]
    },
    edges: [
      { from_node: 'a', to_node: 'sink' },
      { from_node: 'b', to_node: 'sink' },
      { from_node: 'sink', to_node: 'out' }
    ]
  }
}

/** `a -> b` inside the region `outer`. Only top-level regions collapse, so an edge inside an expanded
 *  region joins two operators and stands for one stream. */
const IN_REGION = {
  metrics: [],
  worker_profiles: [{ metadata: { a: outputRows(5) } }],
  graph: {
    nodes: {
      id: 'n',
      label: 'circuit',
      nodes: [cluster('outer', 'outer', [simple('a', 'map'), simple('b', 'filter')])]
    },
    edges: [{ from_node: 'a', to_node: 'b' }]
  }
}

const MULTI_STREAM_HINT = 'Expand the connected regions to see each stream'

/** The tooltip of the diagram, or null if it has none. */
// biome-ignore lint/suspicious/noExplicitAny: the cytoscape instance the harness hands back
const tooltip = (cy: any): string | null => cy.container().getAttribute('title')

/** The rendered center of the label of the edge `id`. */
// biome-ignore lint/suspicious/noExplicitAny: the cytoscape instance the harness hands back
const labelCenter = (cy: any, id: string) => {
  const box = cy.$id(id).renderedBoundingBox({
    includeNodes: false,
    includeEdges: false,
    includeLabels: true,
    includeMainLabels: true,
    includeSourceLabels: false,
    includeTargetLabels: false,
    includeOverlays: false
  })
  return { x: (box.x1 + box.x2) / 2, y: (box.y1 + box.y2) / 2 }
}

describe('edge label hover', () => {
  it('reports the source node of the edge, as if the pointer hovered the node', async () => {
    const { cy, pointer, reported, cleanup } = await mountDiagram('light', CHAIN)
    cy.fit(cy.elements(), 20)
    await settle()
    expect(cy.$id('src->map').data('label')).toBe('950 rows')

    const label = labelCenter(cy, 'src->map')
    pointer('mousemove', label.x, label.y)
    await settle()
    expect(reported.attributes.at(-1)).toEqual({ nodeId: 'src', isSticky: false })
    expect(cy.$id('src').hasClass('selected-node')).toBe(true)

    // The top left corner of the view is empty, so the hover of `src` ends there.
    pointer('mousemove', 2, 2)
    await settle()
    expect(reported.attributes.at(-1)).toEqual({ nodeId: null, isSticky: false })
    cleanup()
  })

  it('shows a hint on the label of an edge with two streams, until the pointer leaves the label', async () => {
    const { cy, pointer, cleanup } = await mountDiagram('light', TWO_STREAMS)
    cy.fit(cy.elements(), 20)
    await settle()
    expect(cy.$id('region->sink').data('label')).toBe('2 streams')

    const label = labelCenter(cy, 'region->sink')
    pointer('mousemove', label.x, label.y)
    await settle()
    expect(tooltip(cy)).toBe(MULTI_STREAM_HINT)

    pointer('mousemove', 2, 2)
    await settle()
    expect(tooltip(cy)).toBeNull()
    cleanup()
  })

  it('shows no hint on the label of an edge with one stream', async () => {
    const { cy, pointer, cleanup } = await mountDiagram('light', TWO_STREAMS)
    cy.fit(cy.elements(), 20)
    await settle()
    expect(cy.$id('sink->out').data('label')).toBe('7 rows')

    // From the label with the hint directly to the label without one.
    const multi = labelCenter(cy, 'region->sink')
    pointer('mousemove', multi.x, multi.y)
    await settle()
    const single = labelCenter(cy, 'sink->out')
    pointer('mousemove', single.x, single.y)
    await settle()
    expect(tooltip(cy)).toBeNull()
    cleanup()
  })

  it('shows no hint when the pointer moves from the label onto an operator', async () => {
    const { cy, pointer, cleanup } = await mountDiagram('light', TWO_STREAMS)
    cy.fit(cy.elements(), 20)
    await settle()
    const label = labelCenter(cy, 'region->sink')
    pointer('mousemove', label.x, label.y)
    await settle()

    const sink = cy.$id('sink').renderedPosition()
    pointer('mousemove', sink.x, sink.y)
    await settle()
    expect(tooltip(cy)).toBeNull()
    cleanup()
  })

  it('shows no hint on a label inside an expanded region, and hovers the source', async () => {
    const { cy, pointer, toggle, reported, cleanup } = await mountDiagram('light', IN_REGION)
    await toggle('outer')
    cy.fit(cy.elements(), 20)
    await settle()
    expect(cy.$id('a->b').data('label')).toBe('5 rows')

    const label = labelCenter(cy, 'a->b')
    pointer('mousemove', label.x, label.y)
    await settle()
    expect(reported.attributes.at(-1)).toEqual({ nodeId: 'a', isSticky: false })
    expect(tooltip(cy)).toBeNull()
    cleanup()
  })

  it('removes the hint when the application loads a new profile into the diagram', async () => {
    const { cy, pointer, reload, cleanup } = await mountDiagram('light', TWO_STREAMS)
    cy.fit(cy.elements(), 20)
    await settle()
    const label = labelCenter(cy, 'region->sink')
    pointer('mousemove', label.x, label.y)
    await settle()
    expect(tooltip(cy)).toBe(MULTI_STREAM_HINT)

    const reloaded = await reload()
    expect(tooltip(reloaded)).toBeNull()
    cleanup()
  })
})
