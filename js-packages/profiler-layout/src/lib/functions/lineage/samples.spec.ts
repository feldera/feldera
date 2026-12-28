// Real output of the SQL compiler for lineage format v1.
import { describe, expect, it } from 'vitest'
import allConnectors from '../../test-support/data/v1-sample.json'
import withSystem from '../../test-support/data/v1-sample-2.json'
import { decodeEdgeKind } from './format'
import { parseLineage } from './graph'
import type { Lineage } from './types'

describe('parseLineage of compiler output', () => {
  it('parses the all-connectors sample, with absolute spans and connector groups', () => {
    const lineage = allConnectors as Lineage
    const graph = parseLineage(lineage)
    expect(graph.relationCount).toBe(lineage.relations.length)
    expect(graph.names[0]).toBe('kafka_orders')
    expect(graph.relationSpans[0]).toEqual([12, 14, 12, 25])
    // Column spans start 1 line after the previous one, from the relation span at line 12.
    expect(graph.columnSpans[0].map((span) => span?.[0])).toEqual([13, 14, 15, 16])
    expect(graph.connectors.length).toBeGreaterThan(0)
    expect(graph.rowOnlyEdges.length).toBeGreaterThan(0)
  })

  it('parses the sample with a system relation, and shows it as a view', () => {
    const lineage = withSystem as Lineage
    const graph = parseLineage(lineage)
    const system = graph.names.indexOf('error_view')
    expect(lineage.relations[system].kind).toBe('system')
    expect(graph.kinds[system]).toBe('view')
    expect(graph.relationSpans[system]).toBeNull()
    expect(graph.columnSpans[system]).toEqual([null, null, null])
    // `errors` reads error_view.
    expect(graph.relationEdges.join()).toContain(`${system},${graph.names.indexOf('errors')}`)
  })

  it('decodes the kinds of the column edges of the sample', () => {
    const lineage = withSystem as Lineage
    // `n` of subquery_view is `I:F`, and `m` has the edges `I:J`, `D:A`.
    const subquery = lineage.relations.findIndex((r) => r.name === 'subquery_view')
    const kindsOfN = lineage.columns[subquery][2].map((edge) =>
      decodeEdgeKind(lineage.kinds, edge[2])
    )
    expect(kindsOfN).toEqual([{ code: 'I:F', type: 'I' }])
    const kindsOfM = lineage.columns[subquery][1].map(
      (edge) => decodeEdgeKind(lineage.kinds, edge[2]).code
    )
    expect(kindsOfM).toEqual(['I:J', 'D:A', 'I:G'])
  })
})
