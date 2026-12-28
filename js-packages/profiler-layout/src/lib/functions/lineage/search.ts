import { groupIconTransport } from './connectors'
import type { LineageGraph, LineageSearchHit } from './types'

/**
 * Case-insensitive substring search. Relation hits (prefix matches first), then connector groups
 * by origin, then connectors by name, then columns.
 */
export const searchLineage = (
  graph: LineageGraph,
  query: string,
  limit = 50
): LineageSearchHit[] => {
  const needle = query.trim().toLowerCase()
  if (!needle) {
    return []
  }
  const matches = (text: string) => text.toLowerCase().includes(needle)

  const prefixHits: LineageSearchHit[] = []
  const otherHits: LineageSearchHit[] = []
  for (let r = 0; r < graph.relationCount; r++) {
    const position = graph.names[r].toLowerCase().indexOf(needle)
    if (position < 0) {
      continue
    }
    const hit: LineageSearchHit = {
      selection: { kind: 'relation', relation: r },
      label: graph.names[r],
      icon: { kind: graph.kinds[r] }
    }
    ;(position === 0 ? prefixHits : otherHits).push(hit)
  }
  const hits = prefixHits.concat(otherHits)

  const groupHit = (group: number, label: string): LineageSearchHit => ({
    selection: { kind: 'group', group },
    label,
    icon: { transport: groupIconTransport(graph, group) }
  })
  for (let g = 0; g < graph.groups.length && hits.length < limit; g++) {
    const origin = graph.groups[g].origin
    if (origin !== null && matches(origin)) {
      hits.push(groupHit(g, origin))
    }
  }
  for (let c = 0; c < graph.connectors.length && hits.length < limit; c++) {
    const name = graph.connectors[c].name
    if (matches(name)) {
      hits.push(
        groupHit(graph.connectorGroup[c], `${graph.names[graph.connectorRelation[c]]}.${name}`)
      )
    }
  }

  for (let r = 0; r < graph.relationCount && hits.length < limit; r++) {
    for (let c = 0; c < graph.columns[r].length && hits.length < limit; c++) {
      if (matches(graph.columns[r][c])) {
        hits.push({
          selection: { kind: 'column', relation: r, column: c },
          label: `${graph.names[r]}.${graph.columns[r][c]}`,
          icon: { kind: graph.kinds[r] }
        })
      }
    }
  }
  return hits.slice(0, limit)
}
