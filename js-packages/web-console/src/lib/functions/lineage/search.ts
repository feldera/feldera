import type { LineageGraph, LineageSearchHit } from './types.ts'

/** Case-insensitive substring search. Relation hits (prefix matches first), then column hits. */
export const searchLineage = (
  graph: LineageGraph,
  query: string,
  limit = 50
): LineageSearchHit[] => {
  const needle = query.trim().toLowerCase()
  if (!needle) {
    return []
  }

  const prefixHits: LineageSearchHit[] = []
  const otherHits: LineageSearchHit[] = []
  for (let r = 0; r < graph.relationCount; r++) {
    const position = graph.names[r].toLowerCase().indexOf(needle)
    if (position < 0) {
      continue
    }
    const hit: LineageSearchHit = {
      relation: r,
      column: null,
      label: graph.names[r],
      kind: graph.kinds[r]
    }
    ;(position === 0 ? prefixHits : otherHits).push(hit)
  }
  const hits = prefixHits.concat(otherHits)

  for (let r = 0; r < graph.relationCount && hits.length < limit; r++) {
    for (let c = 0; c < graph.columns[r].length && hits.length < limit; c++) {
      if (graph.columns[r][c].toLowerCase().includes(needle)) {
        hits.push({
          relation: r,
          column: c,
          label: `${graph.names[r]}.${graph.columns[r][c]}`,
          kind: graph.kinds[r]
        })
      }
    }
  }
  return hits.slice(0, limit)
}
