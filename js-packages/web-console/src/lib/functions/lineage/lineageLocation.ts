import type { BrowseKind, LineageLocation, LineagePanelSide } from 'profiler-layout'

const VIEW = 'view'
const LINEAGE = 'lineage'
/** The query of a pipeline URL that opens the overview of the lineage. */
export const LINEAGE_SEARCH = `?${VIEW}=${LINEAGE}`

/** The query parameter of each field, so that a link opens the same place in the lineage. */
const fields = {
  at: 'at',
  column: 'column',
  selected: 'selected',
  selectedColumn: 'selectedColumn',
  side: 'side',
  all: 'all',
  browse: 'browse'
} as const satisfies Record<keyof LineageLocation, string>

const sides: readonly LineagePanelSide[] = ['up', 'down', 'columns', 'sql']
const browseKinds: readonly BrowseKind[] = ['all', 'table', 'view', 'local_view']
const oneOf = <T extends string>(values: readonly T[], value: string | null) =>
  values.find((v) => v === value)

/** The parts of a URL that `page.url` has too. */
type ReadableUrl = { href: string; searchParams: Pick<URLSearchParams, 'get'> }

/** The place in the lineage that a URL shows, or null if the URL shows the code. */
export const lineageLocationOf = (url: ReadableUrl): LineageLocation | null => {
  const params = url.searchParams
  if (params.get(VIEW) !== LINEAGE) {
    return null
  }
  return {
    at: params.get(fields.at) ?? undefined,
    column: params.get(fields.column) ?? undefined,
    selected: params.get(fields.selected) ?? undefined,
    selectedColumn: params.get(fields.selectedColumn) ?? undefined,
    side: oneOf(sides, params.get(fields.side)),
    all: params.get(fields.all) === 'true' || undefined,
    browse: oneOf(browseKinds, params.get(fields.browse))
  }
}

/** The same page at a place in the lineage, or at the code for null. */
export const lineageUrl = (url: ReadableUrl, location: LineageLocation | null): URL => {
  const next = new URL(url.href)
  next.hash = ''
  for (const name of [VIEW, ...Object.values(fields)]) {
    next.searchParams.delete(name)
  }
  if (location) {
    next.searchParams.set(VIEW, LINEAGE)
    for (const [field, name] of Object.entries(fields)) {
      const value = location[field as keyof LineageLocation]
      if (value !== undefined) {
        next.searchParams.set(name, String(value))
      }
    }
  }
  return next
}
