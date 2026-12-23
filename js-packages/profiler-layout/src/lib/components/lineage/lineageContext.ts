import { getContext, setContext } from 'svelte'
import type { LineageGraph, LineageHighlight, LineageMode } from '../../functions/lineage/types'

export interface LineageContext {
  readonly graph: LineageGraph
  /** Reactive: reading it in a template or $derived tracks highlight changes. */
  readonly highlight: LineageHighlight
  readonly mode: LineageMode
  /** Reactive. Relation that shows all its columns, or null. */
  readonly expanded: number | null
  /** Reactive. Columns that collapsed nodes show, by global column id. Null when no column shows. */
  readonly shownColumns: Uint8Array | null
  toggleRelation(relation: number): void
  selectColumn(relation: number, column: number): void
  selectGroup(group: number): void
  revealRelation(relation: number): void
  revealColumn(relation: number, column: number): void
}

const key = Symbol('lineage-context')

export const setLineageContext = (context: LineageContext) => {
  setContext(key, context)
}

export const getLineageContext = (): LineageContext => getContext<LineageContext>(key)
