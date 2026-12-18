import { getContext, setContext } from 'svelte'
import type {
  LineageGraph,
  LineageHighlight,
  LineageMode,
  LineageSelection
} from '#lib/functions/lineage/types.ts'

export interface LineageContext {
  readonly graph: LineageGraph
  /** Reactive: reading it in a template or $derived tracks highlight changes. */
  readonly highlight: LineageHighlight
  readonly mode: LineageMode
  select(selection: LineageSelection | null): void
  revealRelation(relation: number): void
  revealColumn(relation: number, column: number): void
}

const key = Symbol('lineage-context')

export const setLineageContext = (context: LineageContext) => {
  setContext(key, context)
}

export const getLineageContext = (): LineageContext => getContext<LineageContext>(key)
