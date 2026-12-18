import { createTextMeasurer, type GraphLayout, type LayoutClient } from 'virtual-flow'
import { buildFullLayoutInput } from '#lib/functions/lineage/fullLayout.ts'
import {
  computeRelationSizes,
  measureRelationTexts,
  RELATION_NODE_METRICS,
  type RelationTextWidths
} from '#lib/functions/lineage/nodeSize.ts'
import { computeHighlight } from '#lib/functions/lineage/reach.ts'
import { buildSimpleLayout } from '#lib/functions/lineage/simpleLayout.ts'
import {
  type LineageGraph,
  type LineageHighlight,
  type LineageMode,
  type LineageSelection,
  Mark
} from '#lib/functions/lineage/types.ts'

const FULL_LAYOUT_CACHE_SIZE = 3
/** Full layouts without shown columns by key, oldest first. */
const fullLayoutCache = new Map<string, GraphLayout>()

const cacheFullLayout = (key: string, layout: GraphLayout) => {
  fullLayoutCache.delete(key)
  fullLayoutCache.set(key, layout)
  while (fullLayoutCache.size > FULL_LAYOUT_CACHE_SIZE) {
    fullLayoutCache.delete(fullLayoutCache.keys().next().value!)
  }
}

const isSameColumns = (a: Uint8Array | null, b: Uint8Array | null) =>
  a === b || (a !== null && b !== null && a.every((value, i) => value === b[i]))

/**
 * Mode, selection, highlight and layout of one lineage diagram.
 *
 * Nodes show no columns by default. A column selection shows its lineage columns in every node,
 * and the layout makes room for them. The expanded node shows all its columns over its
 * neighbours, and does not change the layout.
 */
export class LineageDiagramState {
  mode = $state<LineageMode>('simple')
  selection = $state.raw<LineageSelection | null>(null)
  highlight = $state.raw<LineageHighlight>(null as unknown as LineageHighlight)
  /** Last selected relation, kept when the selection is cleared. The view follows it when the layout changes. */
  anchorRelation: number | null = null
  /** Relation that shows all its columns, or null. */
  expanded = $state<number | null>(null)
  /** Columns that the layout makes room for, by global column id. Null: no columns. */
  shownColumns = $state.raw<Uint8Array | null>(null)
  /** Null while the sizes are measured, or while the layout of another mode runs. */
  layout = $state.raw<GraphLayout | null>(null)
  /** A new layout runs, the current one stays on screen. */
  isLayoutPending = $state(false)
  layoutError = $state<string | null>(null)

  private texts: RelationTextWidths | null = null
  private layoutMode: LineageMode | null = null
  private layoutRun = 0
  private abort: AbortController | null = null
  private isDisposed = false
  private ready: Promise<void>

  /** `cacheKey` identifies the program version for the Full layout cache. */
  constructor(
    private graph: LineageGraph,
    private layoutClient: LayoutClient,
    private cacheKey = ''
  ) {
    this.highlight = computeHighlight(graph, null)
    this.ready = this.measure()
  }

  private async measure() {
    const [header, column] = await Promise.all([
      createTextMeasurer(RELATION_NODE_METRICS.headerFont),
      createTextMeasurer(RELATION_NODE_METRICS.columnFont)
    ])
    if (this.isDisposed) {
      return
    }
    this.texts = measureRelationTexts(this.graph, header, column)
    await this.applyLayout()
  }

  private setSelection(selection: LineageSelection | null) {
    this.selection = selection
    if (selection) {
      this.anchorRelation = selection.relation
    }
    this.highlight = computeHighlight(this.graph, selection)
  }

  /** Expands a collapsed relation and selects it. Collapses the expanded relation and keeps the selection. */
  toggleRelation(relation: number) {
    if (this.expanded === relation) {
      this.expanded = null
      return
    }
    this.expanded = relation
    this.setSelection({ kind: 'relation', relation })
  }

  /** Selects a column, shows its lineage columns in every node and expands its relation. Resolves when the layout is shown. */
  async selectColumn(relation: number, column: number): Promise<void> {
    this.expanded = relation
    this.setSelection({ kind: 'column', relation, column })
    const marks = this.highlight.columns!
    await this.showColumns(marks.map((mark) => (mark === Mark.None ? 0 : 1)))
  }

  /** Esc or a click on the background: collapses the expanded relation, else clears the selection. */
  async dismiss(): Promise<void> {
    if (this.expanded !== null) {
      this.expanded = null
      return
    }
    await this.clearSelection()
  }

  async clearSelection(): Promise<void> {
    this.expanded = null
    this.setSelection(null)
    await this.showColumns(null)
  }

  private async showColumns(columns: Uint8Array | null) {
    if (isSameColumns(this.shownColumns, columns)) {
      return
    }
    this.shownColumns = columns
    await this.ready
    await this.applyLayout()
  }

  /** Sets the mode, clears a selection that the new mode hides, starts the layout if needed. */
  async setMode(mode: LineageMode): Promise<void> {
    this.mode = mode
    const selected = this.selection
    if (mode === 'simple' && selected && this.graph.kinds[selected.relation] === 'local_view') {
      await this.clearSelection()
    }
    await this.ready
    await this.applyLayout()
  }

  private async applyLayout() {
    const texts = this.texts
    if (!texts || this.isDisposed) {
      return
    }
    const run = ++this.layoutRun
    this.abort?.abort()
    this.abort = null
    this.layoutError = null
    this.isLayoutPending = false
    const mode = this.mode
    const shownColumns = this.shownColumns
    const sizes = computeRelationSizes(this.graph, texts, shownColumns)
    const show = (layout: GraphLayout) => {
      this.layout = layout
      this.layoutMode = mode
    }
    if (mode === 'simple') {
      show(buildSimpleLayout(this.graph, sizes))
      return
    }
    const key = `${this.cacheKey}:full`
    const cached = shownColumns === null ? fullLayoutCache.get(key) : undefined
    if (cached) {
      show(cached)
      return
    }
    // Keep the layout of the same mode on screen while the new one runs.
    if (this.layoutMode === mode) {
      this.isLayoutPending = true
    } else {
      this.layout = null
    }
    const abort = new AbortController()
    this.abort = abort
    try {
      const layout = await this.layoutClient.layout(
        buildFullLayoutInput(this.graph, sizes),
        abort.signal
      )
      if (run !== this.layoutRun) {
        return
      }
      if (shownColumns === null) {
        cacheFullLayout(key, layout)
      }
      show(layout)
    } catch (e) {
      if (run === this.layoutRun && !(e instanceof DOMException && e.name === 'AbortError')) {
        this.layoutError = e instanceof Error ? e.message : String(e)
        this.layout = null
        this.layoutMode = null
      }
    } finally {
      if (run === this.layoutRun) {
        this.isLayoutPending = false
      }
    }
  }

  dispose() {
    this.isDisposed = true
    this.layoutRun++
    this.abort?.abort()
    this.layoutClient.dispose()
  }
}
