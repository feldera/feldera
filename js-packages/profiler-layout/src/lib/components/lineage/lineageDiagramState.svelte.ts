import { createTextMeasurer, type LayoutClient } from 'virtual-flow'
import { buildFullLayoutInput, fullRowOnlyEdgeIds } from '../../functions/lineage/fullLayout'
import {
  CONNECTOR_NODE_METRICS,
  computeRelationSizes,
  measureGroupWidths,
  measureRelationTexts,
  RELATION_NODE_METRICS,
  type RelationTextWidths
} from '../../functions/lineage/nodeSize'
import { computeHighlight } from '../../functions/lineage/reach'
import { buildSimpleLayout } from '../../functions/lineage/simpleLayout'
import {
  emptyStepNodes,
  isStepEmpty,
  revealStepNodes,
  type StepNodes
} from '../../functions/lineage/step'
import {
  DEFAULT_LINEAGE_MODE,
  type LineageGraph,
  type LineageHighlight,
  type LineageLayout,
  type LineageMode,
  type LineageSelection,
  Mark,
  selectionNodeId
} from '../../functions/lineage/types'

const FULL_LAYOUT_CACHE_SIZE = 3
/** Full layouts without shown columns by key, oldest first. */
const fullLayoutCache = new Map<string, LineageLayout>()

const cacheFullLayout = (key: string, layout: LineageLayout) => {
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
 *
 * Step mode starts with no nodes. Each selection adds its node and the nodes attached to it.
 */
export class LineageDiagramState {
  mode = $state<LineageMode>(DEFAULT_LINEAGE_MODE)
  selection = $state.raw<LineageSelection | null>(null)
  highlight = $state.raw<LineageHighlight>(null as unknown as LineageHighlight)
  /** Node of the last selection, kept when the selection is cleared. The view follows it when the layout changes. */
  anchorNodeId: string | null = null
  /** Relation that shows all its columns, or null. */
  expanded = $state<number | null>(null)
  /** Columns that the layout makes room for, by global column id. Null when no column shows. */
  shownColumns = $state.raw<Uint8Array | null>(null)
  /** Null while the text is measured, while the layout of another mode runs, after a layout error, and in empty Step mode. */
  layout = $state.raw<LineageLayout | null>(null)
  /** True while a new layout runs and the current layout stays on screen. */
  isLayoutPending = $state(false)
  layoutError = $state<string | null>(null)
  /** The nodes that Step mode shows. They stay when the mode changes. */
  stepNodes = $state.raw<StepNodes>(null as unknown as StepNodes)

  private texts: RelationTextWidths | null = null
  private groupWidths: Float32Array = new Float32Array(0)
  private layoutMode: LineageMode | null = null
  private layoutRun = 0
  private abort: AbortController | null = null
  private isDisposed = false
  private ready: Promise<void>

  /**
   * `cacheKey` identifies the program version for the Full layout cache. Without it, the diagram
   * does not cache the Full layout. All diagrams share the cache, so each graph needs its own key.
   */
  constructor(
    private graph: LineageGraph,
    private layoutClient: LayoutClient,
    private cacheKey?: string
  ) {
    this.highlight = computeHighlight(graph, null)
    this.stepNodes = emptyStepNodes(graph)
    this.ready = this.measure()
  }

  private async measure() {
    const [header, column, connector] = await Promise.all([
      createTextMeasurer(RELATION_NODE_METRICS.headerFont),
      createTextMeasurer(RELATION_NODE_METRICS.columnFont),
      createTextMeasurer(CONNECTOR_NODE_METRICS.font)
    ])
    if (this.isDisposed) {
      return
    }
    this.groupWidths = measureGroupWidths(this.graph, connector)
    this.texts = measureRelationTexts(this.graph, header, column)
    await this.applyLayout()
  }

  get isStepEmpty(): boolean {
    return isStepEmpty(this.stepNodes)
  }

  /** In Step mode, also adds the nodes of the selection. Returns true when the step nodes change. */
  private setSelection(selection: LineageSelection | null): boolean {
    this.selection = selection
    if (selection) {
      this.anchorNodeId = selectionNodeId(selection)
    }
    this.highlight = computeHighlight(this.graph, selection)
    return selection !== null && this.mode === 'step' && this.addStepNodes(selection)
  }

  private addStepNodes(selection: LineageSelection): boolean {
    const nodes = revealStepNodes(this.graph, this.stepNodes, selection, this.highlight)
    if (nodes === this.stepNodes) {
      return false
    }
    this.stepNodes = nodes
    return true
  }

  private async relayout() {
    await this.ready
    await this.applyLayout()
  }

  /**
   * Expands a collapsed relation and selects it. Collapses the expanded relation and keeps the selection.
   * Resolves when the layout is shown.
   */
  async toggleRelation(relation: number): Promise<void> {
    if (this.expanded === relation) {
      this.expanded = null
      return
    }
    this.expanded = relation
    if (this.setSelection({ kind: 'relation', relation })) {
      await this.relayout()
    }
  }

  /** Selects a connector group and traces the lineage of its relations. Resolves when the layout is shown. */
  async selectGroup(group: number): Promise<void> {
    this.expanded = null
    if (this.setSelection({ kind: 'group', group })) {
      await this.relayout()
    }
  }

  /** Selects a column, shows its lineage columns in every node and expands its relation. Resolves when the layout is shown. */
  async selectColumn(relation: number, column: number): Promise<void> {
    this.expanded = relation
    const isStepChanged = this.setSelection({ kind: 'column', relation, column })
    const marks = this.highlight.columns!
    const isColumnsChanged = this.setShownColumns(marks.map((mark) => (mark === Mark.None ? 0 : 1)))
    if (isStepChanged || isColumnsChanged) {
      await this.relayout()
    }
  }

  /** In Step mode, adds a relation and the nodes attached to it, and does not change the selection. */
  async revealRelation(relation: number): Promise<void> {
    if (this.mode === 'step' && this.addStepNodes({ kind: 'relation', relation })) {
      await this.relayout()
    }
  }

  /** Clears the selection and the nodes of Step mode. */
  async clearStep(): Promise<void> {
    this.stepNodes = emptyStepNodes(this.graph)
    this.expanded = null
    this.setSelection(null)
    this.setShownColumns(null)
    await this.relayout()
  }

  /** Handles Esc and a click on the background. Collapses the expanded relation, or else clears the selection. */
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
    if (this.setShownColumns(null)) {
      await this.relayout()
    }
  }

  /** Returns true when the columns change. */
  private setShownColumns(columns: Uint8Array | null): boolean {
    if (isSameColumns(this.shownColumns, columns)) {
      return false
    }
    this.shownColumns = columns
    return true
  }

  /**
   * Sets the mode, clears a selection that the new mode hides, starts the layout if needed.
   * Step mode also shows the nodes of the selection.
   */
  async setMode(mode: LineageMode): Promise<void> {
    this.mode = mode
    const selected = this.selection
    if (mode === 'step' && selected) {
      this.addStepNodes(selected)
    }
    const isLocalViewSelected =
      selected !== null &&
      selected.kind !== 'group' &&
      this.graph.kinds[selected.relation] === 'local_view'
    if (mode === 'simple' && isLocalViewSelected) {
      await this.clearSelection()
    }
    await this.relayout()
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
    const show = (layout: LineageLayout) => {
      this.layout = layout
      this.layoutMode = mode
    }
    if (mode === 'simple') {
      show(buildSimpleLayout(this.graph, sizes, this.groupWidths))
      return
    }
    const stepNodes = mode === 'step' ? this.stepNodes : undefined
    if (stepNodes && isStepEmpty(stepNodes)) {
      this.layout = null
      this.layoutMode = null
      return
    }
    const key = this.cacheKey === undefined ? undefined : `${this.cacheKey}:full`
    const isCached = key !== undefined && shownColumns === null && !stepNodes
    const cached = isCached ? fullLayoutCache.get(key) : undefined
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
      const graphLayout = await this.layoutClient.layout(
        buildFullLayoutInput(this.graph, sizes, this.groupWidths, stepNodes),
        abort.signal
      )
      const layout = {
        ...graphLayout,
        rowOnlyEdgeIds: fullRowOnlyEdgeIds(this.graph)
      }
      if (run !== this.layoutRun) {
        return
      }
      if (isCached) {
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
