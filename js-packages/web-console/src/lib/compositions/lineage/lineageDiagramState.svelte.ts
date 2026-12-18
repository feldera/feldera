import { createTextMeasurer, type GraphLayout, type LayoutClient } from 'virtual-flow'
import { buildFullLayoutInput } from '#lib/functions/lineage/fullLayout.ts'
import { measureRelationSizes, RELATION_NODE_METRICS } from '#lib/functions/lineage/nodeSize.ts'
import { computeHighlight } from '#lib/functions/lineage/reach.ts'
import { buildSimpleLayout } from '#lib/functions/lineage/simpleLayout.ts'
import type {
  LineageGraph,
  LineageHighlight,
  LineageMode,
  LineageSelection,
  RelationSizes
} from '#lib/functions/lineage/types.ts'

const FULL_LAYOUT_CACHE_SIZE = 3
/** Full layouts by key, oldest first. */
const fullLayoutCache = new Map<string, GraphLayout>()

const cacheFullLayout = (key: string, layout: GraphLayout) => {
  fullLayoutCache.delete(key)
  fullLayoutCache.set(key, layout)
  while (fullLayoutCache.size > FULL_LAYOUT_CACHE_SIZE) {
    fullLayoutCache.delete(fullLayoutCache.keys().next().value!)
  }
}

/** Mode, selection, highlight and layout of one lineage diagram. */
export class LineageDiagramState {
  mode = $state<LineageMode>('simple')
  selection = $state.raw<LineageSelection | null>(null)
  highlight = $state.raw<LineageHighlight>(null as unknown as LineageHighlight)
  /** Null while the sizes are measured or the Full layout runs. */
  layout = $state.raw<GraphLayout | null>(null)
  layoutError = $state<string | null>(null)

  private sizes: RelationSizes | null = null
  private simpleLayout: GraphLayout | null = null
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
    this.sizes = measureRelationSizes(this.graph, header, column)
    this.simpleLayout = buildSimpleLayout(this.graph, this.sizes)
    await this.applyLayout()
  }

  select(selection: LineageSelection | null) {
    this.selection = selection
    this.highlight = computeHighlight(this.graph, selection)
  }

  /** Sets the mode, clears a selection that the new mode hides, starts the layout if needed. */
  async setMode(mode: LineageMode): Promise<void> {
    this.mode = mode
    const selected = this.selection
    if (mode === 'simple' && selected && this.graph.kinds[selected.relation] === 'local_view') {
      this.select(null)
    }
    await this.ready
    await this.applyLayout()
  }

  private async applyLayout() {
    const sizes = this.sizes
    if (!sizes || this.isDisposed) {
      return
    }
    const run = ++this.layoutRun
    this.abort?.abort()
    this.abort = null
    this.layoutError = null
    if (this.mode === 'simple') {
      this.layout = this.simpleLayout
      return
    }
    const key = `${this.cacheKey}:full`
    const cached = fullLayoutCache.get(key)
    if (cached) {
      this.layout = cached
      return
    }
    this.layout = null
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
      cacheFullLayout(key, layout)
      this.layout = layout
    } catch (e) {
      if (run === this.layoutRun && !(e instanceof DOMException && e.name === 'AbortError')) {
        this.layoutError = e instanceof Error ? e.message : String(e)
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
