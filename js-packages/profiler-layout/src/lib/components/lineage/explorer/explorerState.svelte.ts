import { untrack } from 'svelte'
import {
  createModel,
  type Direction,
  findRelation,
  neighbors,
  reach,
  routeBetween
} from '../../../functions/lineage/explorer/model'
import {
  allScene,
  FIRST_COUNT,
  focusScene,
  GRAPH_LIMIT,
  type Limits,
  MORE_COUNT,
  overviewScene,
  type Placement,
  pathScene,
  type Scene,
  sideKey
} from '../../../functions/lineage/explorer/scene'
import type { LineageGraph, RelationKind } from '../../../functions/lineage/types'

export type PanelSide = 'up' | 'down' | 'columns' | 'sql'
export type BrowseKind = 'all' | RelationKind

/** What the explorer shows. All fields are names, so a link still works after a change of the program. */
export interface LineageLocation {
  /** The table or view that the graph explains. Without it, the explorer shows the overview. */
  at?: string
  /** The column that the graph explains. */
  column?: string
  /** The item in the side panel, if it is not the one that the graph explains. */
  selected?: string
  selectedColumn?: string
  side?: PanelSide
  /** Shows all views instead of the overview. */
  all?: boolean
  /** Shows the list next to the graph. */
  browse?: BrowseKind
}

export interface Item {
  relation: number
  column: number | null
}

const MORE_COLUMNS = 25

/** The state of the explorer. The location is in the URL. The rest is lost when the user leaves the page. */
export class LineageExplorerState {
  readonly graph: LineageGraph
  readonly model
  /** Space for the graph, px. */
  width = $state(0)
  columnFilter = $state('')
  hasConditions = $state(false)
  unfolded = $state.raw<ReadonlySet<number>>(new Set())
  /** Changes when the graph starts again, so that the view fits it. */
  epoch = $state(0)

  #getLocation: () => LineageLocation
  #navigate: (location: LineageLocation) => void
  #limits = $state.raw<Limits>({})
  #expanded = $state.raw<ReadonlySet<string>>(new Set())
  #links = $state.raw<readonly (readonly [number, number, Direction])[]>([])
  #previous = $state<number | null>(null)
  #columnLimit = $state(FIRST_COUNT)
  #placement: Placement = new Map()
  #lastFocus: Item | null = null

  constructor(
    graph: LineageGraph,
    getLocation: () => LineageLocation,
    navigate: (location: LineageLocation) => void
  ) {
    this.graph = graph
    this.model = createModel(graph)
    this.#getLocation = getLocation
    this.#navigate = navigate
    $effect.pre(() => {
      const { focus, selected } = this
      untrack(() => this.#follow(focus, selected))
    })
  }

  location = $derived.by(() => this.#getLocation())
  side = $derived.by((): PanelSide => this.location.side ?? 'up')
  isAll = $derived.by(() => this.canShowAll && this.location.all === true)
  /** The item that the graph explains. */
  focus = $derived.by(() => this.#find(this.location.at, this.location.column))
  /** The other item that the user looks at. */
  selected = $derived.by(() => {
    const item = this.#find(this.location.selected, this.location.selectedColumn)
    const { focus } = this
    const isFocus = item?.relation === focus?.relation && item?.column === focus?.column
    return isFocus || (!focus && !this.isAll) ? null : item
  })
  /** The item of the side panel. */
  subject = $derived.by(() => this.selected ?? this.focus)

  get canShowAll() {
    return this.model.intermediates.length <= GRAPH_LIMIT
  }

  scene = $derived.by((): Scene => {
    void this.epoch
    const { focus, selected, model } = this
    if (!focus) {
      return this.isAll
        ? allScene(model, selected?.relation ?? null)
        : overviewScene(model, this.#limits)
    }
    if (focus.column !== null) {
      return pathScene(model, {
        relation: focus.relation,
        column: focus.column,
        selected,
        hasConditions: this.hasConditions,
        unfolded: this.unfolded,
        width: this.width
      })
    }
    return focusScene(model, {
      focus: focus.relation,
      selected: selected?.relation ?? null,
      previous: this.#previous,
      placement: this.#placement,
      expanded: this.#expanded,
      links: this.#links,
      limits: this.#limits,
      columnFilter: this.columnFilter,
      columnLimit: this.#columnLimit
    })
  })

  /** Two scenes with the same key keep the view, so that the user keeps their place. */
  viewKey = $derived.by(() =>
    [
      this.epoch,
      this.focus === null,
      this.focus?.column ?? '',
      this.isAll,
      this.hasConditions,
      this.scene.path?.foldKey ?? ''
    ].join('|')
  )

  /** True if the user added relations to the graph. */
  get isGrown() {
    return this.#expanded.size > 0 || this.#links.length > 0
  }

  #find(name: string | undefined, column: string | undefined): Item | null {
    const relation = findRelation(this.graph, name)
    if (relation === null) {
      return null
    }
    const index = column === undefined ? -1 : this.graph.columns[relation].indexOf(column)
    return { relation, column: index < 0 ? null : index }
  }

  #reset() {
    this.#limits = {}
    this.#expanded = new Set()
    this.#links = []
    this.#previous = null
    this.#columnLimit = FIRST_COUNT
    this.#placement = new Map()
    this.columnFilter = ''
    this.hasConditions = false
    this.unfolded = new Set()
    this.epoch++
  }

  /** Changes the graph when the location changes, also with the Back button. */
  #follow(focus: Item | null, selected: Item | null) {
    const last = this.#lastFocus
    this.#lastFocus = focus
    if (last?.column !== focus?.column) {
      this.unfolded = new Set()
    }
    if (last?.relation !== focus?.relation) {
      const isOnGraph =
        last?.column === null && focus?.column === null && this.#placement.has(focus.relation)
      if (last && isOnGraph) {
        // The graph stays, so the user keeps their place.
        this.#expanded = new Set([
          ...this.#expanded,
          sideKey(last.relation, 'up'),
          sideKey(last.relation, 'down')
        ])
        this.#previous = last.relation
        this.#columnLimit = FIRST_COUNT
        this.columnFilter = ''
      } else if (last || this.isGrown) {
        this.#reset()
      }
    }
    if (focus?.column === null && selected) {
      this.#reveal(focus.relation, selected.relation)
    }
  }

  /** Adds only the relations on the route, so one click never fills the graph. */
  #reveal(focus: number, relation: number) {
    const isShown = this.scene.nodes.some((n) => 'relation' in n && n.relation === relation)
    const route = isShown ? null : routeBetween(this.graph, focus, relation)
    if (route) {
      const { path, direction } = route
      const links = path.slice(1).map((r, k) => [path[k], r, direction] as const)
      this.#links = [...this.#links, ...links]
    }
  }

  go(change: Partial<LineageLocation>) {
    this.#navigate({ ...this.location, ...change })
  }

  #columnName(item: Item) {
    return item.column === null ? undefined : this.graph.columns[item.relation][item.column]
  }

  /** Makes the item the one that the graph explains. */
  show(relation: number, column: number | null = null) {
    this.go({
      at: this.graph.names[relation],
      column: this.#columnName({ relation, column }),
      selected: undefined,
      selectedColumn: undefined,
      all: undefined,
      side: column !== null && this.side === 'columns' ? undefined : this.location.side
    })
  }

  #select(item: Item | null) {
    this.go({
      selected: item ? this.graph.names[item.relation] : undefined,
      selectedColumn: item ? this.#columnName(item) : undefined,
      side: item && item.column !== null && this.side === 'columns' ? undefined : this.location.side
    })
  }

  clearSelection() {
    if (this.selected) {
      this.#select(null)
    }
  }

  /** Selects a relation in place. It becomes the focus only if the graph does not contain it. */
  pick(relation: number) {
    const { focus, selected } = this
    if (!focus) {
      if (!this.isAll) {
        this.show(relation)
      } else if (selected?.relation !== relation) {
        this.#select({ relation, column: null })
      }
      return
    }
    if (relation === focus.relation && selected?.relation !== relation) {
      this.#select(null)
      return
    }
    const isOnGraph =
      focus.column === null
        ? relation === focus.relation || routeBetween(this.graph, focus.relation, relation) !== null
        : this.scene.path!.levels.has(relation)
    if (isOnGraph) {
      this.#select(relation === focus.relation ? null : { relation, column: null })
    } else {
      this.show(relation)
    }
  }

  /** Selects a column on the path of the current column, else shows its own path. */
  pickColumn(relation: number, column: number) {
    const { focus, scene } = this
    const cell = this.graph.columnOffset[relation] + column
    if (!focus || focus.column === null || !scene.path?.trace.cells.has(cell)) {
      this.show(relation, column)
      return
    }
    const isFocus = relation === focus.relation && column === focus.column
    this.#select(isFocus ? null : { relation, column })
  }

  /** Goes from the list to an item, and keeps the graph if the item is on it. */
  jump(relation: number) {
    const isShown = this.scene.nodes.some((n) => n.type === 'relation' && n.relation === relation)
    if (this.focus?.column === null && isShown) {
      this.pick(relation)
    } else {
      this.show(relation)
    }
  }

  home() {
    this.#navigate({ browse: this.location.browse })
  }

  /** One level back: the selection, then the column, then the relation. */
  up() {
    if (this.selected) {
      this.#select(null)
    } else if (this.focus && this.focus.column !== null) {
      this.go({ column: undefined })
    } else {
      this.home()
    }
  }

  toggleSide(relation: number, direction: Direction) {
    const key = sideKey(relation, direction)
    const next = new Set(this.#expanded)
    if (!next.delete(key)) {
      next.add(key)
    }
    this.#expanded = next
  }

  showMore(key: string) {
    this.#limits = { ...this.#limits, [key]: (this.#limits[key] ?? FIRST_COUNT) + MORE_COUNT }
  }

  showMoreColumns() {
    this.#columnLimit += MORE_COLUMNS
  }

  unfold(levels: number[]) {
    this.unfolded = new Set([...this.unfolded, ...levels])
  }

  fold() {
    this.unfolded = new Set()
    this.clearSelection()
  }

  tidy() {
    this.#reset()
    this.clearSelection()
  }

  /** Shows everything on one side of the focus. */
  expandAll(direction: Direction) {
    const { focus } = this
    if (!focus) {
      return
    }
    const next = new Set(this.#expanded)
    for (const relation of reach(this.graph, focus.relation, direction).keys()) {
      if (neighbors(this.graph, relation, direction).length) {
        next.add(sideKey(relation, direction))
      }
    }
    this.#expanded = next
  }
}
