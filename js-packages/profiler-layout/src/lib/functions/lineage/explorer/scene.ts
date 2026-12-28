import {
  connected,
  type Direction,
  flowDepth,
  type LineageModel,
  neighbors,
  reach,
  routeBetween
} from './model'
import { type ColumnTrace, columnId, columnLabel, strongestLabel, traceColumn } from './trace'

/** Sizes in px at zoom 1. The node components use the same values. */
export const SIZE = {
  cardWidth: 256,
  headHeight: 48,
  rowHeight: 27,
  /** Vertical distance between two cards of the lineage of a relation. */
  pitch: 60,
  layerGap: 130,
  moreHeight: 32,
  hubGap: 150,
  /** Column paths use slim cards, so that about five steps fit at a readable size. */
  pathWidth: 188,
  pathGap: 44,
  pathRowHeight: 42,
  foldWidth: 84,
  foldHeight: 52
} as const

/** Relations that a side shows at first, and that each "Show more" adds. */
export const FIRST_COUNT = 8
export const MORE_COUNT = 10
/** Above this count, a side offers only the list. */
export const GRAPH_LIMIT = 30
/** Below this zoom, the text of a column path is hard to read. */
export const READABLE_ZOOM = 0.9

/** `focus`: the relation or column that the graph explains. `selected`: the one in the side panel. */
export type Tone = 'base' | 'focus' | 'selected' | 'lit' | 'dim'

interface NodeBox {
  id: string
  x: number
  y: number
  width: number
  height: number
}

export interface FocusColumns {
  /** True if the relation has enough columns for a filter. */
  hasFilter: boolean
  shown: { column: number; label: string | null }[]
  hiddenCount: number
}

export interface PathRow {
  column: number
  label: string | null
  tone: 'base' | 'selected' | 'dim'
  height: number
}

export type SceneNode = NodeBox &
  (
    | {
        type: 'relation'
        relation: number
        tone: Tone
        /** The button that shows or hides the next step. */
        expand?: { direction: Direction; isOpen: boolean; hiddenCount: number }
        isPrevious?: boolean
        columns?: FocusColumns
        usage?: Usage
      }
    | { type: 'path'; relation: number; tone: Tone; rows: PathRow[] }
    | { type: 'hub'; marks: HubMarks }
    | { type: 'fold'; levels: number[]; relations: number[]; isCopyOnly: boolean }
    | { type: 'more'; key: string; shown: number; total: number; browse: BrowseTarget }
  )

/** On the overview: how many output views a table feeds, or how many tables an output view uses. */
export type Usage = { count: number; total: number }

/** What "Browse all" opens: the list of a kind, or one side of a relation in the panel. */
export type BrowseTarget = { kind: 'table' | 'view' } | { relation: number; direction: Direction }

export interface SceneEdge {
  id: string
  /** The relations at the ends. Null for the box of intermediate views. */
  from: number | null
  to: number | null
  x1: number
  y1: number
  x2: number
  y2: number
  tone: 'base' | 'lit' | 'dim' | 'condition'
  /** The relation only decides which rows the view has, so the line is dashed. */
  isRowOnly?: boolean
}

export interface Scene {
  nodes: SceneNode[]
  edges: SceneEdge[]
  /** True if a hover shows what a relation connects to. */
  hasHover: boolean
  path?: {
    trace: ColumnTrace
    /** Relation to its step on the path. */
    levels: Map<number, number>
    /** Identifies the folded steps. */
    foldKey: string
  }
}

const HEAD_MIDDLE = SIZE.headHeight / 2

const edgeBetween = (
  from: SceneNode,
  to: SceneNode,
  tone: SceneEdge['tone'] = 'base'
): SceneEdge => ({
  id: `${from.id}>${to.id}`,
  from: 'relation' in from ? from.relation : null,
  to: 'relation' in to ? to.relation : null,
  x1: from.x + from.width,
  y1: from.y + HEAD_MIDDLE,
  x2: to.x,
  y2: to.y + HEAD_MIDDLE,
  tone
})

type RelationNode = Extract<SceneNode, { type: 'relation' }>

/** An edge between two relation cards. */
const relationEdge = (
  model: LineageModel,
  from: RelationNode,
  to: RelationNode,
  tone: SceneEdge['tone'] = 'base'
): SceneEdge => ({
  ...edgeBetween(from, to, tone),
  isRowOnly: !model.valuePairs.has(`${from.relation}:${to.relation}`)
})

const relationCard = (
  relation: number,
  x: number,
  y: number,
  tone: Tone = 'base'
): RelationNode => ({
  id: `r${relation}`,
  type: 'relation',
  relation,
  tone,
  x,
  y,
  width: SIZE.cardWidth,
  height: SIZE.headHeight
})

const moreNode = (
  key: string,
  x: number,
  y: number,
  shown: number,
  total: number,
  browse: BrowseTarget
): SceneNode[] =>
  shown >= total
    ? []
    : [
        {
          id: `more-${key}`,
          type: 'more',
          key,
          x,
          y,
          width: SIZE.cardWidth,
          height: SIZE.moreHeight,
          shown,
          total,
          browse
        }
      ]

/** The marks in the box of intermediate views: one for each view, column by column in flow order. */
export interface HubMarks {
  width: number
  height: number
  radius: number
  marks: { relation: number; x: number; y: number; width: number; height: number }[]
}

const HUB_PADDING = 14
const HUB_TEXT_HEIGHT = 96

const hubMarks = (relations: number[]): HubMarks => {
  const isDense = relations.length > 60
  const [size, gap] = isDense ? [4, 2] : [16, 6]
  const width = SIZE.cardWidth - 2 * HUB_PADDING
  const columns = isDense
    ? Math.floor((width + gap) / (size + gap))
    : Math.min(10, Math.ceil(Math.sqrt(relations.length * 2)))
  const rows = Math.ceil(relations.length / columns)
  const markWidth = isDense ? size : (width + gap) / columns - gap
  return {
    width,
    height: rows * (size + gap) - gap,
    radius: isDense ? 1 : 3,
    marks: relations.map((relation, k) => ({
      relation,
      x: Math.floor(k / rows) * (markWidth + gap),
      y: (k % rows) * (size + gap),
      width: markWidth,
      height: size
    }))
  }
}

export interface Limits {
  readonly [key: string]: number | undefined
}

/** Tables on the left, output views on the right, and one box for all views between them. */
const usageOf = (model: LineageModel, relation: number): Usage | undefined => {
  const { graph, tables, outputs, outputsFed } = model
  if (graph.kinds[relation] === 'table') {
    return outputs.length ? { count: outputsFed[relation], total: outputs.length } : undefined
  }
  const sources = [...reach(graph, relation, 'up').keys()]
  const count = sources.filter((r) => graph.kinds[r] === 'table').length
  return tables.length ? { count, total: tables.length } : undefined
}

export const overviewScene = (model: LineageModel, limits: Limits): Scene => {
  const { graph, tables, outputs, intermediates } = model
  const hasHub = intermediates.length > 0
  const step = SIZE.cardWidth + SIZE.hubGap
  const outputX = hasHub ? 2 * step : step
  const side = (relations: number[], key: 'table' | 'view', x: number) => {
    const shown = Math.min(limits[key] ?? FIRST_COUNT, relations.length)
    const cards = relations.slice(0, shown).map((r, k) => ({
      ...relationCard(r, x, k * SIZE.pitch),
      usage: usageOf(model, r)
    }))
    const y = shown * SIZE.pitch
    return { cards, more: moreNode(key, x, y, shown, relations.length, { kind: key }) }
  }
  const left = side(tables, 'table', 0)
  const right = side(outputs, 'view', tables.length || hasHub ? outputX : 0)
  const nodes: SceneNode[] = [...left.cards, ...right.cards, ...left.more, ...right.more]
  if (!hasHub) {
    const edges = left.cards.flatMap((from) =>
      right.cards
        .filter((to) => neighbors(graph, to.relation, 'up').includes(from.relation))
        .map((to) => relationEdge(model, from, to))
    )
    return { nodes, edges, hasHover: true }
  }
  const marks = hubMarks(intermediates)
  const height = marks.height + HUB_TEXT_HEIGHT
  // The box stays in place when a side shows more.
  const rows = Math.min(FIRST_COUNT, Math.max(tables.length, outputs.length, 1))
  const y = (rows * SIZE.pitch - 12 - height) / 2
  const hub: SceneNode = {
    id: 'hub',
    type: 'hub',
    x: step,
    y,
    width: SIZE.cardWidth,
    height,
    marks
  }
  // The lines spread along the edge of the box, so that each one can be followed.
  const spread = (k: number, count: number) => y + (height * (k + 1)) / (count + 1)
  const isUsed = (card: RelationNode, direction: Direction) =>
    neighbors(graph, card.relation, direction).length > 0
  const edges = [
    ...left.cards.map((card, k) => ({
      ...edgeBetween(card, hub),
      y2: spread(k, left.cards.length),
      isShown: isUsed(card, 'down')
    })),
    ...right.cards.map((card, k) => ({
      ...edgeBetween(hub, card),
      y1: spread(k, right.cards.length),
      isShown: isUsed(card, 'up')
    }))
  ]
    .filter((edge) => edge.isShown)
    .map(({ isShown: _, ...edge }) => edge)
  return { nodes: [...nodes, hub], edges, hasHover: true }
}

/** Places nodes in columns by their distance from the sources, and orders each column to cross fewer lines. */
const layered = (ids: number[], pairs: [number, number][], heightOf: (id: number) => number) => {
  const up = new Map<number, number[]>(ids.map((id) => [id, []]))
  const down = new Map<number, number[]>(ids.map((id) => [id, []]))
  for (const [from, to] of pairs) {
    up.get(to)!.push(from)
    down.get(from)!.push(to)
  }
  const indexOf = new Map(ids.map((id, i) => [id, i]))
  const depth = flowDepth(ids.length, (i) => up.get(ids[i])!.map((id) => indexOf.get(id)!))
  const levels = new Map(ids.map((id, i) => [id, depth[i]]))
  const columns: number[][] = []
  ids.forEach((id, i) => {
    ;(columns[depth[i]] ??= []).push(id)
  })
  const y = new Map<number, number>()
  const GAP = 14
  const place = () => {
    for (const column of columns) {
      let top = -(column.reduce((sum, id) => sum + heightOf(id) + GAP, -GAP) / 2)
      for (const id of column) {
        y.set(id, top)
        top += heightOf(id) + GAP
      }
    }
  }
  place()
  for (let pass = 0; pass < 6; pass++) {
    for (const column of pass % 2 ? columns.toReversed() : columns) {
      const mean = new Map(
        column.map((id) => {
          const near = [...up.get(id)!, ...down.get(id)!]
          const sum = near.reduce((total, other) => total + y.get(other)!, 0)
          return [id, near.length ? sum / near.length : y.get(id)!]
        })
      )
      column.sort((a, b) => mean.get(a)! - mean.get(b)!)
      place()
    }
  }
  return { levels, y, columns }
}

const pairsAmong = (model: LineageModel, relations: number[]): [number, number][] => {
  const shown = new Set(relations)
  return relations.flatMap((to) =>
    [...neighbors(model.graph, to, 'up')]
      .filter((from) => shown.has(from))
      .map((from): [number, number] => [from, to])
  )
}

/** Every table and view. Only for a program with few intermediate views. */
export const allScene = (model: LineageModel, selected: number | null): Scene => {
  const relations = Array.from({ length: model.graph.relationCount }, (_, i) => i)
  const pairs = pairsAmong(model, relations)
  const { levels, y } = layered(relations, pairs, () => SIZE.headHeight)
  const lit = selected === null ? null : connected(model.graph, selected)
  const cards = relations.map((r) =>
    relationCard(
      r,
      levels.get(r)! * (SIZE.cardWidth + SIZE.layerGap),
      y.get(r)!,
      !lit ? 'base' : r === selected ? 'selected' : lit.has(r) ? 'lit' : 'dim'
    )
  )
  const edges = pairs.map(([from, to]) =>
    relationEdge(
      model,
      cards[from],
      cards[to],
      !lit ? 'base' : lit.has(from) && lit.has(to) ? 'lit' : 'dim'
    )
  )
  return { nodes: cards, edges, hasHover: !lit }
}

/**
 * The place of each relation on the graph of one focus. When the graph grows, the focus stays, and
 * another relation moves only if a line would go backwards without the move.
 */
export type Placement = Map<number, { level: number; y: number }>

export interface FocusOptions {
  focus: number
  selected: number | null
  previous: number | null
  placement: Placement
  /** `${relation}:${direction}` of the relations that show their next step. */
  expanded: ReadonlySet<string>
  /** Single relations that a selection added, as [neighbor, relation, direction from the neighbor]. */
  links: readonly (readonly [number, number, Direction])[]
  limits: Limits
  columnFilter: string
  columnLimit: number
}

export const sideKey = (relation: number, direction: Direction) => `${relation}:${direction}`

const focusColumns = (model: LineageModel, options: FocusOptions): FocusColumns => {
  const names = model.graph.columns[options.focus]
  const query = options.columnFilter.trim().toLowerCase()
  const matches = names.flatMap((name, column) =>
    name.toLowerCase().includes(query) ? [column] : []
  )
  return {
    hasFilter: names.length > FIRST_COUNT,
    shown: matches
      .slice(0, options.columnLimit)
      .map((column) => ({ column, label: columnLabel(model, options.focus, column) })),
    hiddenCount: Math.max(0, matches.length - options.columnLimit)
  }
}

/** What `start` reaches along the pairs, with `start`. */
const walk = (pairs: [number, number][], start: number, direction: Direction) => {
  const next = new Map<number, number[]>()
  for (const [from, to] of pairs) {
    const [key, value] = direction === 'down' ? [from, to] : [to, from]
    if (!next.has(key)) {
      next.set(key, [])
    }
    next.get(key)!.push(value)
  }
  const seen = new Set([start])
  for (const relation of seen) {
    for (const other of next.get(relation) ?? []) {
      seen.add(other)
    }
  }
  return seen
}

/** The relations on all ways along the pairs from one relation to another. */
const between = (pairs: [number, number][], from: number, to: number) => {
  const up = walk(pairs, to, 'up')
  return new Set([...walk(pairs, from, 'down')].filter((relation) => up.has(relation)))
}

/**
 * The relations that must move away from the focus, with their new level, so that each line goes from
 * left to right. The line that closes a cycle still goes back.
 */
const forwardLevels = (
  pairs: [number, number][],
  visible: ReadonlySet<number>,
  focus: number,
  placement: Placement
) => {
  const ids = [...visible]
  const indexOf = new Map(ids.map((id, i) => [id, i]))
  const up: number[][] = ids.map(() => [])
  for (const [from, to] of pairs) {
    up[indexOf.get(to)!].push(indexOf.get(from)!)
  }
  const depths = flowDepth(ids.length, (i) => up[i])
  const depth = (id: number) => depths[indexOf.get(id)!]
  const forward = pairs.filter(([from, to]) => depth(from) < depth(to))
  // A relation in a cycle with the focus is a source and a result, and stays on its side.
  const results = walk(pairs, focus, 'down')
  const home = placement.get(focus)!.level
  const sources = new Set(
    [...walk(pairs, focus, 'up')].filter(
      (id) => id === focus || !results.has(id) || placement.get(id)!.level < home
    )
  )
  const levels = new Map(ids.map((id) => [id, placement.get(id)!.level]))
  // What the focus is built from moves left, nearest to the focus first.
  for (const [from, to] of forward.toSorted((a, b) => depth(b[0]) - depth(a[0]))) {
    if (sources.has(to) && sources.has(from) && from !== focus) {
      levels.set(from, Math.min(levels.get(from)!, levels.get(to)! - 1))
    }
  }
  // Everything else moves right.
  for (const [from, to] of forward.toSorted((a, b) => depth(a[1]) - depth(b[1]))) {
    if (!sources.has(to)) {
      levels.set(to, Math.max(levels.get(to)!, levels.get(from)! + 1))
    }
  }
  return [...levels].filter(([id, level]) => level !== placement.get(id)!.level)
}

/** One table or view with its columns, what it reads on the left, and what reads it on the right. */
export const focusScene = (model: LineageModel, options: FocusOptions): Scene => {
  const { graph } = model
  const { focus, selected, placement, limits } = options
  if (!placement.has(focus)) {
    placement.set(focus, { level: 0, y: 0 })
  }
  const visible = new Set([focus])
  const overflow = new Map<
    string,
    { relation: number; direction: Direction; shown: number; total: number }
  >()

  /** Puts the relation in the free place of the level nearest to `wanted`. */
  const put = (relation: number, level: number, wanted: number) => {
    const used = [...placement.values()].filter((p) => p.level === level).map((p) => p.y)
    for (let k = 0; ; k++) {
      const y = wanted + (k % 2 ? 1 : -1) * Math.ceil(k / 2) * SIZE.pitch
      if (used.every((other) => Math.abs(other - y) >= SIZE.pitch)) {
        placement.set(relation, { level, y })
        return
      }
    }
  }
  const place = (relation: number, level: number, wanted: number) => {
    if (!placement.has(relation)) {
      put(relation, level, wanted)
    }
  }
  const nextLevel = (relation: number, direction: Direction) =>
    placement.get(relation)!.level + (direction === 'up' ? -1 : 1)
  const expand = (relation: number, direction: Direction) => {
    const key = sideKey(relation, direction)
    const all = [...neighbors(graph, relation, direction)].sort(
      (a, b) => neighbors(graph, b, 'down').length - neighbors(graph, a, 'down').length
    )
    const shown = all.slice(0, limits[key] ?? FIRST_COUNT)
    const level = nextLevel(relation, direction)
    const y = placement.get(relation)!.y
    shown.forEach((other, k) => {
      place(other, level, y + (k - (shown.length - 1) / 2) * SIZE.pitch)
      visible.add(other)
    })
    if (shown.length < all.length) {
      overflow.set(key, { relation, direction, shown: shown.length, total: all.length })
    }
  }
  expand(focus, 'up')
  expand(focus, 'down')
  // Repeat, because an open relation can depend on one that a later step shows.
  for (let count = -1; count !== visible.size; ) {
    count = visible.size
    for (const key of options.expanded) {
      const [relation, direction] = key.split(':') as [string, Direction]
      if (visible.has(Number(relation)) && !overflow.has(key)) {
        expand(Number(relation), direction)
      }
    }
    for (const [neighbor, relation, direction] of options.links) {
      if (visible.has(neighbor)) {
        place(relation, nextLevel(neighbor, direction), placement.get(neighbor)!.y)
        visible.add(relation)
      }
    }
  }

  const pairs = pairsAmong(model, [...visible])
  for (const [relation, level] of forwardLevels(pairs, visible, focus, placement)) {
    put(relation, level, placement.get(relation)!.y)
  }

  const home = placement.get(focus)!
  const columns = focusColumns(model, options)
  const extraRows = (columns.hasFilter ? 1 : 0) + (columns.hiddenCount ? 1 : 0)
  const columnsHeight = SIZE.rowHeight * (columns.shown.length + extraRows)
  const xOf = (level: number) => level * (SIZE.cardWidth + SIZE.layerGap)
  const route =
    selected === null ? null : routeBetween(graph, focus, selected, (r) => visible.has(r))
  // Every way between the two, not only the shortest one.
  const onRoute = !route
    ? new Set<number>()
    : route.direction === 'up'
      ? between(pairs, selected!, focus)
      : between(pairs, focus, selected!)
  const cards = new Map<number, RelationNode>()
  for (const relation of visible) {
    const { level, y } = placement.get(relation)!
    if (relation === focus) {
      const card = relationCard(relation, xOf(level), y, 'focus')
      cards.set(relation, { ...card, height: card.height + columnsHeight, columns })
      continue
    }
    const direction = level < home.level ? 'up' : level > home.level ? 'down' : null
    const isOpen = direction !== null && options.expanded.has(sideKey(relation, direction))
    const hiddenCount = direction
      ? neighbors(graph, relation, direction).filter((r) => !visible.has(r)).length
      : 0
    cards.set(relation, {
      ...relationCard(
        relation,
        xOf(level),
        // Relations under the focus move down to make room for its columns.
        y + (level === home.level && y > home.y ? columnsHeight : 0),
        relation === selected ? 'selected' : onRoute.has(relation) ? 'lit' : 'base'
      ),
      ...(direction && (isOpen || hiddenCount)
        ? { expand: { direction, isOpen, hiddenCount } }
        : {}),
      isPrevious: relation === options.previous
    })
  }
  const nodes: SceneNode[] = [...cards.values()]
  for (const [key, { relation, direction, shown, total }] of overflow) {
    const x = xOf(nextLevel(relation, direction))
    const column = nodes.filter((n) => n.x === x)
    const bottom = column.length
      ? Math.max(...column.map((n) => n.y + n.height))
      : cards.get(relation)!.y - 12
    nodes.push(...moreNode(key, x, bottom + 12, shown, total, { relation, direction }))
  }
  const edges = pairs.map(([from, to]) => {
    const isLit =
      selected === null ? from === focus || to === focus : onRoute.has(from) && onRoute.has(to)
    return relationEdge(model, cards.get(from)!, cards.get(to)!, isLit ? 'lit' : 'base')
  })
  return { nodes, edges, hasHover: false }
}

export interface PathOptions {
  relation: number
  column: number
  selected: { relation: number; column: number | null } | null
  hasConditions: boolean
  /** Steps that the user opened. They never fold. */
  unfolded: ReadonlySet<number>
  /** Space for the graph, px. */
  width: number
}

/** The graph draws at most this many filters and joins. */
const CONDITION_LIMIT = 40

/** The whole path of one column, from its sources to everything that uses it. */
export const pathScene = (model: LineageModel, options: PathOptions): Scene => {
  const { graph, columnRelation } = model
  const { relation: home, selected } = options
  const trace = traceColumn(model, home, options.column)
  const conditions = options.hasConditions ? trace.conditions.slice(0, CONDITION_LIMIT) : []

  const cellsOf = new Map<number, number[]>()
  const cellsIn = (relation: number) => {
    if (!cellsOf.has(relation)) {
      cellsOf.set(relation, [])
    }
    return cellsOf.get(relation)!
  }
  for (const cell of new Set([...trace.cells.keys(), ...conditions.map((c) => c.from)])) {
    cellsIn(columnRelation[cell]).push(cell)
  }
  for (const condition of conditions) {
    cellsIn(condition.relation)
  }
  const labels = new Map<number, string>()
  for (const { to, labels: all } of trace.edges) {
    labels.set(to, strongestLabel([...all, ...(labels.has(to) ? [labels.get(to)!] : [])]))
  }
  const rowHeight = (r: number) =>
    cellsOf.get(r)!.some((cell) => labels.has(cell)) ? SIZE.pathRowHeight : SIZE.rowHeight
  const heightOf = (r: number) => SIZE.headHeight + rowHeight(r) * cellsOf.get(r)!.length

  const pairs = new Map<string, [number, number]>()
  const addPair = (from: number, to: number) => {
    if (from !== to) {
      pairs.set(`${from}:${to}`, [from, to])
    }
  }
  for (const { from, to } of trace.edges) {
    addPair(columnRelation[from], columnRelation[to])
  }
  for (const { from, relation } of conditions) {
    addPair(columnRelation[from], relation)
  }
  const { levels, y, columns } = layered([...cellsOf.keys()], [...pairs.values()], heightOf)

  const isCopyOnly = (level: number) =>
    columns[level].every((r) =>
      cellsOf.get(r)!.every((cell) => (labels.get(cell) ?? 'Copied') === 'Copied')
    )
  const folded = foldLevels({
    count: columns.length,
    home: levels.get(home)!,
    width: options.width,
    // A folded step never hides the selected item.
    isPinned: (level) =>
      options.unfolded.has(level) || (selected !== null && levels.get(selected.relation) === level),
    // Steps that only copy the column fold first, and steps with an output view fold last.
    cost: (level) =>
      columns[level].some((r) => graph.kinds[r] === 'view') ? 2 : isCopyOnly(level) ? 0 : 1
  })

  const selectedCell =
    selected && selected.column !== null
      ? columnId(model, selected.relation, selected.column)
      : null
  const own =
    selected && selected.column !== null
      ? traceColumn(model, selected.relation, selected.column)
      : null
  const ownEdges = own && new Set(own.edges.map((e) => `${e.from}:${e.to}`))
  const startCell = columnId(model, home, options.column)

  const nodes: SceneNode[] = []
  const nodeOf = new Map<number, SceneNode>()
  let x = 0
  for (const { isFold, levels: run } of levelRuns(columns.length, folded)) {
    if (isFold) {
      const relations = run.flatMap((level) => columns[level])
      const node: SceneNode = {
        id: `fold-${run[0]}`,
        type: 'fold',
        levels: run,
        relations,
        isCopyOnly: run.every(isCopyOnly),
        x,
        y: y.get(home)! + (heightOf(home) - SIZE.foldHeight) / 2,
        width: SIZE.foldWidth,
        height: SIZE.foldHeight
      }
      nodes.push(node)
      for (const r of relations) {
        nodeOf.set(r, node)
      }
      x += SIZE.foldWidth + SIZE.pathGap
      continue
    }
    for (const relation of columns[run[0]]) {
      const height = rowHeight(relation)
      const node: SceneNode = {
        id: `r${relation}`,
        type: 'path',
        relation,
        tone: relation === home ? 'focus' : relation === selected?.relation ? 'selected' : 'base',
        rows: cellsOf.get(relation)!.map((cell) => ({
          column: cell - graph.columnOffset[relation],
          label: labels.get(cell) ?? null,
          tone:
            cell === (selected ? selectedCell : startCell)
              ? 'selected'
              : own && !own.cells.has(cell)
                ? 'dim'
                : 'base',
          height
        })),
        x,
        y: y.get(relation)!,
        width: SIZE.pathWidth,
        height: heightOf(relation)
      }
      nodes.push(node)
      nodeOf.set(relation, node)
    }
    x += SIZE.pathWidth + SIZE.pathGap
  }

  const middleOf = (cell: number) => {
    const relation = columnRelation[cell]
    const node = nodeOf.get(relation)!
    return node.type === 'fold'
      ? node.y + node.height / 2
      : node.y +
          SIZE.headHeight +
          rowHeight(relation) * (cellsOf.get(relation)!.indexOf(cell) + 0.5)
  }
  // Lines to a folded step go to its box. Lines that then look the same become one.
  const edges = new Map<string, SceneEdge>()
  const addEdge = (from: number, to: number, y1: number, y2: number, tone: SceneEdge['tone']) => {
    const [a, b] = [nodeOf.get(from)!, nodeOf.get(to)!]
    const id = `${a.id}>${b.id}:${y1 - a.y}:${y2 - b.y}:${tone === 'condition' ? 'c' : 'v'}`
    if (a !== b && (!edges.has(id) || tone === 'lit')) {
      edges.set(id, { ...edgeBetween(a, b, tone), id, y1, y2 })
    }
  }
  for (const { from, to } of trace.edges) {
    const tone = !ownEdges || ownEdges.has(`${from}:${to}`) ? 'lit' : 'dim'
    addEdge(columnRelation[from], columnRelation[to], middleOf(from), middleOf(to), tone)
  }
  for (const { from, relation } of conditions) {
    const node = nodeOf.get(relation)!
    const middle = node.type === 'fold' ? node.height / 2 : HEAD_MIDDLE
    addEdge(columnRelation[from], relation, middleOf(from), node.y + middle, 'condition')
  }
  return {
    nodes,
    edges: [...edges.values()],
    hasHover: false,
    path: { trace, levels, foldKey: [...folded].sort((a, b) => a - b).join('.') }
  }
}

/** Joins the folded steps that are next to each other. */
const levelRuns = (count: number, folded: ReadonlySet<number>) => {
  const runs: { isFold: boolean; levels: number[] }[] = []
  for (let level = 0; level < count; level++) {
    const isFold = folded.has(level)
    const last = runs.at(-1)
    if (isFold && last?.isFold) {
      last.levels.push(level)
    } else {
      runs.push({ isFold, levels: [level] })
    }
  }
  return runs
}

/** Folds middle steps until the path fits the width at a readable zoom. The ends always show. */
const foldLevels = (options: {
  count: number
  home: number
  width: number
  isPinned: (level: number) => boolean
  cost: (level: number) => number
}): Set<number> => {
  const { count, home, cost } = options
  const folded = new Set<number>()
  const pathWidth = () =>
    levelRuns(count, folded).reduce(
      (sum, run) => sum + (run.isFold ? SIZE.foldWidth : SIZE.pathWidth) + SIZE.pathGap,
      -SIZE.pathGap
    )
  const MARGIN = 48
  const candidates = Array.from({ length: count }, (_, level) => level)
    .filter((level) => level > 0 && level < count - 1 && level !== home)
    .filter((level) => !options.isPinned(level))
    .sort((a, b) => cost(a) - cost(b) || Math.abs(b - home) - Math.abs(a - home))
  for (const level of candidates) {
    if (pathWidth() + MARGIN <= options.width / READABLE_ZOOM) {
      break
    }
    folded.add(level)
  }
  return folded
}
