<!--
  @component
  The side panel: where the current item comes from, what it affects, its columns and its SQL.
-->
<script lang="ts">
  import { reach, routeBetween } from '../../../functions/lineage/explorer/model'
  import { GRAPH_LIMIT } from '../../../functions/lineage/explorer/scene'
  import { statementAt } from '../../../functions/lineage/explorer/statements'
  import { formatCount, plural } from '../../../functions/lineage/explorer/summary'
  import { columnLabel, columnName, traceColumn } from '../../../functions/lineage/explorer/trace'
  import type { SourceSpan } from '../../../functions/lineage/types'
  import type { Item, LineageExplorerState, PanelSide } from './explorerState.svelte'
  import { connectorsOf, kindIcon, kindName, relationSubtitle, transportName } from './relationText'

  let {
    explorer,
    item,
    code,
    onrevealspan
  }: {
    explorer: LineageExplorerState
    item: Item
    /** The SQL program that the lineage describes. */
    code: string | null
    onrevealspan?: (span: SourceSpan) => void
  } = $props()

  /** Rows in a list before "Show more". */
  const ROWS = 50

  const graph = $derived(explorer.graph)
  const model = $derived(explorer.model)
  const relation = $derived(item.relation)
  const column = $derived(item.column)
  const kind = $derived(graph.kinds[relation])
  // A column has no list of columns.
  const side = $derived<PanelSide>(
    column !== null && explorer.side === 'columns' ? 'up' : explorer.side
  )
  let filter = $state('')
  let limit = $state(ROWS)
  $effect.pre(() => {
    void relation
    void column
    void side
    filter = ''
    limit = ROWS
  })
  const matches = (text: string) => text.toLowerCase().includes(filter.trim().toLowerCase())

  const upstream = $derived(reach(graph, relation, 'up'))
  const downstream = $derived(reach(graph, relation, 'down'))
  const trace = $derived(column === null ? null : traceColumn(model, relation, column))
  const cellsOn = (wanted: number) =>
    trace ? [...trace.cells].filter(([, s]) => s === wanted).map(([cell]) => cell) : []
  const sources = $derived(
    cellsOn(-1).filter((c) => graph.kinds[model.columnRelation[c]] === 'table')
  )
  const users = $derived(cellsOn(1))
  const rowsAffected = $derived(trace ? [...trace.rowsAffected] : [])
  /** The upstream steps, grouped by the column that they make. */
  const steps = $derived.by(() => {
    const groups = new Map<number, { labels: Set<string>; from: Set<string> }>()
    for (const step of trace?.steps ?? []) {
      const group = groups.get(step.to) ?? { labels: new Set(), from: new Set() }
      for (const label of step.labels) {
        group.labels.add(label)
      }
      group.from.add(columnName(model, step.from))
      groups.set(step.to, group)
    }
    return [...groups]
  })

  const tabs = $derived<{ value: PanelSide; label: string; count?: number }[]>(
    column === null
      ? [
          { value: 'up', label: 'Comes from', count: upstream.size },
          { value: 'down', label: 'Affects', count: downstream.size },
          { value: 'columns', label: 'Columns', count: graph.columns[relation].length },
          { value: 'sql', label: 'SQL' }
        ]
      : [
          { value: 'up', label: 'Comes from' },
          {
            value: 'down',
            label: 'Affects',
            count: new Set([...users.map((c) => model.columnRelation[c]), ...rowsAffected]).size
          },
          { value: 'sql', label: 'SQL' }
        ]
  )

  /** Says how far the selected item is from the one that the graph explains. */
  const place = $derived.by(() => {
    const { focus, selected, scene } = explorer
    if (!focus || !selected) {
      return null
    }
    const name = graph.names[focus.relation]
    if (selected.relation === focus.relation) {
      return `Another column of ${name}`
    }
    const levels = scene.path?.levels
    const route = levels ? null : routeBetween(graph, focus.relation, selected.relation)
    const distance = levels
      ? (levels.get(selected.relation) ?? 0) - (levels.get(focus.relation) ?? 0)
      : route
        ? (route.path.length - 1) * (route.direction === 'up' ? -1 : 1)
        : 0
    return distance
      ? `${plural(Math.abs(distance), 'step')} ${distance < 0 ? 'up' : 'down'} from ${name}`
      : null
  })

  const connectors = $derived(connectorsOf(graph, relation))
  const statement = $derived(
    code === null ? null : statementAt(code, graph.relationSpans[relation])
  )
  /** The statement in pieces. Every second piece is the name of the column. */
  const statementParts = $derived.by(() => {
    if (statement === null || column === null) {
      return [statement ?? '']
    }
    const name = graph.columns[relation][column].replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
    return statement.split(new RegExp(`(?<![\\p{L}\\p{N}_])(${name})(?![\\p{L}\\p{N}_])`, 'giu'))
  })
  const span = $derived(
    (column === null ? null : graph.columnSpans[relation][column]) ?? graph.relationSpans[relation]
  )
</script>

{#snippet heading(text: string, count?: number)}
  <h3 class="pt-4 pb-1 font-semibold first:pt-0">
    {text}
    {#if count !== undefined}
      <span class="font-normal text-(--lin-muted)">{formatCount(count)}</span>
    {/if}
  </h3>
{/snippet}

{#snippet relationRow(r: number, note: string)}
  <button class="row" data-testid="btn-lineage-panel-item" onclick={() => explorer.pick(r)}>
    <span class="{kindIcon[graph.kinds[r]]} shrink-0 text-[16px] text-(--lin-muted)"></span>
    <span class="min-w-0 flex-1 truncate" title={graph.names[r]}>{graph.names[r]}</span>
    <span class="shrink-0 text-[12px] text-(--lin-muted)">{note}</span>
  </button>
{/snippet}

{#snippet columnRow(cell: number)}
  {@const r = model.columnRelation[cell]}
  <button
    class="row"
    data-testid="btn-lineage-panel-item"
    onclick={() => explorer.pickColumn(r, cell - graph.columnOffset[r])}
  >
    <span class="{kindIcon[graph.kinds[r]]} shrink-0 text-[16px] text-(--lin-muted)"></span>
    <span class="min-w-0 truncate" title="{graph.names[r]}.{columnName(model, cell)}">
      <span class="font-medium">{columnName(model, cell)}</span>
      <span class="text-(--lin-muted)">{graph.names[r]}</span>
    </span>
  </button>
{/snippet}

{#snippet more(total: number)}
  {#if total > limit}
    <button class="lin-link mt-2" onclick={() => (limit += ROWS)}>
      Show {Math.min(ROWS, total - limit)} more
    </button>
  {/if}
{/snippet}

{#snippet filterInput(count: number, noun: string)}
  {#if count > 12}
    <input
      class="input mb-3 h-8 text-[13px]"
      aria-label="Filter {noun}"
      placeholder="Filter {formatCount(count)} {noun}"
      bind:value={filter}
    />
  {/if}
{/snippet}

{#snippet connectorList()}
  {#if connectors.length}
    {@render heading(kind === 'table' ? 'Loaded from' : 'Sent to', connectors.length)}
    {#each connectors.slice(0, ROWS) as connector}
      <div class="border-t border-line py-2 first-of-type:border-t-0">
        <span class="font-medium">{transportName(connector.transport)}</span>
        <span class="text-(--lin-muted)">{connector.name}</span>
        {#if connector.endpoint}
          <p class="ph-mask font-mono text-[12px] wrap-anywhere text-(--lin-muted)">
            {connector.endpoint}
          </p>
        {/if}
      </div>
    {/each}
  {/if}
{/snippet}

{#snippet relations(direction: 'up' | 'down')}
  {@const steps = direction === 'up' ? upstream : downstream}
  {#if steps.size === 0}
    <p class="text-(--lin-muted)">
      {direction === 'down'
        ? 'Nothing in the pipeline reads this.'
        : kind === 'table'
          ? 'This is a source table. Nothing in the pipeline feeds it.'
          : 'This view reads no table or view.'}
    </p>
  {:else}
    {@const found = [...steps].filter(([r]) => matches(graph.names[r]))}
    {@const direct = found.filter(([, distance]) => distance === 1)}
    {@const further = found.filter(([, distance]) => distance > 1)}
    {@render filterInput(steps.size, 'tables and views')}
    {#if explorer.focus?.column === null && !explorer.selected && steps.size <= GRAPH_LIMIT && [...steps.values()].some((d) => d > 1)}
      <button
        class="lin-link mb-3"
        data-testid="btn-lineage-expand-all"
        onclick={() => explorer.expandAll(direction)}
      >
        Show all {steps.size} on the graph
      </button>
    {/if}
    {#if direct.length}
      {@render heading('Direct', direct.length)}
      {#each direct.slice(0, limit) as [r] (r)}
        {@render relationRow(r, kindName[graph.kinds[r]])}
      {/each}
    {/if}
    {#if further.length && direct.length < limit}
      {@render heading('Further', further.length)}
      {#each further.slice(0, limit - direct.length) as [r, distance] (r)}
        {@render relationRow(r, `${distance} steps`)}
      {/each}
    {/if}
    {#if !found.length}
      <p class="text-(--lin-muted)">Nothing matches this filter.</p>
    {/if}
    {@render more(found.length)}
  {/if}
  {#if (direction === 'up') === (kind === 'table')}
    {@render connectorList()}
  {/if}
{/snippet}

<aside
  class="flex h-full w-[340px] max-w-[45%] shrink-0 flex-col border-l border-line bg-panel text-[13px]"
  aria-label="Details"
  data-testid="box-lineage-panel"
>
  <div class="px-5 pt-4">
    <h2 class="text-[15px] font-semibold wrap-anywhere" data-testid="box-lineage-panel-title">
      {column === null ? graph.names[relation] : graph.columns[relation][column]}
    </h2>
    <p class="wrap-anywhere text-(--lin-muted)">
      {column === null ? relationSubtitle(graph, relation) : `Column of ${graph.names[relation]}`}
    </p>
    {#if explorer.selected}
      <div class="mt-3 flex items-center justify-between gap-3">
        <span class="min-w-0 wrap-anywhere text-(--lin-muted)">{place ?? ''}</span>
        <button
          class="btn h-7 shrink-0 preset-outlined-surface-200-800 px-3 text-[13px]"
          data-testid="btn-lineage-show"
          onclick={() => explorer.show(relation, column)}
        >
          Show lineage
        </button>
      </div>
    {/if}
  </div>
  <div class="mt-3 flex gap-4 border-b border-line px-5" role="tablist">
    {#each tabs as tab (tab.value)}
      <button
        role="tab"
        aria-selected={side === tab.value}
        class="-mb-px border-b-2 pb-2 whitespace-nowrap {side === tab.value
          ? 'border-(--lin-lit) font-semibold'
          : 'border-transparent text-(--lin-muted) hover:text-surface-950-50'}"
        data-testid="btn-lineage-side-{tab.value}"
        onclick={() => explorer.go({ side: tab.value })}
      >
        {tab.label}
        {#if tab.count !== undefined}
          <span class="font-normal text-(--lin-muted)">{formatCount(tab.count)}</span>
        {/if}
      </button>
    {/each}
  </div>
  <div class="scrollbar min-h-0 flex-1 overflow-y-auto px-5 py-4" role="tabpanel">
    {#if side === 'sql'}
      {#if span && onrevealspan}
        <button
          class="lin-link mb-3"
          data-testid="btn-lineage-open-code"
          onclick={() => onrevealspan(span)}
        >
          Open in Code
        </button>
      {/if}
      {#if statement === null}
        <p class="text-(--lin-muted)">The SQL of this item is not available.</p>
      {:else}
        <pre
          class="ph-mask font-mono text-[12px] leading-5 wrap-anywhere whitespace-pre-wrap">{#each statementParts as part, i}{#if i % 2}<mark
                class="rounded-xs bg-(--lin-mark) text-inherit">{part}</mark
              >{:else}{part}{/if}{/each}</pre>
      {/if}
    {:else if side === 'columns'}
      {@const names = graph.columns[relation]}
      {@const found = names.map((name, i) => ({ name, i })).filter(({ name }) => matches(name))}
      {@render filterInput(names.length, 'columns')}
      {#each found.slice(0, limit) as { name, i } (i)}
        <button
          class="row"
          data-testid="btn-lineage-panel-item"
          onclick={() => explorer.show(relation, i)}
        >
          <span class="min-w-0 flex-1 truncate font-medium" title={name}>{name}</span>
          <span class="shrink-0 text-[12px] text-(--lin-muted)">
            {columnLabel(model, relation, i) ?? ''}
          </span>
        </button>
      {:else}
        <p class="text-(--lin-muted)">
          {names.length ? 'Nothing matches this filter.' : 'It has no columns.'}
        </p>
      {/each}
      {@render more(found.length)}
    {:else if column === null}
      {@render relations(side)}
    {:else if side === 'down'}
      {@render heading('Columns that use it', users.length)}
      {#each users.slice(0, limit) as cell (cell)}
        {@render columnRow(cell)}
      {:else}
        <p class="text-(--lin-muted)">No other column uses this one.</p>
      {/each}
      {#if rowsAffected.length}
        {@render heading('Views whose rows can change', rowsAffected.length)}
        <p class="pb-1 text-(--lin-muted)">
          They filter, join or group by this column, or read a view that does.
        </p>
        {#each rowsAffected.slice(0, limit) as r (r)}
          {@render relationRow(r, kindName[graph.kinds[r]])}
        {/each}
      {/if}
      {@render more(Math.max(users.length, rowsAffected.length))}
    {:else if kind === 'table'}
      <p class="text-(--lin-muted)">This is a source column.</p>
      {@render connectorList()}
    {:else}
      {@render heading('How it is calculated')}
      {#each steps.slice(0, limit) as [cell, step] (cell)}
        <div class="border-l-2 border-(--lin-stone) py-1 pl-3 wrap-anywhere">
          <span class="font-medium">{columnName(model, cell)}</span>
          <span class="text-(--lin-muted)">in {graph.names[model.columnRelation[cell]]}</span>
          <p>{[...step.labels].join(', ')} from {[...step.from].join(', ')}</p>
        </div>
      {:else}
        <p class="text-(--lin-muted)">It uses no other column.</p>
      {/each}
      {#if sources.length}
        {@render heading('Source columns', sources.length)}
        {#each sources.slice(0, limit) as cell (cell)}
          {@render columnRow(cell)}
        {/each}
      {/if}
      {@render more(Math.max(steps.length, sources.length))}
    {/if}
  </div>
</aside>

<style>
  .row {
    display: flex;
    align-items: center;
    gap: 10px;
    width: calc(100% + 16px);
    margin: 0 -8px;
    padding: 6px 8px;
    border-radius: 4px;
    text-align: left;
  }
  .row:hover {
    background: var(--color-toolbar);
  }
</style>
