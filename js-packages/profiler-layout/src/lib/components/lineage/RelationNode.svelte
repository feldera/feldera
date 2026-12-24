<script lang="ts">
  import type { NodeProps } from '@xyflow/svelte'
  import { RELATION_NODE_METRICS } from '../../functions/lineage/nodeSize'
  import { Mark, type RelationNodeData } from '../../functions/lineage/types'
  import {
    columnRowClass,
    relationBorderClass,
    relationHeaderClass,
    relationRingClass,
    untracedRelationClass
  } from './lineageClasses'
  import { getLineageContext } from './lineageContext'

  const { data }: NodeProps & { data: RelationNodeData } = $props()

  const context = getLineageContext()
  const relation = $derived(data.relation)
  const graph = context.graph
  const name = $derived(graph.names[relation])
  const kind = $derived(graph.kinds[relation])
  const columns = $derived(graph.columns[relation])
  const firstColumnId = $derived(graph.columnOffset[relation])
  const relationMark = $derived(context.highlight.relations[relation])
  const isExpanded = $derived(context.expanded === relation)
  let filter = $state('')
  let columnList = $state<HTMLElement>()
  // The expanded node shows the columns that match the filter. A collapsed node shows only the
  // columns that the layout has room for.
  const visibleColumns = $derived.by(() => {
    const needle = filter.trim().toLowerCase()
    return columns
      .map((name, index) => ({ name, index }))
      .filter(({ name, index }) =>
        isExpanded
          ? name.toLowerCase().includes(needle)
          : context.shownColumns?.[firstColumnId + index] === 1
      )
  })
  const expandedListMaxHeight =
    RELATION_NODE_METRICS.columnRowHeight * RELATION_NODE_METRICS.expandedMaxRows

  $effect(() => {
    if (!isExpanded) {
      filter = ''
    }
  })

  // Scrolls the selected column of the expanded node to the middle of the list.
  $effect(() => {
    const selection = context.highlight.selection
    if (
      !isExpanded ||
      !columnList ||
      selection?.kind !== 'column' ||
      selection.relation !== relation
    ) {
      return
    }
    const row = columnList.querySelector<HTMLElement>(`[data-column="${selection.column}"]`)
    if (row) {
      const rowTop =
        row.getBoundingClientRect().top -
        columnList.getBoundingClientRect().top +
        columnList.scrollTop
      columnList.scrollTop = rowTop - (columnList.clientHeight - row.offsetHeight) / 2
    }
  })

  const borderClass = $derived(
    relationMark === Mark.Selected
      ? relationBorderClass.selected
      : relationMark === Mark.Related
        ? relationBorderClass.related
        : relationBorderClass.base
  )

  const isDashed = $derived(kind === 'local_view')
  const ringClass = $derived(relationMark !== Mark.None && !isDashed ? relationRingClass : '')
  const isUntraced = $derived(context.highlight.selection !== null && relationMark === Mark.None)

  const headerClass = $derived(
    relationMark === Mark.Selected ? relationHeaderClass.selected : relationHeaderClass.base
  )

  const columnClass = (column: number) => {
    const mark = context.highlight.columns?.[firstColumnId + column] ?? Mark.None
    return mark === Mark.Selected
      ? columnRowClass.selected
      : mark === Mark.Related
        ? columnRowClass.related
        : columnRowClass.base
  }
  // A column without a span falls back to the span of the relation, see `revealColumn`.
  const hasSpan = (column: number) =>
    (graph.columnSpans[relation][column] ?? graph.relationSpans[relation]) !== null
  const isColumnMarked = (column: number) =>
    (context.highlight.columns?.[firstColumnId + column] ?? Mark.None) !== Mark.None
</script>

{#snippet columnRow(column: string, c: number)}
  <div
    class="group flex h-6 items-center gap-[8px] px-[10px] text-[13px] outline-none {columnClass(c)}"
    role="button"
    tabindex="-1"
    data-testid="column-row"
    data-column={c}
    onclick={() => context.selectColumn(relation, c)}
    onkeydown={(e) => e.key === 'Enter' && context.selectColumn(relation, c)}
  >
    <span class="truncate" title={column}>{column}</span>
    {#if hasSpan(c)}
      <button
        class="fd fd-braces ml-auto size-[18px] shrink-0 text-[12px] group-hover:visible {isColumnMarked(
          c
        )
          ? 'visible'
          : 'invisible'}"
        aria-label="Show {name}.{column} in the SQL editor"
        data-testid="column-code-button"
        onclick={(e) => {
          e.stopPropagation()
          context.revealColumn(relation, c)
        }}
      ></button>
    {/if}
  </div>
{/snippet}

<!-- The expanded node grows down and right over its neighbours. The layout keeps the collapsed size. -->
<div
  class="cursor-pointer overflow-hidden rounded-container border-2 bg-surface-50-950 text-sm {borderClass} {ringClass} {isExpanded
    ? 'min-h-full w-max max-w-[360px] min-w-full shadow-lg'
    : 'h-full w-full'} {isUntraced ? untracedRelationClass : ''}"
  class:border-dashed={isDashed}
  data-expanded={isExpanded || undefined}
  data-testid="relation-node"
>
  <div
    class="group flex h-8 items-center gap-[6px] border-surface-200-800 px-[10px] outline-none {headerClass}"
    class:border-b={isExpanded ? columns.length > 0 : visibleColumns.length > 0}
    role="button"
    tabindex="-1"
    data-testid="relation-header"
    onclick={() => context.toggleRelation(relation)}
    onkeydown={(e) => e.key === 'Enter' && context.toggleRelation(relation)}
  >
    <span class="truncate text-[13px] font-semibold" title={name}>{name}</span>
    {#if graph.hasSelfLoop[relation]}
      <span class="fd fd-repeat shrink-0 text-[12px]" title="Reads itself"></span>
    {/if}
    <button
      class="fd fd-braces ml-auto btn-icon btn-icon-sm size-5 shrink-0 text-[14px]"
      aria-label="Show {name} in the SQL editor"
      data-testid="relation-code-button"
      onclick={(e) => {
        e.stopPropagation()
        context.revealRelation(relation)
      }}
    ></button>
  </div>
  {#if isExpanded && columns.length > 0}
    <div class="flex h-8 items-center border-b border-surface-200-800 px-[6px]">
      <input
        class="nodrag nopan input h-6 w-full px-2 py-0 text-[13px]"
        type="text"
        placeholder="Filter columns"
        aria-label="Filter the columns of {name}"
        data-testid="input-column-filter"
        bind:value={filter}
      />
    </div>
    <!-- `nowheel`: the wheel scrolls the list, and does not pan the diagram. -->
    <div
      class="nowheel scrollbar overflow-y-auto"
      style:max-height="{expandedListMaxHeight}px"
      data-testid="box-relation-columns"
      bind:this={columnList}
    >
      {#each visibleColumns as { name: column, index: c } (c)}
        {@render columnRow(column, c)}
      {:else}
        <div class="flex h-6 items-center px-[10px] text-[13px] text-surface-500">
          No column matches
        </div>
      {/each}
    </div>
    <div class="h-[6px]"></div>
  {:else}
    {#each visibleColumns as { name: column, index: c } (c)}
      {@render columnRow(column, c)}
    {/each}
    {#if visibleColumns.length > 0}
      <div class="h-[6px]"></div>
    {/if}
  {/if}
</div>

<style>
  /* Svelte Flow sets the z-index of a node inline. */
  :global(.svelte-flow__node:has([data-expanded])) {
    z-index: 1000 !important;
  }
</style>
