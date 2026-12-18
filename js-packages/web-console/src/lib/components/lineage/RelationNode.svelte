<script lang="ts">
  import type { NodeProps } from '@xyflow/svelte'
  import { Mark, type RelationKind, type RelationNodeData } from '#lib/functions/lineage/types.ts'
  import { columnRowClass, relationBorderClass, relationHeaderClass } from './lineageClasses.ts'
  import { getLineageContext } from './lineageContext.ts'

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
  // The expanded node shows every column, a collapsed node only the columns that the layout has room for.
  const visibleColumns = $derived(
    columns
      .map((name, index) => ({ name, index }))
      .filter(({ index }) => isExpanded || context.shownColumns?.[firstColumnId + index] === 1)
  )

  const kindIcon: Record<RelationKind, string> = {
    table: 'fd-table-2',
    view: 'fd-eye',
    local_view: 'fd-eye-off'
  }

  const borderClass = $derived(
    relationMark === Mark.Selected
      ? relationBorderClass.selected
      : relationMark === Mark.Related
        ? relationBorderClass.related
        : relationBorderClass.base
  )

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

<!-- The expanded node grows down and right over its neighbours, the layout keeps the collapsed size. -->
<div
  class="cursor-pointer rounded-container border-2 bg-surface-50-950 text-sm {borderClass} {isExpanded
    ? 'min-h-full w-max max-w-[360px] min-w-full shadow-lg'
    : 'h-full w-full'}"
  class:border-dashed={kind === 'local_view'}
  data-expanded={isExpanded || undefined}
  data-testid="relation-node"
>
  <div
    class="group flex h-8 items-center gap-[6px] border-surface-200-800 px-[10px] outline-none {headerClass}"
    class:border-b={visibleColumns.length > 0}
    role="button"
    tabindex="-1"
    data-testid="relation-header"
    onclick={() => context.toggleRelation(relation)}
    onkeydown={(e) => e.key === 'Enter' && context.toggleRelation(relation)}
  >
    <span class="fd {kindIcon[kind]} shrink-0 text-[14px]"></span>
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
  {#each visibleColumns as { name: column, index: c } (c)}
    <div
      class="group flex h-6 items-center gap-[8px] px-[10px] text-[13px] outline-none {columnClass(c)}"
      role="button"
      tabindex="-1"
      data-testid="column-row"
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
  {/each}
  {#if visibleColumns.length > 0}
    <div class="h-[6px]"></div>
  {/if}
</div>

<style>
  /* Svelte Flow sets the z-index of a node inline. */
  :global(.svelte-flow__node:has([data-expanded])) {
    z-index: 1000 !important;
  }
</style>
