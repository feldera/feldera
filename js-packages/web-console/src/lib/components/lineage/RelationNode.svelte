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

<div
  class="h-full w-full cursor-pointer rounded-container border-2 bg-surface-50-950 text-sm {borderClass}"
  class:border-dashed={kind === 'local_view'}
  data-testid="relation-node"
>
  <div
    class="group flex h-8 items-center gap-[6px] border-b border-surface-200-800 px-[10px] {headerClass}"
    role="button"
    tabindex="-1"
    data-testid="relation-header"
    onclick={() => context.select({ kind: 'relation', relation })}
    onkeydown={(e) => e.key === 'Enter' && context.select({ kind: 'relation', relation })}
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
  {#each columns as column, c (c)}
    <div
      class="group flex h-6 items-center gap-[8px] px-[10px] text-xs {columnClass(c)}"
      role="button"
      tabindex="-1"
      data-testid="column-row"
      onclick={() => context.select({ kind: 'column', relation, column: c })}
      onkeydown={(e) =>
        e.key === 'Enter' && context.select({ kind: 'column', relation, column: c })}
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
</div>
