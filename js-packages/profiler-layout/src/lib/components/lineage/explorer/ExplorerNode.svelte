<!--
  @component
  One item of the lineage graph: a table or view, the box of intermediate views, a folded step
  or a "Show more" row. The sizes are in `SIZE` of `scene.ts`.
-->
<script lang="ts">
  import {
    GRAPH_LIMIT,
    MORE_COUNT,
    type SceneNode,
    type Tone
  } from '../../../functions/lineage/explorer/scene'
  import { plural } from '../../../functions/lineage/explorer/summary'
  import type { LineageExplorerState } from './explorerState.svelte'
  import { kindIcon, relationSubtitle, usageSubtitle } from './relationText'

  let {
    node,
    explorer,
    lit
  }: {
    node: SceneNode
    explorer: LineageExplorerState
    /** The relations that a hover lights, or null without a hover. */
    lit: ReadonlySet<number> | null
  } = $props()

  const graph = $derived(explorer.graph)
  const toneClass: Record<Tone, string> = {
    base: '',
    focus: 'is-focus',
    selected: 'is-selected',
    lit: 'is-lit',
    dim: ''
  }
  const cardClass = (relation: number, tone: Tone) =>
    [
      'lin-card',
      graph.kinds[relation] === 'local_view' && tone !== 'focus' && tone !== 'selected'
        ? 'is-dashed'
        : '',
      lit?.has(relation) ? 'is-lit' : toneClass[tone]
    ].join(' ')

  const browseAll = (browse: Extract<SceneNode, { type: 'more' }>['browse']) => {
    if ('kind' in browse) {
      explorer.go({ browse: browse.kind })
      return
    }
    const isFocus = browse.relation === explorer.focus?.relation
    explorer.go({
      side: browse.direction,
      selected: isFocus ? undefined : graph.names[browse.relation],
      selectedColumn: undefined
    })
  }
</script>

{#if node.type === 'relation'}
  {@const { relation, expand, columns, usage } = node}
  <div class={cardClass(relation, node.tone)}>
    <button
      class="lin-head"
      title="{graph.names[relation]}, {relationSubtitle(graph, relation)}"
      data-testid="btn-lineage-node"
      data-relation={graph.names[relation]}
      onclick={() => explorer.pick(relation)}
      ondblclick={() => explorer.show(relation)}
    >
      <span class={kindIcon[graph.kinds[relation]]}></span>
      <span class="min-w-0">
        <span class="block truncate leading-[17px] font-semibold">{graph.names[relation]}</span>
        <small class="block truncate leading-4"
          >{usage
            ? usageSubtitle(graph, relation, usage)
            : relationSubtitle(graph, relation)}</small
        >
      </span>
    </button>
    {#if columns}
      {#if columns.hasFilter}
        <div class="lin-row">
          <input
            class="w-full border-0 bg-transparent p-0 text-[13px] focus:ring-0"
            aria-label="Filter columns"
            placeholder="Filter {graph.columns[relation].length} columns"
            bind:value={explorer.columnFilter}
          />
        </div>
      {/if}
      {#each columns.shown as { column, label } (column)}
        <button
          class="lin-row"
          data-testid="btn-lineage-column"
          onclick={() => explorer.show(relation, column)}
        >
          <span class="min-w-0 flex-1 truncate">{graph.columns[relation][column]}</span>
          <small>{label ?? ''}</small>
        </button>
      {/each}
      {#if columns.hiddenCount}
        <button class="lin-row" onclick={() => explorer.showMoreColumns()}>
          <span class="lin-link">Show {Math.min(25, columns.hiddenCount)} more columns</span>
        </button>
      {/if}
    {/if}
  </div>
  {#if expand}
    {@const isUp = expand.direction === 'up'}
    <button
      class="lin-expand {isUp ? 'right-[calc(100%+6px)]' : 'left-[calc(100%+6px)]'}"
      data-testid="btn-lineage-expand"
      aria-label="{expand.isOpen ? 'Hide' : 'Show'} what {isUp
        ? `feeds ${graph.names[relation]}`
        : `reads ${graph.names[relation]}`}"
      onclick={() => explorer.toggleSide(relation, expand.direction)}
    >
      {expand.isOpen ? '−' : `+${expand.hiddenCount}`}
    </button>
  {/if}
  {#if node.isPrevious}
    <span
      class="absolute -top-[9px] left-2.5 rounded border border-(--lin-stone) bg-page px-1.5 text-[11px] leading-4 text-(--lin-muted)"
    >
      Previous
    </span>
  {/if}
{:else if node.type === 'path'}
  {@const { relation } = node}
  <div class={cardClass(relation, node.tone)}>
    <button
      class="lin-head"
      title="{graph.names[relation]}, {relationSubtitle(graph, relation)}"
      data-testid="btn-lineage-node"
      data-relation={graph.names[relation]}
      onclick={() => explorer.pick(relation)}
      ondblclick={() => explorer.show(relation)}
    >
      <span class={kindIcon[graph.kinds[relation]]}></span>
      <span class="line-clamp-2 leading-4 font-semibold">
        <!-- A long name can break after each underscore. -->
        {#each graph.names[relation].split(/(?<=_)/) as part}{part}<wbr />{/each}
      </span>
    </button>
    {#each node.rows as row (row.column)}
      <button
        class="lin-row {row.tone === 'selected'
          ? 'is-selected'
          : row.tone === 'dim'
            ? 'is-dim'
            : ''}"
        style:height="{row.height}px"
        title={graph.columns[relation][row.column]}
        data-testid="btn-lineage-column"
        onclick={() => explorer.pickColumn(relation, row.column)}
        ondblclick={() => explorer.show(relation, row.column)}
      >
        <span class="min-w-0">
          <span class="block truncate leading-[17px]">{graph.columns[relation][row.column]}</span>
          {#if row.label}<small class="block leading-[15px] font-normal">{row.label}</small>{/if}
        </span>
      </button>
    {/each}
  </div>
{:else if node.type === 'hub'}
  {@const { intermediates } = explorer.model}
  <!-- A hover also counts the views that it lights, to explain the marks. -->
  {@const litCount = lit && intermediates.filter((r) => lit.has(r)).length}
  <div class="lin-card flex flex-col gap-3 p-3.5" style:height="{node.height}px">
    <span class="leading-5 font-semibold whitespace-nowrap" data-testid="box-lineage-hub-title">
      {litCount === null ? '' : `${litCount.toLocaleString('en-US')} of `}{plural(
        intermediates.length,
        'intermediate view'
      )}
    </span>
    <!-- One mark for each view, in flow order. A hover lights the marks on the way. -->
    <svg
      class="lin-marks shrink-0"
      width={node.marks.width}
      height={node.marks.height}
      aria-hidden="true"
    >
      {#each node.marks.marks as mark (mark.relation)}
        <rect
          class={lit?.has(mark.relation) ? 'is-lit' : ''}
          data-relation-mark={mark.relation}
          x={mark.x}
          y={mark.y}
          width={mark.width}
          height={mark.height}
          rx={node.marks.radius}
        >
          <title>{graph.names[mark.relation]}</title>
        </rect>
      {/each}
    </svg>
    <button
      class="lin-link self-start leading-5"
      data-testid="btn-lineage-intermediates"
      onclick={() => explorer.go(explorer.canShowAll ? { all: true } : { browse: 'local_view' })}
    >
      {explorer.canShowAll ? 'Show them' : 'Browse them'}
    </button>
  </div>
{:else if node.type === 'fold'}
  <button
    class="lin-card lin-fold flex w-full flex-col items-center justify-center"
    style:height="{node.height}px"
    title={node.relations.map((r) => graph.names[r]).join('\n')}
    aria-label="Show {plural(node.relations.length, 'view')}"
    data-testid="btn-lineage-fold"
    onclick={() => explorer.unfold(node.levels)}
  >
    <span class="leading-4 font-semibold">{plural(node.relations.length, 'view')}</span>
    <small class="font-mono text-[11px] leading-[15px] text-(--lin-muted)">
      {node.isCopyOnly ? 'copy only' : 'show'}
    </small>
  </button>
{:else}
  <div class="flex h-8 items-center gap-3.5 whitespace-nowrap">
    {#if node.shown < GRAPH_LIMIT}
      <button
        class="lin-link"
        data-testid="btn-lineage-more"
        onclick={() => explorer.showMore(node.key)}
      >
        Show {Math.min(MORE_COUNT, node.total - node.shown)} more
      </button>
    {/if}
    <button class="lin-link" onclick={() => browseAll(node.browse)}>
      Browse all {node.total.toLocaleString('en-US')}
    </button>
  </div>
{/if}
