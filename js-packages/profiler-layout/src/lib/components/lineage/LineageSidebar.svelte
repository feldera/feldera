<!--
  @component
  Right sidebar of the lineage diagram: the tables and views upstream and downstream of the selection, with their connectors.
-->
<script lang="ts">
  import { SvelteSet } from 'svelte/reactivity'
  import {
    computeConnections,
    connectorProtocol,
    endpointTail,
    groupIconTransport,
    groupLabel,
    type RelationConnections
  } from '../../functions/lineage/connectors'
  import type { LineageGraph, LineageHighlight } from '../../functions/lineage/types'
  import ConnectorIcon from './ConnectorIcon.svelte'

  const {
    graph,
    highlight,
    onreveal
  }: {
    graph: LineageGraph
    highlight: LineageHighlight
    /** Shows a relation in the diagram. */
    onreveal: (relation: number) => void
  } = $props()

  const connections = $derived(computeConnections(graph, highlight))
  /** Connectors that show their full endpoint. */
  const expanded = new SvelteSet<number>()

  const countMarks = (marks: Uint8Array) => marks.reduce((count, mark) => count + mark, 0)
  /** The selected group, or null. */
  const group = $derived(
    highlight.selection?.kind === 'group' ? graph.groups[highlight.selection.group] : null
  )
  /** The number of relations that the trace starts from. */
  const selectedCount = $derived(countMarks(highlight.selected))
  /** "this table", "these views", "this column" and so on. */
  const selectedName = $derived.by(() => {
    const selection = highlight.selection
    if (selection?.kind === 'column') {
      return 'this column'
    }
    const isTable =
      selection?.kind === 'group'
        ? graph.groups[selection.group].isInput
        : selection !== null && graph.kinds[selection.relation] === 'table'
    if (selectedCount > 1) {
      return isTable ? 'these tables' : 'these views'
    }
    return isTable ? 'this table' : 'this view'
  })
  const isColumnSelected = $derived(highlight.selection?.kind === 'column')

  const upstreamEmptyText = $derived(`No table or view supplies data to ${selectedName}.`)
  const downstreamEmptyText = $derived(
    isColumnSelected ? 'No view uses this column.' : `No view reads ${selectedName}.`
  )

  const toggle = (connector: number) => {
    if (expanded.has(connector)) {
      expanded.delete(connector)
    } else {
      expanded.add(connector)
    }
  }
</script>

{#snippet connectorItem(c: number)}
  {@const connector = graph.connectors[c]}
  {@const endpoint = connector.endpoint}
  <li class="flex flex-col gap-0.5 py-1" data-testid="box-lineage-connection">
    <div class="flex min-w-0 items-center gap-2">
      <ConnectorIcon transport={connector.transport} class="size-4 text-[16px]" />
      <span class="truncate" title={connector.name}>{connector.name}</span>
      <span class="ml-auto shrink-0 text-sm text-surface-600-400" data-testid="box-lineage-protocol"
        >{connectorProtocol(connector.transport)}</span
      >
    </div>
    {#if endpoint}
      {@const tail = endpointTail(endpoint)}
      {#if tail === endpoint || expanded.has(c)}
        <span class="font-mono text-xs break-all" data-testid="box-lineage-endpoint"
          >{endpoint}</span
        >
      {:else}
        <span class="truncate font-mono text-xs" data-testid="box-lineage-endpoint">{tail}</span>
      {/if}
      {#if tail !== endpoint}
        <button
          class="self-start text-xs underline"
          data-testid="btn-lineage-endpoint-toggle"
          onclick={() => toggle(c)}
        >
          {expanded.has(c) ? 'Show less' : 'Show more'}
        </button>
      {/if}
    {/if}
  </li>
{/snippet}

{#snippet relationList(
  title: string,
  relations: RelationConnections[],
  rowOnlyMarks: Uint8Array,
  emptyText: string,
  testId: string
)}
  <section class="flex flex-col gap-1" data-testid={testId}>
    <h3 class="font-semibold">
      {title}
      <span class="font-normal text-surface-600-400">({relations.length})</span>
    </h3>
    {#if relations.length === 0}
      <span class="text-surface-600-400">{emptyText}</span>
    {/if}
    <ul class="flex flex-col">
      {#each relations as { relation, connectors } (relation)}
        <li
          class="flex flex-col border-b border-surface-100-900 py-2 last:border-b-0"
          data-testid="box-lineage-relation"
        >
          <div class="flex min-w-0 items-center gap-2">
            <span class="truncate font-medium" title={graph.names[relation]}
              >{graph.names[relation]}</span
            >
            {#if rowOnlyMarks[relation] === 1}
              <span
                class="shrink-0 text-sm text-surface-600-400"
                title="Its values only decide which rows exist, for example in a filter, a join or COUNT(*)"
                data-testid="box-lineage-row-only">rows only</span
              >
            {/if}
            <button
              class="fd fd-eye ml-auto shrink-0 text-[20px]"
              aria-label="Show {graph.names[relation]} in the diagram"
              title="Show in the diagram"
              data-testid="btn-lineage-reveal"
              onclick={() => onreveal(relation)}
            ></button>
          </div>
          {#if connectors.length > 0}
            <ul class="mt-1 ml-1 flex flex-col border-l border-surface-200-800 pl-3">
              {#each connectors as c (c)}
                {@render connectorItem(c)}
              {/each}
            </ul>
          {/if}
        </li>
      {/each}
    </ul>
  </section>
{/snippet}

<aside
  class="scrollbar flex h-full flex-col gap-4 overflow-y-auto pr-2 pt-2"
  data-testid="box-lineage-sidebar"
>
  {#if highlight.selection}
    {#if group && highlight.selection.kind === 'group'}
      <section class="flex flex-col gap-0.5" data-testid="box-lineage-group">
        <div class="flex min-w-0 items-center gap-2">
          <ConnectorIcon
            transport={groupIconTransport(graph, highlight.selection.group)}
            class="size-5 text-[20px]"
          />
          <h3 class="truncate font-semibold">{groupLabel(graph, highlight.selection.group)}</h3>
          <span class="ml-auto shrink-0 text-sm text-surface-600-400"
            >{group.connectors.length === 1 ? '1 connector' : `${group.connectors.length} connectors`}</span
          >
        </div>
        {#if group.origin}
          <span class="font-mono text-xs break-all" data-testid="box-lineage-origin"
            >{group.origin}</span
          >
        {/if}
      </section>
    {/if}
    {@render relationList(
      'Upstream',
      connections.upstream,
      highlight.rowOnlyUpstream,
      upstreamEmptyText,
      'box-lineage-upstream'
    )}
    {@render relationList(
      'Downstream',
      connections.downstream,
      highlight.rowOnlyDownstream,
      downstreamEmptyText,
      'box-lineage-downstream'
    )}
  {:else}
    <span class="text-surface-600-400">
      Select a table, view or connector to see its upstream and downstream tables, views and
      connectors.
    </span>
  {/if}
</aside>
