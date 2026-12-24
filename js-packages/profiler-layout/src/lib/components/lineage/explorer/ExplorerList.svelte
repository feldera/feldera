<!--
  @component
  The list of all tables and views, next to the graph. A hover lights the item on the graph.
-->
<script lang="ts">
  import { SegmentedControl } from 'common-ui'
  import { formatCount } from '../../../functions/lineage/explorer/summary'
  import type { BrowseKind, LineageExplorerState } from './explorerState.svelte'
  import { kindIcon } from './relationText'

  let {
    explorer,
    kind,
    hovered = $bindable(null)
  }: { explorer: LineageExplorerState; kind: BrowseKind; hovered: number | null } = $props()

  const LIMIT = 200
  let filter = $state('')
  const graph = $derived(explorer.graph)
  const rows = $derived.by(() => {
    const { tables, outputs, intermediates } = explorer.model
    const all = {
      all: [...outputs, ...intermediates, ...tables],
      table: tables,
      local_view: intermediates,
      view: outputs
    }[kind]
    const query = filter.trim().toLowerCase()
    return all.filter((r) => graph.names[r].toLowerCase().includes(query))
  })
</script>

<aside
  class="flex h-full w-80 shrink-0 flex-col border-r border-line bg-panel text-[13px]"
  aria-label="Browse"
  data-testid="box-lineage-list"
>
  <div class="flex h-11 shrink-0 items-center gap-2 pr-2 pl-4">
    <span class="font-semibold">Browse</span>
    <span class="text-(--lin-muted)">{formatCount(rows.length)}</span>
    <button
      class="fd fd-x ml-auto btn-icon btn-icon-sm text-[16px]"
      aria-label="Close the list"
      onclick={() => explorer.go({ browse: undefined })}
    ></button>
  </div>
  <div class="flex flex-col gap-2 px-4 pb-3">
    <input
      class="input h-8 text-[13px]"
      aria-label="Filter by name"
      placeholder="Filter by name"
      bind:value={filter}
    />
    <SegmentedControl
      size="sm"
      value={kind}
      onValueChange={(browse) => explorer.go({ browse })}
      items={[
        { value: 'all', label: 'All' },
        { value: 'table', label: 'Tables' },
        { value: 'local_view', label: 'Intermediate' },
        { value: 'view', label: 'Outputs' }
      ]}
    />
  </div>
  <!-- svelte-ignore a11y_no_static_element_interactions -->
  <div
    class="scrollbar min-h-0 flex-1 overflow-y-auto border-t border-line p-1.5"
    onpointerleave={() => (hovered = null)}
  >
    {#each rows.slice(0, LIMIT) as relation (relation)}
      <button
        class="flex w-full items-center gap-2.5 rounded px-2.5 py-1.5 text-left {relation ===
        explorer.subject?.relation
          ? 'bg-(--lin-wash) font-semibold'
          : 'hover:bg-toolbar'}"
        data-testid="btn-lineage-list-item"
        title={graph.names[relation]}
        onpointerenter={() => (hovered = relation)}
        onclick={() => explorer.jump(relation)}
      >
        <span class="{kindIcon[graph.kinds[relation]]} shrink-0 text-[16px] text-(--lin-muted)"
        ></span>
        <span class="min-w-0 flex-1 truncate">{graph.names[relation]}</span>
        <span class="shrink-0 text-[12px] font-normal text-(--lin-muted)">
          {graph.columns[relation].length} cols
        </span>
      </button>
    {:else}
      <p class="px-2.5 py-1.5 text-(--lin-muted)">Nothing matches this filter.</p>
    {/each}
    {#if rows.length > LIMIT}
      <p class="px-2.5 py-1.5 text-(--lin-muted)">
        The first {LIMIT} of {formatCount(rows.length)}. Filter to find the others.
      </p>
    {/if}
  </div>
</aside>
