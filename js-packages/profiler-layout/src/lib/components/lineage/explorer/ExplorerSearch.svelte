<!--
  @component
  Finds a table, a view, a connector or a column. A column hit shows the column first, because
  its table is often the same for many hits.
-->
<script lang="ts">
  import { searchLineage } from '../../../functions/lineage/search'
  import type { LineageExplorerState } from './explorerState.svelte'
  import { kindIcon } from './relationText'

  let { explorer }: { explorer: LineageExplorerState } = $props()

  const graph = $derived(explorer.graph)
  let query = $state('')
  let active = $state(0)
  let isOpen = $state(false)

  interface Hit {
    relation: number
    column: number | null
    /** The connector that matched. */
    via?: string
  }

  const hits = $derived.by((): Hit[] => {
    const seen = new Set<string>()
    return searchLineage(graph, query)
      .flatMap((hit): Hit[] => {
        const { selection } = hit
        // A connector is not on the graph, so its tables and views are the hits.
        return selection.kind === 'group'
          ? graph.groups[selection.group].relations.map((relation) => ({
              relation,
              column: null,
              via: hit.label
            }))
          : [
              {
                relation: selection.relation,
                column: selection.kind === 'column' ? selection.column : null
              }
            ]
      })
      .filter(({ relation, column }) => {
        const key = `${relation}:${column}`
        return !seen.has(key) && seen.add(key)
      })
      .slice(0, 50)
  })

  const pick = (hit: Hit) => {
    explorer.show(hit.relation, hit.column)
    query = ''
    isOpen = false
  }

  const onkeydown = (e: KeyboardEvent & { currentTarget: HTMLInputElement }) => {
    if (e.key === 'Escape') {
      query = ''
      e.currentTarget.blur()
    } else if (e.key === 'Enter' && hits[active]) {
      pick(hits[active])
      e.currentTarget.blur()
    } else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault()
      const next = active + (e.key === 'ArrowDown' ? 1 : -1)
      active = Math.max(0, Math.min(next, hits.length - 1))
      document.getElementById(`lineage-hit-${active}`)?.scrollIntoView({ block: 'nearest' })
    }
  }
</script>

<div
  class="relative w-72 min-w-32 shrink"
  onfocusout={(e) => {
    if (!e.currentTarget.contains(e.relatedTarget as Node | null)) {
      isOpen = false
    }
  }}
>
  <span
    class="fd fd-search pointer-events-none absolute top-2 left-2.5 text-[16px] text-(--lin-muted)"
  ></span>
  <input
    class="input h-8 w-full pl-8 text-[13px]"
    type="text"
    role="combobox"
    autocomplete="off"
    aria-label="Search tables, views and columns"
    aria-expanded={isOpen && hits.length > 0}
    aria-controls="lineage-hits"
    aria-activedescendant={isOpen && hits.length ? `lineage-hit-${active}` : undefined}
    placeholder="Search tables, views and columns"
    data-testid="input-lineage-search"
    bind:value={query}
    onfocus={() => (isOpen = true)}
    oninput={() => {
      active = 0
      isOpen = true
    }}
    {onkeydown}
  />
  {#if isOpen && query.trim()}
    <div
      id="lineage-hits"
      role="listbox"
      class="absolute top-full right-0 z-30 mt-1.5 scrollbar max-h-96 w-96 overflow-y-auto rounded-md border border-(--lin-stone) bg-panel p-1 text-[13px] shadow-(--lin-shadow)"
      data-testid="box-lineage-search-hits"
    >
      {#each hits as hit, i (`${hit.relation}:${hit.column}`)}
        <button
          id="lineage-hit-{i}"
          role="option"
          aria-selected={i === active}
          tabindex="-1"
          class="flex w-full items-center gap-2.5 rounded px-2.5 py-1.5 text-left {i === active
            ? 'bg-(--lin-wash)'
            : 'hover:bg-toolbar'}"
          data-testid="btn-lineage-hit"
          onclick={() => pick(hit)}
        >
          <span
            class="{kindIcon[graph.kinds[hit.relation]]} shrink-0 text-[16px] text-(--lin-muted)"
          ></span>
          {#if hit.column === null}
            <span class="truncate font-medium">{graph.names[hit.relation]}</span>
            {#if hit.via}
              <span class="ph-mask min-w-0 truncate text-(--lin-muted)">{hit.via}</span>
            {/if}
          {:else}
            <span class="max-w-[60%] shrink-0 truncate font-medium">
              {graph.columns[hit.relation][hit.column]}
            </span>
            <span class="min-w-0 truncate text-(--lin-muted)">{graph.names[hit.relation]}</span>
          {/if}
        </button>
      {:else}
        <p class="px-2.5 py-1.5 text-(--lin-muted)">Nothing matches this search.</p>
      {/each}
    </div>
  {/if}
</div>
