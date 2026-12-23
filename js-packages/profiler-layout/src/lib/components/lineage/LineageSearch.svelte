<!--
  @component
  Search field of the lineage diagram, with a result list under it.
  Arrow keys move the active hit, Enter picks it.
-->
<script lang="ts">
  import type { LineageSearchHit, RelationKind } from '../../functions/lineage/types'
  import ConnectorIcon from './ConnectorIcon.svelte'

  let {
    search,
    onpick,
    isHitHidden,
    onescape,
    class: className = ''
  }: {
    search: (query: string) => LineageSearchHit[]
    onpick: (hit: LineageSearchHit) => void
    isHitHidden: (hit: LineageSearchHit) => boolean
    /** Called on Escape. */
    onescape?: () => void
    /** Classes of the input. */
    class?: string
  } = $props()

  const DEBOUNCE_MS = 100
  const kindIcon: Record<RelationKind, string> = {
    table: 'fd-table-2',
    view: 'fd-square-menu rotate-90',
    local_view: 'fd-square-dashed-kanban rotate-90'
  }

  let query = $state('')
  let hits = $state.raw<LineageSearchHit[]>([])
  let active = $state(0)
  let timer: ReturnType<typeof setTimeout> | undefined

  const runSearch = () => {
    // Clear the timer, so that Enter does not search again and reset the active hit.
    timer = undefined
    hits = query.trim() ? search(query) : []
    active = 0
  }

  const oninput = () => {
    clearTimeout(timer)
    timer = setTimeout(runSearch, DEBOUNCE_MS)
  }

  $effect(() => () => clearTimeout(timer))

  const onkeydown = (e: KeyboardEvent) => {
    if (e.key === 'Escape') {
      onescape?.()
    } else if (e.key === 'Enter') {
      // Search the current text at once if the debounce has not fired yet.
      if (timer) {
        clearTimeout(timer)
        runSearch()
      }
      const hit = hits[active]
      if (hit) {
        onpick(hit)
      }
    } else if (e.key === 'ArrowDown') {
      e.preventDefault()
      active = Math.min(active + 1, hits.length - 1)
    } else if (e.key === 'ArrowUp') {
      e.preventDefault()
      active = Math.max(active - 1, 0)
    }
  }

  const focusOnMount = (node: HTMLInputElement) => node.focus()
</script>

<div class="relative">
  <input
    class="input {className}"
    type="text"
    data-testid="input-lineage-search"
    placeholder="Search tables, views and connectors"
    bind:value={query}
    {oninput}
    {onkeydown}
    use:focusOnMount
  />
  {#if hits.length}
    <div
      class="absolute top-full left-0 z-10 mt-2 w-80 rounded-container border border-surface-200-800 bg-surface-50-950/90 p-1 shadow-md"
    >
      <ul class="scrollbar max-h-80 overflow-y-auto" data-testid="box-lineage-search-hits">
        {#each hits as hit, i}
          <li>
            <button
              class="flex w-full items-center gap-2 rounded px-2 py-1 text-left hover:preset-tonal {i ===
              active
                ? 'preset-tonal'
                : ''}"
              data-testid="btn-lineage-hit"
              onclick={() => onpick(hit)}
            >
              {#if 'kind' in hit.icon}
                <span class="fd {kindIcon[hit.icon.kind]}"></span>
              {:else}
                <ConnectorIcon transport={hit.icon.transport} class="h-4 w-4 text-[16px]" />
              {/if}
              <span class="truncate">{hit.label}</span>
              {#if isHitHidden(hit)}
                <span class="shrink-0 text-surface-500">(Full mode)</span>
              {/if}
            </button>
          </li>
        {/each}
      </ul>
    </div>
  {/if}
</div>
