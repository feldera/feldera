<!--
  @component
  Floating controls of the lineage diagram: a search button with a result list,
  and the Simple/Full switch (same control as the theme switch).
-->
<script lang="ts">
  import { SegmentedControl, type SegmentedItem } from 'common-ui'
  import type { LineageMode, LineageSearchHit, RelationKind } from '#lib/functions/lineage/types.ts'

  let {
    mode,
    onmodechange,
    search,
    onpick,
    isHitHidden
  }: {
    mode: LineageMode
    onmodechange: (mode: LineageMode) => void
    search: (query: string) => LineageSearchHit[]
    onpick: (hit: LineageSearchHit) => void
    isHitHidden: (hit: LineageSearchHit) => boolean
  } = $props()

  const DEBOUNCE_MS = 100
  const modeItems: SegmentedItem<LineageMode>[] = [
    { value: 'simple', label: 'Simple' },
    { value: 'full', label: 'Full' }
  ]
  const kindIcon: Record<RelationKind, string> = {
    table: 'fd-table-2',
    view: 'fd-eye',
    local_view: 'fd-eye-off'
  }

  let open = $state(false)
  let query = $state('')
  let hits = $state.raw<LineageSearchHit[]>([])
  let active = $state(0)
  let timer: ReturnType<typeof setTimeout> | undefined

  const runSearch = () => {
    hits = query.trim() ? search(query) : []
    active = 0
  }

  const oninput = () => {
    clearTimeout(timer)
    timer = setTimeout(runSearch, DEBOUNCE_MS)
  }

  const close = () => {
    clearTimeout(timer)
    open = false
    query = ''
    hits = []
  }

  const pick = (hit: LineageSearchHit) => {
    onpick(hit)
    close()
  }

  const onkeydown = (e: KeyboardEvent) => {
    if (e.key === 'Escape') {
      close()
    } else if (e.key === 'Enter') {
      // Search the current text at once if the debounce has not fired yet.
      if (timer) {
        clearTimeout(timer)
        runSearch()
      }
      const hit = hits[active]
      if (hit) {
        pick(hit)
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

<div class="flex flex-col items-end gap-2">
  <div
    class="flex items-center gap-2 rounded-container border border-surface-200-800 bg-surface-50-950/90 p-1 shadow-md"
  >
    {#if open}
      <input
        class="input w-64"
        type="text"
        data-testid="input-lineage-search"
        placeholder="Search relations and columns"
        bind:value={query}
        {oninput}
        {onkeydown}
        use:focusOnMount
      />
    {/if}
    <button
      class="fd fd-search btn-icon"
      data-testid="btn-lineage-search"
      aria-label="Search relations and columns"
      aria-expanded={open}
      onclick={() => (open ? close() : (open = true))}
    ></button>
    <SegmentedControl
      size="sm"
      value={mode}
      onValueChange={onmodechange}
      items={modeItems}
    />
  </div>
  {#if open && hits.length}
    <div
      class="w-80 rounded-container border border-surface-200-800 bg-surface-50-950/90 p-1 shadow-md"
    >
      <ul class="max-h-80 overflow-y-auto" data-testid="box-lineage-search-hits">
        {#each hits as hit, i}
          <li>
            <button
              class="flex w-full items-center gap-2 rounded px-2 py-1 text-left hover:preset-tonal {i ===
              active
                ? 'preset-tonal'
                : ''}"
              data-testid="btn-lineage-hit"
              onclick={() => pick(hit)}
            >
              <span class="fd {kindIcon[hit.kind]}"></span>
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
