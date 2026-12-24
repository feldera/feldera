<!--
  @component
  Floating controls of the lineage diagram: a search button with a search field,
  the Step/Simple/Full switch (same control as the theme switch), a button that clears
  Step mode, and the sidebar toggle.
-->
<script lang="ts">
  import { SegmentedControl, type SegmentedItem } from 'common-ui'
  import type { LineageMode, LineageSearchHit } from '../../functions/lineage/types'
  import LineageSearch from './LineageSearch.svelte'

  let {
    mode,
    onmodechange,
    search,
    onpick,
    isHitHidden,
    onclearstep,
    isSidebarOpen,
    onsidebartoggle
  }: {
    mode: LineageMode
    onmodechange: (mode: LineageMode) => void
    search: (query: string) => LineageSearchHit[]
    onpick: (hit: LineageSearchHit) => void
    isHitHidden: (hit: LineageSearchHit) => boolean
    /** Clears the nodes of Step mode. Without it, there is no clear button. */
    onclearstep?: () => void
    isSidebarOpen: boolean
    onsidebartoggle: () => void
  } = $props()

  const modeItems: SegmentedItem<LineageMode>[] = [
    { value: 'step', label: 'Step' },
    { value: 'simple', label: 'Simple' },
    { value: 'full', label: 'Full' }
  ]

  let open = $state(false)

  const pick = (hit: LineageSearchHit) => {
    onpick(hit)
    open = false
  }
</script>

<div
  class="flex items-center gap-2 rounded-container border border-surface-200-800 bg-surface-50-950/90 p-1 shadow-md"
>
  {#if open}
    <LineageSearch class="w-66" {search} onpick={pick} {isHitHidden} onescape={() => (open = false)} />
  {/if}
  <button
    class="fd fd-search btn-icon"
    data-testid="btn-lineage-search"
    aria-label="Search tables, views and connectors"
    aria-expanded={open}
    onclick={() => (open = !open)}
  ></button>
  <SegmentedControl size="sm" value={mode} onValueChange={onmodechange} items={modeItems} />
  {#if onclearstep}
    <button
      class="fd fd-eraser btn-icon"
      data-testid="btn-lineage-clear-step"
      aria-label="Clear the diagram"
      title="Clear the diagram"
      onclick={onclearstep}
    ></button>
  {/if}
  <button
    class="fd fd-panel-right btn-icon {isSidebarOpen ? 'preset-tonal' : ''}"
    data-testid="btn-lineage-sidebar"
    aria-label={isSidebarOpen ? 'Hide connections' : 'Show connections'}
    aria-pressed={isSidebarOpen}
    onclick={onsidebartoggle}
  ></button>
</div>
