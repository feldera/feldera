<!--
  @component
  Full-page data lineage. It answers where a table, view or column comes from, and what a change
  to it affects. The location comes from the host, so that it can be in the URL.
-->
<script lang="ts">
  import './explorer.css'
  import {
    columnSummary,
    formatCount,
    pipelineSummary,
    relationSummary
  } from '../../../functions/lineage/explorer/summary'
  import type { LineageGraph, SourceSpan } from '../../../functions/lineage/types'
  import ExplorerCanvas from './ExplorerCanvas.svelte'
  import ExplorerList from './ExplorerList.svelte'
  import ExplorerPanel from './ExplorerPanel.svelte'
  import ExplorerSearch from './ExplorerSearch.svelte'
  import { type Item, LineageExplorerState, type LineageLocation } from './explorerState.svelte'

  let {
    graph,
    location,
    onnavigate,
    code = null,
    onrevealspan,
    onexport
  }: {
    /** The graph must not change. Mount the component again for a new graph. */
    graph: LineageGraph
    location: LineageLocation
    onnavigate: (location: LineageLocation) => void
    /** The SQL program that the lineage describes. */
    code?: string | null
    onrevealspan?: (span: SourceSpan) => void
    /** Called with the item of the side panel, or null on the overview. */
    onexport?: (item: Item | null) => void
  } = $props()

  // svelte-ignore state_referenced_locally
  const explorer = new LineageExplorerState(
    graph,
    () => location,
    (next) => onnavigate(next)
  )
  let hovered = $state<number | null>(null)

  const SUMMARY_KEY = 'lineage/isSummaryHidden'
  const SUMMARY_HEIGHT = 44
  let isSummaryShown = $state(localStorage.getItem(SUMMARY_KEY) !== 'true')
  const toggleSummary = () => {
    isSummaryShown = !isSummaryShown
    localStorage.setItem(SUMMARY_KEY, String(!isSummaryShown))
  }

  const focus = $derived(explorer.focus)
  const subject = $derived(explorer.subject)
  const summary = $derived.by(() => {
    const { model, scene, selected } = explorer
    if (scene.hasHover && hovered !== null) {
      return relationSummary(model, hovered)
    }
    const item = focus?.column != null && selected?.column == null ? focus : subject
    if (!item) {
      // For example a new view that is not compiled yet, or an old link.
      const missing =
        location.at === undefined ? '' : `${location.at} is not in the compiled program. `
      return [missing, ...pipelineSummary(model)]
    }
    return item.column === null
      ? relationSummary(model, item.relation)
      : columnSummary(model, item.relation, item.column)
  })

  const onkeydown = (e: KeyboardEvent) => {
    const isElsewhere =
      e.defaultPrevented ||
      (e.target as Element).closest('input, textarea, [role="dialog"]') ||
      document.querySelector('[role="dialog"]')
    if (e.key === 'Escape' && !isElsewhere && (focus || explorer.isAll)) {
      explorer.up()
    }
  }
</script>

<svelte:window {onkeydown} />

<div
  class="lineage-explorer flex h-full w-full flex-col overflow-hidden"
  data-testid="box-lineage-explorer"
>
  <div class="flex h-11 shrink-0 items-center gap-3 border-b border-line px-3 text-[13px]">
    <button
      class="btn h-8 gap-2 px-3 text-[13px] {location.browse
        ? 'preset-tonal'
        : 'preset-outlined-surface-200-800'}"
      aria-pressed={location.browse !== undefined}
      data-testid="btn-lineage-browse"
      onclick={() => explorer.go({ browse: location.browse ? undefined : 'all' })}
    >
      Browse
    </button>
    <nav
      class="flex min-w-0 flex-1 items-center gap-2"
      aria-label="Lineage location"
      data-testid="box-lineage-breadcrumbs"
    >
      {#if focus}
        <button class="lin-link shrink-0" onclick={() => explorer.home()}>Overview</button>
        <span class="text-(--lin-muted)">/</span>
        {#if focus.column === null}
          <span class="truncate font-semibold">{graph.names[focus.relation]}</span>
        {:else}
          <button class="lin-link min-w-0 truncate" onclick={() => explorer.show(focus.relation)}>
            {graph.names[focus.relation]}
          </button>
          <span class="text-(--lin-muted)">/</span>
          <span class="truncate font-semibold">{graph.columns[focus.relation][focus.column]}</span>
        {/if}
      {:else if explorer.isAll}
        <button class="lin-link" onclick={() => explorer.home()}>Overview</button>
        <span class="text-(--lin-muted)">/</span>
        <span class="font-semibold">All views</span>
      {:else}
        <span class="font-semibold">Overview</span>
      {/if}
    </nav>
    <ExplorerSearch {explorer}></ExplorerSearch>
    {#if onexport}
      <button
        class="btn h-8 preset-outlined-surface-200-800 px-3 text-[13px]"
        data-testid="btn-lineage-export"
        onclick={() => onexport(subject)}
      >
        Export
      </button>
    {/if}
  </div>
  <div class="flex min-h-0 flex-1">
    {#if location.browse}
      <ExplorerList {explorer} kind={location.browse} bind:hovered></ExplorerList>
    {/if}
    <ExplorerCanvas {explorer} topInset={isSummaryShown ? SUMMARY_HEIGHT : 0} bind:hovered>
      {#snippet hint()}
        {#if explorer.scene.path}
          {@const conditions = explorer.scene.path.trace.conditions.length}
          <span class="flex items-center gap-1.5">
            <span class="w-5 border-t-2 border-(--lin-lit)"></span>Value
          </span>
          {#if explorer.hasConditions}
            <span class="flex items-center gap-1.5">
              <span class="w-5 border-t-2 border-dashed border-(--lin-edge)"></span>Filter, join or
              group
            </span>
          {/if}
          {#if conditions}
            <button
              class="lin-link"
              data-testid="btn-lineage-conditions"
              onclick={() => (explorer.hasConditions = !explorer.hasConditions)}
            >
              {explorer.hasConditions ? 'Hide' : 'Show'} filters and joins
            </button>
            {#if explorer.hasConditions && conditions > 40}
              <span>The first 40 of {formatCount(conditions)}</span>
            {/if}
          {/if}
          {#if explorer.unfolded.size}
            <button
              class="lin-link"
              data-testid="btn-lineage-refold"
              onclick={() => explorer.fold()}
            >
              Fold steps
            </button>
          {/if}
        {:else if focus}
          <span>Click to select. Double-click to show lineage.</span>
          {#if explorer.isGrown}
            <button class="lin-link" data-testid="btn-lineage-tidy" onclick={() => explorer.tidy()}>
              Tidy up
            </button>
          {/if}
        {:else}
          <span>Click a table or view to show its lineage.</span>
        {/if}
      {/snippet}
      {#if isSummaryShown}
        <div
          class="absolute inset-x-0 top-0 z-10 flex h-11 items-center gap-3 border-b border-line bg-page px-4 text-[14px]"
          data-no-drag
        >
          <p class="truncate" data-testid="box-lineage-summary">
            {#each summary as part}{#if typeof part === 'string'}{part}{:else if 'strong' in part}<strong
                  class="font-semibold">{part.strong}</strong
                >{:else}<button class="lin-link" onclick={() => explorer.show(part.relation)}
                  >{graph.names[part.relation]}</button
                >{/if}{/each}
          </p>
          <button
            class="lin-link shrink-0 text-[13px] text-(--lin-muted)"
            data-testid="btn-lineage-summary"
            onclick={toggleSummary}
          >
            Hide
          </button>
        </div>
      {:else}
        <button
          class="fd fd-info absolute top-3 left-3 z-10 btn-icon border border-(--lin-stone) bg-panel text-[16px]"
          aria-label="Show the summary"
          title="Show the summary"
          data-no-drag
          data-testid="btn-lineage-summary"
          onclick={toggleSummary}
        ></button>
      {/if}
    </ExplorerCanvas>
    {#if subject}
      <ExplorerPanel {explorer} item={subject} {code} {onrevealspan}></ExplorerPanel>
    {/if}
  </div>
</div>
