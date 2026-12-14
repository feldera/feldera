<script lang="ts">
  import { InlineDropdown } from 'common-ui'
  import { errorTextClass } from 'common-ui/statusTone'
  import { shortenVersion } from 'profiler-layout'
  import { slide } from 'svelte/transition'
  import IconLoader from '#assets/icons/generic/loader-alt.svg?component'
  import RBAC from '#lib/components/auth/RBAC.svelte'
  // import type { PipelineDiff } from '#lib/services/manager/index.ts'
  import type { PipelineDiff } from '#lib/types/pipelineManager.ts'
  import type { Snippet } from '#lib/types/svelte.ts'

  const {
    changes,
    onCancel,
    onApprove,
    titleEnd,
    description = 'This pipeline has been modified while it was suspended. Please review the following updates before resuming.',
    approveLabel = 'Approve and continue',
    approvingLabel = 'Approving...',
    isApproveDisabled = false,
    isStateLost = false,
    versionChange
  }: {
    changes: PipelineDiff
    onCancel: () => void
    onApprove: () => Promise<void>
    titleEnd?: Snippet
    description?: string
    approveLabel?: string
    approvingLabel?: string
    isApproveDisabled?: boolean
    /**
     * Whether the pipeline starts without its state, so that all tables restart empty and all
     * views recompute. The lists then show which tables and views changed.
     */
    isStateLost?: boolean
    /** The Feldera versions that compiled the running and the new program, when they differ */
    versionChange?: { from: string; to: string }
  } = $props()

  let showFullVersions = $state(false)

  const numRelationsToRemove = $derived(
    changes.tables.removed.length + changes.views.removed.length
  )
  const numTablesToBackfill = $derived(changes.tables.modified.length + changes.tables.added.length)
  const numViewsToRecompute = $derived(changes.views.modified.length + changes.views.added.length)
  const numConnectorsToRemove = $derived(
    changes.inputConnectors.removed.length + changes.outputConnectors.removed.length
  )
  const numConnectorsToBackfill = $derived(
    changes.inputConnectors.modified.length + changes.inputConnectors.added.length
  )
  const numConnectorsToRecompute = $derived(
    changes.outputConnectors.modified.length + changes.outputConnectors.added.length
  )
  let showDeleted = $state(true)
  let showToReinitialize = $state(true)
  let showToRecompute = $state(true)
  let showConnectorsDeleted = $state(true)
  let showConnectorsToReinitialize = $state(true)
  let showConnectorsToRecompute = $state(true)

  let approvingPromise: Promise<void> = $state(Promise.resolve())

  const keepFooterAtBottom = false
</script>

<div
  class="bg-white-dark sticky -top-4 z-10 -m-4 mb-0 flex flex-nowrap justify-between p-4 md:-top-6 md:-m-6 md:mb-0 md:p-6"
>
  <div class="place-self-center text-2xl font-semibold">Review pipeline changes</div>
  {@render titleEnd?.()}
</div>
<!-- The lists of a group take two columns when the drawer is wide, whatever the window width -->
<div class="@container flex flex-col gap-2 md:gap-4">
  {#if isStateLost}
    <div
      class="flex gap-2 rounded-container preset-tonal-warning p-4"
      data-testid="box-review-state-lost"
    >
      <span class="fd fd-triangle-alert mt-0.5 text-[16px]"></span>
      <div>
        <div class="font-semibold">The pipeline loses its state</div>
        <div>
          The restart stops the pipeline without a checkpoint. All tables restart empty, and all
          views recompute.
        </div>
      </div>
    </div>
  {/if}
  {#if changes.error}
    <div class="mb-4 rounded-container border border-warning-500 p-4 text-warning-950-50">
      <div class="flex items-center gap-2">
        <span class="fd fd-circle-alert text-[20px] text-warning-500"></span>
        <span class="font-semibold">Error computing changes</span>
      </div>
      <div class="mt-2">{changes.error}</div>
    </div>
  {/if}

  <div class="flex flex-col gap-1">
    <div>{description}</div>
  </div>

  <div>
    {#if versionChange}
      <div>
        Version change: from {shortenVersion(versionChange.from)} to {shortenVersion(
          versionChange.to
        )}
        <button
          onclick={() => (showFullVersions = !showFullVersions)}
          class="text-surface-600-400 underline hover:text-surface-950-50"
          data-testid="btn-review-version-change"
        >
          {showFullVersions ? 'Show less' : 'Show more'}
        </button>
      </div>
      {#if showFullVersions}
        <div class="break-all text-surface-950-50" transition:slide>
          <div>From: {versionChange.from}</div>
          <div>To: {versionChange.to}</div>
        </div>
      {/if}
    {/if}
  </div>

  {#snippet list(title: string, items: string[], iconClass: string, itemClass?: string)}
    <div class="flex flex-col gap-2">
      <div class="flex flex-nowrap items-center gap-2">
        <span class="text-[16px] {iconClass}"></span>
        {title}:
      </div>
      {#each items as item}
        <div class="{itemClass} pl-6">
          {item}
        </div>
      {/each}
    </div>
  {/snippet}

  {#snippet dropdownHeader(open: boolean, toggle: () => void, title: Snippet)}
    <div
      class="flex w-fit cursor-pointer items-center gap-2 py-2"
      onclick={toggle}
      role="presentation"
    >
      <div
        class={'fd fd-chevron-down text-[20px] transition-transform ' + (open ? 'rotate-180' : '')}
      ></div>
      <span class="text-lg font-semibold">
        {@render title()}
      </span>
    </div>
  {/snippet}

  {#if numRelationsToRemove}
    <div>
      <InlineDropdown bind:open={showDeleted}>
        {#snippet header(open, toggle)}
          {#snippet title()}
            {numRelationsToRemove === 1
              ? `One deleted table or view`
              : `${numRelationsToRemove} deleted tables and views`}
          {/snippet}
          {@render dropdownHeader(open, toggle, title)}
        {/snippet}
        {#snippet content()}
          <div transition:slide={{ duration: 150 }}>
            <div class="pb-4 text-surface-500">
              These resources have been deleted and will no longer be available
            </div>
            <div class="grid grid-cols-1 gap-4 @lg:grid-cols-2 @lg:gap-12">
              {#if changes.tables.removed.length > 0}
                {@render list(
                  'Deleted tables',
                  changes.tables.removed,
                  `fd fd-circle-slash ${errorTextClass}`,
                  'line-through'
                )}
              {/if}
              {#if changes.views.removed.length > 0}
                {@render list(
                  'Deleted views',
                  changes.views.removed,
                  `fd fd-circle-slash ${errorTextClass}`,
                  'line-through'
                )}
              {/if}
            </div>
          </div>
        {/snippet}
      </InlineDropdown>
    </div>
  {/if}

  {#if numTablesToBackfill}
    <div>
      <InlineDropdown bind:open={showToReinitialize}>
        {#snippet header(open, toggle)}
          {#snippet title()}
            {isStateLost
              ? numTablesToBackfill === 1
                ? `One changed table`
                : `${numTablesToBackfill} changed tables`
              : numTablesToBackfill === 1
                ? `One table to reinitialize`
                : `${numTablesToBackfill} tables to reinitialize`}
          {/snippet}
          {@render dropdownHeader(open, toggle, title)}
        {/snippet}
        {#snippet content()}
          <div transition:slide={{ duration: 150 }}>
            {#if !isStateLost}
              <div class="pb-4 text-surface-500">
                These tables will restart empty. Input connectors will backfill data from the
                beginning
              </div>
            {/if}
            <div class="grid grid-cols-1 gap-4 @lg:grid-cols-2 @lg:gap-12">
              {#if changes.tables.modified.length > 0}
                {@render list(
                  'Modified',
                  changes.tables.modified,
                  'fd fd-circle-alert text-warning-500'
                )}
              {/if}
              {#if changes.tables.added.length > 0}
                {@render list('New', changes.tables.added, 'fd fd-circle-plus text-success-500')}
              {/if}
            </div>
          </div>
        {/snippet}
      </InlineDropdown>
    </div>
  {/if}

  {#if numViewsToRecompute}
    <div>
      <InlineDropdown bind:open={showToRecompute}>
        {#snippet header(open, toggle)}
          {#snippet title()}
            {isStateLost
              ? numViewsToRecompute === 1
                ? `One changed view`
                : `${numViewsToRecompute} changed views`
              : numViewsToRecompute === 1
                ? `One view to recompute`
                : `${numViewsToRecompute} views to recompute`}
          {/snippet}
          {@render dropdownHeader(open, toggle, title)}
        {/snippet}
        {#snippet content()}
          <div transition:slide={{ duration: 150 }}>
            {#if !isStateLost}
              <div class="pb-4 text-surface-500">
                These views will be fully recomputed and streamed to any attached output connectors
              </div>
            {/if}
            <div class="grid grid-cols-1 gap-4 @lg:grid-cols-2 @lg:gap-12">
              {#if changes.views.modified.length > 0}
                {@render list(
                  'Modified',
                  changes.views.modified,
                  'fd fd-circle-alert text-warning-500'
                )}
              {/if}
              {#if changes.views.added.length > 0}
                {@render list('New', changes.views.added, 'fd fd-circle-plus text-success-500')}
              {/if}
            </div>
          </div>
        {/snippet}
      </InlineDropdown>
    </div>
  {/if}

  {#if numConnectorsToRemove}
    <div>
      <InlineDropdown bind:open={showConnectorsDeleted}>
        {#snippet header(open, toggle)}
          {#snippet title()}
            {numConnectorsToRemove === 1
              ? `One deleted connector`
              : `${numConnectorsToRemove} deleted connectors`}
          {/snippet}
          {@render dropdownHeader(open, toggle, title)}
        {/snippet}
        {#snippet content()}
          <div transition:slide={{ duration: 150 }}>
            <div class="pb-4 text-surface-500">These connectors have been deleted.</div>
            <div class="grid grid-cols-1 gap-4 @lg:grid-cols-2 @lg:gap-12">
              {#if changes.inputConnectors.removed.length > 0}
                {@render list(
                  'Deleted input connectors',
                  changes.inputConnectors.removed,
                  `fd fd-circle-slash ${errorTextClass}`,
                  'line-through'
                )}
              {/if}
              {#if changes.outputConnectors.removed.length > 0}
                {@render list(
                  'Deleted output connectors',
                  changes.outputConnectors.removed,
                  `fd fd-circle-slash ${errorTextClass}`,
                  'line-through'
                )}
              {/if}
            </div>
          </div>
        {/snippet}
      </InlineDropdown>
    </div>
  {/if}

  {#if numConnectorsToBackfill}
    <div>
      <InlineDropdown bind:open={showConnectorsToReinitialize}>
        {#snippet header(open, toggle)}
          {#snippet title()}
            {numConnectorsToBackfill === 1
              ? `One input connector to reinitialize`
              : `${numConnectorsToBackfill} input connectors to reinitialize`}
          {/snippet}
          {@render dropdownHeader(open, toggle, title)}
        {/snippet}
        {#snippet content()}
          <div transition:slide={{ duration: 150 }}>
            <div class="pb-4 text-surface-500">
              These input connectors will be reset to the initial state.
            </div>
            <div class="grid grid-cols-1 gap-4 @lg:grid-cols-2 @lg:gap-12">
              {#if changes.inputConnectors.modified.length > 0}
                {@render list(
                  'Modified',
                  changes.inputConnectors.modified,
                  'fd fd-circle-alert text-warning-500'
                )}
              {/if}
              {#if changes.inputConnectors.added.length > 0}
                {@render list(
                  'New',
                  changes.inputConnectors.added,
                  'fd fd-circle-plus text-success-500'
                )}
              {/if}
            </div>
          </div>
        {/snippet}
      </InlineDropdown>
    </div>
  {/if}

  {#if numConnectorsToRecompute}
    <div>
      <InlineDropdown bind:open={showConnectorsToRecompute}>
        {#snippet header(open, toggle)}
          {#snippet title()}
            {numConnectorsToRecompute === 1
              ? `One output connector to recompute`
              : `${numConnectorsToRecompute} output connectors to recompute`}
          {/snippet}
          {@render dropdownHeader(open, toggle, title)}
        {/snippet}
        {#snippet content()}
          <div transition:slide={{ duration: 150 }}>
            <div class="pb-4 text-surface-500">
              These connectors will receive any future updates to the views they are attached to.
            </div>
            <div class="grid grid-cols-1 gap-4 @lg:grid-cols-2 @lg:gap-12">
              {#if changes.outputConnectors.modified.length > 0}
                {@render list(
                  'Modified',
                  changes.outputConnectors.modified,
                  'fd fd-circle-alert text-warning-500'
                )}
              {/if}
              {#if changes.outputConnectors.added.length > 0}
                {@render list(
                  'New',
                  changes.outputConnectors.added,
                  'fd fd-circle-plus text-success-500'
                )}
              {/if}
            </div>
          </div>
        {/snippet}
      </InlineDropdown>
    </div>
  {/if}
</div>

{#if keepFooterAtBottom}
  <div class="flex-grow"></div>
{/if}
<div class="bg-white-dark sticky bottom-0">
  <div class="flex justify-start gap-4 py-4 md:gap-6 md:py-4">
    <!-- Approving resumes a running pipeline, so gate it on exec:pipeline.
         The change review itself stays visible; only the apply action is gated. -->
    <RBAC require="exec:pipeline">
      {#await approvingPromise}
        <button class="pointer-events-none btn preset-filled-primary-500 pr-8">
          <IconLoader class="mr-4 h-5 flex-none animate-spin fill-surface-50"></IconLoader>
          {approvingLabel}
        </button>
      {:then _}
        <button
          class="btn preset-filled-primary-500"
          disabled={isApproveDisabled}
          data-testid="btn-review-approve"
          onclick={() => {
            approvingPromise = onApprove().then(() => onCancel())
          }}
        >
          {approveLabel}
        </button>
      {/await}
    </RBAC>
    <button
      class="btn preset-tonal-surface"
      onclick={() => {
        onCancel()
      }}
    >
      Cancel
    </button>
  </div>
</div>
