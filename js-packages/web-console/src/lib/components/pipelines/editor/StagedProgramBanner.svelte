<script lang="ts">
  import { Tooltip } from 'common-ui'
  import IconLoader from '#assets/icons/generic/loader-alt.svg?component'
  import type { StagedProgramBannerState } from '#lib/functions/pipelines/stagedProgram.ts'

  let {
    state,
    showDiff = $bindable(false),
    canDiff,
    diffSubject,
    canApply,
    onDiscard,
    onApply
  }: {
    state: StagedProgramBannerState
    /** Whether the editor shows the diff with the running program */
    showDiff?: boolean
    /** Whether the open file has a running version to compare with */
    canDiff: boolean
    /** What the diff compares: 'SQL' when only the SQL file has a running version */
    diffSubject: 'SQL' | 'code'
    /** Whether the user may discard the changes and restart the pipeline */
    canApply: boolean
    onDiscard: () => void
    onApply: () => void
  } = $props()

  let diffTooltip = $derived(
    !canDiff
      ? 'Diff for this file is not available'
      : `${showDiff ? 'Hide' : 'View'} pipeline ${diffSubject} diff`
  )
</script>

<div
  class="flex flex-wrap items-center gap-x-4 gap-y-2 border-b border-line preset-tonal-warning px-5 py-2"
  data-testid="box-staged-program-banner"
>
  <div class="flex min-w-0 items-center gap-2">
    <!-- A 16px box for both icons, so that the message does not move when they swap -->
    <span class="flex size-4 flex-none items-center justify-center">
      {#if state.isRestarting || state.isCompiling}
        <IconLoader
          class="size-4 animate-spin fill-current"
          data-testid="box-staged-program-spinner"
        ></IconLoader>
      {:else}
        <span class="fd fd-pen text-[16px]"></span>
      {/if}
    </span>
    <span class="truncate">
      <span class="font-medium">{state.title}</span> · {state.message}
    </span>
  </div>
  <div class="ml-auto flex flex-nowrap items-center gap-2">
    <!-- Some browsers send no mouse events to a disabled button, so the tooltip attaches to the
         wrapper. -->
    <div class="flex">
      <!-- A 24px square, the height of the btn-sm buttons next to it -->
      <button
        class="fd fd-file-diff btn-icon box-border! size-6! p-0! text-[16px] {showDiff
          ? 'preset-tonal-surface'
          : ''}"
        aria-label={diffTooltip}
        aria-pressed={showDiff}
        disabled={!canDiff}
        onclick={() => (showDiff = !showDiff)}
        data-testid="btn-staged-program-diff"
      ></button>
    </div>
    <Tooltip placement="top">{diffTooltip}</Tooltip>
    {#if !state.isRestarting}
      <button
        class="btn preset-outlined-surface-200-800 btn-sm"
        disabled={!canApply}
        onclick={onDiscard}
        data-testid="btn-staged-program-discard"
      >
        Discard
      </button>
    {/if}
    {#if state.apply}
      <!-- Attaches the tooltip to the wrapper, as for the diff button -->
      <div class="flex">
        <button
          class="btn btn-sm {state.apply.action === 'unschedule'
            ? 'preset-outlined-surface-200-800'
            : 'preset-filled-primary-500'}"
          disabled={!canApply || state.apply.isDisabled}
          onclick={onApply}
          data-testid="btn-staged-program-apply"
        >
          {state.apply.label}
        </button>
      </div>
      {#if state.apply.action === 'schedule'}
        <Tooltip placement="top">Restarts when your changes compile</Tooltip>
      {/if}
    {/if}
  </div>
</div>
