<script lang="ts">
  import { errorTextClass } from 'common-ui/statusTone'
  import { toast } from 'svelte-french-toast'
  import JSONbig from 'true-json-bigint'
  import IconLoader from '#assets/icons/generic/loader-alt.svg?component'
  import GenericDialog from '#lib/components/dialogs/GenericDialog.svelte'
  import MultiJSONDialog from '#lib/components/dialogs/MultiJSONDialog.svelte'
  import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'
  import { usePermission } from '#lib/compositions/usePermission.svelte.ts'
  import { getPipelineAction } from '#lib/compositions/usePipelineAction.svelte.ts'
  import { useToast } from '#lib/compositions/useToastNotification.ts'
  import type { WritablePipeline } from '#lib/compositions/useWritablePipeline.svelte.ts'
  import { editSettingsDisabledReason } from '#lib/functions/pipelines/status.ts'
  import {
    deletePipeline as _deletePipeline,
    type Pipeline
  } from '#lib/services/pipelineManager.ts'

  const {
    pipeline,
    pipelineBusy,
    hasButton = true
  }: {
    pipeline: WritablePipeline<true>
    pipelineBusy: boolean
    /** Without the button, the parent opens the dialog with `open`. */
    hasButton?: boolean
  } = $props()

  const globalDialog = useGlobalDialog()
  const { toastError } = useToast()
  const { postPipelineAction } = getPipelineAction()

  // Read-only callers may still open the dialog to view the config, but the
  // editors stay read-only and Save is hidden (no `onSave`). Editing needs
  // write:pipeline_config. When the caller can edit but the pipeline is busy,
  // Save shows disabled with the stop-the-pipeline hint.
  const canEditConfig = usePermission('write:pipeline_config')
  const configDisabledMessage = $derived(
    canEditConfig.allowed
      ? editSettingsDisabledReason(pipeline.current.status)
      : 'You have read-only access'
  )

  const isStorageNotClearedError = (e: unknown): boolean =>
    e instanceof Error && e.message.includes('not allowed while storage is not cleared')

  let clearStoragePhase: 'confirm' | 'progress' | 'error' = $state('confirm')
  let clearStorageProgressMessage = $state('Clearing storage...')
  let clearStorageError = $state('')
  let pendingPatch: Partial<Pipeline> | null = $state(null)
  let pendingJsonValues: Record<string, string> | null = $state(null)

  const savedJsonValues = $derived({
    runtimeConfig: JSONbig.stringify(pipeline.current.runtimeConfig, undefined, '  '),
    programConfig: JSONbig.stringify(pipeline.current.programConfig, undefined, '  ')
  })

  const goBackToConfig = () => {
    globalDialog.dialog = pipelineConfigurationsDialog
  }

  export function open() {
    pendingJsonValues = null
    globalDialog.dialog = pipelineConfigurationsDialog
  }

  const showClearStorageConfirm = (patch: Partial<Pipeline>) => {
    pendingPatch = patch
    clearStoragePhase = 'confirm'
    clearStorageError = ''
    globalDialog.dialog = clearStorageDialog
  }

  const doClearAndApply = async () => {
    clearStoragePhase = 'progress'
    clearStorageProgressMessage = 'Clearing storage...'
    try {
      const { waitFor } = await postPipelineAction(pipeline.current.name, 'clear')
      const cleared = await waitFor()
      if (!cleared) {
        throw new Error('Failed to clear storage')
      }
      clearStorageProgressMessage = 'Applying changes...'
      await pipeline.patch(pendingPatch!)
      if (globalDialog.dialog === clearStorageDialog) {
        globalDialog.dialog = null
      }
    } catch (e) {
      if (globalDialog.dialog === clearStorageDialog) {
        clearStoragePhase = 'error'
        clearStorageError = (e as Error).message
      } else {
        toastError('Failed to apply configuration')(e as Error)
      }
    }
  }

  const saveConfig = async (json: Record<string, string>) => {
    let patch: Partial<Pipeline> = {}
    try {
      patch.runtimeConfig = JSONbig.parse(json.runtimeConfig)
      patch.programConfig = JSONbig.parse(json.programConfig)
    } catch (e) {
      toastError('Saving pipeline config')(e as any)
      throw e
    }
    try {
      await pipeline.patch(patch)
    } catch (e) {
      if (isStorageNotClearedError(e)) {
        toast.dismiss()
        pendingJsonValues = json
        showClearStorageConfirm(patch)
      }
      throw e
    }
  }
</script>

{#if hasButton}
  <button
    class="fd fd-settings btn-icon btn-icon-sm preset-outlined-surface-200-800 text-[16px]"
    onclick={open}
    aria-label="Pipeline actions"
  ></button>
{/if}
<!-- <button
  class="group flex flex-nowrap items-center gap-2 rounded px-2 text-[20px] preset-tonal-surface hover:preset-filled-surface-100-900 sm:gap-3 sm:px-3"
  onclick={() => (globalDialog.dialog = pipelineConfigurationsDialog)}
  aria-label="Pipeline actions"
>
  <div class="fd fd-settings group-hover:preset-filled-surface-100-900"></div>
  {#if pipelineBusy}
    <Tooltip class="z-20 rounded bg-white text-surface-950-50 dark:bg-black" placement="top">
      Stop the pipeline to edit settings
    </Tooltip>
  {:else}
    <Tooltip class="z-20 rounded bg-white text-surface-950-50 dark:bg-black" placement="top">
      Compilation and runtime configuration
    </Tooltip>
  {/if}
  <span class="w-0 -translate-x-[1px] text-base text-surface-500">|</span>
  <div class="fd rotate-90 text-surface-500 {storageBound ? 'fd-mic' : 'fd-mic-off'}"></div>

  <Tooltip class="bg-white-dark z-20 rounded text-surface-950-50">
    {#if storageBound}
      Storage is in use, click to change
    {:else}
      Storage is not in use, click to change
    {/if}
  </Tooltip>
</button> -->

{#snippet pipelineConfigurationsDialog()}
  <MultiJSONDialog
    disabled={pipelineBusy}
    disabledMessage={configDisabledMessage}
    title={`Configure ${pipeline.current.name} pipeline`}
    refreshOnChange={!pendingJsonValues}
    values={pendingJsonValues ?? savedJsonValues}
    savedValues={savedJsonValues}
    metadata={{
      runtimeConfig: {
        title: `Runtime configuration`,
        editorClass: 'h-[40vh]',
        filePath: `file://pipelines/${pipeline.current.id}/RuntimeConfig.json`,
        readOnlyMessage: configDisabledMessage
      },
      programConfig: {
        title: `Compilation configuration`,
        editorClass: 'h-24',
        filePath: `file://pipelines/${pipeline.current.id}/ProgramConfig.json`,
        readOnlyMessage: configDisabledMessage
      }
    }}
    onSave={canEditConfig.allowed ? saveConfig : undefined}
  ></MultiJSONDialog>
{/snippet}

{#snippet clearStorageDialog()}
  {#if clearStoragePhase === 'confirm'}
    <div data-testid="box-clear-storage-confirm">
      <GenericDialog
        content={{
          title: 'Clear storage to apply changes?',
          description:
            'Storage must be cleared to apply these configuration changes. This will delete all checkpoints.',
          onSuccess: {
            name: 'Clear and apply',
            callback: doClearAndApply,
            'data-testid': 'button-confirm-clear-storage'
          },
          onCancel: {
            name: 'Back',
            callback: goBackToConfig
          }
        }}
        danger
        noclose
      ></GenericDialog>
    </div>
  {:else if clearStoragePhase === 'progress'}
    <div data-testid="box-clear-storage-progress">
      <GenericDialog
        content={{
          title: 'Applying configuration changes',
          onSuccess: {
            name: 'Continue in background',
            callback: () => {
              globalDialog.dialog = null
            },
            'data-testid': 'btn-continue-background'
          }
        }}
      >
        <div class="flex items-center gap-2">
          <IconLoader class="h-5 flex-none animate-spin fill-surface-950-50"></IconLoader>
          <span data-testid="box-clear-storage-progress-message">{clearStorageProgressMessage}</span
          >
        </div>
      </GenericDialog>
    </div>
  {:else}
    <div data-testid="box-clear-storage-error">
      <GenericDialog
        content={{
          title: 'Failed to apply changes',
          onSuccess: {
            name: 'Try again',
            callback: doClearAndApply,
            'data-testid': 'btn-try-again'
          },
          onCancel: {
            name: 'Back',
            callback: goBackToConfig
          }
        }}
        noclose
      >
        <span
          class="whitespace-pre-wrap {errorTextClass}"
          data-testid="box-clear-storage-error-message">{clearStorageError}</span
        >
      </GenericDialog>
    </div>
  {/if}
{/snippet}
