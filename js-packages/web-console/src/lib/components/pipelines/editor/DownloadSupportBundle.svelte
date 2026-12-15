<script lang="ts">
  import { Tooltip } from 'common-ui'
  import SplitButton from '#lib/components/common/SplitButton.svelte'
  import DownloadProgressDisplay from '#lib/components/dialogs/DownloadProgressDisplay.svelte'
  import GenericDialog from '#lib/components/dialogs/GenericDialog.svelte'
  import SupportBundlePopup from '#lib/components/supportBundle/SupportBundlePopup.svelte'
  import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'
  import { useLocalStorage } from '#lib/compositions/localStore.svelte.js'
  import { openRemoteBundleTab } from '#lib/compositions/profileBundleHandoff.ts'
  import { useDownloadProgress } from '#lib/compositions/useDownloadProgress.svelte.ts'
  import { usePipelineManager } from '#lib/compositions/usePipelineManager.svelte.ts'
  import type { SupportBundleOptions } from '#lib/services/pipelineManager.ts'

  const { pipelineName }: { pipelineName: string } = $props()

  const api = usePipelineManager()
  const globalDialog = useGlobalDialog()
  const collectNewData = useLocalStorage('layout/pipelines/supportBundle/collect', true)

  let isDownloading = $state(false)
  let cancelDownload: (() => void) | null = null

  // The form exposes only the boolean toggles; `limit` is set server-side.
  type BundleToggles = Omit<SupportBundleOptions, 'limit'>
  const defaultData: BundleToggles = {
    circuit_profile: true,
    heap_profile: true,
    logs: true,
    metrics: true,
    pipeline_config: true,
    source_code: true,
    no_user_data: false,
    stats: true,
    system_config: true,
    dataflow_graph: true,
    pipeline_events: true,
    collect: true
  }
  let downloadData: BundleToggles = $state(defaultData)

  const progress = useDownloadProgress()

  const submitDownload = async () => {
    isDownloading = true
    progress.reset()
    cancelDownload = null

    const result = api.downloadPipelineSupportBundle(
      pipelineName,
      { ...downloadData, logs: downloadData.logs && !downloadData.no_user_data },
      progress.onProgress
    )
    cancelDownload = () => {
      result.cancel()
      isDownloading = false
    }
    await result.dataPromise

    isDownloading = false
    cancelDownload = null
    globalDialog.dialog = null
  }

  const fields = {
    circuit_profile: { label: 'Circuit profile' },
    heap_profile: { label: 'Heap profile' },
    logs: { label: 'Logs' },
    metrics: { label: 'Metrics' },
    pipeline_config: { label: 'Pipeline config' },
    source_code: { label: 'Source code' },
    stats: { label: 'Stats' },
    system_config: { label: 'System config' },
    dataflow_graph: { label: 'Dataflow graph' },
    pipeline_events: { label: 'Pipeline events' },
    collect: { label: 'Collect new data' }
  }
</script>

<!-- Split button: [View Support Bundle] [▾] -->
<SupportBundlePopup
  wrapperClass="flex"
  bind:collectNewData={collectNewData.value}
  onDownload={() => {
    downloadData = { ...defaultData, collect: collectNewData.value }
    globalDialog.dialog = supportBundleDialog
  }}
>
  {#snippet trigger(toggle)}
    <SplitButton
      size="sm"
      ontoggle={toggle}
      toggleLabel="Support bundle options"
      variant="outlined"
    >
      <button
        class="btn preset-outlined-surface-200-800 btn-sm"
        onclick={() => openRemoteBundleTab(pipelineName, collectNewData.value)}
        title="Open profile viewer in a new tab"
        data-testid="btn-view-profile"
      >
        <span class="fd fd-file-search text-secondary-500"></span>
        <span class="hidden sm:inline">View profile</span>
        <span class="inline sm:hidden">Profile</span>
      </button>
    </SplitButton>
  {/snippet}
</SupportBundlePopup>
<Tooltip placement="top" class="w-[240px] text-wrap">
  View pipeline support bundle (logs, metrics, profile) in a new tab
</Tooltip>

{#snippet supportBundleDialog()}
  <GenericDialog
    content={{
      title: 'Download Support Bundle',
      onSuccess: { name: 'Download', callback: submitDownload },
      onCancel: { callback: () => cancelDownload?.() }
    }}
    disabled={isDownloading}
  >
    <div class="-mt-2 pb-2 font-semibold">{pipelineName}</div>
    {#if isDownloading}
      <DownloadProgressDisplay {progress} label="Downloading support bundle..." />
    {:else}
      Select the details you want to include in the bundle
      {@render supportBundleForm()}
    {/if}
  </GenericDialog>
{/snippet}

{#snippet supportBundleForm()}
  <!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
  <form class="flex flex-col gap-3">
    {#each Object.entries(fields) as [key, { label }]}
      {@const disabled = key === 'logs' && downloadData.no_user_data}
      <div class="flex items-center gap-4">
        <input
          type="checkbox"
          id={key}
          {disabled}
          checked={!disabled && downloadData[key as keyof BundleToggles]}
          onchange={(event) =>
            (downloadData[key as keyof BundleToggles] = event.currentTarget.checked)}
          class="checkbox"
        />
        <label for={key} class="cursor-pointer font-medium">{label}</label>
      </div>
    {/each}
    <div class="flex items-center gap-4 border-t pt-3">
      <input
        type="checkbox"
        id="no_user_data"
        aria-describedby="no_user_data_help"
        bind:checked={downloadData.no_user_data}
        class="checkbox"
      />
      <div>
        <label for="no_user_data" class="cursor-pointer font-medium">No user data</label>
        <p id="no_user_data_help" class="text-sm text-surface-600-400">
          Replaces connector error messages that can quote data records with a fixed text, and
          leaves out the logs. Use it when the bundle must not contain data that the pipeline
          processed.
        </p>
      </div>
    </div>
  </form>
{/snippet}
