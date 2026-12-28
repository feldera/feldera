<script lang="ts">
  import triagePlugins, { createBundle, TriageResults } from 'virtual:feldera-triage-plugins'
  import { Progress } from '@skeletonlabs/skeleton-svelte'
  import { nonNull } from 'common-lib/function'
  import type { ConnectorMetrics, ConnectorStatus } from 'common-ui/connectorMetrics'
  import type { PipelineMonitorEvent } from 'common-ui/pipelineHealth'
  import {
    createLoadGuard,
    type GlobalMetrics,
    getSuitableProfiles,
    type LineageGraph,
    processProfileFiles,
    type SourceFile,
    SupportBundleViewerLayout,
    type ZipItem
  } from 'profiler-layout'
  import type { CircuitProfile } from 'profiler-lib'
  import { fade } from 'svelte/transition'
  import Popup from '#lib/components/common/Popup.svelte'
  import AppHeader from '#lib/components/layout/AppHeader.svelte'
  import PipelineBreadcrumbs from '#lib/components/layout/PipelineBreadcrumbs.svelte'
  import SupportBundleConfirm from '#lib/components/supportBundle/SupportBundleConfirm.svelte'
  import SupportBundleMenu from '#lib/components/supportBundle/SupportBundleMenu.svelte'
  import { useLayoutSettings } from '#lib/compositions/layout/useLayoutSettings.svelte.ts'
  import { receiveUploadedBundle, storedBundleUrl } from '#lib/compositions/profileBundleHandoff.ts'
  import { type PickedBundle, useBundlePicker } from '#lib/compositions/useBundlePicker.ts'
  import { useDarkMode } from '#lib/compositions/useDarkMode.svelte.ts'
  import { useDownloadProgress } from '#lib/compositions/useDownloadProgress.svelte.ts'
  import { usePipelineManager } from '#lib/compositions/usePipelineManager.svelte.ts'
  import { useToast } from '#lib/compositions/useToastNotification.ts'
  import { resolve } from '#lib/functions/svelte.ts'
  import {
    type BundleHistoryEntry,
    isPermissionRequired,
    markBundleOpenedNow,
    resolveStoredBundle
  } from '#lib/services/supportBundleHistory.ts'
  import { goto } from '$app/navigation'

  const { data } = $props()
  const { pipelineName, source, collect, channel, bundle: storedBundleId } = data

  const api = usePipelineManager()
  const toast = useToast()
  const layoutSettings = useLayoutSettings()
  const picker = useBundlePicker()
  const darkMode = useDarkMode()

  let downloadProgress = useDownloadProgress()
  // If the URL provides no pipelineName, the remote-download path has no
  // target. Surface the empty state immediately instead of issuing a request
  // that would 404 — the user can still upload a bundle from disk.
  let isLoading = $state(source === 'remote' ? !!pipelineName : true)
  let errorMessage = $state('')
  // Pipeline name from the loaded bundle's pipeline_config.json. Used as a
  // fallback in the breadcrumb when the URL didn't supply one.
  let bundlePipelineName: string | undefined = $state(undefined)
  const displayPipelineName = $derived(pipelineName || bundlePipelineName || '')

  // Bundle contents are large and never mutated in place, so `$state.raw` keeps Svelte
  // from wrapping them in deep proxies.
  let profileFiles: [Date, ZipItem[]][] = $state.raw([])
  let selectedProfile: Date | null = $state(null)
  let profileData: {
    profile: CircuitProfile | undefined
    profileError: string | undefined
    logText: string | undefined
    globalMetrics: GlobalMetrics | undefined
    connectorMetrics: ConnectorMetrics | undefined
    connectorStatus: ConnectorStatus | undefined
    runtimeConfig: unknown
    pipelineEvents: PipelineMonitorEvent[] | undefined
    sourceFiles: SourceFile[] | undefined
    lineage: LineageGraph | undefined
    lineageError: string | undefined
  } | null = $state.raw(null)
  let triageResults: TriageResults = $state(new TriageResults())
  // `true` while ELK is running the layout pass on the current profile. The flag flips back
  // to `false` once `layoutstop` fires inside profiler-lib.
  let isRendering = $state(false)

  let collectNewData = $state(collect)
  let fileInput: HTMLInputElement | null = $state(null)
  // Set when the URL names a bundle in the history. The page then knows where the
  // archive is, but may still need the user to give permission to read it, which
  // browsers forget from one visit to the next.
  let pendingBundle: BundleHistoryEntry | null = $state(null)

  const withLoadGuard = createLoadGuard({
    setLoading: (loading) => {
      isLoading = loading
    },
    onFinally: () => downloadProgress.reset()
  })

  const onLoadError = (fallback: string) => (e: unknown) => {
    errorMessage = e instanceof Error && e.message ? e.message : fallback
  }

  async function loadProfile(timestamp: Date) {
    const files = profileFiles.find(([d]) => d.getTime() === timestamp.getTime())
    if (!files) {
      return
    }
    const processed = await processProfileFiles(files[1])

    let tr: TriageResults
    if (triagePlugins.length > 0) {
      try {
        const bundle = await createBundle(files[1])
        tr = new TriageResults()
        triagePlugins.forEach((p) => p.triage(bundle, tr))
      } catch (e) {
        tr = new TriageResults()
        toast.toastError('Running triage plugins')(
          e instanceof Error ? e : new Error(String(e)),
          10000
        )
      }
    } else {
      tr = new TriageResults()
    }
    triageResults = tr
    selectedProfile = timestamp
    if (processed.pipelineName) {
      bundlePipelineName = processed.pipelineName
    }
    profileData = {
      profile: processed.profile,
      profileError: processed.profileError,
      logText: processed.logText,
      globalMetrics: processed.globalMetrics,
      connectorMetrics: processed.connectorMetrics,
      connectorStatus: processed.connectorStatus,
      runtimeConfig: processed.runtimeConfig,
      pipelineEvents: processed.pipelineEvents,
      sourceFiles: processed.sourceFiles,
      lineage: processed.lineage,
      lineageError: processed.lineageError
    }
  }

  const processZipBundle = async (zipData: Uint8Array, emptyMessage: string) => {
    const suitableProfiles = getSuitableProfiles(zipData)
    if (suitableProfiles.length === 0) {
      throw new Error(emptyMessage)
    }
    profileFiles = suitableProfiles
    await loadProfile(suitableProfiles.at(-1)![0])
  }

  errorMessage = ''
  if (source === 'upload' || pipelineName) {
    withLoadGuard(async () => {
      if (source === 'upload') {
        if (storedBundleId !== undefined) {
          // Read the archive from the history, so reloading this URL reopens the
          // bundle. A malformed id is passed as `undefined`, which makes
          // `resolveStoredBundle` throw the same "no longer in the history" error
          // as an id that is not in the history.
          const entry = await resolveStoredBundle(
            storedBundleId === 'invalid' ? undefined : storedBundleId
          )
          const archive = await readStoredArchive(entry)
          if (!archive) {
            // Giving permission has to happen inside a click, so the empty state
            // below offers a button that asks for it.
            pendingBundle = entry
            return
          }
          await loadStoredArchive(archive, entry.id)
          return
        }
        // With no history entry, the only way to load the bundle in a new tab
        // is to directly send the bundle bytes from the tab the user picked the bundle in.
        // This happens as a last resort mechanism when the browser does not issue file handles,
        // and the archive is too large to cache.
        const buffer = await receiveUploadedBundle(channel)
        await processZipBundle(
          new Uint8Array(buffer),
          'No readable data found in the uploaded bundle.'
        )
      } else {
        downloadProgress.onProgress(0, 1)
        const { dataPromise } = api.getPipelineSupportBundle(
          pipelineName,
          {
            collect,
            circuit_profile: true,
            pipeline_config: true,
            dataflow_graph: true,
            logs: true
          },
          downloadProgress.onProgress
        )
        const supportBundle = await dataPromise
        await processZipBundle(
          new Uint8Array(await supportBundle.data.arrayBuffer()),
          'No readable data found. Try enabling "Collect new data".'
        )
      }
    }, onLoadError('Failed to load the profile bundle.'))
  }

  async function handleLoadRemote() {
    profileData = null
    errorMessage = ''
    await withLoadGuard(async () => {
      downloadProgress.onProgress(0, 1)
      const { dataPromise } = api.getPipelineSupportBundle(
        pipelineName,
        {
          collect: collectNewData,
          circuit_profile: true,
          pipeline_config: true,
          dataflow_graph: true,
          logs: true
        },
        downloadProgress.onProgress
      )
      const bundle = await dataPromise
      await processZipBundle(
        new Uint8Array(await bundle.data.arrayBuffer()),
        'No readable data found. Try enabling "Collect new data".'
      )
    }, onLoadError('Failed to download the profile bundle.'))
  }

  /**
   * Loads a bundle the user picked in this tab. Where the bundle has a history entry,
   * its id goes into the URL, so that reloading the tab opens the same bundle again.
   */
  async function handlePickedBundle(bundle: PickedBundle) {
    profileData = null
    errorMessage = ''
    pendingBundle = null
    if (bundle.bundleId !== undefined) {
      goto(storedBundleUrl(bundle.bundleId), { shallow: true, replace: true })
    }
    await withLoadGuard(async () => {
      downloadProgress.onProgress(0, 1)
      await processZipBundle(
        await bundle.read(),
        'No suitable profiles found in the selected bundle.'
      )
    }, onLoadError('Failed to load the selected bundle.'))
  }

  /**
   * Lets the user pick a bundle from disk, with `showOpenFilePicker` where the browser
   * has it and with the `<input type=file>` below where it does not.
   */
  async function pickBundle() {
    if (!picker.isSupported) {
      fileInput?.click()
      return
    }
    try {
      const bundle = await picker.pick()
      if (bundle) {
        await handlePickedBundle(bundle)
      }
    } catch (e) {
      toast.toastError('Opening support bundle')(
        e instanceof Error ? e : new Error(String(e)),
        8000
      )
    }
  }

  /**
   * The archive bytes behind a history entry, or null when reading it needs the user's
   * permission. Asking for the user's permission has to happen inside a click handler.
   */
  async function readStoredArchive(entry: BundleHistoryEntry) {
    try {
      return await entry.ops.read()
    } catch (e) {
      if (isPermissionRequired(e)) {
        return null
      }
      throw e
    }
  }

  /**
   * Loads an archive that came out of the history, and records that its entry was
   * opened now.
   * The bookkeeping must not fail the load, so its failure is only logged.
   */
  async function loadStoredArchive(archive: Uint8Array, entryId: number) {
    profileData = null
    downloadProgress.onProgress(0, 1)
    markBundleOpenedNow(entryId).catch((e) =>
      console.warn('Failed to record the support bundle as opened:', e)
    )
    await processZipBundle(archive, 'No suitable profiles found in the stored bundle.')
  }

  /**
   * Asks the user for permission to read the file, from inside the click that called
   * this, and then loads the bundle.
   */
  async function grantAndLoadStoredBundle(entry: BundleHistoryEntry) {
    errorMessage = ''
    await withLoadGuard(async () => {
      // A bundle stored as a copy of the archive offers nothing to ask, and needs
      // nothing: the copy is this site's own data.
      const granted = (await entry.ops.requestPermission?.()) ?? true
      if (!granted) {
        throw new Error(
          `Reading ${entry.name} needs access to the file. Click "Open from disk" and ` +
            'allow access when the browser asks, or open the bundle from disk again.'
        )
      }
      await loadStoredArchive(await entry.ops.read(), entry.id)
    }, onLoadError('Failed to open the support bundle.'))
  }

  async function handleSelectTimestamp(timestamp: Date) {
    errorMessage = ''
    await withLoadGuard(
      () => loadProfile(timestamp),
      onLoadError('Failed to load the selected profile snapshot.')
    )
  }
</script>

<svelte:head>
  <title>{displayPipelineName ? `${displayPipelineName} | ` : ''}Profile Viewer</title>
</svelte:head>

<input
  type="file"
  accept=".zip"
  bind:this={fileInput}
  onchange={async (e) => {
    const file = (e.currentTarget as HTMLInputElement).files?.[0]
    if (file) {
      ;(e.currentTarget as HTMLInputElement).value = ''
      handlePickedBundle(await picker.fromFile(file))
    }
  }}
  class="hidden"
  data-testid="input-open-support-bundle"
/>

<div
  class="font-dm-sans flex h-screen flex-col overflow-hidden"
  data-testid="box-profile-viewer-page"
>
  <AppHeader>
    {#snippet afterStart()}
      <PipelineBreadcrumbs
        breadcrumbs={[
          { text: 'Home', href: resolve('/') },
          ...(displayPipelineName
            ? [
                {
                  text: displayPipelineName,
                  href: pipelineName
                    ? resolve(`/pipelines/${encodeURIComponent(pipelineName)}/`)
                    : undefined
                }
              ]
            : []),
          { text: 'Profile Viewer', href: resolve('/profile-viewer') }
        ]}
      />
    {/snippet}
  </AppHeader>

  <!-- Thin progress bar shown above the layout while a profile is loading or being drawn.
       `percent === null` keeps it indeterminate (the layout engine has no progress signal,
       so the "rendering" pass cannot report a fraction). `visible === false` collapses the
       row to zero height instead of unmounting, so successive uses (download → render) flow
       without layout jumps. -->
  {#snippet progressBar(visible: boolean, percent: number | null)}
    <div class=" px-4 {visible ? '' : 'h-0 opacity-0'} transition-opacity">
      <Progress class="-mt-1 h-1" value={percent} max={100}>
        <Progress.Track>
          <Progress.Range class="bg-secondary-500" />
        </Progress.Track>
      </Progress>
    </div>
  {/snippet}
  <!-- Download takes precedence: while the bundle is still arriving there is nothing to
       render yet, and once it has, `downloadProgress.percent` is reset to null and we display
       the indeterminate rendering bar while the diagram layout is computed. -->
  {#if nonNull(downloadProgress.percent)}
    {@render progressBar(true, downloadProgress.percent ?? null)}
  {:else}
    {@render progressBar(isRendering, null)}
  {/if}

  {#if isLoading && !profileData}
    <div class="flex flex-1 flex-col items-center justify-center gap-4">
      {#if errorMessage}
        <div class="max-w-lg rounded preset-outlined-error-600-400 p-4 text-center">
          {errorMessage}
        </div>
        {#if pipelineName}
          <button class="btn preset-filled-primary-500" onclick={handleLoadRemote}> Retry </button>
        {/if}
      {:else}
        <div class="flex items-center gap-3">
          <div
            class="h-6 w-6 animate-spin rounded-full border-2 border-secondary-500 border-t-transparent"
          ></div>
          <span class="text-surface-600-400">Loading profile bundle…</span>
        </div>
      {/if}
    </div>
  {:else if profileData}
    {@const {
      profile,
      profileError,
      logText,
      globalMetrics,
      connectorMetrics,
      connectorStatus,
      runtimeConfig,
      pipelineEvents,
      sourceFiles,
      lineage,
      lineageError
    } = profileData}
    <!-- As on the pipeline page, the areas sit flush against each other, with no gaps, card
         corners or card borders: the 1px pane dividers are the only separators. `!` beats the
         layout's own corners, borders and divider spacing, which the standalone profiler keeps.
         The overrides name the layout's own marker classes, so that they do not reach the
         same classes inside the panels, such as the rounded lineage nodes and the lineage
         sidebar's divider. The graph's toolbar takes the panels' background instead of a grey band, and is
         12px tall above and below its fields, with the same bottom line as the SQL panel's tabs. The SQL panel's layout icon is 16px, like the
         other icons. The SQL editor fills its panel, so no strip of the panel's grey frames it.
         In dark mode the dividers sit between two panels, where the translucent line
         colour vanishes, so they take the panels' own line colour, as the toolbar's bottom line does. The Metrics panel's second row of controls starts at
         the panel's edge, in line with the tabs and the stat cards above and below it. -->
    <div
      class="min-h-0 flex-1 [&_.bundle-layout-divider.pane-divider-horizontal]:my-0! [&_.bundle-layout-divider.pane-divider-horizontal]:h-px! [&_.bundle-layout-divider.pane-divider-horizontal]:bg-panel-line [&_.bundle-layout-divider.pane-divider-vertical]:mx-0! [&_.bundle-layout-divider.pane-divider-vertical]:w-px! [&_.bundle-layout-divider.pane-divider-vertical]:bg-panel-line [&_.bundle-layout-graph-panel]:rounded-none! [&_.bundle-layout-graph-panel]:bg-panel! [&_.bundle-layout-graph-panel>.flex-shrink-0]:border-b [&_.bundle-layout-graph-panel>.flex-shrink-0]:border-line [&_.bundle-layout-graph-panel>.flex-shrink-0]:py-3! [&_.fd-layout-panel-left]:text-[16px]! [&_.fd-layout-panel-top]:text-[16px]! [&_.panel]:rounded-none! [&_.panel]:border-0! [&_.panel>.flex-wrap>.px-2]:px-0! [&_.panel>[role=tablist]]:border-line [&_.panel>[role=tablist]+div]:mx-0 [&_.panel[data-scope=tabs]]:px-0! [&_.panel[data-scope=tabs]]:pb-0!"
    >
      <SupportBundleViewerLayout
        {profile}
        {profileError}
        {logText}
        {globalMetrics}
        {connectorMetrics}
        {connectorStatus}
        {runtimeConfig}
        {pipelineEvents}
        {sourceFiles}
        {lineage}
        {lineageError}
        {triageResults}
        theme={darkMode.current}
        {profileFiles}
        selectedTimestamp={selectedProfile}
        onSelectTimestamp={handleSelectTimestamp}
        bind:sqlPanelFullHeight={layoutSettings.sqlPanelFullHeight.value}
        onRenderingChange={(rendering) => (isRendering = rendering)}
      >
        {#snippet loadProfileControl()}
          <Popup>
            {#snippet trigger(toggle)}
              <button class="btn preset-outlined-surface-200-800 btn-sm" onclick={toggle}>
                Load profile
              </button>
            {/snippet}
            {#snippet content(close)}
              <div
                transition:fade={{ duration: 100 }}
                class="absolute top-full left-0 z-30 mt-1 w-max min-w-[200px]"
              >
                <div
                  class="bg-white-dark flex flex-col overflow-hidden rounded p-1 shadow-md dark:border dark:border-surface-950-50/10"
                >
                  <SupportBundleMenu
                    bind:collectNewData
                    onDownload={() => {
                      handleLoadRemote()
                      close()
                    }}
                    onPickBundle={() => {
                      pickBundle()
                      close()
                    }}
                    disabled={isLoading}
                    downloadLabel="Download profile"
                  />
                </div>
              </div>
            {/snippet}
          </Popup>
        {/snippet}
      </SupportBundleViewerLayout>
    </div>
  {:else}
    <!-- Empty / error state when there's no data yet and not loading -->
    <div class="flex flex-1 flex-col items-center justify-center gap-4">
      {#if errorMessage}
        <div class="max-w-lg rounded preset-outlined-error-600-400 p-4 text-center">
          {errorMessage}
        </div>
      {/if}
      {#if pendingBundle}
        {@const entry = pendingBundle}
        <!-- Shown when the browser has no permission to read the file, which is what
             opening this URL directly looks like, after a reload or in a later
             session. A bundle just picked in another tab was given permission there,
             so its profile is already loading and there is nothing to confirm. -->
        <SupportBundleConfirm
          name={entry.name}
          confirmLabel="Open from disk"
          onConfirm={() => grantAndLoadStoredBundle(entry)}
          variant="page"
          data-testid="btn-open-stored-bundle"
        />
      {/if}
      {#if pipelineName}
        <button class="btn preset-filled-primary-500" onclick={handleLoadRemote}>
          Download profile
        </button>
      {/if}
      <button class="link p-2 hover:underline" onclick={pickBundle}> Open a support bundle </button>
    </div>
  {/if}
</div>
