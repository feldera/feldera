<!--
  Harness for `HoverConsistency.svelte.spec.ts`. It shows each hoverable element on the
  surface that it sits on in the app. The test finds each area by its `data-testid`.
-->
<script lang="ts" module>
  import { fileTabClass, type TabLabelVariant } from 'common-ui'

  /** Buttons are plain markup. `surface` is the class of the area behind the button. */
  export const buttonSamples = [
    { id: 'btn filled primary-500', class: 'btn preset-filled-primary-500', surface: 'bg-page' },
    {
      id: 'btn filled secondary-500',
      class: 'btn preset-filled-secondary-500',
      surface: 'bg-page'
    },
    { id: 'btn filled error-500', class: 'btn preset-filled-error-500', surface: 'bg-page' },
    {
      id: 'btn filled surface-100-900',
      class: 'btn preset-filled-surface-100-900',
      surface: 'bg-page'
    },
    {
      id: 'btn filled surface-50-950',
      class: 'btn preset-filled-surface-50-950',
      surface: 'bg-page'
    },
    { id: 'btn tonal surface', class: 'btn preset-tonal-surface', surface: 'panel' },
    // The bulk actions above the pipelines table on the home page.
    { id: 'btn tonal surface on page', class: 'btn preset-tonal-surface', surface: 'bg-page' },
    {
      id: 'btn outlined surface-200-800',
      class: 'btn preset-outlined-surface-200-800',
      surface: 'bg-page'
    },
    { id: 'btn ghost on page', class: 'btn', surface: 'bg-page' },
    { id: 'btn ghost on panel', class: 'btn', surface: 'panel' },
    { id: 'btn ghost on toolbar', class: 'btn', surface: 'bg-toolbar' },
    { id: 'btn-icon ghost on panel', class: 'btn-icon', surface: 'panel' },
    { id: 'btn-icon ghost on toolbar', class: 'btn-icon', surface: 'bg-toolbar' },
    // The close button of the pipelines sidebar.
    { id: 'btn-icon-sm ghost on page', class: 'btn-icon btn-icon-sm', surface: 'bg-page' },
    // The code editor renders its file tabs as plain buttons with `fileTabClass`.
    { id: 'file tab button on toolbar', class: fileTabClass(false), surface: 'bg-toolbar' }
  ] as const

  // The app renders `underline` tabs in a panel or on the page, and `file` tabs (through
  // `fileTabClass`) in the code editor. `tab` is the default variant.
  export const tabVariants: { variant: TabLabelVariant; framed: boolean }[] = [
    { variant: 'underline', framed: true },
    { variant: 'underline', framed: false },
    { variant: 'file', framed: true },
    { variant: 'tab', framed: true }
  ]
</script>

<script lang="ts">
  import { ClipboardCopyButton, TabsPanel, type TabSpec } from 'common-ui'
  import AppHeader from '#lib/components/layout/AppHeader.svelte'
  import LineBanner from '#lib/components/layout/LineBanner.svelte'
  import NavigationExtras from '#lib/components/layout/NavigationExtras.svelte'
  import { codeStatusBarClass } from '#lib/components/layout/pipelines/PipelineCodePanel.svelte'
  import DemoTile from '#lib/components/other/DemoTile.svelte'
  import CreatePipelineButton from '#lib/components/pipelines/CreatePipelineButton.svelte'
  import PipelineBanner from '#lib/components/pipelines/editor/PipelineBanner.svelte'
  import StorageInUseBanner from '#lib/components/pipelines/editor/StorageInUseBanner.svelte'
  import List from '#lib/components/pipelines/List.svelte'
  import PipelineTransactionStatus from '#lib/components/pipelines/list/PipelineTransactionStatus.svelte'
  import Table from '#lib/components/pipelines/Table.svelte'
  import UpdateRuntimeButton from '#lib/components/pipelines/UpdateRuntimeButton.svelte'
  import type { Demo, PipelineThumb } from '#lib/services/pipelineManager.ts'
  import type { GlobalMetricsTimestamp } from '#lib/types/pipelineManager.ts'
  import type { Snippet } from '#lib/types/svelte.ts'
  import NamedSeparator from './NamedSeparator.svelte'
  import SplitButton from './SplitButton.svelte'

  let { pipelines }: { pipelines: PipelineThumb[] } = $props()

  const tabs: TabSpec<{ children: Snippet }>[] = [
    { id: 'first', label: firstLabel, panel: NamedSeparator, keepAlive: false },
    { id: 'second', label: secondLabel, panel: NamedSeparator, keepAlive: false }
  ]
  let currentTabs = $state(tabVariants.map(() => 'first'))

  const transaction = (transaction_status: string) =>
    ({ transaction_status }) as unknown as GlobalMetricsTimestamp

  const demo = {
    name: 'fraud-detection',
    type: 'Example',
    title: 'Fraud detection',
    description: 'Detect fraud in real time.'
  } as Demo
</script>

{#snippet firstLabel()}Selected tab{/snippet}
{#snippet secondLabel()}Other tab{/snippet}
{#snippet emptyPanel()}{/snippet}

<div
  class="flex w-[1880px] flex-col gap-4 bg-page p-4 text-surface-950-50"
  data-testid="box-hover-grid"
>
  <div data-testid="box-hover-header">
    <AppHeader>
      {#snippet beforeEnd()}
        <NavigationExtras></NavigationExtras>
      {/snippet}
    </AppHeader>
  </div>
  <div class="flex flex-wrap items-center gap-4">
    <!-- The classes of the Start button in `pipelines/list/Actions.svelte`. -->
    <div class="bg-page p-3">
      <button class="btn preset-filled-primary-500 btn-sm" data-testid="btn-hover-start">
        <span class="fd fd-play text-[16px]"></span>
        <span>Start</span>
      </button>
    </div>
    <div class="w-[640px]" data-testid="box-hover-update-banner">
      <StorageInUseBanner
        pipelineName="orders"
        runtimeVersion={{ version: '0.9.0', status: 'update_available' }}
      />
    </div>
    <!-- The "New Pipeline" button in the header of `PipelineEditLayout.svelte`. -->
    <div class="bg-page p-3" data-testid="box-hover-new-pipeline">
      <CreatePipelineButton btnClass="preset-filled-surface-50-950" />
    </div>
    <!-- The button of `ProfileButton.svelte` without auth. The test mocks ProfileButton. -->
    <div class="bg-page p-3">
      <button
        class="fd fd-lock-open btn-icon preset-tonal-surface text-[16px]"
        aria-label="Open settings popup"
        data-testid="btn-hover-lock"
      ></button>
    </div>
    <!-- The status bar under the code editor, with a layout toggle of
         `PipelineEditLayout.svelte`. -->
    <div class="panel w-64 p-0">
      <div class={codeStatusBarClass}>
        <button
          class="btn btn-sm text-surface-700-300 hover:text-surface-950-50"
          data-testid="btn-hover-layout-toggle"
        >
          <span class="text-md">Monitoring</span>
          <div class="fd fd-panel-bottom"></div>
        </button>
        <!-- The trigger of `EditorOptionsPopup.svelte`. -->
        <button
          class="fd fd-more_horiz btn-icon btn-icon-sm text-[16px] hover:text-surface-950-50"
          aria-label="Editor options"
          data-testid="btn-hover-editor-options"
        ></button>
      </div>
    </div>
    <!-- The pipelines list toggle at the start of the file tabs in `PipelineEditLayout.svelte`. -->
    <div class="flex h-10 w-10 items-center justify-center border-r border-line bg-toolbar">
      <button
        class="fd fd-panel-left btn-icon btn-icon-sm text-[16px] text-surface-700-300"
        aria-label="Open pipelines"
        data-testid="btn-hover-panel-toggle"
      ></button>
    </div>
    <!-- The surface of the `Popover` in `PipelineVersionTooltip.svelte`. -->
    <div class="bg-white-dark rounded-container p-2" data-testid="box-hover-update-tooltip">
      <UpdateRuntimeButton pipelineName="orders" class="mt-2 h-6" />
    </div>
  </div>
  <!-- The action bar of the pipeline page, with the classes of `pipelines/list/Actions.svelte`. -->
  <div class="flex flex-wrap items-center gap-2 bg-page p-3" data-testid="box-hover-actions">
    <div data-testid="box-hover-split-start">
      <SplitButton
        ontoggle={() => {}}
        toggleLabel="See start options"
        toggleClass="preset-filled-primary-500"
        size="sm"
      >
        <button class="btn preset-filled-primary-500 btn-sm" data-testid="btn-hover-split-start">
          <span class="fd fd-play text-[16px]"></span>
          <span>Start</span>
        </button>
      </SplitButton>
    </div>
    <div data-testid="box-hover-split-stop">
      <SplitButton ontoggle={() => {}} toggleLabel="See stop options" variant="outlined" size="sm">
        <button
          class="btn preset-outlined-surface-200-800 btn-sm"
          data-testid="btn-hover-split-stop"
        >
          <span class="fd fd-square text-[16px]"></span>
          <span>Stop</span>
        </button>
      </SplitButton>
    </div>
    <button class="btn preset-outlined-surface-200-800 btn-sm" data-testid="btn-hover-pause">
      <span class="fd fd-pause text-[16px]"></span>
      <span>Pause</span>
    </button>
    <button
      class="fd fd-square-power btn-icon btn-icon-sm preset-tonal-surface text-[16px]"
      aria-label="Force stop"
      data-testid="btn-hover-short-tonal"
    ></button>
    <button
      class="fd fd-more_horiz btn-icon btn-icon-sm preset-outlined-surface-200-800 text-[16px]"
      aria-label="More actions"
      data-testid="btn-hover-short-outlined"
    ></button>
    <div
      class="flex h-6 items-center gap-1 rounded-sm preset-outlined-surface-200-800 pl-2 text-sm leading-4 text-nowrap text-surface-700-300"
    >
      <span class="fd fd-database text-[16px]"></span>
      <span>Storage in use</span>
      <div class="ml-1 flex h-full border-l border-surface-200-800">
        <button
          aria-label="Clear storage"
          class="fd fd-eraser btn-icon btn-icon-sm h-full! rounded-l-none! rounded-r-[2px]! text-[16px]"
          data-testid="btn-hover-clear-storage"
        ></button>
      </div>
    </div>
  </div>
  <div class="flex flex-wrap items-start gap-4">
    <!-- The end of the tab bar of `MonitoringPanel.svelte`, in a panel. -->
    <div class="panel flex items-center gap-2 p-2" data-testid="box-hover-monitoring-header">
      <div data-testid="box-hover-copy-id">
        <ClipboardCopyButton value="id" class="preset-outlined-surface-200-800 btn-sm">
          <span class="font-normal text-surface-950-50"> Pipeline ID </span>
        </ClipboardCopyButton>
      </div>
      <!-- The button of `DownloadSupportBundle.svelte`. -->
      <div data-testid="box-hover-split-profile">
        <SplitButton
          size="sm"
          ontoggle={() => {}}
          toggleLabel="Support bundle options"
          variant="outlined"
        >
          <button
            class="btn preset-outlined-surface-200-800 btn-sm"
            data-testid="btn-hover-view-profile"
          >
            <span class="fd fd-file-search text-secondary-500"></span>
            <span>View profile</span>
          </button>
        </SplitButton>
      </div>
    </div>
    <div class="w-[520px] bg-page p-2" data-testid="box-hover-pipeline-banner">
      <PipelineBanner
        header="Pipeline failed"
        message="Error"
        style="error"
        onClose={() => {}}
        actions={[{ label: 'Restart', onclick: () => {} }]}
      />
    </div>
    <div class="w-64 bg-page p-3" data-testid="box-hover-demo-tile">
      <DemoTile {demo} />
    </div>
    <!-- A menu row in the popup surface of the action menus in `Actions.svelte`. -->
    <div class="bg-white-dark flex w-48 flex-col rounded p-1 shadow-md">
      <button
        class="hover-bg flex h-9 items-center gap-2 rounded px-3 text-left"
        data-testid="btn-hover-popup-row">Duplicate</button
      >
    </div>
    <!-- The buttons of the edit conflict widget in `CodeEditor.svelte`. -->
    <div class="bg-surface-50-950 p-3">
      <button
        class="hover-bg !rounded-0 bg-surface-100-900 px-2 py-1"
        data-testid="btn-hover-conflict">Keep Editing</button
      >
    </div>
  </div>
  <div class="flex flex-wrap gap-4">
    {#each buttonSamples as sample, i}
      <div class="{sample.surface} p-3">
        <button class={sample.class} data-testid="btn-hover-sample-{i}">
          {sample.class.startsWith('btn-icon') ? '' : 'Button label'}
        </button>
      </div>
    {/each}
  </div>
  <!-- Elements that must not react to hover, and other cases that need their own markup. -->
  <div class="flex flex-wrap items-center gap-4">
    <div class="bg-page p-3">
      <button class="btn preset-filled-surface-50-950" disabled data-testid="btn-hover-disabled"
        >Button label</button
      >
    </div>
    <div class="bg-page p-3">
      <!-- The profile button puts a `.btn` inside a plain button. -->
      <button disabled>
        <div class="btn preset-tonal-surface" data-testid="box-hover-disabled-child">
          Button label
        </div>
      </button>
    </div>
    <div class="bg-page p-3">
      <a href="#top" aria-disabled="true">
        <div class="btn preset-tonal-surface" data-testid="box-hover-aria-disabled-child">
          Button label
        </div>
      </a>
    </div>
    <div class="bg-page p-3">
      <button
        class="btn preset-filled-surface-50-950"
        aria-disabled="true"
        data-testid="btn-hover-aria-disabled">Button label</button
      >
    </div>
    <div class="bg-page p-3">
      <div class="btn preset-filled-surface-50-950" data-testid="box-hover-static-btn">
        Button label
      </div>
    </div>
    <div class="bg-panel p-2">
      <button
        class="hover-bg flex h-9 w-48 items-center rounded px-3"
        data-testid="btn-hover-menu-row">Menu item</button
      >
    </div>
    <div class="bg-page p-3">
      <button
        class="btn w-24 preset-filled-secondary-500"
        data-testid="btn-hover-press"
        aria-label="Press"
      ></button>
    </div>
    <div class="bg-page p-3" data-testid="box-hover-chip-blue">
      <PipelineTransactionStatus
        globalMetrics={transaction('TransactionInProgress')}
        onClick={() => {}}
      />
    </div>
    <div class="bg-page p-3" data-testid="box-hover-chip-warning">
      <PipelineTransactionStatus
        globalMetrics={transaction('CommitInProgress')}
        onClick={() => {}}
      />
    </div>
    <div class="w-64" data-testid="box-hover-error-banner">
      <LineBanner variant="error" dismiss={() => {}}>
        {#snippet center()}Error{/snippet}
      </LineBanner>
    </div>
  </div>
  <div class="grid grid-cols-2 gap-4">
    {#each tabVariants as { variant, framed }, i}
      <div class="h-20 bg-page" data-testid="box-hover-tabs-{i}">
        <TabsPanel
          {tabs}
          bind:currentTab={currentTabs[i]}
          tabProps={{ children: emptyPanel }}
          tabLabelVariant={variant}
          {framed}
        />
      </div>
    {/each}
  </div>
  <div class="flex gap-4">
    <!-- The sidebar list sits on the page background. -->
    <div class="w-64 bg-page" data-testid="box-hover-list">
      <!-- The last pipeline is the current one, so the first row shows the hover. -->
      <List pipelineName={pipelines.at(-1)?.name ?? ''} {pipelines} />
    </div>
    <div class="flex-1 bg-page" data-testid="box-hover-table">
      <Table {pipelines} selectedPipelines={[]} />
    </div>
  </div>
</div>
