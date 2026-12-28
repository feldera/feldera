<!--
  @component
  Downloads a record of where columns come from, for example for an audit.
-->
<script lang="ts">
  import { SegmentedControl } from 'common-ui'
  import {
    columnsOf,
    createLineageModel,
    type LineageGraph,
    type LineageItem,
    lineageRecord,
    recordToCsv,
    recordToJson
  } from 'profiler-layout'
  import GenericDialog from '#lib/components/dialogs/GenericDialog.svelte'
  import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'
  import { triggerFileDownload } from '#lib/services/browser.ts'

  let {
    graph,
    item,
    pipelineName,
    programVersion,
    compilerVersion
  }: {
    graph: LineageGraph
    /** The table, view or column that the user looks at, or null for the whole pipeline. */
    item: LineageItem | null
    pipelineName: string
    programVersion: number
    compilerVersion: string
  } = $props()

  type Scope = 'column' | 'relation' | 'outputs'

  const globalDialog = useGlobalDialog()
  const model = $derived(createLineageModel(graph))
  const scopes = $derived([
    ...(item && item.column !== null ? [{ value: 'column' as Scope, label: 'This column' }] : []),
    ...(item
      ? [
          {
            value: 'relation' as Scope,
            label: graph.kinds[item.relation] === 'table' ? 'This table' : 'This view'
          }
        ]
      : []),
    { value: 'outputs' as Scope, label: 'All output views' }
  ])
  let chosenScope = $state<Scope>()
  const scope = $derived(chosenScope ?? scopes[0].value)
  let format = $state<'csv' | 'json'>('csv')

  const rows = $derived.by(() => {
    if (!item || scope === 'outputs') {
      return lineageRecord(model, columnsOf(model, model.outputs))
    }
    return lineageRecord(
      model,
      scope === 'column' && item.column !== null
        ? [{ relation: item.relation, column: item.column }]
        : columnsOf(model, [item.relation])
    )
  })

  const PREVIEW_ROWS = 5

  const download = () => {
    const info = { pipeline: pipelineName, programVersion, compilerVersion }
    const toText = format === 'csv' ? recordToCsv : recordToJson
    const type = format === 'csv' ? 'text/csv' : 'application/json'
    triggerFileDownload(
      `${pipelineName}-lineage.${format}`,
      new Blob([toText(info, rows, new Date().toISOString())], { type })
    )
    globalDialog.dialog = null
  }
</script>

<GenericDialog
  disabled={rows.length === 0}
  content={{
    title: 'Export lineage record',
    description:
      'Shows where each column comes from, and the filters and joins that decide its rows.',
    onSuccess: {
      name: `Download ${format.toUpperCase()}`,
      callback: download,
      'data-testid': 'btn-lineage-download'
    },
    onCancel: { name: 'Cancel' }
  }}
>
  <div class="flex flex-wrap gap-6">
    <div class="flex flex-col gap-1.5">
      <span class="font-medium">Include</span>
      <SegmentedControl value={scope} onValueChange={(v) => (chosenScope = v)} items={scopes} />
    </div>
    <div class="flex flex-col gap-1.5">
      <span class="font-medium">Format</span>
      <SegmentedControl
        value={format}
        onValueChange={(v) => (format = v)}
        items={[
          { value: 'csv', label: 'CSV' },
          { value: 'json', label: 'JSON' }
        ]}
      />
    </div>
  </div>
  <dl class="grid grid-cols-[auto_1fr] gap-x-6 gap-y-1">
    <dt class="text-surface-600-400">Program version</dt>
    <dd>{programVersion}</dd>
    <dt class="text-surface-600-400">Compiler version</dt>
    <dd>{compilerVersion}</dd>
    <dt class="text-surface-600-400">Records</dt>
    <dd data-testid="box-lineage-record-count">{rows.length.toLocaleString('en-US')}</dd>
  </dl>
  {#if rows.length}
    <table class="w-full table-fixed text-left text-[13px]">
      <thead>
        <tr class="border-b border-line text-surface-600-400">
          <th class="py-1.5 pr-3 font-normal">Target</th>
          <th class="py-1.5 pr-3 font-normal">Reads from</th>
          <th class="w-28 py-1.5 font-normal">How</th>
        </tr>
      </thead>
      <tbody>
        {#each rows.slice(0, PREVIEW_ROWS) as row}
          <tr class="border-b border-line align-top wrap-anywhere">
            <td class="py-1.5 pr-3">{row.into}</td>
            <td class="py-1.5 pr-3">{row.reads}</td>
            <td class="py-1.5">{row.how}</td>
          </tr>
        {/each}
      </tbody>
    </table>
    {#if rows.length > PREVIEW_ROWS}
      <span class="text-surface-600-400">
        The first {PREVIEW_ROWS} records. The file has all of them.
      </span>
    {/if}
  {:else}
    <span class="text-surface-600-400">There are no earlier steps to record.</span>
  {/if}
</GenericDialog>
