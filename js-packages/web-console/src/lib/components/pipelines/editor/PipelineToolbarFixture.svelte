<!-- The toolbar of the pipeline page at a fixed width, with the parts that `PipelineCodePanel` gives it. -->
<script lang="ts">
  import { SegmentedControl } from 'common-ui'
  import ActionsFixture from '#lib/components/pipelines/editor/ActionsFixture.svelte'
  import FileTabs from '#lib/components/pipelines/editor/FileTabs.svelte'
  import { toolbarLayout } from '#lib/functions/pipelines/toolbarLayout.ts'
  import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'

  const {
    width,
    pipeline,
    unsavedChanges = false,
    onfile = () => {}
  }: {
    width: number
    pipeline: ExtendedPipeline
    unsavedChanges?: boolean
    onfile?: (name: string) => void
  } = $props()
  const layout = $derived(toolbarLayout(width))
</script>

<div
  class="flex h-[41px] items-stretch border-b border-line"
  style:width="{width}px"
  data-testid="box-toolbar"
>
  <div class="flex w-10 shrink-0 items-center justify-center">
    <button class="fd fd-panel-left btn-icon btn-icon-sm" aria-label="Pipelines"></button>
  </div>
  <div class="flex shrink-0 items-center">
    <SegmentedControl
      size="sm"
      value="code"
      onValueChange={() => {}}
      items={[
        { value: 'code', label: 'Code' },
        { value: 'lineage', label: 'Lineage' }
      ]}
    />
  </div>
  <FileTabs
    isMenu={!layout.hasFileTabs}
    tabs={['program.sql', 'stubs.rs', 'udf.rs', 'udf.toml'].map((name) => ({
      name,
      isCurrent: name === 'program.sql',
      isSaved: !unsavedChanges || name === 'stubs.rs',
      isChanged: false,
      onclick: () => onfile(name)
    }))}
  ></FileTabs>
  <div class="ml-auto flex shrink-0 items-center pr-3 pl-2">
    <ActionsFixture pipeline={{ current: pipeline }} {unsavedChanges} {layout}></ActionsFixture>
  </div>
</div>
