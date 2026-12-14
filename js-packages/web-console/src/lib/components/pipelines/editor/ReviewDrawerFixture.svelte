<!--
  Renders the real review of the changes in a box of the given width, as the context drawer
  does.
-->
<script lang="ts">
  import type { PipelineDiff } from '#lib/types/pipelineManager.ts'
  import ReviewPipelineChangesDialog from './ReviewPipelineChangesDialog.svelte'

  let { width, changes }: { width: string; changes: PipelineDiff } = $props()
</script>

<div class="{width} p-6">
  <ReviewPipelineChangesDialog {changes} onCancel={() => {}} onApprove={async () => {}} />
</div>
