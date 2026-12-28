<script lang="ts">
  import { getVirtualFlowViewport } from '../lib/viewportContext.svelte'

  // A node that shows the viewport of its VirtualFlow, for tests.
  const viewport = getVirtualFlowViewport()
</script>

<div
  class="probe"
  data-zoom={viewport.zoom}
  data-visible-rect={JSON.stringify(viewport.visibleRect)}
  style="width: 100%; height: 100%"
></div>
