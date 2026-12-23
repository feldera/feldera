<script lang="ts" module>
  import type { PersistentHandle } from 'common-ui'
  import type { LineageGraph } from '../../functions/lineage/types'

  /** Props of the graph-panel tabs (Dataflow / Data Lineage). Each tab uses a subset. */
  export type GraphTabProps = {
    /** The placeholder handle of the circuit diagram overlay */
    diagramRect: PersistentHandle
    /** The placeholder handle of the lineage diagram overlay */
    lineageRect: PersistentHandle
    /** The error that the circuit diagram reported, or an empty string */
    diagramError: string
    lineage: LineageGraph | undefined
    /** The reason why `processProfileFiles` could not read the lineage of the bundle */
    lineageError: string | undefined
  }
</script>

<script lang="ts">
  let { diagramRect, diagramError }: GraphTabProps = $props()
</script>

<!-- The layout draws the diagram in an overlay that follows this placeholder. -->
<div use:diagramRect.placeholder class="relative h-full bg-white-dark">
  {#if diagramError}
    <div
      class="absolute inset-x-4 top-4 z-10 rounded border border-red-300 bg-white p-3 font-mono text-sm text-red-600 shadow"
    >
      {diagramError}
    </div>
  {/if}
</div>
