<!-- Keeps the location of the explorer, like the URL in the web console. -->
<script lang="ts">
  import type { LineageGraph, SourceSpan } from '../../../functions/lineage/types'
  import type { Item, LineageLocation } from './explorerState.svelte'
  import LineageExplorer from './LineageExplorer.svelte'

  let {
    graph,
    code,
    initial = {},
    onlocation,
    onrevealspan,
    onexport
  }: {
    graph: LineageGraph
    code?: string
    initial?: LineageLocation
    onlocation?: (location: LineageLocation) => void
    onrevealspan?: (span: SourceSpan) => void
    onexport?: (item: Item | null) => void
  } = $props()

  // svelte-ignore state_referenced_locally
  let location = $state.raw(initial)
</script>

<div style="width: 1200px; height: 700px">
  <LineageExplorer
    {graph}
    {code}
    {location}
    {onrevealspan}
    {onexport}
    onnavigate={(next) => {
      location = next
      onlocation?.(next)
    }}
  ></LineageExplorer>
</div>
