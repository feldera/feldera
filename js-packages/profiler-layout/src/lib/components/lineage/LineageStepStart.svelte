<!--
  @component
  Step mode with no nodes shows this centered search field.
  When the user picks a hit, the diagram shows its node and the nodes attached to it.
-->
<script lang="ts">
  import type { LineageSearchHit } from '../../functions/lineage/types'
  import LineageSearch from './LineageSearch.svelte'

  let {
    search,
    onpick
  }: {
    search: (query: string) => LineageSearchHit[]
    onpick: (hit: LineageSearchHit) => void
  } = $props()

  // Step mode shows every relation kind, so no hit is hidden.
  const isHitHidden = () => false
</script>

<div
  class="flex h-full flex-col items-center justify-center gap-3 p-4"
  data-testid="lineage-step-start"
>
  <span class="text-surface-600-400">Find a table, view, column or connector to start from</span>
  <LineageSearch class="w-80" {search} {onpick} {isHitHidden} />
</div>
