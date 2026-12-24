<script lang="ts">
  import { useSvelteFlowStore, type SvelteFlowStore } from '@xyflow/svelte'

  // Gives the Svelte Flow store to the parent. The store is only available inside SvelteFlow.
  let { store = $bindable() }: { store?: SvelteFlowStore } = $props()
  store = useSvelteFlowStore()
</script>
