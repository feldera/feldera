<script lang="ts">
  import type { ComponentProps } from 'svelte'
  import LineageDiagram from './LineageDiagram.svelte'

  const props: ComponentProps<typeof LineageDiagram> = $props()
</script>

<div style="width: 1600px; height: 900px">
  <LineageDiagram {...props} />
</div>
