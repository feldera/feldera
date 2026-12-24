<script lang="ts">
  import type { NodeProps } from '@xyflow/svelte'

  let { data }: NodeProps = $props()
</script>

<div style="width: 100%; height: 100%; border: 1px solid black; background: white">{data.label}</div>
