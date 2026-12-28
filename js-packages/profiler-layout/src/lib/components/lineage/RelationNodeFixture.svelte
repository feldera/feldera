<script lang="ts">
  import { type LineageContext, setLineageContext } from './lineageContext'
  import RelationNode from './RelationNode.svelte'

  const { lineage, width = 240 }: { lineage: LineageContext; width?: number } = $props()
  // The fixture sets the context only once, at mount.
  // svelte-ignore state_referenced_locally
  setLineageContext(lineage)
</script>

<div style:width="{width}px">
  <RelationNode {...{ data: { relation: 0 } } as any} />
</div>
