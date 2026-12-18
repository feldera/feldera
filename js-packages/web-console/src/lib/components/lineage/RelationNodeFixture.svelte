<script lang="ts">
  import { type LineageContext, setLineageContext } from './lineageContext.ts'
  import RelationNode from './RelationNode.svelte'

  const { lineage }: { lineage: LineageContext } = $props()
  // The fixture only passes the context once at mount.
  // svelte-ignore state_referenced_locally
  setLineageContext(lineage)
</script>

<div style="width: 240px">
  <RelationNode {...{ data: { relation: 0 } } as any} />
</div>
