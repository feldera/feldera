<script lang="ts">
  import type { NodeProps } from '@xyflow/svelte'
  import { groupIconTransport, groupLabel, groupMark } from '../../functions/lineage/connectors'
  import { type ConnectorNodeData, Mark } from '../../functions/lineage/types'
  import ConnectorIcon from './ConnectorIcon.svelte'
  import {
    connectorClass,
    relationBorderClass,
    relationRingClass,
    untracedRelationClass
  } from './lineageClasses'
  import { getLineageContext } from './lineageContext'

  const { data }: NodeProps & { data: ConnectorNodeData } = $props()

  const context = getLineageContext()
  const group = $derived(context.graph.groups[data.group])
  const label = $derived(groupLabel(context.graph, data.group))
  // The origin, then one line for each connector.
  const title = $derived(
    [
      ...(group.origin ? [group.origin] : []),
      ...group.connectors.map((c) => {
        const connector = context.graph.connectors[c]
        return `${connector.name} (${connector.transport})`
      })
    ].join('\n')
  )
  const mark = $derived(groupMark(context.graph, context.highlight, data.group))
  const isUntraced = $derived(context.highlight.selection !== null && mark === Mark.None)
  const stateClass = $derived(
    mark === Mark.Selected
      ? `${relationBorderClass.selected} ${relationRingClass} ${connectorClass.selected}`
      : mark === Mark.Related
        ? `${relationBorderClass.related} ${relationRingClass} ${connectorClass.base}`
        : `${relationBorderClass.base} ${connectorClass.base}`
  )
</script>

<div
  class="flex h-full w-full cursor-pointer items-center gap-[6px] rounded-full border-2 px-2 text-[12px] font-medium outline-none {stateClass} {isUntraced
    ? untracedRelationClass
    : ''}"
  role="button"
  tabindex="-1"
  {title}
  data-testid="connector-node"
  onclick={() => context.selectGroup(data.group)}
  onkeydown={(e) => e.key === 'Enter' && context.selectGroup(data.group)}
>
  <ConnectorIcon transport={groupIconTransport(context.graph, data.group)} class="h-6 w-6 text-[24px]" />
  <span class="truncate">{label}</span>
  {#if group.connectors.length > 1}
    <span
      class="ml-auto shrink-0 rounded-full bg-surface-200-800 px-1.5 text-[11px]"
      data-testid="connector-node-count">{group.connectors.length}</span
    >
  {/if}
</div>
