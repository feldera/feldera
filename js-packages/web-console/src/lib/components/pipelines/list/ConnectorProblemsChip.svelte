<script lang="ts">
  import { Popover } from 'common-ui'
  import { statusChipClass, statusToneColors } from '#lib/functions/pipelineStatusColor.ts'
  import type { PipelineThumb } from '#lib/services/pipelineManager.ts'

  const {
    pipeline,
    href,
    narrow = false,
    onSelect
  }: {
    pipeline: Pick<PipelineThumb, 'deploymentRuntimeStatusDetails'>
    /** Renders a short chip, an icon and a count, that links here. */
    href?: string
    /** The short chip has no room for the icon next to more than one digit. */
    narrow?: boolean
    /** Renders the full text as a button. Receives the connector names, failed ones first. */
    onSelect?: (connectors: string[]) => void
  } = $props()

  // `connectors` of the pipeline has the same lists, but only in the response for the pipeline
  // list. The response for one pipeline, which can replace the list entry, does not have it.
  const stats = $derived(pipeline.deploymentRuntimeStatusDetails?.connector_stats)
  const failed = $derived(stats?.failed ?? [])
  const unhealthy = $derived(stats?.unhealthy ?? [])
  const connectors = $derived([...failed, ...unhealthy])

  const connectorCount = (n: number) => `${n} connector${n === 1 ? '' : 's'}`
  const text = $derived(
    failed.length === 0
      ? `${connectorCount(unhealthy.length)} unhealthy`
      : `${connectorCount(failed.length)} failed` +
          (unhealthy.length ? `, ${unhealthy.length} unhealthy` : '')
  )
  const chipClass = $derived(
    `${statusChipClass} ${statusToneColors[failed.length ? 'error' : 'warning'].chip} shrink-0 gap-1`
  )
</script>

{#snippet icon()}
  <span
    class="fd {failed.length ? 'fd-circle-x' : 'fd-triangle-alert'} text-[14px] leading-4"
    aria-hidden="true"
  ></span>
{/snippet}

{#snippet names(label: string, connectors: string[])}
  {#if connectors.length}
    <div class="font-medium">{label}</div>
    <ul class="wrap-anywhere">
      {#each connectors as connector (connector)}
        <li>{connector}</li>
      {/each}
    </ul>
  {/if}
{/snippet}

{#if connectors.length}
  <!-- The Popover attaches to its preceding sibling. -->
  {#if href}
    <!-- The focus ring is inside, because a table cell cuts what is outside its content. -->
    <a
      class="{chipClass} px-1! focus-visible:-outline-offset-2"
      {href}
      aria-label={text}
      data-testid="box-connector-problems"
    >
      {#if !narrow || connectors.length < 10}{@render icon()}{/if}{connectors.length > 99
        ? '99+'
        : connectors.length}
    </a>
  {:else}
    <button
      class="{chipClass} hover-bg cursor-pointer"
      onclick={() => onSelect?.(connectors)}
      data-testid="btn-connector-problems"
    >
      {@render icon()}{text}
    </button>
  {/if}
  <Popover class="z-20 p-1! whitespace-normal" strategy="fixed" placement="bottom">
    <div class="scrollbar max-h-[50vh] max-w-[min(420px,80vw)] overflow-auto text-sm leading-5">
      {@render names('Failed', failed)}
      {@render names('Unhealthy', unhealthy)}
    </div>
  </Popover>
{/if}
