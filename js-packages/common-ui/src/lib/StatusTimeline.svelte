<script lang="ts" module>
  import type { HealthStatus } from './healthEvents'

  export interface TimelineEvent<S extends HealthStatus = HealthStatus> {
    timestamp: Date
    type: S
    description: string
  }

  export interface TimelineGroup<S extends HealthStatus = HealthStatus> {
    startTime: number
    endTime: number
    status: S
    events: TimelineEvent<S>[]
  }
</script>

<script lang="ts" generics="S extends HealthStatus">
  import { healthSeverity } from './healthEvents'
  import { formatDateTime, formatDateTimeRange } from 'common-lib/format'
  import { healthStatusColors, healthStatusLabel } from './healthStatus'
  import { statusChipClass, statusToneColors } from './statusTone'

  interface Props {
    /** The text label for the timeline */
    label: string
    /** The list of events to display */
    events: TimelineEvent<S>[]
    /** The timestamp of the beginning of the timeline */
    startAt: Date
    /** The timestamp of the end of the timeline */
    endAt: Date
    /** The duration of a single timeline item in milliseconds */
    unitDurationMs: number
    /** Container element CSS class */
    class?: string
    /** Callback of a timeline item being clicked */
    onBarClick?: (group: TimelineGroup<S>) => void
    /** Statuses to show in the legend. Pass an empty array to hide it. */
    legend: S[]
    /** Selected bar timestamp range */
    selectedBars?: { from: Date; to: Date } | null
    /** Text after the status in the header, e.g. "updated 5m ago". */
    updatedText?: string | null
    /**
     * Whether the newest event no longer describes the present, so the header reports no
     * data instead of repeating that event's status. What makes data stale is the caller's
     * to decide: an event's own age says so only for a source that writes on a heartbeat.
     */
    stale?: boolean
  }

  let {
    label,
    events,
    startAt,
    endAt,
    unitDurationMs,
    class: className = '',
    onBarClick,
    legend,
    selectedBars = null,
    updatedText = null,
    stale = false
  }: Props = $props()

  // Timeline display configuration
  const TIMELINE_HEIGHT = 24
  const TOP_PADDING = 8 // Reserved space for bar expansion
  const BAR_TO_GAP_RATIO = 4 // bars are 2x wider than gaps

  // Group events into time buckets
  const groups = $derived.by(() => {
    const startTime = startAt.getTime()
    const endTime = endAt.getTime()
    const numGroups = Math.ceil((endTime - startTime) / unitDurationMs)

    const groupsArray: (TimelineGroup<S> | null)[] = new Array(numGroups).fill(null)
    const groupsMap = new Map<number, TimelineGroup<S>>()

    // Place events into appropriate groups
    for (const event of events) {
      const eventTime = event.timestamp.getTime()
      if (eventTime < startTime || eventTime > endTime) {
        continue
      }

      const groupIndex = Math.floor((eventTime - startTime) / unitDurationMs)
      let group = groupsMap.get(groupIndex)

      if (!group) {
        const groupStart = startTime + groupIndex * unitDurationMs
        const groupEnd = Math.min(groupStart + unitDurationMs, endTime)
        group = {
          startTime: groupStart,
          endTime: groupEnd,
          status: event.type,
          events: []
        }
        groupsMap.set(groupIndex, group)
        groupsArray[groupIndex] = group
      }

      group.events.push(event)
      // Update group status based on event severity (highest severity wins)
      group.status = pickWorseStatus(group.status, event.type)
    }

    return groupsArray
  })

  // Calculate bar dimensions
  const barWidth = $derived.by(() => {
    const totalGroups = groups.length
    if (totalGroups === 0) return 0
    const barWidthCalc = (100 * BAR_TO_GAP_RATIO) / (totalGroups * (BAR_TO_GAP_RATIO + 1) - 1)
    return barWidthCalc
  })

  const gapWidth = $derived(barWidth / BAR_TO_GAP_RATIO)

  function pickWorseStatus(a: S, b: S): S {
    return healthSeverity[b] > healthSeverity[a] ? b : a
  }

  // The colors of a bar with no events. The bar color is too faint for text, so the "No data"
  // label in the header uses `text-surface-600-300`.
  const noDataLabel = 'No data'
  const noDataSwatch = 'bg-status-nodata'
  const noDataBar = 'fill-status-nodata'

  const latestStatus = $derived(events.at(0)?.type)
  const healthStatus = $derived(stale ? undefined : latestStatus)
  // "No data" must not hide a recorded problem, so the header keeps naming it.
  const staleIssue = $derived(
    stale && latestStatus !== undefined && healthSeverity[latestStatus] > 0 ? latestStatus : undefined
  )

  function getBarX(index: number): number {
    return index * (barWidth + gapWidth)
  }

  function getBarId(index: number): string {
    return `timeline-bar-${index}`
  }

  // Track hovered bar (for temporary hover effect)
  let hoveredBarIndex = $state<number | null>(null)

  // Calculate indices of selected bars based on selectedBars prop
  const selectedBarIndices = $derived.by(() => {
    if (!selectedBars) return []
    const startTime = startAt.getTime()
    const fromTime = selectedBars.from.getTime()
    const toTime = selectedBars.to.getTime()

    // Calculate start and end indices
    const startIndex = Math.floor((fromTime - startTime) / unitDurationMs)
    const endIndex = Math.ceil((toTime - startTime) / unitDurationMs)

    // Return array of indices in range
    const indices: number[] = []
    for (let i = startIndex; i < endIndex && i < groups.length; i++) {
      if (i >= 0) {
        indices.push(i)
      }
    }
    return indices
  })

  function handleBarHover(index: number) {
    hoveredBarIndex = index
  }

  function handleBarLeave() {
    hoveredBarIndex = null
  }

  function getBarHeight(index: number, clickable: boolean): number {
    const isActive = hoveredBarIndex === index || selectedBarIndices.includes(index)
    return isActive && clickable ? TIMELINE_HEIGHT + TOP_PADDING : TIMELINE_HEIGHT
  }

  function getBarY(index: number): number {
    // Normal bars start at TOP_PADDING, active bars start at 0
    const isActive = hoveredBarIndex === index || selectedBarIndices.includes(index)
    return isActive ? 0 : TOP_PADDING
  }

  const TOTAL_SVG_HEIGHT = TIMELINE_HEIGHT + TOP_PADDING

  // Compute the displayed time range based on highlighted or selected bars
  const highlightedTimeRange = $derived.by(() => {
    const startTime = startAt.getTime()
    const endTime = endAt.getTime()

    // Priority 1: Use hovered bar
    if (hoveredBarIndex !== null) {
      const rangeStart = startTime + hoveredBarIndex * unitDurationMs
      const rangeEnd = Math.min(rangeStart + unitDurationMs, endTime)
      return { from: rangeStart, to: rangeEnd }
    }

    // Priority 2: Use selected bar indices
    if (selectedBarIndices.length > 0) {
      const firstIndex = selectedBarIndices[0]
      const lastIndex = selectedBarIndices[selectedBarIndices.length - 1]
      const rangeStart = startTime + firstIndex * unitDurationMs
      const rangeEnd = Math.min(startTime + (lastIndex + 1) * unitDurationMs, endTime)
      return { from: rangeStart, to: rangeEnd }
    }

    // Default: No specific range selected
    return null
  })

  // Navigation methods for timeline buckets
  export function selectPreviousBucket(): boolean {
    if (!selectedBars || !onBarClick) return false

    const startTime = startAt.getTime()
    const currentIndex = Math.floor((selectedBars.from.getTime() - startTime) / unitDurationMs)

    // Find previous bucket with events
    for (let i = currentIndex - 1; i >= 0; i--) {
      const group = groups[i]
      if (group !== null) {
        onBarClick(group)
        return true
      }
    }
    return false
  }

  export function selectNextBucket(): boolean {
    if (!selectedBars || !onBarClick) return false

    const startTime = startAt.getTime()
    const currentIndex = Math.floor((selectedBars.from.getTime() - startTime) / unitDurationMs)

    // Find next bucket with events
    for (let i = currentIndex + 1; i < groups.length; i++) {
      const group = groups[i]
      if (group !== null) {
        onBarClick(group)
        return true
      }
    }
    return false
  }

  // Compute navigation state once
  const navigationState = $derived.by((): 'start' | 'middle' | 'end' | null => {
    if (!selectedBars) return null

    const startTime = startAt.getTime()
    const currentIndex = Math.floor((selectedBars.from.getTime() - startTime) / unitDurationMs)

    // Find if there's a previous bucket with events
    let hasPrevious = false
    for (let i = currentIndex - 1; i >= 0; i--) {
      if (groups[i] !== null) {
        hasPrevious = true
        break
      }
    }

    // Find if there's a next bucket with events
    let hasNext = false
    for (let i = currentIndex + 1; i < groups.length; i++) {
      if (groups[i] !== null) {
        hasNext = true
        break
      }
    }

    if (!hasPrevious && !hasNext) return null // Only one bucket
    if (!hasPrevious) return 'start'
    if (!hasNext) return 'end'
    return 'middle'
  })

  export const getNavigationState = () => navigationState
</script>

{#snippet timelineBar(
  index: number,
  colorClass: string,
  clickable: boolean,
  group: TimelineGroup<S> | null
)}
  <g
    id={getBarId(index)}
    role="button"
    tabindex="0"
    class="{clickable ? 'cursor-pointer' : ''} outline-none focus:outline-none"
    onmouseenter={() => handleBarHover(index)}
    onmouseleave={handleBarLeave}
    onclick={group && clickable ? () => onBarClick?.(group) : undefined}
    onkeydown={group && clickable
      ? (e) => {
          if (e.key === 'Enter' || e.key === ' ') {
            e.preventDefault()
            onBarClick?.(group)
          }
        }
      : undefined}
  >
    <!-- Invisible interaction rect that includes the gap (right padding) -->
    <rect
      x="{getBarX(index)}%"
      y={getBarY(index)}
      width="{barWidth + gapWidth}%"
      height={getBarHeight(index, true)}
      class="fill-transparent"
    />
    <!-- Visible colored rect (visual appearance) -->
    <rect
      x="{getBarX(index)}%"
      y={getBarY(index)}
      width="{barWidth}%"
      height={getBarHeight(index, clickable)}
      class="{colorClass} pointer-events-none transition-all"
    />
  </g>
{/snippet}

{#snippet legendItem(swatchClass: string, label: string)}
  <div class="flex items-center gap-1.5">
    <div class="h-3 w-3 rounded-md {swatchClass}"></div>
    <span class="text-surface-600-400">{label}</span>
  </div>
{/snippet}

{#snippet statusLabel()}
  {#if healthStatus}
    <span class="{statusChipClass} {healthStatusColors(healthStatus).chip}"
      >{healthStatusLabel(healthStatus)}</span
    >
  {:else if stale}
    <span class="{statusChipClass} {statusToneColors.neutral.chip}">{noDataLabel}</span>
    {#if staleIssue}
      <span class="text-surface-600-400"
        >(last recorded: <span class={healthStatusColors(staleIssue).healthText}
          >{healthStatusLabel(staleIssue)}</span
        >)</span
      >
    {/if}
  {/if}
{/snippet}

<div class="flex flex-col">
  <!-- The current status is a chip, like the pipeline status chips elsewhere. -->
  <div class="flex flex-wrap items-center gap-x-2 gap-y-1">
    <span class="text-base font-medium">{label}</span>
    {@render statusLabel()}
    <!-- The header shows the status a second time, at the right end of the row. -->
    <!-- `aria-hidden` makes screen readers read the status one time only. -->
    <div class="ml-auto flex items-center gap-x-2" aria-hidden="true">
      {@render statusLabel()}
    </div>
  </div>
  {#if updatedText}
    <span class="text-sm text-surface-600-400">{updatedText}</span>
  {/if}
  <div class="relative {className}">
    <svg
      width="100%"
      height={TOTAL_SVG_HEIGHT}
      class=""
      viewBox="0 0 100 {TOTAL_SVG_HEIGHT}"
      preserveAspectRatio="none"
    >
      {#each groups as group, index}
        {#if group !== null}
          {@const colors = healthStatusColors(group.status)}
          {@const isHighlighted = hoveredBarIndex === index || selectedBarIndices.includes(index)}
          {@render timelineBar(
            index,
            isHighlighted ? colors.healthBarHighlight : colors.healthBar,
            true,
            group
          )}
        {:else}
          {@render timelineBar(index, noDataBar, false, null)}
        {/if}
      {/each}
    </svg>

    <div class="flex flex-wrap justify-between">
      <div class="text-nowrap text-surface-600-400">
        {#if highlightedTimeRange}
          {formatDateTimeRange(
            { ms: highlightedTimeRange.from },
            {
              ms: highlightedTimeRange.to
            }
          )}
        {:else}
          {formatDateTime(startAt)} - {formatDateTime(endAt)}
        {/if}
      </div>
      {#if legend.length}
        <div class="hidden items-center gap-4 text-sm lg:flex">
          {@render legendItem(noDataSwatch, noDataLabel)}
          {#each legend as status}
            {@render legendItem(healthStatusColors(status).healthDot, healthStatusLabel(status))}
          {/each}
        </div>
      {/if}
    </div>
  </div>
</div>
