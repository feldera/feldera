import { discreteDerivative } from 'common-lib/math'
import { tuple } from 'common-lib/tuple'
import {
  type AggregatedInputEndpointMetrics,
  type AggregatedOutputEndpointMetrics,
  aggregateConnectorMetrics
} from 'common-ui/connectorMetrics'
import { ServerDate } from '#lib/compositions/serverTime.ts'
import type {
  CheckpointActivity,
  ControllerStatus,
  InputEndpointStatus,
  OutputEndpointStatus,
  PermanentSuspendError
} from '#lib/services/manager/index.ts'
import type { GlobalMetricsTimestamp, TimeSeriesEntry } from '#lib/types/pipelineManager.ts'

export const emptyPipelineMetrics = {
  tables: new Map<string, AggregatedInputEndpointMetrics>(),
  views: new Map<string, AggregatedOutputEndpointMetrics>(),
  inputs: [] as InputEndpointStatus[],
  outputs: [] as OutputEndpointStatus[],
  global: {
    transaction_status: 'NoTransaction',
    transaction_initiators: { initiated_by_connectors: {} }
  } as GlobalMetricsTimestamp,
  checkpoint_activity: { status: 'idle' } as CheckpointActivity,
  permanent_checkpoint_errors: undefined as Array<PermanentSuspendError> | null | undefined
}

export type PipelineMetrics = typeof emptyPipelineMetrics & { lastTimestamp?: number }

const addZeroMetrics = (previous: PipelineMetrics) => ({
  ...previous,
  tables: new Map(),
  views: new Map()
})

export const accumulatePipelineMetrics =
  (newTimestamp: number) =>
  (
    oldData: PipelineMetrics | undefined,
    { status: newData }: { status: ControllerStatus | null }
  ): PipelineMetrics | undefined => {
    if (!newData) {
      return oldData ? addZeroMetrics(oldData) : oldData
    }
    const globalWithTimestamp = {
      ...newData.global_metrics,
      timeMs: newTimestamp
    }
    return {
      lastTimestamp: oldData?.lastTimestamp,
      inputs: newData.inputs,
      outputs: newData.outputs,
      ...aggregateConnectorMetrics(newData, oldData),
      global: globalWithTimestamp,
      checkpoint_activity: newData.checkpoint_activity ?? { status: 'idle' as const },
      permanent_checkpoint_errors: newData.permanent_checkpoint_errors
    }
  }

/**
 * Right edge (newest time) of a performance graph's time axis.
 *
 * Samples carry server-side timestamps, so the axis must be anchored to the
 * newest sample rather than to the client clock: any client/server clock skew
 * would otherwise shift the plotted line relative to the axis and leave the
 * graph under-filling its width. Before any sample has arrived, fall back to
 * the server-time estimate so the empty window is still in the right time base.
 *
 * @param now - Source of the fallback time; injectable for testing.
 */
export const timeSeriesAxisMax = (metrics: TimeSeriesEntry[], now: () => number = ServerDate.now) =>
  metrics.at(-1)?.t ?? now()

/**
 * Number of oldest samples to drop to keep the series within its bounds.
 *
 * Every sample within `windowMs` of the newest one is kept, and so is the
 * newest sample that falls outside it. That one extra sample is what lets a
 * rate series, which needs a pair of samples per point, cover the whole window:
 * keeping its age rather than a fixed cushion holds at any sample interval.
 *
 * `maxSamples` bounds the series should the timestamps stop advancing, which
 * leaves every sample inside the window; set it well above the sample rate any
 * deployment reports.
 *
 * @param samples - Series ordered oldest first.
 * @param windowMs - How far back from the newest sample to retain.
 * @param maxSamples - Ceiling on the retained sample count.
 */
export const staleSampleCount = (
  samples: TimeSeriesEntry[],
  windowMs: number,
  maxSamples: number
): number => {
  const newest = samples.at(-1)?.t
  if (newest === undefined) {
    return 0
  }
  const oldestKept = newest - windowMs
  let stale = 0
  for (let i = samples.length - 1; i >= 0; i--) {
    if (samples[i].t < oldestKept) {
      // Sample `i` is the newest one outside the window: it anchors the first
      // rate that the window can plot, so only samples older than it are stale.
      stale = i
      break
    }
  }
  return Math.max(stale, samples.length - maxSamples)
}

const bytesPerUnit: Record<string, number> = {
  '': 1,
  k: 1e3,
  K: 1e3,
  M: 1e6,
  G: 1e9,
  T: 1e12,
  P: 1e15,
  E: 1e18,
  Ki: 2 ** 10,
  Mi: 2 ** 20,
  Gi: 2 ** 30,
  Ti: 2 ** 40,
  Pi: 2 ** 50,
  Ei: 2 ** 60
}

/**
 * Bytes of a configuration size such as `"16G"`, `"4Gi"` or `"4096"`.
 *
 * The syntax is the one the pipeline reads: a number and a decimal or binary
 * unit, with an optional trailing `B`. A number stands for the setting's
 * deprecated spelling, which counted `legacyUnit`s, so a stored
 * `memory_mb_max: 16000` reads as 16 GB.
 *
 * @param size - The size as configured, in either spelling.
 * @param legacyUnit - The unit a bare number counts, such as `'M'`.
 * @returns The size in bytes, or undefined when it is unset or malformed.
 */
export const configSizeBytes = (
  size: string | number | null | undefined,
  legacyUnit: keyof typeof bytesPerUnit = ''
): number | undefined => {
  if (size === null || size === undefined) {
    return undefined
  }
  if (typeof size === 'number') {
    return Number.isFinite(size) && size >= 0 ? size * bytesPerUnit[legacyUnit] : undefined
  }
  const match = /^\+?(\d*)(?:\.(\d*))?([A-Za-z]*)$/.exec(size)
  if (!match) {
    return undefined
  }
  const [, whole, fraction, unit] = match
  const unitName = unit.endsWith('B') ? unit.slice(0, -1) : unit
  const unitBytes = Object.hasOwn(bytesPerUnit, unitName) ? bytesPerUnit[unitName] : undefined
  if (unitBytes === undefined || (whole === '' && (fraction ?? '') === '')) {
    return undefined
  }
  return Math.round(Number(`${whole || '0'}.${fraction || '0'}`) * unitBytes)
}

/**
 * The size settings of `resources`, each with the deprecated name that held
 * the same size as a count of megabytes.
 */
const legacyResourceSizeNames = {
  memory_min: 'memory_mb_min',
  memory_max: 'memory_mb_max',
  storage_min: 'storage_mb_min',
  storage_max: 'storage_mb_max'
} as const

export type ResourceSizeSetting = keyof typeof legacyResourceSizeNames

/**
 * The size settings of `runtimeConfig.resources` under both names. A
 * configuration stored before the size rename can hold a bare number under
 * either name.
 */
export type ResourceSizes = {
  [Name in ResourceSizeSetting | (typeof legacyResourceSizeNames)[ResourceSizeSetting]]?:
    | string
    | number
    | null
}

/**
 * A size setting of `resources`, read from the current name or else from the
 * deprecated name.
 *
 * @param resources - `runtimeConfig.resources`, in whichever spelling it holds.
 * @param setting - The current name of the setting, such as `'memory_max'`.
 * @returns The size in bytes, or undefined when it is unset or malformed.
 */
export const resourceSizeBytes = (
  resources: ResourceSizes | null | undefined,
  setting: ResourceSizeSetting
): number | undefined => {
  // A bare number under either name is read in megabytes, as the pipeline
  // reads it.
  return configSizeBytes(resources?.[setting] ?? resources?.[legacyResourceSizeNames[setting]], 'M')
}

/**
 * A per-host size limit of `resources`, multiplied by the number of hosts.
 *
 * Each host gets its own memory and storage. The coordinator of a multihost
 * pipeline reports the memory and storage use summed over all hosts, so a
 * limit line on that sum must show the sum of the per-host limits.
 *
 * @param runtimeConfig - The pipeline's `runtimeConfig`. A missing or
 * non-positive `hosts` counts as one host.
 * @param setting - The per-host limit, `'memory_max'` or `'storage_max'`.
 * @returns The limit in bytes, or undefined when it is unset, zero or malformed.
 */
export const multihostLimitBytes = (
  runtimeConfig: { resources?: ResourceSizes | null; hosts?: number | null } | null | undefined,
  setting: Extract<ResourceSizeSetting, `${string}_max`>
): number | undefined => {
  const perHostBytes = resourceSizeBytes(runtimeConfig?.resources, setting)
  return perHostBytes ? perHostBytes * Math.max(runtimeConfig?.hosts ?? 1, 1) : undefined
}

/**
 * Throughput time series: records added between consecutive samples, stamped
 * with the newer sample of each pair.
 *
 * A rate needs two samples, so the series holds one point fewer than `metrics`
 * and starts at the second-oldest sample. Retaining one sample older than the
 * plotted window is therefore what makes the rate cover that window; see
 * `staleSampleCount`.
 *
 * @returns Series of `[timestamp, records]`, plus the latest and mean rate and
 * the y-axis bounds.
 */
export const calcPipelineThroughput = (metrics: TimeSeriesEntry[]) => {
  const series = discreteDerivative(metrics, (n1, n0) => ({
    value: tuple(n1.t, n1.r - n0.r)
  }))

  const avgN = Math.min(Math.ceil(series.length / 5), 4)
  const valueMax = series.length
    ? series
        .slice()
        .sort((a, b) => a.value[1] - b.value[1])
        .slice(-avgN)
        .reduce((acc, cur) => acc + cur.value[1], 0) / avgN
    : 0
  const yMaxStep = 10 ** Math.ceil(Math.log10(valueMax)) / 5
  const yMax = valueMax !== 0 ? Math.ceil((valueMax * 1.25) / yMaxStep) * yMaxStep : 100
  const yMin = 0
  const current = series.at(-1)?.value?.[1] ?? 0
  const average = series.length
    ? series.reduce((acc, cur) => cur.value[1] + acc, 0) / series.length
    : 0
  return { series, current, average, yMin, yMax }
}
