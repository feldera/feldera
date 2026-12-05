import { formatDuration } from 'common-lib/format'
import { describe, expect, it } from 'vitest'
import type { ControllerStatus, InputEndpointStatus } from '#lib/services/manager/index.ts'
import type { TimeSeriesEntry } from '#lib/types/pipelineManager.ts'
import {
  accumulatePipelineMetrics,
  calcPipelineThroughput,
  configSizeBytes,
  multihostLimitBytes,
  resourceSizeBytes,
  staleSampleCount,
  timeSeriesAxisMax
} from './pipelineMetrics'

const sampleAt = (timeMs: number, records = 0): TimeSeriesEntry => ({
  t: timeMs,
  r: records,
  m: 0,
  s: 0
})

describe('timeSeriesAxisMax', () => {
  it('anchors to the newest sample regardless of the client clock', () => {
    const metrics = [sampleAt(1000), sampleAt(2000), sampleAt(3000)]
    // A client clock that disagrees with the server must not influence the result.
    expect(timeSeriesAxisMax(metrics, () => 9999)).toBe(3000)
  })

  it('falls back to the supplied time source when there are no samples', () => {
    expect(timeSeriesAxisMax([], () => 4242)).toBe(4242)
  })
})

const WINDOW_MS = 60 * 1000
/** No cap in tests that exercise retention by age alone. */
const NO_CAP = Number.MAX_SAFE_INTEGER

describe('staleSampleCount', () => {
  /** `hosts` samples per tick, as a multihost coordinator reports them. */
  const seriesAt = (hosts: number, seconds: number, intervalMs = 1000) =>
    Array.from({ length: hosts * seconds }, (_, i) =>
      // Hosts report at a fixed phase offset within each tick.
      sampleAt(Math.round(Math.floor(i / hosts) * intervalMs + (i % hosts) * 50), i)
    )

  /**
   * How much of the left edge of the plotted window the rate series misses
   * after retention has trimmed `samples`.
   */
  const windowGapMs = (samples: TimeSeriesEntry[]) => {
    const kept = samples.slice(staleSampleCount(samples, WINDOW_MS, NO_CAP))
    const { series } = calcPipelineThroughput(kept)
    return series[0]!.value[0] - (kept.at(-1)!.t - WINDOW_MS)
  }

  /** Widest interval between consecutive samples, the granularity of the plot. */
  const widestIntervalMs = (samples: TimeSeriesEntry[]) =>
    Math.max(...samples.slice(1).map((sample, i) => sample.t - samples[i]!.t))

  it('keeps a series that fits the window', () => {
    expect(staleSampleCount([sampleAt(1000), sampleAt(2000), sampleAt(3000)], 5000, NO_CAP)).toBe(0)
  })

  it('drops samples older than the window', () => {
    const samples = [sampleAt(0), sampleAt(1000), sampleAt(2000), sampleAt(3000), sampleAt(4000)]
    // Measured from the newest sample, the window starts at 2000; 1000 is kept
    // as the rate anchor, so only 0 is stale.
    expect(staleSampleCount(samples, 2000, NO_CAP)).toBe(1)
  })

  it('keeps the newest sample outside the window as the rate anchor', () => {
    const samples = [sampleAt(1000), sampleAt(2000), sampleAt(3000), sampleAt(4000)]
    expect(staleSampleCount(samples, 2000, NO_CAP)).toBe(0)
  })

  it('keeps a sample sitting exactly on the window edge', () => {
    expect(staleSampleCount([sampleAt(1000), sampleAt(3000)], 2000, NO_CAP)).toBe(0)
  })

  it('retains the plotted window whatever the host count', () => {
    // A multihost pipeline reports one sample per host per tick, so a count-based
    // buffer would shrink the retained span in proportion to the host count.
    for (const hosts of [1, 2, 4]) {
      const samples = seriesAt(hosts, 90)
      expect(windowGapMs(samples)).toBe(0)
    }
  })

  it('retains the plotted window whatever the sample interval', () => {
    // The retained span is derived from the samples themselves, so a stats
    // thread lagging to 2s, or jittering off 1s, still fills the graph.
    for (const intervalMs of [1000, 1050, 2000, 5000]) {
      const samples = seriesAt(1, 90, intervalMs)
      const gap = windowGapMs(samples)
      // Nothing can be plotted between the window edge and the first sample
      // after it, so a gap below one sample interval is all the plot can do.
      expect(gap).toBeGreaterThanOrEqual(0)
      expect(gap).toBeLessThan(widestIntervalMs(samples))
    }
  })

  it('drops a stale sample that arrived behind fresher ones', () => {
    // The scan walks back from the newest sample, so an out-of-order straggler
    // anchors the window and the samples before it are dropped, even the ones
    // that fall inside it.
    const samples = [
      sampleAt(8000),
      sampleAt(1000),
      sampleAt(9000),
      sampleAt(9500),
      sampleAt(10_000)
    ]
    expect(staleSampleCount(samples, 2000, NO_CAP)).toBe(1)
  })

  it('has nothing to drop in an empty series', () => {
    expect(staleSampleCount([], WINDOW_MS, NO_CAP)).toBe(0)
  })

  it('caps a series whose timestamps stopped advancing', () => {
    // Every sample sits inside the window, so only the cap bounds the series.
    const samples = Array.from({ length: 500 }, () => sampleAt(1000))
    expect(staleSampleCount(samples, WINDOW_MS, 100)).toBe(400)
  })

  it('leaves a series under the cap to the window', () => {
    const samples = seriesAt(4, 90)
    expect(staleSampleCount(samples, WINDOW_MS, 10_000)).toBe(
      staleSampleCount(samples, WINDOW_MS, NO_CAP)
    )
  })
})

describe('calcPipelineThroughput', () => {
  it('reports the records added since the preceding sample', () => {
    const { series } = calcPipelineThroughput([
      sampleAt(1000, 0),
      sampleAt(2000, 30),
      sampleAt(3000, 100)
    ])
    expect(series.map((p) => p.value)).toEqual([
      [2000, 30],
      [3000, 70]
    ])
  })

  it('reports the newest rate as the current one', () => {
    expect(calcPipelineThroughput([sampleAt(1000, 0), sampleAt(2000, 5)]).current).toBe(5)
  })

  it('has no rate to report for fewer than two samples', () => {
    expect(calcPipelineThroughput([]).series).toEqual([])
    expect(calcPipelineThroughput([sampleAt(1000, 7)]).series).toEqual([])
    expect(calcPipelineThroughput([sampleAt(1000, 7)]).current).toBe(0)
  })
})

describe('multihostLimitBytes', () => {
  const GiB = 2 ** 30
  const storageLimit = (runtimeConfig: Parameters<typeof multihostLimitBytes>[0]) =>
    multihostLimitBytes(runtimeConfig, 'storage_max')

  it.each([
    { hosts: 1, expected: 2 * GiB },
    { hosts: 2, expected: 2 * 2 * GiB },
    { hosts: 8, expected: 8 * 2 * GiB }
  ])('multiplies the per-host limit by $hosts hosts', ({ hosts, expected }) => {
    expect(storageLimit({ resources: { storage_max: '2Gi' }, hosts })).toBe(expected)
  })

  it('reads the limit setting it is given', () => {
    const resources = { memory_max: '1Gi', storage_max: '2Gi' }
    expect(multihostLimitBytes({ resources, hosts: 3 }, 'memory_max')).toBe(3 * GiB)
    expect(storageLimit({ resources, hosts: 3 })).toBe(3 * 2 * GiB)
  })

  it('multiplies a limit under the deprecated megabyte name', () => {
    expect(storageLimit({ resources: { storage_mb_max: 1000 }, hosts: 2 })).toBe(2 * 1e9)
  })

  it.each([
    { hosts: undefined },
    { hosts: null },
    { hosts: 0 },
    { hosts: -2 }
  ])('treats $hosts hosts as a single host', ({ hosts }) => {
    expect(storageLimit({ resources: { storage_max: '2Gi' }, hosts })).toBe(2 * GiB)
  })

  it.each([
    { case: 'no runtime configuration', runtimeConfig: undefined },
    { case: 'null runtime configuration', runtimeConfig: null },
    { case: 'no resources', runtimeConfig: { hosts: 3 } },
    { case: 'null resources', runtimeConfig: { resources: null, hosts: 3 } },
    { case: 'no limit', runtimeConfig: { resources: {}, hosts: 3 } },
    { case: 'a zero limit', runtimeConfig: { resources: { storage_max: 0 }, hosts: 3 } },
    {
      case: 'a malformed limit',
      runtimeConfig: { resources: { storage_max: '2 apples' }, hosts: 3 }
    }
  ])('returns undefined for $case', ({ runtimeConfig }) => {
    expect(storageLimit(runtimeConfig)).toBeUndefined()
  })
})

describe('configSizeBytes', () => {
  it('reads the units the pipeline reads', () => {
    expect(configSizeBytes('4096')).toBe(4096)
    expect(configSizeBytes('4096B')).toBe(4096)
    expect(configSizeBytes('1k')).toBe(1000)
    expect(configSizeBytes('16G')).toBe(16e9)
    expect(configSizeBytes('4Gi')).toBe(4 * 2 ** 30)
    expect(configSizeBytes('512MiB')).toBe(512 * 2 ** 20)
    expect(configSizeBytes('1.5Gi')).toBe(1.5 * 2 ** 30)
    expect(configSizeBytes('0')).toBe(0)
  })

  it('reads a bare number in the unit of the deprecated spelling', () => {
    expect(configSizeBytes(16000, 'M')).toBe(16e9)
    expect(configSizeBytes(4096)).toBe(4096)
  })

  it('returns undefined for an unset or malformed size', () => {
    expect(configSizeBytes(undefined)).toBeUndefined()
    expect(configSizeBytes(null)).toBeUndefined()
    expect(configSizeBytes('')).toBeUndefined()
    expect(configSizeBytes('Gi')).toBeUndefined()
    expect(configSizeBytes('1g')).toBeUndefined()
    expect(configSizeBytes('-1Gi')).toBeUndefined()
    expect(configSizeBytes(-1)).toBeUndefined()
  })
})

describe('resourceSizeBytes', () => {
  it('prefers the current name and falls back to the deprecated megabyte count', () => {
    expect(resourceSizeBytes({ memory_max: '16Gi' }, 'memory_max')).toBe(16 * 2 ** 30)
    expect(resourceSizeBytes({ memory_mb_max: 16000 }, 'memory_max')).toBe(16e9)
    // A bare number under the current name counts megabytes too.
    expect(resourceSizeBytes({ memory_max: 16000 }, 'memory_max')).toBe(16e9)
    expect(resourceSizeBytes({}, 'memory_max')).toBeUndefined()
    expect(resourceSizeBytes(undefined, 'memory_max')).toBeUndefined()
  })

  it('reads a malformed current value as unset, without the deprecated count', () => {
    expect(
      resourceSizeBytes({ memory_max: '16 apples', memory_mb_max: 16000 }, 'memory_max')
    ).toBeUndefined()
  })

  it.each([
    { setting: 'memory_min', legacy: 'memory_mb_min' },
    { setting: 'memory_max', legacy: 'memory_mb_max' },
    { setting: 'storage_min', legacy: 'storage_mb_min' },
    { setting: 'storage_max', legacy: 'storage_mb_max' }
  ] as const)('reads $setting from $legacy and from no other name', ({ setting, legacy }) => {
    // Every size setting holds a different value, so a wrong name gives a wrong size
    const legacyResources = {
      memory_mb_min: 1,
      memory_mb_max: 2,
      storage_mb_min: 3,
      storage_mb_max: 4
    }
    expect(resourceSizeBytes(legacyResources, setting)).toBe(legacyResources[legacy] * 1e6)
  })

  it('accepts only the size settings of `resources`', () => {
    // @ts-expect-error A deprecated name is not a setting to read
    expect(resourceSizeBytes({}, 'memory_mb_max')).toBeUndefined()
    // @ts-expect-error `cpu_cores_max` is not a size
    expect(resourceSizeBytes({}, 'cpu_cores_max')).toBeUndefined()
    // @ts-expect-error A minimum is not a limit
    expect(multihostLimitBytes({}, 'storage_min')).toBeUndefined()
  })
})

describe('accumulatePipelineMetrics latency aggregate', () => {
  const inputStatus = (
    stream: string,
    endpointName: string,
    latency?: number
  ): InputEndpointStatus =>
    ({
      config: { stream },
      endpoint_name: endpointName,
      metrics: {
        total_bytes: 0,
        total_records: 0,
        buffered_bytes: 0,
        buffered_records: 0,
        num_transport_errors: 0,
        num_parse_errors: 0,
        end_of_input: false,
        processing_latency_p99_micros: latency
      },
      paused: false,
      barrier: false,
      health: null,
      fatal_error: null
    }) as InputEndpointStatus

  const aggregateLatency = (inputs: InputEndpointStatus[], relation = 'orders') =>
    accumulatePipelineMetrics(0)(undefined, {
      status: {
        global_metrics: {
          transaction_initiators: { initiated_by_connectors: {} }
        },
        inputs,
        outputs: []
      } as unknown as ControllerStatus
    })!.tables.get(relation)!.aggregate.metrics.processing_latency_p99_micros

  it('reports the slowest connector rather than the sum of percentiles', () => {
    const latency = aggregateLatency([
      inputStatus('orders', 'c1', 2_000),
      inputStatus('orders', 'c2', 8_000)
    ])
    expect(latency).toBe(8_000)
  })

  it('ignores connectors without samples', () => {
    expect(
      aggregateLatency([inputStatus('orders', 'c1'), inputStatus('orders', 'c2', 3_000)])
    ).toBe(3_000)
  })

  it('is undefined when no connector has samples', () => {
    expect(aggregateLatency([inputStatus('orders', 'c1')])).toBeUndefined()
  })

  it('passes the latency of a single connector through unchanged', () => {
    expect(aggregateLatency([inputStatus('orders', 'c1', 4_200)])).toBe(4_200)
  })

  it('brands the aggregate as a duration', () => {
    // Typechecks only while the aggregate carries its unit: `formatDuration`
    // takes `Microseconds`, not a bare number.
    expect(formatDuration(aggregateLatency([inputStatus('orders', 'c1', 2_000)]))).toBe('2 ms')
  })
})
