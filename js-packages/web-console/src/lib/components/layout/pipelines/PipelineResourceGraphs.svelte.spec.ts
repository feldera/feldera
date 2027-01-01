/**
 * The memory and storage graphs plot the sum over all hosts, so their red
 * limit line must be the per-host limit multiplied by `hosts`. The line must
 * move when the runtime configuration changes.
 */
import { getInstanceByDom } from 'echarts/core'
import { describe, expect, it } from 'vitest'
import { render } from 'vitest-browser-svelte'
import { nextTask } from '#lib/functions/vitest/eventLoop.ts'
import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'
import type { TimeSeriesEntry } from '#lib/types/pipelineManager.ts'
import PipelineMemoryGraph from './PipelineMemoryGraph.svelte'
import PipelineStorageGraph from './PipelineStorageGraph.svelte'

const GiB = 2 ** 30

const pipelineWith = (runtimeConfig: Record<string, unknown> | undefined) => ({
  current: { id: 'p1', name: 'p1', runtimeConfig } as unknown as ExtendedPipeline
})

const sample = (bytes: number): TimeSeriesEntry => ({ t: 1_000_000, r: 0, m: bytes, s: bytes })

/** The y values of the limit lines the chart in `container` draws. */
const limitLines = async (container: HTMLElement) => {
  // The Svelte effects that update the chart run before the next task
  await nextTask()
  // ECharts sets this attribute on the element of each chart it draws
  const dom = container.querySelector<HTMLElement>('[_echarts_instance_]')
  const chart = dom ? getInstanceByDom(dom) : undefined
  if (!chart) {
    throw new Error('The container has no chart')
  }
  const option = chart.getOption() as {
    series: { markLine?: { data?: { yAxis: number }[] } }[]
  }
  return (option.series[0].markLine?.data ?? []).map((line) => line.yAxis)
}

describe.each([
  { graph: 'PipelineMemoryGraph', component: PipelineMemoryGraph, limit: 'memory_max' },
  { graph: 'PipelineStorageGraph', component: PipelineStorageGraph, limit: 'storage_max' }
])('$graph limit line', ({ component, limit }) => {
  const renderGraph = (runtimeConfig: Record<string, unknown> | undefined) =>
    render(component, {
      pipeline: pipelineWith(runtimeConfig),
      metrics: [sample(GiB)],
      refetchMs: 1000,
      keepMs: 60_000
    })

  it('is the per-host limit for a single host', async () => {
    const { container } = renderGraph({ resources: { [limit]: '2Gi' }, hosts: 1 })
    expect(await limitLines(container)).toEqual([2 * GiB])
  })

  it('is the per-host limit times the number of hosts on a multihost pipeline', async () => {
    const { container } = renderGraph({ resources: { [limit]: '2Gi' }, hosts: 8 })
    expect(await limitLines(container)).toEqual([8 * 2 * GiB])
  })

  it('is absent when no limit is configured', async () => {
    const { container } = renderGraph({ resources: {}, hosts: 8 })
    expect(await limitLines(container)).toEqual([])
  })

  it('is absent when the pipeline has no runtime configuration', async () => {
    const { container } = renderGraph(undefined)
    expect(await limitLines(container)).toEqual([])
  })

  it('moves when the number of hosts changes', async () => {
    const { container, rerender } = renderGraph({ resources: { [limit]: '2Gi' }, hosts: 1 })
    await rerender({ pipeline: pipelineWith({ resources: { [limit]: '2Gi' }, hosts: 4 }) })
    expect(await limitLines(container)).toEqual([4 * 2 * GiB])
  })

  it('disappears when the limit is removed', async () => {
    const { container, rerender } = renderGraph({ resources: { [limit]: '2Gi' }, hosts: 2 })
    await rerender({ pipeline: pipelineWith({ resources: {}, hosts: 2 }) })
    expect(await limitLines(container)).toEqual([])
  })
})
