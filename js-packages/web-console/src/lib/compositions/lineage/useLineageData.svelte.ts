import { untrack } from 'svelte'
import { usePipelineManager } from '#lib/compositions/usePipelineManager.svelte.ts'
import { parseLineage } from '#lib/functions/lineage/graph.ts'
import type { LineageGraph } from '#lib/functions/lineage/types.ts'
import type { Dataflow } from '#lib/services/manager/index.ts'
import { type ExtendedPipeline, programStatusOf } from '#lib/services/pipelineManager.ts'

export type LineageDataState =
  | { status: 'not-compiled' }
  | { status: 'sql-error' }
  | { status: 'loading' }
  | { status: 'absent' }
  | { status: 'error'; message: string }
  | { status: 'ready'; key: string; graph: LineageGraph }

const FETCHABLE = ['SqlCompiled', 'CompilingRust', 'Success', 'RustError', 'SystemError']

/** Fetch and parse the lineage of the pipeline. Fetches again only when the program version changes. */
export const useLineageData = (pipeline: { current: ExtendedPipeline }) => {
  // The errors show in the tab, so the toast is off.
  const api = usePipelineManager().silence(() => true)
  const programStatus = $derived(programStatusOf(pipeline.current.status))
  const fetchable = $derived(programStatus !== undefined && FETCHABLE.includes(programStatus))
  const key = $derived(`${pipeline.current.name}:${pipeline.current.programVersion}`)

  let fetched = $state.raw<LineageDataState>({ status: 'loading' })
  let retry = $state(0)

  $effect(() => {
    if (!fetchable) {
      return
    }
    void key
    void retry
    const name = untrack(() => pipeline.current.name)
    const currentKey = key
    // The API wrapper has no abort signal, so a stale response is dropped instead.
    let stale = false
    untrack(() => (fetched = { status: 'loading' }))
    api
      .getPipelineDataflowGraph(name)
      .then((response) => {
        if (stale) {
          return
        }
        // The generated response type is an untyped object.
        const { lineage } = response as Dataflow
        fetched = lineage
          ? { status: 'ready', key: currentKey, graph: parseLineage(lineage) }
          : { status: 'absent' }
      })
      .catch((e: unknown) => {
        if (!stale) {
          fetched = { status: 'error', message: e instanceof Error ? e.message : String(e) }
        }
      })
    return () => {
      stale = true
    }
  })

  return {
    get current(): LineageDataState {
      if (programStatus === 'SqlError') {
        return { status: 'sql-error' }
      }
      if (!fetchable) {
        return { status: 'not-compiled' }
      }
      return fetched
    },
    refetch() {
      retry++
    }
  }
}
