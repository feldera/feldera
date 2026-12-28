import { type LineageGraph, parseLineage } from 'profiler-layout'
import { untrack } from 'svelte'
import { usePipelineManager } from '#lib/compositions/usePipelineManager.svelte.ts'
import { type ExtendedPipeline, programStatusOf } from '#lib/services/pipelineManager.ts'

export type LineageDataState =
  | { status: 'not-compiled' }
  | { status: 'sql-error' }
  | { status: 'loading' }
  | { status: 'absent' }
  | { status: 'error'; message: string }
  | { status: 'ready'; key: string; graph: LineageGraph }

const FETCHABLE = ['SqlCompiled', 'CompilingRust', 'Success', 'RustError', 'SystemError']

/**
 * Fetch and parse the lineage of the pipeline. Fetches again only when the program version changes.
 * The request gets only the lineage: the full dataflow graph of a large program is more than 100 MB.
 */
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
    let stale = false
    untrack(() => (fetched = { status: 'loading' }))
    const controller = new AbortController()
    api
      .getPipelineLineage(name, { signal: controller.signal })
      .then((lineage) => {
        if (stale) {
          return
        }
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
      controller.abort()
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
