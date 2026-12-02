import { untrack } from 'svelte'
import {
  type PipelineManagerApi,
  usePipelineManager
} from '#lib/compositions/usePipelineManager.svelte.ts'
import type { ExtendedPipeline, Pipeline, PipelineThumb } from '#lib/services/pipelineManager.ts'

// Module-level because `writablePipeline` is re-created whenever the pipeline changes.
const pendingPatches = new Set<Promise<unknown>>()

/** Wait for every pipeline patch in flight. Rejects if one of them fails. */
export const settlePendingPatches = () => Promise.all(pendingPatches)

export const writablePipeline = ({
  api,
  pipeline,
  set,
  update
}: {
  api: PipelineManagerApi
  pipeline: { current: ExtendedPipeline | undefined }
  set: (pipeline: ExtendedPipeline) => void
  update: (p: Partial<ExtendedPipeline>) => void
}) => {
  if (pipeline.current && !pipeline.current.name) {
    throw new Error('Cannot use pipeline with an empty name')
  }

  return {
    get current() {
      return pipeline.current
    },
    /** Resolves to `undefined` if another pipeline is open when the response arrives */
    async patch(newPipeline: Partial<Pipeline>, optimistic?: boolean) {
      if (!pipeline.current) {
        return
      }
      if (optimistic) {
        update(newPipeline)
      }
      const { id, name } = pipeline.current
      const request = api.patchPipeline(name, newPipeline)
      pendingPatches.add(request)
      const forget = () => pendingPatches.delete(request)
      request.then(forget, forget)
      const res = await request
      // Do not apply the response if the user opened another pipeline meanwhile
      if (pipeline.current?.id !== id) {
        return undefined
      }
      if (!optimistic) {
        set(res)
      }
      return res
    }
  }
}

export type WritablePipeline<T extends boolean = false> = T extends true
  ? {
      current: NonNullable<ReturnType<typeof writablePipeline>['current']>
      patch: ReturnType<typeof writablePipeline>['patch']
    }
  : ReturnType<typeof writablePipeline>

/**
 * Refresh pipeline if the refreshVersion field changed.
 *
 * Safe to call before the pipeline cache is populated — the effects no-op
 * until `getPipeline().current` is defined, and re-run on the next
 * pipeline-list tick once it is.
 */
export const useRefreshPipeline = ({
  getPipeline,
  getPipelines,
  getPreloaded,
  getDeleted,
  set,
  update,
  onNotFound,
  onRenamed
}: {
  getPipeline: () => { current: ExtendedPipeline | undefined }
  set: (p: ExtendedPipeline) => void
  update: (p: Partial<ExtendedPipeline>) => void
  getPreloaded?: () => ExtendedPipeline
  getPipelines: () => PipelineThumb[] | undefined
  getDeleted: () => boolean
  onNotFound?: () => void
  /** Called when the pipeline list shows a new name for the open pipeline */
  onRenamed?: (newName: string) => void
}) => {
  const api = usePipelineManager()
  const reload = async (pipelineId: string, pipelineName: string) => {
    const isStillOpen = () => getPipeline().current?.id === pipelineId
    const loaded = await api.getExtendedPipeline(pipelineName, {
      onNotFound: () => {
        if (isStillOpen()) {
          onNotFound?.()
        }
      }
    })
    if (!isStillOpen()) {
      return
    }
    set(loaded)
  }

  if (getPreloaded) {
    $effect(() => {
      const current = getPipeline().current
      if (!current || getPreloaded().name === current.name) {
        return
      }
      set(getPreloaded())
    })
  }

  $effect(() => {
    const ps = getPipelines()
    untrack(() => {
      if (getDeleted?.()) {
        return
      }
      const pipeline = getPipeline().current
      if (!pipeline || !ps) {
        return
      }
      // Match by id, so a rename from another client keeps the match
      const thumb = ps.find((p) => p.id === pipeline.id)
      if (!thumb) {
        onNotFound?.()
        return
      }
      if (thumb.name !== pipeline.name) {
        update({ name: thumb.name })
        onRenamed?.(thumb.name)
      }
      if (thumb.refreshVersion === pipeline.refreshVersion) {
        update(thumb)
      } else {
        reload(pipeline.id, thumb.name)
      }
    })
  })
}
