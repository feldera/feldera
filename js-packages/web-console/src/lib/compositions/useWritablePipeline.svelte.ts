import { untrack } from 'svelte'
import {
  type PipelineManagerApi,
  usePipelineManager
} from '#lib/compositions/usePipelineManager.svelte.ts'
import type {
  ExtendedPipeline,
  Pipeline,
  PipelineThumb,
  StagedProgram,
  StagedProgramPatch
} from '#lib/services/pipelineManager.ts'

// Module-level because `writablePipeline` is re-created whenever the pipeline changes.
const pendingPatches = new Set<Promise<unknown>>()

/** Wait for every pipeline patch in flight. Rejects if one of them fails. */
export const settlePendingPatches = () => Promise.all(pendingPatches)

/** The staged program, or a copy of the active program to stage when nothing is staged. */
export const stagedOrActiveProgram = (pipeline: ExtendedPipeline): StagedProgram =>
  pipeline.stagedProgram ?? {
    programCode: pipeline.programCode,
    programUdfRs: pipeline.programUdfRs,
    programUdfToml: pipeline.programUdfToml,
    programConfig: pipeline.programConfig,
    compilerOutput: { sql: undefined, rust: undefined, systemError: undefined }
  }

/** Tracks a request until it settles, then applies its response if the pipeline is still open. */
const trackPatch = async (
  pipeline: { current: ExtendedPipeline | undefined },
  request: Promise<ExtendedPipeline>,
  applyResponse: (pipeline: ExtendedPipeline) => void
) => {
  const id = pipeline.current?.id
  pendingPatches.add(request)
  const forget = () => pendingPatches.delete(request)
  request.then(forget, forget)
  const res = await request
  // Do not apply the response if the user opened another pipeline meanwhile
  if (pipeline.current?.id !== id) {
    return undefined
  }
  applyResponse(res)
  return res
}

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
      return trackPatch(pipeline, api.patchPipeline(pipeline.current.name, newPipeline), (res) => {
        if (!optimistic) {
          set(res)
        }
      })
    },
    /**
     * Stage program changes, which compile while the pipeline runs the active program.
     * With `optimistic`, the editor shows the change at once and ignores the response.
     * Resolves to `undefined` if another pipeline is open when the response arrives.
     */
    async patchStaged(program: StagedProgramPatch, optimistic?: boolean) {
      if (!pipeline.current) {
        return
      }
      if (optimistic) {
        update({ stagedProgram: { ...stagedOrActiveProgram(pipeline.current), ...program } })
      }
      const request = api.patchStagedProgram(pipeline.current.name, program)
      return trackPatch(pipeline, request, (res) => {
        if (!optimistic) {
          set(res)
        }
      })
    },
    /** Discard the staged program. The editor then shows the active program again. */
    async discardStaged() {
      if (!pipeline.current) {
        return
      }
      return trackPatch(pipeline, api.deleteStagedProgram(pipeline.current.name), set)
    }
  }
}

export type WritablePipeline<T extends boolean = false> = T extends true
  ? {
      current: NonNullable<ReturnType<typeof writablePipeline>['current']>
      patch: ReturnType<typeof writablePipeline>['patch']
      patchStaged: ReturnType<typeof writablePipeline>['patchStaged']
      discardStaged: ReturnType<typeof writablePipeline>['discardStaged']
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
