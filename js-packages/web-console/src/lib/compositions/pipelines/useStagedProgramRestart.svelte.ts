import { untrack } from 'svelte'
import { match } from 'ts-pattern'
import { useIsEnterprise } from '#lib/compositions/useEdition.svelte.ts'
import { getPipelineAction } from '#lib/compositions/usePipelineAction.svelte.ts'
import { usePipelineManager } from '#lib/compositions/usePipelineManager.svelte.ts'
import { useReactiveWaiter } from '#lib/compositions/useReactiveWaiter.svelte.ts'
import { useToast } from '#lib/compositions/useToastNotification.ts'
import type { PipelineStatus, PipelineThumb } from '#lib/services/pipelineManager.ts'
import { usePipelineList, useUpdatePipelineList } from './usePipelineList.svelte'

export type StagedProgramStartOptions = {
  /** The state to start in. By default, the state that the pipeline has before the restart. */
  initial?: 'running' | 'paused' | 'standby'
  /**
   * Whether the user approved the changes in the review, so that the start allows the bootstrap.
   * Otherwise the pipeline waits until the user approves the changes, as on a normal start.
   */
  isReviewed: boolean
}

/**
 * A restart with the staged program that this browser asked for. The manager does not know
 * about this restart, so a page reload loses it. `isStart` is set if the pipeline was stopped
 * when the user asked, so that the restart is only a start.
 * - `scheduled`: restart when the staged program with `version` compiles.
 * - `restarting`: the pipeline stops, then starts with the staged program. `isStarted` is set
 *   after the start request, and the entry stays until the pipeline leaves `Initializing`.
 */
export type StagedProgramRestart = { version: number; isStart: boolean } & (
  | { phase: 'scheduled'; options: StagedProgramStartOptions }
  | { phase: 'restarting'; isStarted: boolean }
)

type RestartedPipeline = Pick<PipelineThumb, 'id' | 'name' | 'status'>

// Keyed by pipeline id. Module-level, so that a scheduled restart runs on any page.
const restarts: Record<string, StagedProgramRestart> = $state({})

// Set by `useStagedProgramRestartWatcher`, so that a restart continues after the user leaves the
// page that started it.
let restartPipeline: (
  pipeline: RestartedPipeline,
  version: number,
  options: StagedProgramStartOptions
) => Promise<void> = undefined!

const startingStatuses: PipelineStatus[] = ['Preparing', 'Provisioning', 'Initializing']

// How long the restart waits for the pipeline to stop. A stop with a checkpoint writes the
// state to storage, which can take minutes for a large state.
export const STOP_TIMEOUT_MS = 10 * 60 * 1000

/** The state the pipeline starts in, to keep the state it had before the restart. */
const initialStateAfterRestart = (status: PipelineStatus) =>
  match(status)
    .returnType<'running' | 'paused' | 'standby'>()
    .with('Paused', 'Pausing', () => 'paused')
    .with('Standby', () => 'standby')
    .otherwise(() => 'running')

export const useStagedProgramRestart = () => {
  return {
    get(pipelineId: string): StagedProgramRestart | undefined {
      return restarts[pipelineId]
    },
    /** Stops the pipeline, then starts it with the staged program `version`. */
    restart(pipeline: RestartedPipeline, version: number, options: StagedProgramStartOptions) {
      return restartPipeline(pipeline, version, options)
    },
    /** Restart when the staged program `version` compiles. */
    schedule(pipeline: RestartedPipeline, version: number, options: StagedProgramStartOptions) {
      restarts[pipeline.id] = {
        phase: 'scheduled',
        version,
        isStart: pipeline.status === 'Stopped',
        options
      }
    },
    cancel(pipelineId: string) {
      delete restarts[pipelineId]
    }
  }
}

/**
 * Runs the restarts. On each update of the pipeline list, it starts the scheduled restarts whose
 * program compiled, and removes the restarts that finished or were cancelled. Mount once, in the
 * app shell.
 */
export const useStagedProgramRestartWatcher = () => {
  const api = usePipelineManager()
  const { postPipelineAction } = getPipelineAction()
  const pipelineList = usePipelineList()
  const { updatePipeline, discardPendingListRefresh } = useUpdatePipelineList()
  const isEnterprise = useIsEnterprise()
  const { toastError } = useToast()
  const reactiveWaiter = useReactiveWaiter(() => pipelineList.pipelines)

  // The waiter of `postPipelineAction` gives up on a list poll that was sent before the stop
  // and still shows the pipeline running, so wait for the `Stopped` status here instead.
  // The timeout ends a restart whose stop hangs, so the banner does not show "Restarting" forever.
  const waitForStopped = (pipelineId: string) =>
    reactiveWaiter
      .createWaiter({
        predicate: (pipelines) => {
          const pipeline = pipelines?.find((p) => p.id === pipelineId)
          if (!pipeline) {
            return { value: false }
          }
          return pipeline.status === 'Stopped' ? { value: true } : null
        },
        timeout: STOP_TIMEOUT_MS
      })
      .waitFor()
      .catch((e: Error) => {
        if (e.message !== 'Wait operation timed out') {
          throw e
        }
        throw new Error(`The pipeline did not stop in ${STOP_TIMEOUT_MS / 60_000} minutes`)
      })

  restartPipeline = async (pipeline, version, options) => {
    const { id, name } = pipeline
    const initial = options.initial ?? initialStateAfterRestart(pipeline.status)
    // A scheduled restart keeps the `isStart` that `schedule` set when the user asked
    const isStart = restarts[id]?.isStart ?? pipeline.status === 'Stopped'
    restarts[id] = { phase: 'restarting', version, isStart, isStarted: false }
    try {
      if (pipeline.status !== 'Stopped') {
        // Only the enterprise edition can stop with a checkpoint
        await postPipelineAction(name, isEnterprise.value ? 'stop' : 'kill')
        if (!(await waitForStopped(id))) {
          throw new Error('The pipeline was deleted')
        }
      }
      discardPendingListRefresh()
      await api.postPipelineStartStaged(
        name,
        version,
        initial,
        options.isReviewed ? 'allow' : 'await_approval'
      )
    } catch (e) {
      delete restarts[id]
      if (e instanceof Error) {
        toastError('Restarting the pipeline with the changes')(e)
      }
      return
    }
    discardPendingListRefresh()
    updatePipeline(name, (p) => ({ ...p, status: 'Preparing', stagedProgramStatus: undefined }))
    restarts[id] = { phase: 'restarting', version, isStart, isStarted: true }
  }

  $effect(() => {
    const pipelines = pipelineList.pipelines
    untrack(() => {
      for (const [id, entry] of Object.entries(restarts)) {
        const pipeline = pipelines?.find((p) => p.id === id)
        if (!pipeline) {
          delete restarts[id]
          continue
        }
        if (entry.phase === 'restarting') {
          // A list poll sent before the start still shows the staged program and the old status,
          // so the restart ends only after both change
          const isApplied = pipeline.stagedProgramStatus?.version !== entry.version
          if (entry.isStarted && isApplied && !startingStatuses.includes(pipeline.status)) {
            delete restarts[id]
          }
          continue
        }
        const staged = pipeline.stagedProgramStatus
        // A new edit or a discard replaces the program that the user scheduled
        if (staged?.version !== entry.version) {
          delete restarts[id]
          continue
        }
        match(staged.status)
          .with('Success', () => void restartPipeline(pipeline, entry.version, entry.options))
          .with('SqlError', 'RustError', 'SystemError', () => delete restarts[id])
          .otherwise(() => {})
      }
    })
  })
}
