import type { NamesInUnion } from 'common-lib/union'
import { unionName } from 'common-lib/union'
import invariant from 'tiny-invariant'
import { match, P } from 'ts-pattern'
import { hasSelectedRelations } from '#lib/components/pipelines/editor/TabChangeStream.svelte'
import type {
  PipelineAction,
  PipelineStatus,
  PipelineThumb
} from '#lib/services/pipelineManager.ts'
import { page } from '$app/state'
import { usePipelineList, useUpdatePipelineList } from './pipelines/usePipelineList.svelte'
import { usePipelineManager } from './usePipelineManager.svelte'
import { useReactiveWaiter } from './useReactiveWaiter.svelte'

let postPipelineAction: (
  pipeline_name: string,
  action: PipelineAction,
  callbacks?: {
    onPausedReady?: (pipelineName: string) => Promise<void>
  }
) => Promise<{
  waitFor: () => Promise<boolean>
}> = undefined!

/**
 * Composition for handling pipeline actions with optimistic updates and state management.
 *
 * This composition encapsulates all the complexity of pipeline state transitions, including:
 * - Optimistic UI updates for immediate feedback
 * - Complex action flows (e.g., start action with hidden paused intermediate state)
 * - State synchronization between local pipeline and global pipeline list
 * - Reactive waiting for target states with proper error handling
 * - Automatic determination of intermediate and final states for each action
 *
 * Supported actions:
 * - `start`: Starts pipeline normally or resumes from paused (with optimistic status update)
 * - `start_paused`: Starts pipeline in paused state (with optimistic status update)
 * - `pause`: Pauses running pipeline (with optimistic status update)
 * - `stop`: Gracefully stops pipeline with checkpoint (with optimistic status update)
 * - `kill`: Force stops pipeline immediately (with optimistic status update)
 * - `clear`: Clears pipeline storage and checkpoints (with optimistic storageStatus update)
 *
 * Special handling:
 * - The `start` action can include hidden paused intermediate state logic when callbacks are provided
 * - All actions apply optimistic updates immediately for responsive UI
 * - Returns a waiter that resolves to `true` when the action reaches its target state
 * - The waiter resolves to `false` if the pipeline won't reach the target state (e.g. stopped after the `start` action with a `paused` intermediate)
 * - The waiter rejects with an error if the pipeline enters an unexpected state
 *
 * @param pipeline - Pipeline object with current state and optimistic update function
 * @returns Object with postPipelineAction function for executing actions
 */
export const usePipelineAction = () => {
  const data: { preloaded: { pipelines: PipelineThumb[] } } = page.data as any
  const api = usePipelineManager()
  const pipelineList = usePipelineList(data.preloaded)
  const { updatePipeline, discardPendingListRefresh } = useUpdatePipelineList()

  const ignoreStatuses: NamesInUnion<PipelineStatus>[] = [
    'Preparing',
    'Provisioning',
    'Initializing',
    'CompilingRust',
    'SqlCompiled',
    'CompilingSql',
    'Stopping',
    'Pausing',
    'Resuming',
    'Queued',
    'AwaitingApproval',
    'Bootstrapping',
    'Replaying'
  ]
  const reactiveWaiter = useReactiveWaiter(() => pipelineList.pipelines)
  // We initialize a global state that will be reused across all calls to `getPipelineAction`.
  // This allows keeping the same waiters alive while switching UI context
  postPipelineAction ??= async (
    pipeline_name: string,
    action: PipelineAction | 'resume',
    callbacks?: {
      onPausedReady?: (pipelineName: string) => Promise<void>
    }
  ) => {
    // Optimistic status update based on action
    const optimisticStatus = match(action)
      .returnType<PipelineThumb['status'] | undefined>()
      .with('start', () => 'Preparing')
      .with('resume', () => 'Resuming')
      .with('start_paused', () => 'Preparing')
      .with('pause', () => 'Pausing')
      .with('stop', 'kill', () => 'Stopping')
      .with('clear', () => undefined) // clear updates storageStatus, not status
      .with('standby', () => 'Initializing')
      .with('activate', () => 'Running')
      .with('approve_changes', () => undefined)
      .exhaustive()

    // A start or a stop does not end a compilation. For a compiling pipeline, the
    // optimistic status keeps the compiling state and only sets whether a start is
    // scheduled.
    const compilingStatus = (status: PipelineStatus) => {
      const cause = match(action)
        .returnType<'start' | 'compile' | undefined>()
        .with('start', 'start_paused', 'standby', () => 'start')
        .with('stop', 'kill', () => 'compile')
        .otherwise(() => undefined)
      if (!cause) {
        return undefined
      }
      return match(status)
        .returnType<PipelineStatus | undefined>()
        .with({ Queued: P.any }, () => ({ Queued: { cause } }))
        .with({ CompilingSql: P.any }, () => ({ CompilingSql: { cause } }))
        .with({ SqlCompiled: P.any }, () => ({ SqlCompiled: { cause } }))
        .with({ CompilingRust: P.any }, () => ({ CompilingRust: { cause } }))
        .otherwise(() => undefined)
    }

    // Apply optimistic updates
    if (optimisticStatus) {
      updatePipeline(pipeline_name, (p) => ({
        ...p,
        status: compilingStatus(p.status) ?? optimisticStatus
      }))
    } else if (action === 'clear') {
      updatePipeline(pipeline_name, (p) => ({ ...p, storageStatus: 'Clearing' }))
    }

    // Discard possibly delayed in-flight status polling response from before the action was triggered
    // so it doesn't overwrite the optimistic status update with a stale pipeline status.
    // This avoids receiving an unexpected status when waiting for the desired status
    // (e.g. receiving `Stopped` status while waiting for `Running` after `start` action optimistically updated status to `Preparing`).
    // We can't do this only when waitFor is called, because the delayed response can arrive between the action call and the waitFor call.
    discardPendingListRefresh()

    // Handle 'start' action with hidden paused intermediate state
    if (action === 'start') {
      // Optimization: Skip pause-unpause sequence if no relations are selected in Change Stream tab
      // Use the id, because a deleted pipeline can leave selected relations under the same name
      const pipelineId = pipelineList.pipelines?.find((p) => p.name === pipeline_name)?.id
      const needsPauseUnpause = pipelineId !== undefined && hasSelectedRelations(pipelineId)

      if (needsPauseUnpause) {
        // Relations are selected, use pause-unpause sequence to allow callbacks to run
        // First start in paused state
        await api.postPipelineAction(pipeline_name, 'start_paused')

        // Wait for paused state and run callbacks
        const pausedWaiter = reactiveWaiter.createWaiter({
          predicate: (ps) => {
            invariant(ps)
            const p = ps.find((p) => p.name === pipeline_name)
            if (!p) {
              console.log(
                `Pipeline ${pipeline_name} not found in pipelines list (probably deleted) while waiting for action "${action}" to complete`
              )
              return { value: false }
            }
            if (ignoreStatuses.includes(unionName(p.status))) {
              return null
            }
            if (
              (['Paused', 'AwaitingApproval'] satisfies PipelineStatus[]).findIndex(
                (status) => status === p.status
              ) !== -1
            ) {
              return { value: true }
            }
            if (p.status === 'Stopped') {
              return { value: false }
            }
            console.log(
              `Pipeline ${pipeline_name} entered unexpected state ${JSON.stringify(p.status)}/${JSON.stringify(p.storageStatus)} while waiting to complete action "start_paused"`
            )
            return { value: false }
          }
        })

        try {
          const shouldContinue = await pausedWaiter.waitFor()
          if (!shouldContinue) {
            return {
              waitFor: async () => {
                // Pipeline was stopped before it could be resumed, listeners should not wait for running state
                return false
              }
            }
          }
        } catch (e) {
          return {
            waitFor: async () => {
              throw e
            }
          }
        }

        updatePipeline(pipeline_name, (p) => ({ ...p, status: 'Initializing' }))
        await callbacks?.onPausedReady?.(pipeline_name)

        // Discard refresh before requesting a pipeline action again — one update was already discarded when waiting for the intermediate paused state
        discardPendingListRefresh()

        // Then start normally
        await api.postPipelineAction(pipeline_name, 'resume')
      } else {
        // No relations selected, start directly without pausing first
        await api.postPipelineAction(pipeline_name, action)
      }
    } else {
      await api.postPipelineAction(pipeline_name, action)
    }

    const isDesiredState = (
      {
        start: (p) => p.status === 'Running',
        resume: (p) => p.status === 'Running',
        pause: (p) => p.status === 'Paused',
        start_paused: (p) => p.status === 'Paused',
        stop: (p) => p.status === 'Stopped',
        kill: (p) => p.status === 'Stopped',
        clear: (p) => p.storageStatus === 'Cleared',
        standby: (p) => p.status === 'Standby',
        activate: (p) => p.status === 'Running',
        approve_changes: (p) => p.status !== 'AwaitingApproval'
      } satisfies Record<PipelineAction | 'resume', (pipeline: PipelineThumb) => boolean>
    )[action]

    const isIntermediateState = match(action)
      .with('clear', () => (pipeline: PipelineThumb) => pipeline.storageStatus === 'Clearing')
      .with(
        'start',
        'resume',
        'pause',
        'start_paused',
        'stop',
        'kill',
        'standby',
        'activate',
        'approve_changes',
        () => (pipeline: PipelineThumb) => ignoreStatuses.includes(unionName(pipeline.status))
      )
      .exhaustive()

    return {
      waitFor: async () => {
        const waiter = reactiveWaiter.createWaiter({
          predicate: (ps) => {
            invariant(ps)
            const p = ps.find((p) => p.name === pipeline_name)
            if (!p) {
              console.log(
                `Pipeline ${pipeline_name} not found in pipelines list (probably deleted) while waiting for action "${action}" to complete`
              )
              return { value: false }
            }
            if (isDesiredState(p)) {
              return { value: true }
            }
            if (isIntermediateState(p)) {
              return null
            }
            console.log(
              `Pipeline ${pipeline_name} entered unexpected state ${JSON.stringify(p.status)}/${JSON.stringify(p.storageStatus)} while waiting to complete action "${action}"`
            )
            return { value: false }
          }
        })
        return waiter.waitFor()
      }
    }
  }
}

export const getPipelineAction = () => {
  return {
    postPipelineAction
  }
}
