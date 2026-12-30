/**
 * The restart with a staged program: it stops the pipeline, waits until the pipeline list shows
 * it stopped, and starts it with the staged program. A scheduled restart runs when the staged
 * program compiles. The test drives the real pipeline list and sends the list polls by hand.
 */
import { flushSync } from 'svelte'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { nextTask } from '#lib/functions/vitest/eventLoop.ts'
import type {
  PipelineStatus,
  PipelineThumb,
  StagedProgramStatus
} from '#lib/services/pipelineManager.ts'

const api = vi.hoisted(() => ({
  postPipelineStartStaged: vi.fn(async (..._args: unknown[]) => {})
}))
const action = vi.hoisted(() => ({
  postPipelineAction: vi.fn(async (..._args: unknown[]) => {})
}))
const toasts = vi.hoisted(() => [] as string[])
const feldera = vi.hoisted(() => ({ edition: 'Open source' }))
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({ usePipelineManager: () => api }))
vi.mock('#lib/compositions/usePipelineManager.svelte', () => ({ usePipelineManager: () => api }))
vi.mock('#lib/compositions/usePipelineAction.svelte.ts', () => ({
  getPipelineAction: () => action
}))
vi.mock('#lib/compositions/useToastNotification.ts', () => ({
  useToast: () => ({
    toastError: (scope: string) => (e: Error) => toasts.push(`${scope}: ${e.message}`)
  })
}))
vi.mock('$app/state', () => ({ page: { data: { feldera } } }))

// Imported AFTER vi.mock so the mocks take effect.
import { usePipelineList, useUpdatePipelineList } from './usePipelineList.svelte'
import {
  STOP_TIMEOUT_MS,
  useStagedProgramRestart,
  useStagedProgramRestartWatcher
} from './useStagedProgramRestart.svelte'

const staged = (status: StagedProgramStatus['status'], version = 2): StagedProgramStatus => ({
  version,
  status,
  statusSince: '2026-12-11T13:13:02Z',
  platformVersion: '0.396.0'
})

const pipeline = (status: PipelineStatus, stagedProgramStatus?: StagedProgramStatus) =>
  ({ id: 'id-p', name: 'p', status, stagedProgramStatus }) as PipelineThumb

const list = useUpdatePipelineList()
/** A pipeline list poll that returns `pipelines`. */
const poll = (...pipelines: PipelineThumb[]) => {
  list.updatePipelines(() => pipelines)
  flushSync()
}
const listed = () => usePipelineList().pipelines?.find((p) => p.id === 'id-p')

const restarts = useStagedProgramRestart()
const entry = () => restarts.get('id-p')
// The options of a restart that the user approved in the review
const reviewed = { isReviewed: true }
/** Waits for pending promises, then for the effects they cause. */
const settle = async () => {
  await nextTask()
  flushSync()
}

let unmountWatcher: () => void
const mountWatcher = () => {
  unmountWatcher = $effect.root(() => useStagedProgramRestartWatcher())
  flushSync()
}

beforeEach(() => {
  feldera.edition = 'Open source'
  toasts.length = 0
  api.postPipelineStartStaged.mockReset().mockResolvedValue(undefined)
  action.postPipelineAction.mockReset().mockResolvedValue(undefined)
})

afterEach(() => {
  restarts.cancel('id-p')
  unmountWatcher?.()
  poll()
})

describe('useStagedProgramRestart: restart', () => {
  it('kills a running pipeline, waits until it is stopped, then starts the staged program', async () => {
    mountWatcher()
    poll(pipeline('Running', staged('Success')))
    const done = restarts.restart(pipeline('Running', staged('Success')), 2, reviewed)
    expect(entry()).toEqual({ phase: 'restarting', version: 2, isStart: false, isStarted: false })
    await settle()
    expect(action.postPipelineAction).toHaveBeenCalledWith('p', 'kill')

    // A poll sent before the kill still shows the pipeline running, so the restart waits
    poll(pipeline('Running', staged('Success')))
    poll(pipeline('Stopping', staged('Success')))
    await settle()
    expect(api.postPipelineStartStaged).not.toHaveBeenCalled()
    expect(toasts).toEqual([])

    poll(pipeline('Stopped', staged('Success')))
    await done
    expect(api.postPipelineStartStaged).toHaveBeenCalledExactlyOnceWith('p', 2, 'running', 'allow')
    expect(entry()).toEqual({ phase: 'restarting', version: 2, isStart: false, isStarted: true })
    // The list shows the start before the next poll
    expect(listed()).toMatchObject({ status: 'Preparing', stagedProgramStatus: undefined })
  })

  it('stops with a checkpoint in the enterprise edition', async () => {
    feldera.edition = 'Enterprise'
    mountWatcher()
    poll(pipeline('Running', staged('Success')))
    void restarts.restart(pipeline('Running', staged('Success')), 2, reviewed)
    await settle()
    expect(action.postPipelineAction).toHaveBeenCalledWith('p', 'stop')
  })

  it('starts a stopped pipeline without stopping it', async () => {
    mountWatcher()
    poll(pipeline('Stopped', staged('Success')))
    await restarts.restart(pipeline('Stopped', staged('Success')), 2, reviewed)
    expect(action.postPipelineAction).not.toHaveBeenCalled()
    expect(api.postPipelineStartStaged).toHaveBeenCalledExactlyOnceWith('p', 2, 'running', 'allow')
  })

  it.each([
    ['Running', 'running'],
    ['Paused', 'paused'],
    ['Pausing', 'paused'],
    ['Standby', 'standby'],
    ['Unavailable', 'running']
  ] as const)('a %s pipeline starts %s again', async (status, initial) => {
    mountWatcher()
    poll(pipeline(status, staged('Success')))
    const done = restarts.restart(pipeline(status, staged('Success')), 2, reviewed)
    await settle()
    poll(pipeline('Stopped', staged('Success')))
    await done
    expect(api.postPipelineStartStaged).toHaveBeenCalledWith('p', 2, initial, 'allow')
  })

  it('a restart that the user did not review waits for the approval', async () => {
    mountWatcher()
    poll(pipeline('Running', staged('Success')))
    const done = restarts.restart(pipeline('Running', staged('Success')), 2, { isReviewed: false })
    await settle()
    poll(pipeline('Stopped', staged('Success')))
    await done
    expect(api.postPipelineStartStaged).toHaveBeenCalledExactlyOnceWith(
      'p',
      2,
      'running',
      'await_approval'
    )
  })

  it('ends after the pipeline initializes with the staged program, not on an older poll', async () => {
    mountWatcher()
    poll(pipeline('Stopped', staged('Success')))
    await restarts.restart(pipeline('Stopped', staged('Success')), 2, reviewed)

    // A poll sent before the start still shows the staged program
    poll(pipeline('Stopped', staged('Success')))
    expect(entry()?.phase).toBe('restarting')
    for (const status of ['Preparing', 'Provisioning', 'Initializing'] as const) {
      poll(pipeline(status))
      expect(entry()?.phase, status).toBe('restarting')
    }
    poll(pipeline('Running'))
    expect(entry()).toBeUndefined()
  })

  it('reports a failed start and ends the restart', async () => {
    api.postPipelineStartStaged.mockRejectedValue(new Error('StagedProgramNotReady'))
    mountWatcher()
    poll(pipeline('Stopped', staged('Success')))
    await restarts.restart(pipeline('Stopped', staged('Success')), 2, reviewed)
    expect(entry()).toBeUndefined()
    expect(toasts).toEqual(['Restarting the pipeline with the changes: StagedProgramNotReady'])
    expect(listed()?.status).toBe('Stopped')
  })

  it('reports a failed stop and does not start', async () => {
    action.postPipelineAction.mockRejectedValue(new Error('Unable to kill'))
    mountWatcher()
    poll(pipeline('Running', staged('Success')))
    await restarts.restart(pipeline('Running', staged('Success')), 2, reviewed)
    expect(entry()).toBeUndefined()
    expect(toasts).toEqual(['Restarting the pipeline with the changes: Unable to kill'])
    expect(api.postPipelineStartStaged).not.toHaveBeenCalled()
  })

  it('ends a restart whose stop hangs, and reports it', async () => {
    vi.useFakeTimers()
    try {
      mountWatcher()
      poll(pipeline('Running', staged('Success')))
      const done = restarts.restart(pipeline('Running', staged('Success')), 2, reviewed)
      await vi.advanceTimersByTimeAsync(0)
      poll(pipeline('Stopping', staged('Success')))
      await vi.advanceTimersByTimeAsync(STOP_TIMEOUT_MS - 1)
      expect(entry()?.phase).toBe('restarting')

      await vi.advanceTimersByTimeAsync(1)
      await done
      expect(entry()).toBeUndefined()
      expect(api.postPipelineStartStaged).not.toHaveBeenCalled()
      expect(toasts).toEqual([
        'Restarting the pipeline with the changes: The pipeline did not stop in 10 minutes'
      ])
    } finally {
      vi.useRealTimers()
    }
  })

  it('does not start a pipeline that was deleted while it stopped', async () => {
    mountWatcher()
    poll(pipeline('Running', staged('Success')))
    const done = restarts.restart(pipeline('Running', staged('Success')), 2, reviewed)
    await settle()
    poll()
    await done
    expect(api.postPipelineStartStaged).not.toHaveBeenCalled()
    expect(entry()).toBeUndefined()
    expect(toasts).toEqual(['Restarting the pipeline with the changes: The pipeline was deleted'])
  })
})

describe('useStagedProgramRestart: scheduled restart', () => {
  it('waits while the staged program compiles, then restarts', async () => {
    mountWatcher()
    poll(pipeline('Running', staged('Pending')))
    restarts.schedule(pipeline('Running'), 2, reviewed)
    for (const status of ['Pending', 'CompilingSql', 'SqlCompiled', 'CompilingRust'] as const) {
      poll(pipeline('Running', staged(status)))
      expect(entry(), status).toEqual({
        phase: 'scheduled',
        version: 2,
        isStart: false,
        options: reviewed
      })
    }
    expect(action.postPipelineAction).not.toHaveBeenCalled()

    poll(pipeline('Running', staged('Success')))
    expect(entry()).toMatchObject({ phase: 'restarting', version: 2 })
    await settle()
    expect(action.postPipelineAction).toHaveBeenCalledExactlyOnceWith('p', 'kill')
    poll(pipeline('Stopped', staged('Success')))
    await settle()
    expect(api.postPipelineStartStaged).toHaveBeenCalledExactlyOnceWith('p', 2, 'running', 'allow')
  })

  it('starts a stopped pipeline when the staged program compiles', async () => {
    mountWatcher()
    poll(pipeline('Stopped', staged('CompilingRust')))
    restarts.schedule(pipeline('Stopped'), 2, reviewed)
    poll(pipeline('Stopped', staged('Success')))
    await settle()
    expect(action.postPipelineAction).not.toHaveBeenCalled()
    expect(api.postPipelineStartStaged).toHaveBeenCalledExactlyOnceWith('p', 2, 'running', 'allow')
  })

  it('stays a restart when the pipeline stops before the staged program compiles', async () => {
    mountWatcher()
    poll(pipeline('Running', staged('CompilingRust')))
    restarts.schedule(pipeline('Running'), 2, reviewed)
    // Another client stops the pipeline
    poll(pipeline('Stopped', staged('CompilingRust')))
    poll(pipeline('Stopped', staged('Success')))
    // The banner shows "Restarting", as the user asked for a restart
    expect(entry()).toEqual({ phase: 'restarting', version: 2, isStart: false, isStarted: false })
    await settle()
    expect(action.postPipelineAction).not.toHaveBeenCalled()
    expect(api.postPipelineStartStaged).toHaveBeenCalledExactlyOnceWith('p', 2, 'running', 'allow')
  })

  it('a start from the toolbar keeps its initial state and waits for the approval', async () => {
    mountWatcher()
    poll(pipeline('Stopped', staged('CompilingRust')))
    restarts.schedule(pipeline('Stopped'), 2, { initial: 'paused', isReviewed: false })
    expect(entry()).toMatchObject({ phase: 'scheduled', isStart: true })
    poll(pipeline('Stopped', staged('Success')))
    expect(entry()).toMatchObject({ phase: 'restarting', isStart: true })
    await settle()
    expect(api.postPipelineStartStaged).toHaveBeenCalledExactlyOnceWith(
      'p',
      2,
      'paused',
      'await_approval'
    )
  })

  it.each(['SqlError', 'RustError', 'SystemError'] as const)('is cancelled by a %s', (status) => {
    mountWatcher()
    poll(pipeline('Running', staged('CompilingSql')))
    restarts.schedule(pipeline('Running'), 2, reviewed)
    poll(pipeline('Running', staged(status)))
    expect(entry()).toBeUndefined()
    expect(action.postPipelineAction).not.toHaveBeenCalled()
  })

  it('is cancelled by a new edit, even one that compiles', () => {
    mountWatcher()
    poll(pipeline('Running', staged('CompilingSql')))
    restarts.schedule(pipeline('Running'), 2, reviewed)
    poll(pipeline('Running', staged('Success', 3)))
    expect(entry()).toBeUndefined()
    expect(action.postPipelineAction).not.toHaveBeenCalled()
  })

  it('is cancelled by a discard and by the deletion of the pipeline', () => {
    mountWatcher()
    poll(pipeline('Running', staged('CompilingSql')))
    restarts.schedule(pipeline('Running'), 2, reviewed)
    poll(pipeline('Running'))
    expect(entry()).toBeUndefined()

    poll(pipeline('Running', staged('CompilingSql')))
    restarts.schedule(pipeline('Running'), 2, reviewed)
    poll()
    expect(entry()).toBeUndefined()
  })

  it('is cancelled by the user', () => {
    mountWatcher()
    poll(pipeline('Running', staged('CompilingSql')))
    restarts.schedule(pipeline('Running'), 2, reviewed)
    restarts.cancel('id-p')
    poll(pipeline('Running', staged('Success')))
    expect(entry()).toBeUndefined()
    expect(action.postPipelineAction).not.toHaveBeenCalled()
  })
})
