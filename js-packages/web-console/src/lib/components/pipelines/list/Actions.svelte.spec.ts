/**
 * The pipeline toolbar of a stopped pipeline with a staged program: Start starts the staged
 * program, or waits for it to compile. The "..." menu reverts the code to the code that ran last.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { StagedProgramRestart } from '#lib/compositions/pipelines/useStagedProgramRestart.svelte.ts'
import type {
  ExtendedPipeline,
  PipelineStatus,
  StagedProgramStatus
} from '#lib/services/pipelineManager.ts'

const api = vi.hoisted(() => ({
  getPipelineThumb: vi.fn(async (_name: string): Promise<unknown> => undefined)
}))
const action = vi.hoisted(() => ({
  postPipelineAction: vi.fn(async (..._args: unknown[]) => ({ waitFor: async () => false }))
}))
const stagedRestart = vi.hoisted(() => ({
  entry: undefined as unknown,
  get: vi.fn(() => stagedRestart.entry),
  restart: vi.fn(async (..._args: unknown[]) => {}),
  schedule: vi.fn((..._args: unknown[]) => {}),
  cancel: vi.fn((_id: string) => {})
}))
const toasts = vi.hoisted(() => [] as string[])
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({ usePipelineManager: () => api }))
vi.mock('#lib/compositions/usePipelineAction.svelte.ts', () => ({
  getPipelineAction: () => action
}))
vi.mock('#lib/compositions/pipelines/useStagedProgramRestart.svelte.ts', () => ({
  useStagedProgramRestart: () => stagedRestart
}))
vi.mock('#lib/compositions/useToastNotification.ts', () => ({
  useToast: () => ({
    toastError: (scope: string) => (e: Error) => toasts.push(`${scope}: ${e.message}`)
  })
}))
vi.mock('$app/navigation', () => ({ goto: vi.fn() }))
vi.mock('$app/state', async () => {
  const { permissionsOf, roleOf } = await import('#lib/services/rbac.ts')
  const role = roleOf('write')
  return {
    page: {
      data: {
        feldera: {
          version: 'test-runtime',
          unstableFeatures: ['staged_program'],
          edition: 'Open source',
          role,
          permissions: permissionsOf(role),
          config: { allow_rust_udfs: true }
        }
      },
      url: new URL('http://localhost/')
    }
  }
})

// Imported AFTER vi.mock so the mocks take effect.
import ActionsFixture from '#lib/components/pipelines/editor/ActionsFixture.svelte'

const staged = (status: StagedProgramStatus['status'], version = 2): StagedProgramStatus => ({
  version,
  status,
  statusSince: '2026-12-11T13:13:02Z',
  platformVersion: '0.396.0'
})

const pipeline = (status: PipelineStatus, stagedProgramStatus?: StagedProgramStatus) =>
  ({
    id: 'id-p',
    name: 'p',
    status,
    storageStatus: 'Cleared',
    stagedProgramStatus,
    programConfig: {},
    runtimeConfig: {}
  }) as unknown as ExtendedPipeline

/** Renders the toolbar. The manager returns `latest` as the pipeline after the save. */
const renderActions = (
  current: ExtendedPipeline,
  {
    latest = current,
    ...props
  }: { latest?: ExtendedPipeline; unsavedChanges?: boolean; onRevertStaged?: () => void } = {}
) => {
  api.getPipelineThumb.mockResolvedValue(latest)
  return render(ActionsFixture, { pipeline: { current }, ...props })
}

const startButton = () => page.getByRole('button', { name: 'Start', exact: true })

/** Opens the start options and picks one */
const startWith = async (label: string) => {
  await page.getByRole('button', { name: 'See start options' }).click()
  // The menu opens to the left of the toolbar, past the edge of the test frame
  const option = page.getByText(label, { exact: true })
  await expect.element(option).toBeInTheDocument()
  ;(option.element() as HTMLElement).click()
}

beforeEach(() => {
  toasts.length = 0
  stagedRestart.entry = undefined
  for (const mock of [
    api.getPipelineThumb,
    action.postPipelineAction,
    stagedRestart.restart,
    stagedRestart.schedule,
    stagedRestart.cancel
  ]) {
    mock.mockClear()
  }
})

afterEach(() => {
  document.body.innerHTML = ''
})

describe('Actions.svelte: Start of a stopped pipeline with a staged program', () => {
  it('starts the active program without a staged program', async () => {
    renderActions(pipeline('Stopped'))
    await startButton().click()
    await expect
      .poll(() => action.postPipelineAction)
      .toHaveBeenCalledWith('p', 'start', expect.anything())
    expect(stagedRestart.restart).not.toHaveBeenCalled()
    expect(stagedRestart.schedule).not.toHaveBeenCalled()
  })

  it.each([
    ['Start', 'running'],
    ['Start as Paused', 'paused'],
    ['Start in Standby', 'standby']
  ])(
    '"%s" starts a compiled staged program %s, after the approval of the changes',
    async (label, initial) => {
      const current = pipeline('Stopped', staged('Success'))
      renderActions(current)
      await (label === 'Start' ? startButton().click() : startWith(label))
      await expect
        .poll(() => stagedRestart.restart)
        .toHaveBeenCalledExactlyOnceWith(current, 2, { initial, isReviewed: false })
      expect(stagedRestart.schedule).not.toHaveBeenCalled()
      expect(action.postPipelineAction).not.toHaveBeenCalled()
    }
  )

  it('starts the active program when the save before the start discards the staged program', async () => {
    // The save restores the active program, so the manager discards the staged program
    renderActions(pipeline('Stopped', staged('Success')), { latest: pipeline('Stopped') })
    await startButton().click()
    await expect
      .poll(() => action.postPipelineAction)
      .toHaveBeenCalledWith('p', 'start', expect.anything())
    expect(stagedRestart.restart).not.toHaveBeenCalled()
    expect(stagedRestart.schedule).not.toHaveBeenCalled()
  })

  it('schedules the start of the version that the save before the start staged', async () => {
    // The open pipeline shows version 2, which compiled, but the save staged version 3
    const latest = pipeline('Stopped', staged('Pending', 3))
    renderActions(pipeline('Stopped', staged('Success', 2)), { latest })
    await startButton().click()
    await expect
      .poll(() => stagedRestart.schedule)
      .toHaveBeenCalledExactlyOnceWith(latest, 3, { initial: 'running', isReviewed: false })
    expect(stagedRestart.restart).not.toHaveBeenCalled()
    expect(action.postPipelineAction).not.toHaveBeenCalled()
  })

  it.each(['SqlError', 'RustError', 'SystemError'] as const)(
    'disables Start for a %s staged program',
    async (status) => {
      renderActions(pipeline('Stopped', staged(status)))
      await expect.element(startButton()).toHaveClass('disabled')
      await expect.element(page.getByTestId('btn-cancel-staged-start')).not.toBeInTheDocument()
    }
  )

  it('refuses a start when the saved program has errors', async () => {
    // Unsaved changes may fix the errors, so Start stays enabled until the save
    renderActions(pipeline('Stopped', staged('SqlError')), {
      unsavedChanges: true,
      latest: pipeline('Stopped', staged('SqlError', 3))
    })
    await startButton().click()
    await expect
      .poll(() => toasts)
      .toEqual(['Starting the pipeline: Resolve errors before running'])
    expect(stagedRestart.restart).not.toHaveBeenCalled()
    expect(stagedRestart.schedule).not.toHaveBeenCalled()
    expect(action.postPipelineAction).not.toHaveBeenCalled()
  })

  it('offers to cancel a scheduled start', async () => {
    stagedRestart.entry = {
      phase: 'scheduled',
      version: 2,
      isStart: true,
      options: { isReviewed: false }
    } satisfies StagedProgramRestart
    renderActions(pipeline('Stopped', staged('CompilingRust')))
    await expect.element(startButton()).toHaveClass('disabled')
    await page.getByTestId('btn-cancel-staged-start').click()
    expect(stagedRestart.cancel).toHaveBeenCalledExactlyOnceWith('id-p')
  })
})

describe('Actions.svelte: Revert to last run', () => {
  const openMenu = () => page.getByRole('button', { name: 'Pipeline options' }).click()
  const revertItem = () => page.getByTestId('btn-revert-staged-program')

  it('reverts the staged program', async () => {
    const onRevertStaged = vi.fn()
    renderActions(pipeline('Stopped', staged('Success')), { onRevertStaged })
    await openMenu()
    await revertItem().click()
    expect(onRevertStaged).toHaveBeenCalledOnce()
  })

  it('has no revert item without a staged program, or without a revert handler', async () => {
    const { unmount } = renderActions(pipeline('Stopped'), { onRevertStaged: vi.fn() })
    await openMenu()
    await expect.element(page.getByText('Duplicate')).toBeVisible()
    await expect.element(revertItem()).not.toBeInTheDocument()
    unmount()

    renderActions(pipeline('Stopped', staged('Success')))
    await openMenu()
    await expect.element(page.getByText('Duplicate')).toBeVisible()
    await expect.element(revertItem()).not.toBeInTheDocument()
  })
})
