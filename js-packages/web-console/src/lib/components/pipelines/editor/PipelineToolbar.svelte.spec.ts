/**
 * The toolbar of the pipeline page stays on one row at every width and in every pipeline status,
 * and moves the parts that have no room into menus.
 */
import { tick } from 'svelte'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'
import type { ExtendedPipeline, PipelineStatus } from '#lib/services/pipelineManager.ts'

vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => ({})
}))
vi.mock('$app/navigation', () => ({ goto: vi.fn() }))
vi.mock('$app/state', async () => {
  const { permissionsOf, roleOf } = await import('#lib/services/rbac.ts')
  const role = roleOf('write')
  const feldera = {
    version: 'test-runtime',
    unstableFeatures: [],
    edition: 'Enterprise',
    role,
    permissions: permissionsOf(role),
    config: { allow_rust_udfs: true }
  }
  return { page: { data: { feldera }, url: new URL('http://localhost/') } }
})

import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'
import PipelineToolbarFixture from './PipelineToolbarFixture.svelte'

const statuses: PipelineStatus[] = [
  'Stopped',
  'Preparing',
  'Provisioning',
  'Initializing',
  'Pausing',
  'Resuming',
  'Unavailable',
  'Running',
  'ConcurrentBootstrapping',
  'Paused',
  'Suspending',
  'Suspended',
  'Standby',
  'Bootstrapping',
  'Replaying',
  'Synchronizing',
  'AwaitingApproval',
  'Stopping',
  { CompilingRust: { cause: 'start' } },
  { CompilingSql: { cause: 'compile' } },
  'SqlError'
]
const storageStatuses = ['Cleared', 'InUse', 'Clearing'] as const
// Both sides of each limit in `toolbarLayout`, and a very narrow panel.
const widths = [400, 519, 520, 759, 760, 959, 960, 1079, 1080, 1400]

const pipelineOf = (
  status: PipelineStatus,
  storageStatus: (typeof storageStatuses)[number] = 'Cleared'
) =>
  ({
    id: 'id-p',
    name: 'p',
    status,
    storageStatus,
    programConfig: {},
    runtimeConfig: {}
  }) as unknown as ExtendedPipeline

const byTestId = (id: string) => [
  ...document.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)
]
const buttonOf = (label: string) => document.querySelector<HTMLElement>(`[aria-label="${label}"]`)
const byText = (text: string) =>
  [...document.querySelectorAll('button')].find((button) => button.textContent?.trim() === text)
const isVisible = (element: Element | null | undefined) =>
  !!element && element.getBoundingClientRect().width > 0
const click = async (element: HTMLElement) => {
  element.click()
  await tick()
}

/** The problems of the toolbar: parts outside it, or parts that cover each other. */
const problems = () => {
  const bar = byTestId('box-toolbar')[0].getBoundingClientRect()
  const boxes = [...byTestId('box-toolbar')[0].querySelectorAll('button, label')]
    .map((element) => element.getBoundingClientRect())
    .filter((box) => box.width > 0)
  return boxes.flatMap((box, i) => [
    ...(box.right > bar.right || box.bottom > bar.bottom + 1 ? ['outside'] : []),
    ...(i > 0 && box.left < boxes[i - 1].right - 1 ? ['overlap'] : [])
  ])
}

describe('The toolbar of the pipeline page', () => {
  afterEach(() => {
    document.body.replaceChildren()
    useGlobalDialog().dialog = null
  })

  it('has room for its parts at each width, in each status', async () => {
    await document.fonts.ready
    const found: string[] = []
    const { rerender } = await render(PipelineToolbarFixture, {
      width: 1400,
      pipeline: pipelineOf('Stopped')
    })
    for (const width of widths) {
      for (const status of statuses) {
        for (const storage of storageStatuses) {
          await rerender({ width, pipeline: pipelineOf(status, storage), unsavedChanges: true })
          for (const problem of new Set(problems())) {
            found.push(`${problem} at ${width}, ${JSON.stringify(status)}, ${storage}`)
          }
        }
      }
    }
    expect(found).toEqual([])
  })

  it('lists the files in a menu without room for tabs, and shows unsaved files on it', async () => {
    const onfile = vi.fn()
    const props = { pipeline: pipelineOf('Stopped'), unsavedChanges: true, onfile }
    const { rerender } = await render(PipelineToolbarFixture, { width: 1200, ...props })
    expect(byTestId('btn-file-tab')).toHaveLength(4)
    await rerender({ width: 700, ...props })
    expect(byTestId('btn-file-tab')).toHaveLength(0)
    const menu = byTestId('btn-file-menu')[0]
    expect(menu.querySelector('[title="Unsaved changes"]')).not.toBeNull()
    await click(menu)
    await click(byTestId('btn-file-tab')[2])
    expect(onfile).toHaveBeenCalledExactlyOnceWith('udf.rs')
  })

  it('shows Save in a narrow toolbar only with unsaved changes', async () => {
    const props = { width: 600, pipeline: pipelineOf('Stopped') }
    const { rerender } = await render(PipelineToolbarFixture, props)
    expect(isVisible(buttonOf('Save'))).toBe(false)
    await rerender({ ...props, unsavedChanges: true })
    expect(isVisible(buttonOf('Save'))).toBe(true)
  })

  it('opens the settings and clears the storage from the "..." menu in a narrow toolbar', async () => {
    await render(PipelineToolbarFixture, { width: 600, pipeline: pipelineOf('Stopped', 'InUse') })
    expect(buttonOf('Pipeline actions')).toBeNull()
    for (const item of ['Settings', 'Clear storage']) {
      useGlobalDialog().dialog = null
      await click(buttonOf('Pipeline options')!)
      await click(byText(item)!)
      expect(useGlobalDialog().dialog).not.toBeNull()
    }
  })

  it('does not clear the storage of a running pipeline', async () => {
    await render(PipelineToolbarFixture, { width: 600, pipeline: pipelineOf('Running', 'InUse') })
    await click(buttonOf('Pipeline options')!)
    expect(byText('Clear storage')!.disabled).toBe(true)
  })
})
