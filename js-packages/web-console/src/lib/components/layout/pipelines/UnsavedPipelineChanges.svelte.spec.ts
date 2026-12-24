/**
 * The unsaved changes dialog stops a page change while the code has unsaved changes.
 * The navigation after a rename goes to the same pipeline, so it must not show the dialog.
 */
import { afterEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'
import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'

const nav = vi.hoisted(() => ({
  guard: undefined as undefined | ((navigation: unknown) => void),
  cancel: vi.fn()
}))

// `goto` runs the registered guard, as SvelteKit does before a page change
vi.mock('$app/navigation', () => ({
  beforeNavigate: (guard: (navigation: unknown) => void) => {
    nav.guard = guard
  },
  goto: vi.fn(async (url: string) => {
    nav.guard?.({
      type: 'goto',
      shallow: false,
      from: { url: new URL('/pipelines/before/', window.location.origin) },
      to: { url: new URL(url, window.location.origin) },
      cancel: nav.cancel
    })
  })
}))

import { goto } from '$app/navigation'
import UnsavedPipelineChanges, { gotoWithoutUnsavedGuard } from './UnsavedPipelineChanges.svelte'

const globalDialog = useGlobalDialog()

describe('UnsavedPipelineChanges', () => {
  afterEach(() => {
    globalDialog.dialog = null
    nav.guard = undefined
    vi.clearAllMocks()
  })

  it('shows the dialog for a page change with unsaved changes', async () => {
    render(UnsavedPipelineChanges, { unsavedChanges: true })
    await goto('/pipelines/other/')
    expect(nav.cancel).toHaveBeenCalled()
    expect(globalDialog.dialog).not.toBeNull()
  })

  it('does not show the dialog when the lineage opens, but does for other parameters', async () => {
    render(UnsavedPipelineChanges, { unsavedChanges: true })
    await goto('/pipelines/before/?view=lineage&at=orders')
    expect(nav.cancel).not.toHaveBeenCalled()
    await goto('/pipelines/before/?other=1')
    expect(nav.cancel).toHaveBeenCalled()
  })

  it('does not show the dialog for the navigation after a rename', async () => {
    render(UnsavedPipelineChanges, { unsavedChanges: true })
    await gotoWithoutUnsavedGuard('/pipelines/after/')
    expect(nav.cancel).not.toHaveBeenCalled()
    expect(globalDialog.dialog).toBeNull()

    // The skip applies to one navigation only
    await goto('/pipelines/other/')
    expect(nav.cancel).toHaveBeenCalled()
  })
})
