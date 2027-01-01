import { describe, expect, it, vi } from 'vitest'
import { page, userEvent } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import { nextFrames } from '#lib/functions/vitest/eventLoop.ts'
import { permissionsOf } from '#lib/services/rbac.ts'
// The app loads the icon CSS in `+layout.svelte`. Without it, the info icon has no size to hover.
import 'feldera-theme/fd.css'

vi.mock('$app/state', () => ({
  page: {
    data: {
      feldera: {
        role: 'write',
        permissions: permissionsOf('write'),
        unstableFeatures: [],
        version: '1.2.3'
      }
    }
  }
}))
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => ({ postUpdateRuntime: vi.fn() })
}))
vi.mock('#lib/compositions/pipelines/usePipelineList.svelte.ts', () => ({
  usePipelineList: () => ({ pipelines: [] }),
  useUpdatePipelineList: () => ({ updatePipeline: vi.fn(), discardPendingListRefresh: vi.fn() })
}))

import PipelineVersion from './PipelineVersion.svelte'

describe('PipelineVersion.svelte', () => {
  it('keeps the open update popover next to the version when the update removes the icon', async () => {
    const props = {
      pipelineName: 'p1',
      runtimeVersion: '1.0.0',
      baseRuntimeVersion: '1.2.3',
      configuredRuntimeVersion: null
    }
    const { container, rerender } = render(PipelineVersion, props)
    container.style.cssText = 'display: flex; gap: 8px; margin: 300px 0 0 300px'
    await userEvent.hover(page.elementLocator(container.querySelector('.fd-info')!))
    const button = page.getByRole('button', { name: 'Update' })
    await expect.element(button).toBeVisible()
    const popover = button.element().closest<HTMLElement>('[popover]')!

    // In the app, a click on Update sets the new runtime version, which removes the info icon next
    // to the popover. The click also shows the spinner, so the popover repositions to fit its new size.
    // The click and the new version arrive in the same update, as they do in the app.
    ;(button.element() as HTMLButtonElement).click()
    await rerender({ ...props, runtimeVersion: '1.2.3' })
    await expect.element(button.element().querySelector('svg')!).toBeVisible()
    // The popover observes its size and its anchor, and repositions in the frames after a change.
    await nextFrames(4)

    expect(popover.getBoundingClientRect().top).toBeGreaterThan(300)
  })
})
