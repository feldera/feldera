/**
 * The banner over the code editor while the code differs from the code that runs:
 * its text, its diff toggle and the buttons that discard or apply the changes.
 */
import { describe, expect, it, vi } from 'vitest'
import { page, userEvent } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { StagedProgramBannerState } from '#lib/functions/pipelines/stagedProgram.ts'
import StagedProgramBanner from './StagedProgramBanner.svelte'

const compiled: StagedProgramBannerState = {
  isRestarting: false,
  title: 'Code changed',
  message: 'Restart to apply your changes',
  apply: { action: 'restart', label: 'Restart', isDisabled: false }
}
const compiling: StagedProgramBannerState = {
  isRestarting: false,
  isCompiling: true,
  title: 'Code changed',
  message: 'Compiling your changes',
  apply: { action: 'schedule', label: 'Restart', isDisabled: false }
}
const restarting: StagedProgramBannerState = {
  isRestarting: true,
  title: 'Restarting',
  message: 'Applying your changes'
}

const renderBanner = (props: Partial<Parameters<typeof StagedProgramBanner>[1]> = {}) => {
  const onDiscard = vi.fn()
  const onApply = vi.fn()
  const result = render(StagedProgramBanner, {
    state: compiled,
    canDiff: true,
    diffSubject: 'code',
    canApply: true,
    onDiscard,
    onApply,
    ...props
  })
  return { ...result, onDiscard, onApply }
}

const diffButton = () => page.getByTestId('btn-staged-program-diff')
const discardButton = () => page.getByTestId('btn-staged-program-discard')
const applyButton = () => page.getByTestId('btn-staged-program-apply')

/** Hovers the wrapper of a button, which shows the tooltip also when the button is disabled. */
const tooltipOf = async (button: ReturnType<typeof page.getByTestId>) => {
  await userEvent.hover(button.element().parentElement!)
  const tooltip = page.getByRole('tooltip')
  await expect.element(tooltip).toBeVisible()
  return tooltip
}

describe('StagedProgramBanner.svelte', () => {
  it('shows the title and the message of the state', async () => {
    renderBanner()
    await expect
      .element(page.getByTestId('box-staged-program-banner'))
      .toHaveTextContent('Code changed · Restart to apply your changes')
  })

  it('applies and discards through the callbacks', async () => {
    const { onDiscard, onApply } = renderBanner()
    await applyButton().click()
    expect(onApply).toHaveBeenCalledOnce()
    await discardButton().click()
    expect(onDiscard).toHaveBeenCalledOnce()
  })

  it('toggles the diff and names the change in its tooltip', async () => {
    renderBanner()
    await expect.element(diffButton()).toHaveAttribute('aria-pressed', 'false')
    await expect.element(await tooltipOf(diffButton())).toHaveTextContent('View pipeline code diff')

    await diffButton().click()
    await expect.element(diffButton()).toHaveAttribute('aria-pressed', 'true')
    await expect.element(diffButton()).toHaveAccessibleName('Hide pipeline code diff')
    await diffButton().click()
    await expect.element(diffButton()).toHaveAttribute('aria-pressed', 'false')
  })

  it('names the SQL when only the SQL has a diff', async () => {
    renderBanner({ diffSubject: 'SQL' })
    await expect.element(await tooltipOf(diffButton())).toHaveTextContent('View pipeline SQL diff')
  })

  it('disables the diff of a file without a running version, and says why', async () => {
    renderBanner({ canDiff: false })
    await expect.element(diffButton()).toBeDisabled()
    await expect
      .element(await tooltipOf(diffButton()))
      .toHaveTextContent('Diff for this file is not available')
  })

  it('keeps the diff button square, at the height of the Discard button', async () => {
    renderBanner()
    const diff = diffButton().element().getBoundingClientRect()
    const discard = discardButton().element().getBoundingClientRect()
    expect({ width: diff.width, height: diff.height }).toEqual({
      width: discard.height,
      height: discard.height
    })
  })

  it('says that Restart waits for the compilation, also while Restart is disabled', async () => {
    for (const isDisabled of [false, true]) {
      const { unmount } = renderBanner({
        state: { ...compiling, apply: { ...compiling.apply!, isDisabled } }
      })
      await expect.element(applyButton()).toHaveTextContent('Restart')
      await expect.element(applyButton()).toHaveProperty('disabled', isDisabled)
      await expect
        .element(await tooltipOf(applyButton()))
        .toHaveTextContent('Restarts when your changes compile')
      unmount()
    }
  })

  it('has no tooltip on Restart', async () => {
    renderBanner()
    await userEvent.hover(applyButton().element().parentElement!)
    // Waits until a tooltip can open, because a check for an absent element passes at once
    await new Promise((resolve) => setTimeout(resolve, 500))
    expect(document.querySelector('[role="tooltip"]')).toBeNull()
  })

  it('disables Discard and the apply button without the permission', async () => {
    renderBanner({ canApply: false })
    await expect.element(discardButton()).toBeDisabled()
    await expect.element(applyButton()).toBeDisabled()
    await expect.element(diffButton()).toBeEnabled()
  })

  it('swaps the pen for a spinner while compiling, without moving the message', async () => {
    const messageLeft = () => page.getByText('Code changed').element().getBoundingClientRect().left
    const { unmount } = renderBanner({ state: compiled })
    await expect.element(page.getByTestId('box-staged-program-spinner')).not.toBeInTheDocument()
    const left = messageLeft()
    unmount()
    renderBanner({ state: compiling })
    await expect.element(page.getByTestId('box-staged-program-spinner')).toBeVisible()
    expect(messageLeft()).toBe(left)
  })

  it('during the restart shows a spinner, and has no Discard and no apply button', async () => {
    renderBanner({ state: restarting })
    await expect.element(page.getByTestId('box-staged-program-spinner')).toBeVisible()
    await expect
      .element(page.getByTestId('box-staged-program-banner'))
      .toHaveTextContent('Restarting · Applying your changes')
    await expect.element(discardButton()).not.toBeInTheDocument()
    await expect.element(applyButton()).not.toBeInTheDocument()
  })
})
