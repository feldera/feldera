import { describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { GlobalDialogContent } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'
import GenericDialog from './GenericDialog.svelte'

function makeContent(overrides?: Partial<GlobalDialogContent>): GlobalDialogContent {
  return {
    title: 'Test Dialog',
    ...overrides
  }
}

async function renderDialog(
  content: GlobalDialogContent,
  opts?: { danger?: boolean; disabled?: boolean; noclose?: boolean }
) {
  return render(GenericDialog, { content, ...opts })
}

const clickButton = (locator: ReturnType<typeof page.getByTestId>) => {
  ;(locator.element() as HTMLButtonElement).click()
}

describe('GenericDialog.svelte', () => {
  describe('A. Basic rendering', () => {
    it('renders title', async () => {
      await renderDialog(makeContent({ title: 'My Title' }))
      await expect.element(page.getByTestId('box-dialog-title')).toHaveTextContent('My Title')
    })

    it('renders description when provided', async () => {
      await renderDialog(makeContent({ description: 'Some description text' }))
      await expect
        .element(page.getByTestId('box-dialog-description'))
        .toHaveTextContent('Some description text')
    })

    it('does not render description when omitted', async () => {
      await renderDialog(makeContent())
      await expect.element(page.getByTestId('box-dialog-description')).not.toBeInTheDocument()
    })

    it('renders scrollable content when provided', async () => {
      await renderDialog(makeContent({ scrollableContent: 'Scrollable text here' }))
      await expect
        .element(page.getByTestId('box-dialog-scrollable-content'))
        .toHaveTextContent('Scrollable text here')
    })

    it('does not render scrollable content when omitted', async () => {
      await renderDialog(makeContent())
      await expect
        .element(page.getByTestId('box-dialog-scrollable-content'))
        .not.toBeInTheDocument()
    })
  })

  describe('B. Action buttons', () => {
    it('renders success and cancel buttons when onSuccess is provided', async () => {
      await renderDialog(
        makeContent({
          onSuccess: {
            name: 'Confirm',
            callback: vi.fn(),
            'data-testid': 'btn-dialog-success'
          }
        })
      )
      await expect.element(page.getByTestId('btn-dialog-success')).toHaveTextContent('Confirm')
      await expect.element(page.getByTestId('btn-dialog-cancel')).toHaveTextContent('Cancel')
    })

    it('does not render action buttons when onSuccess is omitted', async () => {
      await renderDialog(makeContent())
      await expect.element(page.getByTestId('box-dialog-actions')).not.toBeInTheDocument()
    })

    it('calls onSuccess callback when confirm button is clicked', async () => {
      const onSuccess = vi.fn()
      await renderDialog(
        makeContent({
          onSuccess: { name: 'Confirm', callback: onSuccess, 'data-testid': 'btn-dialog-success' }
        })
      )
      clickButton(page.getByTestId('btn-dialog-success'))
      expect(onSuccess).toHaveBeenCalledOnce()
    })

    it('uses custom cancel button label from onCancel.name', async () => {
      await renderDialog(
        makeContent({
          onSuccess: { name: 'OK', callback: vi.fn() },
          onCancel: { name: 'Go Back' }
        })
      )
      await expect.element(page.getByTestId('btn-dialog-cancel')).toHaveTextContent('Go Back')
    })

    it('renders data-testid on success button when provided', async () => {
      await renderDialog(
        makeContent({
          onSuccess: {
            name: 'Apply',
            callback: vi.fn(),
            'data-testid': 'button-confirm-apply'
          }
        })
      )
      await expect.element(page.getByTestId('button-confirm-apply')).toBeInTheDocument()
    })

    it('renders a dismiss button without a success button when only onCancel is set', async () => {
      // How a read-only editor dialog drops Apply: supply onCancel, omit
      // onSuccess. Reverting the `onSuccess || onCancel` footer gate drops the
      // whole footer (no dismiss button) and fails this.
      await renderDialog(makeContent({ onCancel: { name: 'Close' } }))
      await expect.element(page.getByTestId('box-dialog-actions')).toBeInTheDocument()
      await expect.element(page.getByTestId('btn-dialog-cancel')).toHaveTextContent('Close')
      await expect.element(page.getByTestId('btn-dialog-success')).not.toBeInTheDocument()
    })
  })

  describe('C. Close button and noclose', () => {
    it('renders close X button by default', async () => {
      await renderDialog(makeContent())
      await expect.element(page.getByLabelText('Close dialog')).toBeInTheDocument()
    })

    it('hides close X button when noclose is set', async () => {
      await renderDialog(makeContent(), { noclose: true })
      await expect.element(page.getByLabelText('Close dialog')).not.toBeInTheDocument()
    })
  })

  describe('D. Disabled state', () => {
    it('disables success button when disabled prop is set', async () => {
      await renderDialog(
        makeContent({
          onSuccess: { name: 'Apply', callback: vi.fn(), 'data-testid': 'btn-dialog-success' }
        }),
        { disabled: true }
      )
      await expect.element(page.getByTestId('btn-dialog-success')).toBeDisabled()
    })

    it('success button is enabled by default', async () => {
      await renderDialog(
        makeContent({
          onSuccess: { name: 'Apply', callback: vi.fn(), 'data-testid': 'btn-dialog-success' }
        })
      )
      await expect.element(page.getByTestId('btn-dialog-success')).not.toBeDisabled()
    })
  })

  describe('E. Cancel callback', () => {
    it('calls onCancel callback when cancel button is clicked', async () => {
      const onCancel = vi.fn()
      await renderDialog(
        makeContent({
          onSuccess: { name: 'OK', callback: vi.fn() },
          onCancel: { name: 'Back', callback: onCancel }
        })
      )
      clickButton(page.getByTestId('btn-dialog-cancel'))
      expect(onCancel).toHaveBeenCalledOnce()
    })

    it('calls onCancel callback when close X is clicked', async () => {
      const onCancel = vi.fn()
      await renderDialog(
        makeContent({
          onCancel: { callback: onCancel }
        })
      )
      ;(page.getByLabelText('Close dialog').element() as HTMLButtonElement).click()
      expect(onCancel).toHaveBeenCalledOnce()
    })
  })

  describe('F. Action in progress', () => {
    const inProgressContent = (inProgress: boolean, callback = vi.fn()) =>
      makeContent({
        onSuccess: { name: 'Save', callback, inProgress, 'data-testid': 'btn-dialog-success' }
      })
    const successButton = () => page.getByTestId('btn-dialog-success')
    const hasSpinner = () => !!successButton().element().querySelector('svg')

    it('ignores clicks while the action is in progress', async () => {
      const callback = vi.fn()
      await renderDialog(inProgressContent(true, callback))
      await expect.element(successButton()).toHaveAttribute('aria-disabled', 'true')
      clickButton(successButton())
      expect(callback).not.toHaveBeenCalled()
    })

    it('shows the spinner only after 500 ms in progress', async () => {
      await renderDialog(inProgressContent(true))
      await new Promise((resolve) => setTimeout(resolve, 300))
      expect(hasSpinner()).toBe(false)
      await expect.poll(hasSpinner, { timeout: 1000 }).toBe(true)
    })

    it('never shows the spinner for an action that ends within 500 ms', async () => {
      const dialog = await renderDialog(inProgressContent(true))
      let hadSpinner = false
      const observer = new MutationObserver(() => (hadSpinner ||= hasSpinner()))
      observer.observe(successButton().element(), { childList: true, subtree: true })
      await new Promise((resolve) => setTimeout(resolve, 200))
      await dialog.rerender({ content: inProgressContent(false) })
      // Wait past the 500 ms delay, so a timer that was not cleared would show the spinner.
      await new Promise((resolve) => setTimeout(resolve, 600))
      observer.disconnect()
      expect(hadSpinner).toBe(false)
      await expect.element(successButton()).toHaveAttribute('aria-disabled', 'false')
    })

    it('removes the spinner when the action ends', async () => {
      const dialog = await renderDialog(inProgressContent(true))
      await expect.poll(hasSpinner, { timeout: 1000 }).toBe(true)
      await dialog.rerender({ content: inProgressContent(false) })
      await expect.poll(hasSpinner, { timeout: 1000 }).toBe(false)
    })
  })
})
