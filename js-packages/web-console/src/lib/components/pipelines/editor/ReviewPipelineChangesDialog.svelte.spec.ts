/**
 * The review of the changes before a restart with a staged program: the line that says which
 * Feldera versions compiled the running and the new program.
 */
import { describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { PipelineDiff } from '#lib/types/pipelineManager.ts'

vi.mock('$app/state', () => ({
  page: { data: { feldera: { permissions: ['exec:pipeline'] } } }
}))

// Imported AFTER vi.mock so the mock takes effect.
import ReviewPipelineChangesDialog from './ReviewPipelineChangesDialog.svelte'

const noChanges = { added: [], removed: [], modified: [] }
const changes: PipelineDiff = {
  tables: noChanges,
  views: { added: [], removed: [], modified: ['v1'] },
  inputConnectors: noChanges,
  outputConnectors: noChanges,
  error: undefined
}

const renderReview = (versionChange?: { from: string; to: string }) =>
  render(ReviewPipelineChangesDialog, {
    changes,
    onCancel: () => {},
    onApprove: async () => {},
    description: 'The pipeline restarts with your changes.',
    versionChange
  })

const toggle = () => page.getByTestId('btn-review-version-change')

describe('ReviewPipelineChangesDialog.svelte', () => {
  it('shows the short versions, and the full ones on "Show more"', async () => {
    renderReview({
      from: '0.364.0+bc352d22e0d08f27a174a29e376ea9548fa24113',
      to: '0.396.0+enterprise.0123456789abcdef'
    })
    await expect
      .element(page.getByText('Version change: from 0.364.0 to 0.396.0'))
      .toBeInTheDocument()
    await expect.element(toggle()).toHaveTextContent('Show more')
    await expect.element(page.getByText(/^From: /)).not.toBeInTheDocument()

    await toggle().click()
    await expect
      .element(page.getByText('From: 0.364.0+bc352d22e0d08f27a174a29e376ea9548fa24113'))
      .toBeVisible()
    await expect.element(page.getByText('To: 0.396.0+enterprise.0123456789abcdef')).toBeVisible()
    await expect.element(toggle()).toHaveTextContent('Show less')

    await toggle().click()
    await expect.element(page.getByText(/^From: /)).not.toBeInTheDocument()
    await expect.element(toggle()).toHaveTextContent('Show more')
  })

  it('shortens a runtime selected by commit to its first characters', async () => {
    renderReview({ from: '0.396.0', to: 'bc352d22e0d08f27a174a29e376ea9548fa24113' })
    await expect
      .element(page.getByText('Version change: from 0.396.0 to bc352d'))
      .toBeInTheDocument()
  })

  it('has no version line when both programs have the same version', async () => {
    renderReview()
    await expect.element(page.getByText('The pipeline restarts with your changes.')).toBeVisible()
    await expect.element(page.getByText(/Version change/)).not.toBeInTheDocument()
    await expect.element(toggle()).not.toBeInTheDocument()
  })
})
