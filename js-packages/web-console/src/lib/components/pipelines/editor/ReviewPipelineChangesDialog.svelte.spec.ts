/**
 * The review of the changes before a restart with a staged program: the line that says which
 * Feldera versions compiled the running and the new program, the warning that the restart loses
 * the state, and the lists of changes.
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
import ReviewDrawerFixture from './ReviewDrawerFixture.svelte'

const noChanges = { added: [], removed: [], modified: [] }
const changes: PipelineDiff = {
  tables: noChanges,
  views: { added: [], removed: [], modified: ['v1'] },
  inputConnectors: noChanges,
  outputConnectors: noChanges,
  error: undefined
}

const renderReview = (
  versionChange?: { from: string; to: string },
  props: Partial<Parameters<typeof ReviewPipelineChangesDialog>[1]> = {}
) =>
  render(ReviewPipelineChangesDialog, {
    changes,
    onCancel: () => {},
    onApprove: async () => {},
    description: 'The pipeline restarts with your changes.',
    versionChange,
    ...props
  })

const changedTablesAndViews: PipelineDiff = {
  ...changes,
  tables: { added: ['t2'], removed: [], modified: ['t1'] },
  views: { added: ['v2', 'v3'], removed: [], modified: ['v1'] }
}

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

  it('puts the state loss first, and lists what changed', async () => {
    const { container } = renderReview(undefined, {
      changes: changedTablesAndViews,
      isStateLost: true
    })
    const stateLost = page.getByTestId('box-review-state-lost')
    await expect.element(stateLost).toHaveTextContent('The pipeline loses its state')
    await expect
      .element(stateLost)
      .toHaveTextContent('All tables restart empty, and all views recompute.')
    // The warning comes before the description and the lists
    const text = container.textContent!
    expect(text.indexOf('loses its state')).toBeLessThan(text.indexOf('restarts with your changes'))
    await expect.element(page.getByText('2 changed tables')).toBeVisible()
    await expect.element(page.getByText('3 changed views')).toBeVisible()
    await expect.element(page.getByText(/to reinitialize|to recompute/)).not.toBeInTheDocument()
    await expect.element(page.getByText(/will restart empty/)).not.toBeInTheDocument()
  })

  it('without a state loss, lists what restarts, in sentence case', async () => {
    renderReview(undefined, { changes: changedTablesAndViews })
    await expect.element(page.getByText('Review pipeline changes')).toBeVisible()
    await expect.element(page.getByTestId('box-review-state-lost')).not.toBeInTheDocument()
    await expect.element(page.getByText('2 tables to reinitialize')).toBeVisible()
    await expect.element(page.getByText('3 views to recompute')).toBeVisible()
    await expect.element(page.getByText(/These tables will restart empty/)).toBeVisible()
    await expect
      .element(page.getByTestId('btn-review-approve'))
      .toHaveTextContent('Approve and continue')
  })

  it.each([
    [true, 'One changed table', 'One changed view'],
    [false, 'One table to reinitialize', 'One view to recompute']
  ])(
    'with isStateLost %s, names one table "%s" and one view "%s"',
    async (isStateLost, table, view) => {
      renderReview(undefined, {
        changes: {
          ...changes,
          tables: { ...noChanges, added: ['t'] },
          views: { ...noChanges, added: ['v'] }
        },
        isStateLost
      })
      await expect.element(page.getByText(table)).toBeVisible()
      await expect.element(page.getByText(view)).toBeVisible()
    }
  )

  it('shows the error in sentence case', async () => {
    renderReview(undefined, { changes: { ...changes, error: 'Fix the SQL errors' } })
    await expect.element(page.getByText('Error computing changes')).toBeVisible()
    await expect.element(page.getByText('Fix the SQL errors')).toBeVisible()
  })

  it('disables the approval on request', async () => {
    const onApprove = vi.fn(async () => {})
    renderReview(undefined, { isApproveDisabled: true, onApprove, approveLabel: 'Restart' })
    await expect.element(page.getByTestId('btn-review-approve')).toBeDisabled()
    await expect.element(page.getByTestId('btn-review-approve')).toHaveTextContent('Restart')
    expect(onApprove).not.toHaveBeenCalled()
  })

  it.each([
    ['w-[26rem]', 1],
    ['w-[60rem]', 2]
  ])('in a %s drawer, lays the lists of a group in %s columns', async (width, columns) => {
    render(ReviewDrawerFixture, { width, changes: changedTablesAndViews })
    const grid = page.getByText('t1').element().closest('.grid')!
    await expect
      .poll(() => getComputedStyle(grid).gridTemplateColumns.split(' ').length)
      .toBe(columns)
  })
})
