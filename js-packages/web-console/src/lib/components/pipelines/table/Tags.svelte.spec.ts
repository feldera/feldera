import { afterEach, describe, expect, it, vi } from 'vitest'
import { page, userEvent } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { PipelineManagerApi } from '#lib/compositions/usePipelineManager.svelte.ts'
import { permissionsOf } from '#lib/services/rbac.ts'

// Tag mutation (assign/unassign/create/edit/delete) is gated on
// write:pipeline_meta. Default the mocked role to `write` so the existing
// interactive assertions hold; the read-only case sets it to `read`.
const roleState = vi.hoisted(() => ({ current: 'write' as 'read' | 'write' | 'admin' | 'owner' }))
vi.mock('$app/state', () => ({
  page: {
    data: {
      get feldera() {
        return { role: roleState.current, permissions: permissionsOf(roleState.current) }
      }
    }
  }
}))

import Tags from './Tags.svelte'

// A stub Pipeline Manager client: only `patchPipeline` is exercised by the
// single-pipeline edit paths this component triggers. The cast keeps the test
// from having to fill in the dozens of unrelated client methods.
const makeApi = () => {
  const patchPipeline = vi.fn().mockResolvedValue(undefined)
  return { api: { patchPipeline } as unknown as PipelineManagerApi, patchPipeline }
}

const renderTags = (props: { tags: string[]; knownTags?: string[] }) => {
  const { api, patchPipeline } = makeApi()
  const result = render(Tags, {
    pipelineName: 'test-pipeline',
    tags: props.tags,
    knownTags: new Set(props.knownTags ?? props.tags),
    api
  })
  return { ...result, patchPipeline }
}

afterEach(() => {
  roleState.current = 'write'
})

describe('Tags.svelte', () => {
  describe('write:pipeline_meta gating', () => {
    it('shows tags but no editing affordance for a read-only caller', async () => {
      roleState.current = 'read'
      renderTags({ tags: ['dev', 'prod|ef4444'] })
      // Tags stay visible as static chips.
      await expect.element(page.getByText('dev')).toBeVisible()
      await expect.element(page.getByText('prod')).toBeVisible()
      // No mutation affordances. Reverting the gate renders these for read.
      expect(page.getByRole('button', { name: 'dev' }).elements()).toHaveLength(0)
      expect(page.getByRole('button', { name: 'Show all tags' }).elements()).toHaveLength(0)
    })

    it('shows no add-tag affordance for a read-only caller with no tags', async () => {
      roleState.current = 'read'
      renderTags({ tags: [] })
      expect(page.getByRole('button', { name: 'Tag' }).elements()).toHaveLength(0)
    })
  })

  describe('chips', () => {
    it('renders each assigned tag as a chip by display name, stripping the color', async () => {
      renderTags({ tags: ['dev', 'prod|ef4444'] })
      await expect.element(page.getByRole('button', { name: 'dev' })).toBeVisible()
      const prod = page.getByRole('button', { name: 'prod' })
      await expect.element(prod).toBeVisible()
      // The chip's color dot uses the encoded color (#ef4444 -> rgb).
      expect(prod.element().querySelector('span')).toHaveStyle({
        backgroundColor: 'rgb(239, 68, 68)'
      })
    })

    it('collapses the tags beyond the first two into a "+N" control', async () => {
      renderTags({ tags: ['a', 'b', 'c', 'd'] })
      await expect
        .element(page.getByRole('button', { name: 'Show all tags' }))
        .toHaveTextContent('+2')
    })

    // The name span of the chip of `tag`. The name shows an ellipsis when its scroll width
    // is larger than its client width.
    const chipTextOf = (container: HTMLElement, tag: string) =>
      [...container.querySelectorAll('.truncate')].find((el) => el.textContent === tag) as
        | HTMLElement
        | undefined
    const isTruncated = (el: HTMLElement) => el.scrollWidth > el.clientWidth

    it('cuts a long first tag and hides the tags after it in the "+N"', async () => {
      const longTag = 'a-very-long-tag-name-that-does-not-fit'
      const { container } = renderTags({ tags: [longTag, 'second', 'third'] })
      container.style.width = '200px'
      const showAll = page.getByRole('button', { name: 'Show all tags' })
      await expect.element(showAll).toHaveTextContent('+2')

      // The "+N" control stays inside the container.
      const containerRight = container.getBoundingClientRect().right
      expect(showAll.element().getBoundingClientRect().right).toBeLessThanOrEqual(containerRight)
      expect(isTruncated(chipTextOf(container, longTag)!)).toBe(true)
      await expect.element(page.getByRole('button', { name: 'second' })).not.toBeInTheDocument()
    })

    it('cuts only the last tag that is visible', async () => {
      const { container } = renderTags({ tags: ['first', 'a-long-second-tag-name', 'third'] })
      container.style.width = '200px'
      await expect
        .element(page.getByRole('button', { name: 'Show all tags' }))
        .toHaveTextContent('+1')

      expect(isTruncated(chipTextOf(container, 'first')!)).toBe(false)
      expect(isTruncated(chipTextOf(container, 'a-long-second-tag-name')!)).toBe(true)
    })

    it('shows a hidden tag again when the container grows', async () => {
      const longTag = 'a-very-long-tag-name-that-does-not-fit'
      const { container } = renderTags({ tags: [longTag, 'second', 'third'] })
      container.style.width = '200px'
      const showAll = page.getByRole('button', { name: 'Show all tags' })
      await expect.element(showAll).toHaveTextContent('+2')

      container.style.width = '800px'

      await expect.element(showAll).toHaveTextContent('+1')
      await expect.element(page.getByRole('button', { name: 'second' })).toBeVisible()
      expect(isTruncated(chipTextOf(container, longTag)!)).toBe(false)
    })

    it('keeps showing the tags when a tag is removed', async () => {
      const { rerender } = renderTags({ tags: ['first', 'second', 'third'] })
      await expect.element(page.getByRole('button', { name: 'second' })).toBeVisible()

      await rerender({ tags: ['second', 'third'] })

      await expect.element(page.getByRole('button', { name: 'second' })).toBeVisible()
      await expect.element(page.getByRole('button', { name: 'third' })).toBeVisible()
    })

    it('shows an add-tag affordance when the pipeline has no tags', async () => {
      renderTags({ tags: [] })
      await expect.element(page.getByRole('button', { name: 'Tag' })).toBeVisible()
    })
  })

  describe('picker', () => {
    it('lists assigned and unassigned tags, the assigned one checked', async () => {
      renderTags({ tags: ['prod|ef4444'], knownTags: ['prod|ef4444', 'dev'] })
      await page.getByRole('button', { name: 'prod' }).click()

      // Both names appear in the list (selected first, then unselected).
      await expect.element(page.getByText('dev')).toBeVisible()
      const checkboxes = page.getByRole('checkbox').elements()
      expect(checkboxes).toHaveLength(2)
      const checked = checkboxes.filter((c) => (c as HTMLInputElement).checked)
      expect(checked).toHaveLength(1)
    })

    it('keeps the edit button of a tag with a long name inside the popup', async () => {
      const longTag = 'a-very-long-tag-name-that-does-not-fit-into-the-tag-popup-at-all'
      renderTags({ tags: ['prod'], knownTags: ['prod', longTag] })
      await page.getByRole('button', { name: 'prod' }).click()
      await expect.element(page.getByText(longTag)).toBeInTheDocument()

      // The edit buttons show only on hover, so they are not in the accessibility tree.
      const editButtons = [...document.querySelectorAll('[aria-label="Edit tag"]')]
      expect(editButtons).toHaveLength(2)
      const popupRight = editButtons[0].closest('.shadow-md')!.getBoundingClientRect().right
      for (const editButton of editButtons) {
        expect(editButton.getBoundingClientRect().right).toBeLessThanOrEqual(popupRight)
      }
    })

    it('assigning an unselected tag patches the pipeline with it added, kept sorted', async () => {
      const { patchPipeline } = renderTags({
        tags: ['prod|ef4444'],
        knownTags: ['prod|ef4444', 'dev']
      })
      await page.getByRole('button', { name: 'prod' }).click()
      await page.getByRole('button', { name: 'dev' }).click()

      expect(patchPipeline).toHaveBeenCalledWith('test-pipeline', {
        tags: ['dev', 'prod|ef4444']
      })
    })

    it('unassigning an assigned tag patches the pipeline with it removed', async () => {
      const { patchPipeline } = renderTags({
        tags: ['dev', 'prod|ef4444'],
        knownTags: ['dev', 'prod|ef4444']
      })
      // Open via the overflow-free chip, then click the matching row to untoggle.
      await page.getByRole('button', { name: 'dev' }).first().click()
      // After opening, the same name exists as a chip and a row; the row is the
      // second match. Click it to unassign.
      await page.getByRole('button', { name: 'dev' }).last().click()

      expect(patchPipeline).toHaveBeenCalledWith('test-pipeline', {
        tags: ['prod|ef4444']
      })
    })

    it('opens the create form directly when no known tags exist yet', async () => {
      renderTags({ tags: [], knownTags: [] })
      await page.getByRole('button', { name: 'Tag' }).click()

      // Empty pool skips the search list and lands on create immediately.
      await expect.element(page.getByPlaceholder('e.g. production')).toBeVisible()
      await expect.element(page.getByRole('button', { name: 'Create' })).toBeVisible()
      expect(page.getByPlaceholder('Search or add tags').elements()).toHaveLength(0)
    })

    it('shows search when known tags exist', async () => {
      renderTags({ tags: [], knownTags: ['dev'] })
      await page.getByRole('button', { name: 'Tag' }).click()

      await expect.element(page.getByPlaceholder('Search or add tags')).toBeVisible()
    })

    it('offers to create the searched name only when no tag has that name', async () => {
      renderTags({ tags: [], knownTags: ['dev'] })
      await page.getByRole('button', { name: 'Tag' }).click()
      const search = page.getByPlaceholder('Search or add tags')

      await expect.element(page.getByRole('button', { name: 'Create a new tag' })).toBeVisible()

      await search.fill('prod')
      await expect
        .element(page.getByRole('button', { name: 'Create new tag: “prod”' }))
        .toBeVisible()

      await search.fill('dev')
      await expect.element(page.getByRole('button', { name: 'Create a new tag' })).toBeVisible()
    })
  })

  describe('create form', () => {
    it('blocks an invalid name and surfaces the reason; a valid name is color-encoded', async () => {
      const { patchPipeline } = renderTags({ tags: [], knownTags: [] })
      // Empty knownTags opens create directly — no "Create a new tag" list click.
      await page.getByRole('button', { name: 'Tag' }).click()

      const nameInput = page.getByPlaceholder('e.g. production')
      const createButton = page.getByRole('button', { name: 'Create' })

      // A character outside the allowed set is rejected up front.
      await nameInput.fill('a;b')
      await expect.element(page.getByText(/may contain only/)).toBeVisible()
      await expect.element(createButton).toBeDisabled()
      expect(patchPipeline).not.toHaveBeenCalled()

      // A valid name enables submit; the default palette color is encoded as a
      // "|rrggbb" suffix (first palette entry is red, #ef4444).
      await nameInput.fill('qa')
      await expect.element(createButton).toBeEnabled()
      await createButton.click()

      expect(patchPipeline).toHaveBeenCalledWith('test-pipeline', {
        tags: ['qa|ef4444']
      })
    })

    it('submits the create form when Enter is pressed in the name field', async () => {
      const { patchPipeline } = renderTags({ tags: [], knownTags: [] })
      await page.getByRole('button', { name: 'Tag' }).click()

      const nameInput = page.getByPlaceholder('e.g. production')
      await nameInput.fill('qa')
      // `fill` leaves the input focused; Enter submits the surrounding <form>.
      await userEvent.keyboard('{Enter}')

      expect(patchPipeline).toHaveBeenCalledWith('test-pipeline', {
        tags: ['qa|ef4444']
      })
    })

    it('does not submit on Enter when the create button is disabled', async () => {
      const { patchPipeline } = renderTags({ tags: [], knownTags: [] })
      await page.getByRole('button', { name: 'Tag' }).click()

      const nameInput = page.getByPlaceholder('e.g. production')
      await expect.element(page.getByRole('button', { name: 'Create' })).toBeDisabled()
      // Focus the empty name field and press Enter — submit must stay a no-op.
      await nameInput.click()
      await userEvent.keyboard('{Enter}')

      expect(patchPipeline).not.toHaveBeenCalled()
    })

    it('selects a color with Tab and Space before submitting', async () => {
      const { patchPipeline } = renderTags({ tags: [], knownTags: [] })
      await page.getByRole('button', { name: 'Tag' }).click()

      const nameInput = page.getByPlaceholder('e.g. production')
      await nameInput.fill('qa')
      // Tab moves from the name field onto the first color swatch (Red), then
      // Purple; Space activates that focused swatch like a mouse click.
      await userEvent.keyboard('{Tab}')
      await userEvent.keyboard('{Tab}')
      await expect.element(page.getByRole('button', { name: 'Purple' })).toHaveFocus()
      await userEvent.keyboard(' ')

      await expect
        .element(page.getByRole('button', { name: 'Purple' }))
        .toHaveAttribute('aria-pressed', 'true')
      // Enter on a color swatch only re-activates the button (expected). Shift+Tab
      // the same number of times returns focus to the name field, then Enter submits.
      await userEvent.keyboard('{Shift>}{Tab}{/Shift}')
      await userEvent.keyboard('{Shift>}{Tab}{/Shift}')
      await expect.element(nameInput).toHaveFocus()
      await userEvent.keyboard('{Enter}')

      // Purple is #a855f7 in the palette → stored as |a855f7.
      expect(patchPipeline).toHaveBeenCalledWith('test-pipeline', {
        tags: ['qa|a855f7']
      })
    })
  })
})
