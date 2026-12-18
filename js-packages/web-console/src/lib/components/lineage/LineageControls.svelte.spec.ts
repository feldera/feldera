import { describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { LineageSearchHit } from '#lib/functions/lineage/types.ts'
import LineageControls from './LineageControls.svelte'

const hits: LineageSearchHit[] = [
  { relation: 0, column: null, label: 'orders', kind: 'table' },
  { relation: 1, column: null, label: 'tmp_view', kind: 'local_view' }
]

const setup = async () => {
  const search = vi.fn((_: string) => hits)
  const onpick = vi.fn()
  const onmodechange = vi.fn()
  await render(LineageControls, {
    mode: 'simple',
    onmodechange,
    search,
    onpick,
    isHitHidden: (h: LineageSearchHit) => h.kind === 'local_view'
  })
  return { search, onpick, onmodechange }
}

describe('LineageControls', () => {
  it('shows the search field after a click on the search button', async () => {
    await setup()
    await expect.element(page.getByTestId('input-lineage-search')).not.toBeInTheDocument()
    await page.getByTestId('btn-lineage-search').click()
    await expect.element(page.getByTestId('input-lineage-search')).toBeVisible()
  })

  it('searches after the debounce and picks the first hit on Enter', async () => {
    const { search, onpick } = await setup()
    await page.getByTestId('btn-lineage-search').click()
    await page.getByTestId('input-lineage-search').fill('ord')
    await expect.poll(() => search.mock.calls.length).toBe(1)
    expect(search).toHaveBeenCalledWith('ord')
    await expect.element(page.getByText('(Full mode)')).toBeVisible()
    await page.getByTestId('input-lineage-search').click()
    await page
      .getByTestId('input-lineage-search')
      .element()
      .dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }))
    expect(onpick).toHaveBeenCalledWith(hits[0])
  })

  it('calls onmodechange with full when the switch is toggled', async () => {
    const { onmodechange } = await setup()
    await page.getByText('Full').click()
    expect(onmodechange).toHaveBeenCalledWith('full')
  })
})
