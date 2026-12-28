import { describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { LineageSearchHit } from '../../functions/lineage/types'
import LineageControls from './LineageControls.svelte'

const hits: LineageSearchHit[] = [
  { selection: { kind: 'relation', relation: 0 }, label: 'orders', icon: { kind: 'table' } },
  {
    selection: { kind: 'relation', relation: 1 },
    label: 'tmp_view',
    icon: { kind: 'local_view' }
  }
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
    isHitHidden: (h: LineageSearchHit) => 'kind' in h.icon && h.icon.kind === 'local_view',
    isSidebarOpen: false,
    onsidebartoggle: () => {}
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

describe('LineageControls Step mode', () => {
  const renderControls = async (props: Record<string, unknown> = {}) => {
    const onmodechange = vi.fn()
    await render(LineageControls, {
      mode: 'step',
      onmodechange,
      search: () => [],
      onpick: () => {},
      isHitHidden: () => false,
      isSidebarOpen: false,
      onsidebartoggle: () => {},
      ...props
    })
    return { onmodechange }
  }

  it('marks Step in the switch, and calls onmodechange with step', async () => {
    const { onmodechange } = await renderControls({ mode: 'full' })
    await expect.element(page.getByRole('radio', { name: 'Full' })).toBeChecked()
    await page.getByText('Step').click()
    expect(onmodechange).toHaveBeenCalledWith('step')
  })

  it('shows the clear button only with onclearstep, and calls it on a click', async () => {
    await renderControls()
    await expect.element(page.getByTestId('btn-lineage-clear-step')).not.toBeInTheDocument()
    document.body.innerHTML = ''
    const onclearstep = vi.fn()
    await renderControls({ onclearstep })
    await page.getByTestId('btn-lineage-clear-step').click()
    expect(onclearstep).toHaveBeenCalledOnce()
  })

  it('shows the icon of the transport for a connector hit, and the kind icon for a relation hit', async () => {
    const connectorHits: LineageSearchHit[] = [
      {
        selection: { kind: 'group', group: 0 },
        label: 'kafka://k',
        icon: { transport: 'kafka_input' }
      },
      {
        selection: { kind: 'group', group: 1 },
        label: 't.custom',
        icon: { transport: 'my_input' }
      },
      { selection: { kind: 'relation', relation: 0 }, label: 't', icon: { kind: 'table' } }
    ]
    await renderControls({ search: () => connectorHits })
    await page.getByTestId('btn-lineage-search').click()
    await page.getByTestId('input-lineage-search').fill('k')
    const hitButtons = page.getByTestId('btn-lineage-hit')
    await expect.element(hitButtons.first()).toBeVisible()
    // A vendor logo is an svg. An unknown transport gets the generic plug icon.
    expect(hitButtons.nth(0).element().querySelector('svg')).not.toBeNull()
    expect(hitButtons.nth(1).element().querySelector('.fd-plug-2')).not.toBeNull()
    expect(hitButtons.nth(2).element().querySelector('.fd-table-2')).not.toBeNull()
  })
})

describe('LineageControls keyboard', () => {
  const input = () => page.getByTestId('input-lineage-search')
  const press = (key: string) =>
    input()
      .element()
      .dispatchEvent(new KeyboardEvent('keydown', { key, bubbles: true }))

  it('moves the active hit with the arrow keys, within the list, and picks it on Enter', async () => {
    const { onpick } = await setup()
    await page.getByTestId('btn-lineage-search').click()
    await input().fill('x')
    await expect.element(page.getByTestId('btn-lineage-hit').first()).toBeVisible()
    press('ArrowDown')
    press('ArrowDown')
    press('ArrowDown')
    press('Enter')
    expect(onpick).toHaveBeenCalledWith(hits[1])
    // The pick closes the search.
    await expect.element(input()).not.toBeInTheDocument()
  })

  it('stops at the first hit on ArrowUp', async () => {
    const { onpick } = await setup()
    await page.getByTestId('btn-lineage-search').click()
    await input().fill('x')
    await expect.element(page.getByTestId('btn-lineage-hit').first()).toBeVisible()
    press('ArrowUp')
    press('Enter')
    expect(onpick).toHaveBeenCalledWith(hits[0])
  })

  it('searches at once on Enter before the debounce', async () => {
    const { search, onpick } = await setup()
    await page.getByTestId('btn-lineage-search').click()
    await input().fill('x')
    press('Enter')
    expect(search).toHaveBeenCalledTimes(1)
    expect(onpick).toHaveBeenCalledWith(hits[0])
  })

  it('picks nothing on Enter when the search finds nothing', async () => {
    const onpick = vi.fn()
    await render(LineageControls, {
      mode: 'full',
      onmodechange: () => {},
      search: () => [],
      onpick,
      isHitHidden: () => false,
      isSidebarOpen: true,
      onsidebartoggle: () => {}
    })
    await page.getByTestId('btn-lineage-search').click()
    await input().fill('nothing')
    press('ArrowDown')
    press('Enter')
    expect(onpick).not.toHaveBeenCalled()
    await expect.element(input()).toBeInTheDocument()
    await expect
      .element(page.getByTestId('btn-lineage-sidebar'))
      .toHaveAttribute('aria-pressed', 'true')
  })

  it('does not search a blank query, and closes on Escape', async () => {
    const { search } = await setup()
    await page.getByTestId('btn-lineage-search').click()
    await input().fill('   ')
    await new Promise((resolve) => setTimeout(resolve, 200))
    expect(search).not.toHaveBeenCalled()
    press('Escape')
    await expect.element(input()).not.toBeInTheDocument()
  })
})
