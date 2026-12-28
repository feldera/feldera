/**
 * Tests for the pipelines `Table`: the left-to-right column order, mouse
 * interaction with column sorting, the sort affordances each header paints, the
 * borders that close off the last row, the sticky header, the search, column resizing,
 * and a clean teardown.
 *
 * The real pipelines `Table` is mounted with a handful of pipeline thumbs whose name order
 * and "status changed" order deliberately disagree, so every assertion about row
 * order can only pass if the click actually re-sorted the rows. The default sort
 * (name ascending) and its persistence both live in `useLayoutSettings`, so the
 * test also checks the localStorage key the component writes through.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { page, userEvent } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import { useLayoutSettings } from '#lib/compositions/layout/useLayoutSettings.svelte.ts'
import type { ConnectorStats } from '#lib/services/manager/index.ts'
import type { PipelineThumb } from '#lib/services/pipelineManager.ts'
import { permissionsOf } from '#lib/services/rbac.ts'

const SORT_KEY = 'layout/pipelines/table/sort'

// `vi.mock` factories are hoisted above the imports and run before ordinary
// module-scope consts initialize, so a factory can't read them. `vi.hoisted` is
// hoisted too, so its result is available to both the factory and the fixtures.
const { PLATFORM_VERSION, roleState } = vi.hoisted(() => ({
  PLATFORM_VERSION: '1.0.0',
  // Without a role the tags are static chips. The tests of the tag editor set `write`.
  roleState: { current: undefined as 'write' | undefined }
}))

// Table and its PipelineVersion child both read `page.data.feldera`. A `version`
// equal to every thumb's platformVersion keeps the runtime column in its
// "latest" state, so no update Popover is rendered.
vi.mock('$app/state', () => ({
  page: {
    data: {
      get feldera() {
        return {
          version: PLATFORM_VERSION,
          unstableFeatures: [],
          ...(roleState.current && {
            role: roleState.current,
            permissions: permissionsOf(roleState.current)
          })
        }
      }
    }
  }
}))

import Table from './Table.svelte'

// `lastStatusSince` is derived from these timestamps. The date order
// (bravo < delta < charlie < alpha) is a rotation of the name order
// (alpha < bravo < charlie < delta), so sorting by either column yields a
// distinct, unambiguous row sequence.
const lastChange: Record<string, string> = {
  alpha: '2024-01-04T00:00:00Z',
  bravo: '2024-01-01T00:00:00Z',
  charlie: '2024-01-03T00:00:00Z',
  delta: '2024-01-02T00:00:00Z',
  echo: '2024-01-05T00:00:00Z'
}

// Only the fields the Table template reads are populated; the rest of
// PipelineThumb is irrelevant to sorting, hence the cast.
const thumb = (name: string): PipelineThumb =>
  ({
    name,
    description: '',
    tags: [],
    status: 'Stopped',
    storageStatus: 'Cleared',
    deploymentStatusSince: lastChange[name],
    programStatusSince: lastChange[name],
    deploymentError: undefined,
    platformVersion: PLATFORM_VERSION,
    programConfig: { runtime_version: null },
    deploymentResourcesStatus: 'Stopped',
    deploymentResourcesStatusSince: new Date(lastChange[name]),
    deploymentRuntimeStatusDetails: { connector_stats: { num_errors: 0 } },
    connectors: { numErrors: 0 }
  }) as unknown as PipelineThumb

// Fed deliberately unsorted so a passing default-order assertion proves the
// table sorted them rather than echoing the input order.
const pipelines = [thumb('charlie'), thumb('alpha'), thumb('delta'), thumb('bravo')]

// Each rendered row carries data-testid="box-row-<name>"; reading them back in
// DOM order gives the visible row sequence.
const rowOrder = () =>
  Array.from(document.querySelectorAll('tbody tr[data-testid^="box-row-"]')).map((tr) =>
    tr.getAttribute('data-testid')!.slice('box-row-'.length)
  )

// The sortable headers render their label inside the clickable <th>.
const header = (label: string) => page.getByText(label, { exact: true })
const headerCell = (label: string) => header(label).element().closest('th')!

// ThSort groups the label and the sort arrow in a pill, the second <div> of the
// header cell; the arrow is that pill's last child. The sorted column shows its
// arrow unconditionally, every other column only while the pointer is on it, so
// a header must be left unhovered for its arrow to mark the sort.
const sortPill = (label: string) => headerCell(label).querySelectorAll('div')[1] as HTMLElement
const sortArrow = (label: string) => sortPill(label).lastElementChild as HTMLElement
const showsSortArrow = (label: string) =>
  getComputedStyle(sortArrow(label)).visibility === 'visible'
const arrowDirection = (label: string) =>
  sortArrow(label).classList.contains('fd-arrow-down') ? 'desc' : 'asc'

// The visible column order, read left to right off the header row. Each cell's
// text is whitespace-collapsed so responsive label variants (e.g. the short and
// long "Runtime errors" spans, both present in the DOM) compare deterministically.
const columnHeaders = () =>
  Array.from(document.querySelectorAll('thead th')).map((th) =>
    th.textContent!.replace(/\s+/g, ' ').trim()
  )

const persistedSort = () => JSON.parse(localStorage.getItem(SORT_KEY)!)

const mountTable = (rows = pipelines) =>
  render(Table, { props: { pipelines: rows, selectedPipelines: [] } } as any)

describe('Table — column sorting', () => {
  beforeEach(() => {
    // The persisted sort is a process-wide singleton (useLocalStorage caches by
    // key), so reset both the backing store and the cached value before each test
    // to keep them independent.
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
  })

  afterEach(() => {
    localStorage.clear()
  })

  it('sorts by pipeline name ascending by default', async () => {
    mountTable()

    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    expect(showsSortArrow('Pipeline name')).toBe(true)
  })

  it('clicking the name header toggles ascending → descending → ascending', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    await header('Pipeline name').click()
    await expect.poll(rowOrder).toEqual(['delta', 'charlie', 'bravo', 'alpha'])

    await header('Pipeline name').click()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
  })

  it('clicking a different header sorts by that column and moves the active marker', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    // "Status changed" sorts by lastStatusSince, ascending on first click.
    await header('Status changed').click()
    await expect.poll(rowOrder).toEqual(['bravo', 'delta', 'charlie', 'alpha'])

    // The click leaves the pointer on "Status changed", whose arrow a hover alone
    // would reveal, so park it on a third header before reading the marker.
    await header('Deployed on').hover()
    expect(showsSortArrow('Status changed')).toBe(true)
    expect(showsSortArrow('Pipeline name')).toBe(false)
  })

  it('persists the active sort to localStorage', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    await header('Pipeline name').click()
    await expect.poll(persistedSort).toEqual({ column: 'name', direction: 'desc' })

    await header('Status changed').click()
    await expect.poll(persistedSort).toEqual({ column: 'lastStatusSince', direction: 'asc' })
  })

  it('restores a persisted non-default sort on mount', async () => {
    // Simulate a returning user whose last sort was name descending.
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'desc' }

    mountTable()

    await expect.poll(rowOrder).toEqual(['delta', 'charlie', 'bravo', 'alpha'])
    expect(showsSortArrow('Pipeline name')).toBe(true)
  })
})

describe('Table — column order', () => {
  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
  })

  afterEach(() => {
    localStorage.clear()
  })

  it('renders the columns left to right in the expected order', async () => {
    mountTable()

    // The leading cell is the select-all checkbox and carries no label.
    await expect
      .poll(columnHeaders)
      .toEqual([
        '',
        'Pipeline name',
        'Storage',
        'Status',
        'Message',
        'Tags',
        'Runtime',
        'Errors',
        'Status changed',
        'Deployed on'
      ])
  })
})

describe('Table — row borders', () => {
  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
  })

  afterEach(() => {
    localStorage.clear()
  })

  // Every cell draws the line above it, and the table's own border closes off the last
  // row, so no row draws a bottom border. Widths are read off the rendered CSS.
  const bottomBorderWidths = () =>
    Array.from(document.querySelectorAll('tbody tr')).flatMap((tr) =>
      Array.from(tr.querySelectorAll('td')).map((td) => getComputedStyle(td).borderBottomWidth)
    )

  it('closes off the table with its own border rather than a last-row border', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    expect(bottomBorderWidths().every((width) => parseFloat(width) === 0)).toBe(true)
    expect(
      parseFloat(getComputedStyle(document.querySelector('table')!).borderBottomWidth)
    ).toBeGreaterThan(0)
  })

  it('closes off the placeholder row the same way', async () => {
    render(Table, { props: { pipelines: [], selectedPipelines: [] } } as any)
    await expect.element(page.getByText('No pipelines found')).toBeVisible()

    expect(bottomBorderWidths().length).toBeGreaterThan(0)
    expect(bottomBorderWidths().every((width) => parseFloat(width) === 0)).toBe(true)
    expect(
      parseFloat(getComputedStyle(document.querySelector('table')!).borderBottomWidth)
    ).toBeGreaterThan(0)
  })
})

describe('Table — sort affordances', () => {
  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
  })

  afterEach(() => {
    localStorage.clear()
  })

  // ThSort paints the pill through a `group-hover/sort:` variant, so it is read
  // back off the rendered CSS under a real hover.
  const painted = (el: HTMLElement) => getComputedStyle(el).backgroundColor !== 'rgba(0, 0, 0, 0)'

  it('reveals the arrow and the pill on an unsorted column only while it is hovered', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    expect(showsSortArrow('Deployed on')).toBe(false)
    expect(painted(sortPill('Deployed on'))).toBe(false)

    await header('Deployed on').hover()

    await expect.poll(() => showsSortArrow('Deployed on')).toBe(true)
    expect(painted(sortPill('Deployed on'))).toBe(true)
  })

  it('shows only the arrow on the sorted column without a hover', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    expect(showsSortArrow('Pipeline name')).toBe(true)
    expect(painted(sortPill('Pipeline name'))).toBe(false)
  })

  it('points the arrow the way the column is sorted', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    expect(arrowDirection('Pipeline name')).toBe('asc')

    await header('Pipeline name').click()
    await expect.poll(rowOrder).toEqual(['delta', 'charlie', 'bravo', 'alpha'])
    expect(arrowDirection('Pipeline name')).toBe('desc')

    await header('Pipeline name').click()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    expect(arrowDirection('Pipeline name')).toBe('asc')
  })
})

describe('Table — header alignment', () => {
  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
  })

  afterEach(() => {
    localStorage.clear()
  })

  // A sortable header lays its label out in a flex row, so the `justify-*` the
  // column passes to ThSort only takes effect if it reaches that row. Headers are
  // matched on their whitespace-collapsed text, as in the column-order suite.
  const justifyOf = (text: string) => {
    const th = Array.from(document.querySelectorAll('thead th')).find(
      (cell) => cell.textContent!.replace(/\s+/g, ' ').trim() === text
    )!
    return getComputedStyle(th.querySelector('div')!).justifyContent
  }

  it('passes each column justify-* down to the row holding the label', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    // Status and Errors are left-aligned so their values line up with the labels above them.
    expect(justifyOf('Status')).toBe('normal')
    expect(justifyOf('Errors')).toBe('normal')
    expect(justifyOf('Pipeline name')).toBe('normal')
  })
})

describe('Table — sticky header', () => {
  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
  })

  afterEach(() => {
    localStorage.clear()
  })

  it('keeps the column headers on screen after scrolling down', async () => {
    const manyPipelines = Array.from({ length: 60 }, (_, i) => ({
      ...thumb('alpha'),
      name: `pipeline-${String(i).padStart(2, '0')}`
    }))
    const { container } = render(Table, {
      props: { pipelines: manyPipelines, selectedPipelines: [] }
    } as any)
    // The container stands in for the page: the one scroll container above the table.
    container.style.height = '400px'
    container.style.overflowY = 'auto'
    await expect.poll(rowOrder).toHaveLength(manyPipelines.length)
    expect(container.scrollHeight).toBeGreaterThan(container.clientHeight)

    container.scrollTop = container.scrollHeight
    await new Promise((painted) => requestAnimationFrame(() => requestAnimationFrame(painted)))

    const viewport = container.getBoundingClientRect()
    const firstRow = document.querySelector('tbody tr')!.getBoundingClientRect()
    // The first row has scrolled out of view, so the headers are not simply where
    // they started.
    expect(firstRow.bottom).toBeLessThan(viewport.top)
    // Visible means the header, not a row scrolled underneath it, is the topmost
    // element at its position.
    const nameHeader = headerCell('Pipeline name')
    const box = nameHeader.getBoundingClientRect()
    expect(box.top).toBeGreaterThanOrEqual(viewport.top)
    expect(box.bottom).toBeLessThanOrEqual(viewport.bottom)
    const hit = document.elementFromPoint(box.left + box.width / 2, box.top + box.height / 2)
    expect(nameHeader.contains(hit)).toBe(true)
  })
})

describe('Table — status filter', () => {
  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
  })

  afterEach(() => {
    localStorage.clear()
  })

  // Each option's name ends with its count, e.g. "Running 2".
  const statusOption = (status: string) => ({ name: new RegExp(`^${status} \\d+$`) })

  // Real pointer clicks, which fail if the option is covered or closes under the pointer.
  const pickStatus = async (status: string) => {
    await userEvent.click(page.getByTestId('select-pipeline-status'))
    await userEvent.click(page.getByRole('option', statusOption(status)))
  }

  it('shows the total and the number of rows matching the filters', async () => {
    mountTable()
    const count = () => page.getByTestId('box-pipeline-count').element().textContent?.trim()

    await expect.poll(count).toBe('4')

    await page.getByTestId('input-pipeline-search').fill('alp')
    await expect.poll(count).toBe('1 of 4')

    await pickStatus('Running')
    await expect.poll(count).toBe('0 of 4')
  })

  it('counts status options before applying the selected status to search results', async () => {
    mountTable([
      { ...thumb('alpha'), status: 'Running', tags: ['prod'] },
      { ...thumb('bravo'), status: 'Running' },
      { ...thumb('charlie'), status: { CompilingSql: { cause: 'compile' } }, tags: ['prod'] },
      { ...thumb('delta'), status: { CompilingRust: { cause: 'compile' } }, tags: ['prod'] },
      // Stopping has no status option but still counts toward All Pipelines.
      { ...thumb('echo'), status: 'Stopping', tags: ['prod'] }
    ])

    await pickStatus('Running')
    await page.getByTestId('input-pipeline-search').fill('prod')
    await expect.poll(rowOrder).toEqual(['alpha'])

    await userEvent.click(page.getByTestId('select-pipeline-status'))
    const menu = page.getByRole('listbox', { name: 'Filter by status' })
    await expect
      .poll(() =>
        menu
          .getByRole('option')
          .elements()
          .map((option) => option.textContent?.replace(/\s+/g, ' ').trim())
      )
      .toEqual([
        'All Pipelines 4',
        'Running 1',
        'Paused 0',
        'Ready To Start 0',
        'Compiling 2',
        'Failed 0',
        'Unavailable 0'
      ])

    await userEvent.click(menu.getByRole('option', statusOption('All Pipelines')))
    await expect.poll(rowOrder).toEqual(['alpha', 'charlie', 'delta', 'echo'])
  })

  it('stays open when picked from a second time', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    await pickStatus('Ready To Start')
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    await pickStatus('Running')
    await expect.poll(rowOrder).toEqual([])
  })
})

describe('Table — teardown', () => {
  it('leaves no timer that writes to the table after unmount', async () => {
    const errors: string[] = []
    const recordError = (event: ErrorEvent) => errors.push(event.message)
    window.addEventListener('error', recordError)
    try {
      const { rerender, unmount } = mountTable()
      await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

      // New rows go through `TableHandler.setRows`, and unmounting straight after
      // leaves any timer it scheduled to fire on a destroyed table.
      await rerender({ pipelines: [...pipelines, thumb('echo')], selectedPipelines: [] })
      unmount()
      await new Promise((resolve) => setTimeout(resolve, 20))

      expect(errors).toEqual([])
    } finally {
      window.removeEventListener('error', recordError)
    }
  })
})

describe('Table — column resizing', () => {
  const WIDTHS_KEY = 'layout/pipelines/table/columnWidths'

  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
    useLayoutSettings().pipelinesTableColumnWidths.value = {}
  })

  afterEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableColumnWidths.value = {}
  })

  const handle = (column: string) =>
    page.getByRole('separator', { name: `Resize ${column} column` }).element() as HTMLElement
  const widthOf = (column: string) => headerCell(column).getBoundingClientRect().width

  // A mouse drag of the handle by `dx` px: down, one move, up.
  const drag = (column: string, dx: number) => {
    const target = handle(column)
    const { left } = target.getBoundingClientRect()
    const pointer = { pointerId: 1, button: 0, bubbles: true }
    target.dispatchEvent(new PointerEvent('pointerdown', { ...pointer, clientX: left }))
    target.dispatchEvent(new PointerEvent('pointermove', { ...pointer, clientX: left + dx }))
    target.dispatchEvent(new PointerEvent('pointerup', { ...pointer, clientX: left + dx }))
    target.dispatchEvent(new MouseEvent('click', { bubbles: true }))
  }

  it('widens a column by the distance dragged, without sorting it', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    const before = widthOf('Status changed')

    drag('Status changed', 60)

    await expect.poll(() => widthOf('Status changed')).toBeCloseTo(before + 60, 0)
    expect(rowOrder()).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    expect(persistedSort()).toEqual({ column: 'name', direction: 'asc' })
  })

  it('keeps a resized width across a remount', async () => {
    const { unmount } = mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    const resized = widthOf('Pipeline name') + 40
    drag('Pipeline name', 40)
    await expect.poll(() => widthOf('Pipeline name')).toBeCloseTo(resized, 0)
    expect(JSON.parse(localStorage.getItem(WIDTHS_KEY)!)).toEqual({ name: resized })

    unmount()
    mountTable()
    await expect.poll(() => widthOf('Pipeline name')).toBeCloseTo(resized, 0)
  })

  it('stops at the minimum width', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    drag('Tags', -1000)

    await expect.poll(() => widthOf('Tags')).toBeCloseTo(64, 0)
  })

  it('keeps the set width of a column with long content', async () => {
    const longTag = 'a-very-long-tag-name-that-is-wider-than-the-tags-column'
    mountTable(pipelines.map((p) => ({ ...p, tags: [longTag] })))
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    expect(widthOf('Tags')).toBeCloseTo(280, 0)
  })

  it('returns a column to its default width on double-click', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    const initial = widthOf('Runtime')
    drag('Runtime', 50)
    await expect.poll(() => widthOf('Runtime')).toBeCloseTo(initial + 50, 0)

    handle('Runtime').dispatchEvent(new MouseEvent('dblclick', { bubbles: true }))

    await expect.poll(() => widthOf('Runtime')).toBeCloseTo(initial, 0)
    expect(JSON.parse(localStorage.getItem(WIDTHS_KEY)!)).toEqual({})
  })

  it('gives every column but the checkbox one a resize handle', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])

    expect(
      Array.from(document.querySelectorAll('[role="separator"]')).map((el) =>
        el.getAttribute('aria-label')
      )
    ).toEqual(
      [
        'Pipeline name',
        'Storage',
        'Status',
        'Message',
        'Tags',
        'Runtime',
        'Errors',
        'Status changed',
        'Deployed on'
      ].map((column) => `Resize ${column} column`)
    )
  })

  it('lets Message fill the leftover room until it is resized, then keeps its width', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    const table = document.querySelector('table')!
    const fillingTable = table.getBoundingClientRect().width
    const filled = widthOf('Message')
    const others = () =>
      Array.from(document.querySelectorAll('thead th'))
        .map((th) => th.getBoundingClientRect().width)
        .filter((_, i) => i !== 4)
    const othersBefore = others()

    // Narrower than the "Message" label, which then truncates rather than holding the column open.
    drag('Message', -50)

    await expect.poll(() => widthOf('Message')).toBeCloseTo(filled - 50, 0)
    // The other columns keep their widths; the room Message gave up is left empty.
    expect(others()).toEqual(othersBefore)
    expect(table.getBoundingClientRect().width).toBeCloseTo(fillingTable - 50, 0)

    handle('Message').dispatchEvent(new MouseEvent('dblclick', { bubbles: true }))
    await expect.poll(() => widthOf('Message')).toBeCloseTo(filled, 0)
  })

  it('resizes with the arrow keys', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    const initial = widthOf('Errors')
    const separator = handle('Errors')
    separator.focus()

    separator.dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowRight', bubbles: true }))
    await expect.poll(() => widthOf('Errors')).toBeCloseTo(initial + 16, 0)
    separator.dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowLeft', bubbles: true }))
    await expect.poll(() => widthOf('Errors')).toBeCloseTo(initial, 0)
    expect(separator.getAttribute('aria-valuenow')).toBe(String(initial))
  })
})

describe('Table — search', () => {
  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
  })

  afterEach(() => {
    localStorage.clear()
  })

  const tagged = (name: string, tags: string[]): PipelineThumb =>
    ({ ...thumb(name), tags }) as PipelineThumb

  const taggedPipelines = [
    tagged('alpha', ['prod|ef4444', 'team-a|22c55e']),
    tagged('prod-ingest', []),
    tagged('beta', ['prod|22c55e', 'team-b|3b82f6']),
    tagged('gamma', ['team-a|22c55e']),
    tagged('prod-export', ['team-b|3b82f6'])
  ]

  const input = () => page.getByTestId('input-pipeline-search')
  const suggestion = (name: string) => page.getByTestId(`btn-tag-suggestion-${name}`)
  const removeTag = (name: string) =>
    // The remove button shows only an icon. Tests load no icon font, so the button has
    // zero size and a pointer click fails. Click the element directly.
    (page.getByTestId(`btn-remove-tag-filter-${name}`).element() as HTMLElement).click()

  it('matches names and tags by a part of the text, in any case', async () => {
    render(Table, { props: { pipelines: taggedPipelines, selectedPipelines: [] } } as any)

    await input().fill('TEAM')
    await expect.poll(rowOrder).toEqual(['alpha', 'beta', 'gamma', 'prod-export'])

    await input().fill('gam')
    await expect.poll(rowOrder).toEqual(['gamma'])
  })

  it('narrows the rows by each picked tag and by the typed text', async () => {
    const { container } = render(Table, {
      props: { pipelines: taggedPipelines, selectedPipelines: [] }
    } as any)
    // Leave room on screen for the tag list above the input.
    container.style.paddingTop = '200px'
    await expect.poll(rowOrder).toEqual(['alpha', 'beta', 'gamma', 'prod-export', 'prod-ingest'])

    await input().fill('prod')
    // Name matches come first, in the column sort order.
    await expect.poll(rowOrder).toEqual(['prod-export', 'prod-ingest', 'alpha', 'beta'])

    await suggestion('prod').click()
    await expect.poll(rowOrder).toEqual(['alpha', 'beta'])

    await userEvent.keyboard('team')
    await suggestion('team-a').click()
    await expect.poll(rowOrder).toEqual(['alpha'])

    await userEvent.keyboard('gam')
    await expect.poll(rowOrder).toEqual([])

    removeTag('prod')
    await expect.poll(rowOrder).toEqual(['gamma'])

    await input().fill('')
    await expect.poll(rowOrder).toEqual(['alpha', 'gamma'])

    await userEvent.keyboard('pro')
    await expect.element(suggestion('prod')).toBeInTheDocument()
  })

  it('keeps the column sort inside the name matches and inside the tag matches', async () => {
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'desc' }
    render(Table, { props: { pipelines: taggedPipelines, selectedPipelines: [] } } as any)
    await expect.poll(rowOrder).toEqual(['prod-ingest', 'prod-export', 'gamma', 'beta', 'alpha'])

    await input().fill('prod')
    await expect.poll(rowOrder).toEqual(['prod-ingest', 'prod-export', 'beta', 'alpha'])
  })
})

describe('Table — row link', () => {
  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
  })

  afterEach(() => {
    localStorage.clear()
    roleState.current = undefined
  })

  // Cells of the "alpha" row: 0 is the checkbox, 7 is Errors.
  const cell = (index: number) =>
    document.querySelectorAll<HTMLElement>('[data-testid="box-row-alpha"] > td')[index]
  // Earlier tests can leave the page scrolled sideways, so bring the element on screen first.
  const boxOf = (el: HTMLElement) => {
    el.scrollIntoView({ block: 'nearest', inline: 'nearest' })
    return el.getBoundingClientRect()
  }
  // What a click at that point would land on. Hit-testing avoids navigating the test page.
  const hitAt = (x: number, y: number) => document.elementFromPoint(x, y) as HTMLElement

  it('links the empty space of a cell to the pipeline', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    const box = boxOf(cell(7))

    const hit = hitAt(box.right - 4, box.top + box.height / 2)

    expect(hit.closest('a')?.getAttribute('href')).toMatch(/\/pipelines\/alpha\/$/)
  })

  it('keeps the cell text above the link, so the text stays selectable', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    const text = cell(7).querySelector('div')!
    const box = boxOf(text)

    const hit = hitAt(box.left + box.width / 2, box.top + box.height / 2)

    expect(hit).toBe(text)
  })

  it('links the empty space of the tags cell to the pipeline', async () => {
    roleState.current = 'write'
    mountTable(pipelines.map((p) => ({ ...p, tags: ['prod'] })))
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    const box = boxOf(cell(5))
    // The tag row spans the content box of the cell, so aim inside the cell's right padding.
    const contentRight = box.right - parseFloat(getComputedStyle(cell(5)).paddingRight)

    const hit = hitAt(contentRight - 4, box.top + box.height / 2)

    expect(hit.closest('a')?.getAttribute('href')).toMatch(/\/pipelines\/alpha\/$/)
  })

  it('toggles the selection on the empty space of the checkbox cell, with no link', async () => {
    mountTable()
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta'])
    const box = boxOf(cell(0))

    const hit = hitAt(box.left + 2, box.top + 2)
    expect(hit).toBe(cell(0))
    hit.click()

    await expect.element(page.getByLabelText('Select alpha')).toBeChecked()
  })
})

describe('Table — connector problems', () => {
  beforeEach(() => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableColumnWidths.value = {}
  })

  const withStats = (name: string, connector_stats?: ConnectorStats): PipelineThumb => ({
    ...thumb(name),
    status: 'Running',
    deploymentRuntimeStatusDetails: { connector_stats }
  })
  const problems = (name: string) =>
    page.getByTestId(`box-row-${name}`).getByTestId('box-connector-problems')

  it('marks only the pipelines with failed or unhealthy connectors, until they recover', async () => {
    const others = [
      // Errors alone are not a problem of the connector. Older pipelines send only this count.
      withStats('bravo', { num_errors: 5 }),
      withStats('charlie'),
      { ...withStats('delta'), deploymentRuntimeStatusDetails: null }
    ]
    const screen = mountTable([
      withStats('alpha', { num_errors: 1, failed: ['t.a', 'v.b'], unhealthy: ['t.c'] }),
      withStats('echo', { num_errors: 0, unhealthy: ['t.d'] }),
      ...others
    ])

    await expect.element(problems('alpha')).toHaveAccessibleName('2 connectors failed, 1 unhealthy')
    await expect.element(problems('alpha')).toHaveTextContent('3')
    await expect.element(problems('echo')).toHaveAccessibleName('1 connector unhealthy')
    expect(page.getByTestId('box-connector-problems').elements()).toHaveLength(2)

    await screen.rerender({ pipelines: [withStats('alpha', { num_errors: 1 }), ...others] })
    await expect.element(page.getByTestId('box-connector-problems')).not.toBeInTheDocument()
  })

  it('links to the pipeline and lists the connectors on keyboard focus', async () => {
    mountTable([withStats('alpha', { num_errors: 1, failed: ['v.sink'], unhealthy: ['t.source'] })])
    await expect
      .element(problems('alpha'))
      .toHaveAttribute('href', expect.stringMatching(/\/pipelines\/alpha\/$/))
    ;(problems('alpha').element() as HTMLElement).focus()

    await expect.element(page.getByText('v.sink')).toBeVisible()
    await expect.element(page.getByText('t.source')).toBeVisible()
  })

  it.each([
    { width: 64, count: 9, shown: '9', icon: true },
    { width: 64, count: 10, shown: '10', icon: false },
    { width: 64, count: 100, shown: '99+', icon: false },
    { width: 80, count: 99, shown: '99', icon: true },
    { width: 80, count: 1234, shown: '99+', icon: true }
  ])('does not cut $count problems in a $width px status column', async (expected) => {
    const { width, count, shown, icon } = expected
    // The fallback font is narrower than the font of the app.
    expect(await document.fonts.load('500 12px "DM Sans Variable"')).not.toHaveLength(0)
    useLayoutSettings().pipelinesTableColumnWidths.value = { status: width }
    const failed = Array.from({ length: count }, (_, i) => `v.sink_${i}`)
    mountTable([withStats('alpha', { num_errors: count, failed })])
    const chip = problems('alpha')
    await expect.element(chip).toHaveAccessibleName(`${count} connectors failed`)
    const element = chip.element()
    expect(element.textContent?.trim()).toBe(shown)
    expect(element.querySelector('.fd') !== null).toBe(icon)

    const box = element.getBoundingClientRect()
    // The parent cuts what does not fit.
    const visible = element.parentElement!.getBoundingClientRect()
    expect(box.left).toBeGreaterThanOrEqual(visible.left)
    expect(box.right).toBeLessThanOrEqual(visible.right + 0.1)
  })
})

describe('Table — on a phone', () => {
  const nameWidth = () => headerCell('Pipeline name').getBoundingClientRect().width
  beforeEach(async () => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableColumnWidths.value = {}
    await page.viewport(320, 844)
  })
  afterEach(async () => {
    useLayoutSettings().pipelinesTableColumnWidths.value = {}
    await page.viewport(414, 896)
  })

  it('shows the connector problems without scrolling sideways', async () => {
    await document.fonts.load('500 12px "DM Sans Variable"')
    const failed = Array.from({ length: 100 }, (_, i) => `v.sink_${i}`)
    mountTable([
      {
        ...thumb('alpha'),
        status: 'Running',
        deploymentRuntimeStatusDetails: { connector_stats: { num_errors: 100, failed } }
      }
    ])
    const chip = page.getByTestId('box-connector-problems')
    await expect.element(chip).toBeVisible()
    expect(chip.element().getBoundingClientRect().right).toBeLessThanOrEqual(320)
  })

  it('narrows only the default width of the name', async () => {
    mountTable([thumb('alpha')])
    await expect.poll(nameWidth).toBeCloseTo(128, 0)
    await page.viewport(1280, 844)
    await expect.poll(nameWidth).toBeCloseTo(240, 0)

    useLayoutSettings().pipelinesTableColumnWidths.value = { name: 300 }
    await page.viewport(320, 844)
    await expect.poll(nameWidth).toBeCloseTo(300, 0)
  })
})

describe('Table — tags', () => {
  // The browser is slow while the other test files run. Thus, the screenshot can take longer.
  const screenshotOptions = { timeout: 15_000 }
  const longTag = 'thisisaveryverylongtagspectacularlylongtagi|ef4444'

  // Makes the screenshot stable: a fixed viewport, the theme of `src/app.html`, a fixed
  // "now" for the "Status changed" column, and no fade-in of the tag popup.
  beforeEach(async () => {
    localStorage.clear()
    useLayoutSettings().pipelinesTableSort.value = { column: 'name', direction: 'asc' }
    useLayoutSettings().pipelinesTableColumnWidths.value = {}
    roleState.current = 'write'
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date('2024-02-01T00:00:00Z'))
    await page.viewport(1280, 720)
    document.documentElement.dataset.theme = 'feldera-modern-theme'
    const style = document.createElement('style')
    style.textContent =
      '*, *::before, *::after { animation: none !important; transition: none !important; }'
    document.head.append(style)
    return () => {
      delete document.documentElement.dataset.theme
      style.remove()
    }
  })

  afterEach(() => {
    localStorage.clear()
    roleState.current = undefined
    vi.useRealTimers()
  })

  it('cuts long tags to the column width, and in the tag popup', async () => {
    const { container } = mountTable([
      { ...thumb('alpha'), tags: ['production', 'monitoring', 'east-region'] },
      { ...thumb('bravo'), tags: ['tag1|ef4444', longTag] },
      { ...thumb('charlie'), tags: [longTag] },
      { ...thumb('delta'), tags: ['averyrveryvery longtaggggg|3b82f6'] },
      { ...thumb('echo'), tags: [] }
    ] as PipelineThumb[])
    await expect.poll(rowOrder).toEqual(['alpha', 'bravo', 'charlie', 'delta', 'echo'])
    // Room under the table, so that the screenshot of the container includes the popup.
    container.style.paddingBottom = '240px'

    await page
      .getByRole('button', { name: 'thisisaveryverylongtagspectacularlylongtagi' })
      .nth(1)
      .click()
    await expect.element(page.getByPlaceholder('Search or add tags')).toBeVisible()

    await expect
      .element(page.elementLocator(container))
      .toMatchScreenshot('tags-cut-to-column-width', screenshotOptions)
  })
})
