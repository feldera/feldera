import 'feldera-theme/fd.css'
// The list needs the Tailwind overflow and row heights to scroll.
import '../../../../test/tailwind.css'
import { describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'
import { RELATION_NODE_METRICS } from '../../functions/lineage/nodeSize'
import { type LineageGraph, type LineageSelection, Mark } from '../../functions/lineage/types'
import type { LineageContext } from './lineageContext'
import RelationNodeFixture from './RelationNodeFixture.svelte'

const columnNames = Array.from({ length: 30 }, (_, i) => `col_${i}`)
const graph = {
  relationCount: 1,
  names: ['orders'],
  kinds: ['view'],
  columns: [columnNames],
  columnOffset: new Int32Array([0, 30]),
  hasSelfLoop: new Uint8Array([0]),
  relationSpans: [null],
  columnSpans: [columnNames.map(() => null)]
} as unknown as LineageGraph

/** An expanded node of 30 columns. */
const renderExpanded = (selection: LineageSelection | null = null) => {
  const context = {
    graph,
    highlight: {
      selection,
      relations: new Uint8Array([Mark.None]),
      columns: new Uint8Array(30)
    },
    mode: 'full',
    expanded: 0,
    shownColumns: null,
    toggleRelation: vi.fn(),
    selectColumn: vi.fn(),
    revealRelation: vi.fn(),
    revealColumn: vi.fn()
  } as unknown as LineageContext
  return render(RelationNodeFixture, { lineage: context })
}

describe('RelationNode expanded column list', () => {
  it('shows 20 rows and scrolls to the others, under a filter field that stays visible', async () => {
    const screen = renderExpanded()
    const list = screen.getByTestId('box-relation-columns').element() as HTMLElement
    const rowHeight = RELATION_NODE_METRICS.columnRowHeight
    expect(list.clientHeight).toBe(20 * rowHeight)
    expect(list.scrollHeight).toBe(30 * rowHeight)
    list.scrollTop = list.scrollHeight
    await expect.poll(() => list.scrollTop).toBe(10 * rowHeight)
    await expect.element(screen.getByTestId('input-column-filter')).toBeInViewport()
  })

  it('shows only the columns that match the filter', async () => {
    const screen = renderExpanded()
    await screen.getByTestId('input-column-filter').fill('COL_2')
    await expect
      .poll(() =>
        screen
          .getByTestId('column-row')
          .elements()
          .map((e) => e.textContent?.trim())
      )
      .toEqual(['col_2', ...Array.from({ length: 10 }, (_, i) => `col_2${i}`)])
  })

  it('scrolls the selected column into the middle of the list', async () => {
    const screen = renderExpanded({ kind: 'column', relation: 0, column: 15 })
    const list = screen.getByTestId('box-relation-columns').element() as HTMLElement
    const row = list.querySelector<HTMLElement>('[data-column="15"]')!
    // The node scrolls in an effect, after the render.
    await expect.poll(() => list.scrollTop).toBeGreaterThan(0)
    const rowMiddle =
      row.getBoundingClientRect().top + row.offsetHeight / 2 - list.getBoundingClientRect().top
    expect(Math.abs(rowMiddle - list.clientHeight / 2)).toBeLessThanOrEqual(1)
  })
})
