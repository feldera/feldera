import 'feldera-theme/fd.css'
import { createTextMeasurer } from 'virtual-flow'
import { describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import {
  measureRelationTexts,
  RELATION_NODE_METRICS,
  relationNodeSize
} from '../../functions/lineage/nodeSize'
import { type LineageGraph, Mark } from '../../functions/lineage/types'
import type { LineageContext } from './lineageContext'
import RelationNodeFixture from './RelationNodeFixture.svelte'

const graph = {
  relationCount: 1,
  names: ['orders'],
  kinds: ['view'],
  columns: [['id', 'amount']],
  columnOffset: new Int32Array([0, 2]),
  hasSelfLoop: new Uint8Array([0]),
  relationSpans: [[1, 1, 1, 5]],
  columnSpans: [[[1, 1, 1, 2], null]]
} as unknown as LineageGraph

const makeContext = (
  relationMark: Mark,
  columnMarks: Mark[],
  { expanded = 0 as number | null, shownColumns = null as Uint8Array | null } = {}
) => {
  const context = {
    graph,
    highlight: {
      selection: null,
      relations: new Uint8Array([relationMark]),
      columns: new Uint8Array(columnMarks)
    },
    mode: 'full',
    expanded,
    shownColumns,
    toggleRelation: vi.fn(),
    selectColumn: vi.fn(),
    revealRelation: vi.fn(),
    revealColumn: vi.fn()
  } as unknown as LineageContext
  return context
}

describe('RelationNode', () => {
  it('selects on header and column click', async () => {
    const context = makeContext(Mark.None, [Mark.None, Mark.None])
    const screen = render(RelationNodeFixture, { lineage: context })
    await screen.getByTestId('relation-header').click()
    expect(context.toggleRelation).toHaveBeenLastCalledWith(0)
    await screen.getByTestId('column-row').nth(1).click()
    expect(context.selectColumn).toHaveBeenLastCalledWith(0, 1)
  })

  it('shows only the shown columns when collapsed', async () => {
    const context = makeContext(Mark.None, [Mark.None, Mark.None], {
      expanded: null,
      shownColumns: new Uint8Array([0, 1])
    })
    const screen = render(RelationNodeFixture, { lineage: context })
    await expect.element(screen.getByTestId('column-row')).toHaveTextContent('amount')
  })

  it('reveals without selecting from the code buttons', async () => {
    const context = makeContext(Mark.None, [Mark.None, Mark.None])
    const screen = render(RelationNodeFixture, { lineage: context })
    await screen.getByTestId('relation-code-button').click()
    expect(context.revealRelation).toHaveBeenCalledWith(0)
    await screen.getByTestId('column-code-button').nth(1).click({ force: true })
    expect(context.revealColumn).toHaveBeenCalledWith(0, 1)
    expect(context.toggleRelation).not.toHaveBeenCalled()
    expect(context.selectColumn).not.toHaveBeenCalled()
  })

  it('applies highlight classes', async () => {
    const context = makeContext(Mark.Selected, [Mark.Related, Mark.Selected])
    const screen = render(RelationNodeFixture, { lineage: context })
    await expect.element(screen.getByTestId('relation-node')).toHaveClass('ring-tertiary-100-900')
    await expect.element(screen.getByTestId('column-row').nth(0)).toHaveClass('bg-tertiary-100-900')
    await expect.element(screen.getByTestId('column-row').nth(1)).toHaveClass('font-semibold')
  })

  it('grays out a node out of the traced lineage', async () => {
    const context = makeContext(Mark.None, [Mark.None, Mark.None], { expanded: null })
    const selected = { ...context, highlight: { ...context.highlight, selection: { relation: 1 } } }
    const screen = render(RelationNodeFixture, { lineage: selected as LineageContext })
    await expect.element(screen.getByTestId('relation-node')).toHaveClass('opacity-60')
  })

  it('shows only the dashed border on a highlighted local view', async () => {
    const context = {
      ...makeContext(Mark.Selected, [Mark.None, Mark.None]),
      graph: { ...graph, kinds: ['local_view'] } as unknown as LineageGraph
    }
    const screen = render(RelationNodeFixture, { lineage: context })
    const node = screen.getByTestId('relation-node')
    await expect.element(node).toHaveClass('border-dashed', 'border-tertiary-100-900')
    await expect.element(node).not.toHaveClass('ring-2')
  })

  it('does not truncate the name of a collapsed node', async () => {
    // The theme sets the font that the node size is measured with.
    document.documentElement.setAttribute('data-theme', 'feldera-modern-theme')
    const longGraph = {
      ...graph,
      names: ['customer_orders_by_region'],
      kinds: ['local_view'],
      hasSelfLoop: new Uint8Array([1])
    } as unknown as LineageGraph
    const texts = measureRelationTexts(
      longGraph,
      await createTextMeasurer(RELATION_NODE_METRICS.headerFont),
      await createTextMeasurer(RELATION_NODE_METRICS.columnFont)
    )
    const { width } = relationNodeSize(longGraph, texts, 0, () => false)
    const context = {
      ...makeContext(Mark.None, [Mark.None, Mark.None], { expanded: null }),
      graph: longGraph
    }
    const screen = render(RelationNodeFixture, { lineage: context, width })
    const name = screen.getByTitle('customer_orders_by_region').element()
    expect(name.scrollWidth).toBeLessThanOrEqual(name.clientWidth)
  })
})
