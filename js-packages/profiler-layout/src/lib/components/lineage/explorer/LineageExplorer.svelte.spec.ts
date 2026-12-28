import { tick } from 'svelte'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'
import { parseLineage } from '../../../functions/lineage/graph'
import { connector, lineageOf } from '../../../test-support/lineage'
import type { LineageLocation } from './explorerState.svelte'
import LineageExplorerFixture from './LineageExplorerFixture.svelte'

const code = `CREATE TABLE orders (price INT);
CREATE VIEW revenue AS SELECT price AS total FROM clean;`

/** orders -> clean -> revenue -> report. `other` has no connection to them. */
const graph = () => {
  const lineage = lineageOf([
    {
      name: 'orders',
      kind: 'table',
      columns: [['price', []]],
      connectors: [connector('feed', 'kafka_input', 'kafka://host/orders', 'kafka://host')]
    },
    { name: 'clean', kind: 'local_view', columns: [['price', [[0, 0]]]] },
    { name: 'revenue', kind: 'view', columns: [['total', [[1, 0]]]] },
    { name: 'report', kind: 'view', columns: [['sum', [[2, 0]]]] },
    { name: 'other', kind: 'table', columns: [['price', []]] }
  ])
  lineage.relations[2].span = [2, 13, 0, 7]
  return parseLineage(lineage)
}

const setup = (initial: LineageLocation = {}) => {
  const calls = { onlocation: vi.fn(), onrevealspan: vi.fn(), onexport: vi.fn() }
  render(LineageExplorerFixture, { graph: graph(), code, initial, ...calls })
  return calls
}
const all = (testid: string) => [
  ...document.querySelectorAll<HTMLElement>(`[data-testid="${testid}"]`)
]
const byText = (testid: string, text: string) =>
  all(testid).find((element) => element.textContent?.includes(text))!
const click = async (element: HTMLElement, type = 'click') => {
  element.dispatchEvent(new MouseEvent(type, { bubbles: true }))
  await tick()
}
const nodes = () => all('btn-lineage-node').map((n) => n.dataset.relation)
const node = (name: string) => all('btn-lineage-node').find((n) => n.dataset.relation === name)!
const summary = () => all('box-lineage-summary')[0]?.textContent?.trim()
const last = (calls: ReturnType<typeof setup>) => calls.onlocation.mock.lastCall![0]

describe('LineageExplorer', () => {
  beforeEach(() => localStorage.clear())

  it('opens on the tables and the output views, and hides the views between them', () => {
    setup()
    expect(nodes().sort()).toEqual(['orders', 'other', 'report', 'revenue'])
    expect(summary()).toContain('This pipeline turns 2 tables into 2 output views.')
    expect(all('box-lineage-panel')).toEqual([])
  })

  it('says on each overview card how much it feeds or uses, and only there', async () => {
    setup()
    const subtitle = (name: string) => node(name).querySelector('small')!.textContent
    expect(subtitle('orders')).toBe('Feeds 2 of 2 · Kafka')
    expect(subtitle('other')).toBe('Feeds 0 of 2')
    expect(subtitle('report')).toBe('Uses 1 of 2 tables')
    await click(node('orders'), 'dblclick')
    expect(subtitle('orders')).toBe('Table · Kafka')
  })

  it('counts the views between that a hover lights, and only during the hover', async () => {
    setup()
    const title = () => all('box-lineage-hub-title')[0].textContent?.trim()
    const hover = async (element: HTMLElement) => {
      element.dispatchEvent(new PointerEvent('pointerover', { bubbles: true }))
      await tick()
    }
    expect(title()).toBe('1 intermediate view')
    await hover(node('orders'))
    expect(title()).toBe('1 of 1 intermediate view')
    await hover(node('other'))
    expect(title()).toBe('0 of 1 intermediate view')
    await hover(all('box-lineage-hub-title')[0])
    expect(title()).toBe('1 intermediate view')
    // The marks only show the state of the cards.
    await hover(document.querySelector('.lin-marks rect')!)
    expect(title()).toBe('1 intermediate view')
  })

  it('zooms with the wheel and with a pinch, and moves sideways with Ctrl or Cmd', async () => {
    setup()
    const canvas = all('box-lineage-canvas')[0]
    const world = document.querySelector<HTMLElement>('.lin-world')!
    await vi.waitFor(() => expect(world.style.visibility).toBe('visible'))
    const view = () => {
      const [x, y, zoom] = world.style.transform.match(/-?[\d.]+(e-?\d+)?/g)!.map(Number)
      return { x, y, zoom }
    }
    const wheel = async (options: WheelEventInit) => {
      const before = view()
      const event = new WheelEvent('wheel', { bubbles: true, cancelable: true, ...options })
      canvas.dispatchEvent(event)
      await tick()
      const after = view()
      return {
        x: Math.round(after.x - before.x),
        y: Math.round(after.y - before.y),
        zoom: Math.sign(after.zoom - before.zoom)
      }
    }
    expect((await wheel({ deltaY: 50 })).zoom).toBe(-1)
    expect((await wheel({ deltaY: -50 })).zoom).toBe(1)
    // A pinch sends `ctrlKey` with no key down.
    expect((await wheel({ deltaY: 5, ctrlKey: true })).zoom).toBe(-1)
    const sideways = { x: -50, y: 0, zoom: 0 }
    expect(await wheel({ deltaY: 50, metaKey: true })).toEqual(sideways)
    expect(await wheel({ deltaX: 50 })).toEqual(sideways)
    document.body.dispatchEvent(
      new KeyboardEvent('keydown', { key: 'Control', ctrlKey: true, bubbles: true })
    )
    expect(await wheel({ deltaY: 50, ctrlKey: true })).toEqual(sideways)
    document.body.dispatchEvent(new KeyboardEvent('keyup', { key: 'Control', bubbles: true }))
    expect((await wheel({ deltaY: 5, ctrlKey: true })).zoom).toBe(-1)
  })

  it('selects in place with a click, and shows the lineage of the item with a double click', async () => {
    const calls = setup({ at: 'revenue' })
    await click(node('clean'))
    expect(last(calls)).toMatchObject({ at: 'revenue', selected: 'clean' })
    expect(all('box-lineage-panel-title')[0].textContent).toContain('clean')
    expect(all('box-lineage-panel')[0].textContent).toContain('1 step up from revenue')
    await click(node('clean'), 'dblclick')
    expect(last(calls).at).toBe('clean')
    expect(last(calls).selected).toBeUndefined()
    // The graph keeps the place where the user was.
    expect(nodes()).toContain('revenue')
    expect(node('revenue').closest('.lin-node')!.textContent).toContain('Previous')
  })

  it('adds an item of the panel to the graph with its route', async () => {
    setup({ at: 'report' })
    expect(nodes().sort()).toEqual(['report', 'revenue'])
    await click(byText('btn-lineage-panel-item', 'orders'))
    expect(nodes().sort()).toEqual(['clean', 'orders', 'report', 'revenue'])
    await click(all('btn-lineage-tidy')[0])
    expect(nodes().sort()).toEqual(['report', 'revenue'])
  })

  it('shows the path of a column, and goes back one level at a time with Escape', async () => {
    const calls = setup({ at: 'revenue' })
    await click(byText('btn-lineage-column', 'total'))
    expect(last(calls)).toMatchObject({ at: 'revenue', column: 'total' })
    expect(nodes().sort()).toEqual(['clean', 'orders', 'report', 'revenue'])
    expect(summary()).toBe(
      'total is calculated from 1 source column. A change to it can affect 1 view.'
    )
    const pressEscape = async () => {
      document.body.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }))
      await tick()
    }
    await pressEscape()
    expect(last(calls)).toMatchObject({ at: 'revenue', column: undefined })
    await pressEscape()
    expect(last(calls).at).toBeUndefined()
  })

  it('finds a column, and the tables of a connector', async () => {
    const calls = setup()
    const input = all('input-lineage-search')[0] as HTMLInputElement
    const search = async (text: string) => {
      input.focus()
      input.value = text
      input.dispatchEvent(new InputEvent('input', { bubbles: true }))
      await tick()
      return all('btn-lineage-hit')
    }
    const byConnector = await search('kafka://host')
    expect(byConnector.map((hit) => hit.textContent?.trim().split(/\s+/)[0])).toEqual(['orders'])
    await click((await search('total'))[0])
    expect(last(calls)).toMatchObject({ at: 'revenue', column: 'total' })
  })

  it('shows the whole SQL statement, and opens it in the code', async () => {
    const calls = setup({ at: 'revenue', side: 'sql' })
    expect(document.querySelector('pre')!.textContent).toBe(code.split('\n')[1])
    await click(all('btn-lineage-open-code')[0])
    expect(calls.onrevealspan).toHaveBeenCalledOnce()
  })

  it('remembers that the summary is hidden', async () => {
    setup()
    await click(all('btn-lineage-summary')[0])
    expect(summary()).toBeUndefined()
    document.body.replaceChildren()
    setup()
    expect(summary()).toBeUndefined()
  })

  it('says that a link points to something that is not in the program', () => {
    setup({ at: 'gone' })
    expect(summary()).toContain('gone is not in the compiled program.')
  })

  it('exports the item of the panel, or everything on the overview', async () => {
    const calls = setup()
    await click(all('btn-lineage-export')[0])
    expect(calls.onexport).toHaveBeenLastCalledWith(null)
    await click(node('revenue'))
    await click(all('btn-lineage-export')[0])
    expect(calls.onexport).toHaveBeenLastCalledWith({ relation: 2, column: null })
  })
})
