import { describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import ChangeStream, { type ChangeStreamData } from './ChangeStream.svelte'

const nextFrame = () => new Promise<void>((resolve) => requestAnimationFrame(() => resolve()))

const since = new Date(2026, 11, 8, 13, 40, 12)
const sinceText = `Changes since ${since.toLocaleTimeString()}.`

const changeStream = (totalSkippedBytes = 0): ChangeStreamData => ({
  rows: [
    { relationName: 't1', columns: [] },
    { insert: { c1: 1 }, previewSlice: '' }
  ],
  headers: [0],
  totalSkippedBytes,
  since
})

describe('ChangeStream.svelte', () => {
  it('says since when the changes are shown and that some can be missing', async () => {
    render(ChangeStream, { changeStream: changeStream() })

    await expect
      .element(page.getByText(`${sinceText} Some changes can be missing.`))
      .toBeInTheDocument()
  })

  it('says it receives live data when live', async () => {
    render(ChangeStream, { changeStream: changeStream(), live: true })

    await expect
      .element(page.getByText(`${sinceText} Receiving live data. Some changes can be missing.`))
      .toBeInTheDocument()
  })

  it('stops saying it receives live data while scrolled up, and says it again at the bottom', async () => {
    const target = document.createElement('div')
    target.style.cssText = 'display: flex; height: 300px'
    document.body.appendChild(target)
    const onScrollPausedChange = vi.fn()
    const insert = { insert: { c1: 1 }, previewSlice: '' }
    const screen = render(ChangeStream, {
      target,
      props: {
        changeStream: {
          ...changeStream(),
          rows: [changeStream().rows[0], ...Array(100).fill(insert)]
        },
        live: true,
        onScrollPausedChange
      }
    } as any)
    const scroll = screen.getByTestId('box-changestream-scroll').element()

    // Mounting scrolls to the bottom over two animation frames, so scroll up only after them
    await nextFrame()
    await nextFrame()
    scroll.scrollTop = 0
    await expect.element(page.getByText('Receiving live data.')).not.toBeInTheDocument()
    expect(onScrollPausedChange).toHaveBeenLastCalledWith(true)

    scroll.scrollTop = scroll.scrollHeight
    await expect.element(page.getByText('Receiving live data.')).toBeInTheDocument()
    expect(onScrollPausedChange).toHaveBeenLastCalledWith(false)
    target.remove()
  })

  it('prepends the time to the banner about skipped records', async () => {
    render(ChangeStream, { changeStream: changeStream(2048), live: true })

    await expect
      .element(page.getByText(`${sinceText} Receiving changes faster than can be displayed.`))
      .toBeInTheDocument()
    await expect.element(page.getByText('Some changes can be missing.')).not.toBeInTheDocument()
  })
})
