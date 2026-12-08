import { describe, expect, it } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import ChangeStream, { type ChangeStreamData } from './ChangeStream.svelte'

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

  it('prepends the time to the banner about skipped records', async () => {
    render(ChangeStream, { changeStream: changeStream(2048), live: true })

    await expect
      .element(page.getByText(`${sinceText} Receiving changes faster than can be displayed.`))
      .toBeInTheDocument()
    await expect.element(page.getByText('Some changes can be missing.')).not.toBeInTheDocument()
  })
})
