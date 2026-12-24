import { describe, expect, it } from 'vitest'
import { lineageLocationOf, lineageUrl } from './lineageLocation.ts'

const base = new URL('https://host/pipelines/p/?keep=1#program.sql:1:1')

describe('lineage location', () => {
  it('survives a round trip through the URL, also with special characters', () => {
    const location = {
      at: 'my "view" & more',
      column: 'a=b',
      selected: 'été',
      selectedColumn: '#1',
      side: 'down' as const,
      all: true,
      browse: 'local_view' as const
    }
    expect(lineageLocationOf(lineageUrl(base, location))).toEqual(location)
  })

  it('goes back to the code, and keeps the other parameters', () => {
    const url = lineageUrl(lineageUrl(base, { at: 't' }), null)
    expect(url.href).toBe('https://host/pipelines/p/?keep=1')
    expect(lineageLocationOf(url)).toBeNull()
  })

  it('ignores values that it does not know', () => {
    const url = new URL('https://host/?view=lineage&side=left&browse=x')
    expect(lineageLocationOf(url)).toMatchObject({ side: undefined, browse: undefined })
  })
})
