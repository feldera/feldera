import { usePersistentRect } from 'common-ui'
import { describe, expect, it } from 'vitest'
import { render } from 'vitest-browser-svelte'
import { parseLineage } from '../../functions/lineage/graph'
import type { LineageGraph } from '../../functions/lineage/types'
import { LINEAGE_V1, lineageOf } from '../../test-support/lineage'
import LineageTab from './LineageTab.svelte'

const renderTab = (lineage: LineageGraph | undefined, lineageError: string | undefined) => {
  const rect = usePersistentRect()
  return render(LineageTab, {
    diagramRect: rect,
    lineageRect: rect,
    diagramError: '',
    lineage,
    lineageError
  })
}
const text = (container: HTMLElement) => container.textContent?.trim()

describe('LineageTab', () => {
  it('holds the diagram placeholder for a lineage with relations', () => {
    const { container } = renderTab(
      parseLineage(lineageOf([{ name: 't', kind: 'table' }])),
      undefined
    )
    expect(text(container)).toBe('')
    expect(container.querySelector('.bg-white-dark')).not.toBeNull()
  })

  it('explains a program with no tables or views', () => {
    const empty = parseLineage({ ...LINEAGE_V1, relations: [], columns: [], rows: [] })
    expect(text(renderTab(empty, undefined).container)).toBe('The program has no tables or views.')
  })

  it('shows the reason why the lineage could not be read', () => {
    const { container } = renderTab(undefined, 'Failed to read the lineage: bad JSON')
    expect(text(container)).toBe('Failed to read the lineage: bad JSON')
  })

  it('explains a bundle with no lineage', () => {
    expect(text(renderTab(undefined, undefined).container)).toBe('This bundle has no data lineage.')
  })
})
