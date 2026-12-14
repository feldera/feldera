/**
 * The context drawer: the content it shows and its width.
 */
import { createRawSnippet } from 'svelte'
import { afterEach, describe, expect, it } from 'vitest'
import { useContextDrawer } from './useContextDrawer.svelte'

const snippet = createRawSnippet(() => ({ render: () => '<div></div>' }))
const drawer = useContextDrawer()

afterEach(() => {
  drawer.content = null
})

describe('useContextDrawer', () => {
  it('shows content in a drawer of the given width', () => {
    drawer.show(snippet, { width: 'w-[26rem]' })
    expect(drawer.content).toBe(snippet)
    expect(drawer.width).toBe('w-[26rem]')
  })

  it('resets the width to the default for content that names no width', () => {
    drawer.show(snippet, { width: 'w-[26rem]' })
    drawer.content = snippet
    expect(drawer.width).toBeUndefined()
    drawer.show(snippet, { width: 'w-[26rem]' })
    drawer.show(snippet, {})
    expect(drawer.width).toBeUndefined()
  })

  it('keeps the width while the drawer closes', () => {
    drawer.show(snippet, { width: 'w-[26rem]' })
    drawer.content = null
    expect(drawer.content).toBeNull()
    expect(drawer.width).toBe('w-[26rem]')
  })
})
