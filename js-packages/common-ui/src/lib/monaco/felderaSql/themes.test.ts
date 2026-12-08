import * as monaco from 'monaco-editor'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { FELDERA_SQL_LANGUAGE_ID } from './language'
import { registerFelderaMonaco } from './register'
import { FELDERA_DARK_THEME, FELDERA_LIGHT_THEME, felderaMonacoThemes } from './themes'

// Selection colours must keep the source range clearly visible on top of the editor
// background (issue #6404). The first block pins the theme data; the second mounts a real
// Monaco editor in the browser to confirm the registered theme actually paints the selection
// in the expected colour, not just the data we hand to `defineTheme`.

const HIGHLIGHT_LIGHT = '#add6ff90'
const HIGHLIGHT_DARK = '#264f7890'

describe('feldera monaco theme data', () => {
  const themes = felderaMonacoThemes()

  it('names the themes feldera-light and feldera-dark', () => {
    expect(FELDERA_LIGHT_THEME).toBe('feldera-light')
    expect(FELDERA_DARK_THEME).toBe('feldera-dark')
    expect(Object.keys(themes)).toEqual([FELDERA_LIGHT_THEME, FELDERA_DARK_THEME])
  })

  it('overrides `editor.inactiveSelectionBackground` for both bases', () => {
    expect(themes[FELDERA_LIGHT_THEME]?.base).toBe('vs')
    expect(themes[FELDERA_DARK_THEME]?.base).toBe('vs-dark')
    expect(themes[FELDERA_LIGHT_THEME]?.colors?.['editor.inactiveSelectionBackground']).toBe(
      HIGHLIGHT_LIGHT
    )
    expect(themes[FELDERA_DARK_THEME]?.colors?.['editor.inactiveSelectionBackground']).toBe(
      HIGHLIGHT_DARK
    )
  })

  it('colors SQL strings and JSON keys from the palette', () => {
    expect(themes[FELDERA_LIGHT_THEME]?.rules).toContainEqual({
      token: 'string.sql',
      foreground: '#5B6B22'
    })
    expect(themes[FELDERA_DARK_THEME]?.rules).toContainEqual({
      token: 'string.key.json',
      foreground: '#9DC0D4'
    })
  })
})

describe('feldera-light selection rendering (live monaco)', () => {
  let container: HTMLDivElement
  let editor: monaco.editor.IStandaloneCodeEditor

  beforeEach(() => {
    registerFelderaMonaco()
    container = document.createElement('div')
    container.style.cssText = 'width: 800px; height: 200px; position: absolute; top: 0; left: 0;'
    document.body.appendChild(container)
    editor = monaco.editor.create(container, {
      value: 'select 1 from t',
      language: FELDERA_SQL_LANGUAGE_ID,
      theme: FELDERA_LIGHT_THEME,
      automaticLayout: false,
      minimap: { enabled: false },
      readOnly: true
    })
    editor.layout({ width: 800, height: 200 })
  })

  afterEach(() => {
    editor.dispose()
    container.remove()
  })

  /** Convert `#rrggbbaa` to the `rgb(r, g, b)` / `rgba(r, g, b, a)` form `getComputedStyle`
   *  returns. Browsers normalise inline colours to that representation, so a string compare
   *  against the registered hex needs this bridge. */
  function expectedRgba(hex: string): string {
    const r = parseInt(hex.slice(1, 3), 16)
    const g = parseInt(hex.slice(3, 5), 16)
    const b = parseInt(hex.slice(5, 7), 16)
    const a = parseInt(hex.slice(7, 9), 16) / 255
    return `rgba(${r}, ${g}, ${b}, ${Number(a.toFixed(2))})`
  }

  it('paints the inactive selection in HIGHLIGHT_LIGHT', async () => {
    editor.setSelection(new monaco.Selection(1, 1, 1, 7))
    ;(document.activeElement as HTMLElement | null)?.blur()
    // Monaco draws selection overlays on the next animation frame; the theme colour is
    // injected via a stylesheet rule, not an inline style, so we read `getComputedStyle`.
    await new Promise((r) => requestAnimationFrame(() => r(null)))

    const overlay = container.querySelector<HTMLElement>('.view-overlays .selected-text')
    expect(overlay, 'selected-text overlay should be rendered').not.toBeNull()
    const bg = getComputedStyle(overlay!).backgroundColor
    expect(bg).toBe(expectedRgba(HIGHLIGHT_LIGHT))
  })
})
