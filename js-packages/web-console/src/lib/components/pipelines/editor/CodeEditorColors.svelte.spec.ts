/**
 * Screenshot tests of the web console SQL editor, rendered through `CodeEditorFixture`, in the
 * light and dark themes. They fail on any change to the editor font or
 * to the colors of the `feldera-sql` tokens. The color assertions next to each screenshot
 * say which color or font changed.
 */
import { afterEach, describe, expect, it } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import { useDarkMode } from '#lib/compositions/useDarkMode.svelte.ts'
import { useSkeletonTheme } from '#lib/compositions/useSkeletonTheme.svelte.ts'
import CodeEditorFixture from './CodeEditorFixture.svelte'

const SQL = `-- Ingest orders, then roll them up
/* Block comment,
   over two lines */
CREATE TABLE orders (
  id BIGINT NOT NULL PRIMARY KEY,
  "Customer Name" VARCHAR(5),
  note VARCHAR DEFAULT 'it''s ok',
  placed_at TIMESTAMP WITH TIME ZONE,
  amount DECIMAL(10, 2) DEFAULT 0.5,
  shipped BOOLEAN DEFAULT TRUE,
  coupon VARCHAR DEFAULT NULL
) WITH (
  'connectors' = '[{
    "transport": {
      "name": "datagen",
      "config": {"plan": [{"limit": 5}]}
    },
    "n": 1,
    "b": true,
    "q": "x = ''y''"
  }]'
);

CREATE VIEW big_orders AS
SELECT id, COUNT(*) AS n, SUM(amount) + 1 AS total
FROM orders
WHERE amount >= 100 AND note <> 'none'
GROUP BY id;
`

const palette = {
  light: {
    keyword: '#2F5D73',
    type: '#7A6A45',
    string: '#5B6B22',
    constant: '#A1501F',
    function: '#3B3935',
    jsonKey: '#2F5D73',
    comment: '#76726A',
    operator: '#625E58',
    identifier: '#3B3935'
  },
  dark: {
    keyword: '#9DC0D4',
    type: '#D4C59E',
    string: '#BFC27A',
    constant: '#E7A06E',
    function: '#F2F0EA',
    jsonKey: '#9DC0D4',
    comment: '#8E8A82',
    operator: '#B8B3AA',
    identifier: '#E4E1D9'
  }
}

const toRgb = (hex: string) => {
  const [r, g, b] = [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16))
  return `rgb(${r}, ${g}, ${b})`
}

/** The editor's token spans that hold exactly `text`, ignoring surrounding whitespace. Monaco renders spaces as no-break spaces. */
const tokens = (container: HTMLElement, text: string) =>
  [...container.querySelectorAll<HTMLElement>('.view-lines .view-line span span')].filter(
    (span) => span.textContent?.replaceAll('\u00a0', ' ').trim() === text
  )

const colorOf = (container: HTMLElement, text: string) => {
  const span = tokens(container, text)[0]
  return span ? getComputedStyle(span).color : undefined
}

const renderEditor = async (theme: 'light' | 'dark') => {
  await page.viewport(1400, 1000)
  useSkeletonTheme().current = 'feldera-modern-theme'
  useDarkMode().current = theme
  document.documentElement.classList.toggle('dark', theme === 'dark')
  const { container } = render(CodeEditorFixture, { code: SQL, class: 'h-200 w-200' })
  const colors = palette[theme]

  await expect
    .poll(() => container.querySelector('.view-lines')?.textContent, { timeout: 15_000 })
    .toContain('CREATE')
  await document.fonts.ready
  await expect.poll(() => document.fonts.check('13px "Geist Mono Variable"')).toBe(true)
  // The embedded JSON is tokenized after the SQL, so wait for its first key to get its color.
  await expect
    .poll(() => colorOf(container, '"transport"'), { timeout: 8_000 })
    .toBe(toRgb(colors.jsonKey))
  // Monaco colorizes bracket pairs after tokenization, and the braces of the embedded JSON last.
  await expect
    .poll(
      () =>
        [...container.querySelectorAll<HTMLElement>('.view-line span span')]
          .filter((span) => /^[{}]$/.test(span.textContent ?? ''))
          .filter((span) => !span.className.includes('bracket-highlighting-'))
          .map((span) => span.parentElement?.textContent),
      { timeout: 8_000 }
    )
    .toEqual([])
  // Monaco remeasures after the font loads; wait until two frames pass without change.
  await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)))

  // A focused editor shows a blinking cursor. Hide it in case the editor has focus.
  const style = document.createElement('style')
  style.textContent =
    '.monaco-editor .cursors-layer { display: none !important } * { caret-color: transparent !important }'
  style.dataset.testStyle = 'code-editor-colors'
  document.head.append(style)
  return { container, colors }
}

afterEach(() => {
  document.documentElement.classList.remove('dark')
  useDarkMode().current = 'light'
  document.head
    .querySelectorAll('style[data-test-style="code-editor-colors"]')
    .forEach((s) => s.remove())
})

describe.each(['light', 'dark'] as const)('SQL editor colors, %s theme', (theme) => {
  // Any change of a pixel color fails. The default threshold accepts a one-step color change.
  const screenshotOptions = {
    comparatorOptions: { threshold: 0, allowedMismatchedPixels: 0 },
    timeout: 15_000
  }

  it('uses the palette colors for every kind of token', async () => {
    const { container, colors } = await renderEditor(theme)
    const expected: [string, string, string][] = [
      ['keyword', 'CREATE', colors.keyword],
      ['keyword', 'WITH', colors.keyword],
      ['type', 'BIGINT', colors.type],
      ['type', 'VARCHAR', colors.type],
      ['string', "'it''s ok'", colors.string],
      ['number', '0.5', colors.constant],
      ['constant', 'TRUE', colors.constant],
      ['constant', 'NULL', colors.constant],
      ['function', 'COUNT', colors.function],
      ['comment', '-- Ingest orders, then roll them up', colors.comment],
      ['operator', '>=', colors.operator],
      ['identifier', 'orders', colors.identifier],
      ['quoted identifier', '"Customer Name"', colors.identifier],
      ['JSON key', '"transport"', colors.jsonKey],
      ['JSON string', '"datagen"', colors.string],
      ['JSON number', '1', colors.constant],
      ['JSON literal', 'true', colors.constant]
    ]
    for (const [kind, text, hex] of expected) {
      expect(colorOf(container, text), `${kind} ${text}`).toBe(toRgb(hex))
    }
  })

  it('renders the code in Geist Mono', async () => {
    const { container } = await renderEditor(theme)
    const fontFamily = getComputedStyle(container.querySelector('.view-lines')!).fontFamily
    expect(fontFamily).toContain('Geist Mono Variable')
  })

  it('matches the screenshot', async () => {
    await renderEditor(theme)
    await expect
      .element(page.elementLocator(document.querySelector('.monaco-editor')!))
      .toMatchScreenshot(`sql-${theme}`, screenshotOptions)
  })
})
