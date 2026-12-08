/**
 * The `feldera-light` and `feldera-dark` Monaco themes. They give the token types that
 * `language.ts` and `json.ts` emit their colors, and set the colors of the editor itself.
 */
import type { editor } from 'monaco-editor'
import { getThemeColor } from '../../themeColor'

export const FELDERA_LIGHT_THEME = 'feldera-light'
export const FELDERA_DARK_THEME = 'feldera-dark'

/** Token colors as `[light, dark]` pairs. */
const palette = {
  keyword: ['#2F5D73', '#9DC0D4'],
  type: ['#7A6A45', '#D4C59E'],
  string: ['#5B6B22', '#BFC27A'],
  constant: ['#A1501F', '#E7A06E'],
  function: ['#3B3935', '#F2F0EA'],
  jsonKey: ['#2F5D73', '#9DC0D4'],
  comment: ['#76726A', '#8E8A82'],
  operator: ['#625E58', '#B8B3AA'],
  identifier: ['#3B3935', '#E4E1D9']
} as const

type PaletteColor = keyof typeof palette

/** Monaco token names, as the tokenizers emit them, with the palette color each one gets. */
const tokenColors: [PaletteColor, string[]][] = [
  ['keyword', ['keyword', 'keyword.sql']],
  ['type', ['type', 'type.sql']],
  ['string', ['string', 'string.sql', 'string.value.json']],
  ['constant', ['number', 'number.hex', 'number.json', 'constant', 'keyword.json']],
  ['function', ['predefined', 'predefined.sql']],
  ['jsonKey', ['string.key.json']],
  ['operator', ['operator', 'operator.sql', 'delimiter']],
  ['identifier', ['', 'identifier', 'identifier.quote']]
]

const tokenRules = (mode: 0 | 1): editor.ITokenThemeRule[] => [
  ...tokenColors.flatMap(([color, tokens]) =>
    tokens.map((token) => ({ token, foreground: palette[color][mode] }))
  ),
  { token: 'comment', foreground: palette.comment[mode], fontStyle: 'italic' }
]

const DARK_BACKGROUND_VARIABLE = '--body-background-color-dark'

/** The dark-mode page background, if the page's styles define it. */
const darkBackgroundColor = () =>
  getComputedStyle(document.body).getPropertyValue(DARK_BACKGROUND_VARIABLE).trim()
    ? getThemeColor(DARK_BACKGROUND_VARIABLE).format('hex')
    : undefined

/**
 * The themes of every Monaco editor of the Feldera frontends. Reads the page's CSS variables,
 * so call it once the page's styles are in place.
 */
export function felderaMonacoThemes(): Record<string, editor.IStandaloneThemeData> {
  const darkBackground = darkBackgroundColor()
  return {
    [FELDERA_LIGHT_THEME]: {
      base: 'vs',
      inherit: true,
      rules: tokenRules(0),
      colors: {
        'editor.foreground': palette.identifier[0],
        // White, like the panel it sits in, rather than the tinted page behind the panel.
        'editor.background': '#ffffff',
        // More visible selection when the editor is not focused
        'editor.inactiveSelectionBackground': '#add6ff90',
        // Mark the cursor's line with a faint fill instead of Monaco's border above and below it
        'editor.lineHighlightBackground': '#f5f5f5',
        'editor.lineHighlightBorder': '#00000000',
        // Faint scrollbar and minimap sliders that darken on hover, instead of solid grey blocks
        'scrollbarSlider.background': '#00000014',
        'scrollbarSlider.hoverBackground': '#00000029',
        'scrollbarSlider.activeBackground': '#00000038',
        'minimapSlider.background': '#0000000d',
        'minimapSlider.hoverBackground': '#0000001a',
        'minimapSlider.activeBackground': '#00000024',
        'scrollbar.shadow': '#00000000'
      }
    },
    [FELDERA_DARK_THEME]: {
      base: 'vs-dark',
      inherit: true,
      rules: tokenRules(1),
      colors: {
        'editor.foreground': palette.identifier[1],
        ...(darkBackground && { 'editor.background': darkBackground }),
        'editor.inactiveSelectionBackground': '#264f7890',
        'editor.lineHighlightBackground': '#ffffff0a',
        'editor.lineHighlightBorder': '#00000000',
        'scrollbarSlider.background': '#ffffff1a',
        'scrollbarSlider.hoverBackground': '#ffffff2e',
        'scrollbarSlider.activeBackground': '#ffffff3d',
        'minimapSlider.background': '#ffffff0f',
        'minimapSlider.hoverBackground': '#ffffff1c',
        'minimapSlider.activeBackground': '#ffffff26',
        'scrollbar.shadow': '#00000000'
      }
    }
  }
}
