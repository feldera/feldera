// Browser tests of the token types that the `feldera-sql` tokenizer in `language.ts` emits,
// including the JSON inside connector strings.
import * as monaco from 'monaco-editor'
import { afterEach, beforeAll, describe, expect, it } from 'vitest'
import { FELDERA_SQL_LANGUAGE_ID } from './language'
import { registerFelderaMonaco } from './register'

const PROGRAM = [
  'CREATE TABLE t (id INT, ts TIMESTAMP WITH TIME ZONE) WITH (',
  `  'connectors' = '[{"transport": {"name": "x"}, "q": "a = ''b''"}]'`,
  ');',
  'SELECT COUNT(*) FROM t; -- done'
].join('\n')

let model: monaco.editor.ITextModel | undefined

beforeAll(registerFelderaMonaco)

afterEach(() => model?.dispose())

/** The `[text, token type]` pairs of one line, without the whitespace. */
const tokensOfLine = (lineIndex: number): [string, string][] => {
  const line = PROGRAM.split('\n')[lineIndex]
  const tokens = monaco.editor.tokenize(PROGRAM, FELDERA_SQL_LANGUAGE_ID)[lineIndex]
  return tokens
    .map((token, i): [string, string] => [
      line.slice(token.offset, tokens[i + 1]?.offset),
      token.type
    ])
    .filter(([, type]) => type !== 'white.sql')
}

/** The `[text, token type]` pairs of each line of `text`, without the whitespace. */
const tokenize = (text: string): [string, string][][] =>
  monaco.editor.tokenize(text, FELDERA_SQL_LANGUAGE_ID).map((tokens, lineIndex) => {
    const line = text.split('\n')[lineIndex]
    return tokens
      .map((token, i): [string, string] => [
        line.slice(token.offset, tokens[i + 1]?.offset),
        token.type
      ])
      .filter(([, type]) => !type.startsWith('white'))
  })

describe('feldera-sql tokens', () => {
  it('colors SQL words and embeds JSON in the connectors string', () => {
    model = monaco.editor.createModel(PROGRAM, FELDERA_SQL_LANGUAGE_ID)
    expect(tokensOfLine(0)).toEqual(
      expect.arrayContaining([
        ['CREATE', 'keyword.sql'],
        ['TABLE', 'keyword.sql'],
        ['t', 'identifier.sql'],
        ['INT', 'type.sql'],
        ['TIMESTAMP WITH TIME ZONE', 'type.sql']
      ])
    )
    const connectors = tokensOfLine(1)
    expect(connectors).toEqual(
      expect.arrayContaining([
        [`'connectors'`, 'string.sql'],
        ['=', 'operator.sql'],
        ['"transport"', 'string.key.json'],
        ['"x"', 'string.value.json']
      ])
    )
    // The `''` inside the JSON string does not end it
    expect(connectors).toContainEqual([`"a = ''b''"`, 'string.value.json'])
    expect(connectors.at(-1)).toEqual([`'`, 'string.sql'])
    expect(tokensOfLine(3)).toEqual(
      expect.arrayContaining([
        ['SELECT', 'keyword.sql'],
        ['COUNT', 'predefined.sql'],
        ['-- done', 'comment.sql']
      ])
    )
  })

  it('returns to SQL after a single-line connectors value followed by another property', () => {
    const tokens = tokenize(`WITH ('connectors' = '[{"a": 1}]', 'materialized' = 'true')`)[0]
    expect(tokens).toEqual(
      expect.arrayContaining([
        ['"a"', 'string.key.json'],
        [`'materialized'`, 'string.sql'],
        [`'true'`, 'string.sql'],
        [')', 'delimiter.parenthesis.sql']
      ])
    )
  })

  it('ends a multi-line connectors value on a line that starts with the closing quote', () => {
    const lines = tokenize(`WITH ('connectors' = '[\n  {"a": "b"}\n]')\nSELECT 1`)
    expect(lines[1]).toContainEqual(['"a"', 'string.key.json'])
    expect(lines[2]).toEqual([
      [']', 'delimiter.array.json'],
      [`'`, 'string.sql'],
      [')', 'delimiter.parenthesis.sql']
    ])
    expect(lines[3]).toContainEqual(['SELECT', 'keyword.sql'])
  })

  it('colors the brackets of the embedded JSON with the brackets of the SQL', async () => {
    const container = document.createElement('div')
    container.style.cssText = 'width: 800px; height: 200px; position: absolute; top: 0; left: 0;'
    document.body.appendChild(container)
    const editor = monaco.editor.create(container, {
      model: monaco.editor.createModel(PROGRAM, FELDERA_SQL_LANGUAGE_ID)
    })
    const bracketSpans = () =>
      [...container.querySelectorAll<HTMLElement>('.view-line span span')].filter((span) =>
        /^[{}[\]()]$/.test(span.textContent ?? '')
      )
    try {
      // Every bracket of the program, in the SQL and in the JSON, gets the color of its pair
      await expect.poll(() => bracketSpans().length).toBe(12)
      await expect
        .poll(() =>
          bracketSpans()
            .filter((span) => !span.className.includes('bracket-highlighting-'))
            .map((span) => span.textContent)
        )
        .toEqual([])
    } finally {
      editor.getModel()?.dispose()
      editor.dispose()
      container.remove()
    }
  })
})
