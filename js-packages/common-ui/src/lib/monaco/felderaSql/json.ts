import type { languages } from 'monaco-editor'

/**
 * The Monaco language id that colors the JSON inside a SQL string, such as the value of
 * `'connectors' = '...'` in a table definition. The `feldera-sql` tokenizer in `language.ts`
 * switches to this language inside such strings.
 *
 * Feldera defines its own JSON tokenizer, and does not use Monaco's built-in `json`, because
 * Monaco loads `json` lazily, when the first model needs it. If a SQL model is created before that load finishes, the embedded JSON
 * tokens change while Monaco computes the bracket pairs. Monaco then keeps the SQL brackets
 * and the JSON braces get no bracket-pair color. This language is available when the model is
 * created, so the tokens never change.
 */
export const FELDERA_SQL_JSON_LANGUAGE_ID = 'feldera-sql-json'

export const felderaSqlJsonLanguageConfiguration: languages.LanguageConfiguration = {
  brackets: [
    ['{', '}'],
    ['[', ']']
  ]
}

/**
 * Monarch tokenizer for this JSON. It only colors tokens and does not check that the JSON is
 * valid. It emits the token names of Monaco's `json` language, which the themes color.
 */
export const felderaSqlJsonMonarch: languages.IMonarchLanguage = {
  defaultToken: '',
  tokenPostfix: '.json',

  brackets: [
    { open: '{', close: '}', token: 'delimiter.bracket' },
    { open: '[', close: ']', token: 'delimiter.array' }
  ],

  tokenizer: {
    root: [
      [/\s+/, 'white'],
      [/"(?:[^"\\]|\\.)*"(?=\s*:)/, 'string.key'],
      [/"(?:[^"\\]|\\.)*"/, 'string.value'],
      [/-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/, 'number'],
      [/true|false|null/, 'keyword'],
      [/[{}[\]]/, '@brackets'],
      [/[,:]/, 'delimiter']
    ]
  }
}
