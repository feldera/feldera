/**
 * The `feldera-sql` Monarch tokenizer, which colors Feldera SQL in Monaco editors. The word lists
 * come from `vocabulary.generated.ts`. `json.ts` colors the JSON inside connector strings, and
 * `register.ts` registers both tokenizers with Monaco.
 */
import type { languages } from 'monaco-editor'
import { FELDERA_SQL_JSON_LANGUAGE_ID } from './json'
import { SQL_CONSTANTS, SQL_KEYWORDS, SQL_TYPES } from './vocabulary.generated'

export const FELDERA_SQL_LANGUAGE_ID = 'feldera-sql'

/** Table and view properties whose string value is a JSON document. */
const JSON_PROPERTY_KEYS = ['connectors']

/** Words that are followed by the name of the object they declare or refer to. */
const OBJECT_KEYWORDS = [
  'AGGREGATE',
  'AS',
  'FUNCTION',
  'INDEX',
  'INTO',
  'ON',
  'REFERENCES',
  'TABLE',
  'TYPE',
  'VIEW',
  'WITH'
]

const brackets = [
  { open: '(', close: ')' },
  { open: '[', close: ']' }
]

export const felderaSqlLanguageConfiguration: languages.LanguageConfiguration = {
  comments: { lineComment: '--', blockComment: ['/*', '*/'] },
  brackets: [
    ['(', ')'],
    ['[', ']']
  ],
  autoClosingPairs: [
    ...brackets,
    { open: '"', close: '"', notIn: ['string', 'comment'] },
    { open: "'", close: "'", notIn: ['string', 'comment'] }
  ],
  surroundingPairs: [...brackets, { open: '"', close: '"' }, { open: "'", close: "'" }]
}

/**
 * Tokenizer of the Feldera SQL dialect. A SQL string that is the value of a property in
 * `JSON_PROPERTY_KEYS` is tokenized by the JSON tokenizer in `json.ts`.
 *
 * The tokenizer colors words by their spelling alone. A semantic token provider must color
 * words that depend on context.
 */
export const felderaSqlMonarch: languages.IMonarchLanguage = {
  defaultToken: '',
  tokenPostfix: '.sql',
  ignoreCase: true,

  keywords: SQL_KEYWORDS,
  types: SQL_TYPES,
  constants: SQL_CONSTANTS,
  objectKeywords: OBJECT_KEYWORDS,

  brackets: [
    { open: '[', close: ']', token: 'delimiter.square' },
    { open: '(', close: ')', token: 'delimiter.parenthesis' }
  ],

  tokenizer: {
    root: [
      { include: '@whitespace' },

      [new RegExp(`'(?:${JSON_PROPERTY_KEYS.join('|')})'`), { token: 'string', next: '@jsonKey' }],

      // Binary strings (`X'1F'`), Unicode strings (`U&'\0041'`) and ordinary strings
      [/(?:x|u&)?'/, { token: 'string', next: '@string' }],
      [/(?:u&)?"(?:[^"]|"")*"/, 'identifier.quote'],

      [/(?:timestamp|time)\s+with(?:out)?\s+time\s+zone\b/, 'type'],
      [/character\s+varying\b/, 'type'],
      [/(?:tinyint|smallint|integer|int|bigint)\s+unsigned\b/, 'type'],

      // A word followed by a parenthesis is a function call, unless the tokenizer knows the word.
      [
        /[a-z_]\w*(?=\s*\()/,
        {
          cases: {
            '@types': 'type',
            '@constants': 'constant',
            '@keywords': 'keyword',
            '@default': 'predefined'
          }
        }
      ],
      [
        /[a-z_]\w*/,
        {
          cases: {
            '@objectKeywords': { token: 'keyword', next: '@objectName' },
            '@types': 'type',
            '@constants': 'constant',
            '@keywords': 'keyword',
            '@default': 'identifier'
          }
        }
      ],

      [/0x[0-9a-f]+/, 'number.hex'],
      [/(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?/, 'number'],

      [/[;,.]/, 'delimiter'],
      [/[()[\]]/, '@brackets'],
      [/[<>=!%&+|~^:@#?]+|[*/-]/, 'operator']
    ],

    whitespace: [
      [/\s+/, 'white'],
      [/--.*/, 'comment'],
      [/\/\*/, 'comment', '@comment']
    ],

    comment: [
      [/[^/*]+/, 'comment'],
      [/\*\//, 'comment', '@pop'],
      [/[/*]/, 'comment']
    ],

    // `''` is the escape of a quote in a SQL string
    string: [
      [/[^']+/, 'string'],
      [/''/, 'string'],
      [/'/, { token: 'string', next: '@pop' }]
    ],

    // The name after an object keyword is a name even if a parenthesis follows it, as in
    // `CREATE TABLE t (`.
    objectName: [
      { include: '@whitespace' },
      [
        /[a-z_]\w*/,
        {
          cases: {
            '@types': { token: '@rematch', next: '@pop' },
            '@constants': { token: '@rematch', next: '@pop' },
            '@keywords': { token: '@rematch', next: '@pop' },
            '@default': { token: 'identifier', next: '@pop' }
          }
        }
      ],
      [/./, { token: '@rematch', next: '@pop' }]
    ],

    // The states `jsonKey`, `jsonValue` and `jsonString` follow the JSON property key until the
    // end of its string value: `'connectors'` `=` `'[...]'`.
    jsonKey: [
      { include: '@whitespace' },
      [/=/, { token: 'operator', switchTo: '@jsonValue' }],
      [/./, { token: '@rematch', next: '@pop' }]
    ],

    jsonValue: [
      { include: '@whitespace' },
      [
        /'/,
        { token: 'string', switchTo: '@jsonString', nextEmbedded: FELDERA_SQL_JSON_LANGUAGE_ID }
      ],
      [/./, { token: '@rematch', next: '@pop' }]
    ],

    // Monarch searches for this rule in the rest of the line to find the end of the embedded
    // JSON. The lookbehind therefore counts the quotes before the match. A quote that is not
    // part of a `''` pair ends the string. A line never starts in the middle of a `''` pair,
    // so counting from the start of the line is correct.
    jsonString: [
      [/(?<=^(?:[^']|'')*)'(?!')/, { token: 'string', next: '@pop', nextEmbedded: '@pop' }]
    ]
  }
}
