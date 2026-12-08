/**
 * Checks that `vocabulary.generated.ts` equals the output of `build-sql-vocabulary.ts`. This keeps
 * the words that the SQL editor colors in sync with the SQL reference in `docs.feldera.com/docs/sql`.
 */
import { readFileSync } from 'node:fs'
import { expect, it } from 'vitest'
import { generateVocabularyModule, vocabularyModulePath } from './build-sql-vocabulary'

it('the committed vocabulary matches the SQL reference', () => {
  expect(
    readFileSync(vocabularyModulePath, 'utf8'),
    'Run `bun scripts/felderaSql/build-sql-vocabulary.ts` in js-packages/common-ui'
  ).toBe(generateVocabularyModule())
})
