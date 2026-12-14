import { linesDiffComputers } from 'monaco-editor/esm/vs/editor/common/diff/linesDiffComputers.js'

/**
 * A change of the edited text against the original text, in lines of the edited text.
 * `first` and `last` are inclusive.
 * - `added`, `changed`: lines `first` to `last` are new or differ from the original.
 * - `deleted`: the original lines after line `first - 1` are deleted. `first` is `last + 1`,
 *   and `first` is one past the last line if the original lines at the end are deleted.
 */
export type LineChange = { kind: 'added' | 'changed' | 'deleted'; first: number; last: number }

// The diff gives up after this time and returns a coarser result, so that a large file does
// not block the editor on each keystroke
const MAX_DIFF_TIME_MS = 100

/** The lines that differ between `original` and `edited`, as the Monaco diff editor finds them. */
export const computeLineChanges = (original: string, edited: string): LineChange[] => {
  const { changes } = linesDiffComputers
    .getDefault()
    .computeDiff(original.split(/\r?\n/), edited.split(/\r?\n/), {
      ignoreTrimWhitespace: false,
      maxComputationTimeMs: MAX_DIFF_TIME_MS,
      computeMoves: false
    })
  return changes.map(({ original, modified }) => {
    const first = modified.startLineNumber
    const last = modified.endLineNumberExclusive - 1
    const kind =
      original.startLineNumber === original.endLineNumberExclusive
        ? 'added'
        : first > last
          ? 'deleted'
          : 'changed'
    return { kind, first, last }
  })
}
