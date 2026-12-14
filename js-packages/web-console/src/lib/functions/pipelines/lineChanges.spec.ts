import { describe, expect, it } from 'vitest'
import { computeLineChanges, type LineChange } from './lineChanges'

const added = (first: number, last = first): LineChange => ({ kind: 'added', first, last })
const changed = (first: number, last = first): LineChange => ({ kind: 'changed', first, last })
// A deletion marks the line after the deleted lines, so `last` is `first - 1`
const deleted = (first: number): LineChange => ({ kind: 'deleted', first, last: first - 1 })

describe('computeLineChanges', () => {
  it.each([
    ['equal texts', 'a\nb\nc', 'a\nb\nc', []],
    ['the deletion of the first line', 'a\nb\nc', 'b\nc', [deleted(1)]],
    ['the deletion of a middle line', 'a\nb\nc', 'a\nc', [deleted(2)]],
    ['the deletion of the last line', 'a\nb\nc', 'a\nb', [deleted(3)]],
    [
      'several changes, in the order of the lines',
      'a\nb\nc\nd\ne',
      'x\na\nB\nc\ne',
      [added(1), changed(3), deleted(5)]
    ],
    ['a block of replaced lines, as one change', 'a\nb\nc\nd', 'a\nB\nC\nd', [changed(2, 3)]],
    ['only CRLF and LF line breaks', 'a\r\nb\r\nc', 'a\nb\nc', []],
    // An empty text has one empty line, so filling or emptying a file changes its first line
    ['a filled empty text', '', 'a\nb', [changed(1, 2)]],
    ['an emptied text', 'a\nb\n', '', [changed(1)]],
    ['a whitespace change, which changes the SQL text', 'a b', 'a  b', [changed(1)]]
  ] as const)('finds the changes in %s', (_, original, edited, expected) => {
    expect(computeLineChanges(original, edited)).toEqual(expected)
  })
})
