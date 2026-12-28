import { describe, expect, it } from 'vitest'
import { spanToEditorHash } from './sourceSpan.ts'

describe('spanToEditorHash', () => {
  it('keeps the inclusive end column, as PipelineCodePanel adds 1 for Monaco', () => {
    expect(spanToEditorHash([3, 5, 3, 9])).toBe('#program.sql:3:5-3:9')
  })

  it.each([
    ['a span over many lines', [1, 1, 40, 2], '#program.sql:1:1-40:2'],
    ['a span of one character', [7, 4, 7, 4], '#program.sql:7:4-7:4']
  ] as const)('writes %s', (_name, span, hash) => {
    expect(spanToEditorHash(span)).toBe(hash)
  })
})
