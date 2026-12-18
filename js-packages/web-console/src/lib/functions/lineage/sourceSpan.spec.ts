import { expect, it } from 'vitest'
import { spanToEditorHash } from './sourceSpan.ts'

it('keeps the inclusive end column, as PipelineCodePanel adds 1 for Monaco', () => {
  expect(spanToEditorHash([3, 5, 3, 9])).toBe('#program.sql:3:5-3:9')
})
