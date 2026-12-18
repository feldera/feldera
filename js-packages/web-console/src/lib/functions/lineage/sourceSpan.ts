import type { SourceSpan } from './types.ts'

/**
 * The editor hash that selects a source span in `program.sql`.
 * The end column stays inclusive: `PipelineCodePanel` adds 1 for Monaco.
 */
export const spanToEditorHash = ([startLine, startColumn, endLine, endColumn]: SourceSpan) =>
  `#program.sql:${startLine}:${startColumn}-${endLine}:${endColumn}`
