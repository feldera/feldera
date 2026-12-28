import type { SourceSpan } from 'profiler-layout'

/**
 * The editor hash that selects a source span in `program.sql`.
 * The end column is inclusive. `PipelineCodePanel` adds 1 for Monaco.
 */
export const spanToEditorHash = ([startLine, startColumn, endLine, endColumn]: SourceSpan) =>
  `#program.sql:${startLine}:${startColumn}-${endLine}:${endColumn}`
