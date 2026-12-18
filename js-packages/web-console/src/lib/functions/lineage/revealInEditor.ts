import { goto } from '$app/navigation'
import { spanToEditorHash } from './sourceSpan.ts'
import type { SourceSpan } from './types.ts'

/** Select the span in the SQL editor. `PipelineCodePanel` reads the hash. */
export const revealInEditor = (span: SourceSpan): void => {
  void goto(spanToEditorHash(span), { replace: true, reset: false })
}
