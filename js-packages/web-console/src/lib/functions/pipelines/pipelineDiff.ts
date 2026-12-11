import * as va from 'valibot'
import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'
import type { PipelineDiff } from '#lib/types/pipelineManager.ts'

const programDiffSchema = va.object({
  added_tables: va.array(va.string()),
  removed_tables: va.array(va.string()),
  modified_tables: va.array(va.string()),
  added_views: va.array(va.string()),
  removed_views: va.array(va.string()),
  modified_views: va.array(va.string())
})

const pipelineDiffSchema = va.object({
  program_diff: va.optional(va.nullable(programDiffSchema)),
  program_diff_error: va.optional(va.nullable(va.string())),
  added_input_connectors: va.array(va.string()),
  modified_input_connectors: va.array(va.string()),
  removed_input_connectors: va.array(va.string()),
  added_output_connectors: va.array(va.string()),
  modified_output_connectors: va.array(va.string()),
  removed_output_connectors: va.array(va.string())
})

// export type ProgramDiff = va.InferOutput<typeof programDiffSchema>
// export type PipelineDiff = va.InferOutput<typeof pipelineDiffSchema>

export const parsePipelineDiff = (
  pipeline: Pick<ExtendedPipeline, 'deploymentRuntimeStatusDetails' | 'status'>
): PipelineDiff => {
  if (pipeline.status !== 'AwaitingApproval') {
    throw new Error('Pipeline is not awaiting approval')
  }

  // The approval diff lives at `deployment_runtime_status_details.approval_diff`.
  // The manager rewrites older pipelines, whose entire runtime status details
  // were the diff, into this shape, so a single path covers all versions.
  const approvalDiff = pipeline.deploymentRuntimeStatusDetails?.approval_diff
  if (!approvalDiff) {
    throw new Error('Pipeline diff data is not available')
  }
  return toPipelineDiff(approvalDiff)
}

/** Parses a diff that the manager computed, such as an approval diff or a staged program diff. */
export const toPipelineDiff = (diff: unknown): PipelineDiff => {
  try {
    const rawDiff = va.parse(pipelineDiffSchema, diff)
    return {
      tables: rawDiff.program_diff
        ? {
            added: rawDiff.program_diff.added_tables,
            removed: rawDiff.program_diff.removed_tables,
            modified: rawDiff.program_diff.modified_tables
          }
        : { added: [], removed: [], modified: [] },
      views: rawDiff.program_diff
        ? {
            added: rawDiff.program_diff.added_views,
            removed: rawDiff.program_diff.removed_views,
            modified: rawDiff.program_diff.modified_views
          }
        : { added: [], removed: [], modified: [] },
      inputConnectors: {
        added: rawDiff.added_input_connectors,
        removed: rawDiff.removed_input_connectors,
        modified: rawDiff.modified_input_connectors
      },
      outputConnectors: {
        added: rawDiff.added_output_connectors,
        removed: rawDiff.removed_output_connectors,
        modified: rawDiff.modified_output_connectors
      },
      error: rawDiff.program_diff_error || undefined
    }
  } catch (error) {
    throw new Error(
      `Failed to parse pipeline diff: ${error instanceof Error ? error.message : 'Unknown error'}`
    )
  }
}
