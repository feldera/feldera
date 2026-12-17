import { match } from 'ts-pattern'
import type { StagedProgramRestart } from '#lib/compositions/pipelines/useStagedProgramRestart.svelte.ts'
import type { PipelineStatus, StagedProgramStatus } from '#lib/services/pipelineManager.ts'

/**
 * What the main button of the banner does. Its label is "Restart" in every state but a
 * scheduled restart, so that the button does not change its label while the code compiles.
 * - `restart`: review the changes, then restart now. The staged program is compiled.
 * - `schedule`: review the changes, then restart when the staged program compiles.
 * - `unschedule`: cancel a scheduled restart.
 */
export type StagedProgramApply = {
  action: 'restart' | 'schedule' | 'unschedule'
  label: string
  isDisabled: boolean
}

/**
 * What the diff with the running program compares: `SQL` when only the SQL file has a running
 * version to compare with, otherwise `code`. A file with no `original` has no diff.
 */
export const stagedDiffSubject = (files: { name: string; original?: string }[]) =>
  files.every((file) => file.original === undefined || file.name === 'program.sql')
    ? ('SQL' as const)
    : ('code' as const)

/**
 * Whether the SQL of the staged program compiled, so that the manager can compute the changes
 * for the review. `undefined` means that the edit is not staged yet, and it compiles after the
 * save.
 */
export const stagedReviewSqlStatus = (status: StagedProgramStatus['status'] | undefined) =>
  match(status)
    .with(undefined, 'Pending', 'CompilingSql', () => 'compiling' as const)
    .with('SqlError', () => 'error' as const)
    .with(
      'SqlCompiled',
      'CompilingRust',
      'Success',
      'RustError',
      'SystemError',
      () => 'compiled' as const
    )
    .exhaustive()

/** The description at the top of the review of the staged changes. */
export const stagedReviewDescription = (action: 'restart' | 'schedule') =>
  `The pipeline restarts with your changes${action === 'schedule' ? ' when they compile' : ''}.`

/**
 * What the approval in the review does: restart with the staged program `version` now, or
 * schedule the restart. `undefined` if there is nothing to apply. The start allows the bootstrap
 * only for the version that the user reviewed. A program that changed after the review waits for
 * the approval, as on a normal start.
 */
export const stagedProgramApproval = ({
  apply,
  version,
  reviewedVersion
}: {
  apply: StagedProgramApply | undefined
  version: number | undefined
  reviewedVersion: number
}) => {
  if (version === undefined || !apply || apply.action === 'unschedule') {
    return undefined
  }
  return { action: apply.action, version, options: { isReviewed: version === reviewedVersion } }
}

export type StagedProgramBannerState = {
  isRestarting: boolean
  /** Whether the changes compile, so that the banner shows a spinner */
  isCompiling?: boolean
  title: string
  message: string
  apply?: StagedProgramApply
}

/**
 * The banner over the code editor while the code differs from the code that runs. `undefined`
 * if no banner shows. A stopped pipeline shows no banner, because nothing runs, and the toolbar
 * starts the pipeline with the staged program.
 * @param isEdited Whether the editor holds code that differs from the code that runs. The editor
 *   knows of an edit before the manager stages it, so the banner shows at the first keystroke.
 *   The manager discards a staged program that is equal to the active program, so a staged
 *   program always differs.
 * @param isAutoSave Whether the editor saves an edit on its own, which stages it.
 */
export const stagedProgramBannerState = ({
  status,
  staged,
  restart,
  isEdited,
  isAutoSave
}: {
  status: PipelineStatus
  staged: StagedProgramStatus | undefined
  restart: StagedProgramRestart | undefined
  isEdited: boolean
  isAutoSave: boolean
}): StagedProgramBannerState | undefined => {
  // The toolbar shows the progress of a start
  if (restart?.phase === 'restarting') {
    return restart.isStart
      ? undefined
      : { isRestarting: true, title: 'Restarting', message: 'Applying your changes' }
  }
  if (status === 'Stopped' || (!staged && !isEdited)) {
    return undefined
  }
  const changed = { isRestarting: false, title: 'Code changed' }
  if (restart?.phase === 'scheduled') {
    return {
      ...changed,
      message: 'Restarts when your changes compile',
      apply: { action: 'unschedule', label: 'Cancel restart', isDisabled: false }
    }
  }
  const compiling = {
    ...changed,
    isCompiling: true,
    message: 'Compiling your changes',
    apply: { action: 'schedule', label: 'Restart', isDisabled: false }
  } as const
  if (!staged) {
    // The edit is not staged yet, so there is no version to schedule
    return {
      ...compiling,
      isCompiling: isAutoSave,
      message: isAutoSave ? compiling.message : 'Save to compile your changes',
      apply: { ...compiling.apply, isDisabled: true }
    }
  }
  return match(staged.status)
    .returnType<StagedProgramBannerState>()
    .with('Success', () => ({
      ...changed,
      message: 'Restart to apply your changes',
      apply: { action: 'restart', label: 'Restart', isDisabled: false }
    }))
    .with('SqlError', 'RustError', 'SystemError', () => ({
      ...changed,
      message: 'Fix the errors to apply your changes',
      apply: { action: 'restart', label: 'Restart', isDisabled: true }
    }))
    .with('Pending', 'CompilingSql', 'SqlCompiled', 'CompilingRust', () => compiling)
    .exhaustive()
}
