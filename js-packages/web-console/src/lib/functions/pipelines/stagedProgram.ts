import { match } from 'ts-pattern'
import type { StagedProgramRestart } from '#lib/compositions/pipelines/useStagedProgramRestart.svelte.ts'
import type { PipelineStatus, StagedProgramStatus } from '#lib/services/pipelineManager.ts'

/**
 * What the button that applies the staged program does:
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
 * The description at the top of the review of the staged changes.
 * The open-source edition stops a running pipeline with `kill`, without a checkpoint, so the
 * review warns that the restart loses the state. A stopped pipeline has no state to lose.
 */
export const stagedReviewDescription = ({
  action,
  isStopped,
  isEnterprise
}: {
  action: 'restart' | 'schedule'
  isStopped: boolean
  isEnterprise: boolean
}) => {
  const when = action === 'schedule' ? ' when they compile' : ''
  const stateLoss =
    isStopped || isEnterprise
      ? ''
      : ' The restart stops the pipeline without a checkpoint, so the pipeline loses its state.'
  return `The pipeline ${isStopped ? 'starts' : 'restarts'} with your changes${when}.${stateLoss} Review how they change the pipeline.`
}

export type StagedProgramBannerState = {
  isRestarting: boolean
  title: string
  message: string
  apply?: StagedProgramApply
}

/**
 * The banner over the code editor while the staged program differs from the active program.
 * `undefined` if no banner shows. The manager discards a staged program that is equal to the
 * active program, so a staged program always differs.
 */
export const stagedProgramBannerState = (
  status: PipelineStatus,
  staged: StagedProgramStatus | undefined,
  restart: StagedProgramRestart | undefined
): StagedProgramBannerState | undefined => {
  if (restart?.phase === 'restarting') {
    return { isRestarting: true, title: 'Restarting', message: 'Applying your changes' }
  }
  if (!staged) {
    return undefined
  }
  const isStopped = status === 'Stopped'
  const changed = { isRestarting: false, title: 'Code changed' }
  if (restart?.phase === 'scheduled') {
    return {
      ...changed,
      message: `${isStopped ? 'Starts' : 'Restarts'} when your changes compile`,
      apply: { action: 'unschedule', label: 'Unschedule', isDisabled: false }
    }
  }
  const schedule = (isDisabled: boolean) =>
    ({ action: 'schedule', label: 'Schedule', isDisabled }) as const
  return (
    match(staged.status)
      .returnType<StagedProgramBannerState>()
      .with('Success', () => ({
        ...changed,
        message: `${isStopped ? 'Start' : 'Restart'} to apply your changes`,
        apply: { action: 'restart', label: isStopped ? 'Start' : 'Restart', isDisabled: false }
      }))
      .with('SqlError', 'RustError', 'SystemError', () => ({
        ...changed,
        message: 'Fix the errors to apply your changes',
        apply: schedule(true)
      }))
      // The SQL compiled, so the review can show the changes
      .with('SqlCompiled', 'CompilingRust', () => ({
        ...changed,
        message: 'Compiling your changes',
        apply: schedule(false)
      }))
      .with('Pending', 'CompilingSql', () => ({
        ...changed,
        message: 'Compiling your changes',
        apply: schedule(true)
      }))
      .exhaustive()
  )
}
