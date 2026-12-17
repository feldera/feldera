/**
 * Unit tests for the banner over the code editor while a staged program differs from the
 * running program, and for what its diff button compares.
 */
import { describe, expect, it } from 'vitest'
import type { StagedProgramRestart } from '#lib/compositions/pipelines/useStagedProgramRestart.svelte.ts'
import type { PipelineStatus, StagedProgramStatus } from '#lib/services/pipelineManager.ts'
import {
  stagedDiffSubject,
  stagedProgramApproval,
  stagedProgramBannerState,
  stagedReviewDescription,
  stagedReviewSqlStatus
} from './stagedProgram'

const staged = (status: StagedProgramStatus['status'], version = 2): StagedProgramStatus => ({
  version,
  status,
  statusSince: '2026-12-11T13:13:02Z',
  platformVersion: '0.396.0'
})

const bannerState = (
  status: PipelineStatus,
  stagedProgram: StagedProgramStatus | undefined,
  restart?: StagedProgramRestart,
  { isEdited = false, isAutoSave = true } = {}
) => stagedProgramBannerState({ status, staged: stagedProgram, restart, isEdited, isAutoSave })

describe('stagedProgramBannerState', () => {
  it('shows no banner when the code is the code that runs', () => {
    expect(bannerState('Running', undefined)).toBeUndefined()
  })

  // One row per compilation status: the message, the spinner, and the main button
  it.each([
    ['Pending', 'Compiling your changes', true, 'schedule', false],
    ['CompilingSql', 'Compiling your changes', true, 'schedule', false],
    ['SqlCompiled', 'Compiling your changes', true, 'schedule', false],
    ['CompilingRust', 'Compiling your changes', true, 'schedule', false],
    ['Success', 'Restart to apply your changes', undefined, 'restart', false],
    ['SqlError', 'Fix the errors to apply your changes', undefined, 'restart', true],
    ['RustError', 'Fix the errors to apply your changes', undefined, 'restart', true],
    ['SystemError', 'Fix the errors to apply your changes', undefined, 'restart', true]
  ] as const)(
    'a %s staged program shows "%s", a spinner: %s, and Restart does %s',
    (status, message, isCompiling, action, isDisabled) => {
      expect(bannerState('Running', staged(status))).toEqual({
        isRestarting: false,
        isCompiling,
        title: 'Code changed',
        message,
        apply: { action, label: 'Restart', isDisabled }
      })
    }
  )

  it('shows an edit that is not staged yet, with Restart disabled', () => {
    const expected = (message: string) => ({
      isRestarting: false,
      isCompiling: message === 'Compiling your changes',
      title: 'Code changed',
      message,
      apply: { action: 'schedule', label: 'Restart', isDisabled: true }
    })
    expect(bannerState('Running', undefined, undefined, { isEdited: true })).toEqual(
      expected('Compiling your changes')
    )
    expect(
      bannerState('Running', undefined, undefined, { isEdited: true, isAutoSave: false })
    ).toEqual(expected('Save to compile your changes'))
  })

  it('shows no banner on a stopped pipeline', () => {
    expect(bannerState('Stopped', staged('Success'))).toBeUndefined()
    expect(bannerState('Stopped', undefined, undefined, { isEdited: true })).toBeUndefined()
    expect(
      bannerState('Stopped', staged('CompilingSql'), {
        phase: 'scheduled',
        version: 2,
        isStart: false,
        options: { isReviewed: true }
      })
    ).toBeUndefined()
  })

  it('a scheduled restart offers to cancel it, whatever the compilation status', () => {
    const scheduled: StagedProgramRestart = {
      phase: 'scheduled',
      version: 2,
      isStart: false,
      options: { isReviewed: true }
    }
    for (const status of ['Pending', 'SqlCompiled', 'CompilingRust'] as const) {
      expect(bannerState('Running', staged(status), scheduled)).toEqual({
        isRestarting: false,
        title: 'Code changed',
        message: 'Restarts when your changes compile',
        apply: { action: 'unschedule', label: 'Cancel restart', isDisabled: false }
      })
    }
  })

  it('a start of a stopped pipeline shows no banner, because the toolbar shows it', () => {
    const starting: StagedProgramRestart = {
      phase: 'restarting',
      version: 2,
      isStart: true,
      isStarted: false
    }
    expect(bannerState('Stopped', staged('Success'), starting)).toBeUndefined()
    expect(bannerState('Preparing', undefined, starting)).toBeUndefined()
  })

  it('a restart in progress shows "Restarting", even after the staged program is applied', () => {
    const restarting: StagedProgramRestart = {
      phase: 'restarting',
      version: 2,
      isStart: false,
      isStarted: true
    }
    const expected = { isRestarting: true, title: 'Restarting', message: 'Applying your changes' }
    expect(bannerState('Stopping', staged('Success'), restarting)).toEqual(expected)
    // The start makes the staged program active, so the pipeline has no staged program then
    for (const status of ['Stopped', 'Preparing', 'Initializing', 'Running'] as PipelineStatus[]) {
      expect(bannerState(status, undefined, restarting)).toEqual(expected)
    }
  })
})

describe('stagedDiffSubject', () => {
  const sql = { name: 'program.sql', original: 'CREATE TABLE t(x INT);' }
  const stubs = { name: 'stubs.rs' }

  it('is SQL when only the SQL file has a running version', () => {
    expect(stagedDiffSubject([sql, stubs, { name: 'udf.rs' }, { name: 'udf.toml' }])).toBe('SQL')
  })

  it('is code when a UDF file has a running version, even an empty one', () => {
    expect(stagedDiffSubject([sql, stubs, { name: 'udf.rs', original: '' }])).toBe('code')
    expect(stagedDiffSubject([sql, { name: 'udf.toml', original: 'x = "1"' }])).toBe('code')
  })

  it('is SQL when no file has a running version', () => {
    expect(stagedDiffSubject([{ name: 'program.sql' }, stubs])).toBe('SQL')
    expect(stagedDiffSubject([])).toBe('SQL')
  })
})

describe('stagedReviewDescription', () => {
  it('says when the pipeline restarts', () => {
    expect(stagedReviewDescription('restart')).toBe('The pipeline restarts with your changes.')
    expect(stagedReviewDescription('schedule')).toBe(
      'The pipeline restarts with your changes when they compile.'
    )
  })
})

describe('stagedProgramApproval', () => {
  const restart = { action: 'restart', label: 'Restart', isDisabled: false } as const
  const schedule = { action: 'schedule', label: 'Restart', isDisabled: false } as const

  it.each([restart, schedule])(
    'a $action of the reviewed version allows the bootstrap',
    (apply) => {
      expect(stagedProgramApproval({ apply, version: 2, reviewedVersion: 2 })).toEqual({
        action: apply.action,
        version: 2,
        options: { isReviewed: true }
      })
    }
  )

  it.each([restart, schedule])(
    'a $action of a version staged after the review applies it, and waits for the approval',
    (apply) => {
      expect(stagedProgramApproval({ apply, version: 3, reviewedVersion: 2 })).toEqual({
        action: apply.action,
        version: 3,
        options: { isReviewed: false }
      })
    }
  )

  it('does nothing without a staged program, without an apply button, or for a cancel', () => {
    expect(stagedProgramApproval({ apply: restart, version: undefined, reviewedVersion: 2 })).toBe(
      undefined
    )
    expect(stagedProgramApproval({ apply: undefined, version: 2, reviewedVersion: 2 })).toBe(
      undefined
    )
    const unschedule = { action: 'unschedule', label: 'Cancel restart', isDisabled: false } as const
    expect(stagedProgramApproval({ apply: unschedule, version: 2, reviewedVersion: 2 })).toBe(
      undefined
    )
  })
})

describe('stagedReviewSqlStatus', () => {
  it.each([
    [undefined, 'compiling'],
    ['Pending', 'compiling'],
    ['CompilingSql', 'compiling'],
    ['SqlCompiled', 'compiled'],
    ['CompilingRust', 'compiled'],
    ['Success', 'compiled'],
    // The SQL compiled before the Rust compiler failed, so the review shows the changes
    ['RustError', 'compiled'],
    ['SystemError', 'compiled'],
    ['SqlError', 'error']
  ] as const)('a %s staged program is %s for the review', (status, expected) => {
    expect(stagedReviewSqlStatus(status)).toBe(expected)
  })
})
