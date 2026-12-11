/**
 * Unit tests for the banner over the code editor while a staged program differs from the
 * running program, and for what its diff button compares.
 */
import { describe, expect, it } from 'vitest'
import type { StagedProgramRestart } from '#lib/compositions/pipelines/useStagedProgramRestart.svelte.ts'
import type { PipelineStatus, StagedProgramStatus } from '#lib/services/pipelineManager.ts'
import {
  stagedDiffSubject,
  stagedProgramBannerState,
  stagedReviewDescription
} from './stagedProgram'

const staged = (status: StagedProgramStatus['status'], version = 2): StagedProgramStatus => ({
  version,
  status,
  statusSince: '2026-12-11T13:13:02Z',
  platformVersion: '0.396.0'
})

describe('stagedProgramBannerState', () => {
  it('shows no banner without a staged program', () => {
    expect(stagedProgramBannerState('Running', undefined, undefined)).toBeUndefined()
    expect(stagedProgramBannerState('Stopped', undefined, undefined)).toBeUndefined()
  })

  // One row per compilation status: the message, and the apply button of a running pipeline
  it.each([
    ['Pending', 'Compiling your changes', 'schedule', 'Schedule', true],
    ['CompilingSql', 'Compiling your changes', 'schedule', 'Schedule', true],
    ['SqlCompiled', 'Compiling your changes', 'schedule', 'Schedule', false],
    ['CompilingRust', 'Compiling your changes', 'schedule', 'Schedule', false],
    ['Success', 'Restart to apply your changes', 'restart', 'Restart', false],
    ['SqlError', 'Fix the errors to apply your changes', 'schedule', 'Schedule', true],
    ['RustError', 'Fix the errors to apply your changes', 'schedule', 'Schedule', true],
    ['SystemError', 'Fix the errors to apply your changes', 'schedule', 'Schedule', true]
  ] as const)(
    'a running pipeline with a %s staged program shows "%s" and %s',
    (status, message, action, label, isDisabled) => {
      expect(stagedProgramBannerState('Running', staged(status), undefined)).toEqual({
        isRestarting: false,
        title: 'Code changed',
        message,
        apply: { action, label, isDisabled }
      })
    }
  )

  it('a stopped pipeline starts instead of restarting', () => {
    expect(stagedProgramBannerState('Stopped', staged('Success'), undefined)).toMatchObject({
      message: 'Start to apply your changes',
      apply: { action: 'restart', label: 'Start', isDisabled: false }
    })
    expect(
      stagedProgramBannerState('Stopped', staged('CompilingSql'), {
        phase: 'scheduled',
        version: 2
      })
    ).toMatchObject({ message: 'Starts when your changes compile' })
  })

  it('a scheduled restart offers to unschedule it, whatever the compilation status', () => {
    const scheduled: StagedProgramRestart = { phase: 'scheduled', version: 2 }
    for (const status of ['Pending', 'SqlCompiled', 'CompilingRust'] as const) {
      expect(stagedProgramBannerState('Running', staged(status), scheduled)).toEqual({
        isRestarting: false,
        title: 'Code changed',
        message: 'Restarts when your changes compile',
        apply: { action: 'unschedule', label: 'Unschedule', isDisabled: false }
      })
    }
  })

  it('a restart in progress shows "Restarting", even after the staged program is applied', () => {
    const restarting: StagedProgramRestart = { phase: 'restarting', version: 2, isStarted: true }
    const expected = { isRestarting: true, title: 'Restarting', message: 'Applying your changes' }
    expect(stagedProgramBannerState('Stopping', staged('Success'), restarting)).toEqual(expected)
    // The start makes the staged program active, so the pipeline has no staged program then
    for (const status of ['Preparing', 'Initializing', 'Running'] as PipelineStatus[]) {
      expect(stagedProgramBannerState(status, undefined, restarting)).toEqual(expected)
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
  const stateLoss =
    'The restart stops the pipeline without a checkpoint, so the pipeline loses its state.'

  it('warns that the open-source edition loses the state of a running pipeline', () => {
    expect(
      stagedReviewDescription({ action: 'restart', isStopped: false, isEnterprise: false })
    ).toBe(
      `The pipeline restarts with your changes. ${stateLoss} Review how they change the pipeline.`
    )
    expect(
      stagedReviewDescription({ action: 'schedule', isStopped: false, isEnterprise: false })
    ).toBe(
      `The pipeline restarts with your changes when they compile. ${stateLoss} Review how they change the pipeline.`
    )
  })

  it('has no warning when the enterprise edition stops with a checkpoint', () => {
    expect(
      stagedReviewDescription({ action: 'restart', isStopped: false, isEnterprise: true })
    ).toBe('The pipeline restarts with your changes. Review how they change the pipeline.')
  })

  it('a stopped pipeline starts, and has no state to lose', () => {
    expect(
      stagedReviewDescription({ action: 'schedule', isStopped: true, isEnterprise: false })
    ).toBe(
      'The pipeline starts with your changes when they compile. Review how they change the pipeline.'
    )
  })
})
