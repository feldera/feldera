/**
 * Unit tests verifying that pipelineManager wraps raw SDK rejections in proper
 * Error instances.
 *
 * Regression guard: plain API response objects must not be thrown directly —
 * the UI expects all API errors to be Error instances so that instanceof checks
 * and error.cause inspection work correctly.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { ErrorResponse } from '#lib/services/manager/index.ts'

vi.mock('#lib/services/manager/index.ts', async (importOriginal) => {
  const mod = await importOriginal<typeof import('#lib/services/manager/index.ts')>()
  return {
    ...mod,
    getPipeline: vi.fn(),
    listPipelines: vi.fn(),
    patchPipeline: vi.fn(),
    putPipeline: vi.fn()
  }
})

import type { CombinedDesiredStatus, CombinedStatus } from '#lib/services/manager/index.ts'
import * as sdkManager from '#lib/services/manager/index.ts'
import {
  consolidatePipelineStatus,
  getExtendedPipeline,
  getPipelines,
  getPipelineThumb,
  getSamplyProfile,
  patchPipeline,
  putPipeline
} from '#lib/services/pipelineManager.ts'

const API_ERROR: ErrorResponse = {
  message:
    'The following pipeline edits are not allowed while storage is not cleared: `runtime_config.workers`',
  error_code: 'EditRestrictedToClearedStorage',
  details: { not_allowed: ['`runtime_config.workers`'] }
}

async function catchRejection(promise: Promise<unknown>): Promise<unknown> {
  return promise.then(
    () => {
      throw new Error('Expected promise to reject but it resolved')
    },
    (e) => e
  )
}

describe('pipelineManager API error propagation', () => {
  beforeEach(() => {
    vi.mocked(sdkManager.getPipeline).mockRejectedValue(API_ERROR)
    vi.mocked(sdkManager.listPipelines).mockRejectedValue(API_ERROR)
    vi.mocked(sdkManager.patchPipeline).mockRejectedValue(API_ERROR)
    vi.mocked(sdkManager.putPipeline).mockRejectedValue(API_ERROR)
  })

  // Functions that use mapResponse without an explicit g handler — these were
  // the broken ones before the fix.
  describe.each([
    { label: 'patchPipeline', call: () => patchPipeline('p', {}) },
    {
      label: 'putPipeline',
      call: () => putPipeline('p', { name: 'p', program_code: '' })
    },
    { label: 'getPipelines', call: () => getPipelines() }
  ])('$label (default mapResponse wrapping)', ({ call }) => {
    it('throws instanceof Error, not a plain object', async () => {
      const err = await catchRejection(call())
      expect(err).toBeInstanceOf(Error)
    })

    it('error.message matches the API error message', async () => {
      const err = (await catchRejection(call())) as Error
      expect(err.message).toBe(API_ERROR.message)
    })

    it('error.cause is the original ErrorResponse for programmatic branching', async () => {
      const err = (await catchRejection(call())) as Error
      expect(err.cause).toBe(API_ERROR)
      expect((err.cause as ErrorResponse).error_code).toBe('EditRestrictedToClearedStorage')
    })
  })

  // Functions with an explicit g handler — they already wrapped errors before
  // the fix; verify the contract holds.
  describe.each([
    { label: 'getExtendedPipeline', call: () => getExtendedPipeline('p') },
    { label: 'getPipelineThumb', call: () => getPipelineThumb('p') }
  ])('$label (explicit g handler)', ({ call }) => {
    it('throws instanceof Error, not a plain object', async () => {
      const err = await catchRejection(call())
      expect(err).toBeInstanceOf(Error)
    })

    it('error.message matches the API error message', async () => {
      const err = (await catchRejection(call())) as Error
      expect(err.message).toBe(API_ERROR.message)
    })

    it('error.cause carries error_code for programmatic branching', async () => {
      const err = (await catchRejection(call())) as Error
      expect((err.cause as ErrorResponse).error_code).toBe('EditRestrictedToClearedStorage')
    })
  })

  // The default handler must not re-wrap errors that are already Error
  // instances (TypeError for network failures, AbortError for cancellations).
  describe('Error instances pass through the default handler unchanged', () => {
    it.each([
      { label: 'patchPipeline', call: () => patchPipeline('p', {}) },
      { label: 'getPipelines', call: () => getPipelines() }
    ])('$label re-throws TypeError as the same reference', async ({ call }) => {
      const networkError = new TypeError('Failed to fetch')
      vi.mocked(sdkManager.patchPipeline).mockRejectedValue(networkError)
      vi.mocked(sdkManager.listPipelines).mockRejectedValue(networkError)
      const err = await catchRejection(call())
      expect(err).toBe(networkError)
    })
  })
})

// Test that a concurrent bootstrap keeps the pre-existing views live. Each phase surfaces
// as its own status label rather than being folded into Running, so the user
// sees the backfill and cutover progress in the main status pill.
describe('consolidatePipelineStatus concurrent bootstrap phase', () => {
  const consolidate = (deployment: CombinedStatus, desired: CombinedDesiredStatus) =>
    consolidatePipelineStatus('Success', deployment, desired, null)

  // The concurrent-bootstrap phases report their own status regardless of the desired
  // status. The non-Running desired cases below would otherwise flip the status to
  // Paused/Stopping, which would hide the ongoing bootstrap.
  it.each([
    { deployment: 'ConcurrentBootstrapping' as const, desired: 'Running' as const },
    { deployment: 'ConcurrentBootstrapping' as const, desired: 'Paused' as const },
    { deployment: 'ConcurrentBootstrapping' as const, desired: 'Stopped' as const },
    { deployment: 'ConcurrentBootstrapping' as const, desired: 'Suspended' as const },
    { deployment: 'Synchronizing' as const, desired: 'Running' as const },
    { deployment: 'Synchronizing' as const, desired: 'Paused' as const },
    { deployment: 'Synchronizing' as const, desired: 'Stopped' as const },
    { deployment: 'Synchronizing' as const, desired: 'Suspended' as const }
  ])('reads as $deployment (desired $desired)', ({ deployment, desired }) => {
    expect(consolidate(deployment, desired).status).toBe(deployment)
  })
})

// Test that a stopped pipeline that compiles reports why: `'start'` when a start waits
// for the compilation, `'compile'` when only the program changed.
describe('consolidatePipelineStatus compilation cause', () => {
  it.each([
    { program: 'Pending' as const, label: 'Queued' },
    { program: 'CompilingSql' as const, label: 'CompilingSql' },
    { program: 'SqlCompiled' as const, label: 'SqlCompiled' },
    { program: 'CompilingRust' as const, label: 'CompilingRust' }
  ])('$program reads as $label with the cause of the desired status', ({ program, label }) => {
    const statusFor = (desired: CombinedDesiredStatus) =>
      consolidatePipelineStatus(program, 'Stopped', desired, null).status
    expect(statusFor('Stopped')).toEqual({ [label]: { cause: 'compile' } })
    expect(statusFor('Running')).toEqual({ [label]: { cause: 'start' } })
    expect(statusFor('Paused')).toEqual({ [label]: { cause: 'start' } })
    expect(statusFor('Standby')).toEqual({ [label]: { cause: 'start' } })
  })
})

describe('getSamplyProfile', () => {
  // getAuthenticatedFetch copies `preconnect` from the global fetch, so the stub needs one.
  const stubFetch = (response: Response) =>
    vi.stubGlobal(
      'fetch',
      Object.assign(vi.fn().mockResolvedValue(response), { preconnect: () => {} })
    )

  afterEach(() => vi.unstubAllGlobals())

  it('returns null on 204 without Retry-After (no profile)', async () => {
    stubFetch(new Response(null, { status: 204 }))
    expect(await getSamplyProfile('p', true)).toBeNull()
  })

  it('returns expectedInSeconds on 204 with Retry-After (profile in progress)', async () => {
    stubFetch(new Response(null, { status: 204, headers: { 'Retry-After': '7' } }))
    expect(await getSamplyProfile('p', true)).toEqual({ expectedInSeconds: 7 })
  })

  it('returns expectedInSeconds 0 on 204 with Retry-After: 0', async () => {
    stubFetch(new Response(null, { status: 204, headers: { 'Retry-After': '0' } }))
    expect(await getSamplyProfile('p', true)).toEqual({ expectedInSeconds: 0 })
  })

  it('throws on 204 with a malformed Retry-After', async () => {
    stubFetch(new Response(null, { status: 204, headers: { 'Retry-After': 'soon' } }))
    await expect(getSamplyProfile('p', true)).rejects.toThrow(/estimated time is not known/)
  })

  it('returns a download handle on 200', async () => {
    stubFetch(
      new Response(new Uint8Array([1, 2, 3]), {
        status: 200,
        headers: {
          'Content-Type': 'application/gzip',
          'Content-Disposition': 'attachment; filename="p.json.gz"'
        }
      })
    )
    const result = await getSamplyProfile('p', true)
    expect(result !== null && 'downloadPromise' in result).toBe(true)
  })

  it('throws on 400 NoSamplyProfile', async () => {
    stubFetch(
      new Response(
        JSON.stringify({ message: 'no profile', error_code: 'NoSamplyProfile', details: null }),
        { status: 400, headers: { 'Content-Type': 'application/json' } }
      )
    )
    await expect(getSamplyProfile('p', false)).rejects.toThrow(/no profile/)
  })
})
