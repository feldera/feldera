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
    putPipeline: vi.fn(),
    patchStagedProgram: vi.fn(),
    deleteStagedProgram: vi.fn(),
    getStagedProgramDiff: vi.fn(),
    postPipelineStart: vi.fn()
  }
})

import type { CombinedDesiredStatus, CombinedStatus } from '#lib/services/manager/index.ts'
import * as sdkManager from '#lib/services/manager/index.ts'
import {
  consolidatePipelineStatus,
  getExtendedPipeline,
  getPipelines,
  getPipelineLineage,
  getPipelineThumb,
  getSamplyProfile,
  getStagedProgramDiff,
  patchPipeline,
  patchStagedProgram,
  postPipelineStartStaged,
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

describe('staged program', () => {
  const stagedStatus = {
    program_version: 3,
    program_status: 'SqlCompiled',
    program_status_since: '2026-12-11T13:13:02Z',
    platform_version: '0.396.0'
  }
  const stagedCode = {
    ...stagedStatus,
    program_code: 'CREATE TABLE t(y INT);',
    udf_rust: null,
    udf_toml: 'y = "2"',
    program_config: { profile: 'optimized' },
    program_error: { sql_compilation: null, rust_compilation: null, system_error: null }
  }
  /** A running pipeline as the API returns it, with the given staged program. */
  const descriptor = (staged_program: unknown) => ({
    id: 'id-p',
    name: 'p',
    description: '',
    tags: [],
    created_at: '2026-12-01T00:00:00Z',
    version: 1,
    platform_version: '0.364.0',
    runtime_config: {},
    program_config: {},
    program_code: 'CREATE TABLE t(x INT);',
    udf_rust: '',
    udf_toml: '',
    program_version: 2,
    program_status: 'Success',
    program_status_since: '2026-12-01T00:00:00Z',
    program_error: { sql_compilation: null, rust_compilation: null, system_error: null },
    program_info: null,
    deployment_status: 'Running',
    deployment_status_since: '2026-12-01T00:00:00Z',
    deployment_desired_status: 'Running',
    deployment_desired_status_since: '2026-12-01T00:00:00Z',
    deployment_resources_status: 'Provisioned',
    deployment_runtime_status: 'Running',
    deployment_error: null,
    refresh_version: 1,
    storage_status: 'InUse',
    staged_program
  })

  it('reads the status and the code of a staged program', async () => {
    vi.mocked(sdkManager.getPipeline).mockResolvedValue(descriptor(stagedCode) as never)
    const pipeline = await getExtendedPipeline('p')
    expect(pipeline.stagedProgramStatus).toEqual({
      version: 3,
      status: 'SqlCompiled',
      statusSince: '2026-12-11T13:13:02Z',
      platformVersion: '0.396.0'
    })
    expect(pipeline.stagedProgram).toMatchObject({
      programCode: 'CREATE TABLE t(y INT);',
      programUdfRs: '',
      programUdfToml: 'y = "2"',
      programConfig: { profile: 'optimized' }
    })
    // The staged program does not replace the active one
    expect(pipeline.programCode).toBe('CREATE TABLE t(x INT);')
    expect(pipeline.platformVersion).toBe('0.364.0')
  })

  it('has only the status when the response leaves out the code', async () => {
    vi.mocked(sdkManager.getPipeline).mockResolvedValue(descriptor(stagedStatus) as never)
    const pipeline = await getExtendedPipeline('p')
    expect(pipeline.stagedProgramStatus?.version).toBe(3)
    expect(pipeline.stagedProgram).toBeUndefined()
  })

  it.each([null, undefined])('has neither without a staged program (%s)', async (staged) => {
    vi.mocked(sdkManager.getPipeline).mockResolvedValue(descriptor(staged) as never)
    const pipeline = await getExtendedPipeline('p')
    expect(pipeline.stagedProgramStatus).toBeUndefined()
    expect(pipeline.stagedProgram).toBeUndefined()
  })

  it('the pipeline list has the status of the staged program', async () => {
    vi.mocked(sdkManager.listPipelines).mockResolvedValue([descriptor(stagedStatus)] as never)
    const [thumb] = await getPipelines()
    expect(thumb.stagedProgramStatus).toMatchObject({ version: 3, status: 'SqlCompiled' })
  })

  it('stages only the files that changed', async () => {
    vi.mocked(sdkManager.patchStagedProgram).mockResolvedValue(descriptor(stagedCode) as never)
    await patchStagedProgram('p', { programUdfToml: 'y = "2"' })
    expect(sdkManager.patchStagedProgram).toHaveBeenCalledWith({
      path: { pipeline_name: 'p' },
      body: {
        program_code: undefined,
        udf_rust: undefined,
        udf_toml: 'y = "2"',
        program_config: undefined
      }
    })
  })

  it.each(['allow', 'await_approval'] as const)(
    'starts with the staged program version and the bootstrap policy %s',
    async (bootstrap_policy) => {
      vi.mocked(sdkManager.postPipelineStart).mockResolvedValue(undefined as never)
      await postPipelineStartStaged('p', 3, 'paused', bootstrap_policy)
      expect(sdkManager.postPipelineStart).toHaveBeenCalledWith({
        path: { pipeline_name: 'p' },
        query: { initial: 'paused', bootstrap_policy, staged_program_version: 3 }
      })
    }
  )

  it('reads the diff of the staged program', async () => {
    vi.mocked(sdkManager.getStagedProgramDiff).mockResolvedValue({
      program_diff: {
        added_tables: [],
        removed_tables: [],
        modified_tables: [],
        added_views: ['v2'],
        removed_views: [],
        modified_views: ['v1']
      },
      program_diff_error: null,
      added_input_connectors: [],
      modified_input_connectors: [],
      removed_input_connectors: [],
      added_output_connectors: [],
      modified_output_connectors: [],
      removed_output_connectors: []
    } as never)
    const diff = await getStagedProgramDiff('p')
    expect(diff.views).toEqual({ added: ['v2'], removed: [], modified: ['v1'] })
    expect(diff.error).toBeUndefined()
  })

  it('reports a staged program that is not compiled yet', async () => {
    vi.mocked(sdkManager.getStagedProgramDiff).mockRejectedValue({
      message: "The SQL of the staged program of pipeline 'p' is not compiled",
      error_code: 'StagedProgramNotCompiled',
      details: {}
    })
    const err = (await catchRejection(getStagedProgramDiff('p'))) as Error
    expect(err).toBeInstanceOf(Error)
    expect((err.cause as ErrorResponse).error_code).toBe('StagedProgramNotCompiled')
  })
})

describe('getPipelineLineage', () => {
  const stubFetch = (response: Response) => {
    const fetch = vi.fn().mockResolvedValue(response)
    vi.stubGlobal('fetch', Object.assign(fetch, { preconnect: () => {} }))
    return fetch
  }
  const json = (body: unknown) =>
    new Response(JSON.stringify(body), {
      status: 200,
      headers: { 'Content-Type': 'application/json' }
    })
  const lineage = { version: [1, 0], kinds: ['D:I'], relations: [], columns: [], rows: [] }

  afterEach(() => vi.unstubAllGlobals())

  it('asks for the lineage only, with the signal of the caller, and returns the lineage', async () => {
    const fetch = stubFetch(json({ sources: [], lineage }))
    const controller = new AbortController()
    expect(await getPipelineLineage('my pipe', { signal: controller.signal })).toEqual(lineage)
    const request = fetch.mock.calls[0][0] as Request
    const url = new URL(request.url)
    expect(url.pathname).toMatch(/\/v0\/pipelines\/my%20pipe\/dataflow_graph$/)
    expect(url.searchParams.get('lineage_only')).toBe('true')
    controller.abort()
    expect(request.signal.aborted).toBe(true)
  })

  it.each([
    ['no lineage field', { sources: [] }],
    ['a null lineage', { lineage: null }]
  ])('returns null for a dataflow graph with %s', async (_name, body) => {
    stubFetch(json(body))
    expect(await getPipelineLineage('p')).toBeNull()
  })

  it('rejects with an Error when the pipeline does not exist', async () => {
    stubFetch(
      new Response(
        JSON.stringify({ message: 'Unknown pipeline name', error_code: 'UnknownPipelineName' }),
        {
          status: 404,
          headers: { 'Content-Type': 'application/json' }
        }
      )
    )
    const error = await catchRejection(getPipelineLineage('p'))
    expect(error).toBeInstanceOf(Error)
    expect((error as Error).message).toContain('Unknown pipeline name')
  })
})
