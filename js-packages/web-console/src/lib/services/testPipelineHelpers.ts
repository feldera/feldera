/**
 * Shared test helpers for pipeline lifecycle management.
 *
 * Used by both Playwright e2e tests and Vitest integration tests to avoid
 * duplicating pipeline create/compile/start/stop/delete boilerplate.
 */

import { client } from '#lib/services/manager/client.gen.ts'
import type { CompilationProfile } from '#lib/services/manager/index.ts'
import {
  deletePipeline,
  type ExtendedPipeline,
  getPipelineThumb,
  type PipelineThumb,
  postPipelineAction,
  programStatusOf,
  putPipeline
} from '#lib/services/pipelineManager.ts'

export { type ExtendedPipeline }

/**
 * Compilation profile for every test pipeline: the cheapest Rust build, so a
 * test waits on compilation for as little time as possible.
 */
export const TEST_COMPILATION_PROFILE: CompilationProfile = 'unoptimized'

/**
 * Configure the API client base URL for tests.
 *
 * Reads from `FELDERA_TEST_API_ORIGIN` (shared) or `PLAYWRIGHT_API_ORIGIN`
 * (Playwright-specific), falling back to `http://localhost:8080` for a local
 * run. Under CI every request fails instead: there `localhost` is the runner's
 * own loopback, so falling back means testing nothing, and a suite that talks
 * to no Feldera instance passes while proving nothing (#7167). The requests
 * fail, not this call, so that `vitest list` and `playwright test --list` can
 * load the test files without a Feldera instance.
 */
export function configureTestClient() {
  // In browser tests (vitest with browser mode), `process` is undefined — fall
  // back to import.meta.env (Vite exposes env vars via `VITE_*`-prefixed vars
  // and also via import.meta.env at build time).
  const env: Record<string, string | undefined> =
    typeof process !== 'undefined' && process.env
      ? (process.env as Record<string, string | undefined>)
      : ((import.meta as unknown as { env?: Record<string, string | undefined> }).env ?? {})
  const configured = env.FELDERA_TEST_API_ORIGIN ?? env.PLAYWRIGHT_API_ORIGIN
  if (!configured && env.CI) {
    const message =
      'No Feldera origin configured: set FELDERA_TEST_API_ORIGIN or PLAYWRIGHT_API_ORIGIN'
    const failingFetch = () => Promise.reject(new Error(message))
    client.setConfig({
      fetch: Object.assign(failingFetch, { preconnect: globalThis.fetch.preconnect })
    })
    return
  }
  const origin = (configured ?? 'http://localhost:8080').replace(/\/$/, '')
  client.setConfig({ baseUrl: origin })
}

/**
 * A name that no other test run uses.
 */
export const uniquePipelineName = (prefix: string) => `${prefix}-${crypto.randomUUID().slice(0, 8)}`

/**
 * The limit of each wait for a pipeline. It covers the first compilation in a fresh image.
 */
export const PIPELINE_WAIT_TIMEOUT_MS = 600_000

/**
 * Poll `getPipelineThumb` until `predicate` returns true.
 */
export async function waitForPipeline(
  pipelineName: string,
  predicate: (pipeline: PipelineThumb) => boolean | Promise<boolean>
) {
  const deadline = Date.now() + PIPELINE_WAIT_TIMEOUT_MS
  while (Date.now() < deadline) {
    const thumb = await getPipelineThumb(pipelineName)
    if (await predicate(thumb)) {
      return thumb
    }
    await new Promise((r) => setTimeout(r, 1000))
  }
  const { status } = await getPipelineThumb(pipelineName)
  throw new Error(
    `waitForPipeline timed out for "${pipelineName}". status=${JSON.stringify(status)}`
  )
}

/**
 * Wait for a pipeline's SQL/Rust compilation to finish successfully.
 * Throws on compilation errors.
 */
export async function waitForCompilation(pipelineName: string) {
  await waitForPipeline(pipelineName, ({ status }) => {
    const programStatus = programStatusOf(status)
    if (
      programStatus === 'SqlError' ||
      programStatus === 'RustError' ||
      programStatus === 'SystemError'
    ) {
      throw new Error(`Compilation failed for "${pipelineName}": ${programStatus}`)
    }
    return programStatus === 'Success'
  })
}

/**
 * Start a pipeline and wait until it reaches the Running state.
 * Automatically handles the AwaitingApproval → approve_changes transition.
 */
export async function startPipelineAndWaitForRunning(pipelineName: string) {
  await postPipelineAction(pipelineName, 'start')
  await waitForPipeline(pipelineName, async ({ status, deploymentError }) => {
    if (deploymentError) {
      throw new Error(`"${pipelineName}" failed to start: ${deploymentError.message}`)
    }
    if (status === 'AwaitingApproval') {
      await postPipelineAction(pipelineName, 'approve_changes').catch(() => {})
    }
    return status === 'Running'
  })
}

/**
 * Kill a pipeline, or cancel its scheduled start, and wait until it is stopped. Its program may
 * still compile then.
 */
export async function killPipelineAndWaitForStopped(pipelineName: string) {
  try {
    await postPipelineAction(pipelineName, 'kill')
  } catch {
    // Ignore if already stopped
  }
  await waitForPipeline(pipelineName, (p) => p.deploymentResourcesStatus === 'Stopped')
}

export const clearAndDeletePipeline = async (pipelineName: string) => {
  await postPipelineAction(pipelineName, 'clear')
  await waitForPipeline(pipelineName, (p) => p.storageStatus === 'Cleared')
  await deletePipeline(pipelineName)
}

/** `pipelineManager.ts` throws each API error as the `cause` of an `Error`. */
const isUnknownPipeline = (e: unknown) =>
  (e as { cause?: { error_code?: string } }).cause?.error_code === 'UnknownPipelineName'

/**
 * Fully clean up a pipeline: kill → wait for stopped → clear → wait for cleared → delete.
 * Logs an error instead of throwing it, except that the pipeline is unknown.
 */
export async function cleanupPipeline(pipelineName: string) {
  try {
    await killPipelineAndWaitForStopped(pipelineName)
    await clearAndDeletePipeline(pipelineName)
  } catch (e) {
    if (!isUnknownPipeline(e)) {
      console.warn(`cleanupPipeline failed for "${pipelineName}":`, e)
    }
  }
}

const WARMUP_PIPELINE = 'test-warmup'

/**
 * Warm the Rust compilation cache by creating, compiling, and deleting a
 * minimal pipeline. The first compilation in a fresh Feldera image compiles
 * many Rust crates from scratch, so this prevents individual tests from
 * timing out.
 */
export async function warmCompilationCache() {
  console.log('Warming Rust compilation cache…')

  // Clean up any leftover warmup pipeline
  try {
    await deletePipeline(WARMUP_PIPELINE)
  } catch {}

  try {
    await putPipeline(WARMUP_PIPELINE, {
      name: WARMUP_PIPELINE,
      program_code: 'CREATE TABLE _warmup (id INT);',
      program_config: { profile: TEST_COMPILATION_PROFILE }
    })
  } catch (e) {
    console.error('warmCompilationCache: putPipeline failed:', e)
    throw e
  }

  await waitForCompilation(WARMUP_PIPELINE)
  console.log('Compilation cache is warm.')

  await deletePipeline(WARMUP_PIPELINE)
}
