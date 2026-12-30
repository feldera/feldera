import { expect } from '@playwright/test'
import JSONbig from 'true-json-bigint'
import {
  getExtendedPipeline,
  postPipelineAction,
  putPipeline
} from '#lib/services/pipelineManager.ts'
import {
  cleanupPipeline,
  PIPELINE_WAIT_TIMEOUT_MS,
  TEST_COMPILATION_PROFILE,
  uniquePipelineName,
  waitForPipeline
} from '#lib/services/testPipelineHelpers.ts'
import { test } from './routes'

const PIPELINE_NAME = uniquePipelineName('test-clear-storage')

async function createPipelineWithStorage() {
  await putPipeline(PIPELINE_NAME, {
    name: PIPELINE_NAME,
    description: 'E2E test pipeline for clear storage dialog',
    program_code: 'CREATE TABLE t1 (id INT NOT NULL PRIMARY KEY);',
    runtime_config: {
      workers: 1,
      storage: { min_spill_size: '1Mi' }
    },
    program_config: { profile: TEST_COMPILATION_PROFILE }
  })
  await waitForPipeline(PIPELINE_NAME, (p) => p.status === 'Stopped')
}

async function startAndStopToCreateStorage() {
  await postPipelineAction(PIPELINE_NAME, 'start')
  await waitForPipeline(PIPELINE_NAME, (p) => p.status === 'Running')
  await postPipelineAction(PIPELINE_NAME, 'kill')
  await waitForPipeline(PIPELINE_NAME, (p) => p.status === 'Stopped')
  await waitForPipeline(PIPELINE_NAME, (p) => p.storageStatus !== 'Cleared')
}

/** Intercept the next PATCH to return a storage-not-cleared error, then open
 *  the config dialog, change `workers` and click Save. This triggers the
 *  clear-storage flow. Returns the new `workers` value. */
async function triggerClearStorageDialog(page: import('@playwright/test').Page) {
  // Intercept the PATCH request to return a storage-not-cleared error.
  // This simulates what happens when the user changes workers/storage config
  // on a pipeline with non-cleared storage.
  await page.route(`**/v0/pipelines/${encodeURIComponent(PIPELINE_NAME)}`, (route) => {
    if (route.request().method() === 'PATCH') {
      route.fulfill({
        status: 400,
        contentType: 'application/json',
        body: JSON.stringify({
          message:
            'The following pipeline edits are not allowed while storage is not cleared: `runtime_config.workers`',
          error_code: 'EditRestrictedToClearedStorage',
          details: { not_allowed: ['`runtime_config.workers`'] }
        })
      })
    } else {
      route.continue()
    }
  })

  // Open the configurations popup
  await page.locator('button[aria-label="Pipeline actions"]').click()
  await expect(page.getByTestId('box-generic-dialog')).toBeVisible()

  // Save is disabled until the config changes.
  const { runtimeConfig } = await getExtendedPipeline(PIPELINE_NAME)
  const changedRuntimeConfig = { ...runtimeConfig, workers: (runtimeConfig?.workers ?? 1) + 1 }
  await page.getByTestId('box-generic-dialog').locator('.monaco-editor .view-line').first().click()
  await page.keyboard.press('ControlOrMeta+a')
  // Paste, because typed text gets auto-closed brackets and quotes from Monaco.
  await page.context().grantPermissions(['clipboard-read', 'clipboard-write'])
  await page.evaluate(
    (text) => navigator.clipboard.writeText(text),
    JSONbig.stringify(changedRuntimeConfig, undefined, '  ')
  )
  await page.keyboard.press('ControlOrMeta+v')

  // The intercepted PATCH returns the storage-not-cleared error.
  await page.getByRole('button', { name: 'Save' }).click()

  // Wait for clear storage confirm dialog
  await expect(page.getByTestId('box-clear-storage-confirm')).toBeVisible()

  // Remove the route interception so subsequent requests go to the real API
  await page.unrouteAll()
  return changedRuntimeConfig.workers
}

test.describe('Clear storage dialog', () => {
  test.beforeAll(async () => {
    await cleanupPipeline(PIPELINE_NAME)
    await createPipelineWithStorage()
    await startAndStopToCreateStorage()
  })

  test.afterAll(async () => {
    await cleanupPipeline(PIPELINE_NAME)
  })

  test('changing config triggers clear storage dialog and completes the flow', async ({ page }) => {
    await page.goto(`/pipelines/${PIPELINE_NAME}/`)

    await triggerClearStorageDialog(page)

    // === CONFIRM PHASE ===
    await expect(page.getByTestId('box-dialog-title')).toHaveText('Clear storage to apply changes?')
    await expect(page.getByTestId('box-dialog-description')).toContainText(
      'Storage must be cleared'
    )
    await expect(page.getByTestId('button-confirm-clear-storage')).toHaveText('Clear and apply')
    await expect(page.getByTestId('btn-dialog-cancel')).toHaveText('Back')

    // No X button (noclose mode)
    await expect(page.getByLabel('Close dialog')).not.toBeVisible()

    // The clear request waits until the test has seen the progress phase
    const progressSeen = Promise.withResolvers<void>()
    await page.route(`**/v0/pipelines/${PIPELINE_NAME}/clear`, async (route) => {
      await progressSeen.promise
      await route.continue()
    })

    // Click "Clear and apply" — this calls the real API to clear storage then apply
    await page.getByTestId('button-confirm-clear-storage').click()

    // === PROGRESS PHASE ===
    await expect(page.getByTestId('box-clear-storage-progress')).toBeVisible()
    await expect(page.getByTestId('box-clear-storage-progress-message')).toBeVisible()
    progressSeen.resolve()

    // === SUCCESS ===
    // Dialog should close after successful clear and apply
    await expect(page.getByTestId('box-clear-storage-progress')).not.toBeVisible({
      timeout: PIPELINE_WAIT_TIMEOUT_MS
    })
    await expect(page.getByTestId('box-clear-storage-confirm')).not.toBeVisible()
  })

  test('Back button in confirm phase returns to config dialog', async ({ page }) => {
    // Recreate storage state for this test
    await startAndStopToCreateStorage()

    await page.goto(`/pipelines/${PIPELINE_NAME}/`)

    const changedWorkers = await triggerClearStorageDialog(page)

    // Click "Back" to return to config dialog
    await page.getByTestId('btn-dialog-cancel').click()

    // The config dialog keeps the unsaved edit, so Save stays enabled.
    await expect(page.getByRole('button', { name: 'Save' })).toBeEnabled()
    await expect(
      page.getByTestId('box-generic-dialog').locator('.monaco-editor .view-lines').first()
    ).toContainText(`"workers": ${changedWorkers}`)
    await expect(page.getByTestId('box-clear-storage-confirm')).not.toBeVisible()
  })
})
