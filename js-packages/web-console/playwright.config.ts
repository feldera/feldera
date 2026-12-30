import type { PlaywrightTestConfig } from '@playwright/test'
import { configureTestClient } from '#lib/services/testPipelineHelpers.ts'
import { PIPELINE_TEST_TIMEOUT_MS, WAIT_TIMEOUT_MS } from '../test-settings.mts'

// Playwright loads this file in the runner and in each worker process, so this
// configures the API client for `globalSetup` and for the specs.
configureTestClient()

const appOrigin = process.env.PLAYWRIGHT_APP_ORIGIN

const config: PlaywrightTestConfig = {
  // The globalSetup only runs when PLAYWRIGHT_APP_ORIGIN is set (i.e., dedicated Feldera instance), not during the local build+preview mode.
  globalSetup: appOrigin ? './tests/global-setup.ts' : undefined,
  webServer: appOrigin
    ? undefined
    : {
        command: 'npm run build && npm run preview -- --port 4174',
        port: 4174,
        timeout: 600_000
      },
  timeout: PIPELINE_TEST_TIMEOUT_MS,
  use: {
    // Without it, Playwright uses the address of `webServer`.
    ...(appOrigin ? { baseURL: appOrigin } : {}),
    actionTimeout: WAIT_TIMEOUT_MS,
    navigationTimeout: WAIT_TIMEOUT_MS
  },
  // Run e2e test files sequentially — compilation is a shared global resource.
  workers: 1,
  testDir: 'tests',
  testMatch: /(.+\.)?e2e\.[jt]s/,
  // These need a manager with authentication enabled; playwright-auth.config.ts runs them.
  testIgnore: '**/auth/**',
  snapshotDir: 'playwright-snapshots/e2e',
  expect: {
    timeout: WAIT_TIMEOUT_MS,
    toPass: { timeout: WAIT_TIMEOUT_MS },
    toHaveScreenshot: {
      // Threshold for pixel-level comparison (0 = exact, 1 = any)
      maxDiffPixelRatio: 0.01
    }
  }
}

export default config
