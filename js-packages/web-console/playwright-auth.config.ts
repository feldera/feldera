import type { PlaywrightTestConfig } from '@playwright/test'
import { TEST_TIMEOUT_MS } from '../test-settings.mts'
import baseConfig from './playwright.config'

/**
 * e2e tests against a pipeline-manager that authenticates through an OIDC
 * provider. CI serves the provider with `scripts/dummy_oidc.py`, whose login
 * page grants a chosen identity on click (see `tests/auth/login.ts`).
 */
const config: PlaywrightTestConfig = {
  ...baseConfig,
  // The base setup warms the compilation cache through the API without a
  // token, which an authenticated manager refuses. These tests compile nothing.
  globalSetup: undefined,
  // Always drive a running manager: the base config's preview server has no
  // login to test.
  webServer: undefined,
  timeout: TEST_TIMEOUT_MS,
  use: {
    ...baseConfig.use,
    baseURL: process.env.PLAYWRIGHT_APP_ORIGIN ?? 'http://localhost:8080',
    trace: 'retain-on-failure'
  },
  testDir: 'tests/auth',
  testIgnore: undefined
}

export default config
