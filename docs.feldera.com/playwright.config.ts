// Browser tests for the built docs site. `yarn test:e2e` builds the site first.

import { defineConfig, devices } from "@playwright/test";
import { TEST_TIMEOUT_MS, WAIT_TIMEOUT_MS } from "../js-packages/test-settings.mts";

const PORT = 3210;
const BASE_URL = `http://127.0.0.1:${PORT}`;

export default defineConfig({
  testDir: "tests/e2e",
  fullyParallel: true,
  reporter: "list",
  timeout: TEST_TIMEOUT_MS,
  expect: { timeout: WAIT_TIMEOUT_MS, toPass: { timeout: WAIT_TIMEOUT_MS } },
  use: {
    baseURL: BASE_URL,
    viewport: { width: 1440, height: 900 },
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"], viewport: { width: 1440, height: 900 } } }],
  webServer: {
    command: `yarn serve --host 127.0.0.1 --port ${PORT} --no-open`,
    url: `${BASE_URL}/api/`,
    reuseExistingServer: true,
  },
});
