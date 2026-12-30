// The settings that the vitest and Playwright tests of all these packages share. A test that passes
// never waits for a time limit, so the limits are far above what a busy CI machine needs.

/** Limit of one wait: `expect.poll`, `expect.element`, a user action or a stable screenshot. */
export const WAIT_TIMEOUT_MS = 60_000

/** Limit of one test or hook. It is above `WAIT_TIMEOUT_MS`, so that a wait that fails reports the
 *  condition it waited for. */
export const TEST_TIMEOUT_MS = 300_000

/** Limit of one test or hook that drives a pipeline on a Feldera instance. It is above the sum of
 *  the waits for the compilation, the start and the stop, each of which has 10 minutes. */
export const PIPELINE_TEST_TIMEOUT_MS = 1_800_000

/** The limits as vitest options. */
export const vitestTimeouts = {
  testTimeout: TEST_TIMEOUT_MS,
  hookTimeout: TEST_TIMEOUT_MS,
  expect: { poll: { timeout: WAIT_TIMEOUT_MS } }
}

/** Options of the browser that runs the vitest component tests. */
export const vitestBrowser = {
  actionTimeout: WAIT_TIMEOUT_MS,
  // A scroll with `behavior: 'smooth'` reaches its end at once.
  launchOptions: { args: ['--disable-smooth-scrolling'] }
}
