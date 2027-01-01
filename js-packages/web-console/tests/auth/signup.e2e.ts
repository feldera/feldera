import { expect, type Page } from '@playwright/test'
import { patchResponses, test } from '../routes'
import { loginAs } from './login'

const CALLS_KEY = 'e2e_conceptualhq_calls'
const SESSION_URL = /\/v0\/config\/session(?:\?|$)/

// Replaces the ConceptualHQ loader. It records each `ca(...)` call in
// localStorage, so the calls survive page loads.
const FAKE_LOADER = `(() => {
  const record = (args) => {
    const calls = JSON.parse(localStorage.getItem('${CALLS_KEY}') ?? '[]')
    calls.push(args)
    localStorage.setItem('${CALLS_KEY}', JSON.stringify(calls))
  }
  const queue = window.ca?.q ?? []
  window.ca = Object.assign((...args) => record(args), { getDeviceId: () => 'e2e-device' })
  queue.forEach(record)
})()`

/** The arguments of each recorded `ca(command, ...)` call. */
const recordedCalls = (page: Page, command: string) =>
  page.evaluate(
    ([key, command]) =>
      (JSON.parse(localStorage.getItem(key) ?? '[]') as unknown[][])
        .filter((call) => call[0] === command)
        .map((call) => call.slice(1)),
    [CALLS_KEY, command]
  )

const trackedEvents = (page: Page) => recordedCalls(page, 'track')

// The console sends the host that the test opens.
const signup = (email: string) => {
  const host = new URL(test.info().project.use.baseURL!).hostname
  return ['signup', { host, dedupe_id: `signup:${host}:${email}` }]
}

type Body = Record<string, unknown>

// The manager has no ConceptualHQ key, so give one to the console.
const enableConceptualHq = async (page: Page) => {
  await patchResponses(page, /\/v0\/config(?:\?|$)/, (config: Body) => ({
    ...config,
    conceptualhq: 'e2e-key'
  }))
  await page.route('https://oqiset.feldera.com/analytics/loader-v1.js*', (route) =>
    route.fulfill({ contentType: 'text/javascript', body: FAKE_LOADER })
  )
}

// The manager can have created the user long ago, so the test sets the time to
// now. The manager must still send the field.
const serveNewUser = (page: Page, patch: Body = {}) =>
  patchResponses(page, SESSION_URL, (session: Body) => ({
    ...session,
    // biome-ignore lint/plugin: the console compares it with the clock of the manager
    user_created_at: session.user_created_at && new Date().toISOString(),
    ...patch
  }))

// Signs in as `writer`, and the browser caches a session with a recent
// `user_created_at`.
const loginNewUser = async (page: Page) => {
  await serveNewUser(page)
  await loginAs(page, 'writer')
  await expect.poll(() => trackedEvents(page)).toEqual([signup('writer@example.com'), ['signin']])
}

// Ends the OIDC session but keeps localStorage, as when the user closes the tab.
// The console logout is not used, because it clears the config caches. The
// recorded calls are cleared, so the checks see only the calls for `reader`.
const switchToReader = async (page: Page) => {
  await page.evaluate((key) => {
    sessionStorage.clear()
    localStorage.removeItem(key)
  }, CALLS_KEY)
  await loginAs(page, 'reader')
}

test.describe('ConceptualHQ on an authenticated instance', () => {
  test('a new user sends signin and signup once', async ({ page }) => {
    await enableConceptualHq(page)
    await loginNewUser(page)

    // The reload renders from the cached session and refreshes it in the
    // background. The console caches the new session, which has a marker, and
    // reports the login in the same task.
    await serveNewUser(page, { is_refreshed: true })
    await page.reload()
    await expect
      .poll(() =>
        page.evaluate(() => {
          const session = localStorage.getItem('feldera_session_config_cache')
          return session && JSON.parse(session).is_refreshed
        })
      )
      .toBe(true)
    // The loader records the queued calls in order, `identify` first.
    await expect.poll(() => recordedCalls(page, 'identify')).toHaveLength(2)
    expect(await trackedEvents(page)).toEqual([signup('writer@example.com'), ['signin']])
  })

  test('the cached session of the previous user is not a signup', async ({ page }) => {
    await enableConceptualHq(page)
    await loginNewUser(page)

    // Make `reader` an old user. Then only the cached session of `writer` has a
    // recent `user_created_at`. This route takes precedence over the one for `writer`.
    await patchResponses(page, SESSION_URL, (session: Body) => ({
      ...session,
      user_created_at: '2020-01-01T00:00:00Z'
    }))
    const refreshed = page.waitForResponse(SESSION_URL)
    await switchToReader(page)
    await refreshed

    // `reportLogin` sends `signup` before `signin`, so this check also
    // covers the signup.
    await expect.poll(() => trackedEvents(page)).toEqual([['signin']])
  })

  test('a failed session refresh is not a signup', async ({ page }) => {
    await enableConceptualHq(page)
    await loginNewUser(page)

    // The warm path renders from the cached session of `writer`. The background
    // refresh fails, so no session of `reader` is known.
    await page.route(SESSION_URL, (route) => route.abort())
    await switchToReader(page)

    // The background refresh starts 2 s after the login. `reportLogin` sends
    // `signup` before `signin`, so this check also covers the signup.
    await expect.poll(() => trackedEvents(page)).toEqual([['signin']])
  })
})
