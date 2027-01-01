import { test as base, type Page } from '@playwright/test'

/** `test` with a page that drops its routes at the end. The console polls the manager, so a request
 *  can still be in a route when a test ends. */
export const test = base.extend({
  page: async ({ page }, use) => {
    await use(page)
    await page.unrouteAll({ behavior: 'ignoreErrors' })
  }
})

/** Lets `patch` change the JSON body of each response of the manager to a GET of `url`. */
export const patchResponses = <Body>(
  page: Page,
  url: RegExp,
  patch: (body: Body) => Body | Promise<Body>
) =>
  page.route(url, async (route) => {
    if (route.request().method() !== 'GET') {
      return route.fallback()
    }
    const response = await route.fetch()
    const headers = { ...response.headers() }
    // The patched body is not compressed and has a new length.
    delete headers['content-encoding']
    delete headers['content-length']
    await route.fulfill({ response, headers, json: await patch(await response.json()) })
  })
