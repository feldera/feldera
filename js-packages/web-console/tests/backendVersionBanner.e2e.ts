import { expect, type Page } from '@playwright/test'
import { patchResponses, test } from './routes'

/** The version in the config that the app has cached. */
const cachedVersion = (page: Page) =>
  page.evaluate(() => JSON.parse(localStorage.getItem('feldera_config_cache') ?? '{}').version)

test.describe('Backend version banner', () => {
  test('polling refreshes feldera_config_cache when backend version changes', async ({ page }) => {
    // Intercept /v0/config and overwrite version/revision. Direct localStorage
    // poisoning does not work — `lazyUpdateConfig()` is scheduled ~2s after
    // any warm-cache load() and calls `fetchConfigs()`, which overwrites the
    // cache from the real backend. Mocking the response means every cache
    // write — boot, lazyUpdate, and polling — sees the version we control.
    const OLD_VERSION = '99.99.0-banner-e2e-old'
    const NEW_VERSION = '99.99.1-banner-e2e-new'
    let currentVersion = OLD_VERSION
    let newVersionResponses = 0

    await patchResponses(page, /\/v0\/config(?:\?|$)/, (config: Record<string, unknown>) => {
      if (currentVersion === NEW_VERSION && ++newVersionResponses > 1) {
        // The poll must update the cache itself, so a request that it causes gets no answer.
        return new Promise<never>(() => {})
      }
      return { ...config, version: currentVersion, revision: `rev-${currentVersion}` }
    })

    // Cold-cache boot: load() calls fetchConfigs() → intercepted → writes
    // OLD into feldera_config_cache and into data.feldera.version.
    await page.goto('/demos')
    await expect.poll(() => cachedVersion(page)).toBe(OLD_VERSION)

    // Flip the live response. The next 10s polling tick must call
    // `fetchConfigs()` and rewrite the cache to NEW — that's the fix's whole
    // mechanism. The buggy code path called bare `getConfig()`, which never
    // wrote the cache, so `feldera_config_cache.version` would stay at OLD
    // forever and `data.feldera.version` would keep mismatching the live
    // response, re-firing `refreshAll()` every 10s.
    currentVersion = NEW_VERSION
    await expect.poll(() => cachedVersion(page)).toBe(NEW_VERSION)
  })
})
