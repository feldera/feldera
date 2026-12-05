import { expect, type Page, test } from '@playwright/test'

// Headless Chromium hides scrollbars, and a hidden scrollbar has no width. The test shows them,
// because the vertical scrollbar of the event list takes width from its content. That lost width
// can make the content too wide, which adds the horizontal scrollbar that this test looks for.
test.use({ launchOptions: { ignoreDefaultArgs: ['--hide-scrollbars'] } })

const latestVersion = '99.0.0-health-e2e'
const minuteMs = 60 * 1000

/**
 * Cluster events every 2 minutes for 70 hours, newest first, as the API returns them. Every 10
 * hours the API server is unhealthy, so the event list has incidents. The drawer of one hour
 * holds 30 events, which is taller than the window.
 */
const mockClusterEvents = () => {
  const now = Date.now()
  return Array.from({ length: 70 * 30 }, (_, i) => {
    const recordedAt = new Date(now - i * 2 * minuteMs)
    const isIncident = i % 300 === 150
    return {
      id: `00000000-0000-7000-8000-${String(i).padStart(12, '0')}`,
      recorded_at: recordedAt.toISOString(),
      all_healthy: !isIncident,
      api_status: isIncident ? 'Unhealthy' : 'Healthy',
      compiler_status: 'Healthy',
      runner_status: 'Healthy'
    }
  })
}

const mockHealthPage = async (page: Page) => {
  const events = mockClusterEvents()
  await page.route(/\/v0\/cluster\/events(\?|$)/, (route) => route.fulfill({ json: events }))
  await page.route(/\/v0\/cluster\/events\/[^/?]+/, (route) => {
    const id = new URL(route.request().url()).pathname.split('/').at(-1)
    return route.fulfill({
      json: { ...events.find((e) => e.id === id), runner_self_info: 'The runner is healthy.' }
    })
  })
  // An available update shows the version banner above the page.
  await page.route(/\/v0\/config(\?|$)/, async (route) => {
    const response = await route.fetch()
    const config = await response.json()
    config.update_info = {
      is_latest_version: false,
      latest_version: latestVersion,
      instructions_url: 'https://docs.feldera.com',
      remind_schedule: 'Always'
    }
    const headers = { ...response.headers() }
    delete headers['content-encoding']
    delete headers['content-length']
    await route.fulfill({ status: response.status(), headers, json: config })
  })
}

const eventListOverflowPx = (page: Page) =>
  page.getByTestId('box-event-log-list').evaluate((list) => list.scrollWidth - list.clientWidth)

const pageOverflowPx = (page: Page) =>
  page.evaluate(() => ({
    x: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    y: document.documentElement.scrollHeight - document.documentElement.clientHeight
  }))

test.describe('Health page', () => {
  for (const width of [1280, 1920]) {
    test(`has no extra scrollbars at ${width}px, with the events drawer closed and open`, async ({
      page
    }) => {
      await mockHealthPage(page)
      await page.setViewportSize({ width, height: 800 })
      await page.goto('/health/')
      await expect(page.getByText(`New version ${latestVersion} available`)).toBeVisible()
      await expect(page.getByText('There was an issue with the API server.').first()).toBeVisible()

      expect(await eventListOverflowPx(page)).toBe(0)
      expect(await pageOverflowPx(page)).toEqual({ x: 0, y: 0 })

      await page.locator('g[role=button].cursor-pointer').last().click()
      await expect(page.getByText('Runner status history')).toBeVisible()
      expect(await eventListOverflowPx(page)).toBe(0)
      expect(await pageOverflowPx(page)).toEqual({ x: 0, y: 0 })
    })
  }
})
