import { expect, type Page, test } from '@playwright/test'

// The scrollbar must count, so the test runs with visible scrollbars.
test.use({ launchOptions: { ignoreDefaultArgs: ['--hide-scrollbars'] } })

const horizontalOverflowPx = (page: Page) =>
  page.getByTestId('box-event-log-list').evaluate((list) => list.scrollWidth - list.clientWidth)

test.describe('Health page event list', () => {
  for (const width of [800, 1280, 1920]) {
    test(`has no horizontal overflow at ${width}px, with the events drawer closed and open`, async ({
      page
    }) => {
      await page.setViewportSize({ width, height: 800 })
      await page.goto('/health/')
      const bars = page.locator('g[role=button].cursor-pointer')
      await expect(bars.first()).toBeVisible()

      expect(await horizontalOverflowPx(page)).toBe(0)

      await bars.last().click()
      await expect(page.getByText('status history')).toBeVisible()
      expect(await horizontalOverflowPx(page)).toBe(0)
    })
  }
})
