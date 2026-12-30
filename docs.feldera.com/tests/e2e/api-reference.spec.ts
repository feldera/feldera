// Browser tests for the REST API reference (Redoc at /api/). Run with `yarn test:e2e`.

import { expect, test, type Locator, type Page } from "@playwright/test";

const SIDEBAR = ".redoc-wrap .menu-content";
const GROUP_ITEMS = `${SIDEBAR} li[depth="1"][data-item-id^="tag/"]`;

// Opens a page and waits until React has hydrated it. The server-rendered page is visible before
// that, but Redoc handles no scroll events and the links do full page loads.
async function openPage(page: Page, path: string): Promise<void> {
  await page.goto(path);
  await expect(page.locator("html")).toHaveAttribute("data-has-hydrated", "true");
}

async function openApiReference(page: Page, path = "/api/"): Promise<void> {
  await openPage(page, path);
  await expect(page.locator(GROUP_ITEMS).first()).toBeVisible();
}

// Distance between the navbar and the top of the endpoint section after a scroll. Redoc makes a
// section current when its top is less than about 40px below the navbar.
const SECTION_GAP_BELOW_NAVBAR_PX = 10;

// The page scroll position that puts the endpoint section just below the sticky navbar.
function endpointScrollY(page: Page, operationId: string): Promise<number> {
  return page.evaluate(
    ([id, gap]) => {
      const navbarHeight = document.querySelector(".navbar")!.getBoundingClientRect().height;
      const top = document.getElementById(`operation/${id}`)!.getBoundingClientRect().top + window.scrollY;
      return top - navbarHeight - gap;
    },
    [operationId, SECTION_GAP_BELOW_NAVBAR_PX] as const,
  );
}

// Scrolls the page. Resolves after the scroll event and the next animation frame, so the
// redoc-follow-active-item module has handled the event.
function scrollPageTo(page: Page, top: number): Promise<void> {
  return page.evaluate(
    (top) =>
      new Promise<void>((resolve) => {
        const startY = window.scrollY;
        window.addEventListener("scroll", () => requestAnimationFrame(() => resolve()), { once: true });
        window.scrollTo(0, top);
        // A scroll to the current position does not fire a scroll event.
        if (window.scrollY === startY) resolve();
      }),
    top,
  );
}

async function scrollToEndpoint(page: Page, operationId: string): Promise<void> {
  await scrollPageTo(page, await endpointScrollY(page, operationId));
}

// Scrolls in steps, as a reader does, so that every scroll event fires.
async function scrollToEndpointInSteps(page: Page, operationId: string): Promise<void> {
  const targetY = await endpointScrollY(page, operationId);
  for (let y = 0; y < targetY; y += 600) {
    await scrollPageTo(page, y);
  }
  await scrollPageTo(page, targetY);
}

// A group with enough endpoints that its last ones are below the visible part of the sidebar.
const LONG_GROUP_ID = "tag/Pipeline-Lifecycle";

async function lastEndpointOfGroup(page: Page, groupId: string): Promise<string> {
  const itemId = await page.locator(`${SIDEBAR} li[data-item-id="${groupId}"] li[depth="2"]`).last().getAttribute("data-item-id");
  return itemId!.split("/operation/")[1];
}

// The scroll position of the element that scrolls the sidebar.
function sidebarScrollPosition(page: Page): Promise<number> {
  return page
    .locator(SIDEBAR)
    .evaluate((menu) => Math.max(...Array.from(menu.querySelectorAll("*")).map((element) => element.scrollTop)));
}

async function endpointTitle(page: Page, operationId: string): Promise<string> {
  return (await page.locator(`[id="operation/${operationId}"] h2`).first().textContent())!.trim();
}

// The name of the endpoint that the sidebar highlights, without the HTTP method badge.
function highlightedEndpointName(page: Page): Promise<string | undefined> {
  return page.evaluate((sidebar) => {
    const labels = document.querySelectorAll(`${sidebar} li[depth="2"] > label.active`);
    const label = labels[labels.length - 1];
    return label?.querySelector("span:not(.operation-type)")?.textContent?.trim();
  }, SIDEBAR);
}

// Scrolls to the endpoint until the sidebar highlights it, because the layout of the page can still
// shift after a scroll.
async function highlightEndpoint(page: Page, operationId: string): Promise<void> {
  const title = await endpointTitle(page, operationId);
  await expect(async () => {
    await scrollToEndpoint(page, operationId);
    expect(await highlightedEndpointName(page)).toBe(title);
  }).toPass();
}

function requestSampleTabs(page: Page, operationId: string): Locator {
  return page
    .locator(`[id="operation/${operationId}"]`)
    .locator("xpath=ancestor::*[starts-with(@data-section-id, 'tag/')][1]")
    .getByRole("heading", { name: "Request samples" })
    .locator("xpath=following::*[@role='tablist'][1]")
    .getByRole("tab");
}

async function computedStyle(locator: Locator): Promise<Record<string, string>> {
  return locator.evaluate((element) => {
    const style = getComputedStyle(element);
    return {
      fontSize: style.fontSize,
      fontWeight: style.fontWeight,
      letterSpacing: style.letterSpacing,
      lineHeight: style.lineHeight,
      color: style.color,
    };
  });
}

test.describe("sidebar highlight", () => {
  for (const operationId of ["get_pipeline", "post_pipeline_start", "sync_checkpoint", "http_input"]) {
    test(`highlights ${operationId} when it is at the top of the page`, async ({ page }) => {
      await openApiReference(page);
      await highlightEndpoint(page, operationId);
    });
  }

  test("scrolls the sidebar to keep the highlighted endpoint visible at the end of a long group", async ({ page }) => {
    await openApiReference(page);
    const operationId = await lastEndpointOfGroup(page, LONG_GROUP_ID);

    await scrollToEndpointInSteps(page, operationId);
    await highlightEndpoint(page, operationId);

    const highlighted = page.locator(`${SIDEBAR} li[depth="2"] > label.active`).last();
    await expect(highlighted).toBeInViewport({ ratio: 1 });
    const navbarBottom = await page.locator(".navbar").evaluate((navbar) => navbar.getBoundingClientRect().bottom);
    await expect
      .poll(() => highlighted.evaluate((label) => label.getBoundingClientRect().top), {
        message: "the highlighted endpoint is under the navbar",
      })
      .toBeGreaterThanOrEqual(navbarBottom);
  });

  test("puts the anchor of an endpoint in the URL when the reader clicks it in the sidebar", async ({ page }) => {
    await openApiReference(page);
    await page.locator(`${GROUP_ITEMS}[data-item-id="tag/Pipeline-CRUD"] > label`).click();
    await page.locator(`${SIDEBAR} li[data-item-id="tag/Pipeline-CRUD/operation/get_pipeline"] > label`).click();

    await expect(page).toHaveURL(/#tag\/Pipeline-CRUD\/operation\/get_pipeline$/);
  });

  test("starts the sidebar below the navbar, not under it", async ({ page }) => {
    await openApiReference(page);
    await scrollToEndpoint(page, "get_pipeline");
    const navbarBottom = await page.locator(".navbar").evaluate((navbar) => navbar.getBoundingClientRect().bottom);
    const sidebarTop = await page.locator(SIDEBAR).evaluate((menu) => menu.getBoundingClientRect().top);
    expect(sidebarTop).toBe(navbarBottom);
  });

  test("leaves the sidebar where the reader scrolled it while the page does not scroll", async ({ page }) => {
    await openApiReference(page);
    // The last endpoint of a long group is far down the sidebar, so the sidebar scrolls to keep it visible.
    const operationId = await lastEndpointOfGroup(page, LONG_GROUP_ID);
    await highlightEndpoint(page, operationId);
    const highlighted = page.locator(`${SIDEBAR} li[depth="2"] > label.active`).last();
    await expect(highlighted).toBeInViewport();

    // Scroll only the sidebar back to its top, so that the highlighted endpoint moves out of view.
    // A mouse wheel could also scroll the page. Then wait for the animation frame in which the
    // module would scroll the sidebar back if it handled the scroll event of the sidebar.
    const pageScrollY = await page.evaluate(() => window.scrollY);
    await page.locator(SIDEBAR).evaluate(
      (menu) =>
        new Promise<void>((resolve) => {
          const scroller = Array.from(menu.querySelectorAll<HTMLElement>("*")).find((element) => element.scrollTop > 0)!;
          scroller.addEventListener("scroll", () => requestAnimationFrame(() => resolve()), { once: true });
          scroller.scrollTop = 0;
        }),
    );

    expect(await page.evaluate(() => window.scrollY)).toBe(pageScrollY);
    expect(await sidebarScrollPosition(page)).toBe(0);
    await expect(highlighted).not.toBeInViewport();
  });
});

test.describe("endpoint groups", () => {
  test("every group in the sidebar has endpoints and a sentence at the top of its section", async ({ page }) => {
    await openApiReference(page);
    const groupIds = await page.locator(GROUP_ITEMS).evaluateAll((items) => items.map((item) => item.getAttribute("data-item-id")!));
    expect(groupIds.length).toBeGreaterThan(0);

    for (const groupId of groupIds) {
      const endpointCount = await page.locator(`${SIDEBAR} li[data-item-id="${groupId}"] li[depth="2"]`).count();
      expect(endpointCount, `${groupId} has no endpoints`).toBeGreaterThan(0);
      const sentence = (await page.locator(`[id="${groupId}"] .redoc-markdown`).textContent())?.trim();
      expect(sentence, `${groupId} has no sentence`).toBeTruthy();
    }
  });

  test("shows the group sentence as the tooltip of the group title in the sidebar", async ({ page }) => {
    await openApiReference(page);
    await expectGroupTooltipsMatchSentences(page);
  });

  test("shows the group tooltips after client-side navigation from a docs page", async ({ page }) => {
    await openPage(page, "/pipelines/lifecycle");
    const apiLink = page.locator('article a[href^="/api/#operation/"]').first();
    await apiLink.click();
    await expect(page.locator(GROUP_ITEMS).first()).toBeVisible();
    expect(
      await page.evaluate(() => performance.getEntriesByType("navigation")[0].name),
      "the link did a full page load, not a client-side navigation",
    ).toContain("/pipelines/lifecycle");

    await expectGroupTooltipsMatchSentences(page);
  });
});

async function expectGroupTooltipsMatchSentences(page: Page): Promise<void> {
  const groups = await page.locator(GROUP_ITEMS).evaluateAll((items) =>
    items.map((item) => ({
      id: item.getAttribute("data-item-id")!,
      tooltip: item.querySelector(":scope > label > span[title]")?.getAttribute("title"),
    })),
  );
  for (const { id, tooltip } of groups) {
    const sentence = (await page.locator(`[id="${id}"] .redoc-markdown`).textContent())!.trim();
    expect(tooltip, `tooltip of ${id}`).toBe(sentence);
  }
}

test.describe("old links", () => {
  test("redirects an old per-endpoint page to the endpoint on the reference page", async ({ page }) => {
    await page.goto("/api/get-pipeline");
    await expect(page).toHaveURL(/\/api\/#(tag\/[^/]+\/)?operation\/get_pipeline$/);
    await expect(page.locator('[id="operation/get_pipeline"] h2').first()).toBeInViewport();
  });

  test("redirects the old introduction page to the reference page", async ({ page }) => {
    await page.goto("/api/introduction");
    await expect(page).toHaveURL(/\/api\/(#.*)?$/);
    await expect(page.locator(GROUP_ITEMS).first()).toBeVisible();
  });
});

test.describe("request samples", () => {
  test("shows cURL, Node, Go and Python samples and no payload sample", async ({ page }) => {
    await openApiReference(page);
    await expect(requestSampleTabs(page, "post_pipeline")).toHaveText(["cURL", "Node", "Go", "Python"]);
    await expect(page.getByRole("tab", { name: "Payload", exact: true })).toHaveCount(0);
  });

  test("sends the cURL sample to the local Feldera address", async ({ page }) => {
    await openApiReference(page);
    const sampleSection = page
      .locator('[id="operation/get_pipeline"]')
      .locator("xpath=ancestor::*[starts-with(@data-section-id, 'tag/')][1]");
    await expect(sampleSection.getByRole("tabpanel").first()).toContainText(
      "http://127.0.0.1:8080/v0/pipelines/{pipeline_name}",
    );
  });
});

test.describe("styles", () => {
  test("styles the intro headings like the headings of the other docs pages", async ({ page }) => {
    await page.goto("/pipelines/lifecycle");
    const docsH1 = await computedStyle(page.locator("article .markdown h1").first());
    const docsH2 = await computedStyle(page.locator("article .markdown h2").first());
    const docsH3 = await computedStyle(page.locator("article .markdown h3").first());

    await openApiReference(page);
    expect(await computedStyle(page.locator(".redoc-wrap .api-content h1").first())).toEqual(docsH1);
    expect(await computedStyle(page.locator('.redoc-wrap [data-section-id^="section/"] h2').first())).toEqual(docsH2);
    expect(await computedStyle(page.locator(".redoc-wrap .redoc-markdown h3").first())).toEqual(docsH3);
  });

  test("uses the site code-window color for the right panel", async ({ page }) => {
    await page.goto("/pipelines/lifecycle");
    const codeWindowColor = await page.evaluate(() => {
      const probe = document.createElement("div");
      probe.style.backgroundColor = "var(--code-bg)";
      document.body.append(probe);
      const color = getComputedStyle(probe).backgroundColor;
      probe.remove();
      return color;
    });

    await openApiReference(page);
    const rightPanelColor = await page
      .locator(".redoc-wrap > div")
      .last()
      .evaluate((panel) => getComputedStyle(panel).backgroundColor);
    expect(rightPanelColor).toBe(codeWindowColor);
  });
});
