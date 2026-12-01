// Keeps the highlighted endpoint visible in the sidebar of the REST API
// reference (Redoc at /api/). Redoc highlights the endpoint that is in view,
// but it does not scroll its sidebar. In a long group the highlight moves out
// of view. On each page scroll and on each change of the highlight, this module
// scrolls the sidebar by the smallest distance that shows the highlighted item.

import type { ClientModule } from "@docusaurus/types";

// Set to false to disable this module.
const SHOULD_FOLLOW_ACTIVE_ITEM = true;

// Space to keep between the highlighted item and the edges of the sidebar.
const EDGE_MARGIN_PX = 48;

const MENU_SELECTOR = ".redoc-wrap .menu-content";

function findScrollContainer(item: HTMLElement, menu: HTMLElement): HTMLElement | undefined {
  for (let el = item.parentElement; el && el !== menu; el = el.parentElement) {
    if (el.scrollHeight > el.clientHeight) return el;
  }
  return undefined;
}

function findActiveMenuItem(menu: HTMLElement): HTMLElement | undefined {
  // Redoc marks both the group and the endpoint as active. The last match is the endpoint.
  const activeItems = menu.querySelectorAll<HTMLElement>("label.active");
  return activeItems[activeItems.length - 1];
}

// The highlighted item, if it is not in a collapsed group.
function findRenderedActiveMenuItem(menu: HTMLElement): HTMLElement | undefined {
  const item = findActiveMenuItem(menu);
  return item && item.getClientRects().length > 0 ? item : undefined;
}

function revealActiveMenuItem(): void {
  const menu = document.querySelector<HTMLElement>(MENU_SELECTOR);
  if (!menu) return;
  const item = findActiveMenuItem(menu);
  if (!item) return;

  const container = findScrollContainer(item, menu);
  if (!container) return;

  // The sticky site navbar covers the top of the sidebar.
  const navbarBottom = document.querySelector(".navbar")?.getBoundingClientRect().bottom ?? 0;
  const containerRect = container.getBoundingClientRect();
  const visibleTop = Math.max(containerRect.top, navbarBottom) + EDGE_MARGIN_PX;
  const visibleBottom = Math.min(containerRect.bottom, window.innerHeight) - EDGE_MARGIN_PX;
  const itemRect = item.getBoundingClientRect();

  if (itemRect.top < visibleTop) {
    container.scrollTop -= visibleTop - itemRect.top;
  } else if (itemRect.bottom > visibleBottom) {
    container.scrollTop += itemRect.bottom - visibleBottom;
  }
}

let isFrameScheduled = false;

function scheduleReveal(): void {
  if (isFrameScheduled) return;
  isFrameScheduled = true;
  requestAnimationFrame(() => {
    isFrameScheduled = false;
    revealActiveMenuItem();
  });
}

let highlightObserver: MutationObserver | undefined;

if (typeof window !== "undefined" && SHOULD_FOLLOW_ACTIVE_ITEM) {
  window.addEventListener("scroll", scheduleReveal, { passive: true });
}

const clientModule: ClientModule = {
  onRouteDidUpdate() {
    if (!SHOULD_FOLLOW_ACTIVE_ITEM) return;
    highlightObserver?.disconnect();
    const menu = document.querySelector<HTMLElement>(MENU_SELECTOR);
    if (!menu) return;
    // Redoc updates the highlight about 100 ms after the scroll event, so the reveal on scroll
    // can see the old highlight. Reveal again when a new highlighted item appears in the sidebar.
    // Redoc can highlight an endpoint in a collapsed group and expand the group a moment later.
    // Other class changes, for example on the scrollbar, do not move the sidebar.
    let renderedActiveItem = findRenderedActiveMenuItem(menu);
    highlightObserver = new MutationObserver(() => {
      const item = findRenderedActiveMenuItem(menu);
      if (item === renderedActiveItem) return;
      renderedActiveItem = item;
      if (item) scheduleReveal();
    });
    highlightObserver.observe(menu, { subtree: true, childList: true, attributeFilter: ["class"] });
  },
};

export default clientModule;
