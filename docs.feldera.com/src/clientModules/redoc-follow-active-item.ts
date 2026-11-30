// Keeps the highlighted endpoint visible in the sidebar of the REST API
// reference (Redoc at /api/). Redoc highlights the endpoint that is in view,
// but it does not scroll its sidebar. In a long group the highlight moves out
// of view. On each page scroll, this module scrolls the sidebar by the smallest
// distance that shows the highlighted item.

// Set to false to disable this module.
const SHOULD_FOLLOW_ACTIVE_ITEM = true;

// Space to keep between the highlighted item and the edges of the sidebar.
const EDGE_MARGIN_PX = 48;

// Redoc can update the highlight after the scroll event, so check again when scrolling stops.
const TRAILING_CHECK_DELAY_MS = 150;

function findScrollContainer(item: HTMLElement, menu: HTMLElement): HTMLElement | undefined {
  for (let el = item.parentElement; el && el !== menu; el = el.parentElement) {
    if (el.scrollHeight > el.clientHeight) return el;
  }
  return undefined;
}

function revealActiveMenuItem(): void {
  const menu = document.querySelector<HTMLElement>(".redoc-wrap .menu-content");
  if (!menu) return;

  // Redoc marks both the group and the endpoint as active. The last match is the endpoint.
  const activeItems = menu.querySelectorAll<HTMLElement>("label.active");
  const item = activeItems[activeItems.length - 1];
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

if (typeof window !== "undefined" && SHOULD_FOLLOW_ACTIVE_ITEM) {
  let isFrameScheduled = false;
  let trailingCheck: number | undefined;

  window.addEventListener(
    "scroll",
    () => {
      if (!isFrameScheduled) {
        isFrameScheduled = true;
        requestAnimationFrame(() => {
          isFrameScheduled = false;
          revealActiveMenuItem();
        });
      }
      window.clearTimeout(trailingCheck);
      trailingCheck = window.setTimeout(revealActiveMenuItem, TRAILING_CHECK_DELAY_MS);
    },
    { passive: true },
  );
}

export {};
