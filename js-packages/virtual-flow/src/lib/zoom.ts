import type { GraphLayout } from "./types";

/** Space added to each side of a node when its share of the screen is computed, px. */
const CELL_GAP = 24;
/** Space kept free around the layout when it is fitted, px. Same as VIEW_PADDING in VirtualFlow.svelte. */
const FIT_PADDING = 24;
const MIN_ZOOM_LIMIT = 0.02;
const MAX_MIN_ZOOM = 1;

/**
 * Returns the smallest zoom at which about `targetVisibleNodes` nodes of median size fill the viewport.
 * The result is also at most the zoom that fits the whole layout, so a small layout always fits.
 * The result is in [0.02, 1].
 */
export function computeMinZoom(
  layout: GraphLayout,
  viewportWidth: number,
  viewportHeight: number,
  targetVisibleNodes: number,
): number {
  if (layout.nodes.length === 0 || viewportWidth <= 0 || viewportHeight <= 0) {
    return MAX_MIN_ZOOM;
  }
  const cellAreas = layout.nodes
    .map((node) => (node.width + CELL_GAP) * (node.height + CELL_GAP))
    .sort((a, b) => a - b);
  const medianCellArea = cellAreas[Math.floor(cellAreas.length / 2)];
  const zoom = Math.sqrt(
    (viewportWidth * viewportHeight) / (targetVisibleNodes * medianCellArea),
  );
  const { width, height } = layout.bounds;
  const fitZoom = Math.min(
    (viewportWidth - 2 * FIT_PADDING) / Math.max(width, 1),
    (viewportHeight - 2 * FIT_PADDING) / Math.max(height, 1),
  );
  return Math.min(
    MAX_MIN_ZOOM,
    Math.max(MIN_ZOOM_LIMIT, Math.min(zoom, fitZoom)),
  );
}

/** Zoom steps per pixel of wheel delta (power of 2). A wheel notch of 100 px gives 1.32x. */
const WHEEL_STEP_PER_PX = 0.004;
/** Zoom steps per unit of pinch delta. Pinch is a wheel event with ctrlKey. */
const PINCH_STEP_PER_UNIT = 0.03;
/** Largest pinch delta used per event, so ctrl + wheel notch gives at most 1.42x. */
const MAX_PINCH_DELTA = 17;
/** Pixels per line when `deltaMode` is 1 (lines). */
const PIXELS_PER_LINE = 33;

/** Returns the zoom multiplier for one wheel event. Same speed on all operating systems. */
export function wheelZoomFactor(
  event: Pick<WheelEvent, "deltaY" | "deltaMode" | "ctrlKey">,
): number {
  const pixels = event.deltaY * (event.deltaMode === 1 ? PIXELS_PER_LINE : 1);
  const steps = event.ctrlKey
    ? Math.max(-MAX_PINCH_DELTA, Math.min(MAX_PINCH_DELTA, pixels)) *
      PINCH_STEP_PER_UNIT
    : pixels * WHEEL_STEP_PER_PX;
  return 2 ** -steps;
}
