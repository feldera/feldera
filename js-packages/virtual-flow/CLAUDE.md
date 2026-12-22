# virtual-flow

Generic Svelte 5 package. It shows a large graph of rectangles in Svelte Flow. The layout is computed once in a worker. Only the nodes in the viewport are rendered. All edges are drawn with WebGL on one canvas. The package has no SQL or lineage code. Consumer: `profiler-layout` (lineage diagram).

## Files

| Path | Role |
|---|---|
| `src/lib/layout/layoutLayered.ts` | Layered layout with no dummy nodes: longest-path layers, barycenter ordering, isotonic y placement. Pure function. |
| `src/lib/layout/breakCycles.ts` | Picks the back edges that make the graph acyclic before layering. |
| `src/lib/layout/layout.worker.ts` | Worker entry. Runs `layoutLayered` off the main thread. |
| `src/lib/layout/layoutClient.ts` | Main-thread client for the worker. |
| `src/lib/spatialIndex.ts` | Flatbush index over the node rectangles. |
| `src/lib/VirtualFlow.svelte` | Svelte Flow wrapper. Renders only visible nodes. |
| `src/lib/EdgeLayer.svelte` | Draws all edges on one canvas under the nodes. WebGL2, or Canvas 2D without WebGL2. |
| `src/lib/edges/edgeCurves.ts` | Packs the edges into curve instances, grouped in ranges of one style and a similar bend. Pure function. |
| `src/lib/edges/edgeRenderer.ts`, `edgeRenderer2d.ts` | WebGL2 renderer (one instance per curve, a triangle strip along it) and the Canvas 2D fallback. |
| `src/lib/edges/edgeStyle.ts` | Resolves the classes from `getEdgeClass` to a color and a width. |
| `src/lib/FlowStoreBridge.svelte` | Gives the Svelte Flow store to `VirtualFlow`. |
| `src/lib/zoom.ts` | `computeMinZoom`, which sets the zoom at which about N nodes fit. |

## Public API

All exports come from `src/lib/index.ts`.

| Export | Signature | Use |
|---|---|---|
| `layoutLayered` | `(input: LayoutInput) => GraphLayout` | Synchronous. Call it in a worker, not on the main thread. |
| `createLayoutClient` | `(createWorker: () => Worker) => LayoutClient` | Main-thread client. `layout(input, signal?)` returns a promise. `dispose()` stops the worker. |
| `createTextMeasurer` | `(font: string) => Promise<TextMeasurer>` | Canvas text width. `measure(text)` is cached per string. |
| `computeMinZoom` | `(layout, width, height, targetVisibleNodes) => number` | Zoom in [0.02, 1]. |
| `edgePathFromPoints` | `(points: number[]) => string` | Flat polyline to SVG path. Defines the edge curve; `curveU` and `curveV` in the same file give it as functions. |
| `createLayoutIndex` | `(layout: GraphLayout) => LayoutIndex` | `queryNodes(rect)` returns node indices. |
| `VirtualFlow` | Svelte component | Props: `layout`, `nodeTypes`, `getNodeType`, `getNodeData`, `getEdgeClass`, `isEdgeRaised`, `targetVisibleNodes` (30), `overscan` (0.5), `maxZoom` (1.5), `minNodeZoom` (0.25, below it only edges are drawn), `initialView`, `onpaneclick`, `controller`, `children`. |
| `getVirtualFlowViewport` | `() => { visibleRect, zoom }` | Call in a child during init. Reads the viewport of the closest `VirtualFlow`. |
| Types | `LayoutInput`, `GraphLayout`, `LayoutNode`, `LayoutEdge`, `Rect`, ... | From `src/lib/types.ts`. |

`VirtualFlowController` (bound through `controller`) has `focusRect(rect, options?)` and `focusNode(id, options?)`.

## Worker usage

```ts
import LayoutWorker from 'virtual-flow/layout-worker?worker'
import { createLayoutClient } from 'virtual-flow'

const client = createLayoutClient(() => new LayoutWorker())
const layout = await client.layout(input, signal)
```

- The subpath `./layout-worker` maps to `dist/layout/layout.worker.js`. Run `bun run build` in `js-packages/virtual-flow` before the consumer builds or tests. `prepare` does this on `bun install`.
- An aborted `signal` terminates the worker. The next call starts a new one.
- `profiler-layout` imports the worker with `?worker&inline`, because `profiler-app` builds to one HTML file.

## Gotchas

- Svelte Flow gets only the visible nodes, and `edges={[]}`. Do not add edges to Svelte Flow. `EdgeLayer` draws them.
- `EdgeLayer` draws edges on a canvas in the Svelte Flow root, after `.svelte-flow__pane` (`z-index: 1`, holds the nodes). The canvas has `z-index: 0`, so the edges are under the nodes. A pan or zoom only changes shader uniforms. The curves are built again only when the edges or their classes change.
- `will-change: transform` is on the viewport only while it moves, and for `VIEWPORT_SETTLE_MS` after. If it stays on, the nodes keep the resolution of the zoom where the layer was made, and look blurred after a zoom.
- A new container size is used only after it stays the same for `RESIZE_SETTLE_MS`, so a pane drag does not size the canvas again and redraw on each frame. The canvas is sized in px from props, not 100%, so that the edges do not stretch during the drag.
- Do not set `onlyRenderVisibleElements`. Svelte Flow still scans all nodes and edges on each frame, which is O(n). For 10,000 relations that costs more than the rendering it saves.
- Nodes need an explicit `width` and `height`. The package sets them, so Svelte Flow does not measure nodes. Do not use `Handle`.
- Classes from `getEdgeClass` are resolved on a hidden element: `color` sets the edge color, `--vf-edge-width` the width in flow units (default 1.5), `--vf-edge-dashed: 1` a dashed line. Other CSS properties have no effect. Back edges are dashed.
- `layoutLayered` skips a node with a NaN, infinite or negative size, and its edges. `buildEdgeCurves` skips an edge with an odd or non-finite coordinate. Both write a `console.warn`.
- The canvas has `data-edge-count` and `data-edge-widths` (distinct widths, sorted) for tests.
- WebGL in the headless test browser needs `DISPLAY` unset. Both vitest configs start the browser without it.
- Svelte Flow reads its `minZoom` prop only at mount. `VirtualFlow` computes the value with `computeMinZoom`, and an effect gives each new value to the pan-zoom helper (`setScaleExtent`) from the store of `FlowStoreBridge`.
- The parent element must have a definite width and height. `.vf-container` uses 100%. If the parent has no height, nothing renders.
- No formatter runs on this package. Do not run biome or prettier on it. Match the style by hand.
- `getNodeData` runs once per node id per layout. Do not put highlight state in it. Read reactive state in node components or in `getEdgeClass`.

## Tests

- `*.spec.ts`: node unit tests. `*.svelte.spec.ts`: component tests in headless Chromium (Playwright).
- `bun run test` runs both. CI step: `.github/workflows/test-web-console-unit.yml`.
