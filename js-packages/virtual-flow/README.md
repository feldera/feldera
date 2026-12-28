# virtual-flow

Svelte Flow (`@xyflow/svelte`) extension for large graphs. It has no domain code.

| Part | Files | What it does |
|---|---|---|
| Layout | `src/lib/layout/` | Computes a layered left-to-right layout in a web worker. |
| Nodes | `src/lib/VirtualFlow.svelte`, `src/lib/spatialIndex.ts` | Gives to Svelte Flow only the nodes in and near the viewport. |
| Edges | `src/lib/EdgeLayer.svelte`, `src/lib/edges/` | Draws all edges on one canvas with WebGL2, or with Canvas 2D if WebGL2 is not available. |
| Zoom | `src/lib/zoom.ts` | Computes the min zoom from the node count, and the zoom step of a wheel event. |

## Exports

| Import | Contents |
|---|---|
| `virtual-flow` | `VirtualFlow` component, `layoutLayered`, `createLayoutClient`, `createTextMeasurer`, `getVirtualFlowViewport`, and the layout types |
| `virtual-flow/layout-worker` | The layout worker module. Give it to `createLayoutClient`, for example with the Vite import `virtual-flow/layout-worker?worker&inline`. |

## Edge styles

`getEdgeClass` gives CSS classes for each edge. The edge layer reads these CSS properties from the classes:

| Property | Effect |
|---|---|
| `color` | Edge color |
| `--vf-edge-width` | Width in flow units. Default 1.5. |
| `--vf-edge-dashed: 1` | Draws the edge dashed. Back edges are always dashed. |

## Developing

```sh
bun install
bun run build    # build dist/ with svelte-package
bun run check    # type-check
bun run test     # unit tests in node, component tests in headless Chromium
```

## Consuming

The package is a workspace dependency of profiler-layout and web-console. Consumers import the
built output in `dist/`, so run `bun run build` after a change.
