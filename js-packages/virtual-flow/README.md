# virtual-flow

Svelte Flow (`@xyflow/svelte`) extension for large graphs. It lays out a
graph in a worker, keeps a spatial index of the nodes, and renders only the
nodes and edges in the viewport.

## Status

Scaffold only. The package exports the layout and graph types from
`src/lib/types.ts`. Components and the layout worker are not yet written.

## Developing

```sh
bun install
bun run build    # build dist/ with svelte-package
bun run check    # type-check
```

## Consuming

The package is a workspace dependency of web-console. Consumers import the
built output in `dist/`, so run `bun run build` after a change.
