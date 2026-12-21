# profiler-layout

## Overview

**profiler-layout** is a reusable Svelte component library for visualizing Feldera DBSP circuit profiles. It provides shared UI components and utilities for displaying incremental computation performance metrics, circuit graphs, and profiling data across multiple applications.

This package serves as the presentation layer between profiler-lib (the core visualization engine) and consuming applications (web-console, profiler-app).

## Purpose

Enable consistent profiler visualization across the Feldera ecosystem:
- **Reusable Components**: Shared UI components for profile visualization
- **Bundle Processing**: Common utilities for extracting and parsing profile data from support bundles
- **Consistent UX**: Unified user experience across web-console and standalone profiler-app
- **Separation of Concerns**: Decouples visualization logic from application-specific state management

## Architecture

### Component-Based Design

This library follows Svelte 5 patterns with runes for reactive state management. Components are designed to be composable and accept data through props while exposing bindable properties for two-way communication.

### Key Components

#### **ProfilerLayout**
The main layout component orchestrating the complete profiler visualization experience:
- Combines diagram, tooltip, and control elements
- Accepts profile data, dataflow graph, and program source code
- Provides toolbar slots for application-specific controls
- Handles layout and styling coordination

#### **ProfilerDiagram**
Wraps profiler-lib's Cytoscape-based circuit graph visualization:
- Renders DBSP operator graphs with performance metrics
- Manages interaction states and visual feedback
- Integrates with profiler-lib's callback-based API

#### **ProfilerTooltip**
Displays detailed information about selected circuit nodes:
- Shows operator metrics, source code references, and performance data
- Positioned relative to diagram interactions
- Receives structured data through profiler-lib callbacks

#### **ProfileTimestampSelector**
Reusable dropdown for switching between profile snapshots:
- Accepts array of timestamp/files pairs
- Exports bindable selectedTimestamp property
- Conditionally renders when multiple profiles are available

### Utility Functions

#### **Bundle Processing** (`functions/processZipBundle.ts`)

##### `getSuitableProfiles(zipData: Uint8Array): [Date, ZipItem[]][]`
Unzips support bundle once and returns all valid profile timestamps with their associated files. Critical for efficient timestamp switching - ensures unzip only happens once per bundle upload.

##### `processProfileFiles(files: ZipItem[]): Promise<ProcessedProfile>`
Processes already-unzipped profile files into structured data. Works with files from getSuitableProfiles to avoid redundant unzipping.

**Workflow Pattern:**
1. Call getSuitableProfiles once when bundle is uploaded
2. Store the returned [Date, ZipItem[]][] array
3. When user switches timestamps, call processProfileFiles with the selected files
4. No re-unzipping occurs - efficient timestamp navigation

### Data Lineage view

`LineageDiagram` (`src/lib/components/lineage/`) shows the column lineage of a pipeline: tables, views, local views and connectors. It is the "Data Lineage" tab next to the "Dataflow" tab (`components/tabs/LineageTab.svelte`, `DataflowTab.svelte`). web-console uses the same component in the pipeline editor, with data from `GET /v0/pipelines/{name}/dataflow_graph?lineage_only=true`.

| Path | Role |
|---|---|
| `functions/lineage/graph.ts` | `parseLineage`: compiler JSON to a flat, indexed `LineageGraph`. Throws `LineageFormatError`. |
| `functions/lineage/reach.ts` | `computeHighlight`: upstream and downstream marks of a relation, column or connector group selection. A group selection starts from all relations of the group. A column selection walks the cell graph (columns and one row node per relation), so it follows the value sources and row conditions of the column. |
| `functions/lineage/connectors.ts` | Connector and group helpers: `groupMark`, `originLabel`, `groupIconTransport`. `computeConnections` gives the sidebar lists: relations with their connectors. |
| `functions/lineage/simpleLayout.ts`, `fullLayout.ts` | Layout input for Simple and Full mode. Simple mode hides local views. Step mode uses the Full layout input with only its shown nodes. |
| `functions/lineage/step.ts` | Step mode starts with no nodes and a centered search (`LineageStepStart.svelte`). `revealStepNodes` adds the node of each selection and the nodes attached to it. |
| `functions/lineage/search.ts` | `searchLineage`: relations, connector groups by origin, connectors by name, then columns. `LineageSearch.svelte` is the search field of the controls and of Step mode. |
| `components/lineage/lineageDiagramState.svelte.ts` | Selection, mode and layout state. Computes the layout with the `virtual-flow` worker. |
| `components/lineage/LineageSidebar.svelte` | Right sidebar in a common-ui `Drawer`: inline and resizable from 1280px, else a modal overlay. |
| `components/lineage/connectorIcons.ts` | Transport name to vendor logo (`assets/icons/`) or `fd` icon. Unknown transports get `fd-plug-2`. |

- The layout worker is imported as `virtual-flow/layout-worker?worker&inline`, because profiler-app builds to one HTML file.
- web-console has its own copy of the lineage types in `web-console/src/lib/functions/lineage/lineageTypes.ts`, with a compile-time drift check against `functions/lineage/types.ts`.
- The diagram shows one node for each connector group, not for each connector. `parseLineage` groups the connectors by direction and `origin` (a field that the compiler builds from the sanitized endpoint, see `ConnectorLineage.origin` in the SQL compiler). A connector with no origin, or from an older compiler, is a group of one. Node ids are `g<group>`.
- `row_only_reads` are reads that no column or row edge shows, such as `COUNT(*)`. They are always shown, as dashed edges, and the sidebar tags them "row count only".

## Development Workflow

### Package Manager
This project uses **Bun** as the package manager.

### Key Commands
- `bun install` - Install dependencies
- `bun run build` - Build library (also builds profiler-lib dependency)
- `bun run check` - Type checking with svelte-check
- `bun run prepack` - Package for distribution

### Build Process
The prebuild script automatically rebuilds profiler-lib before building this package, ensuring the latest profiler-lib changes are included.

### Testing Strategy
Vitest projects in `vitest.config.ts`:
- `*.spec.ts`: unit tests in node.
- `*.svelte.spec.ts`: component tests in headless Chromium. Lineage component tests set a 1440x900 viewport, because below 1280px the sidebar Drawer is a modal overlay that covers the diagram.
- `*.test.ts`: browser tests of the profiler diagram.

Run `bun run test-unit`, or `bunx vitest run <paths>` after `bun run deps`.

### Formatting
This package uses biome, not prettier. Run `bunx biome check --write <files>` on the files you change. Do not run it on other packages: `virtual-flow` has no formatter.

## Dependencies

### Runtime Dependencies
- **but-unzip**: Browser-based zip extraction for processing support bundles
- **sort-on**: Utility for sorting profile timestamps

### Peer Dependencies
- **svelte ^5.0.0**: Component framework (runes-based reactivity)

### Development Dependencies
- **profiler-lib**: Core visualization engine (workspace dependency)
- **@skeletonlabs/skeleton-svelte**: UI component library for consistent styling
- **@sveltejs/package**: Builds `dist/` (`svelte-package`). There is no SvelteKit app here.

## Integration Points

### web-console
Integrated into TabProfileVisualizer for live pipeline profiling:
- Downloads support bundles from pipeline-manager API
- Allows timestamp selection for multi-snapshot bundles
- Integrates with web-console's authentication and error handling

### profiler-app
Standalone single-page application for offline profile viewing:
- File picker for manual bundle uploads
- Self-contained profiler without backend dependencies
- Builds to single HTML file for distribution

## Key Patterns

### State Management
Components use Svelte 5 runes ($state, $derived, $props) for reactivity. Parent applications manage application-specific state while components handle presentation logic.

### Two-Way Binding
Components expose bindable properties (using $bindable) to allow parent applications to control and react to state changes without prop drilling.

### Slot-Based Composition
ProfilerLayout uses Svelte snippets for toolbar customization, allowing applications to inject their own controls while maintaining consistent layout.

### Incremental Computation Awareness
Components are designed around DBSP's incremental computation model - profile data represents snapshots of circuit execution state at specific timestamps.

## Important Notes

### Bundle Format Requirements
Support bundles must contain three required files per profile timestamp:
- `{timestamp}_circuit_profile.json` - DBSP circuit performance metrics
- `{timestamp}_dataflow_graph.json` - Circuit structure and operator graph
- `{timestamp}_pipeline_config.json` - SQL source code and configuration

The lineage is optional. `processProfileFiles` reads `lineage.json`, else the `lineage` field of the dataflow graph. With no lineage, the Data Lineage tab is disabled.

### Timestamp Extraction
Profile timestamps are extracted from filename prefixes using regex pattern `/^(.*?)_/`. Files without matching prefixes or incomplete file sets are filtered out.

### Build Output
Package is published as ESM module with TypeScript definitions. The `dist/` directory contains compiled components and utilities ready for consumption by other packages.

### Styling Dependencies
Components assume Skeleton UI classes are available in the consuming application. Both web-console and profiler-app include the necessary Skeleton UI setup.

## Related Documentation

For comprehensive repository context and IVM architecture, see `/workspaces/feldera/CLAUDE.md`.

For profiler-lib internals and visualization engine details, see `/workspaces/feldera/js-packages/profiler-lib/CLAUDE.md` (when created).

For web-console integration patterns, see `/workspaces/feldera/js-packages/web-console/CLAUDE.md`.

For profiler-app standalone usage, see `/workspaces/feldera/js-packages/profiler-app/CLAUDE.md`.