// A cytograph is a graph representation suitable for the cytoscape graph layout and rendering tool

import cytoscape, { type EdgeCollection, type EdgeDefinition, type ElementsDefinition, type EdgeSingular, type EventObject, type NodeCollection, type NodeDefinition, type NodeSingular } from 'cytoscape';
import dblclick from 'cytoscape-dblclick';
import { formatQty } from 'common-lib/format';
import { assert, Graph, OMap, Option, type EncodableAsString, NumericRange, Edge } from './util.js';
import { CircuitProfile, ComplexNode, NodeAndMetric, PropertyValue, type DisplayScales, type NodeId } from './profile.js';
import { CircuitSelection } from './selection.js';
import elk from 'cytoscape-elk';
import { Sources } from './dataflow.js';
import { ZSet } from "./zset.js";
import { MetadataSelection } from './metadataSelection.js';
import { type NodeAttributes, type TooltipCell, type ProfilerCallbacks } from './profiler.js';
import { buildGraphStyle, type DiagramTheme, labelWidth, RAISED_EDGE_CLASS } from './diagramTheme.js';
import { installNodeShadows, SELECTED_NODE_CLASS } from './nodeShadow.js';
import { installNodeText } from './nodeText.js';
import { nodeChips } from './chips.js';
import { elkNodeLayoutOptions, regionMinWidth, reserveRegionChipRows } from './regionSize.js';
import { installChipButtons, isToggleable, refreshChips } from './chipButtons.js';
import { notifyObservers, type DiagramObserver } from './diagramObserver.js';
import { Viewport } from './viewport.js';
import { FrozenLayout } from './frozenLayout.js';
import { pauseFrames } from './cytoscapeRenderer.js';
import { EdgeLabelFinder } from './edgeLabels.js';
import { type ElkLayoutOptions, layoutCache, layoutCacheKey, leafPositions, runPresetLayout } from './layoutCache.js';

// The module registers each extension one time, because cytoscape warns when code registers it again.
cytoscape.use(elk);
cytoscape.use(dblclick);

/** A measurement together with a normalized [0, 100] percentile for color scaling. The original
 * `PropertyValue` is preserved so consumers can format on demand (via `.toString()`) or compute
 * over the raw number (via `.getNumericValue()`). */
class SerializedMeasurement {
    constructor(readonly value: PropertyValue, readonly percentile: number) { }

    toString(): string {
        return this.value.toString();
    }
}

/** A matrix of measurements */
class MeasurementMatrix {
    constructor(
        // There should be one column name for each value in the attributes array
        readonly columnNames: Array<string>,
        // Order that the metrics should be displayed in
        readonly metricOrder: Array<string>,
        // Keys are measurement names, arrays contain one element per column name.
        readonly attributes: Map<string, Array<SerializedMeasurement>>,
        // Values added up over the columns, for the metrics that add up.
        readonly totals: Map<string, SerializedMeasurement> = new Map()) {
        for (const a of attributes.entries()) {
            assert(columnNames.length == a[1].length,
                "Measurement count mismatch for '" + a[0] + "':" + columnNames.length + " vs " + a.length);
        }
    }

    attributeCount(): number {
        return this.attributes.size;
    }

    getAttributes(): Map<string, Array<SerializedMeasurement>> {
        return this.attributes;
    }

    getColumnCount(): number {
        return this.columnNames.length;
    }

    toString(): string {
        let result = "";
        for (const a of this.attributes.entries()) {
            result += a[0] + "=[";
            for (const m of a[1]) {
                if (!result.endsWith("["))
                    result += ",";
                result += m;
            }
            result += "\n";
        }
        return result;
    }
}

/** Attributes attached to a cytoscape node. */
class Attributes {
    constructor(
        // Matrix of measurements
        readonly matrix: MeasurementMatrix,
        // Key-value attributes
        readonly keyValues: Map<string, string>,
    ) { };
}

/** Cytoscape graph node that corresponds to a visible node from the circuit profile. */
class GraphNode {
    constructor(
        readonly id: NodeId,
        readonly persistentId: Option<string>,
        readonly label: string,
        // True if the node has children
        readonly hasChildren: boolean,
        // True if the node's children are displayed
        readonly expanded: boolean,
        readonly parent: Option<string>,
        // Source position information
        readonly sources: string,
        // Number of primitive operators inside this node; 0 for a primitive operator itself
        readonly leafCount: number = 0) {
    }

    asString(): string {
        return this.id;
    }

    getParent() {
        return this.parent;
    }

    /**
     * @returns true if the node has source position information
     */
    get hasSourcePosition() {
        return this.sources.length > 0
    }

    /** Returns a data structure understood by cytoscape for a node. */
    getDefinition(theme: DiagramTheme): NodeDefinition {
        const label = this.label === '' ? this.id : `${this.id} ${this.label}`;

        let result = {
            // These data attributes can be used in cytoscape.StylesheetJson to conditionally style the nodes.
            // Example: `{ selector: 'node[?has_source]', css: { ...`
            "data": {
                "id": this.id,
                "label": label,
                "text_width": labelWidth(label),
                // For an expanded node its min width depends on the title and the chip button
                "min_width": this.hasChildren ? regionMinWidth(label, this.leafCount) : 0,
                // `reserveRegionChipRows` sets this value after each layout.
                "min_height": 0,
                "operator": this.label,
                "sources": this.sources,
                "has_source": this.hasSourcePosition,
                "has_children": this.hasChildren,
                // What the counter chip reports, and what `chipButtons.ts` needs to size the pill it
                // hit-tests.
                "leaf_count": this.leafCount,
                // Corner chips; the stylesheet maps this to `background-image`.
                "chips": nodeChips(this.hasSourcePosition, this.leafCount, theme)
            }
        };
        let data = result["data"] as any;
        if (this.parent.isSome())
            data["parent"] = this.parent.unwrap();
        return result;
    }

    getLabel(): string {
        return this.label;
    }

    getId(): NodeId {
        return this.id;
    }

    getSources(): string {
        return this.sources;
    }
}

/** Cytoscape graph edge.
 * Edge ids should be unique per graph to enable computing graph diffs. */
class GraphEdge implements EncodableAsString {
    /** The operators whose output streams this edge stands for. DBSP names a stream by the operator that
     *  writes it, so two edges of `graph` from one operator carry the same stream. */
    private readonly streamSources: Set<NodeId> = new Set();
    /** The number of rows in all the streams of this edge. It is undefined if the profile has no row
     *  count for one or more of the streams. The label then shows no row count, because a partial sum
     *  looks like the full count. It starts at 0, the sum of no streams. */
    private rowCount: number | undefined = 0;

    /** The tooltip of the label of an edge with more than one stream. The label shows only the sum. */
    private static readonly MULTI_STREAM_HINT = "Expand the connected regions to see each stream";

    constructor(readonly source: string, readonly target: string, readonly id: string, readonly backedge: boolean) { }

    /** Adds the output stream of `operator` to the stream count and the row count of this edge.
     *  `streamRows` is the number of rows in the stream, if the profile has it. If it is undefined,
     *  the row count of the edge becomes undefined and stays undefined. If the stream is already
     *  counted, the method does nothing. `label()` shows the two counts. */
    countStreamAndRows(operator: NodeId, streamRows: number | undefined) {
        if (this.streamSources.has(operator))
            return;
        this.streamSources.add(operator);
        this.rowCount = streamRows === undefined || this.rowCount === undefined
            ? undefined
            : this.rowCount + streamRows;
    }

    /** The label of this edge, for example "1.20k rows" text above "3 streams".
     *  - The row count shows only if the profile has the row count of each stream of the edge.
     *  - The stream count shows only if the edge stands for more than one stream. */
    private label(): string | undefined {
        const lines: Array<string> = [];
        if (this.rowCount !== undefined)
            lines.push(`${formatQty(this.rowCount, 'rounded')} rows`);
        const streamCount = this.streamSources.size;
        if (streamCount > 1)
            lines.push(`${streamCount} streams`);
        return lines.length > 0 ? lines.join("\n") : undefined;
    }

    getDefinition(): EdgeDefinition {
        let def: EdgeDefinition = { "data": { "id": this.id, "source": this.source, "target": this.target } };
        const label = this.label();
        if (label !== undefined)
            def.data["label"] = label;
        if (this.streamSources.size > 1)
            def.data["labelHint"] = GraphEdge.MULTI_STREAM_HINT;
        if (this.backedge)
            def["classes"] = "back";
        return def;
    }

    getId(): string {
        return this.id;
    }

    // The label is part of the string, so that `diff` draws the edge again if its label changes.
    asString(): string {
        return this.id + (this.label() ?? "");
    }
}

/** A directed graph which can be displayed using the Cytoscape rendering library. */
export class Cytograph {
    // Maps each node to the collection of all its primitive children
    readonly nodeChildren: OMap<NodeId, Set<NodeId>>;
    readonly nodes: Array<GraphNode>;
    readonly edges: Array<GraphEdge>;
    // Maps the id of each edge in `graph` to the id of the drawn edge that stands for it.
    readonly edgeMap: Map<string, string>;
    // The drawn edges by id, so that parallel edges between two drawn nodes become one edge.
    private readonly edgesById: Map<string, GraphEdge> = new Map();

    constructor(readonly graph: Graph<NodeId>) {
        this.nodes = [];
        this.edges = [];
        this.edgeMap = new Map();
        this.nodeChildren = new OMap();
    }

    addNode(node: GraphNode) {
        this.nodes.push(node);
    }

    /** Adds the drawn edge from `source` to `target` that stands for the edge `original` of `graph`.
     *  All edges of `graph` with the same drawn nodes and the same `back` flag share one drawn edge.
     *  ELK then lays out one edge for each pair of nodes, which makes the layout faster. */
    addDrawnEdge(original: Edge<NodeId>, source: NodeId, target: NodeId, streamRows: number | undefined) {
        // The id depends only on the drawn edge, so that `diff` keeps the edge when other edges change.
        const id = source + "->" + target + (original.back ? ":back" : "");
        let drawn = this.edgesById.get(id);
        if (drawn === undefined) {
            drawn = new GraphEdge(source, target, id, original.back);
            this.edgesById.set(id, drawn);
            this.edges.push(drawn);
        }
        drawn.countStreamAndRows(original.from, streamRows);
        this.edgeMap.set(original.id, id);
    }

    /** Get all the simple nodes inside the specified node. */
    getSimpleNodes(id: NodeId): Set<NodeId> {
        if (this.nodeChildren.has(id))
            return this.nodeChildren.get(id).unwrap();
        return new Set([id]);
    }

    /** Used to convert nodes and edges to a representation understood by cytoscape. */
    getGraphElements(theme: DiagramTheme): ElementsDefinition {
        return {
            "nodes": this.nodes.map(n => n.getDefinition(theme)),
            "edges": this.edges.map(e => e.getDefinition())
        }
    }

    toString(): string {
        return JSON.stringify(this.nodes) + "\n" + JSON.stringify(this.edges);
    }

    // Build the underlying graph data structure where each profile simple node
    // is a graph node.  Nested nodes are ignored.
    static createUnderlyingGraph(profile: CircuitProfile): Graph<NodeId> {
        let g: Graph<NodeId> = new Graph();
        for (const nodeId of profile.simpleNodes.keys()) {
            g.addNode(nodeId);
        }
        for (const edge of profile.edges) {
            let source = edge.source;
            let target = edge.target;
            let weight = 1;
            if (profile.complexNodes.has(target))
                // Do not add edges to complex nodes.
                continue;
            g.addEdge(source, target, weight, edge.back);
        }
        return g;
    }

    /** Given a metric, return the displayed nodes that have the top values for the metric. */
    topNodes(profile: CircuitProfile, metric: string): Array<NodeAndMetric> {
        const displayed = this.nodes
            .filter(node => !node.expanded)
            .map(node => ({ id: node.getId(), label: node.label }));
        return profile.rankNodes(metric, displayed);
    }

    /** The number of rows in the output stream of `operator`, summed over all workers. The sum ignores
     *  the worker selection, because a change of the selection does not rebuild the edges. Undefined
     *  when the profile has no output statistics for the operator. */
    private static outputRows(profile: CircuitProfile, operator: NodeId): number | undefined {
        const node = profile.getNode(operator);
        if (node.isNone())
            return undefined;
        const values = node.unwrap().getMeasurements(Cytograph.OUTPUT_ROWS_METRIC);
        const total = node.unwrap().totalOf(Cytograph.OUTPUT_ROWS_METRIC, values);
        return total.isSome() ? total.unwrap().getNumericValue().unwrapOr(0) : undefined;
    }

    private static readonly OUTPUT_ROWS_METRIC = "output_batches_stats.record_count";

    // Create a Cytograph from a CircuitProfile filtered by the specified selection.
    static fromProfile(profile: CircuitProfile, selection: CircuitSelection): Cytograph {
        let g = this.createUnderlyingGraph(profile);
        let result = new Cytograph(g);
        let inserted = new OMap<NodeId, GraphNode>();
        let sources = profile.sources.unwrapOr(new Sources([]));

        let visibleParents = new Set<NodeId>();
        for (let [nodeId, node] of profile.simpleNodes.entries()) {
            // Find out whether we display this node or only its parent.
            // If the parent is expanded, we display this node.
            let topParent = profile.getTopParent(nodeId);
            const expand = selection.regionsExpanded.contains(topParent);
            if (nodeId !== topParent && !expand) {
                let set = result.nodeChildren.get(topParent);
                if (set.isSome())
                    set.unwrap().add(nodeId);
                else {
                    result.nodeChildren.set(topParent, new Set([nodeId]));
                }
            }

            let hasChildren = false;
            if (!expand && nodeId !== topParent) {
                if (inserted.has(topParent))
                    // Another child has inserted this parent
                    continue;
                nodeId = topParent;
                hasChildren = true;
                node = profile.complexNodes.get(nodeId).unwrap();
                // Note: above we switched the nodeId/node that we are processing.
            }

            let parent = profile.parents.get(node.id);
            if (parent.isSome()) {
                const p = parent.unwrap();
                visibleParents.add(p);
            }
            let src = sources.toString(node.sourcePositions);
            let operation = node instanceof ComplexNode
                // node is complex only when drawn collapsed; show the tables and views hidden inside
                ? node.collapsedOperation()
                : node.operation;
            if (operation === CircuitProfile.Z1_TRACE_OUTPUT)
                // These nodes were modified in the profile.fixZ1Nodes() function.
                operation = CircuitProfile.Z1_TRACE;
            const leafCount = node instanceof ComplexNode ? node.leafCount : 0;
            let graphNode = new GraphNode(nodeId, node.persistentId, operation, hasChildren, expand && hasChildren, parent, src, leafCount);
            result.addNode(graphNode);
            inserted.set(nodeId, graphNode);
        }

        for (const nodeId of profile.complexNodes.keys()) {
            let complex = profile.complexNodes.get(nodeId).unwrap();
            let parent = profile.parents.get(nodeId);
            if (profile.isTop(nodeId) || // always create a node for the toplevel graph
                visibleParents.has(nodeId)) {
                let positions = complex.sourcePositions;
                let src = sources.toString(positions);
                let node = new GraphNode(nodeId, complex.persistentId, complex.operation, true, true, parent, src, complex.leafCount);
                result.addNode(node);
            }
        }

        for (const edge of g.edges) {
            let source = edge.from;
            let target = edge.to;
            let sourceParent = profile.getTopParent(source);
            let targetParent = profile.getTopParent(target);
            if (!selection.regionsExpanded.contains(sourceParent))
                source = sourceParent;
            if (!selection.regionsExpanded.contains(targetParent))
                target = targetParent;

            let sourceNode = inserted.get(source).expect(`Node ${source} not found in visible map`);
            let targetNode = inserted.get(target).expect(`Node ${target} not found in visible map`);
            if (sourceNode === targetNode) {
                // Induced edges can be self-edges; do not add these
                continue;
            }
            result.addDrawnEdge(edge, sourceNode.id, targetNode.id, Cytograph.outputRows(profile, edge.from));
        }
        return result;
    }

    /** Compute the difference between this and the other Cytographs */
    diff(other: Cytograph): GraphDiff {
        let nodes = ZSet.fromIterator(this.nodes);
        let otherNodes = ZSet.fromIterator(other.nodes);
        let nodeDiff = nodes.minus(otherNodes);

        let edges = ZSet.fromIterator(this.edges);
        let otherEdges = ZSet.fromIterator(other.edges);
        let edgeDiff = edges.minus(otherEdges);
        return new GraphDiff(nodeDiff, edgeDiff);
    }
}

/** Represents the diff between two graphs, as a pair of ZSets of nodes and edges. */
class GraphDiff {
    constructor(readonly nodes: ZSet<GraphNode>, readonly edges: ZSet<GraphEdge>) { }

    toString(): string {
        let result = this.nodes.toString();
        result += "\n" + this.edges.toString();
        return result;
    }
}

// The thoroughness of the crossing minimization of ELK. At 2, ELK keeps most of the input order,
// and the input order groups the operators of one SQL statement. Higher values give a few fewer
// crossings, but scatter a statement across the drawing. Do not add `considerModelOrder.strategy`,
// because its sort pass takes about 15 of the 18 s of the layout of a circuit with 1707 nodes.
const ELK_THOROUGHNESS = 2;

/** Handles updates and rendering for the displayed cytograph. */
export class CytographRendering {
    /** The progress message while the graph changes and ELK lays it out. */
    static readonly LAYOUT_MESSAGE = "Computing layout...";
    currentGraph: Cytograph | null;
    readonly cy: cytoscape.Core;
    /**
     * If true do not remove the node information from the screen on mouse leave
     */
    stickyInformation: boolean;
    // The node that the node report shows. A metadata change refreshes the report.
    private reportedNode: NodeId | null = null;
    // The profile and the scales of the last `updateMetadata`, for `computeAttributes`.
    private metadataProfile: CircuitProfile | null = null;
    private displayScales: DisplayScales = new Map();
    // The graph and the mask of the visible workers of the last computation of `displayScales`.
    private scalesGraph: Cytograph | null = null;
    private scalesWorkerMask = "";
    /** Where the view is. */
    private readonly viewport: Viewport;
    /** Everything that reacts to the diagram's lifecycle rather than driving it.
     * The observers are called in the same order they have in the array. */
    private readonly observers: Array<DiagramObserver>;
    // True between `initiateLayout` and its matching `layoutComplete`. Used so `dispose()`
    // can fire a final `onRenderingChange(false)` if the layout was still in flight when the
    // visualizer is torn down — otherwise a consumer's progress bar would stick on screen.
    private renderingInFlight = false;
    /** Resumes the frames that `pauseFrames` paused. Not null while a layout runs. `FrozenLayout`
     *  hides the frames during a layout, but each frame costs a style update and a draw of the whole
     *  changed graph, so the diagram pauses them. */
    private resumeFrames: (() => void) | null = null;
    /** The `layoutCacheKey` of the last layout that started. */
    private layoutKey: string | null = null;
    /** The number of ELK layouts that are running. */
    private elkLayoutsRunning = 0;
    /** The edges that `traceSelection` colored, so that `clearTrace` changes only these edges. */
    private tracedEdges: EdgeCollection;
    /** The edges that have `RAISED_EDGE_CLASS`. `raiseTracedEdges` makes them equal to `tracedEdges`. */
    private raisedEdges: EdgeCollection;
    /** The animation frame request of `scheduleRaise`, or null if no request is pending. */
    private raiseFrame: number | null = null;
    /** `setEvents` adds this listener to the document, and `dispose` removes it. */
    private readonly onDocumentKeyup = (event: KeyboardEvent) => this.keyup(event);
    /** The node that shows as hovered, or null. This is the node under the mouse pointer,
      * or the source of the edge label under the pointer (see `hoverTarget`). */
    private hoveredNode: NodeSingular | null = null;
    private readonly edgeLabels: EdgeLabelFinder;
    /** Removes the chip button listeners from the graph container. `dispose` calls it. */
    private removeChipButtonListeners: () => void = () => { };

    constructor(
        graphContainer: HTMLElement,
        navigatorContainer: HTMLElement,
        private readonly callbacks: ProfilerCallbacks,
        readonly graph: Graph<NodeId>,
        readonly rootNodeId: NodeId,
        readonly selection: CircuitSelection,
        private metadataSelection: MetadataSelection,
        private message: (msg: string) => void,
        private clearMessage: () => void,
        private onTooltipContextChanged: () => void,
        private theme: DiagramTheme = 'light') {
        this.currentGraph = null;
        this.stickyInformation = false;
        // Start with an empty graph
        this.cy = cytoscape({
            container: graphContainer,
            elements: [],
        });
        this.tracedEdges = this.cy.collection();
        this.raisedEdges = this.cy.collection();
        installNodeShadows(this.cy);
        installNodeText(this.cy, () => this.theme);
        this.edgeLabels = new EdgeLabelFinder(this.cy);
        this.cy.style(buildGraphStyle(this.theme));
        this.viewport = new Viewport(
            this.cy,
            navigatorContainer,
            () => this.currentGraph?.nodes.find((node) => node.getId() !== this.rootNodeId)?.getId(),
            this.theme);
        // `FrozenLayout` must be last. At `layoutSettled`, the other observers then change the view
        // while the copy of the old layout still hides the diagram.
        this.observers = [this.viewport, new FrozenLayout(this.cy)];
    }

    /** Redraw the diagram with a different palette. Restyling never moves a node, so this
     *  costs a restyle and a repaint, not a layout. */
    setTheme(theme: DiagramTheme) {
        if (theme === this.theme) {
            return;
        }
        this.theme = theme;
        this.cy.style(buildGraphStyle(theme));
        notifyObservers(this.observers, (observer) => observer.themeChanged?.(theme));
        // Chip images carry the palette inside them, so they are the one piece of per-node data
        // that a theme change has to rewrite. The graph diff keys nodes by id alone, so this
        // cannot ride along on the next `updateGraph`.
        this.cy.startBatch();
        for (const node of this.cy.nodes().toArray()) {
            refreshChips(node, theme);
        }
        this.cy.endBatch();
    }

    /** Metric chosen by the user to drive the color of the nodes. */
    getCurrentMetric(): string {
        return this.metadataSelection.metric;
    }

    /** Center the view on this node after the next layout completes. */
    centerOnNextLayout(node: Option<NodeId>) {
        this.viewport.centerOnNextLayout(node);
    }

    /** Search a node by ID, return 'true' if found. */
    search(value: string): boolean {
        let el = this.cy.getElementById(value);
        // el may be an empty collection
        if (!el.nonempty()) {
            return false;
        }
        this.viewport.center(value);
        this.markSelected(el.nodes());
        return true;
    }

    // Layout to use for the first graph rendering
    readonly initialLayout = {
        animate: false,
        nodeLayoutOptions: elkNodeLayoutOptions,
        // The view is placed on the first node at `FOCUS_ZOOM` instead, so a profile opens at the same
        // zoom a search moves to rather than at whatever fits a whole circuit on screen.
        fit: false,
        nodeDimensionsIncludeLabels: true,
        name: 'elk',
        elk: {
            'algorithm': 'layered',
            'elk.direction': 'DOWN',
            'elk.hierarchyHandling': 'INCLUDE_CHILDREN',
            'elk.layered.thoroughness': ELK_THOROUGHNESS,
            'elk.layered.nodePlacement.strategy': 'BRANDES_KOEPF'
        }
    };

    // Layout to use for subsequent renderings
    readonly layoutOptions = {
        animate: false,
        nodeLayoutOptions: elkNodeLayoutOptions,
        fit: false,
        nodeDimensionsIncludeLabels: true,
        name: 'elk',
        elk: {
            'algorithm': 'layered',
            'elk.direction': 'DOWN',
            'elk.hierarchyHandling': 'INCLUDE_CHILDREN',
            'elk.layered.thoroughness': ELK_THOROUGHNESS
        }
    };

    /** The graph has changed; adjust the display; this completes asynchronously */
    updateGraph(newGraph: Cytograph) {
        notifyObservers(this.observers, (observer) => observer.graphWillChange?.());
        this.cy.startBatch();
        if (this.currentGraph === null) {
            // This is the first graph displayed.
            this.currentGraph = newGraph;
            this.cy.add(newGraph.getGraphElements(this.theme));
            this.cy.endBatch();
            return this.initiateLayout(this.initialLayout);
        } else {
            // Compute a diff between the previous and current graph.
            let graphDiff = newGraph.diff(this.currentGraph);
            this.currentGraph = newGraph;
            this.applyDiff(this.cy, graphDiff);
            this.cy.endBatch();
            return this.initiateLayout(this.layoutOptions);
        }
    }

    topNodes(profile: CircuitProfile, metric: string): Array<NodeAndMetric> {
        return this.currentGraph?.topNodes(profile, metric) || [];
    }

    /** Get a handle to the node in the rendering with the specified id. */
    getRenderedNode(node: NodeId): NodeSingular {
        return this.cy.getElementById(node) as NodeSingular;
    }

    static toMeasurement(m: PropertyValue, range: NumericRange): SerializedMeasurement {
        let percentile;
        let value = m.getNumericValue();
        if (value.isNone())
            percentile = 0;
        else if (!range.isEmpty() && !range.isPoint()) {
            percentile = range.percents(value.unwrap());
        } else {
            percentile = 0;
        }

        return new SerializedMeasurement(m, percentile);
    }

    /** Computes the attributes that the node report of `node` shows, for the current metadata selection. */
    private computeAttributes(node: GraphNode): Attributes {
        const profile = this.metadataProfile!;
        const selection = this.metadataSelection;
        const scales = this.displayScales;
        let workers = selection.workersVisible.getSelectedElements(profile.getWorkerNames());
        // One column per visible worker. Aggregates such as min/max are not produced here:
        // consumers that want them compute them from the per-worker values themselves.
        let columnNames = workers.map(w => w.toString());
        let profileNode = profile.getNode(node.getId()).unwrap();
        let data = new Map<string, Array<SerializedMeasurement>>();
        // Totals over the same workers the cells show, so they match what is displayed.
        let values = new Map<string, PropertyValue>();
        // The readings of each metric on the visible workers
        for (let metric of profileNode.measurements.getMetrics()) {
            let range = scales.get(metric)?.range ?? NumericRange.empty();
            let metrics = profileNode.getMeasurements(metric);
            let selected = selection.workersVisible.getSelectedElements(metrics);
            let measurements: Array<SerializedMeasurement> = [];
            for (const m of selected) {
                measurements.push(CytographRendering.toMeasurement(m, range));
            }
            data.set(metric, measurements);
            let total = profileNode.totalOf(metric, selected);
            if (total.isSome()) {
                values.set(metric, total.unwrap());
            }
        }
        // The toplevel node stands for the whole circuit, so it holds the largest total of
        // every metric and has to be shaded against the metrics beside it instead.
        const overview = node.getId() === this.rootNodeId;
        const shares = overview ? PropertyValue.categoryShares(values) : undefined;
        let totals = new Map<string, SerializedMeasurement>();
        for (const [metric, total] of values) {
            const share = overview
                ? shares!.get(metric) ?? 0
                : PropertyValue.totalShare(total, scales.get(metric)?.maximum);
            totals.set(metric, new SerializedMeasurement(total, share));
        }
        const keyValues = new Map<string, string>();
        keyValues.set("id", node.id);
        if (node.persistentId.isSome()) {
            keyValues.set("persistentId", node.persistentId.unwrap());
        }
        keyValues.set("operation", node.getLabel());
        keyValues.set("kind", profile.complexNodes.has(node.getId()) ? "region" : "operator");
        if (!profile.isTop(node.getId())) {
            // Not shown for the toplevel node
            keyValues.set("consumers", profile.consumerCount(node.getId()).toString());
        }

        let parent = profile.parents.get(node.id);
        if (parent.isSome()) {
            const p = parent.unwrap();
            keyValues.set("parent", p);
        }
        let matrix = new MeasurementMatrix(
            columnNames, [...profileNode.measurements.getMetrics()], data, totals);
        return new Attributes(matrix, keyValues);
    }

    /** Writes the `expanded` and `invisible` data fields of each node, which change with the graph.
     *  Writes only the changed values, because each write restyles the node. */
    private updateNodeFlags() {
        for (const node of this.currentGraph!.nodes) {
            let rendered = this.getRenderedNode(node.getId());
            if (rendered.data("expanded") !== node.expanded) {
                rendered.data("expanded", node.expanded);
            }
            if (node.getId() === this.rootNodeId && rendered.data("invisible") !== true) {
                rendered.data("invisible", true);
            }
        }
    }

    /** Compute the "importance" of each node given a selection, i.e., the way it's highlighted in the rendering. */
    computeImportance(profile: CircuitProfile, selection: MetadataSelection,
        scales: DisplayScales) {
        let range = scales.get(selection.metric)?.range;
        for (const node of this.currentGraph!.nodes) {
            if (node.expanded) { continue; }
            let profileNode = profile.getNode(node.getId()).unwrap();
            let percents = 0;
            if (range !== undefined && !range.isEmpty() && !range.isPoint()) {
                let m = profileNode.getMeasurements(selection.metric);
                let values = m.map(v => v.getNumericValue()).filter(v => v.isSome()).map(v => v.unwrap());
                let max = Math.max(...values, 0);
                percents = range.percents(max);
            }
            let rendered = this.getRenderedNode(node.getId());
            // Cytoscape restyles the node on each write, also when the value does not change.
            if (rendered.data("value") !== percents) {
                rendered.data("value", percents);
            }
        }
    }

    /** The nodes whose readings set the scales: the ones actually drawn.  An expanded region is
     * drawn as the nodes inside it, so those set the scale and it does not; a collapsed one
     * stands for everything inside it.  The root is never drawn. */
    private drawnNodes(): Array<NodeId> {
        return this.currentGraph!.nodes
            .filter(node => !node.expanded && node.getId() !== this.rootNodeId)
            .map(node => node.getId());
    }

    /** The user has changed something in the way they want to visualize metadata; update the rendered graph. */
    updateMetadata(profile: CircuitProfile, selection: MetadataSelection) {
        if (this.currentGraph === null)
            return;
        this.metadataProfile = profile;
        this.metadataSelection = selection;
        // The scales depend only on the drawn nodes and the visible workers, so a metric switch keeps them.
        const workerMask = profile.getWorkerNames()
            .map((_, index) => selection.workersVisible.contains(index) ? "1" : "0").join("");
        if (this.scalesGraph !== this.currentGraph || this.scalesWorkerMask !== workerMask) {
            // One pass over the drawn nodes gives the scales of the node shading, the per-worker bars
            // and the totals, so all three use the same set of nodes.
            this.displayScales = profile.displayScales(this.drawnNodes(),
                values => selection.workersVisible.getSelectedElements(values));
            this.scalesGraph = this.currentGraph;
            this.scalesWorkerMask = workerMask;
        }
        // In a batch, cytoscape restyles each changed node one time, after all writes.
        this.cy.batch(() => {
            this.computeImportance(profile, selection, this.displayScales);
            this.updateNodeFlags();
        });

        // Refresh the tooltip if there's a node currently displayed
        if (this.reportedNode !== null) {
            const node = this.getRenderedNode(this.reportedNode);
            if (node) {
                this.displayNodeAttributes(node);
            }
        }
    }

    /** Called when the graph has changed to trigger a new layout computation. */
    initiateLayout(options: any) {
        if (this.cy === null) {
            return;
        }
        // The layout runs asynchronously; the `true` dispatched here is paired with the
        // `false` dispatched from `layoutComplete()` on the `layoutstop` event. If `.run()`
        // throws synchronously (bad options, cytoscape internal error), we'd never reach
        // `layoutstop` and the consumer's progress bar would stick forever — so reset on the
        // throw before rethrowing.
        this.renderingInFlight = true;
        this.callbacks.onRenderingChange?.(true);
        this.message(CytographRendering.LAYOUT_MESSAGE);
        this.resumeFrames ??= pauseFrames(this.cy);
        try {
            this.runLayout(options);
        } catch (e) {
            this.abandonLayout();
            throw e;
        }
    }

    /** Runs ELK, or moves the nodes to the positions from an earlier ELK layout of the same input. */
    private runLayout(options: ElkLayoutOptions) {
        const key = layoutCacheKey(this.cy, options);
        this.layoutKey = key;
        // A running ELK layout moves the nodes when it finishes. A cached layout must not finish
        // before it, because then the older ELK layout would be the last one on screen.
        const positions = this.elkLayoutsRunning === 0 ? layoutCache.get(key) : undefined;
        if (positions === undefined) {
            const layout = this.cy.layout(options as never);
            layout.one('layoutstop', () => {
                this.elkLayoutsRunning--;
                // If the graph changed during the layout, a newer layout runs, and these positions do
                // not belong to `key`.
                if (this.layoutKey === key) {
                    layoutCache.set(key, leafPositions(this.cy));
                }
            });
            layout.run();
            // The count goes up after `run`, because a `run` that throws emits no `layoutstop`.
            this.elkLayoutsRunning++;
            return;
        }
        // ELK gives its result after `updateGraph` returns. The cached layout also waits, so that the
        // code after `updateGraph` always runs before `layoutComplete`.
        queueMicrotask(() => {
            if (this.cy.destroyed() || this.layoutKey !== key) {
                return;
            }
            try {
                runPresetLayout(this.cy, positions);
            } catch (e) {
                this.abandonLayout();
                throw e;
            }
        });
    }

    /** Undoes what `initiateLayout` started, after a layout throws. No `layoutstop` follows a throw. */
    private abandonLayout() {
        this.endFramePause();
        this.renderingInFlight = false;
        this.callbacks.onRenderingChange?.(false);
        // The observers remove what they show over the changing graph.
        notifyObservers(this.observers, (observer) => observer.layoutFailed?.());
    }

    /** Modify the rendered graph incrementally by applying a diff. */
    applyDiff(cy: cytoscape.Core, diff: GraphDiff) {
        // A parent node must be inserted before its children
        // so we need to compute dependencies between nodes.

        // Maps a node id of a parent to a list of children that are waiting for it
        // to be inserted.
        let childrenWaitingFor: Map<string, Array<GraphNode>> = new Map();
        let toInsert: Array<GraphNode> = new Array();
        // List of node ids for nodes in toInsert
        let inserted: Set<NodeId> = new Set();

        for (const [node, weight] of diff.nodes.entries()) {
            let id = node.getId();
            if (weight > 0) {
                if (node.getParent().isNone()) {
                    toInsert.push(node);
                    inserted.add(id);
                    if (childrenWaitingFor.has(id)) {
                        let waiting = childrenWaitingFor.get(id)!;
                        toInsert.push(...waiting);
                        childrenWaitingFor.delete(id);
                    }
                } else {
                    let parent = node.getParent().unwrap();
                    if (inserted.has(parent)) {
                        toInsert.push(node);
                    } else if (childrenWaitingFor.has(parent)) {
                        childrenWaitingFor.get(parent)!.push(node);
                    } else {
                        childrenWaitingFor.set(parent, new Array(node));
                    }
                }
            } else {
                cy.$id(id).remove();
            }
        }

        // If some parents we are waiting for are not in the current diff, they are
        // hopefully already in the graph; insert them now
        for (const a of childrenWaitingFor.values()) {
            toInsert.push(...a);
        }

        // Now add then to the graph in the right order
        for (const node of toInsert) {
            cy.add(node.getDefinition(this.theme));
        }

        for (const [edge, weight] of diff.edges.entries()) {
            let def = edge.getDefinition();
            if (weight > 0) {
                cy.add(def);
            } else {
                cy.$id(edge.getId()).remove();
            }
        }
    }

    keyup(event: KeyboardEvent) {
        if (event.key === "Escape") {
            this.setStickyNodeInformation(false);
            this.hideNodeInformation();
        }
    }

    setStickyNodeInformation(sticky: boolean) {
        this.stickyInformation = sticky;
    }

    setEvents(callbacks: {
        onNodeDoubleClick?: ((node: NodeId, type: 'group' | 'leaf') => void) | undefined,
        onShowSource?: ((node: NodeId) => void) | undefined
    }) {
        document.addEventListener('keyup', this.onDocumentKeyup);
        // Called here rather than in the constructor because this is where the chips' actions arrive;
        // `setEvents` runs once per instance.
        this.removeChipButtonListeners = installChipButtons(this.cy, () => this.theme, {
            // A click on a code chip also pins the information of its node, and then shows its source.
            // A click on the counter chip expands or collapses the region. `toggleCircuitRegion` hides
            // the node information, because the graph changes.
            onSource: (id) => {
                this.pinNodeInformation(id);
                callbacks.onShowSource?.(id);
            },
            onToggle: (id) => this.toggleCircuitRegion(id, callbacks.onNodeDoubleClick)
        });
        this.cy
            //.on('render', () => console.log("rendering"))
            //.on('layoutstart', () => console.log("start layout"))
            .on('layoutstop', () => this.layoutComplete())
            .on('mouseover', 'node', event => this.hoverPointerTarget(event))
            .on('mouseout', 'node', () => this.setHoveredNode(null))
            .on('mousemove', event => this.hoverPointerTarget(event))
            .on('click', 'node', (e) => this.pinNodeInformation(e.target.id()))
            .on('dblclick', 'node', (e) => {
                let node = e.target as NodeSingular;
                let id = e.target.id();

                if (node === null || !node.data("has_children")) {
                    // Leaf node - dispatch dedicated double click
                    callbacks.onNodeDoubleClick?.(id, 'leaf');
                    return
                }
                if (!isToggleable(node)) {
                    // A nested region expands and collapses with the region around it
                    return;
                }

                // Group node - toggle expand/collapse and dispatch dedicated double click
                this.toggleCircuitRegion(id, callbacks.onNodeDoubleClick);
            });
    }

    /** Show the information of a node, and keep it on screen when the pointer moves to other nodes.
     *  A click on the node and a click on its code chip both call this. */
    private pinNodeInformation(id: NodeId) {
        // Hide the information of the previous node first, so that none of it stays.
        this.hideNodeInformation();
        // Call `onNodeClick` before `displayNodeAttributes`, so that a consumer can tell a click from a
        // refresh after a metric change.
        this.callbacks.onNodeClick?.(id);
        this.setStickyNodeInformation(true);
        this.displayNodeAttributes(this.getRenderedNode(id));
    }

    /** Expand or collapse a circuit region. A double click on the region and a click on its counter
     *  chip both call this. */
    private toggleCircuitRegion(
        id: NodeId,
        onNodeDoubleClick?: ((node: NodeId, type: 'group' | 'leaf') => void) | undefined
    ) {
        this.hideNodeInformation();
        this.setStickyNodeInformation(false);
        // Not centered on afterwards: the layout that follows keeps the viewport (`layoutOptions.fit`
        // is false), so what the user was looking at stays where it was. The view pans to the node only
        // if that layout leaves it off screen.
        notifyObservers(this.observers, (observer) => observer.circuitRegionToggled?.(id));
        onNodeDoubleClick?.(id, 'group');
    }

    layoutComplete() {
        // The graph changed again during this layout, and a newer layout runs. That layout completes
        // the change.
        if (this.elkLayoutsRunning > 0) {
            return;
        }
        reserveRegionChipRows(this.cy);
        this.endFramePause();
        this.clearMessage();
        this.renderingInFlight = false;
        this.callbacks.onRenderingChange?.(false);
        // In order: the viewport settles zoom and pan, then the picture held over the layout comes down
        // onto the finished one.
        notifyObservers(this.observers, (observer) => observer.layoutSettled?.());
    }

    private endFramePause() {
        this.resumeFrames?.();
        this.resumeFrames = null;
    }

    getActualEdgeId(e: Edge<NodeId>): string {
        let edgeId = e.id;
        if (this.currentGraph!.edgeMap.has(edgeId)) {
            return this.currentGraph?.edgeMap.get(edgeId)!;
        }
        return edgeId;
    }

    // Compute the edges reachable to/from a node in the underlying graph
    // Note that the node can be a parent, in this case we compute the
    // edges reachable from ALL its children.
    reachableFrom(id: NodeId, forward: boolean): EdgeCollection {
        // `merge` adds to this collection in place. `union` would make a copy for each edge.
        const result = this.cy.collection();
        for (const node of this.currentGraph!.getSimpleNodes(id)) {
            const reachable = forward
                ? this.graph.reachableFrom(node, e => !e.back)
                : this.graph.canReach(node, e => !e.back);
            for (const e of reachable) {
                result.merge(this.cy.getElementById(this.getActualEdgeId(e)));
            }
        }
        return result;
    }

    /** Hovers the node that a pointer event targets, and shows the hint of the edge label it targets. */
    private hoverPointerTarget(event: EventObject) {
        const { node, label } = this.hoverTarget(event);
        this.setHoveredNode(node);
        this.showLabelHint(label);
    }

    /** The node that a pointer event hovers, and the edge label that the node comes from, if any.
     *  The first match in this list wins:
     *  1. the operator or collapsed region under the pointer,
     *  2. the source of the edge label under the pointer,
     *  3. the expanded region under the pointer, which can be the root node.
     *  So a label inside an expanded region hovers the source of its edge, not the region. */
    private hoverTarget(event: EventObject): { node: NodeSingular | null, label: EdgeSingular | null } {
        const target = event.target;
        const node: NodeSingular | null = target !== this.cy && target.isNode() ? target : null;
        if (node?.isParent() === false) {
            return { node, label: null };
        }
        // An event that `emit` sends has no position.
        const label = event.position === undefined
            ? null
            : this.edgeLabels.edgeAt(event.position.x, event.position.y);
        return label === null ? { node, label } : { node: label.source(), label };
    }

    /** Shows the hint of the edge label `label` as the tooltip of the graph, or no tooltip if `label`
     *  is null or has no hint. */
    private showLabelHint(label: EdgeSingular | null) {
        const hint: string | undefined = label?.data('labelHint');
        const container = this.cy.container();
        if (hint === undefined) {
            container?.removeAttribute('title');
        } else {
            container?.setAttribute('title', hint);
        }
    }

    /** Ends the hover of the last hovered node, and starts the hover of `node`. Does nothing if `node`
     *  is the hovered node. */
    private setHoveredNode(node: NodeSingular | null) {
        if (node?.id() === this.hoveredNode?.id()) {
            return;
        }
        if (this.hoveredNode !== null) {
            this.mouseOut();
        }
        this.hoveredNode = node;
        if (node !== null) {
            this.hoverNode(node);
        }
    }

    /** Starts the hover of `node`. `setHoveredNode` calls it for the node under the pointer, and for the
     *  source of the edge label under the pointer. */
    private hoverNode(node: NodeSingular) {
        if (this.stickyInformation) {
            if (!this.reportIsMarked()) {
                this.traceSelection(node);
            }
            return;
        }
        if (node.isParent()) {
            // Mark the region, so that it glows. Early return to not show its information.
            this.traceSelection(node);
            return;
        }
        this.displayNodeAttributes(node);
    }

    /** True if the node whose information is shown also has the selection mark (see `markSelected`).
     *  False if no information is shown, or if the shown node cannot have the mark: the root node, or a
     *  node that a graph update removed. In these cases, while the information is pinned, a hover moves
     *  the mark (see `hoverNode` and `mouseOut`).
     *
     *  This reads the class on the node, so the result always agrees with what is on screen. */
    private reportIsMarked(): boolean {
        if (this.reportedNode === null) {
            return false;
        }
        return this.getRenderedNode(this.reportedNode).hasClass(SELECTED_NODE_CLASS);
    }

    /** Give `node` the selection mark (`SELECTED_NODE_CLASS`), and remove the mark from all other
     *  nodes. `null` removes the mark from all nodes. A click, a hover and a search all mark the node
     *  they reach. `nodeShadow.ts` paints the mark as an accent glow. */
    markSelected(node: NodeSingular | NodeCollection | null) {
        this.cy.nodes(`.${SELECTED_NODE_CLASS}`).removeClass(SELECTED_NODE_CLASS);
        node?.addClass(SELECTED_NODE_CLASS);
    }

    /** Mark the node whose information is shown, and color the edges that reach it. The root node is
     *  not marked. An expanded region is marked, but its edges are not colored: a region contains many
     *  nodes, and all edges between them would be colored. */
    private traceSelection(node: NodeSingular) {
        this.clearTrace();
        if (node.id() === this.rootNodeId) {
            return;
        }
        this.markSelected(node);
        if (node.isParent()) {
            return;
        }
        const forward = this.reachableFrom(node.id(), true).addClass('highlight-forward');
        const backward = this.reachableFrom(node.id(), false).addClass('highlight-backward');
        // The edges that connect directly to the node get their own colors.
        forward.intersection(node.outgoers('edge')).addClass('highlight-forward-adjacent');
        backward.intersection(node.incomers('edge')).addClass('highlight-backward-adjacent');
        this.tracedEdges = forward.union(backward);
        this.scheduleRaise();
    }

    /** Take the mark and the edge coloring off the diagram, leaving what is reported where it is. */
    private clearTrace() {
        this.markSelected(null);
        this.tracedEdges.removeClass(
            'highlight-forward highlight-backward highlight-forward-adjacent highlight-backward-adjacent');
        this.tracedEdges = this.cy.collection();
        this.scheduleRaise();
    }

    /** Calls `raiseTracedEdges` in the next animation frame. A change of `z-index` makes cytoscape
     *  sort all elements again before it draws. Because of this delay, the frame that shows or removes
     *  a trace does not include the sort. If the trace changes again before the next frame, only the
     *  last trace gets raised. */
    private scheduleRaise() {
        if (this.raiseFrame !== null) {
            return;
        }
        this.raiseFrame = requestAnimationFrame(() => {
            this.raiseFrame = null;
            this.raiseTracedEdges();
        });
    }

    /** Draws the traced edges over the other edges, and the edges of an older trace in the usual order. */
    private raiseTracedEdges() {
        this.raisedEdges.difference(this.tracedEdges).removeClass(RAISED_EDGE_CLASS);
        this.tracedEdges.difference(this.raisedEdges).addClass(RAISED_EDGE_CLASS);
        this.raisedEdges = this.tracedEdges;
    }

    displayNodeAttributes(node: NodeSingular) {
        const nodeId = node.id();
        const graphNode = this.currentGraph?.nodes.find((n) => n.getId() === nodeId);
        if (this.cy === null || graphNode === undefined || this.metadataProfile === null) {
            return;
        }
        const attributes = this.computeAttributes(graphNode);
        const sources = node.data("sources")

        // A metadata change refreshes the report of this node.
        this.reportedNode = nodeId;
        this.onTooltipContextChanged()
        this.traceSelection(node);

        // Build structured tooltip data
        let visible = false;

        const tooltipData: NodeAttributes = {
            nodeId,
            title: "",
            isRegion: false,
            columns: [],
            rows: [],
            attributes: new Map()
        };

        // Add matrix attributes (per-worker metrics)
        if (attributes.matrix.attributeCount() > 0 && attributes.matrix.getColumnCount() > 0) {
            visible = true;

            // Set column headers (worker names)
            const colCount = attributes.matrix.getColumnCount();
            for (let i = 0; i < colCount; i++) {
                tooltipData.columns.push(attributes.matrix.columnNames[i]!);
            }

            // Add rows (metrics)
            const MAX_CELL_COUNT = 40;
            let matrix = attributes.matrix.getAttributes();
            let keys = attributes.matrix.metricOrder;

            for (const key of keys) {
                let values = matrix.get(key)!;
                const cells: TooltipCell[] = [];

                // Limit to MAX_CELL_COUNT cells per metric
                for (let i = 0; i < Math.min(values.length, MAX_CELL_COUNT); i++) {
                    const value = values[i];
                    if (value) {
                        cells.push({
                            value: value.value,
                            percentile: value.percentile
                        });
                    }
                }

                const total = attributes.matrix.totals.get(key);
                tooltipData.rows.push({
                    metric: key,
                    isCurrentMetric: key === this.getCurrentMetric(),
                    cells,
                    total: total && { value: total.value, percentile: total.percentile }
                });
            }
        }

        // Add source position information
        if (sources.length > 0) {
            visible = true;
            tooltipData.sources = sources;
        }

        // Add additional key-value attributes
        if (attributes.keyValues.size !== 0) {
            visible = true;
            for (const [key, value] of attributes.keyValues.entries()) {
                if (key == "id") {
                    tooltipData.title = value + tooltipData.title;
                } else if (key == "operation") {
                    tooltipData.title = tooltipData.title + " " + value;
                } else if (key == "kind") {
                    tooltipData.isRegion = value === "region";
                } else {
                    tooltipData.attributes.set(key, value);
                }
            }
        }

        if (!visible)
            return;

        // Send tooltip data via callback
        this.callbacks.displayNodeAttributes(Option.some(tooltipData), this.stickyInformation);
    }

    /** Ends the hover that `hoverNode` started. If the report is not pinned, hides the report. If the
     *  report is pinned, removes only the trace that the hover added. */
    private mouseOut() {
        if (!this.stickyInformation) {
            this.hideNodeInformation();
            return;
        }
        // What the pointer marked and traced goes with the pointer; the report itself was asked for,
        // and stays.
        if (!this.reportIsMarked()) {
            this.clearTrace();
        }
    }

    hideNodeInformation() {
        this.reportedNode = null;
        this.clearTrace();
        this.onTooltipContextChanged()
        this.callbacks.displayNodeAttributes(Option.none(), false);
    }

    /**
     * Clean up resources when the rendering is no longer needed
     */
    dispose(): void {
        // Destroying cytoscape mid-layout cancels the pending `layoutstop` event, so a
        // consumer driving a progress bar from `onRenderingChange` would never see the
        // matching `false`. Emit it explicitly here for the in-flight case.
        if (this.renderingInFlight) {
            this.renderingInFlight = false;
            this.callbacks.onRenderingChange?.(false);
        }
        this.endFramePause();
        notifyObservers(this.observers, (observer) => observer.dispose?.());
        if (this.raiseFrame !== null) {
            cancelAnimationFrame(this.raiseFrame);
            this.raiseFrame = null;
        }
        document.removeEventListener('keyup', this.onDocumentKeyup);
        this.removeChipButtonListeners();

        this.showLabelHint(null);

        // Destroy the Cytoscape instance
        if (this.cy) {
            this.cy.destroy();
        }

        // Hide tooltip
        this.callbacks.displayNodeAttributes(Option.none(), false);

        // Clear references
        this.currentGraph = null;
    }
}