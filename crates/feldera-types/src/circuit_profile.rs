//! The circuit profile: what each node of a pipeline's circuit measured on each worker, and the
//! circuit's graph, in the JSON document that the visual profiler reads.
//!
//! The document has three parts:
//!
//! - `metrics`: the catalog of the metrics that the readings name, each with its category and
//!   description ([`CircuitMetric`]). The engine that runs the circuit defines its catalog.
//! - `worker_profiles`: one object per worker, `{"metadata": {node id: readings}}`, where a
//!   node's readings are an [`OperatorMeta`].
//! - `graph`: the circuit's nodes, as a tree of clusters, and its edges ([`Graph`]). The node
//!   ids in `worker_profiles` name nodes of the graph.
//!
//! [`ProfileJsonWriter`] writes the document, and [`ProfileChunks`] writes it one worker at a
//! time.

mod graph;
mod metadata;
mod writer;

pub use graph::{ClusterNode, Edge, Graph, Node, SimpleNode};
pub use metadata::{
    BatchSizeStats, CacheCounts, CircuitMetric, CircuitMetricCategory, MetaItem, MetaLabel,
    MetricId, MetricLabels, MetricReading, OperatorMeta,
};
pub use writer::{ProfileChunks, ProfileJsonWriter};
