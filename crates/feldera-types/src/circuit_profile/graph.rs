//! Intermediate representation of a circuit graph, serialized as JSON in
//! circuit profiles.

use serde::Serialize;

type Id = String;

/// Visual representation of a circuit graph.
///
/// The graph consists of a tree of cluster nodes populated with simple nodes.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Graph {
    nodes: ClusterNode,
    edges: Vec<Edge>,
}

impl Graph {
    /// Builds a graph from its root cluster and its edges.
    ///
    /// # Arguments
    ///
    /// * `nodes` - The root cluster, which holds every node of the graph.
    /// * `edges` - The edges between the nodes.
    ///
    /// # Returns
    ///
    /// The graph.
    pub fn new(nodes: ClusterNode, edges: Vec<Edge>) -> Self {
        Self { nodes, edges }
    }

    /// Convert graph to JSON format.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap()
    }
}

/// An operator of the circuit.
#[derive(Clone, Debug, Serialize)]
pub struct SimpleNode {
    id: Id,
    label: String,
}

impl SimpleNode {
    /// Builds a node.
    ///
    /// # Arguments
    ///
    /// * `id` - The node's id, which names the node in the profile's readings and edges.
    /// * `label` - The text the profiler shows for the node.
    ///
    /// # Returns
    ///
    /// The node.
    pub fn new(id: Id, label: String) -> Self {
        Self { id, label }
    }
}

/// A cluster node represents a subcircuit or a region.
#[derive(Clone, Debug, Default, Serialize)]
pub struct ClusterNode {
    id: Id,
    label: String,
    nodes: Vec<Node>,
}

impl ClusterNode {
    /// Builds a cluster.
    ///
    /// # Arguments
    ///
    /// * `id` - The cluster's id, which names it in the profile's readings and edges.
    /// * `label` - The text the profiler shows for the cluster.
    /// * `nodes` - The nodes inside the cluster.
    ///
    /// # Returns
    ///
    /// The cluster.
    pub fn new(id: Id, label: String, nodes: Vec<Node>) -> Self {
        Self { id, label, nodes }
    }
}

/// A node of the graph: an operator, or a cluster of nodes.
#[derive(Clone, Debug, Serialize)]
pub enum Node {
    Simple(SimpleNode),
    Cluster(ClusterNode),
}

impl Node {
    /// Returns the cluster this node is, if it is one.
    ///
    /// # Returns
    ///
    /// The cluster, or `None` for a simple node.
    pub fn cluster(self) -> Option<ClusterNode> {
        match self {
            Self::Simple(_) => None,
            Self::Cluster(cluster_node) => Some(cluster_node),
        }
    }
}

/// An edge between two nodes of the graph.
#[derive(Clone, Debug, Serialize)]
pub struct Edge {
    from_node: Id,
    // Is `from_node` a cluster?
    from_cluster: bool,
    to_node: Id,
    // Is `to_node` a cluster?
    to_cluster: bool,
}

impl Edge {
    /// Builds an edge.
    ///
    /// # Arguments
    ///
    /// * `from_node` - The id of the node the edge leaves.
    /// * `from_cluster` - Whether `from_node` is a cluster.
    /// * `to_node` - The id of the node the edge enters.
    /// * `to_cluster` - Whether `to_node` is a cluster.
    ///
    /// # Returns
    ///
    /// The edge.
    pub fn new(from_node: Id, from_cluster: bool, to_node: Id, to_cluster: bool) -> Self {
        Self {
            from_node,
            from_cluster,
            to_node,
            to_cluster,
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{ClusterNode, Edge, Graph, Node, SimpleNode};

    /// A graph serializes as its root cluster, with nested clusters, and its edges.
    #[test]
    fn graph_serializes_its_nodes_and_edges() {
        let region = ClusterNode::new(
            "n2".to_string(),
            "region".to_string(),
            vec![Node::Simple(SimpleNode::new(
                "n2_0".to_string(),
                "map".to_string(),
            ))],
        );
        let root = ClusterNode::new(
            "n".to_string(),
            "circuit".to_string(),
            vec![
                Node::Simple(SimpleNode::new("n1".to_string(), "input".to_string())),
                Node::Cluster(region),
            ],
        );
        let graph = Graph::new(
            root,
            vec![Edge::new(
                "n1".to_string(),
                false,
                "n2_0".to_string(),
                false,
            )],
        );
        assert_eq!(
            graph.to_json(),
            r#"{"nodes":{"id":"n","label":"circuit","nodes":[{"Simple":{"id":"n1","label":"input"}},{"Cluster":{"id":"n2","label":"region","nodes":[{"Simple":{"id":"n2_0","label":"map"}}]}}]},"edges":[{"from_node":"n1","from_cluster":false,"to_node":"n2_0","to_cluster":false}]}"#
        );
    }

    /// Only a cluster node yields a cluster.
    #[test]
    fn only_a_cluster_node_is_a_cluster() {
        let simple = Node::Simple(SimpleNode::new("n1".to_string(), "map".to_string()));
        assert!(simple.cluster().is_none());
        let cluster = Node::Cluster(ClusterNode::default());
        assert!(cluster.cluster().is_some());
    }
}
