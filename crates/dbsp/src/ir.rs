use feldera_ir::{LirCircuit, LirEdge, LirNode, LirStreamId};

use crate::{Circuit, Stream, circuit::circuit_builder::CircuitBase};

/// Node label indicating that this node implements the output of an
/// MIR operator.
pub const LABEL_MIR_NODE_ID: &str = "mir_node";

impl<C, T> Stream<C, T>
where
    C: Circuit,
{
    /// Sets `id` as both the MIR node id and persistent id of the
    /// source node of the stream.
    pub fn set_persistent_mir_id(&self, id: &str) {
        // There can be at most one MIR label per node.
        assert!(self.get_label(LABEL_MIR_NODE_ID).is_none());
        self.set_label(LABEL_MIR_NODE_ID, id);
        self.set_persistent_id(Some(id));
    }

    /// Get the MIR node id label if any.
    pub fn get_mir_node_id(&self) -> Option<String> {
        self.get_label(LABEL_MIR_NODE_ID)
    }
}

impl dyn CircuitBase {
    fn lir_edges(&self) -> Vec<LirEdge> {
        self.edges()
            .iter()
            .map(|edge| LirEdge {
                stream_id: edge
                    .stream
                    .as_ref()
                    .map(|stream| LirStreamId::new(stream.stream_id().id())),
                from: edge.origin.lir_node_id(),
                to: self.global_id().child(edge.to).lir_node_id(),
            })
            .collect()
    }

    fn lir_edges_recursive(&self) -> Vec<LirEdge> {
        let mut lir_edges = self.lir_edges();
        self.map_subcircuits(&mut |circuit| {
            let mut edges = circuit.lir_edges_recursive();
            lir_edges.append(&mut edges);
            Ok(())
        })
        .unwrap();

        lir_edges
    }

    /// Export circuit in lir format.
    pub fn to_lir(&self) -> LirCircuit {
        let mut nodes: Vec<LirNode> = Vec::new();

        self.map_nodes_recursive(&mut |node| {
            let lir_node = LirNode {
                id: node.global_id().lir_node_id(),
                operation: node.name().into_owned(),
                implements: node
                    .get_label(LABEL_MIR_NODE_ID)
                    .into_iter()
                    .map(String::from)
                    .collect(),
            };
            nodes.push(lir_node);
            Ok(())
        })
        .unwrap();

        let edges = self.lir_edges_recursive();
        LirCircuit { nodes, edges }
    }
}
