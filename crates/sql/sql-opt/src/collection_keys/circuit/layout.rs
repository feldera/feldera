//! The live pass supplies a projection of the Java circuit. The standalone
//! compiler reads the same collection shapes from concrete stream types.
use crate::lineage::OutputShape;
use feldera_sql_ir::{
    CircuitEditor, Error, ExpressionKind, Field, Node, NodeId, OperatorKind as Op, OutputPort,
    TypeKind as Ty,
};
use serde_json::Value;

pub(super) struct KeyLayout {
    pub output: Option<OutputShape>,
    pub input: Option<OutputShape>,
    pub function: Option<NodeId>,
    pub single_rank: bool,
    pub projected: bool,
}

pub(super) fn width(node: &Node, field: &str) -> Option<usize> {
    node.data(field)?.as_u64()?.try_into().ok()
}

impl KeyLayout {
    pub(super) fn projected(node: &Node) -> Self {
        let shape = |fields, index| {
            Some(OutputShape {
                width: width(node, fields)?,
                index_fields: width(node, index),
            })
        };
        Self {
            output: shape("width", "indexWidth"),
            input: shape("inputWidth", "inputIndexWidth"),
            function: node.field("function").and_then(Field::node_id),
            single_rank: node.data("singleRank").and_then(Value::as_bool) == Some(true),
            projected: true,
        }
    }

    pub(super) fn physical(edit: &CircuitEditor, node: &Node) -> Result<Self, Error> {
        let mut function = node.field("function").and_then(Field::node_id);
        let mut single_rank = false;
        if node.operator_kind() == Some(Op::IndexedTopK) {
            function = node.field("outputProducer").and_then(Field::node_id);
            let limit = edit.node(node.edge("limit")?)?;
            single_rank = node.data("numbering").is_some_and(|n| n == "ROW_NUMBER")
                && matches!(
                    limit.inner_kind(),
                    Some(feldera_sql_ir::InnerKind::Expression(
                        ExpressionKind::USizeLiteral
                    ))
                )
                && limit.data("value").is_some_and(|n| n == 1 || n == "1");
        }
        let output = collection_shape(edit, node.field("outputType"))?;
        let input = match node.inputs().next() {
            Some(port) => port_shape(edit, port)?,
            None => None,
        };
        Ok(Self {
            output,
            input,
            function,
            single_rank,
            projected: false,
        })
    }
}

fn port_shape(edit: &CircuitEditor, port: OutputPort) -> Result<Option<OutputShape>, Error> {
    let port = edit.circuit().resolve_output(port)?;
    let producer = edit.node(port.operator)?;
    let ty = match port.number {
        0 => producer.field("outputType"),
        1 => producer.field("errorType"),
        _ => None,
    };
    collection_shape(edit, ty)
}

fn collection_shape(
    edit: &CircuitEditor,
    field: Option<&Field>,
) -> Result<Option<OutputShape>, Error> {
    let Some(ty) = field.and_then(Field::node_id) else {
        return Ok(None);
    };
    let kind = edit.type_kind(edit.type_id(ty)?)?;
    let ty = edit.node(ty)?;
    let tuple_width = |name| -> Result<Option<usize>, Error> {
        let row = edit.node(ty.edge(name)?)?;
        Ok(match row.field("tupFields") {
            Some(Field::Array(fields)) => Some(fields.len()),
            _ => None,
        })
    };
    let index_fields = match kind {
        Ty::IndexedZSet => {
            let Some(index) = tuple_width("keyType")? else {
                return Ok(None);
            };
            Some(index)
        }
        Ty::ZSet => None,
        _ => return Ok(None),
    };
    Ok(tuple_width("elementType")?.map(|values| OutputShape {
        width: values + index_fields.unwrap_or(0),
        index_fields,
    }))
}
