//! Literal leaves and nested ARRAY or MAP constructors, without source positions.

use crate::{
    TypeId,
    expression_objects::ExpressionObjects,
    expressions::ExprId,
    literals::LiteralValue,
    operators::{ARRAY_CONSTRUCTOR_KEY, MAP_CONSTRUCTOR_KEY, OperatorObject},
};

#[derive(Debug, Eq, Hash, PartialEq)]
pub enum ConstantValue {
    Scalar(TypeId, LiteralValue),
    Array(TypeId, Vec<Self>),
    Map(TypeId, Vec<Self>),
}

impl ConstantValue {
    /// Read the value encoded by a constructor. Calls that still need runtime
    /// evaluation have no constructor value. Shared children count once per use.
    pub fn read(
        graph: &ExpressionObjects,
        id: ExprId,
        budget: &mut usize,
        depth: usize,
    ) -> Option<Self> {
        *budget = budget.checked_sub(1)?;
        let child_depth = depth.checked_sub(1)?;
        if let Some(literal) = graph.literal(id) {
            return Some(Self::Scalar(literal.ty, literal.value.clone()));
        }
        let (
            OperatorObject::Builtin {
                registry,
                registry_version,
                key,
            },
            args,
        ) = graph.scalar_call(id)?
        else {
            return None;
        };
        if registry != "calcite-s1-fixture" || registry_version != "1" {
            return None;
        }
        let constructor = match key.as_str() {
            ARRAY_CONSTRUCTOR_KEY => Self::Array,
            MAP_CONSTRUCTOR_KEY => Self::Map,
            _ => return None,
        };
        let elements = args
            .iter()
            .map(|&arg| Self::read(graph, arg, budget, child_depth))
            .collect::<Option<_>>()?;
        Some(constructor(graph.expressions[id.0 as usize].ty, elements))
    }
}
