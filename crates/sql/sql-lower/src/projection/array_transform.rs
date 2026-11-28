//! Array transformations retained by Calcite's constant reduction.
use super::{array::ArrayConstructor, computed::function_path};
use crate::{
    source_table::{expression_range, ColumnLayout, Ids},
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::{ExpressionObject, ObjectKind},
    operators::ArrayTransform,
    program::Program,
    types::TypeKind,
};
use serde_json::{json, Value};

pub(crate) struct ArrayCall {
    operation: ArrayTransform,
    input: ArrayConstructor,
    result: ColumnLayout,
    position: Value,
    action: Action,
}

enum Action {
    Apply(&'static str),
    CompactIdentity,
    CompactEmpty,
}

impl ArrayCall {
    pub(super) fn resolve(
        program: &Program,
        expr: &ExpressionObject,
    ) -> Result<Option<Self>, Error> {
        let ObjectKind::Call {
            operator,
            arguments,
        } = &expr.kind
        else {
            return Ok(None);
        };
        let graph = &program.expressions;
        let operator = &graph.operators[operator.0 as usize];
        let Some(operation) =
            ArrayTransform::from_operator(&graph.operator_objects[operator.object.0 as usize])
        else {
            return Ok(None);
        };
        let &[arg] = arguments.as_slice() else {
            return Err(Error("array transformation requires one argument".into()));
        };
        let types = &program.table.type_table;
        let arg_ty = &types.types[graph.expressions[arg.0 as usize].ty.0 as usize];
        let result = &types.types[expr.ty.0 as usize];
        let (
            TypeKind::Array {
                element,
                cardinality,
            },
            TypeKind::Array {
                element: result_element,
                cardinality: result_cardinality,
            },
        ) = (&arg_ty.kind, &result.kind)
        else {
            return Err(Error(
                "array transformation requires an array argument and result".into(),
            ));
        };
        let element = &types.types[element.0 as usize];
        let result_element = &types.types[result_element.0 as usize];
        let compact = operation == ArrayTransform::Compact;
        let nullable = element.nullable && (!compact || matches!(element.kind, TypeKind::Null {}));
        if arg_ty.nullable != result.nullable
            || cardinality != result_cardinality
            || element.kind != result_element.kind
            || result_element.nullable != nullable
        {
            return Err(Error(
                "array transformation has an incompatible result type".into(),
            ));
        }
        let action = match operation {
            ArrayTransform::Compact if !element.nullable => Action::CompactIdentity,
            ArrayTransform::Compact if matches!(element.kind, TypeKind::Null {}) => {
                Action::CompactEmpty
            }
            ArrayTransform::Compact => Action::Apply("array_compact_"),
            ArrayTransform::Distinct => Action::Apply("array_distinct"),
            ArrayTransform::Reverse => Action::Apply("array_reverse_"),
        };
        let column = types
            .column_type(expr.ty)
            .ok_or_else(|| Error("unsupported array transformation result".into()))?;
        Ok(Some(Self {
            operation,
            input: ArrayConstructor::resolve(program, arg)?,
            result: ColumnLayout::lower(&column)?,
            position: expression_range(&expr.position),
            action,
        }))
    }

    pub(super) fn digest(&self) -> String {
        format!("{}({})", self.operation.name(), self.input.digest)
    }

    pub(super) fn sql(&self) -> String {
        format!("{}({})", self.operation.name(), self.input.sql)
    }

    pub(super) fn lower(&self, ids: &mut Ids) -> Result<Value, Error> {
        match self.action {
            Action::CompactIdentity => self.input.lower(ids),
            Action::CompactEmpty => Ok(self.input.empty(ids)),
            Action::Apply(function) => {
                let mut expr = ids.node("DBSPApplyExpression", &self.position);
                expr["type"] = self.result.node(ids);
                expr["function"] = function_path(ids, function);
                expr["arguments"] = vec![self.input.lower(ids)?].into();
                Ok(expr)
            }
        }
    }

    pub(super) fn warn(&self, context: &Value, messages: &mut Vec<Value>) {
        let (category, message) = match self.action {
            Action::Apply(_) => {
                let (ArrayTransform::Distinct, Some(TypeKind::Float { flavor })) =
                    (self.operation, self.input.element_kind())
                else {
                    return;
                };
                let subject = format!("floating point values of type {}", flavor.sql_name());
                (
                    "Floating point equality",
                    feldera_sql_rel_model::diagnostics::floating_equality_message(
                        self.operation.name(),
                        &subject,
                    ),
                )
            }
            Action::CompactEmpty | Action::CompactIdentity => {
                let reason = if matches!(self.action, Action::CompactEmpty) {
                    "all elements are null; result is always an empty array"
                } else {
                    "no null elements in the array"
                };
                let location = super::line_suffix(&self.position);
                (
                    "unnecessary function call",
                    format!("{}{location}: {reason}", self.sql()),
                )
            }
        };
        messages.push(json!({
            "type": category, "message": message, "warning": true,
            "continuation": false, "context": context, "range": self.position
        }));
    }
}
