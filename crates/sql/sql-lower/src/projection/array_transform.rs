//! Array transformations retained by Calcite's constant reduction.
use super::{array::ArrayArgument, computed::function_path};
use crate::{
    Error,
    closure::ExpressionInputs,
    source_table::{ColumnLayout, Ids, expression_range},
};
use feldera_sql_rel_model::{
    TypeId,
    diagnostics::{floating_equality_message, floating_subject, floating_type},
    expression_objects::{ExpressionObject, ObjectKind},
    operators::ArrayTransform,
    program::Program,
    types::TypeKind,
};
use serde_json::{Value, json};

pub(crate) struct ArrayCall {
    operation: ArrayTransform,
    input: ArrayArgument,
    result: ColumnLayout,
    position: Value,
    action: Action,
    element: TypeId,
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
        let mut limits = feldera_sql_rel_model::ValidationLimits::default();
        Self::resolve_child(program, expr, &mut limits.references, limits.depth)
    }

    pub(super) fn resolve_child(
        program: &Program,
        expr: &ExpressionObject,
        budget: &mut usize,
        depth: usize,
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
        let depth = depth
            .checked_sub(1)
            .ok_or_else(|| Error("array transformation exceeds expression depth limit".into()))?;
        *budget = budget.checked_sub(1).ok_or_else(|| {
            Error("array transformation exceeds expression reference limit".into())
        })?;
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
        let element_id = *element;
        let element = &types.types[element_id.0 as usize];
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
        let action = match (operation, arg_ty.nullable) {
            (ArrayTransform::Compact, _) if !element.nullable => Action::CompactIdentity,
            (ArrayTransform::Compact, _) if matches!(element.kind, TypeKind::Null {}) => {
                Action::CompactEmpty
            }
            (ArrayTransform::Compact, true) => Action::Apply("array_compactN"),
            (ArrayTransform::Compact, false) => Action::Apply("array_compact_"),
            (ArrayTransform::Distinct, true) => Action::Apply("array_distinctN"),
            (ArrayTransform::Distinct, false) => Action::Apply("array_distinct"),
            (ArrayTransform::Reverse, true) => Action::Apply("array_reverseN"),
            (ArrayTransform::Reverse, false) => Action::Apply("array_reverse_"),
        };
        let input = ArrayArgument::resolve_child(program, arg, budget, depth)?;
        let column = types
            .column_type(expr.ty)
            .ok_or_else(|| Error("unsupported array transformation result".into()))?;
        Ok(Some(Self {
            operation,
            input,
            result: ColumnLayout::lower(&column)?,
            position: expression_range(&expr.position),
            action,
            element: element_id,
        }))
    }

    pub(super) fn digest(&self) -> String {
        let argument = self.input.digest();
        format!("{}({argument})", self.operation.name())
    }

    pub(crate) fn sql(
        &self,
        column: impl Fn(usize) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let argument = self.input.sql(&column)?;
        Ok(format!("{}({argument})", self.operation.name()))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        parameter: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        if matches!(self.action, Action::CompactEmpty) {
            // Construct the empty array directly. Building and then discarding
            // the operand could discard the first definition of a shared type.
            return match &self.input {
                ArrayArgument::Constructor(array) => Ok(array.empty(ids)),
                ArrayArgument::Column(index) => {
                    let mut array = ids.generated("DBSPArrayExpression");
                    array["type"] = parameter.field_type(*index)?.clone();
                    array["data"] = json!([]);
                    Ok(array)
                }
                _ => {
                    let mut array = ids.node("DBSPArrayExpression", &self.position);
                    array["type"] = self.result.node(ids);
                    array["data"] = json!([]);
                    Ok(array)
                }
            };
        }
        let input = self.input.lower(ids, parameter, true)?;
        if let Action::Apply(function) = self.action {
            let mut expr = ids.node("DBSPApplyExpression", &self.position);
            expr["type"] = self.result.node(ids);
            expr["function"] = function_path(ids, function);
            expr["arguments"] = vec![input].into();
            Ok(expr)
        } else {
            Ok(input)
        }
    }

    pub(super) fn warn(
        &self,
        program: &Program,
        row: feldera_sql_rel_model::TypeId,
        context: &Value,
        messages: &mut Vec<Value>,
    ) {
        let types = &program.table.type_table;
        let (category, message) = match self.action {
            Action::Apply(_) if self.operation == ArrayTransform::Distinct => {
                let Some(name) = floating_type(types, self.element) else {
                    return;
                };
                (
                    "Floating point equality",
                    floating_equality_message(self.operation.name(), &floating_subject(name)),
                )
            }
            Action::Apply(_) => return,
            Action::CompactEmpty | Action::CompactIdentity => {
                let reason = if matches!(self.action, Action::CompactEmpty) {
                    "all elements are null; result is always an empty array"
                } else {
                    "no null elements in the array"
                };
                let sql = self
                    .sql(|index| super::diagnostic_column(program, row, index))
                    .unwrap_or_else(|_| self.digest());
                (
                    "unnecessary function call",
                    format!("{sql}{}: {reason}", super::line_suffix(&self.position)),
                )
            }
        };
        messages.push(json!({
            "type": category, "message": message, "warning": true,
            "continuation": false, "context": context, "range": self.position
        }));
    }
}
