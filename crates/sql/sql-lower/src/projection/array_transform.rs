//! Array transformations retained by Calcite's constant reduction.
use super::{array::ArrayConstructor, computed::function_path};
use crate::{
    closure::RowParameter,
    source_table::{expression_range, ColumnLayout, Ids},
    Error,
};
use feldera_sql_rel_model::{
    diagnostics::{floating_equality_message, floating_subject, floating_type},
    expression_objects::{ExpressionObject, ObjectKind},
    operators::ArrayTransform,
    program::Program,
    types::TypeKind,
    TypeId,
};
use serde_json::{json, Value};

pub(crate) struct ArrayCall {
    operation: ArrayTransform,
    input: Input,
    result: ColumnLayout,
    position: Value,
    action: Action,
    element: TypeId,
}

enum Input {
    Constructor(Box<ArrayConstructor>),
    Column(usize),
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
        let input = match graph.expressions[arg.0 as usize].kind {
            ObjectKind::InputRef { object } => {
                Input::Column(program.table.objects[object.0 as usize].field as usize)
            }
            _ => Input::Constructor(Box::new(ArrayConstructor::resolve_child(
                program, arg, budget, depth,
            )?)),
        };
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
        let argument = match &self.input {
            Input::Constructor(array) => array.digest.clone(),
            Input::Column(index) => format!("${index}"),
        };
        format!("{}({argument})", self.operation.name())
    }

    pub(crate) fn sql(
        &self,
        column: impl FnOnce(usize) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let argument = match &self.input {
            Input::Constructor(array) => array.sql.clone(),
            Input::Column(index) => column(*index)?,
        };
        Ok(format!("{}({argument})", self.operation.name()))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        parameter: &mut RowParameter,
    ) -> Result<Value, Error> {
        if matches!(self.action, Action::CompactEmpty) {
            return match &self.input {
                Input::Constructor(array) => Ok(array.empty(ids)),
                Input::Column(index) => {
                    let mut array = ids.generated("DBSPArrayExpression");
                    array["type"] = parameter.field_type(*index)?.clone();
                    array["data"] = json!([]);
                    Ok(array)
                }
            };
        }
        let input = match &self.input {
            Input::Constructor(array) => array.lower(ids, parameter)?,
            Input::Column(index) => parameter.read_cloned(ids, *index)?,
        };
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
        relation: u32,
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
                // CalciteRexNode renders the operand in the enclosing Project's output
                // row. When that row has no field at the input ordinal it prints the Rex digest.
                let row = program.producers.relations[relation as usize].row;
                let sql = self
                    .sql(|index| {
                        let TypeKind::Row { fields, .. } = &types.types[row.0 as usize].kind else {
                            return Err(Error("expected a projection row".into()));
                        };
                        fields
                            .get(index)
                            .map(|f| super::quote(&f.name.name))
                            .ok_or_else(|| Error("column outside projection row".into()))
                    })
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
