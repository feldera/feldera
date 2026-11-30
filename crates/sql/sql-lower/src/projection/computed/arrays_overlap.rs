//! ARRAYS_OVERLAP uses the first array's element type to align its operands.
use super::Computed;
use crate::{
    closure::ExpressionInputs,
    projection::{array::ArrayArgument, interval_count::cast},
    source_table::{ColumnLayout, Ids},
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    column_type::ColumnType,
    diagnostics::{floating_equality_message, floating_subject, floating_type},
    expression_objects::{ExpressionObject, ObjectKind},
    expressions::ExprId,
    operators::RuntimeFunction,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(in crate::projection) fn warn_array_float_equality(
    program: &Program,
    expr: &ExpressionObject,
    context: &Value,
    messages: &mut Vec<Value>,
) {
    let ObjectKind::Call {
        operator,
        arguments,
    } = &expr.kind
    else {
        return;
    };
    let graph = &program.expressions;
    let object = graph.operators[operator.0 as usize].object;
    let object = &graph.operator_objects[object.0 as usize];
    let function = [
        RuntimeFunction::ArrayRemove,
        RuntimeFunction::ArrayPosition,
        RuntimeFunction::ArrayContains,
        RuntimeFunction::ArraysOverlap,
    ]
    .into_iter()
    .find(|function| function.matches(object));
    let (name, ty) = if let Some(op) =
        feldera_sql_rel_model::operators::ArrayCombination::from_operator(object)
            .filter(|op| op.compares_elements)
    {
        (op.name, expr.ty)
    } else if let (Some(function), Some(first)) = (function, arguments.first()) {
        (function.name(), graph.expressions[first.0 as usize].ty)
    } else {
        return;
    };
    let types = &program.table.type_table;
    let TypeKind::Array { element, .. } = types.types[ty.0 as usize].kind else {
        return;
    };
    if let Some(float) = floating_type(types, element) {
        messages.push(serde_json::json!({
            "type": "Floating point equality",
            "message": floating_equality_message(name, &floating_subject(float)),
            "warning": true, "continuation": false, "context": context,
            "range": crate::source_table::expression_range(&expr.position)
        }));
    }
}

pub(super) struct ArraysOverlap {
    args: [ArrayArgument; 2],
    call: Option<OverlapCall>,
}

struct OverlapCall {
    function: String,
    casts: [Option<ColumnLayout>; 2],
    share_left_element: bool,
}

impl ArraysOverlap {
    pub(super) fn resolve(
        program: &Program,
        ids: [ExprId; 2],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let arg_types = ids.map(|id| program.expressions.expressions[id.0 as usize].ty);
        if !RuntimeFunction::ArraysOverlap
            .result(types, arg_types)
            .is_some_and(|ty| ty.matches(types, result))
        {
            return Err(Error("invalid ARRAYS_OVERLAP signature".into()));
        }
        let [left, right] = arg_types.map(|id| &types.types[id.0 as usize]);
        let call = if let (TypeKind::Array { element: a, .. }, TypeKind::Array { element: b, .. }) =
            (&left.kind, &right.kind)
        {
            let a = &types.types[a.0 as usize];
            let b = &types.types[b.0 as usize];
            let descriptor = |ty| {
                types
                    .column_type_of(ty)
                    .ok_or_else(|| Error("unsupported ARRAYS_OVERLAP element type".into()))
            };
            let casts = if a == b {
                [None, None]
            } else {
                let left_layout = ColumnLayout::lower(&descriptor(a)?)?;
                let right_layout = ColumnLayout::lower(&descriptor(b)?)?;
                if left_layout.same_stream_type(&right_layout) {
                    [None, None]
                } else {
                    let target = SqlType {
                        nullable: true,
                        ..a.clone()
                    };
                    let target_descriptor = types
                        .column_type_of(&target)
                        .ok_or_else(|| Error("unsupported ARRAYS_OVERLAP cast target".into()))?;
                    let target_layout = ColumnLayout::lower(&target_descriptor)?;
                    let adjustment = |current: &ColumnLayout, nullable| {
                        if current.same_stream_type(&target_layout) {
                            return Ok(None);
                        }
                        let element = types.column_type_of(&target).ok_or_else(|| {
                            Error("unsupported ARRAYS_OVERLAP cast target".into())
                        })?;
                        ColumnLayout::lower(&ColumnType::Array {
                            nullable,
                            element: Box::new(element),
                        })
                        .map(Some)
                    };
                    [
                        adjustment(&left_layout, left.nullable)?,
                        adjustment(&right_layout, right.nullable)?,
                    ]
                }
            };
            let suffix = |ty: &SqlType| if ty.nullable { 'N' } else { '_' };
            Some(OverlapCall {
                function: format!("arrays_overlap{}{}", suffix(left), suffix(right)),
                casts,
                share_left_element: a.nullable,
            })
        } else {
            None
        };
        let [left, right] = ids;
        Ok(Self {
            args: [
                ArrayArgument::resolve_child(program, left, budget, depth)?,
                ArrayArgument::resolve_child(program, right, budget, depth)?,
            ],
            call,
        })
    }

    pub(super) fn digest(&self) -> String {
        format!(
            "arrays_overlap({}, {})",
            self.args[0].digest(),
            self.args[1].digest()
        )
    }

    pub(super) fn sql(
        &self,
        column: impl Fn(usize) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "ARRAYS_OVERLAP({}, {})",
            self.args[0].sql(&column)?,
            self.args[1].sql(&column)?
        ))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        computed: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let Some(call) = &self.call else {
            let mut literal = ids.generated("DBSPBoolLiteral");
            literal["type"] = computed.result.type_node_with_origin(ids, true);
            return Ok(literal);
        };
        let mut args: Vec<Value> = Vec::with_capacity(2);
        for (index, (value, target)) in self.args.iter().zip(&call.casts).enumerate() {
            let mut arg = value.lower(ids, row, true)?;
            if let Some(target) = target {
                let ty = if index == 1 && call.share_left_element {
                    let element = match &self.args[0] {
                        ArrayArgument::Column(i) => row.array_element_type(*i)?,
                        _ => reference(&args[0]["type"]["typeArgs"][0])?,
                    };
                    let mut ty = target.type_node(ids);
                    ty["typeArgs"] = serde_json::json!([element]);
                    ty
                } else {
                    target.node(ids)
                };
                arg = cast(ids, &computed.position, arg, ty);
            }
            args.push(arg);
        }
        Ok(computed.apply(ids, &call.function, args))
    }
}
