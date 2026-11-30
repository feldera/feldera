//! Unordered ARRAY_AGG accumulates weighted values in a Vec and returns a SQL array.
use super::{
    Call,
    operators::{edge, located},
};
use crate::Error;
use feldera_sql_ir::{
    CircuitEditor, ExpressionId, ExpressionKind as Expr, Field, InnerKind, NodeId, TypeId, TypeKind,
};

fn apply(
    edit: &mut CircuitEditor,
    name: &str,
    result: TypeId,
    args: &[ExpressionId],
) -> Result<ExpressionId, Error> {
    let function = edit.function_path(result.into(), name)?;
    Ok(edit.make_expr(
        function.into(),
        Expr::Apply,
        result,
        [
            ("function", edge(function)),
            (
                "arguments",
                Field::Array(args.iter().copied().map(edge).collect()),
            ),
        ],
    )?)
}

fn boolean(edit: &mut CircuitEditor, at: NodeId, value: bool) -> Result<ExpressionId, Error> {
    let ty = edit.empty_origin_node(
        at,
        InnerKind::Type(TypeKind::Bool),
        [
            ("code", Field::Data("BOOL".into())),
            ("mayBeNull", Field::Data(false.into())),
        ],
    )?;
    Ok(edit.make_expr(
        ty,
        Expr::BoolLiteral,
        edit.type_id(ty)?,
        [("value", Field::Data(value.into()))],
    )?)
}

impl Call {
    pub(super) fn array_agg(
        &self,
        index: u32,
        edit: &mut CircuitEditor,
        row: ExpressionId,
        result: TypeId,
        next: &mut u64,
    ) -> Result<(NodeId, ExpressionId), Error> {
        let nullable = edit.nullable(result)?;
        let vec_type = edit.collection_storage_type(result, nullable)?;
        let required = edit.with_nullability(vec_type, false)?;
        let zero = apply(edit, "vec!", required, &[])?;
        let zero = if nullable {
            edit.some_at(zero.into(), zero)?
        } else {
            zero
        };
        let acc = edit.variable(vec_type, next)?;
        let ref_type = edit.reference_type(vec_type)?;
        let borrow = edit.make_expr(
            acc.into(),
            Expr::Borrow,
            ref_type,
            [("expression", edge(acc)), ("mut", Field::Data(true.into()))],
        )?;
        let input = edit.dereference(row)?;
        let value = edit.tuple_field(input, index as usize)?;
        let value = edit.clone_if_needed(value)?;
        let value = edit.expand_tuple(row.into(), value)?;
        let weight = edit.standard_type(row.into(), TypeKind::Weight)?;
        let weight = edit.named_variable(weight, "t_0")?;
        let distinct = boolean(edit, row.into(), false)?;
        let keep = if let Some(field) = self.filter {
            let input = edit.dereference(row)?;
            edit.tuple_field(input, field as usize)?
        } else {
            boolean(edit, row.into(), true)?
        };
        let void = edit.standard_type(row.into(), TypeKind::Void)?;
        let add = if nullable { "array_aggN" } else { "array_agg" };
        let increment = apply(edit, add, void, &[borrow, value, weight, distinct, keep])?;
        let increment = located(edit, increment, &self.position)?;
        let closure = edit.closure_from_variables(increment, &[acc, row, weight])?;
        let closure = located(edit, closure, &self.position)?;

        let final_acc = edit.variable(vec_type, next)?;
        let convert = if nullable { "to_arrayN" } else { "to_array" };
        let convert = apply(edit, convert, result, &[final_acc])?;
        let finish = edit.closure_from_variables(convert, &[final_acc])?;
        let empty_type = edit.derive_inner(result.into(), [])?;
        let empty = edit.make_expr(
            acc.into(),
            Expr::Array,
            edit.type_id(empty_type)?,
            [("data", Field::Array(vec![]))],
        )?;
        let semigroup = edit.inner_at(
            increment.into(),
            InnerKind::Type(TypeKind::User),
            [
                ("typeArgs", Field::Array(vec![edge(vec_type)])),
                ("name", Field::Data("ConcatSemigroup".into())),
                ("code", Field::Data("SEMIGROUP".into())),
                ("mayBeNull", Field::Data(false.into())),
            ],
        )?;
        let aggregate = edit.inner_at(
            increment.into(),
            InnerKind::Expression(Expr::NonLinearAggregate),
            [
                ("semigroup", edge(semigroup)),
                ("zero", edge(zero)),
                ("increment", edge(closure)),
                ("postProcess", edge(finish)),
                ("emptySetResult", edge(empty)),
                ("type", edge(empty_type)),
            ],
        )?;
        Ok((aggregate, empty))
    }
}
