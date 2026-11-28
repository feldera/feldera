//! A linear SUM tracks the sum, the count of contributing values, and row
//! multiplicity. The count distinguishes an empty sum from a sum of zero.

use super::{
    count::weight,
    operators::{edge, located},
    Call,
};
use crate::Error;
use feldera_sql_ir::{
    BinaryOp, CircuitEditor, ExpressionId, ExpressionKind as Expr, Field, InnerKind, NodeId,
    TypeId, TypeKind,
};

impl Call {
    pub(super) fn sum(
        &self,
        index: u32,
        edit: &mut CircuitEditor,
        row: ExpressionId,
        result: TypeId,
        next: &mut u64,
    ) -> Result<(NodeId, ExpressionId), Error> {
        let result = edit.with_nullability(result, true)?;
        let empty = edit.typed_null(result)?;
        let input = edit.dereference(row)?;
        let arg = edit.tuple_field(input, index as usize)?;
        let partial = accumulator_type(edit, result)?;
        let zero = edit.numeric_zero(partial)?;
        let cast = edit.cast(arg.into(), arg, edit.expression_type(zero)?)?;
        let cast = if cast != arg {
            located(edit, cast, &self.position)?
        } else {
            arg
        };
        let contribution = self.contribution(edit, row, arg, cast, zero)?;
        let one = weight(edit, row, 1)?;
        let zero = weight(edit, row, 0)?;
        let present = self.contribution(edit, row, arg, one, zero)?;
        let one = weight(edit, row, 1)?;
        let body = edit.tuple_expr(row.into(), false, &[contribution, present, one])?;
        let map = edit.closure_from_variables(body, &[row])?;

        let tuple = edit.variable(edit.expression_type(body)?, next)?;
        let count = edit.tuple_field(tuple, 1)?;
        let zero = weight(edit, row, 0)?;
        let boolean = edit.bool_type(row.into(), false)?;
        let nonempty = edit.binary_expression(row.into(), boolean, BinaryOp::Neq, count, zero)?;
        let nonempty = located(edit, nonempty, &self.position)?;
        let total = edit.tuple_field(tuple, 0)?;
        let total = edit.cast(total.into(), total, result)?;
        let total = located(edit, total, &self.position)?;
        let finish = self.choose(edit, nonempty, total, empty)?;
        let post = edit.closure_from_variables(finish, &[tuple])?;
        let sum = edit.inner_at(
            finish.into(),
            InnerKind::Expression(Expr::LinearAggregate),
            [
                ("map", edge(map)),
                ("postProcess", edge(post)),
                ("emptySetResult", edge(empty)),
                ("type", edge(edit.expression_type(empty)?)),
            ],
        )?;
        Ok((sum, empty))
    }

    fn contribution(
        &self,
        edit: &mut CircuitEditor,
        row: ExpressionId,
        arg: ExpressionId,
        value: ExpressionId,
        zero: ExpressionId,
    ) -> Result<ExpressionId, Error> {
        let present = if edit.nullable(edit.expression_type(arg)?)? {
            let null = edit.null_test(arg)?;
            Some(edit.make_expr(
                null.into(),
                Expr::Unary,
                edit.expression_type(null)?,
                [
                    ("source", edge(null)),
                    ("opcode", Field::Data("NOT".into())),
                ],
            )?)
        } else {
            None
        };
        let filter = if let Some(index) = self.filter {
            let input = edit.dereference(row)?;
            Some(edit.tuple_field(input, index as usize)?)
        } else {
            None
        };
        let condition = match (filter, present) {
            (Some(filter), Some(present)) => {
                let ty = edit.bool_type(row.into(), false)?;
                let and = edit.binary_expression(row.into(), ty, BinaryOp::And, filter, present)?;
                located(edit, and, &self.position)?
            }
            (Some(test), None) | (None, Some(test)) => test,
            (None, None) => return Ok(value),
        };
        self.choose(edit, condition, value, zero)
    }

    fn choose(
        &self,
        edit: &mut CircuitEditor,
        condition: ExpressionId,
        yes: ExpressionId,
        no: ExpressionId,
    ) -> Result<ExpressionId, Error> {
        let expr = edit.make_expr(
            condition.into(),
            Expr::If,
            edit.expression_type(yes)?,
            [
                ("condition", edge(condition)),
                ("positive", edge(yes)),
                ("negative", edge(no)),
            ],
        )?;
        located(edit, expr, &self.position)
    }
}

fn accumulator_type(edit: &mut CircuitEditor, result: TypeId) -> Result<TypeId, Error> {
    if edit.type_kind(result)? == TypeKind::Decimal {
        let number = |key| -> Result<u64, Error> {
            edit.node(result.into())?
                .data(key)
                .and_then(|n| n.as_u64())
                .ok_or_else(|| Error(format!("invalid decimal {key}")))
        };
        let precision = number("precision")?;
        let scale = number("scale")?;
        let (precision, scale) = match precision {
            1..=12 => (precision * 3, scale * 3),
            13..=38 => (38, scale * 38 / precision),
            _ => return Err(Error("invalid decimal SUM precision".into())),
        };
        let id = edit.derive_inner(
            result.into(),
            [
                ("precision", Field::Data(precision.into())),
                ("scale", Field::Data(scale.into())),
                ("mayBeNull", Field::Data(false.into())),
            ],
        )?;
        return Ok(edit.type_id(id)?);
    }
    let width = match edit
        .node(result.into())?
        .data("width")
        .and_then(|n| n.as_u64())
    {
        Some(8 | 16 | 32) => 64,
        Some(64 | 128) => 128,
        _ => return Err(Error("unsupported SUM accumulator width".into())),
    };
    let id = edit.empty_origin_node(
        result.into(),
        InnerKind::Type(TypeKind::Integer),
        [
            ("width", Field::Data(width.into())),
            ("signed", Field::Data(true.into())),
            ("code", Field::Data(format!("INT{width}").into())),
            ("mayBeNull", Field::Data(false.into())),
        ],
    )?;
    Ok(edit.type_id(id)?)
}
