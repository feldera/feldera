//! Linear SUM and AVG track the total, the number of contributing values and
//! the row multiplicity. The count distinguishes an empty input from a zero total.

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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum NumericFold {
    Sum,
    Average,
}

impl NumericFold {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Sum => "SUM",
            Self::Average => "AVG",
        }
    }
}

impl Call {
    pub(super) fn numeric_fold(
        &self,
        kind: NumericFold,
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
        let nullable_partial = accumulator_type(edit, result)?;
        let partial = edit.with_nullability(nullable_partial, false)?;
        let zero = edit.numeric_zero(partial)?;
        let cast = self.cast_at_call(edit, arg, edit.expression_type(zero)?)?;
        let contribution = self.contribution(kind, edit, row, arg, cast, zero)?;
        let one = weight(edit, row, 1)?;
        let zero = weight(edit, row, 0)?;
        let present = self.contribution(kind, edit, row, arg, one, zero)?;
        let one = match kind {
            NumericFold::Sum => weight(edit, row, 1)?,
            NumericFold::Average => {
                let ty = edit.with_nullability(nullable_partial, false)?;
                edit.numeric_one(ty)?
            }
        };
        let body = edit.tuple_expr(row.into(), false, &[contribution, present, one])?;
        let map = edit.closure_from_variables(body, &[row])?;

        let tuple = edit.variable(edit.expression_type(body)?, next)?;
        let count = edit.tuple_field(tuple, 1)?;
        let zero = weight(edit, row, 0)?;
        let boolean = edit.bool_type(row.into(), false)?;
        let nonempty = edit.binary_expression(row.into(), boolean, BinaryOp::Neq, count, zero)?;
        let nonempty = located(edit, nonempty, &self.position)?;
        let total = edit.tuple_field(tuple, 0)?;
        let total = if kind == NumericFold::Average {
            let count = edit.tuple_field(tuple, 1)?;
            let divisor = self.cast_at_call(edit, count, nullable_partial)?;
            let quotient = edit.binary_expression(
                row.into(),
                nullable_partial,
                BinaryOp::Div,
                total,
                divisor,
            )?;
            located(edit, quotient, &self.position)?
        } else {
            total
        };
        let total = self.cast_at_call(edit, total, result)?;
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

    fn cast_at_call(
        &self,
        edit: &mut CircuitEditor,
        input: ExpressionId,
        ty: TypeId,
    ) -> Result<ExpressionId, Error> {
        let cast = edit.cast(input.into(), input, ty)?;
        if cast == input {
            Ok(input)
        } else {
            located(edit, cast, &self.position)
        }
    }

    fn contribution(
        &self,
        kind: NumericFold,
        edit: &mut CircuitEditor,
        row: ExpressionId,
        arg: ExpressionId,
        value: ExpressionId,
        zero: ExpressionId,
    ) -> Result<ExpressionId, Error> {
        let present =
            if kind == NumericFold::Average || edit.nullable(edit.expression_type(arg)?)? {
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
    Ok(edit.integer_type(result, width, true, true)?)
}
