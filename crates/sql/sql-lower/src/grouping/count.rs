//! Count the rows that pass the filter and have a present argument.

use super::operators::{edge, located};
use super::Call;
use crate::Error;
use feldera_sql_ir::{
    CircuitEditor, ExpressionId, ExpressionKind as Expr, Field, InnerKind, NodeId, TypeId,
};

impl Call {
    pub(super) fn count(
        &self,
        argument: Option<u32>,
        edit: &mut CircuitEditor,
        row: ExpressionId,
        result: TypeId,
        next: &mut u64,
    ) -> Result<(NodeId, ExpressionId), Error> {
        let one = weight(edit, row, 1)?;
        let zero = weight(edit, row, 0)?;
        let (body, finish) = if argument.is_some() || self.filter.is_some() {
            let mut indicator = if let Some(index) = argument {
                let input = edit.dereference(row)?;
                let field = edit.tuple_field(input, index as usize)?;
                if edit.nullable(edit.expression_type(field)?)? {
                    let field = edit.clone_if_needed(field)?;
                    let borrowed = edit.borrow_value(field)?;
                    let indicator = edit.make_expr(
                        row.into(),
                        Expr::Unary,
                        result,
                        [
                            ("source", edge(borrowed)),
                            ("opcode", Field::Data("INDICATOR".into())),
                        ],
                    )?;
                    located(edit, indicator, &self.position)?
                } else {
                    weight(edit, row, 1)?
                }
            } else {
                one
            };
            if let Some(filter) = self.filter {
                let input = edit.dereference(row)?;
                let condition = edit.tuple_field(input, filter as usize)?;
                let selected = edit.make_expr(
                    row.into(),
                    Expr::If,
                    edit.expression_type(indicator)?,
                    [
                        ("condition", edge(condition)),
                        ("positive", edge(indicator)),
                        ("negative", edge(zero)),
                    ],
                )?;
                indicator = located(edit, selected, &self.position)?;
            }
            let body = edit.tuple_expr(row.into(), false, &[indicator, one])?;
            let pair_type = edit.expression_type(body)?;
            let pair = edit.variable(pair_type, next)?;
            let first = edit.tuple_field(pair, 0)?;
            let post = edit.closure_from_variables(first, &[pair])?;
            (body, located(edit, post, &self.position)?)
        } else {
            let parameter = edit.named_variable(edit.expression_type(one)?, "t")?;
            (one, edit.closure_from_variables(parameter, &[parameter])?)
        };
        let map = edit.closure_from_variables(body, &[row])?;
        let map = located(edit, map, &self.position)?;
        let linear = edit.inner_at(
            map.into(),
            InnerKind::Expression(Expr::LinearAggregate),
            [
                ("map", edge(map)),
                ("postProcess", edge(finish)),
                ("emptySetResult", edge(zero)),
                ("type", edge(edit.expression_type(zero)?)),
            ],
        )?;
        Ok((linear, zero))
    }
}

pub(super) fn weight(
    edit: &mut CircuitEditor,
    sample: ExpressionId,
    value: i64,
) -> Result<ExpressionId, Error> {
    let ty = edit.empty_origin_node(
        sample.into(),
        InnerKind::Type(feldera_sql_ir::TypeKind::Integer),
        [
            ("width", Field::Data(64.into())),
            ("signed", Field::Data(true.into())),
            ("code", Field::Data("INT64".into())),
            ("mayBeNull", Field::Data(false.into())),
        ],
    )?;
    let ty = edit.type_id(ty)?;
    Ok(edit.make_expr(
        sample.into(),
        Expr::I64Literal,
        ty,
        [("value", Field::Data(value.to_string().into()))],
    )?)
}
