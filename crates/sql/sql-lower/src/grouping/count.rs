//! Lower COUNT to its indexed input, linear aggregate, and output projection.
//! A global aggregate emits one zero row when the input becomes empty.

use super::operators::{edge, located};
use crate::{source_table::range, Error};
use feldera_sql_ir::{
    CircuitEditor, ExpressionId, ExpressionKind as Expr, Field, InnerKind, NodeId, TypeId,
};
use feldera_sql_rel_model::{
    operators::OperatorObject,
    program::Program,
    relation_properties::{Aggregate, OptionalField, OptionalFields},
    types::{IntegerWidth, TypeKind},
};
use serde_json::Value;

pub(crate) struct Count {
    argument: Option<u32>,
    filter: Option<u32>,
    position: Value,
}

impl Count {
    pub(super) fn from_call(program: &Program, call: &Aggregate) -> Result<Self, Error> {
        let result = &program.table.type_table.types[call.ty.0 as usize];
        if !matches!(&program.expressions.operator_objects[call.operator.0 as usize],
            OperatorObject::Builtin { registry, registry_version, key } if registry == "calcite-s1-fixture"
                && registry_version == "1" && key == "SqlStdOperatorTable.COUNT")
            || call.distinct
            || call.approximate
            || call.ignore_nulls
            || !matches!(call.distinct_keys, OptionalFields::Absent {})
            || !call.collation.is_empty()
            || call.direct_arguments != 0
            || call.arguments.len() > 1
            || result.nullable
            || !matches!(
                result.kind,
                TypeKind::Integer {
                    width: IntegerWidth::I64,
                    signed: true
                }
            )
        {
            return Err(Error("expected COUNT(*) or COUNT(column)".into()));
        }
        let pos = &call.position;
        Ok(Self {
            argument: call.arguments.first().copied(),
            filter: match call.filter {
                OptionalField::Absent {} => None,
                OptionalField::Present { field } => Some(field),
            },
            position: range(pos.line, pos.column, pos.end_line, pos.end_column),
        })
    }

    pub(super) fn digest(&self) -> String {
        let arg = self.argument.map_or_else(String::new, |i| format!("${i}"));
        let filter = self
            .filter
            .map_or_else(String::new, |i| format!(" FILTER ${i}"));
        format!("COUNT({arg}){filter}")
    }

    pub(crate) fn sql<'a>(
        &self,
        column: impl Fn(u32) -> Result<&'a str, Error>,
    ) -> Result<String, Error> {
        let argument = self.argument.map(&column).transpose()?.unwrap_or("*");
        let mut sql = format!("COUNT({argument})");
        if let Some(filter) = self.filter {
            sql.push_str(&format!(" FILTER (WHERE {})", column(filter)?));
        }
        Ok(sql)
    }

    pub(super) fn linear(
        &self,
        edit: &mut CircuitEditor,
        row: ExpressionId,
        result: TypeId,
        next: &mut u64,
    ) -> Result<(NodeId, ExpressionId), Error> {
        let one = weight(edit, row, 1)?;
        let zero = weight(edit, row, 0)?;
        let (body, finish) = if self.argument.is_some() || self.filter.is_some() {
            let mut indicator = if let Some(index) = self.argument {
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

fn weight(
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
