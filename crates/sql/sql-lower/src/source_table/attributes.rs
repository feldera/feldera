//! Lower table-column constants from catalog value slots to public and circuit metadata.

use super::{location, ColumnLayout, Error, Ids};
use crate::{
    values::{interval, scalar::ScalarLiteral},
    view::reference,
};
use feldera_sql_rel_model::{
    catalog::{CatalogSchema, Column},
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    program::Program,
    types::SqlType,
};
use serde_json::Value;

pub(super) fn lower(
    program: &Program,
    ids: &mut Ids,
    schema: &CatalogSchema,
    column: &Column,
    field: &mut Value,
    metadata: &mut Value,
) -> Result<(), Error> {
    let roots = &program.expressions.value_uses[schema.values as usize].roots;
    // Circuit IDs follow expression-lowering order. Public schema text writes DEFAULT first.
    let lateness = if let Some(slot) = column.lateness {
        let (sql, expression) = lower_value(program, ids, roots[slot as usize], None)?;
        metadata["lateness"] = expression;
        Some(sql)
    } else {
        None
    };
    if let Some(slot) = column.default_value {
        let target = &program.table.type_table.types[column.ty.0 as usize];
        let (sql, expression) = lower_value(
            program,
            ids,
            roots[slot as usize],
            Some((target, &metadata["type"])),
        )?;
        field["default"] = sql.into();
        metadata["defaultValue"] = expression;
    }
    if let Some(lateness) = lateness {
        field["lateness"] = lateness.into();
    }
    if let Some(origin) = &column.default_position {
        metadata["defaultValuePosition"] = location(origin);
    }
    Ok(())
}

/// DEFAULT casts its expression to the column type. LATENESS retains the
/// type of the offset operand, which can differ from the column's type.
fn lower_value(
    program: &Program,
    ids: &mut Ids,
    root: ExprId,
    cast_to: Option<(&SqlType, &Value)>,
) -> Result<(String, Value), Error> {
    let expr = &program.expressions.expressions[root.0 as usize];
    let ObjectKind::Literal { literal } = &expr.kind else {
        return Err(Error(
            "column attribute requires a constant expression".into(),
        ));
    };
    let ty = &program.table.type_table.types[expr.ty.0 as usize];
    if let LiteralValue::Interval { value, unit } = &literal.value {
        if cast_to.is_some() || ty.nullable {
            return Err(Error(
                "unsupported interval column default or nullable lateness".into(),
            ));
        }
        let literal = interval::IntervalLiteral::resolve(&ty.kind, value, *unit)?;
        let expression = literal.lower(ids);
        return Ok((literal.sql, expression));
    }
    if matches!(literal.value, LiteralValue::Null {})
        && !cast_to.is_some_and(|(target, _)| target.nullable)
    {
        return Err(Error(
            "NULL is allowed only in a nullable column default".into(),
        ));
    }
    let value = ScalarLiteral::resolve(ty, &literal.value)?;
    let layout = ColumnLayout::scalar(ty)?;
    let mut literal_type = layout.node(ids);
    let mut lowered = value.expression(ids, ty, &mut literal_type, None)?;
    if let Some((target, target_node)) = cast_to {
        if !layout.same_scalar_type(&ColumnLayout::scalar(target)?) {
            let mut cast = match lowered.get("position") {
                Some(position) => ids.node("DBSPCastExpression", position),
                None => ids.generated("DBSPCastExpression"),
            };
            cast["source"] = lowered;
            cast["type"] = reference(target_node)?;
            cast["safe"] = "SqlUnsafe".into();
            lowered = cast;
        }
    }
    Ok((value.sql, lowered))
}
