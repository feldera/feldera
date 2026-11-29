//! COALESCE keeps the operand types in its signature and returns their least
//! common type. Any required operand makes the result required.
use super::{ColumnReferences, DeclarationTokens, ProjectValue, bind_operand};
use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{graph::insert_type, literal_type::common_type},
    unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, program::Program, relation_metadata::Coordinates,
};

pub(super) fn bind(
    program: &mut Program,
    args: &[&Expr],
    scope: ColumnReferences,
    tokens: &DeclarationTokens,
    position: Coordinates,
) -> Result<(ProjectValue, String, String), Failure> {
    let mut values = Vec::with_capacity(args.len());
    let mut pretty = Vec::with_capacity(args.len());
    let mut diagnostic = Vec::with_capacity(args.len());
    let mut result = None;
    let mut nullable = true;
    for arg in args {
        let (value, q, d) = bind_operand(program, arg, scope, tokens)?.expression;
        let ty = value.ty();
        let types = &mut program.table.type_table;
        nullable &= types.types[ty.0 as usize].nullable;
        result = Some(match result {
            Some(other) => common_type(types, other, ty)?,
            None => ty,
        });
        values.push(value);
        pretty.push(q);
        diagnostic.push(d);
    }
    let types = &mut program.table.type_table;
    let result = result.ok_or_else(|| unsupported("COALESCE requires an operand"))?;
    let ty = insert_type(
        types,
        feldera_sql_rel_model::types::SqlType {
            nullable,
            ..types.types[result.0 as usize].clone()
        },
    );
    // Validate every operand before removing unreachable arguments.
    if program.context.options.language.optimization_level >= 2 {
        values.retain(|value| {
            !matches!(
                value,
                ProjectValue::Null(_)
                    | ProjectValue::Literal {
                        value: feldera_sql_rel_model::literals::LiteralValue::Null {},
                        ..
                    }
            )
        });
        if let Some(first_required) = values
            .iter()
            .position(|v| !types.types[v.ty().0 as usize].nullable)
        {
            values.truncate(first_required + 1);
        }
    }
    let value = match values.as_slice() {
        [] => ProjectValue::Null(ty),
        [only] if only.ty() == ty && program.context.options.language.optimization_level >= 2 => {
            values.pop().unwrap()
        }
        _ => ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.COALESCE",
            arguments: values.into_iter().map(Into::into).collect(),
            ty,
            position: ObjectPosition::user(position),
        },
    };
    Ok((
        value,
        format!("COALESCE({})", pretty.join(", ")),
        format!("(COALESCE({}))", diagnostic.join(", ")),
    ))
}

pub(super) fn null_if(
    program: &mut Program,
    args: &[&Expr],
    scope: ColumnReferences,
    tokens: &DeclarationTokens,
    position: Coordinates,
) -> Result<(ProjectValue, String, String), Failure> {
    let [left, right] = args else {
        return Err(unsupported("NULLIF requires two arguments"));
    };
    let (left, pretty_left, diagnostic_left) =
        bind_operand(program, left, scope, tokens)?.expression;
    let (right, pretty_right, diagnostic_right) =
        bind_operand(program, right, scope, tokens)?.expression;
    let types = &mut program.table.type_table;
    common_type(types, left.ty(), right.ty())?;
    let ty = insert_type(
        types,
        feldera_sql_rel_model::types::SqlType {
            nullable: true,
            ..types.types[left.ty().0 as usize].clone()
        },
    );
    Ok((
        ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.NULLIF",
            arguments: vec![left.into(), right.into()],
            ty,
            position: ObjectPosition::user(position),
        },
        format!("NULLIF({pretty_left}, {pretty_right})"),
        format!("(NULLIF({diagnostic_left}, {diagnostic_right}))"),
    ))
}
