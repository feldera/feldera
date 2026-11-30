//! Scalar functions whose result depends on the types of their row operands.
use super::{ColumnReferences, DeclarationTokens, ProjectValue, bind_operand};
use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{graph::insert_type, literal_type::common_type},
    unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    program::Program,
    relation_metadata::Coordinates,
    types::{IntegerWidth, SqlType, TypeKind},
};

pub(super) fn bind(
    program: &mut Program,
    name: &str,
    args: &[&Expr],
    scope: ColumnReferences,
    tokens: &DeclarationTokens,
    position: Coordinates,
) -> Result<(ProjectValue, String, String), Failure> {
    let mut values = Vec::with_capacity(args.len());
    let mut pretty = Vec::with_capacity(args.len());
    let mut diagnostic = Vec::with_capacity(args.len());
    for arg in args {
        let (value, sql, diag) = bind_operand(program, arg, scope, tokens)?.expression;
        values.push(value);
        pretty.push(sql);
        diagnostic.push(diag);
    }
    let types = &mut program.table.type_table;
    let operands = values
        .iter()
        .map(|v| &types.types[v.ty().0 as usize])
        .collect::<Vec<_>>();
    let nullable = operands.iter().any(|ty| ty.nullable);
    let integer = |ty: &SqlType| matches!(ty.kind, TypeKind::Integer { signed: true, .. });
    let numeric = |ty: &SqlType| {
        integer(ty) || matches!(ty.kind, TypeKind::Decimal { .. } | TypeKind::Float { .. })
    };
    let text = |ty: &SqlType| matches!(ty.kind, TypeKind::Character { .. });
    let valid_extrema =
        matches!(name, "GREATEST" | "LEAST") && operands.iter().all(|ty| numeric(ty));
    let array = feldera_sql_rel_model::operators::ArrayCombination::named(name);
    let valid_arrays = array.is_some_and(|op| op.accepts_arity(operands.len()))
        && operands
            .iter()
            .all(|ty| matches!(ty.kind, TypeKind::Array { .. }));
    let (key, result, parentheses) = match (name, operands.as_slice()) {
        ("CHAR_LENGTH", [arg]) if text(arg) => (
            "SqlStdOperatorTable.CHAR_LENGTH",
            SqlType::signed_integer(IntegerWidth::I32, nullable),
            true,
        ),
        ("REPEAT", [arg, count]) if text(arg) && integer(count) => (
            "SqlLibraryOperators.REPEAT",
            SqlType::varchar(nullable),
            false,
        ),
        ("ROUND" | "TRUNCATE" | "TRUNC", [arg, ..])
            if numeric(arg)
                && (operands.len() == 1
                    || matches!(operands.as_slice(), [_, scale] if matches!(scale.kind, TypeKind::Integer {signed:true,width:IntegerWidth::I32}))) =>
        {
            let key = match name {
                "ROUND" => "SqlStdOperatorTable.ROUND",
                "TRUNC" => "SqlLibraryOperators.TRUNC_BIG_QUERY",
                _ => "SqlStdOperatorTable.TRUNCATE",
            };
            (
                key,
                SqlType {
                    nullable,
                    ..(*arg).clone()
                },
                false,
            )
        }
        ("FLOOR" | "CEIL", [arg]) if numeric(arg) => {
            let mut result = (*arg).clone();
            if let TypeKind::Decimal { scale, .. } = &mut result.kind {
                *scale = 0;
            }
            let key = if name == "FLOOR" {
                "SqlStdOperatorTable.FLOOR"
            } else {
                "SqlStdOperatorTable.CEIL"
            };
            (key, result, false)
        }
        (_, [_, ..]) if valid_extrema || valid_arrays => {
            let mut common = values[0].ty();
            for value in &values[1..] {
                common = common_type(types, common, value.ty())?;
            }
            let key = match name {
                _ if let Some(array) = array => array.key,
                "GREATEST" => "SqlLibraryOperators.GREATEST",
                _ => "SqlLibraryOperators.LEAST",
            };
            (
                key,
                SqlType {
                    nullable,
                    ..types.types[common.0 as usize].clone()
                },
                true,
            )
        }
        _ => return Err(unsupported(format!("unsupported {name} signature"))),
    };
    let decimal = matches!(result.kind, TypeKind::Decimal { .. });
    let position = ObjectPosition::user(position);
    let call = ProjectValue::Call {
        registry: array.map_or(CALCITE, |op| op.registry),
        key,
        arguments: values.into_iter().map(Into::into).collect(),
        ty: insert_type(types, result),
        position: position.clone(),
    };
    let value = if decimal {
        call.annotate_decimal(position)
    } else {
        call
    };
    let diag = format!("{name}({})", diagnostic.join(", "));
    Ok((
        value,
        format!("{name}({})", pretty.join(", ")),
        if parentheses {
            format!("({diag})")
        } else {
            diag
        },
    ))
}
