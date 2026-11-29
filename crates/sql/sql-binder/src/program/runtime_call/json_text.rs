//! Implicit VARCHAR arguments to PARSE_JSON and TRY_PARSE_JSON.
use super::ArgumentReduction;
use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{
        ConstantOperand,
        graph::{self, ProjectValue, TableOperand},
        source::DeclarationTokens,
    },
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectKind,
    literals::{LiteralValue, date_to_text, time_to_text},
    operators::{JsonFunction, RuntimeFunction},
    program::Program,
    types::{Precision, SqlType, TimeZone, TypeKind},
};

pub(super) fn accepts(function: RuntimeFunction) -> bool {
    matches!(
        function,
        RuntimeFunction::Json(JsonFunction::Parse | JsonFunction::TryParse)
    )
}

/// Coercion happens before the strict runtime function. Calcite keeps the
/// implicit CAST in the SQL text even when Rex has folded its argument.
fn json_text_type(types: &mut TypeTable, input: TypeId) -> Option<TypeId> {
    let ty = &types.types[input.0 as usize];
    let result = SqlType::varchar(ty.nullable);
    if matches!(ty.kind, TypeKind::Character { .. } | TypeKind::Variant {})
        || !ty.kind.supports_column_cast_to(&result.kind)
    {
        return None;
    }
    Some(graph::insert_type(types, result))
}

/// NULL and whole-second times convert during SQL-to-Rex conversion. DATE,
/// integer and Boolean literals convert in the project-wide reduction.
fn json_text_literal(
    input: &TypeKind,
    literal: &LiteralValue,
    reduce: bool,
) -> Option<(LiteralValue, bool)> {
    let clock = |nanos: u64| {
        let (TypeKind::Time {
            precision: Precision::Specified(p),
            zone: TimeZone::None,
        }
        | TypeKind::Timestamp {
            precision: Precision::Specified(p),
            zone: TimeZone::None,
        }) = input
        else {
            return None;
        };
        if !nanos.is_multiple_of(1_000_000_000) {
            return None;
        }
        time_to_text(nanos, *p)
    };
    let value = match literal {
        LiteralValue::Integer { value } if reduce => value.clone(),
        LiteralValue::Boolean { value } if reduce => if *value { "TRUE" } else { "FALSE" }.into(),
        LiteralValue::Date { epoch_days } if reduce => date_to_text(*epoch_days)?,
        LiteralValue::Time {
            nanoseconds_since_midnight,
        } => clock(*nanoseconds_since_midnight)?,
        LiteralValue::Timestamp {
            epoch_days,
            nanoseconds_since_midnight,
        } => format!(
            "{} {}",
            date_to_text(*epoch_days)?,
            clock(*nanoseconds_since_midnight)?
        ),
        LiteralValue::Null {} => return Some((LiteralValue::Null {}, false)),
        _ => return None,
    };
    let reduced_in_batch = matches!(
        literal,
        LiteralValue::Date { .. } | LiteralValue::Boolean { .. } | LiteralValue::Integer { .. }
    );
    Some((LiteralValue::Character { value }, reduced_in_batch))
}

fn show_json_cast(pretty: &mut String, diagnostic: &mut String) {
    *pretty = format!("CAST({pretty} AS VARCHAR CHARACTER SET `UTF-8`)");
    *diagnostic = format!("CAST({diagnostic} AS VARCHAR)");
}

pub(super) fn coerce_constant(
    program: &mut Program,
    value: &mut ConstantOperand,
    tokens: &DeclarationTokens,
    expr: &Expr,
    reduce: bool,
) -> Result<(), Failure> {
    let Some(ty) = json_text_type(&mut program.table.type_table, value.ty) else {
        return Ok(());
    };
    let argument = &mut program.expressions.expressions[value.root.0 as usize];
    let input = &program.table.type_table.types[value.ty.0 as usize].kind;
    if let ObjectKind::Literal { literal } = &mut argument.kind
        && let Some((text, reduced)) = json_text_literal(input, &literal.value, reduce)
    {
        value.reduction_changed |= reduced;
        literal.value = text;
        literal.ty = ty;
        argument.ty = ty;
    } else {
        value.root = graph::append_calcite_call(
            program,
            "SqlStdOperatorTable.CAST",
            vec![value.root],
            ty,
            tokens.implicit_cast_position(expr)?,
        );
    }
    value.ty = ty;
    show_json_cast(&mut value.display.pretty, &mut value.display.diagnostic);
    Ok(())
}

pub(super) fn coerce_table(
    types: &mut TypeTable,
    (arg, pretty, diagnostic): &mut (TableOperand, String, String),
    tokens: &DeclarationTokens,
    expr: &Expr,
    optimize: bool,
) -> Result<ArgumentReduction, Failure> {
    let Some(ty) = json_text_type(types, arg.ty()) else {
        return Ok(ArgumentReduction::Unchanged);
    };
    show_json_cast(pretty, diagnostic);
    let position = tokens.implicit_cast_position(expr)?;
    let input = std::mem::replace(arg, TableOperand::Null(ty));
    let kind = &types.types[input.ty().0 as usize].kind;
    let folded = match &input {
        TableOperand::Null(_) => Some((LiteralValue::Null {}, false)),
        TableOperand::Computed(value) => match value.as_ref() {
            ProjectValue::Literal { value, .. } => json_text_literal(kind, value, optimize),
            _ => None,
        },
        _ => None,
    };
    let cast = ProjectValue::Call {
        registry: CALCITE,
        key: "SqlStdOperatorTable.CAST",
        arguments: vec![input],
        ty,
        position,
    }
    .into();
    Ok(if let Some((value, in_batch)) = folded {
        *arg = ProjectValue::Literal { ty, value }.into();
        if in_batch {
            ArgumentReduction::Folded(0, cast)
        } else {
            ArgumentReduction::Unchanged
        }
    } else {
        *arg = cast;
        ArgumentReduction::Unchanged
    })
}
