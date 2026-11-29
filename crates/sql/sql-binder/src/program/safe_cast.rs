//! SAFE_CAST of literals keeps a nullable SQL result even when the value is known.
use super::{
    ConstantOperand, graph,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
    table::null_cast_type,
    without_parentheses,
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::OperatorObject,
    program::Program,
    source::Origin,
    types::{FloatFlavor, SqlType, TypeKind},
};
use sqlparser_064::ast::{CastKind, Spanned};

pub(super) fn literal(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expression: &Expr,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    let (expression, enclosing) = without_parentheses(expression);
    let Expr::Cast {
        kind: CastKind::SafeCast,
        expr,
        data_type,
        format: None,
    } = expression
    else {
        return Ok(None);
    };
    let cell = Cell::parse(expr)?;
    let (target, spelling) = null_cast_type(data_type)?;
    let value = converted(&cell, &target)?;
    let mut display = SqlDisplay::atom(spelling.safe_cast(&cell.text.render(true), true));
    display.diagnostic = spelling.safe_cast(&cell.text.render(false), false);

    let nullable = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: target.clone(),
            nullable: true,
            origin: Origin::Absent {},
        },
    );
    let source_is_null = matches!(cell.value, LiteralValue::Null {});
    let reduced = !cell.needs_non_bmp_wrapper() && (fold || source_is_null || cell.kind == target);
    let cast = |program: &mut Program, key: &str, arg, pos| {
        graph::append_constant_call(
            program,
            OperatorObject::Builtin {
                registry: crate::frel::CALCITE.into(),
                registry_version: "1".into(),
                key: key.into(),
            },
            vec![arg],
            nullable,
            pos,
        )
    };
    let null = matches!(value, LiteralValue::Null {});
    let root = if !reduced {
        let arg = cell.emit(program, tokens, expr)?.0;
        let position = ObjectPosition::user(tokens.cast_position(expr.span(), enclosing)?);
        cast(program, "SqlLibraryOperators.SAFE_CAST", arg, position)
    } else if null {
        graph::append_literal(program, nullable, value)
    } else {
        let required = graph::insert_type(
            &mut program.table.type_table,
            SqlType {
                kind: target,
                nullable: false,
                origin: Origin::Absent {},
            },
        );
        let arg = graph::append_literal(program, required, value);
        cast(
            program,
            "SqlStdOperatorTable.CAST",
            arg,
            ObjectPosition::Absent {},
        )
    };
    Ok(Some(ConstantOperand {
        root,
        ty: nullable,
        display,
        folded: reduced && null,
        reduction_changed: reduced && !source_is_null,
    }))
}

fn converted(cell: &Cell, target: &TypeKind) -> Result<LiteralValue, Failure> {
    use LiteralValue::{Boolean, Character, Integer, Null};
    let value = match (&cell.value, target) {
        (Null {}, _) => Null {},
        (Boolean { value }, TypeKind::Boolean {}) => Boolean { value: *value },
        (Character { value }, TypeKind::Boolean {}) => {
            let value = value.trim_matches(|c| c <= ' ');
            if value.eq_ignore_ascii_case("true") {
                Boolean { value: true }
            } else if value.eq_ignore_ascii_case("false") {
                Boolean { value: false }
            } else {
                Null {}
            }
        }
        (
            Character { value } | Integer { value },
            TypeKind::Integer {
                width,
                signed: true,
            },
        ) => value
            .trim_matches(|c| c <= ' ')
            .parse::<i64>()
            .ok()
            .filter(|v| width.contains_signed(*v))
            .map_or(Null {}, |n| Integer {
                value: n.to_string(),
            }),
        (Integer { value }, TypeKind::Boolean {}) => Boolean {
            value: value != "0",
        },
        (
            Character { .. }
            | Integer { .. }
            | LiteralValue::Decimal { .. }
            | LiteralValue::Float64 { .. },
            TypeKind::Float {
                flavor: flavor @ (FloatFlavor::Real | FloatFlavor::Double),
            },
        ) => cell.float_value(*flavor).unwrap_or(Null {}),
        _ => return Err(unsupported("unsupported literal SAFE_CAST conversion")),
    };
    Ok(value)
}
