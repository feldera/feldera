//! Bind scalar projections over a table row.

use super::{
    ProjectInput, ProjectValue, Projection, TableColumn, TableOperand, column_ordinal,
    render_column,
};
use crate::{
    Expr, Failure, Spanned,
    frel::{CALCITE, FELDERA},
    program::{extract, graph::insert_type, literal::Cell, source::DeclarationTokens},
    scalar_args, unsupported,
};
use feldera_sql_rel_model::{
    catalog::Name,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::{
        ABS_KEY, ArrayTransform, FloatPredicate, INTERNAL_REGISTRY, NON_BMP_LITERAL_KEY, SIGN_KEY,
        Truncation,
    },
    program::Program,
    source::Origin,
    types::{FloatFlavor, SqlType, TypeKind},
};
use sqlparser_064::ast::{CastKind, Ident};

pub(super) fn projection(
    program: &mut Program,
    expression: &Expr,
    alias: Option<&Ident>,
    columns: &[TableColumn],
    qualifier: &str,
    tokens: &DeclarationTokens<'_>,
    ordinal: usize,
) -> Result<Projection, Failure> {
    let (inner, enclosing) = crate::program::without_parentheses(expression);
    let argument = |value: &Expr| {
        let index = column_ordinal(value, columns, qualifier)?;
        let column = &columns[index];
        Ok(ProjectInput {
            field: index as u32,
            ty: column.ty,
        })
    };
    let render =
        |value: ProjectInput| render_column(qualifier, &columns[value.field as usize].name.name);
    let column = |expr: &Expr| {
        let input = argument(expr)?;
        let (pretty, diagnostic) = render(input);
        Ok((input, pretty, diagnostic))
    };
    let types = &mut program.table.type_table;
    let (value, pretty, diagnostic) = match inner {
        Expr::Value(_) | Expr::UnaryOp { .. } | Expr::TypedString(_) => {
            let cell = Cell::parse(expression)?;
            let source = SqlType {
                nullable: matches!(cell.value, LiteralValue::Null {}),
                kind: cell.kind,
                origin: Origin::Absent {},
            };
            let wrapped = cell.value.non_bmp_result_type(&source);
            let ty = insert_type(types, source);
            let mut value = match cell.value {
                LiteralValue::Integer { value } => ProjectValue::Integer {
                    ty,
                    value: value
                        .parse()
                        .map_err(|_| unsupported("integer projection exceeds BIGINT"))?,
                },
                LiteralValue::Null {} => ProjectValue::Null(ty),
                value => ProjectValue::Literal { ty, value },
            };
            if let Some(result) = wrapped {
                value = ProjectValue::Call {
                    registry: INTERNAL_REGISTRY,
                    key: NON_BMP_LITERAL_KEY,
                    arguments: vec![TableOperand::Computed(Box::new(value))],
                    ty: insert_type(types, result),
                    position: ObjectPosition::Present {
                        position: tokens.literal_position(expression)?,
                        internal: None,
                    },
                };
            }
            (
                value,
                cell.text.render(true).into_owned(),
                cell.text.render(false).into_owned(),
            )
        }
        Expr::Cast {
            kind: kind @ (CastKind::Cast | CastKind::DoubleColon | CastKind::SafeCast),
            expr,
            data_type,
            format: None,
        } => {
            let input = argument(crate::program::without_parentheses(expr).0)?;
            let (target, spelling) = super::null_cast_type(data_type)?;
            let source = &types.types[input.ty.0 as usize];
            if !source.kind.supports_column_cast_to(&target) {
                return Err(unsupported("unsupported column cast"));
            }
            let safe = *kind == CastKind::SafeCast;
            let postfix = *kind == CastKind::DoubleColon;
            let decimal = matches!(target, TypeKind::Decimal { .. });
            let same_kind = source.kind == target;
            let nullable = safe || source.nullable;
            let value = if same_kind && (!safe || (source.nullable && !decimal)) {
                ProjectValue::Column(input)
            } else {
                let annotate = decimal && (safe || !source.kind.fits_decimal(&target));
                let ty = insert_type(
                    types,
                    SqlType {
                        kind: target,
                        nullable,
                        origin: Origin::Absent {},
                    },
                );
                // SAFE_CAST to the same scalar type only widens nullability.
                // Calcite retains both calls for a DECIMAL precision annotation.
                let widen_only = safe && same_kind && !decimal;
                let position = if widen_only {
                    ObjectPosition::Absent {}
                } else if postfix {
                    ObjectPosition::user(tokens.postfix_cast_position(expr, enclosing)?)
                } else {
                    ObjectPosition::user(tokens.cast_position(expr.span(), enclosing)?)
                };
                let cast = ProjectValue::Call {
                    registry: CALCITE,
                    key: if safe && !widen_only {
                        "SqlLibraryOperators.SAFE_CAST"
                    } else {
                        "SqlStdOperatorTable.CAST"
                    },
                    arguments: vec![TableOperand::Column(input)],
                    ty,
                    position: position.clone(),
                };
                if annotate {
                    cast.annotate_decimal(position)
                } else {
                    cast
                }
            };
            let (pretty, diagnostic) = render(input);
            let sql = |column, quoted| {
                let target = spelling.spelling(quoted);
                if postfix {
                    format!("({column} :: {target})")
                } else if safe && !quoted {
                    format!("(SAFE_CAST({column} AS {target}))")
                } else {
                    let name = if safe { "SAFE_CAST" } else { "CAST" };
                    format!("{name}({column} AS {target})")
                }
            };
            (value, sql(pretty, true), sql(diagnostic, false))
        }
        Expr::Extract { field, expr, .. } => {
            let input = argument(expr)?;
            let field = extract::field_name(field)?;
            let operand = types.types[input.ty.0 as usize].clone();
            let ty = extract::result_type(types, &field, &operand.kind, operand.nullable)?;
            let keyword =
                tokens.prefix_keyword(expr.span(), &[sqlparser_064::keywords::Keyword::EXTRACT])?;
            let (pretty, diagnostic) = render(input);
            let display = |column| format!("EXTRACT({field} FROM {column})");
            let (pretty, diagnostic) = (display(pretty), display(diagnostic));
            let flag = TableOperand::time_unit(types, field);
            (
                ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.EXTRACT",
                    arguments: vec![flag, TableOperand::Column(input)],
                    ty,
                    position: ObjectPosition::user(tokens.call_position(keyword, enclosing)?),
                },
                pretty,
                diagnostic,
            )
        }
        Expr::BinaryOp { left, op, right } => {
            super::arithmetic::infix(types, [left, right], op, column, tokens, enclosing)?
        }
        Expr::Function(function) => {
            let (name, arguments) = scalar_args(function)?;
            let name = name.to_ascii_uppercase();
            if name == "MOD" {
                super::arithmetic::modulo(
                    types,
                    &arguments,
                    column,
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else if name == "SPLIT" {
                crate::program::split::column_call(
                    types,
                    &arguments,
                    argument,
                    render,
                    tokens,
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else if let Some(runtime) =
                feldera_sql_rel_model::operators::RuntimeFunction::named(&name)
            {
                crate::program::runtime_call::over_columns(
                    runtime,
                    program,
                    &arguments,
                    argument,
                    render,
                    tokens.call_position(function.name.span(), enclosing)?,
                    tokens,
                )?
            } else if let Some(operation) = ArrayTransform::named(&name) {
                let &[arg] = arguments.as_slice() else {
                    return Err(unsupported("expected one array argument"));
                };
                let input = argument(arg)?;
                if !matches!(
                    types.types[input.ty.0 as usize].kind,
                    TypeKind::Array { .. }
                ) {
                    return Err(unsupported("expected an ARRAY column"));
                }
                let ty = crate::program::array::transform_result_type(operation, types, input.ty)?;
                let (pretty, diagnostic) = render(input);
                (
                    ProjectValue::Call {
                        registry: CALCITE,
                        key: operation.key(),
                        arguments: vec![TableOperand::Column(input)],
                        ty,
                        position: ObjectPosition::user(
                            tokens.call_position(function.name.span(), enclosing)?,
                        ),
                    },
                    format!("{name}({pretty})"),
                    format!("({name}({diagnostic}))"),
                )
            } else if let Some(predicate) = FloatPredicate::named(&name) {
                let &[arg] = arguments.as_slice() else {
                    return Err(unsupported(format!("{name} expects one argument")));
                };
                let input = argument(arg)?;
                let result =
                    FloatPredicate::result(&types.types[input.ty.0 as usize]).ok_or_else(|| {
                        unsupported("expected a numeric floating-point predicate operand")
                    })?;
                let (pretty, diagnostic) = render(input);
                (
                    ProjectValue::Call {
                        registry: CALCITE,
                        key: predicate.key(),
                        arguments: vec![TableOperand::Column(input)],
                        ty: insert_type(types, result),
                        position: ObjectPosition::user(
                            tokens.call_position(function.name.span(), enclosing)?,
                        ),
                    },
                    format!("{name}({pretty})"),
                    format!("{name}({diagnostic})"),
                )
            } else if let Some(truncation) = Truncation::named(&name) {
                let &[value, unit] = arguments.as_slice() else {
                    return Err(unsupported(
                        "expected a temporal column and truncation unit",
                    ));
                };
                let input = argument(value)?;
                crate::program::truncation::column(
                    types,
                    truncation,
                    unit,
                    input,
                    render(input),
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else {
                let (registry, key) = match name.as_str() {
                    "ABS" => (FELDERA, ABS_KEY),
                    "SIGN" => (CALCITE, SIGN_KEY),
                    _ => {
                        return Err(unsupported(format!(
                            "unsupported projected function {name}"
                        )));
                    }
                };
                let [source] = arguments.as_slice() else {
                    return Err(unsupported(format!("expected one {name} argument")));
                };
                let input = argument(source)?;
                let ty = input.ty;
                let kind = &types.types[ty.0 as usize].kind;
                if !matches!(
                    kind,
                    TypeKind::Integer { .. }
                        | TypeKind::Decimal { .. }
                        | TypeKind::Float {
                            flavor: FloatFlavor::Real | FloatFlavor::Double
                        }
                ) {
                    return Err(unsupported(format!("expected a numeric {name} column")));
                }
                let (pretty, diagnostic) = render(input);
                let position =
                    ObjectPosition::user(tokens.call_position(function.name.span(), enclosing)?);
                let mut call = ProjectValue::Call {
                    registry,
                    key,
                    arguments: vec![TableOperand::Column(input)],
                    ty,
                    position: position.clone(),
                };
                if matches!(kind, TypeKind::Decimal { .. }) {
                    call = call.annotate_decimal(position);
                }
                (
                    call,
                    format!("{name}({pretty})"),
                    format!("{name}({diagnostic})"),
                )
            }
        }
        _ => return Err(unsupported("expression outside the computed table slice")),
    };
    let mut result = Projection {
        alias: None,
        name: Name {
            name: format!("EXPR${ordinal}"),
            quoted: true,
        },
        value,
        pretty,
        diagnostic,
    };
    result.apply_alias(alias);
    Ok(result)
}
