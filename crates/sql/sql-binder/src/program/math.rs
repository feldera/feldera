//! Bind approximate numeric functions and fold supported literal calls.

use super::{
    ConstantOperand, graph,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
    table::null_cast_type,
};
use crate::{Expr, Failure, unsupported};
use feldera_fold_probe::{SemanticsProfile, trigonometric_kernel};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::{FloatMath, OperatorObject},
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{FloatFlavor, SqlType, TypeKind},
};
use sqlparser_064::ast::{CastKind, Spanned};

pub(super) fn trigonometric_call(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    name: &str,
    arguments: &[&Expr],
    position: impl FnOnce() -> Result<Coordinates, Failure>,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    let Some(kernel) = trigonometric_kernel(name, SemanticsProfile::LegacyJanino) else {
        return Ok(None);
    };
    let &[argument] = arguments else {
        return Err(unsupported("expected one trigonometric argument"));
    };
    let (argument, enclosing) = super::without_parentheses(argument);
    // Calcite folds exact SQL numbers here. With an explicitly approximate
    // argument it converts the literal and leaves the call in a Project.
    let double = TypeKind::Float {
        flavor: FloatFlavor::Double,
    };
    let (argument, cast) = match argument {
        Expr::Cast {
            kind: CastKind::Cast,
            expr,
            data_type,
            format: None,
        } => {
            let (kind, spelling) = null_cast_type(data_type)?;
            if kind != double {
                return Err(unsupported("expected a DOUBLE trigonometric argument"));
            }
            (expr.as_ref(), Some(spelling))
        }
        _ => (argument, None),
    };
    let Ok(literal) = Cell::parse(argument) else {
        return Ok(None);
    };
    let text = literal.text.render(false);
    let number: Option<f64> = match literal.value {
        LiteralValue::Integer { .. } | LiteralValue::Decimal { .. } => Some(
            text.parse()
                .map_err(|_| unsupported("invalid numeric trigonometric argument"))?,
        ),
        LiteralValue::Null {} if matches!(literal.kind, TypeKind::Null {}) => None,
        _ => return Err(unsupported("expected an exact number or NULL")),
    };
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: double,
            nullable: number.is_none(),
            origin: Origin::Absent {},
        },
    );
    let folded = fold && cast.is_none();
    let builtin = |name: &str| OperatorObject::Builtin {
        registry: crate::frel::CALCITE.into(),
        registry_version: "1".into(),
        key: format!("SqlStdOperatorTable.{name}"),
    };
    let input = if fold || (cast.is_some() && number.is_none()) {
        let value = number.map_or(LiteralValue::Null {}, |n| {
            let n = if folded { kernel(n) } else { n };
            LiteralValue::Float64 {
                bits: if n.is_nan() {
                    f64::NAN.to_bits()
                } else {
                    n.to_bits()
                },
            }
        });
        graph::append_literal(program, ty, value)
    } else {
        let (input, _) = literal.emit(program, tokens, argument)?;
        if cast.is_some() {
            graph::append_constant_call(
                program,
                builtin("CAST"),
                vec![input],
                ty,
                ObjectPosition::user(tokens.cast_position(argument.span(), enclosing)?),
            )
        } else {
            input
        }
    };
    let root = if folded {
        input
    } else {
        graph::append_constant_call(
            program,
            builtin(name),
            vec![input],
            ty,
            ObjectPosition::user(position()?),
        )
    };
    let display = match &cast {
        None => SqlDisplay::atom(format!("{name}({text})")),
        Some(cast) => {
            let render = |quoted| format!("{name}(CAST({text} AS {}))", cast.spelling(quoted));
            let mut display = SqlDisplay::atom(render(true));
            display.diagnostic = render(false);
            display
        }
    };
    Ok(Some(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: folded || (fold && number.is_some()),
        display,
    }))
}

pub(super) fn bare_pi(expr: &Expr) -> Option<&sqlparser_064::ast::Ident> {
    match super::without_parentheses(expr).0 {
        Expr::Identifier(id) if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("PI") => {
            Some(id)
        }
        _ => None,
    }
}

pub(super) fn bind_math(
    program: &mut Program,
    function: FloatMath<'_>,
    arguments: &[&Expr],
    position: ObjectPosition,
    fold_pi: bool,
    bind: impl Fn(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    if !function.accepts_arity(arguments.len()) {
        return Err(unsupported(format!(
            "invalid number of arguments to {}",
            function.name
        )));
    }
    let mut operands = Vec::with_capacity(arguments.len());
    let mut pretty = Vec::with_capacity(arguments.len());
    let mut diagnostic = Vec::with_capacity(arguments.len());
    let mut nullable = false;
    for arg in arguments {
        let bound = bind(program, arg)?;
        let ty = &program.table.type_table.types[bound.ty.0 as usize];
        if !FloatMath::accepts_type(&ty.kind) {
            return Err(unsupported("expected a numeric math operand"));
        }
        nullable |= ty.nullable;
        operands.push(bound.root);
        pretty.push(bound.display.pretty);
        diagnostic.push(bound.display.diagnostic);
    }
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: TypeKind::Float {
                flavor: FloatFlavor::Double,
            },
            nullable,
            origin: Origin::Absent {},
        },
    );
    let folded = fold_pi && function.name == "PI";
    let root = if folded {
        graph::append_literal(
            program,
            ty,
            LiteralValue::Float64 {
                bits: std::f64::consts::PI.to_bits(),
            },
        )
    } else {
        graph::append_constant_call(program, function.operator(), operands, ty, position)
    };
    let mut display = SqlDisplay::atom(format!("{}({})", function.name, pretty.join(", ")));
    display.diagnostic = format!("{}({})", function.name, diagnostic.join(", "));
    Ok(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: folded,
        display,
    })
}
