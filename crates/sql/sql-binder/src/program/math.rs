//! Bind approximate numeric functions and fold supported literal calls.

use super::{ConstantFolding, ConstantOperand, graph, source::SqlDisplay};
use crate::{Expr, Failure, unsupported};
use feldera_fold_probe::{SemanticsProfile, janino_exact_power, trigonometric_kernel};
use feldera_sql_rel_model::{
    expression_objects::{ObjectKind, ObjectPosition},
    literals::LiteralValue,
    operators::FloatMath,
    program::Program,
    source::Origin,
    types::{FloatFlavor, SqlType, TypeKind},
};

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
    batch: ConstantFolding<'_>,
    bind: impl Fn(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    if !function.accepts_arity(arguments.len()) {
        return Err(unsupported(format!(
            "invalid number of arguments to {}",
            function.name
        )));
    }
    let checkpoint = graph::ExpressionCheckpoint::new(program);
    let mut reducible = true;
    let mut operands = Vec::with_capacity(arguments.len());
    let mut pretty = Vec::with_capacity(arguments.len());
    let mut diagnostic = Vec::with_capacity(arguments.len());
    let mut nullable = false;
    let mut operand_reduced = false;
    for arg in arguments {
        let bound = bind(program, arg)?;
        let ty = &program.table.type_table.types[bound.ty.0 as usize];
        if !FloatMath::accepts_type(&ty.kind) {
            return Err(unsupported("expected a numeric math operand"));
        }
        reducible &= bound.folded && !matches!(ty.kind, TypeKind::Float { .. });
        nullable |= ty.nullable;
        operand_reduced |= bound.reduction_changed;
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
    let literal = if let ConstantFolding::Enabled(failed) = batch
        && reducible
    {
        match (function.name, operands.as_slice()) {
            ("PI", []) => Some(LiteralValue::Float64 {
                bits: std::f64::consts::PI.to_bits(),
            }),
            // The reference executor leaves the batch intact when it tries
            // to evaluate SQRT on exact operands. Approximate operands are
            // ineligible for reduction and their siblings can still fold.
            ("SQRT", [_]) => {
                failed.set(true);
                None
            }
            _ => {
                let literals = operands
                    .iter()
                    .map(|id| {
                        let ObjectKind::Literal { literal } =
                            &program.expressions.expressions[id.0 as usize].kind
                        else {
                            return Err(unsupported("expected a literal math operand"));
                        };
                        Ok(&literal.value)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Some(fold_exact(function.name, &literals)?)
            }
        }
    } else {
        None
    };
    let folded = literal.is_some();
    let root = if let Some(literal) = literal {
        checkpoint.restore(program);
        graph::append_literal(program, ty, literal)
    } else {
        graph::append_constant_call(program, function.operator(), operands, ty, position)
    };
    let mut display = SqlDisplay::atom(format!("{}({})", function.name, pretty.join(", ")));
    display.diagnostic = format!("{}({})", function.name, diagnostic.join(", "));
    Ok(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: folded || operand_reduced,
        display,
    })
}

fn fold_exact(name: &str, operands: &[&LiteralValue]) -> Result<LiteralValue, Failure> {
    if operands.iter().any(|v| matches!(v, LiteralValue::Null {})) {
        return Ok(LiteralValue::Null {});
    }
    let number = |value: &LiteralValue| -> Result<f64, Failure> {
        let (text, _) = value
            .as_exact_decimal()
            .and_then(|n| n.sql_and_digest())
            .ok_or_else(|| unsupported("expected an exact numeric math operand"))?;
        text.parse()
            .map_err(|_| unsupported("invalid numeric math operand"))
    };
    let n = match (name, operands) {
        ("POWER", [base, exponent]) => janino_exact_power(number(base)?, number(exponent)?),
        (_, [value]) => {
            let kernel = trigonometric_kernel(name, SemanticsProfile::LegacyJanino)
                .ok_or_else(|| unsupported(format!("unsupported exact {name} fold")))?;
            kernel(number(value)?)
        }
        _ => return Err(unsupported(format!("unsupported exact {name} fold"))),
    };
    Ok(LiteralValue::Float64 {
        bits: if n.is_nan() { f64::NAN } else { n }.to_bits(),
    })
}
