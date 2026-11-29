//! Bind numeric rounding calls over exact and approximate literals.

use super::{
    ConstantOperand, graph,
    literal::{Cell, CellText},
    source::{DeclarationTokens, SqlDisplay},
    table::null_cast_type,
};
use crate::{DataType, Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::{DecimalRounding, ExactDecimal, LiteralValue},
    operators::OperatorObject,
    program::Program,
    source::Origin,
    types::{FloatFlavor, IntegerWidth, SqlType, TypeKind},
};
use sqlparser_064::ast::{CastKind, ExactNumberInfo, UnaryOperator};

pub(super) fn bind(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    function: sqlparser_064::tokenizer::Span,
    enclosing: usize,
    name: &str,
    arguments: &[&Expr],
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let (value, places) = match arguments {
        [value] => (value, None),
        [value, places] => (value, Some(places)),
        _ => {
            return Err(unsupported(
                "expected a number and an optional rounding scale",
            ));
        }
    };
    if !fold {
        return Err(unsupported("rounding requires runtime evaluation"));
    }
    let mut value = Operand::parse(value)?;
    let mut places = places.map(|expr| Cell::parse(expr)).transpose()?;
    let digits = match &places {
        None => Some(0),
        Some(scale) => scale.as_nullable_integer()?,
    };
    if let Some(scale) = &mut places
        && matches!(scale.kind, TypeKind::Null {})
    {
        // Calcite validates an unknown scale as its default fractional DECIMAL.
        // With two unknowns it also infers that type for the value.
        let ty = DataType::Decimal(ExactNumberInfo::PrecisionAndScale(38, 19));
        let (kind, text) = null_cast_type(&ty)?;
        scale.text = CellText::cast_null(text, false);
        if matches!(value.kind, TypeKind::Null {}) {
            value.kind = kind;
            value.display = SqlDisplay::literal(&scale.text);
        }
    }
    let render = |quoted| {
        let operand = if quoted {
            &value.display.pretty
        } else {
            &value.display.diagnostic
        };
        match &places {
            None => format!("{name}({operand})"),
            Some(places) => format!("{name}({operand}, {})", places.text.render(quoted)),
        }
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = render(false);
    let integral = matches!(name, "CEIL" | "FLOOR");
    if matches!(value.kind, TypeKind::Float { .. })
        && !(integral && matches!(value.value, LiteralValue::Null {}))
    {
        // Rex reduces the numeric cast but retains the floating-point call.
        let nullable = matches!(value.value, LiteralValue::Null {});
        let operand_ty = graph::insert_type(
            &mut program.table.type_table,
            SqlType {
                nullable,
                origin: Origin::Absent {},
                kind: value.kind.clone(),
            },
        );
        let mut operand = graph::append_literal(program, operand_ty, value.value);
        if value.negate_float {
            operand = graph::append_constant_call(
                program,
                builtin("UNARY_MINUS"),
                vec![operand],
                operand_ty,
                ObjectPosition::user(tokens.first_argument_position(function)?),
            );
        }
        let mut args = vec![operand];
        if let Some(scale) = &places {
            args.push(scale.emit(program, tokens, arguments[1])?.0);
        }
        let ty = graph::insert_type(
            &mut program.table.type_table,
            SqlType {
                nullable: digits.is_none() || nullable,
                origin: Origin::Absent {},
                kind: value.kind,
            },
        );
        let root = graph::append_constant_call(
            program,
            builtin(name),
            args,
            ty,
            ObjectPosition::user(tokens.call_position(function, enclosing)?),
        );
        return Ok(ConstantOperand {
            root,
            ty,
            folded: false,
            reduction_changed: true,
            display,
        });
    }
    let literal = if integral {
        let direction = if name == "CEIL" {
            DecimalRounding::Ceiling
        } else {
            DecimalRounding::Floor
        };
        integral_literal(&mut value.kind, value.value, direction)?
    } else {
        let direction = if name == "ROUND" {
            DecimalRounding::HalfUp
        } else {
            DecimalRounding::Truncate
        };
        round(&value, digits, direction)?
    };
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            nullable: matches!(literal, LiteralValue::Null {}),
            kind: value.kind,
            origin: Origin::Absent {},
        },
    );
    Ok(ConstantOperand {
        root: graph::append_literal(program, ty, literal),
        ty,
        folded: true,
        reduction_changed: true,
        display,
    })
}

/// Both functions retain a decimal's precision and return scale zero.
fn integral_literal(
    kind: &mut TypeKind,
    value: LiteralValue,
    direction: DecimalRounding,
) -> Result<LiteralValue, Failure> {
    match kind {
        TypeKind::Decimal { scale, .. } => *scale = 0,
        TypeKind::Integer { .. } | TypeKind::Float { .. } | TypeKind::Null {} => {}
        _ => return Err(unsupported("expected a numeric FLOOR or CEIL operand")),
    }
    match value {
        LiteralValue::Decimal { value } => Ok(LiteralValue::Decimal {
            value: value
                .at_sql_scale(0, direction)
                .ok_or_else(|| unsupported("decimal exceeds numeric rounding range"))?,
        }),
        LiteralValue::Integer { .. } | LiteralValue::Null {} => Ok(value),
        _ => Err(unsupported(
            "expected an integer, decimal or NULL after constant reduction",
        )),
    }
}

fn builtin(name: &str) -> OperatorObject {
    OperatorObject::Builtin {
        registry: crate::frel::CALCITE.into(),
        registry_version: "1".into(),
        key: format!("SqlStdOperatorTable.{name}"),
    }
}

struct Operand {
    kind: TypeKind,
    value: LiteralValue,
    display: SqlDisplay,
    negate_float: bool,
}

impl Operand {
    fn parse(expr: &Expr) -> Result<Self, Failure> {
        if let Ok(cell) = Cell::parse(expr) {
            return Ok(Self {
                display: SqlDisplay::literal(&cell.text),
                negate_float: false,
                kind: cell.kind,
                value: cell.value,
            });
        }
        let (expr, _) = super::without_parentheses(expr);
        let (expr, negate) = match expr {
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => (super::without_parentheses(expr).0, true),
            _ => (expr, false),
        };
        let Expr::Cast {
            kind: cast @ (CastKind::Cast | CastKind::DoubleColon),
            expr,
            data_type,
            format: None,
        } = expr
        else {
            return Err(unsupported("expected a literal numeric rounding operand"));
        };
        let (kind, ty) = null_cast_type(data_type)?;
        let cell = Cell::parse(expr)?;
        let value = cast_numeric(&cell, &kind, negate)?;
        let render = |quoted| {
            let literal = cell.text.render(quoted);
            let ty = ty.spelling(quoted);
            let cast = if *cast == CastKind::Cast {
                format!("CAST({literal} AS {ty})")
            } else {
                format!("({literal} :: {ty})")
            };
            match (negate, quoted) {
                (false, _) => cast,
                (true, true) => format!("- {cast}"),
                (true, false) => format!("(- {cast})"),
            }
        };
        let mut display = SqlDisplay::atom(render(true));
        display.diagnostic = render(false);
        Ok(Self {
            negate_float: negate && matches!(kind, TypeKind::Float { .. }),
            kind,
            value,
            display,
        })
    }
}

fn cast_numeric(cell: &Cell, kind: &TypeKind, negate: bool) -> Result<LiteralValue, Failure> {
    if matches!(cell.value, LiteralValue::Null {}) {
        return Ok(LiteralValue::Null {});
    }
    let literal = cell
        .value
        .as_exact_decimal()
        .ok_or_else(|| unsupported("expected an exact numeric cast operand"))?;
    let (scale, precision) = match kind {
        TypeKind::Decimal {
            scale, precision, ..
        } => (*scale, *precision),
        TypeKind::Integer { signed: true, .. } => (0, 38),
        TypeKind::Float { flavor } => {
            let (text, _) = literal
                .sql_and_digest()
                .ok_or_else(|| unsupported("invalid numeric literal"))?;
            return match flavor {
                FloatFlavor::Real => text
                    .parse::<f32>()
                    .map(|n| LiteralValue::Float32 { bits: n.to_bits() }),
                FloatFlavor::Double => text
                    .parse::<f64>()
                    .map(|n| LiteralValue::Float64 { bits: n.to_bits() }),
                _ => return Err(unsupported("unsupported floating point cast")),
            }
            .map_err(|_| unsupported("cannot represent numeric literal as floating point"));
        }
        _ => return Err(unsupported("expected a numeric cast")),
    };
    let mut decimal = literal
        .at_sql_scale(scale, DecimalRounding::Truncate)
        .filter(|n| n.coefficient.trim_start_matches('-').len() <= precision as usize)
        .ok_or_else(|| unsupported("rounding operand needs a runtime numeric cast"))?;
    let n = decimal
        .coefficient
        .parse::<i128>()
        .map_err(|_| unsupported("invalid numeric coefficient"))?;
    if let TypeKind::Integer { width, .. } = kind {
        let n = i64::try_from(n)
            .ok()
            .filter(|&n| width.contains_signed(n))
            .ok_or_else(|| unsupported("cast exceeds signed integer width"))?;
        let n = if negate {
            n.checked_neg()
                .filter(|&n| width.contains_signed(n))
                .ok_or_else(|| unsupported("negation exceeds signed integer width"))?
        } else {
            n
        };
        Ok(LiteralValue::Integer {
            value: n.to_string(),
        })
    } else {
        if negate {
            decimal.coefficient = (-n).to_string();
        }
        Ok(LiteralValue::Decimal { value: decimal })
    }
}

fn round(
    value: &Operand,
    digits: Option<i32>,
    rounding: DecimalRounding,
) -> Result<LiteralValue, Failure> {
    if !matches!(
        value.kind,
        TypeKind::Integer { signed: true, .. } | TypeKind::Decimal { .. }
    ) {
        return Err(unsupported("expected an exact numeric rounding operand"));
    }
    let Some(digits) = digits else {
        return Ok(LiteralValue::Null {});
    };
    if matches!(value.value, LiteralValue::Null {}) {
        return Ok(LiteralValue::Null {});
    }
    // BigDecimal.setScale can fail at extreme positions. In that case Calcite
    // retains the call and can leave sibling projections unreduced.
    if !(-100..=100).contains(&digits) {
        return Err(unsupported(
            "rounding outside the measured constant scale range",
        ));
    }
    let n = value
        .value
        .as_exact_decimal()
        .and_then(|n| n.rounded_coefficient(digits, rounding))
        .ok_or_else(|| unsupported("rounding exceeds the decimal coefficient range"))?;
    match value.kind {
        TypeKind::Decimal {
            precision, scale, ..
        } => {
            if n.unsigned_abs() >= 10_u128.pow(precision) {
                return Err(unsupported(
                    "rounding exceeds the declared decimal precision",
                ));
            }
            Ok(LiteralValue::Decimal {
                value: ExactDecimal {
                    coefficient: n.to_string(),
                    scale: scale as i32,
                },
            })
        }
        TypeKind::Integer { width, .. } => {
            // The reference converts BigDecimal back with intValue or longValue.
            let value = match width {
                IntegerWidth::I32 => (n as i32).to_string(),
                IntegerWidth::I64 => (n as i64).to_string(),
                IntegerWidth::I8 | IntegerWidth::I16 => i64::try_from(n)
                    .ok()
                    .filter(|&n| width.contains_signed(n))
                    .ok_or_else(|| unsupported("rounding exceeds signed integer width"))?
                    .to_string(),
            };
            Ok(LiteralValue::Integer { value })
        }
        _ => Err(unsupported("expected an exact numeric literal")),
    }
}
