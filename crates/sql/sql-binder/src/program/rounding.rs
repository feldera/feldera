//! Bind numeric rounding calls over exact and approximate literals.

mod operand;
use operand::Operand;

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
    types::{IntegerWidth, SqlType, TypeKind},
};
use sqlparser_064::ast::ExactNumberInfo;

pub(super) fn fold(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    function: sqlparser_064::tokenizer::Span,
    enclosing: usize,
    name: &str,
    arguments: &[&Expr],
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
    let mut value = Operand::parse(program, tokens, value)?;
    let mut places = places
        .map(|expr| Cell::parse_projection(program, tokens, expr))
        .transpose()?;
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
    let retained = match value.kind {
        TypeKind::Float { .. } => !integral || !matches!(value.value, LiteralValue::Null {}),
        TypeKind::Null {} => !integral,
        _ => false,
    };
    if retained {
        // Calcite keeps approximate rounding and ROUND/TRUNCATE of untyped NULL in Rex.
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

/// With relational folding disabled the validated function and its operands
/// are retained in Rex. Decimal functions carry an explicit result-type cast.
pub(super) fn unreduced(
    program: &mut Program,
    name: &str,
    args: &[&Expr],
    position: feldera_sql_rel_model::relation_metadata::Coordinates,
    bind: impl Fn(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    let (first, scale) = match args {
        [first] => (*first, None),
        [first, scale] if matches!(name, "ROUND" | "TRUNCATE" | "TRUNC") => (*first, Some(*scale)),
        _ => {
            return Err(unsupported(
                "expected a number and an optional rounding scale",
            ));
        }
    };
    let value = bind(program, first)?;
    let scale = scale.map(|arg| bind(program, arg)).transpose()?;
    let types = &mut program.table.type_table;
    let mut result = types.types[value.ty.0 as usize].clone();
    if !matches!(
        result.kind,
        TypeKind::Integer { signed: true, .. }
            | TypeKind::Decimal { .. }
            | TypeKind::Float { .. }
            | TypeKind::Null {}
    ) {
        return Err(unsupported("expected a numeric rounding operand"));
    }
    let mut display = value.display;
    let mut operands = vec![value.root];
    if let Some(scale) = scale {
        let ty = &types.types[scale.ty.0 as usize];
        let mut scale_display = scale.display;
        if matches!(ty.kind, TypeKind::Null {}) {
            let (default, spelling) = null_cast_type(&DataType::Decimal(
                ExactNumberInfo::PrecisionAndScale(38, 19),
            ))?;
            let cast = CellText::cast_null(spelling, false);
            scale_display = SqlDisplay::literal(&cast);
            if matches!(result.kind, TypeKind::Null {}) {
                result.kind = default;
                display = SqlDisplay::literal(&cast);
            }
        } else if !matches!(ty.kind, TypeKind::Integer { signed: true, .. }) {
            return Err(unsupported("expected an integer rounding scale"));
        }
        result.nullable |= ty.nullable;
        display
            .pretty
            .push_str(&format!(", {}", scale_display.pretty));
        display
            .diagnostic
            .push_str(&format!(", {}", scale_display.diagnostic));
        operands.push(scale.root);
    }
    if matches!(name, "CEIL" | "FLOOR")
        && let TypeKind::Decimal { scale, .. } = &mut result.kind
    {
        *scale = 0;
    }
    let decimal = matches!(result.kind, TypeKind::Decimal { .. });
    let ty = graph::insert_type(types, result);
    let pos = ObjectPosition::user(position);
    let mut root = graph::append_constant_call(program, builtin(name), operands, ty, pos.clone());
    if decimal {
        root = graph::append_constant_call(program, builtin("CAST"), vec![root], ty, pos);
    }
    let mut call_display = SqlDisplay::atom(format!("{name}({})", display.pretty));
    call_display.diagnostic = format!("{name}({})", display.diagnostic);
    Ok(ConstantOperand {
        root,
        ty,
        folded: false,
        reduction_changed: false,
        display: call_display,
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
        key: if name == "TRUNC" {
            "SqlLibraryOperators.TRUNC_BIG_QUERY".into()
        } else {
            format!("SqlStdOperatorTable.{name}")
        },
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
