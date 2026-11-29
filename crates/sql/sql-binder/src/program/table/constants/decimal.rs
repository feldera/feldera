//! Simplify the precision-preserving CAST that Calcite wraps around decimal arithmetic.
use super::{KnownValue, ProjectValue, TableOperand, TypeId, TypeTable, as_output, insert_type};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::{DecimalRounding, ExactDecimal, LiteralValue},
    types::{SqlType, TypeKind},
};

fn number(arg: &TableOperand) -> Option<ExactDecimal> {
    match arg {
        TableOperand::Integer { value, .. } => Some(ExactDecimal {
            coefficient: value.to_string(),
            scale: 0,
        }),
        TableOperand::Computed(value) => match value.as_ref() {
            ProjectValue::Literal {
                value: LiteralValue::Decimal { value },
                ..
            } => Some(value.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn eval(key: &str, left: &ExactDecimal, right: &ExactDecimal, scale: u32) -> Option<ExactDecimal> {
    let coefficient = |n: &ExactDecimal| n.coefficient.parse::<i128>().ok();
    if key == "SqlStdOperatorTable.MULTIPLY" {
        let product = ExactDecimal {
            coefficient: coefficient(left)?
                .checked_mul(coefficient(right)?)?
                .to_string(),
            scale: left.scale + right.scale,
        };
        return product.at_sql_scale(scale, DecimalRounding::HalfUp);
    }
    let aligned = |n: &ExactDecimal| coefficient(&n.at_sql_scale(scale, DecimalRounding::HalfUp)?);
    let (a, b) = (aligned(left)?, aligned(right)?);
    let result = match key {
        "SqlStdOperatorTable.PLUS" => a.checked_add(b)?,
        "SqlStdOperatorTable.MINUS" => a.checked_sub(b)?,
        _ => return None,
    };
    Some(ExactDecimal {
        coefficient: result.to_string(),
        scale: scale as i32,
    })
}

fn folded(types: &mut TypeTable, ty: TypeId, number: ExactDecimal) -> Option<ProjectValue> {
    let target = &types.types[ty.0 as usize];
    let TypeKind::Decimal {
        precision, scale, ..
    } = target.kind
    else {
        return None;
    };
    let number = number.at_sql_scale(scale, DecimalRounding::HalfUp)?;
    if number.coefficient.trim_start_matches('-').len() > precision as usize {
        return None;
    }
    let required = insert_type(
        types,
        SqlType {
            nullable: false,
            ..target.clone()
        },
    );
    let literal = ProjectValue::Literal {
        ty: required,
        value: LiteralValue::Decimal { value: number },
    };
    Some(as_output(&TableOperand::Computed(Box::new(literal)), ty))
}

pub(super) fn simplify(
    types: &mut TypeTable,
    value: &ProjectValue,
    known: &impl Fn(u32) -> Option<KnownValue>,
) -> Option<ProjectValue> {
    let ProjectValue::Call {
        key: "SqlStdOperatorTable.CAST",
        ty,
        arguments,
        position,
        ..
    } = value
    else {
        return None;
    };
    let TypeKind::Decimal { scale, .. } = types.types[ty.0 as usize].kind else {
        return None;
    };
    let [operand] = arguments.as_slice() else {
        return None;
    };
    if let TableOperand::Column(column) = operand {
        return match known(column.field)? {
            KnownValue::Null(_) => Some(ProjectValue::Null(*ty)),
            integer => folded(types, *ty, number(&integer.operand())?),
        };
    }
    let TableOperand::Computed(inner) = operand else {
        return None;
    };
    let ProjectValue::Call {
        key,
        arguments,
        position: inner_position,
        ..
    } = inner.as_ref()
    else {
        return None;
    };
    if *key == "SqlStdOperatorTable.CAST"
        && let [TableOperand::Column(column)] = arguments.as_slice()
    {
        let replacement = known(column.field)?;
        if matches!(replacement, KnownValue::Null(_)) {
            return Some(ProjectValue::Null(*ty));
        }
        let operand = replacement.operand();
        // If the number overflows, Rex retains both the conversion and its
        // precision annotation, with the now-known number as the operand.
        return folded(types, *ty, number(&operand)?).or_else(|| {
            Some(
                ProjectValue::Call {
                    registry: crate::frel::CALCITE,
                    key: "SqlStdOperatorTable.CAST",
                    arguments: vec![operand],
                    ty: *ty,
                    position: inner_position.clone(),
                }
                .annotate_decimal(position.clone()),
            )
        });
    }
    if !matches!(
        *key,
        "SqlStdOperatorTable.PLUS" | "SqlStdOperatorTable.MINUS" | "SqlStdOperatorTable.MULTIPLY"
    ) {
        return None;
    }
    let [left, right] = arguments.as_slice() else {
        return None;
    };
    let replace = |operand: &TableOperand| match operand {
        TableOperand::Column(c) => known(c.field).map(KnownValue::operand),
        _ => None,
    };
    let (a, b) = (replace(left), replace(right));
    let substituted = a.is_some() || b.is_some();
    let outer_position = if a.as_ref().is_some_and(|a| a.ty() != left.ty())
        || b.as_ref().is_some_and(|b| b.ty() != right.ty())
    {
        ObjectPosition::Absent {}
    } else {
        position.clone()
    };
    let (left, right) = (a.as_ref().unwrap_or(left), b.as_ref().unwrap_or(right));
    if matches!(left, TableOperand::Null(_)) || matches!(right, TableOperand::Null(_)) {
        return Some(ProjectValue::Null(*ty));
    }
    let (lhs, rhs) = (number(left), number(right));
    if let (Some(a), Some(b)) = (&lhs, &rhs)
        && let Some(result) = eval(key, a, b, scale)
    {
        return folded(types, *ty, result);
    }
    let equals = |n: &Option<ExactDecimal>, integer: i128| {
        n.as_ref().is_some_and(|n| {
            let factor = 10_i128.pow(n.scale as u32);
            n.coefficient
                .parse::<i128>()
                .is_ok_and(|v| v == integer * factor)
        })
    };
    let identity = match *key {
        "SqlStdOperatorTable.PLUS" if equals(&lhs, 0) => right,
        "SqlStdOperatorTable.PLUS" | "SqlStdOperatorTable.MINUS" if equals(&rhs, 0) => left,
        "SqlStdOperatorTable.MULTIPLY" if equals(&lhs, 1) => right,
        "SqlStdOperatorTable.MULTIPLY" if equals(&rhs, 1) => left,
        _ if substituted => {
            return Some(
                ProjectValue::Call {
                    registry: crate::frel::CALCITE,
                    key,
                    ty: *ty,
                    arguments: vec![left.clone(), right.clone()],
                    position: inner_position.clone(),
                }
                .annotate_decimal(outer_position),
            );
        }
        _ => return None,
    };
    let source = &types.types[identity.ty().0 as usize];
    let target = &types.types[ty.0 as usize];
    let cast = ProjectValue::Call {
        registry: crate::frel::CALCITE,
        key: "SqlStdOperatorTable.CAST",
        ty: *ty,
        arguments: vec![identity.clone()],
        position: if source == target {
            ObjectPosition::Absent {}
        } else {
            inner_position.clone()
        },
    };
    // Rex simplifies a lossless identity conversion. At the precision limit
    // a change in scale can discard integral digits, so both casts survive.
    source.kind.decimal_dimensions()?;
    Some(if source.kind.fits_decimal(&target.kind) {
        cast
    } else {
        cast.annotate_decimal(ObjectPosition::Absent {})
    })
}
