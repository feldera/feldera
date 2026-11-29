//! Reduce a cast after a filter fixes its source column. Rex simplifies exact
//! numeric conversions independently. Its executor evaluates the remaining
//! casts together and leaves them in place if any result cannot be represented.
use super::{
    KnownValue, ProjectValue, TableOperand, TypeTable, as_output, insert_type, integer_result,
};
use feldera_sql_rel_model::{
    literals::{ExactDecimal, LiteralValue},
    types::{FloatFlavor, Precision, SqlType, TypeKind},
};

pub(super) enum Reduction {
    Simple(ProjectValue),
    Executor(ProjectValue),
    Unavailable,
}

pub(super) fn substitute(
    types: &mut TypeTable,
    projection: &mut ProjectValue,
    known: &impl Fn(u32) -> Option<KnownValue>,
) -> Option<Reduction> {
    let ProjectValue::Call {
        key, ty, arguments, ..
    } = projection
    else {
        return None;
    };
    let output = *ty;
    // A DECIMAL result can have an outer precision annotation. Retain it
    // if the executor leaves the conversion for runtime.
    let (key, arguments) = match arguments.as_mut_slice() {
        [TableOperand::Computed(inner)]
            if *key == "SqlStdOperatorTable.CAST"
                && matches!(
                    types.types[output.0 as usize].kind,
                    TypeKind::Decimal { .. }
                ) =>
        {
            let ProjectValue::Call { key, arguments, .. } = inner.as_mut() else {
                return None;
            };
            (*key, arguments)
        }
        _ => (*key, arguments),
    };
    let safe = match key {
        "SqlStdOperatorTable.CAST" => false,
        "SqlLibraryOperators.SAFE_CAST" => true,
        _ => return None,
    };
    let [operand] = arguments.as_mut_slice() else {
        return None;
    };
    let TableOperand::Column(column) = operand else {
        return None;
    };
    let source = known(column.field)?;
    *operand = source.clone().operand();
    Some(match source {
        KnownValue::Literal { .. } => Reduction::Unavailable,
        KnownValue::Null(_) => Reduction::Simple(ProjectValue::Null(output)),
        KnownValue::Integer { value, .. } => reduce_integer(types, value, output, safe),
    })
}

fn reduce_integer(
    types: &mut TypeTable,
    number: i64,
    output: super::TypeId,
    safe: bool,
) -> Reduction {
    let null = ProjectValue::Null(output);
    let target = &types.types[output.0 as usize];
    let literal = match target.kind {
        TypeKind::Integer { width, signed } => {
            let fits = if signed {
                width.contains_signed(number)
            } else {
                number >= 0 && i128::from(number) < (1_i128 << width.bits())
            };
            return if fits && signed {
                Reduction::Simple(integer_result(types, number, output))
            } else if !fits && safe {
                Reduction::Executor(null)
            } else {
                // Calcite cannot represent a successful unsigned result as a RexLiteral.
                Reduction::Unavailable
            };
        }
        TypeKind::Decimal { .. } => {
            let value = ExactDecimal {
                coefficient: number.to_string(),
                scale: 0,
            };
            return match super::decimal::folded(types, output, value) {
                Some(literal) => Reduction::Simple(literal),
                None if safe => Reduction::Executor(null),
                None => Reduction::Unavailable,
            };
        }
        TypeKind::Float {
            flavor: FloatFlavor::Real,
        } => LiteralValue::Float32 {
            bits: (number as f32).to_bits(),
        },
        TypeKind::Float {
            flavor: FloatFlavor::Double,
        } => LiteralValue::Float64 {
            bits: (number as f64).to_bits(),
        },
        TypeKind::Character { fixed, length, .. } => {
            let width = match length {
                Precision::Specified(n) => Some(n as usize),
                Precision::Unspecified => None,
            };
            let Ok(value) = feldera_fold_probe::fit_character(number.to_string(), width, fixed)
            else {
                return Reduction::Unavailable;
            };
            LiteralValue::Character { value }
        }
        _ => return Reduction::Unavailable,
    };
    let ty = insert_type(
        types,
        SqlType {
            nullable: false,
            ..target.clone()
        },
    );
    let operand = TableOperand::Computed(Box::new(ProjectValue::Literal { ty, value: literal }));
    Reduction::Executor(as_output(&operand, output))
}
