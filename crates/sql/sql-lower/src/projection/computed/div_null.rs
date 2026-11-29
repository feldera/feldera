//! DIV_NULL uses the SQL quotient type for its result. DBSP chooses operand
//! types independently, including the unit used for interval arithmetic.
use super::{cast, Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    source_table::{ColumnLayout, Ids},
    values::scalar::ScalarLiteral,
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    literals::LiteralValue,
    program::Program,
    types::{FloatFlavor, IntegerWidth, IntervalEnd, IntervalUnit, SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct Division {
    pub(super) operands: [Operand; 2],
    operation: Operation,
}

enum Operation {
    Null(SqlType),
    Numeric {
        casts: [OperandCast; 2],
        origin_operand: usize,
        shared: bool,
    },
    Interval {
        divisor_cast: Option<ColumnLayout>,
        finest: Option<ColumnLayout>,
    },
}

enum OperandCast {
    None,
    FloatSingleton(ColumnLayout),
    Fresh { layout: ColumnLayout, float: bool },
}

impl Division {
    pub(super) fn resolve(
        program: &Program,
        ids: [ExprId; 2],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let [left, right] = ids.map(|id| {
            &program.table.type_table.types
                [program.expressions.expressions[id.0 as usize].ty.0 as usize]
        });
        let inferred = left.kind.quotient(&right.kind);
        // A NUMERIC overload can coerce a character and an untyped NULL to
        // DECIMAL during validation. Rex removes the cast of the NULL literal.
        let coerced_null = matches!((&left.kind, &right.kind),
            (TypeKind::Null {}, other) | (other, TypeKind::Null {}) if *other == TypeKind::DEFAULT_NUMERIC)
            && TypeKind::DEFAULT_NUMERIC
                .quotient(&TypeKind::DEFAULT_NUMERIC)
                .as_ref()
                == Some(&result.kind);
        if !result.nullable || (inferred.as_ref() != Some(&result.kind) && !coerced_null) {
            return Err(Error("invalid DIV_NULL quotient type".into()));
        }
        let operands = [
            Operand::resolve(program, ids[0], budget, depth)?,
            Operand::resolve(program, ids[1], budget, depth)?,
        ];
        let operation = if operands.iter().any(Operand::is_null_literal) {
            Operation::Null(result.clone())
        } else if let TypeKind::Interval { start, end, .. } = result.kind {
            Operation::interval(result, right, start, end)?
        } else {
            Operation::numeric(result, left, right)?
        };
        Ok(Self {
            operands,
            operation,
        })
    }

    pub(super) fn is_null_literal(&self) -> bool {
        matches!(self.operation, Operation::Null(_))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        if let Operation::Null(ty) = &self.operation {
            let literal = ScalarLiteral::resolve(ty, &LiteralValue::Null {})?;
            let mut target = call.result.node(ids);
            return literal.expression(ids, ty, &mut target, None);
        }
        let mut expr = ids.node("DBSPBinaryExpression", &call.position);
        let (left, right, cast_output) = match &self.operation {
            Operation::Interval {
                divisor_cast,
                finest,
            } => {
                expr["type"] = finest.as_ref().unwrap_or(&call.result).node(ids);
                let left = self.operands[0].lower(ids, row)?;
                let mut right = self.operands[1].lower(ids, row)?;
                if let Some(layout) = divisor_cast {
                    let generated =
                        layout.is_floating_point() || right["type"]["sourceEmpty"] == true;
                    let ty = layout.type_node_with_origin(ids, generated);
                    right = cast(ids, &call.position, right, ty);
                }
                expr["opcode"] = "DIV_INTERVAL_NULL".into();
                (left, right, finest.is_some())
            }
            Operation::Numeric {
                casts,
                origin_operand,
                shared,
            } => {
                expr["opcode"] = "DIV_NULL".into();
                // The Java reader visits the result type, left and right in order.
                // Emit a singleton definition at its first use, even inside a cast.
                expr["type"] = call.result.node(ids);
                let mut lower = |index: usize| -> Result<Value, Error> {
                    let value = self.operands[index].lower(ids, row)?;
                    Ok(if let OperandCast::FloatSingleton(layout) = &casts[index] {
                        let ty = layout.node(ids);
                        cast(ids, &call.position, value, ty)
                    } else {
                        value
                    })
                };
                let mut args = [lower(0)?, lower(1)?];
                let generated = args[*origin_operand]["type"]["sourceEmpty"] == true;
                let mut previous = None;
                for (arg, conversion) in args.iter_mut().zip(casts) {
                    if let OperandCast::Fresh { layout, float } = conversion {
                        let ty = if let Some(shared_type) = previous.take() {
                            shared_type
                        } else {
                            let ty = layout.type_node_with_origin(ids, *float || generated);
                            if *shared {
                                previous = Some(reference(&ty)?);
                            }
                            ty
                        };
                        *arg = cast(ids, &call.position, arg.take(), ty);
                    }
                }
                let [left, right] = args;
                (left, right, false)
            }
            Operation::Null(_) => unreachable!("NULL handled before lowering operands"),
        };
        expr["left"] = left;
        expr["right"] = right;
        if cast_output {
            let ty = call.result.node(ids);
            expr = cast(ids, &call.position, expr, ty);
        }
        Ok(expr)
    }
}

impl Operation {
    fn interval(
        result: &SqlType,
        right: &SqlType,
        start: IntervalUnit,
        end: IntervalEnd,
    ) -> Result<Self, Error> {
        let promoted = match right.kind {
            TypeKind::Integer { .. } => TypeKind::Integer {
                signed: true,
                width: if start.is_year_month() {
                    IntegerWidth::I32
                } else {
                    IntegerWidth::I64
                },
            },
            TypeKind::Float {
                flavor: FloatFlavor::Real,
            } => TypeKind::Float {
                flavor: FloatFlavor::Double,
            },
            _ => right.kind.clone(),
        };
        let divisor_cast = (promoted != right.kind)
            .then(|| {
                ColumnLayout::scalar(&SqlType {
                    kind: promoted,
                    ..right.clone()
                })
            })
            .transpose()?;
        let smallest = if start.is_year_month() {
            IntervalUnit::Month
        } else {
            IntervalUnit::Second
        };
        let last = match end {
            IntervalEnd::Single => start,
            IntervalEnd::Through(unit) => unit,
        };
        let finest = if last.storage_field() == smallest {
            None
        } else {
            let mut interval = result.clone();
            if let TypeKind::Interval { start, end, .. } = &mut interval.kind {
                *start = smallest;
                *end = IntervalEnd::Single;
            }
            Some(ColumnLayout::scalar(&interval)?)
        };
        Ok(Self::Interval {
            divisor_cast,
            finest,
        })
    }

    fn numeric(result: &SqlType, left: &SqlType, right: &SqlType) -> Result<Self, Error> {
        let (kind, origin_operand) = match (&left.kind, &right.kind) {
            (
                integer @ TypeKind::Integer { .. },
                TypeKind::Decimal {
                    precision, scale, ..
                },
            )
            | (
                TypeKind::Decimal {
                    precision, scale, ..
                },
                integer @ TypeKind::Integer { .. },
            ) => {
                let (digits, _) = integer.decimal_dimensions().expect("integer precision");
                (
                    TypeKind::Decimal {
                        precision: digits.max(*precision),
                        scale: *scale,
                        explicit_scale: true,
                    },
                    1,
                )
            }
            _ => (result.kind.clone(), 0),
        };
        let any_null = left.nullable || right.nullable;
        let both_decimal = matches!(left.kind, TypeKind::Decimal { .. })
            && matches!(right.kind, TypeKind::Decimal { .. });
        let float = matches!(kind, TypeKind::Float { .. });
        // TypeCompiler retains the common floating operand's singleton when its
        // nullability matches. Mixing decimal and float creates a fresh DOUBLE.
        let reuse_float = float
            && ![left, right]
                .iter()
                .any(|ty| matches!(ty.kind, TypeKind::Decimal { .. }))
            && [left, right]
                .iter()
                .any(|ty| ty.kind == kind && ty.nullable == any_null);
        let conversion = |input: &SqlType| -> Result<OperandCast, Error> {
            if both_decimal || input.kind == kind {
                return Ok(OperandCast::None);
            }
            let layout = ColumnLayout::scalar(&SqlType {
                kind: kind.clone(),
                ..input.clone()
            })?;
            Ok(if reuse_float && input.nullable == any_null {
                OperandCast::FloatSingleton(layout)
            } else {
                OperandCast::Fresh { layout, float }
            })
        };
        Ok(Self::Numeric {
            casts: [conversion(left)?, conversion(right)?],
            origin_operand,
            shared: left.nullable == right.nullable,
        })
    }
}
