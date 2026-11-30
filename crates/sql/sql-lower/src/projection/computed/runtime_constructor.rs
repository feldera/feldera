//! Lower sqllib constructors that convert integer arguments before the call.
use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs,
    integer::runtime_i32_cast,
    projection::{interval_count::cast, literal::ProjectedLiteral},
    source_table::{ColumnLayout, Ids},
    Error,
};
use feldera_sql_ir::TypeKind as CircuitType;
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    operators::RuntimeFunction,
    program::Program,
    types::{FloatFlavor, SqlType, TypeKind},
};
use serde_json::Value;

struct Argument {
    value: Operand,
    cast: Option<ColumnLayout>,
    generated_type: bool,
}

enum Emission {
    Single(String),
    Timestamp { date: String, time: String },
    NullTime,
    NullTimestamp,
}

pub(super) struct RuntimeConstructor {
    function: RuntimeFunction,
    arguments: Vec<Argument>,
    emission: Emission,
}

impl RuntimeConstructor {
    pub(super) fn resolve(
        program: &Program,
        function: RuntimeFunction,
        ids: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let expressions = &program.expressions.expressions;
        let argument_types: Vec<_> = ids.iter().map(|id| expressions[id.0 as usize].ty).collect();
        if !function
            .result(types, &argument_types)
            .is_some_and(|ty| ty.matches(types, result))
        {
            return Err(Error(format!(
                "invalid argument or result types for {}",
                function.name()
            )));
        }
        let mut integer_call = String::from(if function == RuntimeFunction::Sequence {
            "sequence"
        } else {
            "make_date"
        });
        let mut time = String::from("make_time");
        let mut has_null_literal = false;
        let mut null_seconds = false;
        let mut arguments = Vec::with_capacity(ids.len());
        for (i, &id) in ids.iter().enumerate() {
            let expr = &expressions[id.0 as usize];
            let ty = &types.types[expr.ty.0 as usize];
            let literal = matches!(expr.kind, ObjectKind::Literal { .. });
            let value = if literal {
                Operand::Literal(Box::new(ProjectedLiteral::resolve(program, id)?))
            } else {
                Operand::resolve(program, id, budget, depth)?
            };
            let seconds = matches!(
                function,
                RuntimeFunction::MakeTime | RuntimeFunction::MakeTimestamp
            ) && i + 1 == ids.len();
            let (cast, suffix) = argument_cast(ty, seconds)?;
            // REAL and DOUBLE source types are singleton nodes even for column references.
            arguments.push(Argument {
                value,
                cast,
                generated_type: literal || matches!(ty.kind, TypeKind::Float { .. }),
            });
            if function != RuntimeFunction::MakeTime && i < 3 {
                integer_call.push(if ty.nullable { 'N' } else { '_' });
            } else {
                time.push('_');
                time.push_str(suffix);
                if ty.nullable {
                    time.push('N');
                }
            }
            has_null_literal |= matches!(&expr.kind, ObjectKind::Literal { literal } if matches!(literal.value, LiteralValue::Null {}));
            null_seconds |= seconds && matches!(ty.kind, TypeKind::Null {});
        }
        let emission = match function {
            RuntimeFunction::Sequence | RuntimeFunction::MakeDate => Emission::Single(integer_call),
            RuntimeFunction::MakeTime if has_null_literal => Emission::NullTime,
            RuntimeFunction::MakeTime => Emission::Single(time),
            RuntimeFunction::MakeTimestamp if null_seconds => Emission::NullTimestamp,
            RuntimeFunction::MakeTimestamp => Emission::Timestamp {
                date: integer_call,
                time,
            },
            _ => return Err(Error("expected a runtime constructor".into())),
        };
        Ok(Self {
            function,
            arguments,
            emission,
        })
    }

    pub(super) fn digest(&self) -> String {
        let args: Vec<_> = self
            .arguments
            .iter()
            .map(|arg| arg.value.digest())
            .collect();
        format!(
            "{}({})",
            self.function.name().to_ascii_lowercase(),
            args.join(", ")
        )
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let args = self
            .arguments
            .iter()
            .map(|arg| arg.value.sql(column, 0))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("{}({})", self.function.name(), args.join(", ")))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        match &self.emission {
            Emission::NullTime => Ok(null_time(ids)),
            Emission::NullTimestamp => Ok(null_literal(
                ids,
                CircuitType::Timestamp,
                "TIMESTAMP",
                "DBSPTimestampLiteral",
            )),
            Emission::Single(function) => {
                let args = self.lower_arguments(ids, call, row)?;
                Ok(call.apply(ids, function, args))
            }
            Emission::Timestamp { date, time } => {
                let mut args = self.lower_arguments(ids, call, row)?;
                let clock = args.split_off(3);
                let date = call.apply_typed(ids, date, args, |ids| {
                    ids.singleton(CircuitType::Date, "DATE", true)
                });
                let time = call.apply_typed(ids, time, clock, |ids| {
                    ids.singleton(CircuitType::Time, "TIME", true)
                });
                Ok(call.apply(ids, "make_timestampNN", vec![date, time]))
            }
        }
    }

    fn lower_arguments(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Vec<Value>, Error> {
        self.arguments
            .iter()
            .map(|arg| {
                let value = arg.value.lower(ids, row)?;
                Ok(if let Some(target) = &arg.cast {
                    let ty = target.type_node_with_origin(ids, arg.generated_type);
                    cast(ids, &call.position, value, ty)
                } else {
                    value
                })
            })
            .collect()
    }
}

/// Select the sqllib overload after applying the conversions from ExpressionCompiler.
fn argument_cast(
    ty: &SqlType,
    seconds: bool,
) -> Result<(Option<ColumnLayout>, &'static str), Error> {
    match (&ty.kind, seconds) {
        (
            TypeKind::Float {
                flavor: FloatFlavor::Real,
            },
            true,
        ) => {
            let double = ColumnLayout::scalar(&SqlType {
                kind: TypeKind::Float {
                    flavor: FloatFlavor::Double,
                },
                ..ty.clone()
            })?;
            Ok((Some(double), "d"))
        }
        (TypeKind::Float { .. }, true) => Ok((None, "d")),
        (TypeKind::Decimal { .. }, true) => Ok((None, "SqlDecimal")),
        _ => Ok((runtime_i32_cast(ty)?, "i32")),
    }
}

pub(super) fn null_datetime(ids: &mut Ids, kind: CircuitType) -> Result<Value, Error> {
    Ok(match kind {
        CircuitType::Date => null_literal(ids, kind, "DATE", "DBSPDateLiteral"),
        CircuitType::Timestamp => null_literal(ids, kind, "TIMESTAMP", "DBSPTimestampLiteral"),
        CircuitType::Time => null_time(ids),
        _ => return Err(Error("expected a datetime result".into())),
    })
}

pub(super) fn null_time(ids: &mut Ids) -> Value {
    null_literal(ids, CircuitType::Time, "TIME", "DBSPTimeLiteral")
}

fn null_literal(ids: &mut Ids, kind: CircuitType, code: &str, class: &str) -> Value {
    let mut literal = ids.generated(class);
    literal["type"] = ids.singleton(kind, code, true);
    literal
}
