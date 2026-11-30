//! NULLIF compares its arguments once. COALESCE evaluates operands in SQL order
//! until it finds the first present value.
use super::{Computed, Operand, cast, required_boolean_type};
use crate::{
    Error,
    closure::ExpressionInputs,
    source_table::{ColumnLayout, Ids},
    values::scalar::ScalarLiteral,
    view::reference,
};
use feldera_sql_ir::TypeKind as CircuitType;
use feldera_sql_rel_model::{
    expressions::ExprId,
    literals::LiteralValue,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

struct Argument {
    value: Operand,
    ty: SqlType,
}

impl Argument {
    fn nullable(&self, row: &dyn ExpressionInputs) -> Result<bool, Error> {
        match &self.value {
            Operand::Column(i) => row.field_nullable(*i),
            Operand::Call(call) => Ok(call.output_nullable()),
            _ => Ok(self.ty.nullable),
        }
    }
}

enum Operation {
    Coalesce {
        nullable_result: ColumnLayout,
    },
    NullIf {
        comparison_casts: [Option<ColumnLayout>; 2],
    },
}

pub(super) struct NullFunction {
    arguments: Vec<Argument>,
    result: SqlType,
    operation: Operation,
}

impl NullFunction {
    pub(super) fn resolve(
        program: &Program,
        key: &str,
        args: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let layout = |ty: &SqlType| {
            ColumnLayout::lower(
                &types
                    .column_type_of(ty)
                    .ok_or_else(|| Error("unsupported null function result type".into()))?,
            )
        };
        let arguments = args
            .iter()
            .map(|&id| {
                Ok(Argument {
                    value: Operand::resolve(program, id, budget, depth)?,
                    ty: types.types[program.expressions.expressions[id.0 as usize].ty.0 as usize]
                        .clone(),
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let operation = match (key, arguments.as_slice()) {
            ("SqlStdOperatorTable.COALESCE", [_, ..]) => Operation::Coalesce {
                nullable_result: layout(&SqlType {
                    nullable: true,
                    ..result.clone()
                })?,
            },
            ("SqlStdOperatorTable.NULLIF", [left, right])
                if result.nullable && result.kind == left.ty.kind =>
            {
                let strings = matches!(
                    (&left.ty.kind, &right.ty.kind),
                    (TypeKind::Character { .. }, TypeKind::Character { .. })
                );
                let common = if strings
                    || left.ty.kind == right.ty.kind
                    || matches!(right.ty.kind, TypeKind::Null {})
                {
                    &left.ty.kind
                } else if matches!(left.ty.kind, TypeKind::Null {}) {
                    &right.ty.kind
                } else {
                    left.ty
                        .kind
                        .common_numeric_operand(&right.ty.kind)
                        .ok_or_else(|| Error("incompatible NULLIF comparison types".into()))?
                };
                let compare_as = |a: &Argument| {
                    (!strings && a.ty.kind != *common)
                        .then(|| {
                            layout(&SqlType {
                                kind: common.clone(),
                                ..a.ty.clone()
                            })
                        })
                        .transpose()
                };
                Operation::NullIf {
                    comparison_casts: [compare_as(left)?, compare_as(right)?],
                }
            }
            _ => return Err(Error(format!("invalid {key} signature"))),
        };
        Ok(Self {
            operation,
            arguments,
            result: result.clone(),
        })
    }

    fn name(&self) -> &'static str {
        match self.operation {
            Operation::Coalesce { .. } => "COALESCE",
            Operation::NullIf { .. } => "NULLIF",
        }
    }

    pub(super) fn digest(&self) -> String {
        let arguments = self
            .arguments
            .iter()
            .map(|a| a.value.digest())
            .collect::<Vec<_>>();
        format!("{}({})", self.name(), arguments.join(", "))
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let arguments = self
            .arguments
            .iter()
            .map(|a| a.value.sql(column, 0))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("{}({})", self.name(), arguments.join(", ")))
    }

    fn null(&self, ids: &mut Ids, call: &Computed) -> Result<Value, Error> {
        let literal = ScalarLiteral::resolve(&self.result, &LiteralValue::Null {})?;
        let mut ty = call.result.node(ids);
        literal.expression(ids, &self.result, &mut ty, None)
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        call: &Computed,
    ) -> Result<Value, Error> {
        match &self.operation {
            Operation::Coalesce { nullable_result } => {
                self.coalesce(ids, row, call, nullable_result)
            }
            Operation::NullIf { comparison_casts } => {
                self.null_if(ids, row, call, comparison_casts)
            }
        }
    }

    fn coalesce(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        call: &Computed,
        nullable_result: &ColumnLayout,
    ) -> Result<Value, Error> {
        let mut arguments = Vec::new();
        for arg in &self.arguments {
            if matches!(arg.ty.kind, TypeKind::Null {}) {
                continue;
            }
            let nullable = arg.nullable(row)?;
            arguments.push((arg, nullable));
            if !nullable {
                break;
            }
        }
        if arguments.is_empty() {
            return self.null(ids, call);
        }
        if let [(arg, nullable)] = arguments.as_slice() {
            let value = arg.value.lower(ids, row)?;
            return Ok(
                if arg.ty.kind == self.result.kind && *nullable == self.result.nullable {
                    value
                } else {
                    let ty = call.result.node(ids);
                    cast(ids, &call.position, value, ty)
                },
            );
        }
        // Changing the nullability of an array preserves the identity of its element type.
        let output_type = (!self.result.nullable).then(|| call.result.node(ids));
        let mut target = nullable_result.node(ids);
        if let Some(children) = output_type
            .as_ref()
            .and_then(|ty| ty["typeArgs"].as_array())
        {
            target["typeArgs"] = children
                .iter()
                .map(reference)
                .collect::<Result<Vec<_>, _>>()?
                .into();
        }
        let mut values = Vec::with_capacity(arguments.len());
        for (arg, nullable) in arguments {
            let value = arg.value.lower(ids, row)?;
            values.push(if !nullable || arg.ty.kind != self.result.kind {
                cast(ids, &call.position, value, reference(&target)?)
            } else {
                value
            });
        }
        let mut result = values.pop().expect("at least two arguments");
        for left in values.into_iter().rev() {
            let mut op = ids.node("DBSPBinaryExpression", &call.position);
            op["type"] = reference(&target)?;
            op["opcode"] = "COALESCE".into();
            op["left"] = left;
            op["right"] = result;
            result = op;
        }
        result["type"] = target;
        if let Some(output_type) = output_type {
            let mut unwrap = ids.node("DBSPUnwrapExpression", &call.position);
            unwrap["type"] = output_type;
            unwrap["expression"] = result;
            unwrap["message"] = "".into();
            result = unwrap;
        }
        Ok(result)
    }

    fn null_if(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        call: &Computed,
        casts: &[Option<ColumnLayout>; 2],
    ) -> Result<Value, Error> {
        let [left, right] = self.arguments.as_slice() else {
            unreachable!("checked NULLIF arity")
        };
        let nullable = left.nullable(row)? || right.nullable(row)?;
        let left_value = left.value.lower(ids, row)?;
        let (mut condition, original) =
            if left.value.comparison_null() || right.value.comparison_null() {
                let mut unknown = ids.generated("DBSPBoolLiteral");
                let mut ty = ids.generated("DBSPTypeBool");
                ty["code"] = "BOOL".into();
                ty["mayBeNull"] = true.into();
                unknown["type"] = ty;
                (unknown, left_value)
            } else {
                let original = reference(&left_value)?;
                let right_value = right.value.lower(ids, row)?;
                let mut eq = ids.node("DBSPBinaryExpression", &call.position);
                eq["type"] = ids.singleton(CircuitType::Bool, "BOOL", nullable);
                eq["opcode"] = "EQ".into();
                for ((field, value), widen) in [("left", left_value), ("right", right_value)]
                    .into_iter()
                    .zip(casts)
                {
                    eq[field] = if let Some(widen) = widen {
                        let ty = widen.node(ids);
                        cast(ids, &call.position, value, ty)
                    } else {
                        value
                    };
                }
                (eq, original)
            };
        if nullable {
            let mut wrap = match condition.get("position") {
                Some(p) => ids.node("DBSPUnaryExpression", p),
                None => ids.generated("DBSPUnaryExpression"),
            };
            wrap["type"] = required_boolean_type(ids, &mut condition, true, row)?;
            wrap["source"] = condition;
            wrap["opcode"] = "WRAP_BOOL".into();
            condition = wrap;
        }
        let mut positive = self.null(ids, call)?;
        let ty = reference(&positive["type"])?;
        let negative = if left.nullable(row)? {
            original
        } else {
            let ty = call.result.node(ids);
            cast(ids, &call.position, original, ty)
        };
        let mut result = ids.node("DBSPIfExpression", &call.position);
        result["type"] = std::mem::replace(&mut positive["type"], ty);
        result["condition"] = condition;
        result["positive"] = positive;
        result["negative"] = negative;
        Ok(result)
    }
}
