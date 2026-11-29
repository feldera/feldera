//! Calcite stores AND and OR as n-ary calls. The reference compiler
//! balances equal-typed inputs and combines mixed-nullability inputs in order.

use super::{search::IntegerRange, Computed, Operand};
use crate::{
    closure::ExpressionInputs, projection::interval_count::cast, source_table::Ids,
    view::reference, Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::BooleanConnective,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct Logic {
    connective: BooleanConnective,
    operands: Vec<(Operand, bool)>,
    depth: usize,
}

struct Term {
    expression: Value,
    nullable: bool,
    type_position: Option<Value>,
}

impl Logic {
    pub(super) fn resolve(
        connective: BooleanConnective,
        program: &Program,
        args: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let opcode = connective.sql();
        if args.len() < 2 || !matches!(result.kind, TypeKind::Boolean {}) {
            return Err(Error(format!(
                "{opcode} requires at least two Boolean operands and a Boolean result"
            )));
        }
        let mut operands = Vec::with_capacity(args.len());
        for &arg in args {
            let ty = &program.table.type_table.types
                [program.expressions.expressions[arg.0 as usize].ty.0 as usize];
            if !matches!(ty.kind, TypeKind::Boolean {}) || ty.nullable && !result.nullable {
                return Err(Error(format!("incompatible {opcode} operand")));
            }
            let operand = Operand::resolve(program, arg, budget, depth)?;
            let nullable = match &operand {
                Operand::Call(call) => call.output_nullable(),
                _ => ty.nullable,
            };
            operands.push((operand, nullable));
        }
        Ok(Self {
            connective,
            operands,
            depth,
        })
    }

    pub(super) fn expanded_nullable(&self) -> bool {
        self.operands.iter().any(|(_, nullable)| *nullable)
    }

    pub(super) fn digest(&self) -> String {
        let operands = self
            .operands
            .iter()
            .map(|(operand, _)| match operand {
                Operand::Literal(literal) => literal.value.digest.clone(),
                other => other.digest(),
            })
            .collect::<Vec<_>>();
        format!("{}({})", self.connective.sql(), operands.join(", "))
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let mut operands = Vec::with_capacity(self.operands.len());
        for (index, (operand, _)) in self.operands.iter().enumerate() {
            let sql = operand.sql(column, 0)?;
            let nested = match operand {
                Operand::Call(call) => match &call.call {
                    super::Call::Logic(logic) => Some(logic.connective),
                    super::Call::Search(range) => Some(range.connective()),
                    _ => None,
                },
                _ => None,
            };
            let parenthesize = nested.is_some_and(|op| {
                (self.connective == BooleanConnective::And && op == BooleanConnective::Or)
                    || (index > 0 && op == self.connective)
            });
            operands.push(if parenthesize {
                format!("({sql})")
            } else {
                sql
            });
        }
        Ok(operands.join(if self.connective == BooleanConnective::And {
            " AND "
        } else {
            " OR "
        }))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        call: &Computed,
    ) -> Result<Value, Error> {
        let mut terms = Vec::with_capacity(self.operands.len());
        for (operand, nullable) in &self.operands {
            if let Some((range, position)) = IntegerRange::in_connective(operand, self.connective) {
                if let Some(guard) = range.null_guard(ids, row, position)? {
                    terms.push(Term {
                        type_position: row.type_position(&guard["type"]).cloned(),
                        expression: guard,
                        nullable: false,
                    });
                }
                let (bounds, nullable) = range.bounds(ids, row, position)?;
                terms.extend(bounds.map(|expression| Term {
                    type_position: row.type_position(&expression["type"]).cloned(),
                    expression,
                    nullable,
                }));
                continue;
            }
            let expression = operand.lower(ids, row)?;
            let ty = &expression["type"];
            let type_position = row.type_position(ty).cloned();
            let nullable = match operand {
                Operand::Column(i) => row.field_nullable(*i)?,
                _ => *nullable,
            };
            terms.push(Term {
                expression,
                nullable,
                type_position,
            });
        }
        let balanced = terms
            .iter()
            .all(|term| term.nullable == call.result.nullable());
        let added_depth = if balanced {
            terms.len().next_power_of_two().ilog2() as usize
        } else {
            terms.len() - 1
        };
        if added_depth > self.depth {
            return Err(Error("Boolean expression exceeds the nesting limit".into()));
        }
        if !balanced {
            let mut terms = terms.into_iter();
            let first = terms.next().expect("at least two Boolean operands");
            return Ok(terms
                .try_fold(first, |left, right| self.combine(left, right, ids, call))?
                .expression);
        }
        while terms.len() > 1 {
            let mut operands = terms.into_iter();
            terms = Vec::with_capacity(operands.len().div_ceil(2));
            while let Some(left) = operands.next() {
                terms.push(match operands.next() {
                    Some(right) => self.combine(left, right, ids, call)?,
                    None => left,
                });
            }
        }
        Ok(terms
            .pop()
            .expect("at least two Boolean operands")
            .expression)
    }

    fn combine(
        &self,
        mut left: Term,
        right: Term,
        ids: &mut Ids,
        call: &Computed,
    ) -> Result<Term, Error> {
        let nullable = left.nullable || right.nullable;
        let ty = if nullable == left.nullable {
            let ty = reference(&left.expression["type"])?;
            std::mem::replace(&mut left.expression["type"], ty)
        } else {
            let mut ty = match &left.type_position {
                Some(position) => ids.node("DBSPTypeBool", position),
                None => ids.generated("DBSPTypeBool"),
            };
            ty["code"] = "BOOL".into();
            ty["mayBeNull"] = true.into();
            ty
        };
        let mut node = ids.node("DBSPBinaryExpression", &call.position);
        node["type"] = ty;
        node["opcode"] = self.connective.sql().into();
        node["left"] = left.expression;
        node["right"] = right.expression;
        if nullable != call.result.nullable() {
            let target = call.result.node(ids);
            let position = target.get("position").cloned();
            return Ok(Term {
                expression: cast(ids, &call.position, node, target),
                nullable: call.result.nullable(),
                type_position: position,
            });
        }
        Ok(Term {
            expression: node,
            nullable,
            type_position: left.type_position,
        })
    }
}
