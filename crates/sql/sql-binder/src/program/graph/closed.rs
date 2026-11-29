//! Hold a closed scalar until the surrounding projection chooses its folded or original form.

use super::{ExpressionCheckpoint, ProjectValue, insert_operator};
use crate::{Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    expression_objects::{ExpressionObject, ObjectKind, ObjectPosition},
    expressions::{ExprId, ResolvedOperator},
    literals::LiteralValue,
    operators::OperatorObject,
    program::Program,
    source::Origin,
};
use std::rc::Rc;

pub(in crate::program) struct ClosedScalar {
    pub(super) ty: TypeId,
    root: ExprId,
    expressions: Vec<ExpressionObject>,
    operators: Vec<(ResolvedOperator, OperatorObject)>,
}

impl ExpressionCheckpoint {
    /// Detach only the new scalar graph. Types keep their IDs in the program's type table.
    pub(in crate::program) fn close(
        self,
        program: &mut Program,
        root: ExprId,
    ) -> Result<ProjectValue, Failure> {
        let table = &mut program.expressions;
        let ty = table.expressions[root.0 as usize].ty;
        // Ordinary literals already have a row-projection representation. Keeping it
        // lets the existing VALUES and filter rules propagate the value directly.
        if let ExpressionObject {
            position: ObjectPosition::Absent {},
            kind: ObjectKind::Literal { literal },
            ..
        } = &table.expressions[root.0 as usize]
            && matches!(literal.origin, Origin::Absent {})
        {
            let value = match &literal.value {
                LiteralValue::Null {} => ProjectValue::Null(ty),
                LiteralValue::Integer { value } if let Ok(value) = value.parse::<i64>() => {
                    ProjectValue::Integer { ty, value }
                }
                value => ProjectValue::Literal {
                    ty,
                    value: value.clone(),
                },
            };
            self.restore(program);
            return Ok(value);
        }
        let start = self.expressions as u32;
        let mut expressions = table.expressions.split_off(self.expressions);
        let operators = table
            .operators
            .drain(self.operators..)
            .map(|op| {
                let object = table.operator_objects[op.object.0 as usize].clone();
                (op, object)
            })
            .collect();
        table.operator_objects.truncate(self.objects);
        for expression in &mut expressions {
            match &mut expression.kind {
                ObjectKind::Literal { .. } => {}
                ObjectKind::Call {
                    operator,
                    arguments,
                } => {
                    operator.0 =
                        operator
                            .0
                            .checked_sub(self.operators as u32)
                            .ok_or_else(|| {
                                unsupported("closed expression refers to an external operator")
                            })?;
                    for argument in arguments {
                        argument.0 = argument.0.checked_sub(start).ok_or_else(|| {
                            unsupported("closed expression refers to an external operand")
                        })?;
                    }
                }
                _ => {
                    return Err(unsupported(
                        "expected only literals and calls in a closed projection",
                    ));
                }
            }
        }
        let root = ExprId(
            root.0
                .checked_sub(start)
                .ok_or_else(|| unsupported("closed projection has an external root"))?,
        );
        Ok(ProjectValue::Constant(Rc::new(ClosedScalar {
            ty,
            root,
            expressions,
            operators,
        })))
    }
}

impl ClosedScalar {
    pub(super) fn append(&self, program: &mut Program) -> ExprId {
        let first_operator = program.expressions.operators.len() as u32;
        for (signature, object) in &self.operators {
            let mut signature = signature.clone();
            signature.object = insert_operator(program, object.clone());
            program.expressions.operators.push(signature);
        }
        let first_expression = program.expressions.expressions.len() as u32;
        program
            .expressions
            .expressions
            .extend(self.expressions.iter().cloned().map(|mut node| {
                if let ObjectKind::Call {
                    operator,
                    arguments,
                } = &mut node.kind
                {
                    operator.0 += first_operator;
                    for argument in arguments {
                        argument.0 += first_expression;
                    }
                }
                node
            }));
        ExprId(first_expression + self.root.0)
    }
}
