//! Bind a Boolean projection while keeping the written SQL grouping for diagnostics.
use super::{
    ColumnReferences, ProjectValue, QueryText, TableOperand, constants::as_output, filter,
};
use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{graph::insert_type, literal::Cell, source::DeclarationTokens, without_parentheses},
    unsupported,
};
use feldera_sql_rel_model::{
    ValidationLimits,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::BooleanConnective,
    types::{TypeKind, TypeTable},
};
use sqlparser_064::ast::BinaryOperator;
use std::collections::HashSet;

pub(super) struct Logic<'a, 'sql> {
    pub(super) references: ColumnReferences<'a>,
    pub(super) tokens: &'a DeclarationTokens<'sql>,
    pub(super) reduce: bool,
}

struct BoundTerm {
    value: ProjectValue,
    text: QueryText,
    validated_nullable: bool,
}

impl Logic<'_, '_> {
    pub(super) fn bind(
        &self,
        program: &mut feldera_sql_rel_model::program::Program,
        expr: &Expr,
    ) -> Result<(ProjectValue, QueryText), Failure> {
        let mut changed = false;
        let BoundTerm {
            mut value,
            text,
            validated_nullable,
        } = self.terms(program, expr, 0, &mut changed)?;
        let types = &mut program.table.type_table;
        let output = insert_type(types, filter::boolean(validated_nullable));
        if value.ty() != output {
            value = as_output(&value.into(), output);
        }
        if changed {
            discard_rewritten_positions(&mut value);
        }
        Ok((value, text))
    }

    fn terms(
        &self,
        program: &mut feldera_sql_rel_model::program::Program,
        expr: &Expr,
        depth: usize,
        changed: &mut bool,
    ) -> Result<BoundTerm, Failure> {
        if depth >= ValidationLimits::default().depth {
            return Err(unsupported("Boolean expression exceeds the nesting limit"));
        }
        let (inner, enclosing) = without_parentheses(expr);
        if let Expr::BinaryOp {
            left,
            op: op @ (BinaryOperator::And | BinaryOperator::Or),
            right,
        } = inner
        {
            let connective = if *op == BinaryOperator::And {
                BooleanConnective::And
            } else {
                BooleanConnective::Or
            };
            let mut terms = Vec::new();
            let mut validated_nullable = false;
            let text = filter::render_terms(inner, op, depth, &mut |operand| {
                let child = self.terms(program, operand, depth + 1, changed)?;
                validated_nullable |= child.validated_nullable;
                match child.value {
                    ProjectValue::Call { key, arguments, .. } if key == connective.key() => {
                        for arg in arguments {
                            let ty = arg.ty();
                            terms.push(as_output(&arg, ty));
                        }
                    }
                    other => terms.push(other),
                }
                Ok(child.text)
            })?;
            let types = &mut program.table.type_table;
            if self.reduce {
                if let Some(value) = fold_literals(types, connective, &terms) {
                    return Ok(BoundTerm {
                        value,
                        text,
                        validated_nullable,
                    });
                }
                let count = terms.len();
                let result = simplify(connective, &mut terms)?;
                *changed |= terms.len() != count;
                if let Some(value) = result {
                    return Ok(BoundTerm {
                        value,
                        text,
                        validated_nullable,
                    });
                }
            }
            let nullable = terms
                .iter()
                .any(|term| types.types[term.ty().0 as usize].nullable);
            let output = insert_type(types, filter::boolean(nullable));
            let position =
                ObjectPosition::user(self.tokens.arithmetic_position(left, right, enclosing)?);
            return Ok(BoundTerm {
                value: ProjectValue::Call {
                    registry: CALCITE,
                    key: connective.key(),
                    ty: output,
                    arguments: terms.into_iter().map(Into::into).collect(),
                    position,
                },
                text,
                validated_nullable,
            });
        }
        let (value, pretty, diagnostic) =
            if matches!(inner, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                let (column, pretty, diagnostic) = self.references.bind(inner)?;
                (ProjectValue::Column(column), pretty, diagnostic)
            } else {
                if let Ok(cell) = Cell::parse(inner) {
                    cell.into_projection(&mut program.table.type_table, self.tokens, expr)?
                } else {
                    super::bind_operand(program, expr, self.references, self.tokens)?.expression
                }
            };
        let types = &program.table.type_table;
        if !matches!(
            types.types[value.ty().0 as usize].kind,
            TypeKind::Boolean {}
        ) {
            return Err(unsupported("expected a BOOLEAN operand"));
        }
        Ok(BoundTerm {
            validated_nullable: types.types[value.ty().0 as usize].nullable,
            value,
            text: QueryText { pretty, diagnostic },
        })
    }
}

/// Return a single replacement when the connective disappears. Otherwise
/// retain the surviving terms in their original order.
fn simplify(
    connective: BooleanConnective,
    terms: &mut Vec<ProjectValue>,
) -> Result<Option<ProjectValue>, Failure> {
    let identity = connective == BooleanConnective::And;
    let keys = terms
        .iter()
        .map(Condition::value)
        .collect::<Result<Vec<_>, _>>()?;
    let all: HashSet<_> = keys.iter().collect();
    let opposite = connective.opposite().key();
    let mut seen = HashSet::new();
    let mut survivors = Vec::with_capacity(terms.len());
    for (term, key) in terms.drain(..).zip(&keys) {
        match key {
            Condition::Literal(Some(value)) if *value != identity => {
                return Ok(Some(term));
            }
            Condition::Literal(Some(_)) => {}
            // x AND (x OR y) = x, including when x is NULL. OR is the dual.
            Condition::Call(op, args)
                if *op == opposite && args.iter().any(|arg| all.contains(arg)) => {}
            _ if seen.insert(key) => survivors.push(term),
            _ => {}
        }
    }
    *terms = survivors;
    // The literal-only case was folded before simplification.
    Ok(if terms.len() == 1 { terms.pop() } else { None })
}

/// Calcite folds a constant Boolean subtree before simplifying its parent.
/// This preserves the parent's parser position when its variable terms
/// otherwise remain the same.
fn fold_literals(
    types: &mut TypeTable,
    connective: BooleanConnective,
    terms: &[ProjectValue],
) -> Option<ProjectValue> {
    let identity = connective == BooleanConnective::And;
    let mut value = Some(identity);
    for term in terms {
        match term {
            ProjectValue::Literal {
                value: LiteralValue::Boolean { value: n },
                ..
            } => {
                if *n != identity {
                    value = Some(*n);
                }
            }
            ProjectValue::Null(_) if value == Some(identity) => value = None,
            ProjectValue::Null(_) => {}
            _ => return None,
        }
    }
    let ty = insert_type(types, filter::boolean(value.is_none()));
    Some(match value {
        None => ProjectValue::Null(ty),
        Some(value) => ProjectValue::Literal {
            ty,
            value: LiteralValue::Boolean { value },
        },
    })
}

// Rex equality ignores source ranges and normalizes the two operands of a
// commutative binary call. Longer flattened calls retain their operand order.
#[derive(PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Condition {
    Column(u32),
    Literal(Option<bool>),
    Call(&'static str, Vec<Condition>),
}

impl Condition {
    fn value(value: &ProjectValue) -> Result<Self, Failure> {
        match value {
            ProjectValue::Column(input) => Ok(Self::Column(input.field)),
            ProjectValue::Null(_) => Ok(Self::Literal(None)),
            ProjectValue::Literal {
                value: LiteralValue::Boolean { value },
                ..
            } => Ok(Self::Literal(Some(*value))),
            ProjectValue::Call { key, arguments, .. } => {
                let mut args = arguments
                    .iter()
                    .map(|arg| match arg {
                        TableOperand::Column(input) => Ok(Self::Column(input.field)),
                        TableOperand::Null(_) => Ok(Self::Literal(None)),
                        TableOperand::Computed(value) => Self::value(value),
                        _ => Err(unsupported("expected a Boolean operand")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if args.len() == 2
                    && BooleanConnective::from_key(key).is_some()
                    && args[0] > args[1]
                {
                    args.swap(0, 1);
                }
                Ok(Self::Call(key, args))
            }
            _ => Err(unsupported("expected a Boolean projection")),
        }
    }
}

/// When RexSimplify rebuilds a Boolean expression its new calls have no
/// parser position, including nested calls that kept the same operands.
fn discard_rewritten_positions(value: &mut ProjectValue) {
    if let ProjectValue::Call {
        arguments,
        position,
        ..
    } = value
    {
        *position = ObjectPosition::Absent {};
        for arg in arguments {
            if let TableOperand::Computed(value) = arg {
                discard_rewritten_positions(value);
            }
        }
    }
}
