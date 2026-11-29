//! Bind a predicate on a single plain table.

mod comparison;
mod points;
pub(super) mod range;

use super::{
    ProjectInput, ProjectValue, QueryText, TableColumn, TableOperand, column_ordinal, render_column,
};
use crate::{
    Expr, Failure, Value,
    frel::CALCITE,
    program::{graph::insert_type, source::DeclarationTokens},
    unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    program::Program,
    source::Origin,
    types::{SqlType, TypeKind},
};
use sqlparser_064::ast::BinaryOperator;

pub(super) enum Predicate {
    Constant {
        value: bool,
        pretty: String,
        diagnostic: String,
    },
    Expression {
        value: ProjectValue,
        pretty: String,
        diagnostic: String,
    },
}

impl Predicate {
    pub(super) fn intersect(self, other: Self, context: range::Context) -> Result<Self, Failure> {
        let (
            Self::Expression {
                value: left,
                pretty,
                diagnostic,
            },
            Self::Expression {
                value: right,
                pretty: rhs,
                diagnostic: rhs_diagnostic,
            },
        ) = (self, other)
        else {
            return Err(unsupported("expected two column predicates in AND"));
        };
        let pretty = format!("{pretty} AND {rhs}");
        let diagnostic = format!("({diagnostic} AND {rhs_diagnostic})");
        Ok(match range::intersect(&left, &right, context)? {
            Some(value) => Self::Expression {
                value,
                pretty,
                diagnostic,
            },
            None => Self::Constant {
                value: false,
                pretty,
                diagnostic,
            },
        })
    }

    pub(super) fn render(&self) -> (&str, &str) {
        match self {
            Self::Constant {
                pretty, diagnostic, ..
            }
            | Self::Expression {
                pretty, diagnostic, ..
            } => (pretty, diagnostic),
        }
    }
}

/// Render the original SQL grouping while binding flattened Rex terms.
pub(super) fn render_terms(
    expr: &Expr,
    connective: &BinaryOperator,
    depth: usize,
    leaf: &mut impl FnMut(&Expr) -> Result<QueryText, Failure>,
) -> Result<QueryText, Failure> {
    if depth >= feldera_sql_rel_model::ValidationLimits::default().depth {
        return Err(unsupported("predicate exceeds expression depth limit"));
    }
    let Expr::BinaryOp { left, op, right } = crate::program::without_parentheses(expr).0 else {
        return leaf(expr);
    };
    if op != connective {
        return leaf(expr);
    }
    let operand = |expr: &Expr, text: String, right: bool| {
        let parens = matches!(crate::program::without_parentheses(expr).0, Expr::BinaryOp { op, .. }
            if (right && op == connective) || (*connective == BinaryOperator::And && *op == BinaryOperator::Or));
        if parens { format!("({text})") } else { text }
    };
    let lhs = render_terms(left, connective, depth + 1, leaf)?;
    let rhs = render_terms(right, connective, depth + 1, leaf)?;
    Ok(QueryText {
        diagnostic: format!("({} {op} {})", lhs.diagnostic, rhs.diagnostic),
        pretty: format!(
            "{} {op} {}",
            operand(left, lhs.pretty, false),
            operand(right, rhs.pretty, true)
        ),
    })
}

pub(super) fn bind(
    program: &mut Program,
    expression: &Expr,
    columns: &[TableColumn],
    qualifier: &str,
    tokens: &DeclarationTokens<'_>,
) -> Result<Predicate, Failure> {
    let column = |expression: &Expr| {
        let field = column_ordinal(expression, columns, qualifier)?;
        let column = &columns[field];
        let (pretty, diagnostic) = render_column(qualifier, &column.name.name);
        Ok::<_, Failure>((
            ProjectInput {
                field: field as u32,
                ty: column.ty,
            },
            pretty,
            diagnostic,
        ))
    };
    bind_columns(&mut program.table.type_table, expression, tokens, column)
}

pub(super) fn bind_columns(
    types: &mut feldera_sql_rel_model::TypeTable,
    expression: &Expr,
    tokens: &DeclarationTokens<'_>,
    column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
) -> Result<Predicate, Failure> {
    let boolean_column = |expression| {
        let (input, pretty, diagnostic) = column(expression)?;
        if !matches!(types.types[input.ty.0 as usize].kind, TypeKind::Boolean {}) {
            return Err(unsupported("table predicate requires a BOOLEAN column"));
        }
        Ok((input, pretty, diagnostic))
    };
    let (expression, enclosing) = crate::program::without_parentheses(expression);
    use sqlparser_064::keywords::Keyword;
    let (value, pretty, diagnostic) = match expression {
        Expr::Value(value) => match value.value {
            Value::Boolean(value) => {
                let text = if value { "TRUE" } else { "FALSE" };
                return Ok(Predicate::Constant {
                    value,
                    pretty: text.into(),
                    diagnostic: text.into(),
                });
            }
            _ => return Err(unsupported("table predicate requires a BOOLEAN literal")),
        },
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            let (input, pretty, diagnostic) = boolean_column(expression)?;
            (ProjectValue::Column(input), pretty, diagnostic)
        }
        Expr::IsNull(operand) | Expr::IsNotNull(operand) => {
            let negated = matches!(
                crate::program::without_parentheses(expression).0,
                Expr::IsNotNull(_)
            );
            let (inner, _) = crate::program::without_parentheses(operand);
            let (input, pretty, diagnostic) = column(inner)?;
            let suffix = if negated { "IS NOT NULL" } else { "IS NULL" };
            let pretty = format!("{pretty} {suffix}");
            let diagnostic = format!("({diagnostic} {suffix})");
            if !types.types[input.ty.0 as usize].nullable {
                return Ok(Predicate::Constant {
                    value: negated,
                    pretty,
                    diagnostic,
                });
            }
            let value = ProjectValue::Call {
                registry: CALCITE,
                key: if negated {
                    "SqlStdOperatorTable.IS_NOT_NULL"
                } else {
                    "SqlStdOperatorTable.IS_NULL"
                },
                arguments: vec![TableOperand::Column(input)],
                ty: insert_type(types, boolean(false)),
                position: ObjectPosition::user(tokens.postfix_predicate(
                    operand,
                    if negated {
                        &[Keyword::IS, Keyword::NOT, Keyword::NULL]
                    } else {
                        &[Keyword::IS, Keyword::NULL]
                    },
                    enclosing,
                )?),
            };
            (value, pretty, diagnostic)
        }
        Expr::IsTrue(operand) => {
            let (input, pretty, diagnostic) =
                boolean_column(crate::program::without_parentheses(operand).0)?;
            let value = if types.types[input.ty.0 as usize].nullable {
                ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.IS_TRUE",
                    arguments: vec![TableOperand::Column(input)],
                    ty: insert_type(types, boolean(false)),
                    position: ObjectPosition::user(tokens.postfix_predicate(
                        operand,
                        &[Keyword::IS, Keyword::TRUE],
                        enclosing,
                    )?),
                }
            } else {
                ProjectValue::Column(input)
            };
            (
                value,
                format!("{pretty} IS TRUE"),
                format!("({diagnostic} IS TRUE)"),
            )
        }
        Expr::BinaryOp {
            op: BinaryOperator::Or,
            ..
        } => {
            return points::bind(types, expression, tokens, column);
        }
        Expr::BinaryOp {
            left,
            op: sqlparser_064::ast::BinaryOperator::And,
            right,
        } => {
            let mut comparison = |expr: &Expr| {
                let (expr, depth) = crate::program::without_parentheses(expr);
                let Expr::BinaryOp { left, op, right } = expr else {
                    return Err(unsupported("expected an integer comparison in AND"));
                };
                comparison::bind(types, left, op, right, &column, tokens, depth)
            };
            return comparison(left)?.intersect(comparison(right)?, range::Context::Filter);
        }
        Expr::BinaryOp { left, op, right } => {
            return comparison::bind(types, left, op, right, &column, tokens, enclosing);
        }
        _ => return Err(unsupported("predicate outside the table filter slice")),
    };
    Ok(Predicate::Expression {
        value,
        pretty,
        diagnostic,
    })
}

pub(super) fn boolean(nullable: bool) -> SqlType {
    SqlType {
        nullable,
        origin: Origin::Absent {},
        kind: TypeKind::Boolean {},
    }
}
