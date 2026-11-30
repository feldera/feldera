//! Bind a predicate on a single plain table.

pub(super) mod comparison;
pub(super) mod conjunction;
mod points;
pub(super) mod range;

use super::{ProjectInput, ProjectValue, QueryText, TableOperand};
use crate::{
    Expr, Failure, Value,
    frel::CALCITE,
    program::{graph::insert_type, source::DeclarationTokens},
    unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    operators::BooleanConnective,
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
    pub(super) fn into_scalar(
        self,
        types: &mut feldera_sql_rel_model::TypeTable,
    ) -> (ProjectValue, String, String) {
        match self {
            Self::Constant {
                value,
                pretty,
                diagnostic,
            } => (conjunction::literal(types, value), pretty, diagnostic),
            Self::Expression {
                value,
                pretty,
                diagnostic,
            } => (value, pretty, diagnostic),
        }
    }

    /// At low optimization levels the filter stays in the plan, but Calcite
    /// still knows that its input to duplicate elimination has zero rows.
    pub(super) fn is_false_literal(&self) -> bool {
        matches!(
            self,
            Self::Expression {
                value: ProjectValue::Literal {
                    value: feldera_sql_rel_model::literals::LiteralValue::Boolean { value: false },
                    ..
                },
                ..
            }
        )
    }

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

/// Calcite keeps the parsed query for supplementary character literals.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum QuerySpelling {
    Parsed,
    Validated,
}

pub(super) fn integer_bounds(expr: &Expr) -> Option<([&Expr; 2], BooleanConnective)> {
    let Expr::BinaryOp { left, op, right } = expr else {
        return None;
    };
    let op = match op {
        BinaryOperator::And => BooleanConnective::And,
        BinaryOperator::Or => BooleanConnective::Or,
        _ => return None,
    };
    let operands = [left.as_ref(), right.as_ref()];
    let ordered = operands.iter().all(|e| {
        matches!(
            crate::program::without_parentheses(e).0,
            Expr::BinaryOp {
                op: BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq,
                ..
            }
        )
    });
    ordered.then_some((operands, op))
}

pub(super) fn bind_integer_bounds(
    types: &mut feldera_sql_rel_model::TypeTable,
    [left, right]: [&Expr; 2],
    op: BooleanConnective,
    enclosing: usize,
    spelling: QuerySpelling,
    arithmetic: &super::arithmetic::Arithmetic<'_, '_>,
    column: &impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
) -> Result<(ProjectValue, QueryText), Failure> {
    let mut term = |expr: &Expr| {
        let (inner, parens) = crate::program::without_parentheses(expr);
        let comparison = comparison::Comparison::parse(inner)
            .ok_or_else(|| unsupported("expected an integer comparison"))?;
        match comparison.bind(
            types,
            column,
            arithmetic,
            parens,
            spelling,
            comparison::Context::Filter,
        )? {
            Predicate::Expression {
                value,
                pretty,
                diagnostic,
            } => Ok((value, QueryText { pretty, diagnostic })),
            _ => Err(unsupported("expected a comparison on a column")),
        }
    };
    let (lhs, lhs_text) = term(left)?;
    let (mut rhs, rhs_text) = term(right)?;
    if let ProjectValue::Call { position, .. } = &mut rhs
        && let Some(span) = arithmetic.tokens.infix_chain_position(left, right)?
    {
        *position = ObjectPosition::user(span);
    }
    let value = if arithmetic.reduce_constants {
        range::two_sided(&lhs, &rhs, op)?
    } else {
        let nullable =
            types.types[lhs.ty().0 as usize].nullable || types.types[rhs.ty().0 as usize].nullable;
        ProjectValue::Call {
            registry: CALCITE,
            key: op.key(),
            ty: insert_type(types, boolean(nullable)),
            arguments: vec![lhs.into(), rhs.into()],
            position: ObjectPosition::user(
                arithmetic
                    .tokens
                    .arithmetic_position(left, right, enclosing)?,
            ),
        }
    };
    let op = op.sql();
    Ok((
        value,
        QueryText {
            pretty: format!("{} {op} {}", lhs_text.pretty, rhs_text.pretty),
            diagnostic: format!("({} {op} {})", lhs_text.diagnostic, rhs_text.diagnostic),
        },
    ))
}

pub(super) fn bind_in_scope(
    program: &mut feldera_sql_rel_model::program::Program,
    expression: &Expr,
    scope: super::ColumnReferences,
    tokens: &DeclarationTokens<'_>,
) -> Result<Predicate, Failure> {
    let checkpoint = crate::program::graph::BindingCheckpoint::new(program);
    match bind_columns(program, expression, scope.spelling(), tokens, |expr| {
        scope.bind(expr)
    }) {
        Err(e) if e.category == "outside_scope" => checkpoint.discard(program),
        result => return result,
    }
    let (inner, enclosing) = crate::program::without_parentheses(expression);
    if let Some(comparison) = comparison::Comparison::parse(inner) {
        let arithmetic = super::arithmetic::Arithmetic {
            tokens,
            reduce_constants: program.context.options.language.optimization_level >= 2,
        };
        return comparison.bind_in_scope(
            program,
            scope,
            &arithmetic,
            enclosing,
            comparison::Context::Filter,
        );
    }
    let (mut value, pretty, diagnostic) =
        super::bind_operand(program, expression, scope, tokens)?.expression;
    if !matches!(
        program.table.type_table.types[value.ty().0 as usize].kind,
        TypeKind::Boolean {}
    ) {
        return Err(unsupported("WHERE requires a Boolean condition"));
    }
    if program.context.options.language.optimization_level >= 2
        && let ProjectValue::Call {
            key: "SqlStdOperatorTable.NOT",
            arguments,
            position,
            ..
        } = &value
        && let [TableOperand::Computed(inner)] = arguments.as_slice()
        && let ProjectValue::Call {
            key, arguments, ty, ..
        } = inner.as_ref()
        && let Some(inverse) = comparison::inverse(key)
    {
        value = ProjectValue::Call {
            registry: CALCITE,
            key: inverse,
            arguments: arguments.clone(),
            ty: *ty,
            position: position.clone(),
        };
    }
    Ok(Predicate::Expression {
        value,
        pretty,
        diagnostic,
    })
}

pub(super) fn bind_columns(
    program: &mut feldera_sql_rel_model::program::Program,
    expression: &Expr,
    spelling: QuerySpelling,
    tokens: &DeclarationTokens<'_>,
    column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
) -> Result<Predicate, Failure> {
    let inner = crate::program::without_parentheses(expression).0;
    let simple_bounds = |e: &Expr| {
        comparison::Comparison::parse(crate::program::without_parentheses(e).0).is_some()
    };
    let mixed_conjunction = matches!(inner, Expr::BinaryOp { left, op: BinaryOperator::And, right }
        if !simple_bounds(left) || !simple_bounds(right));
    if program.context.options.language.optimization_level < 2 || mixed_conjunction {
        bind_before_reduction(program, expression, spelling, tokens, column)
    } else {
        bind_predicate(program, expression, spelling, tokens, column)
    }
}

/// Preserve individual conjuncts until the enclosing relation substitutes its correlation keys.
pub(super) fn bind_before_reduction(
    program: &mut feldera_sql_rel_model::program::Program,
    expression: &Expr,
    spelling: QuerySpelling,
    tokens: &DeclarationTokens<'_>,
    column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
) -> Result<Predicate, Failure> {
    let inner = crate::program::without_parentheses(expression).0;
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::And,
        ..
    } = inner
    else {
        return bind_predicate(program, expression, spelling, tokens, column);
    };
    let mut terms = Vec::new();
    let text = render_terms(inner, &BinaryOperator::And, 0, &mut |term| {
        let predicate = bind_predicate(program, term, spelling, tokens, &column)?;
        let (pretty, diagnostic) = predicate.render();
        let text = QueryText {
            pretty: pretty.into(),
            diagnostic: diagnostic.into(),
        };
        let mut value = match predicate {
            Predicate::Constant { value, .. } => {
                conjunction::literal(&mut program.table.type_table, value)
            }
            Predicate::Expression { value, .. } => value,
        };
        if !terms.is_empty()
            && let ProjectValue::Call { position, .. } = &mut value
            && let Some(span) = tokens.infix_chain_position(left, term)?
        {
            *position = ObjectPosition::user(span);
        }
        terms.push(value);
        Ok(text)
    })?;
    let value = conjunction::compose(&mut program.table.type_table, terms);
    Ok(
        if matches!(
            value,
            ProjectValue::Literal {
                value: feldera_sql_rel_model::literals::LiteralValue::Boolean { value: true },
                ..
            }
        ) {
            Predicate::Constant {
                value: true,
                pretty: text.pretty,
                diagnostic: text.diagnostic,
            }
        } else {
            Predicate::Expression {
                value,
                pretty: text.pretty,
                diagnostic: text.diagnostic,
            }
        },
    )
}

fn bind_predicate(
    program: &mut feldera_sql_rel_model::program::Program,
    expression: &Expr,
    spelling: QuerySpelling,
    tokens: &DeclarationTokens<'_>,
    column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
) -> Result<Predicate, Failure> {
    let reduce = program.context.options.language.optimization_level >= 2;
    let arithmetic = super::arithmetic::Arithmetic {
        tokens,
        reduce_constants: reduce,
    };
    let types = &mut program.table.type_table;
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
                if !value && !reduce {
                    return Ok(Predicate::Expression {
                        value: ProjectValue::Literal {
                            ty: insert_type(types, boolean(false)),
                            value: feldera_sql_rel_model::literals::LiteralValue::Boolean { value },
                        },
                        pretty: text.into(),
                        diagnostic: text.into(),
                    });
                }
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
        Expr::UnaryOp {
            op: sqlparser_064::ast::UnaryOperator::Not,
            expr,
        } if let (inner, parens) = crate::program::without_parentheses(expr)
            && let Some((test, operand)) = crate::program::null_test::NullTest::parse(inner) =>
        {
            let (input, pretty, diagnostic) =
                column(crate::program::without_parentheses(operand).0)?;
            let text = test.display(operand, &pretty, &diagnostic);
            let pretty = format!("NOT {}", text.pretty);
            let diagnostic = format!("(NOT {})", text.diagnostic);
            if !types.types[input.ty.0 as usize].nullable && (reduce || !test.result(false)) {
                return Ok(Predicate::Constant {
                    value: !test.result(false),
                    pretty,
                    diagnostic,
                });
            }
            let ty = insert_type(types, boolean(false));
            let position = ObjectPosition::user(tokens.coordinates(
                tokens.parenthesized_span(tokens.literal_span(expression)?, enclosing)?,
            )?);
            let value = if reduce {
                ProjectValue::Call {
                    registry: CALCITE,
                    key: if test.result(false) {
                        "SqlStdOperatorTable.IS_NULL"
                    } else {
                        "SqlStdOperatorTable.IS_NOT_NULL"
                    },
                    arguments: vec![TableOperand::Column(input)],
                    ty,
                    position,
                }
            } else {
                let inner = ProjectValue::Call {
                    registry: CALCITE,
                    key: test.key(),
                    arguments: vec![TableOperand::Column(input)],
                    position: ObjectPosition::user(tokens.postfix_predicate(
                        operand,
                        test.suffix(),
                        parens,
                    )?),
                    ty,
                };
                ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.NOT",
                    arguments: vec![inner.into()],
                    ty,
                    position,
                }
            };
            (value, pretty, diagnostic)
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
            if !types.types[input.ty.0 as usize].nullable && (reduce || negated) {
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
        expr if let Some(pattern) = crate::program::pattern::PatternSyntax::parse(expr) => {
            let (value, text) = pattern.over_table(
                types,
                tokens,
                enclosing,
                reduce,
                crate::program::pattern::PatternUse::Filter,
                column,
            )?;
            if reduce && let ProjectValue::Null(_) | ProjectValue::Literal { .. } = &value {
                return Ok(Predicate::Constant {
                    value: matches!(
                        &value,
                        ProjectValue::Literal {
                            value: feldera_sql_rel_model::literals::LiteralValue::Boolean {
                                value: true
                            },
                            ..
                        }
                    ),
                    pretty: text.pretty,
                    diagnostic: text.diagnostic,
                });
            }
            (value, text.pretty, text.diagnostic)
        }
        expr if let Some((bounds, op)) = integer_bounds(expr)
            && (!reduce || op == BooleanConnective::Or) =>
        {
            // SqlToRel rebuilds the WHERE conjunction from its terms.
            let enclosing = if op == BooleanConnective::And {
                0
            } else {
                enclosing
            };
            let (value, text) =
                bind_integer_bounds(types, bounds, op, enclosing, spelling, &arithmetic, &column)?;
            (value, text.pretty, text.diagnostic)
        }
        Expr::BinaryOp {
            op: BinaryOperator::Or,
            ..
        } => {
            if !reduce {
                return Err(unsupported("unreduced OR filter"));
            }
            return points::bind(types, expression, tokens, column);
        }
        Expr::BinaryOp {
            left,
            op: sqlparser_064::ast::BinaryOperator::And,
            right,
        } => {
            if !reduce {
                return Err(unsupported("unreduced AND filter"));
            }
            let mut comparison = |expr: &Expr| {
                let (expr, depth) = crate::program::without_parentheses(expr);
                comparison::Comparison::parse(expr)
                    .ok_or_else(|| unsupported("expected an integer comparison in AND"))?
                    .bind(
                        types,
                        &column,
                        &arithmetic,
                        depth,
                        spelling,
                        comparison::Context::Filter,
                    )
            };
            return comparison(left)?.intersect(comparison(right)?, range::Context::Filter);
        }
        expr if let Some(comparison) = comparison::Comparison::parse(expr) => {
            return comparison.bind(
                types,
                &column,
                &arithmetic,
                enclosing,
                spelling,
                comparison::Context::Filter,
            );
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
