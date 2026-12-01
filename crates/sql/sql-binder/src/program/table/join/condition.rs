//! Bind equality keys in SQL operand order. Calcite flattens conjunctions
//! in Rex while retaining the SQL grouping in its diagnostic text.

mod ordered;

use super::{
    DeclarationTokens, Expr, Failure, Field, Input, ProjectInput, ProjectValue, QueryText,
    render_column, resolve,
    selection::{Clause, JoinFilter},
    unsupported, without_parentheses,
};
use crate::{
    Value,
    frel::CALCITE,
    program::{
        graph::{TableOperand, insert_type},
        table::filter::{Predicate, boolean, conjunction, range},
    },
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, literals::LiteralValue, program::Program, types::TypeKind,
};
use sqlparser_064::ast::BinaryOperator;
use std::collections::{BTreeMap, HashSet};

pub(super) struct Condition {
    pub(super) value: ProjectValue,
    pub(super) sql: Option<QueryText>,
    pub(super) filters: Vec<JoinFilter>,
    pub(super) has_residual: bool,
    pub(super) unique_right_key: bool,
}

impl Condition {
    pub(super) fn never_matches(&self) -> bool {
        matches!(
            self.value,
            ProjectValue::Literal {
                value: LiteralValue::Boolean { value: false },
                ..
            }
        )
    }
}

struct Term {
    value: ProjectValue,
    columns: Option<[u32; 2]>,
}

pub(super) fn bind(
    program: &mut Program,
    expr: Option<&Expr>,
    inputs: [&Input; 2],
    clause: Clause,
    fields: &[Field<'_>],
    tokens: &DeclarationTokens<'_>,
) -> Result<Condition, Failure> {
    let Some(expr) = expr.filter(
        |e| !matches!(without_parentheses(e).0, Expr::Value(v) if v.value == Value::Boolean(true)),
    ) else {
        return Ok(Condition {
            value: ProjectValue::Literal {
                ty: insert_type(&mut program.table.type_table, boolean(false)),
                value: LiteralValue::Boolean { value: true },
            },
            sql: expr.map(|_| QueryText {
                pretty: "TRUE".into(),
                diagnostic: "TRUE".into(),
            }),
            filters: vec![],
            has_residual: false,
            unique_right_key: false,
        });
    };
    let mut terms = Vec::new();
    let mut filters: Vec<JoinFilter> = Vec::new();
    let optimize = program.context.options.language.optimization_level >= 2;
    let text = super::super::filter::render_terms(expr, &BinaryOperator::And, 0, &mut |term| {
        if let Some((term, sql)) = equality(program, term, fields, inputs[0].columns.len(), tokens)?
        {
            terms.push(term);
            return Ok(sql);
        }
        if let Some(sql) = ordered::bind(
            program,
            term,
            fields,
            inputs[0].columns.len(),
            tokens,
            &mut terms,
        )? {
            return Ok(sql);
        }
        let filter = JoinFilter::bind(program, term, inputs, fields, clause, tokens)?;
        let (pretty, diagnostic) = filter.predicate.render();
        let sql = QueryText {
            pretty: pretty.into(),
            diagnostic: diagnostic.into(),
        };
        if filter.in_join_condition() || matches!(clause, Clause::On(_)) && filter.empty() {
            let value = match filter.predicate {
                Predicate::Expression { value, .. } => Some(value),
                Predicate::Constant { value, .. } if !optimize || !value => {
                    Some(conjunction::literal(&mut program.table.type_table, value))
                }
                Predicate::Constant { .. } => None,
            };
            if let Some(value) = value {
                terms.push(Term {
                    value,
                    columns: None,
                });
            }
        } else if filter.empty() {
            filters.push(filter);
        } else if filter.filters_input() {
            if let Some(index) = filters
                .iter()
                .position(|prior| prior.filters_input() && prior.side == filter.side)
            {
                let prior = filters.remove(index);
                let context = match clause {
                    Clause::On(_) => range::Context::Join,
                    Clause::Where(_) => range::Context::Filter,
                };
                filters.insert(index, prior.combine_bounds(filter, context)?);
            } else {
                filters.push(filter);
            }
        }
        Ok(sql)
    })?;
    let mut columns = HashSet::new();
    if (matches!(clause, Clause::On(_)) || !terms.is_empty())
        && matches!(
            without_parentheses(expr).0,
            Expr::BinaryOp {
                op: BinaryOperator::Or,
                ..
            }
        )
    {
        return Err(unsupported(
            "an unkeyed disjunctive ON condition requires an input projection",
        ));
    }
    if optimize
        && terms
            .iter()
            .filter_map(|term| term.columns)
            .flatten()
            .any(|column| !columns.insert(column))
    {
        return Err(unsupported(
            "repeated join key requires predicate simplification",
        ));
    }
    if optimize {
        remove_redundant_null_tests(&mut terms, &mut filters, inputs[0].columns.len());
        intersect_bounds(&mut terms)?;
    }
    let has_residual = terms.iter().any(|term| term.columns.is_none());
    // A projection of a LEFT JOIN may discard the right input only when its
    // equality columns determine at most one row, including for composite keys.
    let unique_right_key = optimize
        && matches!(
            clause,
            Clause::On(feldera_sql_rel_model::relation_properties::JoinKind::Left)
        )
        && !has_residual
        && filters.is_empty()
        && match inputs[1].source {
            super::JoinSource::Relation { id } => {
                let left_width = inputs[0].columns.len() as u32;
                let keys = columns
                    .into_iter()
                    .filter_map(|column| column.checked_sub(left_width))
                    .collect();
                crate::program::graph::groups_are_unique(program, id, keys)
            }
            super::JoinSource::Table { .. } => false,
        };
    let values = terms.into_iter().map(|term| term.value).collect();
    let value = if optimize {
        conjunction::compose_for_match(&mut program.table.type_table, values)
    } else {
        conjunction::compose(&mut program.table.type_table, values)
    };
    let mut condition = Condition {
        value,
        sql: Some(text),
        filters,
        has_residual,
        unique_right_key,
    };
    if optimize && condition.never_matches() {
        // A false ON conjunct makes the other ON predicates immaterial.
        condition.filters.clear();
    }
    Ok(condition)
}

fn remove_redundant_null_tests(
    terms: &mut Vec<Term>,
    filters: &mut Vec<JoinFilter>,
    left_width: usize,
) {
    // Ordinary equality already rejects NULL on either key.
    let required_keys: HashSet<u32> = terms
        .iter()
        .filter(|term| {
            matches!(
                term.value,
                ProjectValue::Call {
                    key: "SqlStdOperatorTable.EQUALS",
                    ..
                }
            )
        })
        .filter_map(|term| term.columns)
        .flatten()
        .collect();
    let redundant_null_test = |value: &ProjectValue, offset: u32| {
        let ProjectValue::Call {
            key: "SqlStdOperatorTable.IS_NOT_NULL",
            arguments,
            ..
        } = value
        else {
            return false;
        };
        matches!(arguments.as_slice(), [TableOperand::Column(c)] if required_keys.contains(&(c.field + offset)))
    };
    terms.retain(|term| !redundant_null_test(&term.value, 0));
    filters.retain(|filter| {
        let offset = if filter.side == 0 { 0 } else { left_width as u32 };
        !matches!(&filter.predicate, Predicate::Expression { value, .. } if redundant_null_test(value, offset))
    });
}

fn intersect_bounds(terms: &mut Vec<Term>) -> Result<(), Failure> {
    let mut groups = BTreeMap::<u32, Vec<usize>>::new();
    for (index, term) in terms.iter().enumerate() {
        if let Some(column) = range::constrained_column(&term.value) {
            groups.entry(column).or_default().push(index);
        }
    }
    let mut removed = HashSet::new();
    for indices in groups.values().filter(|group| group.len() > 1) {
        let &[first, second] = indices.as_slice() else {
            return Err(unsupported("more than two constraints on a join column"));
        };
        let value = range::intersect(
            &terms[first].value,
            &terms[second].value,
            range::Context::Join,
        )?
        .ok_or_else(|| unsupported("empty join range requires empty or unmatched inputs"))?;
        if terms.len() == 2 {
            return Err(unsupported(
                "single-input outer join condition requires a projected predicate",
            ));
        }
        // Composition covers the source spans of duplicate calls before
        // discarding them. Keep both here so the enclosing AND gets that span.
        if range::duplicates(&terms[first].value, &terms[second].value) {
            continue;
        }
        terms[first].value = value;
        removed.insert(second);
    }
    if !removed.is_empty() {
        *terms = terms
            .drain(..)
            .enumerate()
            .filter_map(|(i, term)| (!removed.contains(&i)).then_some(term))
            .collect();
    }
    Ok(())
}

fn equality(
    program: &mut Program,
    expr: &Expr,
    fields: &[Field<'_>],
    left_width: usize,
    tokens: &DeclarationTokens<'_>,
) -> Result<Option<(Term, QueryText)>, Failure> {
    let (left, right, enclosing, spelling) = match without_parentheses(expr) {
        (
            Expr::BinaryOp {
                left,
                op: op @ (BinaryOperator::Eq | BinaryOperator::Spaceship),
                right,
            },
            enclosing,
        ) => (
            left,
            right,
            enclosing,
            if *op == BinaryOperator::Eq {
                "="
            } else {
                "<=>"
            },
        ),
        (Expr::IsNotDistinctFrom(left, right), enclosing) => {
            (left, right, enclosing, "IS NOT DISTINCT FROM")
        }
        _ => return Ok(None),
    };
    let column = |e: &Expr| {
        matches!(
            without_parentheses(e).0,
            Expr::Identifier(_) | Expr::CompoundIdentifier(_)
        )
    };
    if !column(left) || !column(right) {
        // Comparisons against a constant belong to the input filter binder.
        if spelling != "=" || !opposite_inputs(left, right, fields, left_width, tokens) {
            return Ok(None);
        }
        let original: Vec<_> = fields
            .iter()
            .map(|f| Field {
                output: f.column.ty,
                ..*f
            })
            .collect();
        let scope = super::super::scope::Scope::Join(&original, tokens);
        let lhs = scope.project(program, left, None, tokens, 0)?;
        let rhs = scope.project(program, right, None, tokens, 0)?;
        let types = &mut program.table.type_table;
        let a = &types.types[lhs.value.ty().0 as usize];
        let b = &types.types[rhs.value.ty().0 as usize];
        if a.kind != b.kind || matches!(a.kind, TypeKind::Row { .. }) {
            return Err(unsupported(
                "computed join keys require compatible scalar types",
            ));
        }
        let nullable = a.nullable || b.nullable;
        return Ok(Some((
            Term {
                columns: None,
                value: ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.EQUALS",
                    arguments: vec![lhs.value.into(), rhs.value.into()],
                    ty: insert_type(types, boolean(nullable)),
                    position: ObjectPosition::user(
                        tokens.infix_literal_position(left, right, enclosing)?,
                    ),
                },
            },
            QueryText {
                pretty: format!("{} = {}", lhs.pretty, rhs.pretty),
                diagnostic: format!("({} = {})", lhs.diagnostic, rhs.diagnostic),
            },
        )));
    }
    let types = &mut program.table.type_table;
    let lhs = resolve(fields, left, tokens)?;
    let rhs = resolve(fields, right, tokens)?;
    let a = &types.types[lhs.column.ty.0 as usize];
    let b = &types.types[rhs.column.ty.0 as usize];
    if (lhs.index < left_width) == (rhs.index < left_width) {
        return Ok(None);
    }
    if a.kind != b.kind {
        return Err(unsupported(
            "join condition requires predicate pushdown or coercion",
        ));
    }
    let position = tokens.infix_literal_position(left, right, enclosing)?;
    let null_safe = spelling != "=";
    if matches!(a.kind, TypeKind::Row { .. }) {
        if null_safe {
            return Err(unsupported(
                "null-safe comparison of ROW join keys requires field expansion",
            ));
        }
        return Err(crate::program::equality::row_comparison_error(
            tokens, position, spelling, true,
        ));
    }
    let ty = insert_type(types, boolean(!null_safe && (a.nullable || b.nullable)));
    let (position, internal) = if spelling == "<=>" {
        // Calcite rewrites the shorthand with an operator at ZERO and the
        // original operands, excluding parentheses around the comparison.
        let mut range = tokens.infix_literal_position(left, right, 0)?;
        range.line = 0;
        range.column = 0;
        (range, None)
    } else {
        (position, Some(false))
    };
    let columns = [lhs, rhs].map(|field| ProjectInput {
        field: field.index as u32,
        ty: field.column.ty,
    });
    let (l, ld) = render_column(lhs.qualifier, &lhs.column.name.name);
    let (r, rd) = render_column(rhs.qualifier, &rhs.column.name.name);
    Ok(Some((
        Term {
            columns: Some(columns.map(|column| column.field)),
            value: ProjectValue::Call {
                registry: CALCITE,
                key: if null_safe {
                    "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM"
                } else {
                    "SqlStdOperatorTable.EQUALS"
                },
                arguments: columns.into_iter().map(TableOperand::Column).collect(),
                ty,
                position: ObjectPosition::Present { position, internal },
            },
        },
        QueryText {
            pretty: format!("{l} {spelling} {r}"),
            diagnostic: format!("({ld} {spelling} {rd})"),
        },
    )))
}

fn opposite_inputs(
    left: &Expr,
    right: &Expr,
    fields: &[Field<'_>],
    left_width: usize,
    tokens: &DeclarationTokens<'_>,
) -> bool {
    use sqlparser_064::ast::{Visit, Visitor};
    use std::ops::ControlFlow;

    struct References<F> {
        record: F,
        parameters: Vec<String>,
    }
    impl<F: FnMut(&Expr) -> ControlFlow<()>> Visitor for References<F> {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::Lambda(lambda) => self.parameters.extend(
                    lambda
                        .params
                        .as_ref()
                        .iter()
                        .map(|p| crate::resolved_name(&p.name)),
                ),
                Expr::Identifier(id) if self.parameters.contains(&crate::resolved_name(id)) => {}
                Expr::Identifier(_) | Expr::CompoundIdentifier(_) => return (self.record)(expr),
                _ => {}
            }
            ControlFlow::Continue(())
        }

        fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if let Expr::Lambda(lambda) = expr {
                self.parameters
                    .truncate(self.parameters.len() - lambda.params.as_ref().len());
            }
            ControlFlow::Continue(())
        }
    }

    let side = |expr: &Expr| {
        let mut side = None;
        let valid = expr.visit(&mut References {
            parameters: Vec::new(),
            record: |part: &Expr| {
                let Ok(field) = resolve(fields, part, tokens) else {
                    return ControlFlow::Break(());
                };
                let input = field.index >= left_width;
                if side.replace(input).is_some_and(|prior| prior != input) {
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            },
        });
        valid.is_continue().then_some(side).flatten()
    };
    matches!((side(left), side(right)), (Some(a), Some(b)) if a != b)
}
