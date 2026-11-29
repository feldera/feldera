//! Bind equality keys in SQL operand order. Calcite flattens conjunctions
//! in Rex while retaining the SQL grouping in its diagnostic text.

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
        table::filter::{Predicate, boolean, range},
    },
};
use feldera_sql_rel_model::relation_properties::JoinKind;
use feldera_sql_rel_model::{
    ValidationLimits, diagnostics::FrontendWarning, expression_objects::ObjectPosition,
    literals::LiteralValue, program::Program, relation_metadata::Coordinates, types::TypeKind,
};
use sqlparser_064::ast::BinaryOperator;
use std::collections::{BTreeMap, HashSet};

pub(super) struct Condition {
    pub(super) value: ProjectValue,
    pub(super) sql: QueryText,
    pub(super) warnings: Vec<FrontendWarning>,
    pub(super) filters: Vec<JoinFilter>,
    pub(super) has_residual: bool,
}

struct Term {
    value: ProjectValue,
    columns: Option<[u32; 2]>,
    position: Coordinates,
    warning: Option<FrontendWarning>,
}

pub(super) fn bind(
    program: &mut Program,
    expr: Option<&Expr>,
    inputs: [&Input; 2],
    kind: JoinKind,
    fields: &[Field<'_>],
    tokens: &DeclarationTokens<'_>,
) -> Result<Condition, Failure> {
    let Some(expr) = expr.filter(
        |e| !matches!(without_parentheses(e).0, Expr::Value(v) if v.value == Value::Boolean(true)),
    ) else {
        let sql = if expr.is_some() { " ON TRUE" } else { "" };
        return Ok(Condition {
            value: ProjectValue::Literal {
                ty: insert_type(&mut program.table.type_table, boolean(false)),
                value: LiteralValue::Boolean { value: true },
            },
            sql: QueryText {
                pretty: sql.into(),
                diagnostic: sql.into(),
            },
            warnings: vec![],
            filters: vec![],
            has_residual: false,
        });
    };
    let mut terms = Vec::new();
    let mut filters: Vec<JoinFilter> = Vec::new();
    let text = render_conjunction(expr, 0, &mut |term| {
        if let Some((term, sql)) = equality(program, term, fields, tokens)? {
            terms.push(term);
            return Ok(sql);
        }
        let filter = JoinFilter::bind(program, term, inputs, fields, Clause::On(kind), tokens)?;
        let (pretty, diagnostic) = filter.predicate.render();
        let sql = QueryText {
            pretty: pretty.into(),
            diagnostic: diagnostic.into(),
        };
        if filter.in_join_condition() {
            if let Predicate::Expression { value, .. } = filter.predicate {
                let ProjectValue::Call {
                    position: ObjectPosition::Present { position, .. },
                    ..
                } = &value
                else {
                    return Err(unsupported(
                        "join residual requires a positioned Boolean call",
                    ));
                };
                terms.push(Term {
                    position: position.clone(),
                    value,
                    columns: None,
                    warning: None,
                });
            }
        } else if filter.filters_input() {
            if let Some(index) = filters.iter().position(|prior| prior.side == filter.side) {
                let prior = filters.remove(index);
                filters.insert(index, prior.combine_bounds(filter)?);
            } else {
                filters.push(filter);
            }
        }
        Ok(sql)
    })?;
    let mut columns = HashSet::new();
    if terms
        .iter()
        .filter_map(|term| term.columns)
        .flatten()
        .any(|column| !columns.insert(column))
    {
        return Err(unsupported(
            "repeated join key requires predicate simplification",
        ));
    }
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
        matches!(value,
        ProjectValue::Call{key:"SqlStdOperatorTable.IS_NOT_NULL",arguments,..} if
            matches!(arguments.as_slice(), [TableOperand::Column(c)] if required_keys.contains(&(c.field+offset))))
    };
    terms.retain(|term| !redundant_null_test(&term.value, 0));
    filters.retain(|filter| !matches!(&filter.predicate, Predicate::Expression {value,..} if redundant_null_test(value,if filter.side==0 {0} else {inputs[0].columns.len() as u32})));
    let has_residual = terms.iter().any(|term| term.columns.is_none());
    intersect_bounds(&mut terms)?;
    let warnings = terms
        .iter_mut()
        .filter_map(|term| term.warning.take())
        .collect();
    let value = if terms.is_empty() {
        ProjectValue::Literal {
            ty: insert_type(&mut program.table.type_table, boolean(false)),
            value: LiteralValue::Boolean { value: true },
        }
    } else if terms.len() == 1 {
        terms.pop().expect("single join condition").value
    } else {
        let types = &mut program.table.type_table;
        let nullable = terms
            .iter()
            .any(|term| types.types[term.value.ty().0 as usize].nullable);
        let mut range = terms[0].position.clone();
        for term in &terms[1..] {
            range.cover(&term.position);
        }
        ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.AND",
            ty: insert_type(types, boolean(nullable)),
            position: ObjectPosition::Present {
                position: range,
                internal: None,
            },
            arguments: terms.into_iter().map(|term| term.value.into()).collect(),
        }
    };
    Ok(Condition {
        value,
        sql: QueryText {
            pretty: format!(" ON {}", text.pretty),
            diagnostic: format!(" ON {}", text.diagnostic),
        },
        warnings,
        filters,
        has_residual,
    })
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
        let ProjectValue::Call {
            position: ObjectPosition::Present { position, .. },
            ..
        } = &value
        else {
            return Err(unsupported("expected a positioned range predicate"));
        };
        let mut span = position.clone();
        // Deduplication retains the source range of the enclosing AND.
        if range::duplicates(&terms[first].value, &terms[second].value) {
            span.cover(&terms[second].position);
        }
        terms[first].position = span;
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

fn render_conjunction(
    expr: &Expr,
    depth: usize,
    leaf: &mut impl FnMut(&Expr) -> Result<QueryText, Failure>,
) -> Result<QueryText, Failure> {
    if depth >= ValidationLimits::default().depth {
        return Err(unsupported("join predicate exceeds expression depth limit"));
    }
    let is_and = |expr: &Expr| {
        matches!(
            without_parentheses(expr).0,
            Expr::BinaryOp {
                op: BinaryOperator::And,
                ..
            }
        )
    };
    if let Expr::BinaryOp {
        left,
        op: BinaryOperator::And,
        right,
    } = without_parentheses(expr).0
    {
        let lhs = render_conjunction(left, depth + 1, leaf)?;
        let parens = is_and(right);
        let rhs = render_conjunction(right, depth + 1, leaf)?;
        return Ok(QueryText {
            pretty: if parens {
                format!("{} AND ({})", lhs.pretty, rhs.pretty)
            } else {
                format!("{} AND {}", lhs.pretty, rhs.pretty)
            },
            diagnostic: format!("({} AND {})", lhs.diagnostic, rhs.diagnostic),
        });
    }
    leaf(expr)
}

fn equality(
    program: &mut Program,
    expr: &Expr,
    fields: &[Field<'_>],
    tokens: &DeclarationTokens<'_>,
) -> Result<Option<(Term, QueryText)>, Failure> {
    let types = &mut program.table.type_table;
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
        return Ok(None);
    }
    let lhs = resolve(fields, left, tokens)?;
    let rhs = resolve(fields, right, tokens)?;
    let a = &types.types[lhs.column.ty.0 as usize];
    let b = &types.types[rhs.column.ty.0 as usize];
    if lhs.qualifier == rhs.qualifier {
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
        let message = "ROW values cannot be compared using '='; consider using 'IS NOT DISTINCT FROM' (or its shorthand '<=>') instead.\nSee https://docs.feldera.com/sql/comparisons#comparing-row-values";
        let mut failure = tokens.located_error(position, "Unsupported comparison", message.into());
        failure.related_diagnostics.push(
            crate::CompilerDiagnostic::at(
                Default::default(),
                &[],
                false,
                "Compilation error",
                "Stopping compilation due to errors",
            )
            .map_err(unsupported)?,
        );
        return Err(failure);
    }
    let warning = crate::program::equality::key(types, lhs.column.ty, spelling, tokens, || {
        Ok(position.clone())
    })?;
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
                position: ObjectPosition::Present {
                    position: position.clone(),
                    internal,
                },
            },
            position,
            warning,
        },
        QueryText {
            pretty: format!("{l} {spelling} {r}"),
            diagnostic: format!("({ld} {spelling} {rd})"),
        },
    )))
}
