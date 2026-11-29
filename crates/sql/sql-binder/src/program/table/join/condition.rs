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
        table::filter::boolean,
    },
};
use feldera_sql_rel_model::relation_properties::JoinKind;
use feldera_sql_rel_model::{
    TypeId, ValidationLimits, diagnostics::FrontendWarning, expression_objects::ObjectPosition,
    literals::LiteralValue, program::Program, relation_metadata::Coordinates, types::TypeKind,
};
use sqlparser_064::ast::BinaryOperator;
use std::collections::HashSet;

pub(super) struct Condition {
    pub(super) value: ProjectValue,
    pub(super) sql: QueryText,
    pub(super) warnings: Vec<FrontendWarning>,
    pub(super) filters: Vec<JoinFilter>,
}

struct Term {
    columns: [ProjectInput; 2],
    key: &'static str,
    ty: TypeId,
    position: Coordinates,
    internal: Option<bool>,
    warning: Option<FrontendWarning>,
}

impl Term {
    fn into_call(self) -> ProjectValue {
        ProjectValue::Call {
            registry: CALCITE,
            key: self.key,
            arguments: self.columns.into_iter().map(TableOperand::Column).collect(),
            ty: self.ty,
            position: ObjectPosition::Present {
                position: self.position,
                internal: self.internal,
            },
        }
    }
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
        if matches!(
            filter.predicate,
            crate::program::table::filter::Predicate::Expression { .. }
        ) {
            if filters.iter().any(|prior| prior.side == filter.side) {
                return Err(unsupported(
                    "multiple join predicates on one input require a combined filter",
                ));
            }
            filters.push(filter);
        }
        Ok(sql)
    })?;
    let mut columns = HashSet::new();
    if terms
        .iter()
        .flat_map(|term| term.columns.map(|column| column.field))
        .any(|column| !columns.insert(column))
    {
        return Err(unsupported(
            "repeated join key requires predicate simplification",
        ));
    }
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
        terms.pop().expect("single equality").into_call()
    } else {
        let types = &mut program.table.type_table;
        let nullable = terms
            .iter()
            .any(|term| types.types[term.ty.0 as usize].nullable);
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
            arguments: terms
                .into_iter()
                .map(|term| term.into_call().into())
                .collect(),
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
    })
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
            columns,
            ty,
            position,
            internal,
            warning,
            key: if null_safe {
                "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM"
            } else {
                "SqlStdOperatorTable.EQUALS"
            },
        },
        QueryText {
            pretty: format!("{l} {spelling} {r}"),
            diagnostic: format!("({ld} {spelling} {rd})"),
        },
    )))
}
