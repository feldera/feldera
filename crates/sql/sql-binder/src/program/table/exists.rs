//! Bind an EXISTS filter. Preserve outer-row multiplicities when its answer depends on table data.

mod correlation;
mod domain;
mod predicate;
pub(in crate::program) mod projected;
mod projection;
mod rows;
pub(super) use rows::ExistsJoin;
use rows::Scan;

use super::{
    ColumnReferences, QueryText, bind_projection,
    filter::{self, Predicate},
    render_select_items,
};
use crate::{
    Failure, Query, SetExpr, check_select_clauses,
    program::{equality, select_keyword, source::DeclarationTokens, values},
    query_body, unsupported,
};
use feldera_sql_rel_model::{diagnostics::FrontendWarning, program::Program};
use std::ops::ControlFlow;

pub(super) enum Selection {
    Scalar(Predicate),
    Join(ExistsJoin, QueryText),
}

impl Selection {
    pub(super) fn scalar(&self) -> Option<&Predicate> {
        match self {
            Self::Scalar(predicate) => Some(predicate),
            Self::Join(..) => None,
        }
    }

    pub(super) fn render(&self) -> (&str, &str) {
        match self {
            Self::Scalar(predicate) => predicate.render(),
            Self::Join(_, sql) => (&sql.pretty, &sql.diagnostic),
        }
    }
}

enum Cardinality {
    Known { nonempty: bool },
    Scan(Box<Scan>),
}

pub(super) fn bind(
    program: &mut Program,
    query: &Query,
    negated: bool,
    parens: usize,
    outer: ColumnReferences<'_>,
    tokens: &DeclarationTokens<'_>,
    warnings: &mut Vec<FrontendWarning>,
) -> Result<Selection, Failure> {
    let (rows, text) = match query_body(query)? {
        SetExpr::Values(constructor) => {
            let rows = values::parse_rows(constructor)?;
            let cells = rows
                .iter()
                .map(|row| row.iter().collect())
                .collect::<Vec<_>>();
            // Validate width and common types even though the rows are discarded.
            values::column_types(program, &cells)?;
            (
                Cardinality::Known { nonempty: true },
                QueryText {
                    pretty: values::render(&rows, true, |cell| cell.text.render(true)),
                    diagnostic: values::render(&rows, false, |cell| cell.text.render(false)),
                },
            )
        }
        SetExpr::Select(select) if select.from.is_empty() => {
            check_select_clauses(select, false)?;
            // A wildcard requires a local FROM item. Named references can resolve
            // against the outer row, even when the subquery has no input of its own.
            for item in &select.projection {
                super::projection_item(item)?;
            }
            let fields = bind_projection(program, &select.projection, outer, tokens)?;
            let columns = fields
                .iter()
                .map(|f| (f.name.clone(), f.value.ty()))
                .collect::<Vec<_>>();
            warnings.extend(equality::distinct(
                &program.table.type_table,
                select,
                &columns,
                tokens,
            )?);
            warnings.extend(equality::comparisons(
                select,
                &program.table.type_table,
                tokens,
                |expr| outer.column_type(expr),
            )?);
            let (columns, qualifier) = outer.scope.table()?;
            let items =
                render_select_items(select, &fields, columns, qualifier, outer.written_only)?;
            let select = select_keyword(select);
            (
                Cardinality::Known { nonempty: true },
                QueryText {
                    pretty: format!("{select} {}", items.pretty),
                    diagnostic: format!("{select} {}", items.diagnostic),
                },
            )
        }
        SetExpr::Select(select) => table_cardinality(program, select, outer, tokens, warnings)?,
        _ => {
            return Err(unsupported(
                "EXISTS requires the subquery's relational cardinality",
            ));
        }
    };
    let exists = format!("(EXISTS ({}))", text.diagnostic);
    let sql = QueryText {
        pretty: format!(
            "{}EXISTS ({})",
            if negated { "NOT " } else { "" },
            text.pretty
        ),
        diagnostic: if negated {
            format!("(NOT {exists})")
        } else {
            exists
        },
    };
    match rows {
        Cardinality::Known { nonempty } => Ok(Selection::Scalar(Predicate::Constant {
            value: nonempty != negated,
            pretty: sql.pretty,
            diagnostic: sql.diagnostic,
        })),
        Cardinality::Scan(scan) => {
            let negation = if negated {
                use crate::Spanned;
                Some(tokens.not_exists_position(query.span(), parens)?)
            } else {
                None
            };
            Ok(Selection::Join(ExistsJoin { scan, negation }, sql))
        }
    }
}

/// A global aggregate emits one row even when its input filter rejects every row.
fn table_cardinality(
    program: &mut Program,
    select: &crate::Select,
    outer: ColumnReferences<'_>,
    tokens: &DeclarationTokens<'_>,
    warnings: &mut Vec<FrontendWarning>,
) -> Result<(Cardinality, QueryText), Failure> {
    check_select_clauses(select, true)?;
    let sqlparser_064::ast::GroupByExpr::Expressions(groups, _) = &select.group_by else {
        return Err(unsupported("EXISTS over grouping sets"));
    };
    if !groups.is_empty() {
        return Err(unsupported("EXISTS over grouped rows"));
    }
    let (input, schema, columns) = super::resolve_table(program, select)?;
    let local = ColumnReferences {
        written_only: outer.written_only,
        ..super::ColumnReferences::validated(&columns, &input.qualifier)
    };
    // DISTINCT retains its projected fields as grouping keys. Ordinary
    // projections are validated here and then discarded by EXISTS.
    let projected_outer = select.distinct.is_none().then_some(outer);
    let (aggregate, fields) =
        super::table_projection(program, select, groups, local, projected_outer, tokens)?;
    let correlated = select.selection.as_ref().is_some_and(|expr| {
        sqlparser_064::ast::visit_expressions(expr, |part| {
            if matches!(
                part,
                crate::Expr::Identifier(_) | crate::Expr::CompoundIdentifier(_)
            ) && super::ColumnRef::parse(part)
                .is_ok_and(|name| !local.owns(&name) && outer.owns(&name))
            {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .is_break()
    });
    let predicate = select
        .selection
        .as_ref()
        .map(|expr| {
            if correlated {
                bind_correlated_predicate(program, expr, local, outer, tokens)
            } else {
                filter::bind_columns(program, expr, local.spelling(), tokens, |e| local.bind(e))
            }
        })
        .transpose()?;
    let output = fields
        .iter()
        .map(|f| (f.name.clone(), f.value.ty()))
        .collect::<Vec<_>>();
    warnings.extend(equality::distinct(
        &program.table.type_table,
        select,
        &output,
        tokens,
    )?);
    let text = super::render_table_query(
        select,
        &input,
        local,
        &fields,
        predicate.as_ref().map(Predicate::render),
    )?;
    if let Some(aggregate) = &aggregate {
        warnings.extend_from_slice(&aggregate.warnings);
    }
    warnings.extend(equality::comparisons(
        select,
        &program.table.type_table,
        tokens,
        |expr| local.column_type(expr).or_else(|| outer.column_type(expr)),
    )?);
    let rows = if aggregate.is_some() {
        Cardinality::Known { nonempty: true }
    } else if matches!(predicate, Some(Predicate::Constant { value: false, .. }))
        || predicate
            .as_ref()
            .is_some_and(|p| rejects_all_rows(program, p))
    {
        Cardinality::Known { nonempty: false }
    } else {
        let correlation = if correlated {
            if select.distinct.is_some() {
                return Err(unsupported("correlated EXISTS over a DISTINCT subquery"));
            }
            Some(correlation::Correlation::bind(
                predicate.as_ref(),
                &columns,
            )?)
        } else {
            None
        };
        Cardinality::Scan(Box::new(Scan {
            correlation,
            hint: super::scan_hint(
                &program.catalog.schemas[schema as usize].name.name,
                &select.from[0].relation,
                tokens,
            )?,
            table: input.name,
            schema,
            row: super::insert_row_fields(
                program,
                columns.iter().map(|c| (c.name.name.as_str(), c.ty)),
            ),
            distinct_keys: if matches!(
                select.distinct,
                Some(sqlparser_064::ast::Distinct::Distinct)
            ) {
                Some(rows::DistinctKeys::bind(
                    program,
                    &fields,
                    columns.len(),
                    predicate.as_ref(),
                ))
            } else {
                None
            },
            filter: match predicate {
                Some(Predicate::Expression { value, .. }) => Some(value),
                _ => None,
            },
        }))
    };
    Ok((rows, text))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Use {
    Exists,
    NotExists,
    Projection,
}

fn bind_correlated_predicate(
    program: &mut Program,
    expr: &crate::Expr,
    local: ColumnReferences<'_>,
    outer: ColumnReferences<'_>,
    tokens: &DeclarationTokens<'_>,
) -> Result<Predicate, Failure> {
    let checkpoint = crate::program::graph::BindingCheckpoint::new(program);
    let predicate =
        filter::bind_before_reduction(program, expr, local.spelling(), tokens, |expr| {
            let reference = super::ColumnRef::parse(expr)?;
            if local.owns(&reference) {
                return local.bind(expr);
            }
            let (mut input, pretty, diagnostic) = outer.bind(expr)?;
            input.field += local.scope.len() as u32;
            Ok((input, pretty, diagnostic))
        });
    match predicate {
        Err(e) if e.category == "outside_scope" => checkpoint.discard(program),
        result => return result,
    }
    let width = local.scope.len();
    let fields = (0..width)
        .map(|i| local.scope.field(i))
        .chain((0..outer.scope.len()).map(|i| super::scope::Field {
            index: width + i,
            ..outer.scope.field(i)
        }))
        .collect::<Vec<_>>();
    let scope =
        ColumnReferences::from_scope(super::scope::Scope::Correlated(&fields, width, tokens));
    filter::bind_in_scope(program, expr, scope, tokens)
}

fn rejects_all_rows(program: &Program, predicate: &Predicate) -> bool {
    // Metadata can prove an empty relation even when low optimization levels
    // preserve the unsimplified filter expression.
    predicate.is_false_literal()
        || matches!(predicate,
            Predicate::Expression {
                value: super::ProjectValue::Call { key: "SqlStdOperatorTable.IS_NULL", arguments, .. }, ..
            } if matches!(arguments.as_slice(), [arg] if !program.table.type_table.types[arg.ty().0 as usize].nullable)
        )
}
