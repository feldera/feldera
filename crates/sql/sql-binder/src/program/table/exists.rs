//! Eliminate an EXISTS predicate when validation proves whether its input has any rows.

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

pub(super) fn bind(
    program: &mut Program,
    query: &Query,
    negated: bool,
    outer: ColumnReferences<'_>,
    tokens: &DeclarationTokens<'_>,
    warnings: &mut Vec<FrontendWarning>,
) -> Result<Predicate, Failure> {
    let (nonempty, text) = match query_body(query)? {
        SetExpr::Values(constructor) => {
            let rows = values::parse_rows(constructor)?;
            let cells = rows
                .iter()
                .map(|row| row.iter().collect())
                .collect::<Vec<_>>();
            // Validate width and common types even though the rows are discarded.
            values::column_types(program, &cells)?;
            (
                true,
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
            let items = render_select_items(
                select,
                &fields,
                outer.columns,
                outer.qualifier,
                outer.written_only,
            )?;
            let select = select_keyword(select);
            (
                true,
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
    Ok(Predicate::Constant {
        value: nonempty != negated,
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
    })
}

/// A global aggregate emits one row even when its input filter rejects every row.
fn table_cardinality(
    program: &mut Program,
    select: &crate::Select,
    outer: ColumnReferences<'_>,
    tokens: &DeclarationTokens<'_>,
    warnings: &mut Vec<FrontendWarning>,
) -> Result<(bool, QueryText), Failure> {
    check_select_clauses(select, true)?;
    let sqlparser_064::ast::GroupByExpr::Expressions(groups, _) = &select.group_by else {
        return Err(unsupported("EXISTS over grouping sets"));
    };
    if !groups.is_empty() {
        return Err(unsupported("EXISTS over grouped rows"));
    }
    let (input, _, columns) = super::resolve_table(program, select)?;
    let local = ColumnReferences {
        columns: &columns,
        qualifier: &input.qualifier,
        written_only: outer.written_only,
    };
    let (aggregate, fields) = super::table_projection(program, select, groups, local, tokens)?;
    let predicate = select
        .selection
        .as_ref()
        .map(|expr| {
            filter::bind_columns(program, expr, local.spelling(), tokens, |expr| {
                match local.bind(expr) {
                    Ok(field) => return Ok(field),
                    Err(error)
                        if super::ColumnRef::parse(expr)?
                            .qualifier
                            .is_some_and(|name| {
                                super::declarations::resolved_name(name) == local.qualifier
                            }) =>
                    {
                        return Err(error);
                    }
                    Err(_) => {}
                }
                let (mut input, pretty, diagnostic) = outer.bind(expr)?;
                input.field += local.columns.len() as u32;
                Ok((input, pretty, diagnostic))
            })
        })
        .transpose()?;
    let nonempty = if let Some(aggregate) = aggregate {
        warnings.extend(aggregate.warnings);
        true
    } else if matches!(predicate, Some(Predicate::Constant { value: false, .. }))
        || predicate.as_ref().is_some_and(Predicate::is_false_literal)
    {
        false
    } else {
        return Err(unsupported("EXISTS depends on the input rows"));
    };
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
    Ok((
        nonempty,
        super::render_table_query(select, &input, local, &fields, predicate.as_ref())?,
    ))
}
