//! Bind a chain of nonrecursive common table expressions. Each reference has
//! its own SQL qualifier while retaining the producer of the named query.
use super::{
    BoundQuery, DeclarationTokens, Failure, Program, QueryContext, QueryText, identifier,
    projection_input, subquery, unsupported,
};
use crate::{SetExpr, program::bind_query, query_body};
use sqlparser_064::ast::With;
use std::collections::HashSet;

pub(in crate::program) fn bind(
    program: &mut Program,
    with: &With,
    body: &SetExpr,
    tokens: &DeclarationTokens<'_>,
    names: &mut QueryContext,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    let Some((first, rest)) = with.cte_tables.split_first() else {
        return Err(unsupported("empty WITH clause"));
    };
    if with.recursive {
        return Err(unsupported("recursive common table expression"));
    }
    let mut query = bind_query(program, &first.query, tokens, names, depth)?;
    let mut declarations = QueryText {
        pretty: String::from("WITH "),
        diagnostic: String::from("WITH "),
    };
    let mut declared = HashSet::new();
    for (cte, next) in with.cte_tables.iter().zip(
        rest.iter()
            .map(|cte| query_body(&cte.query))
            .chain(std::iter::once(Ok(body))),
    ) {
        let (name, spelling) = identifier(&cte.alias.name);
        if cte.alias.name.quote_style.is_some() || !declared.insert(name.name.clone()) {
            return Err(unsupported("expected distinct unquoted common table names"));
        }
        let column_list = subquery::column_aliases(&cte.alias.columns, &mut query)?;
        if cte.from.is_some()
            || cte.materialized.is_some()
            || cte.cycle.is_some()
            || cte.alias.at.is_some()
        {
            return Err(unsupported("unsupported common table modifiers"));
        }
        if declared.len() > 1 {
            declarations.pretty.push_str(", ");
            declarations.diagnostic.push_str(", ");
        }
        declarations.pretty.push_str(&format!(
            "{}{} AS ({})",
            spelling.spelling(true),
            column_list.pretty,
            query.text.pretty
        ));
        declarations.diagnostic.push_str(&format!(
            "{}{} AS ({})",
            spelling.spelling(false),
            column_list.diagnostic,
            query.text.diagnostic
        ));
        let SetExpr::Select(select) = next? else {
            return Err(unsupported("expected SELECT from a common table"));
        };
        let input = projection_input(select, false)?
            .filter(|input| input.name == name.name)
            .ok_or_else(|| unsupported("expected a reference to the preceding common table"))?;
        let from = QueryText {
            pretty: format!(
                "{} AS `{}`",
                spelling.spelling(true),
                input.qualifier.replace('`', "``")
            ),
            diagnostic: format!("{} AS {}", spelling.spelling(false), input.qualifier),
        };
        subquery::project(
            program,
            select,
            tokens,
            &input.qualifier,
            from,
            &mut query,
            names,
        )?;
    }
    query.kind = "WITH";
    query.text.pretty = format!("{} {}", declarations.pretty, query.text.pretty);
    query.text.diagnostic = format!("{} {}", declarations.diagnostic, query.text.diagnostic);
    Ok(query)
}
