//! Bind a SELECT against the visible columns of an inline relation. Calcite
//! eliminates identity projections while retaining query-local aliases.
use super::{
    BoundQuery, DeclarationTokens, Failure, Program, QueryNames, QueryText, TableColumn,
    bind_projection, identifier, identity_projection, render_projection, unsupported,
};
use crate::{Select, SetExpr, check_select_clauses, program::bind_query};
use feldera_sql_rel_model::{relation_metadata::Hint, relation_properties::Properties};
use sqlparser_064::ast::{Distinct, TableAliasColumnDef, TableFactor, TableWithJoins};
use std::collections::HashSet;

pub(in crate::program) fn has_query_input(select: &Select) -> bool {
    matches!(select.from.as_slice(), [TableWithJoins { relation: TableFactor::Derived { subquery, .. }, .. }]
        if subquery.with.is_some() || !matches!(subquery.body.as_ref(), SetExpr::Values(_)))
}

pub(in crate::program) fn bind_derived(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens<'_>,
    names: &mut QueryNames,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    let [
        TableWithJoins {
            relation:
                TableFactor::Derived {
                    lateral: false,
                    subquery,
                    alias,
                    sample: None,
                },
            joins,
        },
    ] = select.from.as_slice()
    else {
        return Err(unsupported("expected a derived query"));
    };
    if !joins.is_empty() || alias.as_ref().is_some_and(|a| a.at.is_some()) {
        return Err(unsupported(
            "unsupported derived query join or positional alias",
        ));
    }
    let (qualifier, spelling) = names.derived_alias(alias.as_ref());
    let mut query = bind_query(program, subquery, tokens, names, depth)?;
    let columns = column_aliases(
        alias.as_ref().map_or(&[], |a| a.columns.as_slice()),
        &mut query,
    )?;
    let from = QueryText {
        pretty: format!(
            "({}) AS {}{}",
            query.text.pretty,
            spelling.spelling(true),
            columns.pretty
        ),
        diagnostic: format!(
            "({}) AS {}{}",
            query.text.diagnostic,
            spelling.spelling(false),
            columns.diagnostic
        ),
    };
    project(program, select, tokens, &qualifier.name, from, &mut query)?;
    query.kind = "SELECT";
    Ok(query)
}

pub(super) fn column_aliases(
    aliases: &[TableAliasColumnDef],
    query: &mut BoundQuery,
) -> Result<QueryText, Failure> {
    let mut names = HashSet::new();
    if aliases.is_empty() {
        if !query
            .fields
            .iter()
            .all(|(name, _)| names.insert(name.name.clone()))
        {
            return Err(unsupported("duplicate subquery column name"));
        }
        return Ok(QueryText {
            pretty: String::new(),
            diagnostic: String::new(),
        });
    }
    if aliases.len() != query.fields.len() {
        return Err(unsupported(
            "subquery column list differs from its query width",
        ));
    }
    let mut spellings = Vec::with_capacity(aliases.len());
    for (alias, (field, _)) in aliases.iter().zip(&mut query.fields) {
        let (name, spelling) = identifier(&alias.name);
        if alias.data_type.is_some() || name.quoted || !names.insert(name.name.clone()) {
            return Err(unsupported(
                "expected distinct unquoted subquery column aliases",
            ));
        }
        *field = name;
        spellings.push(spelling);
    }
    let render = |quoted| {
        format!(
            " ({})",
            spellings
                .iter()
                .map(|s| s.spelling(quoted))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    Ok(QueryText {
        pretty: render(true),
        diagnostic: render(false),
    })
}

pub(super) fn project(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens<'_>,
    qualifier: &str,
    from: QueryText,
    query: &mut BoundQuery,
) -> Result<(), Failure> {
    check_select_clauses(select, false)?;
    if matches!(select.distinct, Some(Distinct::Distinct)) {
        return Err(unsupported("DISTINCT over a subquery requires grouping"));
    }
    let columns = query
        .fields
        .iter()
        .map(|(name, ty)| TableColumn {
            name: name.clone(),
            ty: *ty,
        })
        .collect::<Vec<_>>();
    let fields = bind_projection(program, &select.projection, &columns, qualifier, tokens)?;
    let identity = identity_projection(columns.len(), &fields);
    if !identity
        && !matches!(
            program.properties.relations[query.relation as usize].fields,
            Properties::Scan { .. } | Properties::Filter { .. }
        )
    {
        return Err(unsupported(
            "subquery projection requires merging with the inner relation",
        ));
    }
    let keyword = crate::program::select_keyword(select);
    query.text = QueryText {
        pretty: format!(
            "{keyword} {}\nFROM {}",
            render_projection(&fields, true),
            from.pretty
        ),
        diagnostic: format!(
            "{keyword} {}\nFROM {}",
            render_projection(&fields, false),
            from.diagnostic
        ),
    };
    query.fields = fields
        .iter()
        .map(|f| (f.name.clone(), f.value.ty()))
        .collect();
    if !identity {
        query.rewritten_project = false;
        let input_row = program.producers.relations[query.relation as usize].row;
        let row = crate::program::projected_row(program, &query.fields);
        query.relation = crate::program::graph::append_project_on(
            program,
            query.relation,
            input_row,
            row,
            fields.iter().map(|f| &f.value),
        );
    }
    let relation = query.relation as usize;
    let props = &program.properties.relations[relation].fields;
    if !query.rewritten_project
        && matches!(
            props,
            Properties::Project { .. } | Properties::Aggregate { .. } | Properties::Set { .. }
        )
    {
        let hint = Hint {
            name: "alias".into(),
            position: tokens.relation_position(&select.from[0].relation)?,
            inherit_path: Vec::new(),
            list: vec![qualifier.to_owned()],
            options: Vec::new(),
        };
        program.properties.relations[relation]
            .metadata
            .hints
            .push(hint);
    }
    if matches!(
        program.properties.relations[relation].fields,
        Properties::Project { .. } | Properties::Values { .. }
    ) {
        let row = crate::program::projected_row(program, &query.fields);
        program.producers.relations[relation].row = row;
    }
    Ok(())
}
