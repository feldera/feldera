//! Bind a SELECT against the visible columns of an inline relation. Calcite
//! eliminates identity projections while retaining query-local aliases.
mod hints;
mod merge;
pub(in crate::program) use hints::ProjectionHistory;
pub(super) use merge::merge_projection;
pub(super) mod values;

use super::{
    BoundQuery, DeclarationTokens, Failure, Program, QueryContext, QueryText, TableColumn,
    bind_projection, identifier, identity_projection, render_select_items, unsupported,
};
use crate::{Select, SetExpr, check_select_clauses, program::bind_query};
use feldera_sql_rel_model::{relation_metadata::Hint, relation_properties::Properties};
pub(super) use hints::apply_derived_hint;
use sqlparser_064::ast::{Distinct, TableAliasColumnDef, TableFactor, TableWithJoins};
use std::collections::HashSet;

pub(in crate::program) fn has_query_input(select: &Select) -> bool {
    matches!(select.from.as_slice(), [TableWithJoins { relation: TableFactor::Derived { subquery, .. }, joins }]
        if joins.is_empty() && (subquery.with.is_some() || !matches!(subquery.body.as_ref(), SetExpr::Values(_))))
}

pub(in crate::program) fn bind_derived(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens<'_>,
    names: &mut QueryContext,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    let [TableWithJoins { relation, joins }] = select.from.as_slice() else {
        return Err(unsupported("expected a derived query"));
    };
    if !joins.is_empty() {
        return Err(unsupported("expected a single derived query"));
    }
    if super::aggregate::expressions::needed(select) {
        return super::aggregate::expressions::bind(program, select, tokens, names, depth);
    }
    let (qualifier, from, mut query) = bind_input(program, relation, tokens, names, depth)?;
    project(program, select, tokens, &qualifier, from, &mut query, names)?;
    query.kind = "SELECT";
    Ok(query)
}

pub(super) fn bind_input(
    program: &mut Program,
    factor: &TableFactor,
    tokens: &DeclarationTokens<'_>,
    names: &mut QueryContext,
    depth: usize,
) -> Result<(String, QueryText, BoundQuery), Failure> {
    let TableFactor::Derived {
        lateral: false,
        subquery,
        alias,
        sample: None,
    } = factor
    else {
        return Err(unsupported("expected an inline, non-lateral query"));
    };
    if alias.as_ref().is_some_and(|a| a.at.is_some()) {
        return Err(unsupported("positional alias over a derived query"));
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
    Ok((qualifier.name, from, query))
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
    context: &mut QueryContext,
) -> Result<(), Failure> {
    check_select_clauses(select, true)?;
    let sqlparser_064::ast::GroupByExpr::Expressions(groups, _) = &select.group_by else {
        return Err(unsupported("expected ordinary grouping expressions"));
    };
    let columns = query
        .fields
        .iter()
        .map(|(name, ty)| TableColumn {
            name: name.clone(),
            ty: *ty,
        })
        .collect::<Vec<_>>();
    if let Some(window) = super::window::RowNumber::find(select)? {
        let root = query.relation;
        query.projection_history.attach(program, root);
        apply_derived_hint(
            program,
            root,
            Hint {
                name: "alias".into(),
                position: tokens.relation_position(&select.from[0].relation)?,
                inherit_path: vec![],
                list: vec![qualifier.into()],
                options: vec![],
            },
            selects_filtered_join(&select.from[0].relation),
        );
        let input = super::window::Input::Derived {
            relation: root,
            qualifier,
            from,
            history: &mut query.projection_history,
        };
        let mut ranked = window.bind(program, select, tokens, input, &columns, context)?;
        ranked.warnings.append(&mut query.warnings);
        *query = ranked;
        return Ok(());
    }
    let mut aggregate = super::aggregate::BoundAggregate::bind(
        program,
        select,
        groups,
        super::scope::Scope::Table(&columns, qualifier),
        tokens,
    )?;
    let copied_select = crate::program::literal::has_supplementary_string(select);
    let mut fields = match &mut aggregate {
        Some(aggregate) => std::mem::take(&mut aggregate.projection),
        None => bind_projection(
            program,
            &select.projection,
            super::ColumnReferences {
                written_only: copied_select,
                ..super::ColumnReferences::validated(&columns, qualifier)
            },
            tokens,
        )?,
    };
    let mut grouping = if aggregate.is_none() && !groups.is_empty() {
        Some(super::grouping::Grouping::bind(
            program, select, &fields, &columns, qualifier, tokens,
        )?)
    } else {
        None
    };
    let distinct = aggregate.is_none()
        && grouping.is_none()
        && matches!(select.distinct, Some(Distinct::Distinct));
    let scope = super::ColumnReferences::validated(&columns, qualifier);
    let mut outer_warnings =
        crate::program::equality::comparisons(select, &program.table.type_table, tokens, |expr| {
            scope.column_type(expr)
        })?;
    outer_warnings.append(&mut query.warnings);
    query.warnings = outer_warnings;
    let keyword = crate::program::select_keyword(select);
    let projection = render_select_items(select, &fields, &columns, qualifier, copied_select)?;
    query.text = QueryText {
        pretty: format!("{keyword} {}\nFROM {}", projection.pretty, from.pretty),
        diagnostic: format!(
            "{keyword} {}\nFROM {}",
            projection.diagnostic, from.diagnostic
        ),
    };
    query.fields = fields
        .iter()
        .map(|f| (f.name.clone(), f.value.ty()))
        .collect();
    if distinct {
        query.warnings.extend(crate::program::equality::distinct(
            &program.table.type_table,
            select,
            &query.fields,
            tokens,
        )?);
    }
    let hint = || -> Result<Hint, Failure> {
        Ok(Hint {
            name: "alias".into(),
            position: tokens.relation_position(&select.from[0].relation)?,
            inherit_path: Vec::new(),
            list: vec![qualifier.to_owned()],
            options: Vec::new(),
        })
    };
    let filtered_join = selects_filtered_join(&select.from[0].relation);
    if let Some(expr) = &select.selection {
        let predicate = super::filter::bind_in_scope(program, expr, scope, tokens)?;
        let (pretty, diagnostic) = predicate.render();
        query.text.pretty.push_str(&format!("\nWHERE {pretty}"));
        query
            .text
            .diagnostic
            .push_str(&format!("\nWHERE {diagnostic}"));
        let original = query.relation;
        query.projection_history.attach(program, original);
        apply_derived_hint(program, original, hint()?, filtered_join);
        let original_row = program.producers.relations[original as usize].row;
        if aggregate.is_none()
            && grouping.is_none()
            && program.context.options.language.optimization_level >= 2
        {
            super::constants::reduce_after_filter(
                &mut program.table.type_table,
                &mut fields,
                Some(&predicate),
            );
        }
        let (value, _, _) = predicate.into_scalar(&mut program.table.type_table);
        let filtered = if program.context.options.language.optimization_level >= 2
            && aggregate.is_none()
            && grouping.is_none()
            && let Some(project) = crate::program::graph::filter_projected_boolean(
                program,
                original,
                &value,
                fields.iter().map(|field| &field.value),
            ) {
            context.discarded_inputs.insert(original);
            project
        } else {
            crate::program::graph::append_filter_on(program, original, original_row, &value)
        };
        let row = crate::program::projected_row(program, &query.fields);
        query.relation = if let Some(mut aggregate) = aggregate {
            let input =
                super::aggregate::AggregateInput::relation(program, filtered, columns.len());
            aggregate.render_grouping(&mut query.text);
            let root = aggregate.append(program, input, row, &fields, None)?.0;
            query.warnings.append(&mut aggregate.warnings);
            root
        } else if let Some(grouping) = &mut grouping {
            grouping.render(&mut query.text);
            query.warnings.append(&mut grouping.warnings);
            grouping.over_derived(
                program,
                filtered,
                columns.len(),
                row,
                context,
                &mut query.projection_history,
            )?
        } else if identity_projection(columns.len(), &fields) {
            filtered
        } else {
            crate::program::graph::append_project_on(
                program,
                filtered,
                original_row,
                row,
                fields.iter().map(|f| &f.value),
            )
        };
        if distinct {
            distinct_rows(program, query);
        }
        query.projection_history = Default::default();
        return Ok(());
    }

    if let Some(mut grouping) = grouping {
        let root = query.relation;
        query.projection_history.attach(program, root);
        apply_derived_hint(program, root, hint()?, filtered_join);
        grouping.render(&mut query.text);
        query.warnings.append(&mut grouping.warnings);
        let row = crate::program::projected_row(program, &query.fields);
        query.relation = grouping.over_derived(
            program,
            root,
            columns.len(),
            row,
            context,
            &mut query.projection_history,
        )?;
        query.projection_history = Default::default();
        return Ok(());
    }

    if let Some(mut aggregate) = aggregate {
        if !matches!(
            program.properties.relations[query.relation as usize].fields,
            Properties::Project { .. }
                | Properties::Aggregate { .. }
                | Properties::Scan { .. }
                | Properties::Filter { .. }
                | Properties::Join { .. }
                | Properties::Set { .. }
                | Properties::Values { .. }
        ) {
            return Err(unsupported(
                "aggregate simplification over this derived relation",
            ));
        }
        let original = query.relation;
        let original_props = &program.properties.relations[original as usize];
        let values = matches!(original_props.fields, Properties::Values { .. });
        let hinted_values = values && !original_props.metadata.hints.is_empty();
        let input_projection = matches!(original_props.fields, Properties::Project { .. });
        let input = aggregate.prepare_derived_input(
            program,
            original,
            columns.len(),
            context,
            &mut query.projection_history,
        )?;
        let relation = input.id(program);
        let original_survives = !input_projection || relation == original;
        let values_keep_hint = values && aggregate.counts_required_column();
        let hint_root = if values {
            if relation == original {
                values_keep_hint.then_some(original)
            } else if hinted_values {
                Some(relation)
            } else {
                Some(original)
            }
        } else if input_projection && !original_survives {
            None
        } else if matches!(
            program.properties.relations[original as usize].fields,
            Properties::Scan { .. } | Properties::Filter { .. }
        ) {
            Some(relation)
        } else {
            Some(original)
        };
        if let Some(root) = hint_root {
            let hints = &mut query.projection_history;
            if matches!(
                program.properties.relations[root as usize].fields,
                Properties::Project { .. }
            ) {
                hints.push(hint()?, filtered_join);
                hints.attach(program, root);
            } else {
                let hint = hints
                    .values_source
                    .take()
                    .filter(|_| values_keep_hint)
                    .map_or_else(hint, Ok)?;
                apply_derived_hint(program, root, hint, filtered_join);
            }
        }
        let row = crate::program::projected_row(program, &query.fields);
        query.relation = aggregate.append(program, input, row, &fields, None)?.0;
        aggregate.render_grouping(&mut query.text);
        query.warnings.extend(aggregate.warnings);
        query.projection_history = Default::default();
        return Ok(());
    }
    let inner = query.relation as usize;
    let row = crate::program::projected_row(program, &query.fields);
    let optimize = program.context.options.language.optimization_level >= 2;
    let input = &program.properties.relations[inner].fields;
    let values = matches!(input, Properties::Values { .. });
    let merged = matches!(input, Properties::Project { .. });
    let hint_on_relation = matches!(input, Properties::Aggregate { .. } | Properties::Set { .. });
    if !identity_projection(columns.len(), &fields) {
        if merged {
            query.relation = merge_projection(
                program,
                query.relation,
                row,
                &fields,
                context,
                &mut query.projection_history,
            )?;
        } else if values {
            query.relation =
                values::project_or_append(program, query.relation, row, &mut fields, context)?;
        } else {
            let input_row = program.producers.relations[inner].row;
            query.relation = crate::program::graph::append_project_on(
                program,
                query.relation,
                input_row,
                row,
                fields.iter().map(|f| &f.value),
            );
        }
    }
    let relation = query.relation as usize;
    let retained_values = values && relation != inner;
    if retained_values && let Some(source_hint) = query.projection_history.values_source.take() {
        apply_derived_hint(program, inner as u32, source_hint, false);
        if !fields.iter().any(|f| f.reduced) {
            query.projection_history.push(hint()?, filtered_join);
        }
    } else if hint_on_relation
        || retained_values
            && program.properties.relations[inner]
                .metadata
                .hints
                .is_empty()
    {
        apply_derived_hint(program, inner as u32, hint()?, filtered_join);
    } else if !values || retained_values {
        query.projection_history.push(hint()?, filtered_join);
    }
    if matches!(
        program.properties.relations[relation].fields,
        Properties::Project { .. }
    ) || values && optimize
    {
        program.producers.relations[relation].row = row;
    }
    if distinct {
        distinct_rows(program, query);
    }
    Ok(())
}

fn distinct_rows(program: &mut Program, query: &mut BoundQuery) {
    let input = query.relation;
    query.projection_history.attach(program, input);
    let input_row = program.producers.relations[input as usize].row;
    let row = crate::program::projected_row(program, &query.fields);
    query.relation = crate::program::graph::append_aggregate_on(
        program,
        input,
        row,
        input_row,
        (0..query.fields.len() as u32).collect(),
        vec![],
    );
    query.projection_history = Default::default();
}

pub(super) fn selects_filtered_join(input: &TableFactor) -> bool {
    let TableFactor::Derived { subquery, .. } = input else {
        return false;
    };
    let SetExpr::Select(select) = subquery.body.as_ref() else {
        return false;
    };
    select.selection.is_some()
        && (select.from.len() > 1 || select.from.iter().any(|f| !f.joins.is_empty()))
}
