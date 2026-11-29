//! Bind a SELECT against the visible columns of an inline relation. Calcite
//! eliminates identity projections while retaining query-local aliases.
mod hints;
pub(in crate::program) use hints::ProjectionHints;
pub(super) mod values;

use super::{
    BoundQuery, DeclarationTokens, Failure, Program, QueryContext, QueryText, TableColumn,
    bind_projection, identifier, identity_projection, render_projection, unsupported,
};
use crate::{Select, SetExpr, check_select_clauses, program::bind_query};
use feldera_sql_rel_model::{relation_metadata::Hint, relation_properties::Properties};
use hints::apply_derived_hint;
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
    names: &mut QueryContext,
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
    project(
        program,
        select,
        tokens,
        &qualifier.name,
        from,
        &mut query,
        names,
    )?;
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
    context: &mut QueryContext,
) -> Result<(), Failure> {
    check_select_clauses(select, true)?;
    if select.selection.is_some() {
        return Err(unsupported(
            "WHERE over a derived query requires filter placement",
        ));
    }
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
    let mut aggregate = super::aggregate::BoundAggregate::bind(
        program,
        select,
        groups,
        super::scope::Scope::Table(&columns, qualifier),
        tokens,
    )?;
    let fields = match &mut aggregate {
        Some(aggregate) => std::mem::take(&mut aggregate.projection),
        None if !groups.is_empty() || matches!(select.distinct, Some(Distinct::Distinct)) => {
            return Err(unsupported(
                "grouping a derived query without aggregate calls",
            ));
        }
        None => bind_projection(
            program,
            &select.projection,
            super::ColumnReferences::validated(&columns, qualifier),
            tokens,
        )?,
    };
    let identity = identity_projection(columns.len(), &fields);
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
    if let Some(mut aggregate) = aggregate {
        if !matches!(
            program.properties.relations[query.relation as usize].fields,
            Properties::Project { .. }
                | Properties::Aggregate { .. }
                | Properties::Scan { .. }
                | Properties::Filter { .. }
                | Properties::Join { .. }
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
        let input = aggregate.prepare_derived_input(program, original, columns.len(), context)?;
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
            let hints = &mut query.projection_hints;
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
        query.projection_hints = Default::default();
        return Ok(());
    }
    let inner = query.relation as usize;
    let row = crate::program::projected_row(program, &query.fields);
    let optimize = program.context.options.language.optimization_level >= 2;
    let input = &program.properties.relations[inner].fields;
    let values = matches!(input, Properties::Values { .. });
    let merged = matches!(input, Properties::Project { .. });
    let fold_values = values
        && (optimize
            || fields.iter().all(|p| {
                matches!(
                    p.value,
                    super::ProjectValue::Integer { .. }
                        | super::ProjectValue::Literal { .. }
                        | super::ProjectValue::Null(_)
                )
            }));
    let hint_on_input = matches!(input, Properties::Aggregate { .. } | Properties::Set { .. })
        || values
            && !fold_values
            && program.properties.relations[inner]
                .metadata
                .hints
                .is_empty();
    if !identity {
        if merged {
            let indices = fields
                .iter()
                .map(|p| match p.value {
                    super::ProjectValue::Column(c) => Ok(c.field as usize),
                    _ => Err(unsupported(
                        "substituting a computed expression into a derived projection",
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?;
            query.relation = merge_projection(program, query.relation, row, &indices, context)?;
        } else if fold_values {
            values::project(
                program,
                query.relation,
                row,
                fields.iter().map(|p| &p.value),
                context,
            )?;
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
    let hint_root = if hint_on_input { inner } else { relation };
    if hint_on_input {
        apply_derived_hint(program, hint_root as u32, hint()?, filtered_join);
    } else if !values || relation != inner {
        query.projection_hints.push(hint()?, filtered_join);
    }
    if matches!(
        program.properties.relations[relation].fields,
        Properties::Project { .. }
    ) || values && optimize
    {
        program.producers.relations[relation].row = row;
    }
    Ok(())
}

/// Compose positional projections by retaining the inner expression roots.
/// A merged identity reads its child directly, even if SQL renames its fields.
pub(super) fn merge_projection(
    program: &mut Program,
    relation: u32,
    output: feldera_sql_rel_model::TypeId,
    columns: &[usize],
    context: &mut QueryContext,
) -> Result<u32, Failure> {
    use feldera_sql_rel_model::{expression_objects::ObjectKind, types::TypeKind};
    let i = relation as usize;
    let Properties::Project { expressions, .. } = &mut program.properties.relations[i].fields
    else {
        return Err(unsupported("expected a derived projection"));
    };
    let roots = &mut program.expressions.relation_uses[i].roots;
    context.pruned_projects |= columns.iter().copied().collect::<HashSet<_>>().len() != roots.len();
    *roots = columns
        .iter()
        .map(|&index| {
            roots
                .get(index)
                .copied()
                .ok_or_else(|| unsupported("derived column is outside its projection"))
        })
        .collect::<Result<_, _>>()?;
    let child = program.producers.relations[i].inputs[0];
    let row = program.producers.relations[child as usize].row;
    if let TypeKind::Row { fields, .. } = &program.table.type_table.types[row.0 as usize].kind
        && roots.len() == fields.len()
        && roots.iter().enumerate().all(|(i, id)| {
            matches!(
            program.expressions.expressions[id.0 as usize].kind, ObjectKind::InputRef { object }
            if program.table.objects[object.0 as usize].field as usize == i)
        })
    {
        context.pruned_projects = true;
        return Ok(child);
    }
    *expressions = roots.len() as u32;
    program.producers.relations[i].row = output;
    Ok(relation)
}

fn selects_filtered_join(input: &TableFactor) -> bool {
    let TableFactor::Derived { subquery, .. } = input else {
        return false;
    };
    let SetExpr::Select(select) = subquery.body.as_ref() else {
        return false;
    };
    select.selection.is_some()
        && (select.from.len() > 1 || select.from.iter().any(|f| !f.joins.is_empty()))
}
