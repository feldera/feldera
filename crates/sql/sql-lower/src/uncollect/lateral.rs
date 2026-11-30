//! Relational SQL for UNNEST with passthrough fields.
use crate::{
    Error,
    projection::{input_schema, quote},
    select_sql::SelectSql,
    view::Query,
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema, input_producers::RelationForm, relation_properties::Properties,
};
use std::collections::HashSet;

pub(crate) fn select(
    query: &Query<'_>,
    root: u32,
    output: &CatalogSchema,
    offset: usize,
) -> Result<(SelectSql, String), Error> {
    let program = query.program;
    let Properties::Uncollect {
        passthrough,
        collections,
        ordinality,
        ..
    } = &program.properties.relations[root as usize].fields
    else {
        return Err(Error("expected UNNEST".into()));
    };
    let &[collection] = collections.as_slice() else {
        return Err(Error("expected one lateral collection".into()));
    };
    let &[input] = program.producers.relations[root as usize].inputs.as_slice() else {
        return Err(Error("expected one lateral input".into()));
    };
    let schema = input_schema(program, input, output)?;
    let stream = query.producer(input)?;
    let sql = stream.origin["sql"]
        .as_str()
        .ok_or_else(|| Error("missing lateral input SQL".into()))?;
    let correlation = query.next_correlation.get();
    query.next_correlation.set(correlation + 1);
    let left = format!("$cor{correlation}");
    let input_form = program.producers.relations[input as usize].form;
    let from = if input_form == RelationForm::LogicalTableScan {
        sql.strip_prefix("SELECT *\nFROM ")
            .ok_or_else(|| Error("expected SQL for a scanned lateral input".into()))?
            .to_owned()
    } else {
        format!("({sql})")
    };
    let prior_aliases = stream.select.as_ref().map_or(0, SelectSql::alias_count);
    let right = format!("t{}0", offset + prior_aliases + 1);
    let column = |i: u32| {
        schema
            .columns
            .get(i as usize)
            .map(|c| c.name.name.as_str())
            .ok_or_else(|| Error("lateral column outside input".into()))
    };
    let value = quote(column(collection)?);
    let elements = output
        .columns
        .get(passthrough.len()..)
        .ok_or_else(|| Error("invalid lateral output width".into()))?;
    let names = elements
        .iter()
        .map(|c| quote(&c.name.name))
        .collect::<Vec<_>>()
        .join(", ");
    let ord = if *ordinality { " WITH ORDINALITY" } else { "" };
    let from = format!(
        "FROM {from} AS `{left}`,\nLATERAL UNNEST((SELECT `{left}`.{value}\nFROM (VALUES (0)) AS `t` (`ZERO`))){ord} AS `{right}` ({names})"
    );
    let mut columns = passthrough
        .iter()
        .map(|&i| Ok((left.as_str(), column(i)?)))
        .collect::<Result<Vec<_>, Error>>()?;
    columns.extend(
        elements
            .iter()
            .map(|c| (right.as_str(), c.name.name.as_str())),
    );
    let mut seen = HashSet::new();
    let mut renamed = false;
    let terms = columns
        .iter()
        .enumerate()
        .map(|(i, (alias, name))| {
            let field = format!("{}.{}", quote(alias), quote(name));
            if seen.insert((*name).to_owned()) {
                return field;
            }
            renamed = true;
            let mut suffix = i;
            loop {
                let out = format!("{name}{suffix}");
                if seen.insert(out.clone()) {
                    return format!("{field} AS {}", quote(&out));
                }
                suffix += 1;
            }
        })
        .collect::<Vec<_>>();
    let projection = if renamed {
        terms.join(", ")
    } else {
        "*".into()
    };
    let sql = format!("SELECT {projection}\n{from}");
    Ok((
        SelectSql::lateral(from, columns, prior_aliases + 3, offset),
        sql,
    ))
}
