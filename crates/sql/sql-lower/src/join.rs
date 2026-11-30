//! Lower binary joins between projected or filtered scans. Equality uses an indexed key on each
//! input. A Cartesian product uses the same circuit with an empty key.
mod operators;
mod predicate;
mod residual;
use predicate::{KeyNulls, Predicate};

use super::{
    Error,
    projection::{expressions, input_schema, quote},
    select_sql::SelectSql,
    source_table::{Ids, RowLayout, expression_range, range},
    view::{Query, Stream},
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    input_producers::RelationForm,
    relation_properties::{JoinKind, Properties},
};
use serde_json::{Value, json};

pub(super) fn lower(
    checkpoint: &mut Value,
    query: &mut Query<'_>,
    ids: &mut Ids,
    schema: &CatalogSchema,
    root: u32,
) -> Result<Stream, Error> {
    let program = query.program;
    let prop = &program.properties.relations[root as usize];
    let Properties::Join {
        join_kind,
        variables,
        semi_join_done: false,
        system_fields,
    } = &prop.fields
    else {
        return Err(Error("expected a binary join".into()));
    };
    let kind = keyword(*join_kind)?;
    if !variables.is_empty()
        || !system_fields.is_empty()
        || !prop.metadata.traits.is_empty()
        || !prop.metadata.hints.iter().all(|hint| hint.is_alias())
    {
        return Err(Error(
            "unsupported join correlation, system columns or hint".into(),
        ));
    }
    let [left, right] = program.producers.relations[root as usize].inputs.as_slice() else {
        return Err(Error("join requires two relational inputs".into()));
    };
    let left_form = program.producers.relations[*left as usize].form;
    let right_form = program.producers.relations[*right as usize].form;
    let lhs = input_schema(program, *left, schema)?;
    let rhs = input_schema(program, *right, schema)?;
    let left = query.input(checkpoint, ids, &lhs, *left)?;
    let right = query.input(checkpoint, ids, &rhs, *right)?;
    let (select, predicate) = render(query, root, [&lhs, &rhs], kind, 0)?;
    let id = ids.relation(root);
    let digest = &predicate.digest;
    let scan_text = |s: &Stream| {
        s.origin["text"]
            .as_str()
            .expect("scan origin")
            .replace('\n', "\n  ")
    };
    let origin = json!({"id":id,"relId":id,"planId":ids.plan(root)?,"tableScan":false,
        "digest":format!("LogicalJoin.(left={left_form:?}#{},right={right_form:?}#{},condition={digest},joinType={kind})",left.origin["relId"],right.origin["relId"]),
        "text":format!("LogicalJoin(condition=[{digest}], joinType=[{kind}])\n  {}\n  {}",scan_text(&left),scan_text(&right)),
        "sql":select.render_sql(schema, false)?,"statefulSqlName":"a JOIN","origin":left.origin["origin"]});
    let mut nullable = predicate
        .keys
        .iter()
        .filter(|k| k.nulls == KeyNulls::Filter)
        .peekable();
    let mut cast_types = Vec::new();
    if nullable.peek().is_some() || *join_kind != JoinKind::Inner {
        let output = input_schema(program, root, schema)?;
        let layout = RowLayout::new(&output, &program.table.type_table)?;
        cast_types.push(layout.tuple(ids, &range(0, 0, 0, 0), true));
        for key in nullable {
            // The condition operand and the join result own separate type objects.
            let (column, input) =
                if program.table.type_table.types[lhs.columns[key.left].ty.0 as usize].nullable {
                    (key.left, &lhs)
                } else {
                    (key.right, &rhs)
                };
            cast_types
                .push(RowLayout::new(input, &program.table.type_table)?.column_type(ids, column));
        }
    }
    let (operator, output_type) = operators::lower(
        checkpoint,
        ids,
        [&left, &right],
        *join_kind,
        &predicate,
        &origin,
        cast_types,
    )?;
    Ok(Stream {
        select: Some(select),
        origin,
        operator: operator.into(),
        output_type: json!({"node":output_type}),
        relation: json!({"ref":id}),
    })
}

fn keyword(join_kind: JoinKind) -> Result<&'static str, Error> {
    Ok(match join_kind {
        JoinKind::Inner => "inner",
        JoinKind::Left => "left",
        JoinKind::Full => "full",
        JoinKind::Right => "right",
        _ => return Err(Error("unsupported join kind".into())),
    })
}

/// Render the join with aliases allocated in the enclosing SELECT's scope.
fn render(
    query: &Query<'_>,
    root: u32,
    [lhs, rhs]: [&CatalogSchema; 2],
    kind: &str,
    offset: usize,
) -> Result<(SelectSql, Predicate), Error> {
    let program = query.program;
    let [left, right] = program.producers.relations[root as usize].inputs.as_slice() else {
        return Err(Error("join requires two inputs".into()));
    };
    // A filtered scan occupies a derived-table alias before the join names it.
    let mut aliases = offset;
    let mut has_lateral = false;
    let mut from_input = |relation: u32,
                          schema: &CatalogSchema,
                          right_input: bool|
     -> Result<(String, Vec<(String, String)>), Error> {
        let form = program.producers.relations[relation as usize].form;
        let input = query.producer(relation)?;
        let sql = input.origin["sql"]
            .as_str()
            .ok_or_else(|| Error("missing join input SQL".into()))?;
        if form == RelationForm::LogicalJoin {
            let nested = query.select_in_scope(relation, schema, aliases)?;
            aliases += nested.alias_count() + 1;
            has_lateral |= nested.has_lateral;
            let columns = nested.join_columns()?;
            let from = nested.render_sql(schema, false)?;
            let from = from
                .strip_prefix("SELECT *\nFROM ")
                .ok_or_else(|| Error("missing nested join SQL".into()))?;
            return Ok((
                if right_input {
                    format!("({from})")
                } else {
                    from.to_owned()
                },
                columns,
            ));
        }
        let sql = match form {
            RelationForm::LogicalFilter
            | RelationForm::LogicalProject
            | RelationForm::LogicalWindow
            | RelationForm::Uncollect
            | RelationForm::LogicalAggregate => {
                let select = query.select_in_scope(relation, schema, aliases)?;
                has_lateral |= select.has_lateral;
                let sql = if form == RelationForm::LogicalFilter {
                    select.render_sql(schema, false)?
                } else {
                    select.derived_projection(schema)?
                };
                aliases += select.alias_count();
                format!("({sql})")
            }
            form if form.set_kind().is_some() => {
                if let Some(select) = &input.select {
                    aliases += select.alias_count().saturating_sub(1);
                }
                format!("({sql})")
            }
            RelationForm::LogicalValues => format!("({sql})"),
            RelationForm::LogicalTableScan => sql
                .strip_prefix("SELECT *\nFROM ")
                .ok_or_else(|| Error("missing join table name".into()))?
                .into(),
            _ => return Err(Error("unsupported relational input below the join".into())),
        };
        let alias = super::select_sql::table_alias(aliases);
        aliases += 1;
        let columns = schema
            .columns
            .iter()
            .map(|c| {
                (
                    format!("`{alias}`.{}", quote(&c.name.name)),
                    c.name.name.clone(),
                )
            })
            .collect();
        Ok((format!("{sql} AS `{alias}`"), columns))
    };
    let (left_sql, mut columns) = from_input(*left, lhs, false)?;
    let (right_sql, right_columns) = from_input(*right, rhs, true)?;
    columns.extend(right_columns);
    let keyword = kind.to_ascii_uppercase();
    let predicate = Predicate::read(program, root, lhs.columns.len(), |i| {
        columns
            .get(i)
            .map(|(sql, _)| sql.clone())
            .ok_or_else(|| Error("join field outside input".into()))
    })?;
    let from = if kind == "inner" && predicate.is_unconditional() {
        format!("FROM {left_sql},\n{right_sql}")
    } else {
        format!(
            "FROM {left_sql}\n{keyword} JOIN {right_sql} ON {}",
            predicate.sql
        )
    };
    Ok((
        SelectSql::joined(from, columns, aliases - offset, offset, has_lateral),
        predicate,
    ))
}

pub(super) fn select_in_scope(
    query: &Query<'_>,
    root: u32,
    schema: &CatalogSchema,
    kind: JoinKind,
    offset: usize,
) -> Result<SelectSql, Error> {
    let [left, right] = query.program.producers.relations[root as usize]
        .inputs
        .as_slice()
    else {
        return Err(Error("join requires two inputs".into()));
    };
    let lhs = input_schema(query.program, *left, schema)?;
    let rhs = input_schema(query.program, *right, schema)?;
    Ok(render(query, root, [&lhs, &rhs], keyword(kind)?, offset)?.0)
}
