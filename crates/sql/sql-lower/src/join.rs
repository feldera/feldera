//! Lower binary joins between projected or filtered scans. Equality uses an indexed key on each
//! input. A Cartesian product uses the same circuit with an empty key.
mod operators;
mod predicate;
mod residual;
use predicate::{KeyNulls, Predicate};

use super::{
    projection::{expressions, input_schema, quote},
    select_sql::SelectSql,
    source_table::{expression_range, range, Ids, RowLayout},
    view::{lower_stream, Stream},
    Error,
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    input_producers::RelationForm,
    program::Program,
    relation_properties::{JoinKind, Properties},
    statements::StatementSource,
};
use serde_json::{json, Value};

/// SQL aliases inside an input are local to its scan, filter, projection and aggregate
/// chain. A nested join requires a shared alias scope for its two inputs.
fn scan_input(program: &Program, mut input: u32) -> Result<RelationForm, Error> {
    let relations = &program.producers.relations;
    let form = relations[input as usize].form;
    loop {
        let relation = &relations[input as usize];
        match (relation.form, relation.inputs.as_slice()) {
            (RelationForm::LogicalTableScan, []) => return Ok(form),
            (RelationForm::LogicalValues, []) => {
                return Ok(form);
            }
            (
                RelationForm::LogicalFilter | RelationForm::LogicalProject | RelationForm::LogicalAggregate,
                [child],
            ) => input = *child,
            _ => {
                return Err(Error(
                    "unsupported relational input below the join".into(),
                ))
            }
        }
    }
}

pub(super) fn lower(
    checkpoint: &mut Value,
    program: &Program,
    ids: &mut Ids,
    schema: &CatalogSchema,
    root: u32,
    source: &StatementSource,
) -> Result<Stream, Error> {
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
    let kind = match join_kind {
        JoinKind::Inner => "inner",
        JoinKind::Left => "left",
        JoinKind::Full => "full",
        JoinKind::Right => "right",
        _ => return Err(Error("unsupported join kind".into())),
    };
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
    let left_form = scan_input(program, *left)?;
    let right_form = scan_input(program, *right)?;
    let lhs = input_schema(program, *left, schema)?;
    let rhs = input_schema(program, *right, schema)?;
    let left = lower_stream(checkpoint, program, ids, &lhs, *left, source)?;
    let right = lower_stream(checkpoint, program, ids, &rhs, *right, source)?;
    // A filtered scan occupies a derived-table alias before the join names it.
    let mut aliases = 0;
    let mut from_input = |input: &Stream,
                          form,
                          schema: &CatalogSchema|
     -> Result<(String, String), Error> {
        let sql = input.origin["sql"]
            .as_str()
            .ok_or_else(|| Error("missing join input SQL".into()))?;
        let sql = match form {
            RelationForm::LogicalFilter | RelationForm::LogicalProject | RelationForm::LogicalAggregate => {
                let select = input
                    .select
                    .as_ref()
                    .ok_or_else(|| Error("missing SELECT for join input".into()))?;
                let sql = if form == RelationForm::LogicalFilter {
                    select.render_sql(schema, false, aliases)?
                } else {
                    select.derived_projection(schema, aliases)?
                };
                aliases += select.alias_count();
                format!("({sql})")
            }
            RelationForm::LogicalValues => format!("({sql})"),
            RelationForm::LogicalTableScan => sql
                .strip_prefix("SELECT *\nFROM ")
                .ok_or_else(|| Error("missing join table name".into()))?
                .into(),
            _ => {
                return Err(Error(
                    "unsupported relational input below the join".into(),
                ))
            }
        };
        let alias = if aliases == 0 {
            "t".into()
        } else {
            format!("t{}", aliases - 1)
        };
        aliases += 1;
        Ok((format!("{sql} AS `{alias}`"), alias))
    };
    let (left_sql, l) = from_input(&left, left_form, &lhs)?;
    let (right_sql, r) = from_input(&right, right_form, &rhs)?;
    let keyword = kind.to_ascii_uppercase();
    let predicate = Predicate::read(program, root, lhs.columns.len(), |index| {
        let (schema, alias, i) = if index < lhs.columns.len() {
            (&lhs, &l, index)
        } else {
            (&rhs, &r, index - lhs.columns.len())
        };
        let field = schema
            .columns
            .get(i)
            .ok_or_else(|| Error("join field outside input".into()))?;
        Ok(format!("`{alias}`.{}", quote(&field.name.name)))
    })?;
    let from = if *join_kind == JoinKind::Inner && predicate.is_unconditional() {
        format!("FROM {left_sql},\n{right_sql}")
    } else {
        format!(
            "FROM {left_sql}\n{keyword} JOIN {right_sql} ON {}",
            predicate.sql
        )
    };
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
        "sql":format!("SELECT *\n{from}"),"statefulSqlName":"a JOIN","origin":left.origin["origin"]});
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
        select: Some(SelectSql::joined(from, [(&lhs, &l), (&rhs, &r)], aliases)),
        origin,
        operator: operator.into(),
        output_type: json!({"node":output_type}),
        relation: json!({"ref":id}),
    })
}
