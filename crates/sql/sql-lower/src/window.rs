//! Lower a ROW_NUMBER window against its partition and ordered input.
mod limit;
mod operators;
pub(super) use limit::RankBounds;

use crate::{
    projection::input_schema,
    select_sql::SelectSql,
    source_table::{range, Ids, RowLayout},
    view::{Query, Stream},
    Error,
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    expression_objects::{ObjectKind, ObjectPosition},
    operators::OperatorObject,
    program::Program,
    relation_metadata::{Direction, NullOrder},
    relation_properties::{Properties, WindowBound, WindowExclusion},
};
use serde_json::{json, Value};

struct SortKey {
    field: u32,
    ascending: bool,
    nulls_first: bool,
}

pub(super) struct Rank<'a> {
    keys: &'a [u32],
    order: Vec<SortKey>,
    position: Value,
}
impl<'a> Rank<'a> {
    pub(super) fn resolve(program: &'a Program, root: u32) -> Result<Self, Error> {
        let i = root as usize;
        let Properties::Window { groups } = &program.properties.relations[i].fields else {
            return Err(Error("expected a window".into()));
        };
        let [group] = groups.as_slice() else {
            return Err(Error("expected one ranking window".into()));
        };
        if !group.rows
            || group.lower != WindowBound::UnboundedPreceding
            || group.upper != WindowBound::CurrentRow
            || group.exclusion != WindowExclusion::ExcludeNoOther
            || group.calls != 1
            || !program.producers.relations[i].constants.is_empty()
        {
            return Err(Error("unsupported ranking window frame".into()));
        }
        let [id] = super::projection::expressions(program, root)? else {
            return Err(Error("expected one ranking call".into()));
        };
        let expr = &program.expressions.expressions[id.0 as usize];
        let ObjectKind::WindowAggregate {
            operator,
            arguments,
            ordinal: 0,
            distinct: false,
            ignore_nulls: false,
        } = &expr.kind
        else {
            return Err(Error("expected an ordinary ranking function".into()));
        };
        let op = &program.expressions.operators[operator.0 as usize];
        if !arguments.is_empty()
            || !matches!(&program.expressions.operator_objects[op.object.0 as usize],OperatorObject::Builtin{registry,registry_version,key} if registry=="calcite-s1-fixture" && registry_version=="1" && key=="SqlStdOperatorTable.ROW_NUMBER")
        {
            return Err(Error("unsupported window function".into()));
        }
        let order = group
            .collation
            .iter()
            .map(|s| {
                let ascending = match s.direction {
                    Direction::Ascending => true,
                    Direction::Descending => false,
                    _ => return Err(Error("unsupported ranking sort direction".into())),
                };
                let nulls_first = match s.null_direction {
                    NullOrder::First => true,
                    NullOrder::Last => false,
                    NullOrder::Unspecified => {
                        return Err(Error("expected resolved null ordering".into()))
                    }
                };
                Ok(SortKey {
                    field: s.field,
                    ascending,
                    nulls_first,
                })
            })
            .collect::<Result<_, _>>()?;
        let position = match &expr.position {
            ObjectPosition::Present { position: p, .. } => {
                range(p.line, p.column, p.end_line, p.end_column)
            }
            ObjectPosition::Absent {} => range(0, 0, 0, 0),
        };
        Ok(Self {
            keys: &group.keys,
            order,
            position,
        })
    }

    pub(super) fn description(&self) -> String {
        let mut clauses = Vec::new();
        if !self.keys.is_empty() {
            clauses.push(format!(
                "partition {{{}}}",
                self.keys
                    .iter()
                    .map(u32::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        }
        if !self.order.is_empty() {
            let fields = self
                .order
                .iter()
                .map(|s| {
                    format!(
                        "{} {}-nulls-{}",
                        s.field,
                        if s.ascending { "ASC" } else { "DESC" },
                        if s.nulls_first { "first" } else { "last" }
                    )
                })
                .collect::<Vec<_>>();
            clauses.push(format!("order by [{}]", fields.join(", ")));
        }
        clauses.push("rows between UNBOUNDED PRECEDING and CURRENT ROW aggs [ROW_NUMBER()]".into());
        format!("window({})", clauses.join(" "))
    }
    fn sql(&self, input: &SelectSql) -> Result<String, Error> {
        let mut clauses = Vec::new();
        if !self.keys.is_empty() {
            let keys = self
                .keys
                .iter()
                .map(|&i| input.column_sql(i as usize, 0))
                .collect::<Result<Vec<_>, _>>()?;
            clauses.push(format!("PARTITION BY {}", keys.join(", ")));
        }
        if !self.order.is_empty() {
            let fields = self
                .order
                .iter()
                .map(|s| {
                    Ok(format!(
                        "{}{} NULLS {}",
                        input.column_sql(s.field as usize, 0)?,
                        if s.ascending { "" } else { " DESC" },
                        if s.nulls_first { "FIRST" } else { "LAST" }
                    ))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            clauses.push(format!("ORDER BY {}", fields.join(", ")));
        }
        Ok(format!("ROW_NUMBER() OVER ({})", clauses.join(" ")))
    }
}

pub(super) fn lower(
    checkpoint: &mut Value,
    query: &mut Query<'_>,
    ids: &mut Ids,
    schema: &CatalogSchema,
    root: u32,
) -> Result<Stream, Error> {
    let program = query.program;
    let rank = Rank::resolve(program, root)?;
    let &[input] = program.producers.relations[root as usize].inputs.as_slice() else {
        return Err(Error("expected one window input".into()));
    };
    let child_schema = input_schema(program, input, schema)?;
    let child = query.input(checkpoint, ids, &child_schema, input)?;
    let mut select = child
        .select
        .clone()
        .ok_or_else(|| Error("expected a relational SELECT for window input".into()))?;
    let types = &program.table.type_table;
    let (last, preceding) = schema
        .columns
        .split_last()
        .ok_or_else(|| Error("missing ROW_NUMBER result".into()))?;
    if !preceding
        .iter()
        .map(|c| c.ty)
        .eq(child_schema.columns.iter().map(|c| c.ty))
        || types.types[last.ty.0 as usize]
            != feldera_sql_rel_model::types::SqlType::signed_integer(
                feldera_sql_rel_model::types::IntegerWidth::I64,
                false,
            )
    {
        return Err(Error("unexpected ranking output types".into()));
    }
    select.add_window_column(rank.sql(&select)?);
    let id = ids.relation(root);
    let description = rank.description();
    let text = child.origin["text"]
        .as_str()
        .ok_or_else(|| Error("missing window input provenance".into()))?;
    let form = program.producers.relations[input as usize].form;
    let origin = json!({"id":id,"relId":id,"planId":ids.plan(root)?,"tableScan":false,
        "digest":format!("LogicalWindow.(input={form:?}#{},window#0={description})",ids.relation(input)),
        "text":format!("LogicalWindow(window#0=[{description}])\n  {}",text.replace('\n',"\n  ")),
        "sql":select.sql(schema)?,"statefulSqlName":"a window function","origin":child.origin["origin"]});
    let row = RowLayout::new(&child_schema, types)?;
    let input = child
        .operator
        .as_u64()
        .ok_or_else(|| Error("expected window input operator id".into()))?;
    let (operator, ty) = operators::build(
        checkpoint,
        ids,
        &rank,
        query.rank_bounds.windows.get(&root).copied(),
        input,
        &row,
        &origin,
    )?;
    Ok(Stream {
        select: Some(select),
        origin,
        operator: operator.into(),
        output_type: json!({"node":ty}),
        relation: json!({"ref":id}),
    })
}
