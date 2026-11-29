//! Lower binary joins between scans. Equality uses an indexed key on each
//! input. A Cartesian product uses the same circuit with an empty key.
mod operators;

use super::{
    projection::{expressions, input_schema, quote},
    select_sql::SelectSql,
    source_table::{expression_range, range, Ids, RowLayout},
    view::{scan_stream, Stream},
    Error,
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    expression_objects::ObjectKind,
    input_producers::RelationForm,
    literals::LiteralValue,
    operators::OperatorObject,
    program::Program,
    relation_properties::{JoinKind, Properties},
    statements::StatementSource,
};
use serde_json::{json, Value};

#[derive(Clone, Copy)]
enum KeyNulls {
    Required,
    Filter,
    Match,
}

#[derive(Clone, Copy)]
struct Equality {
    left: usize,
    right: usize,
    symbol: &'static str,
    nulls: KeyNulls,
}

struct Predicate {
    equality: Option<Equality>,
    digest: String,
    position: Value,
}

impl Predicate {
    fn read(program: &Program, root: u32, left_width: usize) -> Result<Self, Error> {
        let [id] = expressions(program, root)? else {
            return Err(Error("join requires one ON condition".into()));
        };
        let expr = &program.expressions.expressions[id.0 as usize];
        let position = expression_range(&expr.position);
        if matches!(&expr.kind, ObjectKind::Literal { literal } if literal.value == (LiteralValue::Boolean { value: true }))
        {
            return Ok(Self {
                equality: None,
                digest: "true".into(),
                position,
            });
        }
        let ObjectKind::Call {
            operator,
            arguments,
        } = &expr.kind
        else {
            return Err(Error("expected an equality or a Cartesian join".into()));
        };
        let operator = &program.expressions.operators[operator.0 as usize];
        let OperatorObject::Builtin {
            registry,
            registry_version,
            key,
        } = &program.expressions.operator_objects[operator.object.0 as usize]
        else {
            return Err(Error("unsupported join comparison".into()));
        };
        if registry != "calcite-s1-fixture" || registry_version != "1" {
            return Err(Error("unsupported join operator registry".into()));
        }
        let symbol = match key.as_str() {
            "SqlStdOperatorTable.EQUALS" => "=",
            "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM" => "IS NOT DISTINCT FROM",
            _ => return Err(Error("unsupported join comparison".into())),
        };
        let [a, b] = arguments.as_slice() else {
            return Err(Error("equality requires two join operands".into()));
        };
        let field = |id: &feldera_sql_rel_model::expressions::ExprId| {
            let column = &program.expressions.expressions[id.0 as usize];
            let ObjectKind::InputRef { object } = column.kind else {
                return Err(Error("expected direct join key columns".into()));
            };
            let reference = &program.table.objects[object.0 as usize];
            Ok((
                reference.field as usize,
                &program.table.type_table.types[reference.ty.0 as usize],
            ))
        };
        let ((a, a_type), (b, b_type)) = (field(a)?, field(b)?);
        if a_type.kind != b_type.kind {
            return Err(Error("join keys require a common scalar type".into()));
        }
        let (left, right) = (a.min(b), a.max(b));
        if left >= left_width || right < left_width {
            return Err(Error("expected a key from each join input".into()));
        }
        let equality = Equality {
            left,
            right: right - left_width,
            symbol,
            nulls: match (a_type.nullable, b_type.nullable) {
                (false, false) => KeyNulls::Required,
                (true, true) if symbol == "IS NOT DISTINCT FROM" => KeyNulls::Match,
                _ => KeyNulls::Filter,
            },
        };
        Ok(Self {
            equality: Some(equality),
            digest: format!("{symbol}(${a}, ${b})"),
            position,
        })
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
        || !prop.metadata.only_alias_hints()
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
    let predicate = Predicate::read(program, root, lhs.columns.len())?;
    let left = scan_stream(checkpoint, program, ids, &lhs, *left, source)?;
    let right = scan_stream(checkpoint, program, ids, &rhs, *right, source)?;
    // A filtered scan occupies a derived-table alias before the join names it.
    let mut aliases = 0;
    let mut from_input = |input: &Stream, form| -> Result<(String, String), Error> {
        let sql = input.origin["sql"]
            .as_str()
            .ok_or_else(|| Error("missing join input SQL".into()))?;
        let sql = match form {
            RelationForm::LogicalFilter => {
                aliases += 1;
                format!("({sql})")
            }
            RelationForm::LogicalTableScan => sql
                .strip_prefix("SELECT *\nFROM ")
                .ok_or_else(|| Error("missing join table name".into()))?
                .into(),
            _ => {
                return Err(Error(
                    "expected a scan or filtered scan below the join".into(),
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
    let (left_sql, l) = from_input(&left, left_form)?;
    let (right_sql, r) = from_input(&right, right_form)?;
    let keyword = kind.to_ascii_uppercase();
    let from = if let Some(key) = predicate.equality {
        let left_key = lhs
            .columns
            .get(key.left)
            .ok_or_else(|| Error("left join key outside input".into()))?;
        let right_key = rhs
            .columns
            .get(key.right)
            .ok_or_else(|| Error("right join key outside input".into()))?;
        format!(
            "FROM {left_sql}\n{keyword} JOIN {right_sql} ON `{l}`.{} {} `{r}`.{}",
            quote(&left_key.name.name),
            key.symbol,
            quote(&right_key.name.name)
        )
    } else if *join_kind != JoinKind::Inner {
        format!("FROM {left_sql}\n{keyword} JOIN {right_sql} ON TRUE")
    } else {
        format!("FROM {left_sql},\n{right_sql}")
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
    let nullable = predicate
        .equality
        .filter(|k| matches!(k.nulls, KeyNulls::Filter));
    let mut cast_types = Vec::new();
    if nullable.is_some() || *join_kind != JoinKind::Inner {
        let output = input_schema(program, root, schema)?;
        let layout = RowLayout::new(&output, &program.table.type_table)?;
        cast_types.push(layout.tuple(ids, &range(0, 0, 0, 0), true));
        if let Some(key) = nullable {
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
