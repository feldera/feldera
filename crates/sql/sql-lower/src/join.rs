//! Lower binary inner joins between scans. Equality uses an indexed key on each
//! input. A Cartesian product uses the same circuit with an empty key.
mod operators;

use super::{
    projection::{expressions, input_schema, quote},
    select_sql::SelectSql,
    source_table::{expression_range, Ids},
    view::{scan_stream, Stream},
    Error,
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    expression_objects::ObjectKind,
    literals::LiteralValue,
    operators::OperatorObject,
    program::Program,
    relation_properties::{JoinKind, Properties},
    statements::StatementSource,
};
use serde_json::{json, Value};

struct Predicate {
    /// Local ordinals of the equality columns in left and right input order.
    keys: Option<[usize; 2]>,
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
                keys: None,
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
        if !matches!(&program.expressions.operator_objects[operator.object.0 as usize],
            OperatorObject::Builtin { registry, registry_version, key }
                if registry == "calcite-s1-fixture" && registry_version == "1" && key == "SqlStdOperatorTable.EQUALS")
        {
            return Err(Error("unsupported join comparison".into()));
        }
        let [a, b] = arguments.as_slice() else {
            return Err(Error("equality requires two join operands".into()));
        };
        let field = |id: &feldera_sql_rel_model::expressions::ExprId| {
            let column = &program.expressions.expressions[id.0 as usize];
            let ObjectKind::InputRef { object } = column.kind else {
                return Err(Error("expected direct join key columns".into()));
            };
            let reference = &program.table.objects[object.0 as usize];
            if program.table.type_table.types[reference.ty.0 as usize].nullable {
                return Err(Error("nullable join keys require a non-null filter".into()));
            }
            Ok(reference.field as usize)
        };
        let (a, b) = (field(a)?, field(b)?);
        let (left, right) = (a.min(b), a.max(b));
        if left >= left_width || right < left_width {
            return Err(Error("expected a key from each join input".into()));
        }
        Ok(Self {
            keys: Some([left, right - left_width]),
            digest: format!("=(${a}, ${b})"),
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
    if !matches!(&prop.fields, Properties::Join { join_kind: JoinKind::Inner, variables,
        semi_join_done: false, system_fields } if variables.is_empty() && system_fields.is_empty())
        || !prop.metadata.traits.is_empty()
        || !prop.metadata.only_alias_hints()
    {
        return Err(Error("unsupported join kind, correlation or hint".into()));
    }
    let [left, right] = program.producers.relations[root as usize].inputs.as_slice() else {
        return Err(Error("join requires two relational inputs".into()));
    };
    let scan = |input: u32| {
        if !matches!(
            program.properties.relations[input as usize].fields,
            Properties::Scan { .. }
        ) {
            return Err(Error("expected a scan below the join".into()));
        }
        input_schema(program, input, schema)
    };
    let (lhs, rhs) = (scan(*left)?, scan(*right)?);
    let predicate = Predicate::read(program, root, lhs.columns.len())?;
    let left = scan_stream(checkpoint, program, ids, &lhs, *left, source)?;
    let right = scan_stream(checkpoint, program, ids, &rhs, *right, source)?;
    let from = |input: &Stream| {
        input.origin["sql"]
            .as_str()
            .and_then(|sql| sql.strip_prefix("SELECT *\nFROM "))
            .map(str::to_owned)
            .ok_or_else(|| Error("missing join input SQL".into()))
    };
    let left_sql = from(&left)?;
    let right_sql = from(&right)?;
    let from = if let Some([l, r]) = predicate.keys {
        let left_key = lhs
            .columns
            .get(l)
            .ok_or_else(|| Error("left join key outside input".into()))?;
        let right_key = rhs
            .columns
            .get(r)
            .ok_or_else(|| Error("right join key outside input".into()))?;
        format!(
            "FROM {left_sql} AS `t`\nINNER JOIN {right_sql} AS `t0` ON `t`.{} = `t0`.{}",
            quote(&left_key.name.name),
            quote(&right_key.name.name)
        )
    } else {
        format!("FROM {left_sql} AS `t`,\n{right_sql} AS `t0`")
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
        "digest":format!("LogicalJoin.(left=LogicalTableScan#{},right=LogicalTableScan#{},condition={digest},joinType=inner)",left.origin["relId"],right.origin["relId"]),
        "text":format!("LogicalJoin(condition=[{digest}], joinType=[inner])\n  {}\n  {}",scan_text(&left),scan_text(&right)),
        "sql":format!("SELECT *\n{from}"),"statefulSqlName":"a JOIN","origin":left.origin["origin"]});
    let (operator, output_type) =
        operators::lower(checkpoint, ids, [&left, &right], &predicate, &origin)?;
    Ok(Stream {
        select: Some(SelectSql::joined(from, [&lhs, &rhs])),
        origin,
        operator: operator.into(),
        output_type: json!({"node":output_type}),
        relation: json!({"ref":id}),
    })
}
