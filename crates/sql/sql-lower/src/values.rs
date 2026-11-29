//! Lower VALUES relations to weighted collections.

pub(super) mod interval;
mod null;
pub(super) mod scalar;
pub(super) mod temporal;
pub(super) mod type_name;

use super::{
    projection::expressions,
    source_table::{range, statement_position, stream_type, ColumnLayout, Ids, RowLayout},
    view::{reference, Stream},
    Error,
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema, expression_objects::ObjectKind, literals::LiteralValue,
    program::Program, relation_properties::Properties, statements::StatementSource,
};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// Each VALUES input converts its tuple type, then its literals, before the
/// enclosing view converts the output schema. Shared inputs are visited once.
pub(super) fn precision_warnings(
    program: &Program,
    root: u32,
    context: &Value,
    seen: &mut HashSet<(&'static str, u32)>,
    messages: &mut Vec<Value>,
) -> Result<(), Error> {
    let mut pending = vec![root];
    let mut visited = HashSet::new();
    while let Some(id) = pending.pop() {
        if !visited.insert(id) {
            continue;
        }
        let rel = &program.producers.relations[id as usize];
        if matches!(
            program.properties.relations[id as usize].fields,
            Properties::Values { .. }
        ) {
            let cells = expressions(program, id)?
                .iter()
                .map(|id| program.expressions.expressions[id.0 as usize].ty);
            super::source_table::precision_warnings(
                std::iter::once(rel.row).chain(cells),
                &program.table.type_table,
                &range(0, 0, 0, 0),
                context,
                seen,
                messages,
            );
        } else {
            pending.extend(rel.inputs.iter().rev());
        }
    }
    Ok(())
}

pub(super) fn lower(
    checkpoint: &mut Value,
    program: &Program,
    ids: &mut Ids,
    schema: &CatalogSchema,
    relation_id: u32,
    source: &StatementSource,
) -> Result<Stream, Error> {
    let rel = &program.properties.relations[relation_id as usize];
    let roots = expressions(program, relation_id)?;
    let Properties::Values { tuples } = rel.fields else {
        return Err(Error("expected a VALUES relation".into()));
    };
    let width = schema.columns.len();
    if width.checked_mul(tuples as usize) != Some(roots.len())
        || !rel.metadata.traits.is_empty()
        || !rel.metadata.only_alias_hints()
    {
        return Err(Error("unsupported VALUES metadata".into()));
    }
    let unknown = range(0, 0, 0, 0);
    let layout = RowLayout::new(schema, &program.table.type_table)?;
    let element = layout.tuple(ids, &unknown, true);
    let element_ref = reference(&element)?;
    let output = stream_type(ids, element, &unknown)?;
    let output_type = reference(&output)?;

    let mut data = Vec::new();
    let mut weights = Vec::<u32>::new();
    let mut indices = HashMap::<Vec<Value>, usize>::new();
    let mut digests = Vec::new();
    let mut sql_rows = Vec::new();
    for i in 0..tuples as usize {
        let row = lower_row(
            program,
            ids,
            &roots[i * width..(i + 1) * width],
            schema,
            &layout,
            &output["elementType"]["tupFields"],
        )?;
        digests.push(format!("{{ {} }}", row.digest));
        sql_rows.push(format!("({})", row.sql));
        // DBSPZSetExpression compares literal tuples by value. A tuple
        // containing a cast has no constant value until a later pass.
        if let Some(key) = row.key {
            let index = *indices.entry(key).or_insert(data.len());
            if index < data.len() {
                weights[index] += 1;
                continue;
            }
        }
        data.push(row.tuple);
        weights.push(1);
    }
    let tuples_text = digests.join(", ");
    let aliases = schema
        .columns
        .iter()
        .map(|field| format!("`{}`", field.name.name.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = if sql_rows.is_empty() {
        let nulls = vec!["NULL"; width].join(", ");
        format!("SELECT *\nFROM (VALUES ({nulls})) AS `t` ({aliases})\nWHERE 1 = 0")
    } else {
        format!(
            "SELECT *\nFROM (VALUES {}) AS `t` ({aliases})",
            sql_rows.join(",\n")
        )
    };
    let mut zset = ids.generated("DBSPZSetExpression");
    zset["weights"] = weights.into();
    zset["data"] = data.into();
    zset["type"] = output_type.clone();
    zset["elementType"] = element_ref;
    let relation = ids.relation(relation_id);
    let operator = ids.next_operator();
    let plan = ids.plan(relation_id)?;
    let row = program.producers.relations[relation_id as usize].row;
    let row_name = type_name::render(&program.table.type_table, row)?;
    let origin = json!({"id":relation,"relId":relation,"planId":plan,"tableScan":false,
        "digest":format!("LogicalValues.(type={row_name},tuples=[{tuples_text}])"),
        "text":format!("LogicalValues(tuples=[[{tuples_text}]])"),
        "sql":sql,"statefulSqlName":null,
        "origin":{"name":schema.name.name,"caseSensitive":schema.name.quoted,"position":statement_position(source)}});
    let op = json!({"class":"DBSPConstantOperator","id":operator,"annotations":[],"inputs":[],
        "provenance":{"id":ids.next_origin(),"kind":"LastRel","position":unknown,"positions":[],"relation":origin},
        "outputType":output,"function":zset});
    checkpoint["circuit"]["allOperators"]
        .as_array_mut()
        .expect("system operators")
        .push(op);
    Ok(Stream {
        select: None,
        origin,
        operator: operator.into(),
        output_type,
        relation: json!({"ref":relation}),
    })
}

struct ConstantRow {
    key: Option<Vec<Value>>,
    tuple: Value,
    digest: String,
    sql: String,
}

fn lower_row(
    program: &Program,
    ids: &mut Ids,
    roots: &[feldera_sql_rel_model::expressions::ExprId],
    schema: &CatalogSchema,
    layout: &RowLayout<'_>,
    element_fields: &Value,
) -> Result<ConstantRow, Error> {
    let mut scalars = Vec::with_capacity(roots.len());
    let mut key = Some(Vec::with_capacity(roots.len()));
    let mut fields = Vec::with_capacity(roots.len());
    let mut values = Vec::with_capacity(roots.len());
    let mut sql_values = Vec::with_capacity(roots.len());
    for (index, (&expr_id, column)) in roots.iter().zip(&schema.columns).enumerate() {
        let expr = &program.expressions.expressions[expr_id.0 as usize];
        let ObjectKind::Literal { literal } = &expr.kind else {
            return Err(Error("expected a VALUES literal".into()));
        };
        let types = &program.table.type_table;
        let target = &types.types[column.ty.0 as usize];
        let is_null = matches!(literal.value, LiteralValue::Null {});
        let ty = if is_null {
            target
        } else {
            &types.types[expr.ty.0 as usize]
        };
        let cell = scalar::ScalarLiteral::resolve(ty, &literal.value)?;
        let output_field = &element_fields[index];
        let source_layout = if is_null || expr.ty == column.ty {
            None
        } else {
            Some(ColumnLayout::scalar(ty)?).filter(|source| !layout.matches_scalar(index, source))
        };
        let (field, scalar) = if let Some(source_layout) = source_layout {
            let mut source_type = source_layout.node(ids);
            let input = cell.expression(ids, ty, &mut source_type, None)?;
            let mut cast = match input.get("position") {
                Some(position) => ids.node("DBSPCastExpression", position),
                None => ids.generated("DBSPCastExpression"),
            };
            cast["source"] = input;
            let scalar = reference(output_field)?;
            cast["type"] = scalar.clone();
            cast["safe"] = "SqlUnsafe".into();
            key = None;
            (cast, scalar)
        } else {
            let mut scalar = layout.column_type(ids, index);
            let field = cell.expression(ids, ty, &mut scalar, Some(output_field))?;
            (field, scalar)
        };
        if let Some(key) = &mut key {
            // Java boxed floats compare all NaNs equal and distinguish signed zero.
            key.push(match literal.value {
                LiteralValue::Float32 { bits } if f32::from_bits(bits).is_nan() => {
                    Value::from(f32::NAN.to_bits())
                }
                LiteralValue::Float64 { bits } if f64::from_bits(bits).is_nan() => {
                    Value::from(f64::NAN.to_bits())
                }
                _ => field["value"].clone(),
            });
        }
        scalars.push(scalar);
        fields.push(field);
        values.push(cell.digest);
        sql_values.push(cell.sql);
    }
    let mut tuple = ids.generated("DBSPTypeTuple");
    tuple["tupFields"] = scalars.into();
    tuple["code"] = "TUPLE".into();
    tuple["mayBeNull"] = false.into();
    let mut row = ids.node("DBSPTupleExpression", &range(0, 0, 0, 0));
    row["type"] = tuple;
    row["fields"] = fields.into();
    Ok(ConstantRow {
        key,
        tuple: row,
        digest: values.join(", "),
        sql: sql_values.join(", "),
    })
}

/// The plan's SQL uses the declared precision. The relational digest and
/// the DBSP time literal drop trailing fractional zeros.
fn clock_text(nanos: u64, precision: u32) -> Result<(String, String), Error> {
    if precision > 9 || nanos >= 86_400_000_000_000 {
        return Err(Error("invalid SQL time value or precision".into()));
    }
    let seconds = nanos / 1_000_000_000;
    let mut sql = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if precision == 0 {
        return Ok((sql.clone(), sql));
    }
    let fraction = format!("{:09}", nanos % 1_000_000_000);
    sql.push('.');
    sql.push_str(&fraction[..precision as usize]);
    let digest = sql.trim_end_matches('0').trim_end_matches('.').to_owned();
    Ok((sql, digest))
}

// The digest uses Java Double.toString and adds an exponent for plain numbers.
// SQL uses Calcite's decimal formatter on the original floating-point width.
fn float_spelling(wide: f64, printed: &str) -> (String, String) {
    let mut digest = feldera_sql_ir::numeric_text::floating_text(wide);
    let sql = if wide.is_finite() {
        if !digest.contains('E') {
            digest.push_str("E0");
        }
        if wide.to_bits() == (-0.0_f64).to_bits() {
            "CAST('-0.0' AS DOUBLE)".into()
        } else {
            feldera_sql_rel_model::literals::scientific_notation(printed)
                .expect("a finite Java floating-point spelling is decimal")
        }
    } else {
        // Calcite spells non-finite SQL literals as DOUBLE at both widths.
        format!("CAST('{digest}' AS DOUBLE)")
    };
    (digest, sql)
}
