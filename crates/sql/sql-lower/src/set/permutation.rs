//! Diagnostic issued when a positional set operation reorders existing names.
use crate::{source_table::range, values::type_name, Error};
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    input_producers::SetKind,
    types::{Precision, TypeKind},
    TypeId, TypeTable, ValidationLimits,
};
use serde_json::{json, Value};
use std::collections::HashSet;

pub(super) fn warn(
    diagnostics: &mut Value,
    types: &TypeTable,
    kind: SetKind,
    schemas: &[CatalogSchema],
) -> Result<(), Error> {
    let first = &schemas[0];
    fn names(schema: &CatalogSchema) -> impl Iterator<Item = &str> {
        schema.columns.iter().map(|c| c.name.name.as_str())
    }
    let ordered: Vec<_> = names(first).collect();
    if ordered.iter().any(|s| s.contains("$EXPR")) {
        return Ok(());
    }
    let mismatch = schemas[1..].iter().find(|schema| {
        if names(schema).eq(ordered.iter().copied()) || names(schema).any(|s| s.contains("$EXPR")) {
            return false;
        }
        let present: HashSet<_> = names(schema).collect();
        ordered.iter().all(|name| present.contains(name))
    });
    let Some(other) = mismatch else { return Ok(()) };
    let op = kind.keyword();
    let warning = format!("The input collections of a '{op}' operation have columns with the same names, but in a different order.  This may be a mistake.\nNote that {op} never reorders fields.");
    let context = diagnostics["context"].clone();
    let messages = diagnostics["messages"]
        .as_array_mut()
        .expect("system diagnostics");
    for (continuation, message) in [
        (false, warning),
        (true, format!("First type: {}", columns(types, first)?)),
        (true, format!("Mismatched type: {}", columns(types, other)?)),
    ] {
        messages.push(
            json!({"context":context, "range":range(0,0,0,0), "warning":true,
            "continuation":continuation, "type":"Fields reordered", "message":message}),
        );
    }
    Ok(())
}

fn columns(types: &TypeTable, schema: &CatalogSchema) -> Result<String, Error> {
    let mut budget = ValidationLimits::default().references;
    let mut fields = Vec::with_capacity(schema.columns.len());
    for col in &schema.columns {
        let ty = column_type(types, col.ty, &mut budget)?;
        let required = if types.types[col.ty.0 as usize].nullable {
            ""
        } else {
            " NOT NULL"
        };
        fields.push(format!("{} {ty}{required}", col.name.name));
    }
    Ok(format!("({})", fields.join(", ")))
}

// SqlToRelCompiler.toSql uses a different spelling from the Rex type digest.
fn column_type(types: &TypeTable, id: TypeId, budget: &mut usize) -> Result<String, Error> {
    *budget = budget
        .checked_sub(1)
        .ok_or_else(|| Error("set diagnostic type exceeds the reference limit".into()))?;
    Ok(match &types.types[id.0 as usize].kind {
        TypeKind::Array { element, .. } => {
            format!("{} ARRAY", column_type(types, *element, budget)?)
        }
        TypeKind::Map { key, value } => format!(
            "MAP<{}, {}>",
            column_type(types, *key, budget)?,
            column_type(types, *value, budget)?
        ),
        TypeKind::Row { fields, .. } => {
            let columns = fields
                .iter()
                .map(|field| {
                    Ok(format!(
                        "{} {}",
                        field.name.name,
                        column_type(types, field.ty, budget)?
                    ))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            format!("ROW({})", columns.join(", "))
        }
        TypeKind::Binary { length, .. } => match length {
            Precision::Specified(n) => format!("VARCHAR({n})"),
            Precision::Unspecified => "VARCHAR".to_string(),
        },
        // The reference diagnostic omits the closing parenthesis for DECIMAL.
        TypeKind::Decimal {
            precision, scale, ..
        } => format!("DECIMAL({precision}, {scale}"),
        TypeKind::Interval { start, end, .. } => format!(
            "INTERVAL {}",
            start.qualifier_sql(*end, Precision::Unspecified, Precision::Unspecified)
        ),
        _ => type_name::render(types, id)?,
    })
}
